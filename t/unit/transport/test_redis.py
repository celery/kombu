from __future__ import annotations

import base64
import copy
import errno
import importlib
import os
import socket
import subprocess
import sys
import threading
import types
from collections import defaultdict
from contextlib import contextmanager
from itertools import count
from queue import Empty
from queue import Queue as _Queue
from typing import TYPE_CHECKING
from unittest.mock import ANY, MagicMock, Mock, call, patch

import pytest

from kombu import Connection, Consumer, Exchange, Producer, Queue
from kombu.exceptions import BatchPublishError, VersionMismatch
from kombu.transport import virtual
from kombu.utils import eventio  # patch poll
from kombu.utils.json import dumps, loads

if TYPE_CHECKING:
    from types import TracebackType


def _redis_modules():

    class ConnectionError(Exception):
        pass

    class AuthenticationError(Exception):
        pass

    class InvalidData(Exception):
        pass

    class InvalidResponse(Exception):
        pass

    class ResponseError(Exception):
        pass

    exceptions = types.ModuleType('redis.exceptions')
    exceptions.ConnectionError = ConnectionError
    exceptions.AuthenticationError = AuthenticationError
    exceptions.InvalidData = InvalidData
    exceptions.InvalidResponse = InvalidResponse
    exceptions.ResponseError = ResponseError

    class Redis:
        pass

    myredis = types.ModuleType('redis')
    myredis.exceptions = exceptions
    myredis.Redis = Redis

    return myredis, exceptions


class _poll(eventio._select):

    def register(self, fd, flags):
        if flags & eventio.READ:
            self._rfd.add(fd)

    def poll(self, timeout):
        events = []
        for fd in self._rfd:
            if fd.data:
                events.append((fd.fileno(), eventio.READ))
        return events


eventio.poll = _poll

pytest.importorskip('redis')

# must import after poller patch, pep8 complains
from kombu.transport import redis  # noqa


class ResponseError(Exception):
    pass


class Client:
    queues = {}
    sets = defaultdict(set)
    scores = defaultdict(dict)
    hashes = defaultdict(dict)
    shard_hint = None

    def __init__(self, db=None, port=None, connection_pool=None, **kwargs):
        self._called = []
        self._connection = None
        self.bgsave_raises_ResponseError = False
        self.connection = self._sconnection(self)

    def bgsave(self):
        self._called.append('BGSAVE')
        if self.bgsave_raises_ResponseError:
            raise ResponseError()

    def delete(self, key):
        self.queues.pop(key, None)

    def exists(self, key):
        return key in self.queues or key in self.sets

    def hset(self, key, k, v):
        self.hashes[key][k] = v

    def hget(self, key, k):
        return self.hashes[key].get(k)

    def hdel(self, key, k):
        self.hashes[key].pop(k, None)

    def sadd(self, key, member, *args):
        self.sets[key].add(member)

    def zadd(self, key, *args):
        if redis.redis.VERSION[0] >= 3:
            (mapping,) = args
            for item in mapping:
                self.sets[key].add(item)
                self.scores[key][item] = float(mapping[item])
        elif len(args) == 1:
            self.sets[key].update(args[0])
        else:
            # TODO: remove me when we drop support for Redis-py v2
            (score1, member1) = args
            self.sets[key].add(member1)

    def register_script(self, script):
        if script == redis.POP_UNACKED:
            return Mock(side_effect=self.pop_unacked, sha='pop-unacked')
        if script == redis.PUT_BACK:
            return Mock(side_effect=self.put_back)
        return lambda keys=(), args=(), client=None: 0

    def put_back(self, keys=(), args=(), client=None):
        # Python stand-in for the PUT_BACK script.
        unacked, index, key, wake = keys
        tag, item, score = args
        if tag:
            if (tag not in self.sets[index] or
                    self.scores[index].get(tag) != float(score)):
                return 0
            self.hdel(unacked, tag)
            self.sets[index].discard(tag)
        self.queues[key].queue.appendleft(item)  # The end RPOP takes from.
        self.lpush(wake, '1')
        self.ltrim(wake, 0, 0)
        return 1

    def pop_unacked(self, keys=(), args=(), client=None):
        # Python stand-in for the POP_UNACKED script.
        nqueues = len(args) - 1
        unacked, index, *lists = keys[:len(keys) - nqueues]
        wakes = keys[len(keys) - nqueues:]
        for i, key in enumerate(lists):
            item = self.rpop(key)
            if item is None:
                continue
            q = i % nqueues
            empty = 0
            if any(self.llen(k) for k in lists[q::nqueues]):
                if not self.llen(wakes[q]):
                    self.lpush(wakes[q], '1')
            elif not any(self.llen(k) for k in lists):
                empty = 1
            tag = ''
            if args[1 + q] == '1':
                try:
                    props = loads(item)['properties']
                    tag, info = props['delivery_tag'], props['delivery_info']
                except (ValueError, TypeError, KeyError):
                    pass
                else:
                    self.zadd(index, {tag: float(args[0])})
                    self.hset(unacked, tag, dumps(
                        [loads(item), info['exchange'], info['routing_key']]))
            return [q + 1, item, tag, empty, i + 1]

    def script_load(self, script):
        return 'pop-unacked'

    def smembers(self, key):
        return self.sets.get(key, set())

    def ping(self, *args, **kwargs):
        return True

    def srem(self, key, *args):
        self.sets.pop(key, None)
    zrem = srem

    def llen(self, key):
        try:
            return self.queues[key].qsize()
        except KeyError:
            return 0

    def lpush(self, key, value):
        self.queues[key].put_nowait(value)

    def ltrim(self, key, start, end):
        # Only LTRIM 0 0 is used: keep one item.
        while self.queues[key].qsize() > 1:
            self.queues[key].get_nowait()

    def parse_response(self, connection, type, **options):
        cmd, queues = self.connection._sock.data.pop()
        queues = list(queues)
        assert cmd == type
        self.connection._sock.data = []
        if type == 'BRPOP':
            timeout = queues.pop()
            item = self.brpop(queues, timeout)
            if item:
                return item
            raise Empty()
        if type == 'BLPOP':
            timeout = queues.pop()
            return self.brpop(queues, timeout)
        if type == 'EVALSHA':
            _, numkeys, *rest = queues
            return self.pop_unacked(rest[:numkeys], rest[numkeys:])

    def brpop(self, keys, timeout=None):
        for key in keys:
            try:
                item = self.queues[key].get_nowait()
            except Empty:
                pass
            else:
                return key, item

    def rpop(self, key):
        try:
            return self.queues[key].get_nowait()
        except (KeyError, Empty):
            pass

    def __contains__(self, k):
        return k in self._called

    def pipeline(self, transaction=True):
        return Pipeline(self)

    def encode(self, value):
        return str(value)

    def _new_queue(self, key):
        self.queues[key] = _Queue()

    class _sconnection:
        disconnected = False

        class _socket:
            blocking = True
            filenos = count(30)

            def __init__(self, *args):
                self._fileno = next(self.filenos)
                self.data = []

            def fileno(self):
                return self._fileno

            def setblocking(self, blocking):
                self.blocking = blocking

        def __init__(self, client):
            self.client = client
            self.pid = os.getpid()
            self._sock = self._socket()

        def disconnect(self):
            self.disconnected = True

        def send_command(self, cmd, *args):
            self._sock.data.append((cmd, args))

    def info(self):
        return {'foo': 1}

    def pubsub(self, *args, **kwargs):
        connection = self.connection

        class ConnectionPool:

            def get_connection(self, *args, **kwargs):
                return connection
        self.connection_pool = ConnectionPool()

        return self


class Pipeline:

    def __init__(self, client):
        self.client = client
        self.stack = []

    def __enter__(self):
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None
    ) -> None:
        pass

    def __getattr__(self, key):
        if key not in self.__dict__:

            def _add(*args, **kwargs):
                self.stack.append((getattr(self.client, key), args, kwargs))
                return self

            return _add
        return self.__dict__[key]

    def execute(self):
        stack = list(self.stack)
        self.stack[:] = []
        return [fun(*args, **kwargs) for fun, args, kwargs in stack]


class Channel(redis.Channel):

    def _get_client(self):
        return Client

    def _get_pool(self, asynchronous=False):
        return Mock(connection_kwargs={})

    def _get_response_error(self):
        return ResponseError

    def _new_queue(self, queue, **kwargs):
        for pri in self.priority_steps:
            self.client._new_queue(self._q_for_pri(queue, pri))
        self.client._new_queue(self._wake_key(queue))

    def pipeline(self):
        return Pipeline(Client())


class Transport(redis.Transport):
    Channel = Channel
    connection_errors = (KeyError,)
    channel_errors = (IndexError,)


class test_Channel:

    def setup_method(self):
        self.connection = self.create_connection()
        self.channel = self.connection.default_channel

    def create_connection(self, **kwargs):
        kwargs.setdefault('transport_options', {'fanout_patterns': True})
        return Connection(transport=Transport, **kwargs)

    def _get_one_delivery_tag(self, n='test_uniq_tag'):
        with self.create_connection() as conn1:
            chan = conn1.default_channel
            chan.exchange_declare(n)
            chan.queue_declare(n)
            chan.queue_bind(n, n, n)
            msg = chan.prepare_message('quick brown fox')
            chan.basic_publish(msg, n, n)
            payload = chan._get(n)
            assert payload
            pymsg = chan.message_to_python(payload)
            return pymsg.delivery_tag

    def _recording_batch_client(self, channel=None):
        channel = channel or self.channel
        client = MagicMock(wraps=channel._create_client())
        pipeline = MagicMock()
        pipeline.__enter__.return_value = pipeline
        pipeline.__exit__.return_value = None
        client.pipeline.return_value = pipeline

        @contextmanager
        def acquire(client=None):
            yield client or client_instance

        client_instance = client
        channel.conn_or_acquire = acquire
        return client, pipeline

    def test_publish_batch_capability_is_advertised(self):
        producer = Producer(self.channel)

        assert producer.supports_batch_publish is True
        assert self.connection.transport.implements.batch_publish is True

    def test_publish_batch_falls_back_when_redis_may_retry_timeouts(self):
        connection = self.create_connection(
            transport_options={'retry_on_timeout': True},
        )
        channel = connection.default_channel
        channel.queue_declare('batch-retry-on-timeout')
        client, pipeline = self._recording_batch_client(channel)
        producer = Producer(channel)

        try:
            assert channel.retry_on_timeout is True
            assert producer.supports_batch_publish is False
            with patch.object(redis, 'PublishBatch') as batch:
                with producer.batch():
                    producer.publish(
                        'message',
                        exchange='',
                        routing_key='batch-retry-on-timeout',
                    )
        finally:
            connection.close()

        # Published on its own, in a pipeline of its own.
        batch.assert_not_called()
        client.pipeline.assert_called_once_with(transaction=False)
        assert pipeline.lpush.call_args_list[0] == call(
            'batch-retry-on-timeout', ANY)
        pipeline.execute.assert_called_once_with()

    def test_publish_batch_falls_back_for_socket_url_timeout_retry(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection(
                'redis+socket:///tmp/redis.sock?retry_on_timeout=True',
            ) as connection:
                lazy_producer = Producer(connection)
                assert lazy_producer.supports_batch_publish is False

                channel = connection.default_channel
                producer = Producer(channel)

                assert channel.pool.connection_kwargs[
                    'retry_on_timeout'
                ] == 'True'
                assert channel.supports_batch_publish is False
                assert producer.supports_batch_publish is False

    @pytest.mark.parametrize(
        'retry_options',
        [
            {'retry_on_error': [redis.redis.TimeoutError]},
            {'retry': object()},
        ],
    )
    def test_publish_batch_falls_back_for_pool_retry_policy(
        self,
        retry_options,
    ):
        self.channel._pool = Mock(connection_kwargs=retry_options)
        producer = Producer(self.channel)

        assert self.channel.supports_batch_publish is False
        assert producer.supports_batch_publish is False

    def test_publish_batch_uses_non_transactional_pipeline(self):
        client, pipeline = self._recording_batch_client()
        producer = Producer(self.channel)

        with producer.batch():
            producer.publish('message', exchange='', routing_key='batch-queue')

        client.pipeline.assert_called_once_with(transaction=False)
        wake = self.channel._wake_key('batch-queue')
        assert pipeline.lpush.call_args_list == [
            call('batch-queue', ANY), call(wake, 1)]
        pipeline.ltrim.assert_called_once_with(wake, 0, 0)
        pipeline.execute.assert_called_once_with()

    def test_publish_batch_preserves_direct_routing_priority_and_order(self):
        exchange = Exchange('batch-direct', type='direct')
        queue = Queue(
            'batch-direct-queue',
            exchange=exchange,
            routing_key='batch.route',
        )
        queue(self.channel).declare()
        _, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        with producer.batch():
            producer.publish(
                {'position': 'first'},
                exchange=exchange,
                routing_key='batch.route',
                priority=6,
            )
            producer.publish(
                {'position': 'second'},
                exchange=exchange,
                routing_key='batch.route',
                priority=6,
            )

        lpush_calls = [
            method_call
            for method_call in pipeline.method_calls
            if method_call[0] == 'lpush'
            and method_call.args[0] != (
                self.channel._wake_key('batch-direct-queue'))
        ]
        assert [method_call.args[0] for method_call in lpush_calls] == [
            f'batch-direct-queue{self.channel.sep}6',
            f'batch-direct-queue{self.channel.sep}6',
        ]
        messages = [loads(method_call.args[1]) for method_call in lpush_calls]
        assert messages[0]['body'] != messages[1]['body']
        assert pipeline.method_calls.index(lpush_calls[0]) < (
            pipeline.method_calls.index(lpush_calls[1])
        )

    def test_publish_batch_preserves_topic_routing(self):
        exchange = Exchange('batch-topic', type='topic')
        matching = Queue(
            'batch-topic-matching',
            exchange=exchange,
            routing_key='events.*',
        )
        other = Queue(
            'batch-topic-other',
            exchange=exchange,
            routing_key='other.*',
        )
        matching(self.channel).declare()
        other(self.channel).declare()
        _, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        with producer.batch():
            producer.publish(
                {'event': 1},
                exchange=exchange,
                routing_key='events.created',
            )

        assert pipeline.lpush.call_args_list == [
            call('batch-topic-matching', ANY),
            call(self.channel._wake_key('batch-topic-matching'), 1),
        ]

    def test_publish_batch_preserves_fanout_topic(self):
        exchange = Exchange('batch-fanout', type='fanout')
        queue = Queue('batch-fanout-queue', exchange=exchange)
        queue(self.channel).declare()
        _, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        with producer.batch():
            producer.publish(
                {'event': 1},
                exchange=exchange,
                routing_key='worker.*',
            )

        pipeline.publish.assert_called_once()
        assert pipeline.publish.call_args.args[0] == (
            self.channel._get_publish_topic('batch-fanout', 'worker.*')
        )

    def test_publish_batch_auto_flushes_at_max_size(self):
        _, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        # Three commands per message: the message, a wake token, LTRIM.
        with producer.batch(max_size=6):
            for index in range(3):
                producer.publish(
                    {'index': index},
                    exchange='',
                    routing_key='batch-limit',
                )

        assert pipeline.execute.call_count == 2

    def test_publish_batch_flushes_before_multi_command_publication(self):
        queue = Queue('batch-expiring-boundary', expires=5)
        queue(self.channel).declare()
        self.channel._expires[queue.name] = 5000
        _, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        with producer.batch(max_size=4):
            producer.publish(
                {'event': 'first'},
                exchange='',
                routing_key='batch-simple-boundary',
            )
            producer.publish(
                {'event': 'second'},
                exchange='',
                routing_key=queue.name,
            )

        execute_indexes = [
            index
            for index, method_call in enumerate(pipeline.method_calls)
            if method_call[0] == 'execute'
        ]
        lpush_indexes = [
            index
            for index, method_call in enumerate(pipeline.method_calls)
            if method_call[0] == 'lpush'
            and not method_call.args[0].endswith('wake')
        ]
        assert len(execute_indexes) == 2
        assert lpush_indexes[0] < execute_indexes[0] < lpush_indexes[1]

    def test_publish_batch_includes_queue_expiry_commands(self):
        queue = Queue('batch-expiring', expires=5)
        queue(self.channel).declare()
        self.channel._expires[queue.name] = 5000
        client, pipeline = self._recording_batch_client()
        producer = Producer(self.channel, serializer='json')

        with producer.batch():
            producer.publish(
                {'event': 1},
                exchange='',
                routing_key=queue.name,
            )

        assert pipeline.lpush.call_args_list[0] == call(queue.name, ANY)
        assert pipeline.pexpire.call_count == len(
            self.channel.priority_steps) + 1
        pipeline.pexpire.assert_any_call(
            self.channel._wake_key(queue.name), 5000)
        client.pipeline.assert_called_once_with(transaction=False)

    def test_publish_batch_flush_failure_is_not_retried_and_cleans_up(self):
        self.channel.queue_declare('batch-after-failure')
        client, pipeline = self._recording_batch_client()
        pipeline.execute.side_effect = RuntimeError('response lost')
        producer = Producer(self.channel, serializer='json')

        with pytest.raises(
            BatchPublishError,
            match='delivery is uncertain',
        ) as exc_info:
            with producer.batch():
                producer.publish(
                    {'event': 1},
                    exchange='',
                    routing_key='batch-failure',
                )

        pipeline.execute.assert_called_once_with()
        pipeline.reset.assert_called()
        pipeline.__exit__.assert_called_once()
        assert str(exc_info.value.__cause__) == 'response lost'

        pipeline.execute.side_effect = None
        producer.publish(
            {'event': 2},
            exchange='',
            routing_key='batch-after-failure',
        )
        # Published on its own, in a pipeline of its own.
        assert len(client.pipeline.call_args_list) == 2
        assert pipeline.lpush.call_args_list[-2] == call(
            'batch-after-failure', ANY)

    def test_publish_batch_auto_flush_failure_ignores_publish_retry(self):
        _, pipeline = self._recording_batch_client()
        pipeline.execute.side_effect = redis.redis.ConnectionError(
            'response lost',
        )
        producer = Producer(self.channel, serializer='json')

        with pytest.raises(BatchPublishError, match='delivery is uncertain'):
            with producer.batch(max_size=1):
                producer.publish(
                    {'event': 1},
                    exchange='',
                    routing_key='batch-retry',
                    retry=True,
                    retry_policy={'max_retries': 3},
                )

        pipeline.execute.assert_called_once_with()

    def test_publish_batch_command_queueing_failure_cleans_up(self):
        _, pipeline = self._recording_batch_client()
        pipeline.lpush.side_effect = RuntimeError('cannot queue command')
        producer = Producer(self.channel, serializer='json')

        with pytest.raises(RuntimeError, match='cannot queue command'):
            with producer.batch():
                producer.publish(
                    {'event': 1},
                    exchange='',
                    routing_key='batch-command-failure',
                )

        pipeline.execute.assert_not_called()
        pipeline.reset.assert_called()
        pipeline.__exit__.assert_called_once()

    def test_publish_batch_creation_failure_releases_connection(self):
        client = Mock()
        client.pipeline.side_effect = RuntimeError('cannot create pipeline')
        released = False

        @contextmanager
        def acquire():
            nonlocal released
            try:
                yield client
            finally:
                released = True

        self.channel.conn_or_acquire = acquire

        with pytest.raises(RuntimeError, match='cannot create pipeline'):
            redis.PublishBatch(self.channel, max_size=10)

        assert released is True

    def test_publish_batch_rejects_commands_outside_publication(self):
        _, pipeline = self._recording_batch_client()
        batch = redis.PublishBatch(self.channel, max_size=10)

        try:
            with pytest.raises(RuntimeError, match='outside publication'):
                batch.add('lpush', 'queue', 'message')
            pipeline.execute.assert_not_called()
        finally:
            batch.close()

    def test_publish_batch_empty_flush_does_not_execute_pipeline(self):
        _, pipeline = self._recording_batch_client()
        batch = redis.PublishBatch(self.channel, max_size=10)

        try:
            batch.flush()
            pipeline.execute.assert_not_called()
        finally:
            batch.close()

    @pytest.mark.parametrize(
        ('finish', 'error'),
        [
            ('discard', 'aborted'),
            ('close', 'closed'),
        ],
    )
    def test_publish_batch_cannot_publish_after_finish(self, finish, error):
        self._recording_batch_client()
        batch = redis.PublishBatch(self.channel, max_size=10)

        getattr(batch, finish)()
        with pytest.raises(RuntimeError, match=error):
            batch.publish(
                self.channel.prepare_message('message'),
                exchange='',
                routing_key='batch-finished',
            )
        batch.close()

    def test_publish_batch_cannot_continue_after_command_queueing_failure(self):
        _, pipeline = self._recording_batch_client()
        pipeline.lpush.side_effect = RuntimeError('cannot queue command')
        batch = redis.PublishBatch(self.channel, max_size=10)
        message = self.channel.prepare_message('message')

        try:
            with pytest.raises(RuntimeError, match='cannot queue command'):
                batch.publish(
                    message,
                    exchange='',
                    routing_key='batch-failure',
                )
            with pytest.raises(BatchPublishError, match='previous failure'):
                batch.publish(
                    message,
                    exchange='',
                    routing_key='batch-after-failure',
                )
        finally:
            batch.close()

    def test_sentinel_inherits_publish_batch_support(self):
        assert issubclass(redis.SentinelChannel, redis.Channel)
        assert redis.SentinelChannel.create_publish_batch is (
            redis.Channel.create_publish_batch
        )
        assert redis.SentinelTransport.implements.batch_publish is True

    def test_tls_uses_batch_capable_redis_transport(self):
        connection = Connection('rediss://localhost:6379/0')
        try:
            producer = Producer(connection)

            assert connection.transport.Channel is redis.Channel
            assert producer.supports_batch_publish is True
        finally:
            connection.close()

    def test_delivery_tag_is_uuid(self):
        seen = set()
        for i in range(100):
            tag = self._get_one_delivery_tag()
            assert tag not in seen
            seen.add(tag)
            with pytest.raises(ValueError):
                int(tag)
            assert len(tag) == 36

    def test_disable_ack_emulation(self):
        conn = Connection(transport=Transport, transport_options={
            'ack_emulation': False,
        })

        chan = conn.channel()
        assert not chan.ack_emulation
        assert chan.QoS == virtual.QoS

    def test_redis_ping_raises(self):
        pool = Mock(name='pool')
        pool_at_init = [pool]
        client = Mock(name='client')

        class XChannel(Channel):

            def __init__(self, *args, **kwargs):
                self._pool = pool_at_init[0]
                super().__init__(*args, **kwargs)

            def _get_client(self):
                return lambda *_, **__: client

        class XTransport(Transport):
            Channel = XChannel

        conn = Connection(transport=XTransport)
        conn.transport.cycle = Mock(name='cycle')
        client.ping.side_effect = RuntimeError()
        with pytest.raises(RuntimeError):
            conn.channel()
        pool.disconnect.assert_called_with()
        pool.disconnect.reset_mock()
        # Ensure that the channel without ensured connection to Redis
        # won't be added to the cycle.
        conn.transport.cycle.add.assert_not_called()
        assert len(conn.transport.channels) == 0

        pool_at_init = [None]
        with pytest.raises(RuntimeError):
            conn.channel()
        pool.disconnect.assert_not_called()

    def test_redis_connection_added_to_cycle_if_ping_succeeds(self):
        """Test should check the connection is added to the cycle only
           if the ping to Redis was finished successfully."""
        # given: mock pool and client
        pool = Mock(name='pool')
        client = Mock(name='client')

        # override channel class with given mocks
        class XChannel(Channel):
            def __init__(self, *args, **kwargs):
                self._pool = pool
                super().__init__(*args, **kwargs)

            def _get_client(self):
                return lambda *_, **__: client

        # override Channel in Transport with given channel
        class XTransport(Transport):
            Channel = XChannel

        # when: create connection with overridden transport
        conn = Connection(transport=XTransport)
        conn.transport.cycle = Mock(name='cycle')
        # create the channel
        chan = conn.channel()
        # then: check if ping was called
        client.ping.assert_called_once()
        # the connection was added to the cycle
        conn.transport.cycle.add.assert_called_once()
        assert len(conn.transport.channels) == 1
        # the channel was flagged as registered into poller
        assert chan._registered

    def test_redis_on_disconnect_channel_only_if_was_registered(self):
        """Test should check if the _on_disconnect method is called only
           if the channel was registered into the poller."""
        # given: mock pool and client
        pool = Mock(name='pool')
        client = Mock(
            name='client',
            ping=Mock(return_value=True)
        )

        # create RedisConnectionMock class
        # for the possibility to run disconnect method
        class RedisConnectionMock:
            def disconnect(self, *args):
                pass

        # override Channel method with given mocks
        class XChannel(Channel):
            connection_class = RedisConnectionMock

            def __init__(self, *args, **kwargs):
                self._pool = pool
                # counter to check if the method was called
                self.on_disconect_count = 0
                super().__init__(*args, **kwargs)

            def _get_client(self):
                return lambda *_, **__: client

            def _on_connection_disconnect(self, connection):
                # increment the counter when the method is called
                self.on_disconect_count += 1

        # create the channel
        chan = XChannel(Mock(
            _used_channel_ids=[],
            channel_max=1,
            channels=[],
            client=Mock(
                transport_options={},
                hostname="127.0.0.1",
                virtual_host=None, credential_provider=None)))
        # create the _connparams with overridden connection_class
        connparams = chan._connparams(asynchronous=True)
        # create redis.Connection
        redis_connection = connparams['connection_class']()
        # the connection was added to the cycle
        chan.connection.cycle.add.assert_called_once()
        # and the ping was called
        client.ping.assert_called_once()
        # the channel was registered
        assert chan._registered
        # than disconnect the Redis connection
        redis_connection.disconnect()
        # the on_disconnect counter should be incremented
        assert chan.on_disconect_count == 1

    def test_redis__on_disconnect_should_not_be_called_if_not_registered(self):
        """Test should check if the _on_disconnect method is not called because
           the connection to Redis isn't established properly."""
        # given: mock pool
        pool = Mock(name='pool')
        # client mock with ping method which return ConnectionError
        from redis.exceptions import ConnectionError
        client = Mock(
            name='client',
            ping=Mock(side_effect=ConnectionError())
        )

        # create RedisConnectionMock
        # for the possibility to run disconnect method
        class RedisConnectionMock:
            def disconnect(self, *args):
                pass

        # override Channel method with given mocks
        class XChannel(Channel):
            connection_class = RedisConnectionMock

            def __init__(self, *args, **kwargs):
                self._pool = pool
                # counter to check if the method was called
                self.on_disconect_count = 0
                super().__init__(*args, **kwargs)

            def _get_client(self):
                return lambda *_, **__: client

            def _on_connection_disconnect(self, connection):
                # increment the counter when the method is called
                self.on_disconect_count += 1

        # then: exception was risen
        with pytest.raises(ConnectionError):
            # when: create the channel
            chan = XChannel(Mock(
                _used_channel_ids=[],
                channel_max=1,
                channels=[],
                client=Mock(
                    transport_options={},
                    hostname="127.0.0.1",
                    virtual_host=None)))
            # create the _connparams with overridden connection_class
            connparams = chan._connparams(asynchronous=True)
            # create redis.Connection
            redis_connection = connparams['connection_class']()
            # the connection wasn't added to the cycle
            chan.connection.cycle.add.assert_not_called()
            # the ping was called once with the exception
            client.ping.assert_called_once()
            # the channel was not registered
            assert not chan._registered
            # then: disconnect the Redis connection
            redis_connection.disconnect()
            # the on_disconnect counter shouldn't be incremented
            assert chan.on_disconect_count == 0

    def test_redis_disconnect_forwards_keyword_arguments(self):
        # redis-py >= 7.2 passes error details to disconnect() as keyword
        # arguments, e.g. when a health check PING fails.
        from redis.exceptions import ConnectionError

        class RedisConnectionMock:
            def disconnect(self, *args, **kwargs):
                self.disconnect_kwargs = kwargs

        self.channel.connection_class = RedisConnectionMock
        connparams = self.channel._connparams(asynchronous=True)
        redis_connection = connparams['connection_class']()
        error = ConnectionError('Connection closed by server.')

        with patch.object(self.channel, '_on_connection_disconnect') as on_disconnect:
            redis_connection.disconnect(error=error, failure_count=1, health_check_failed=True)

        assert redis_connection.disconnect_kwargs == {
            'error': error, 'failure_count': 1, 'health_check_failed': True,
        }
        on_disconnect.assert_called_once_with(redis_connection)

    def test_get_redis_ConnectionError(self):
        from redis.exceptions import ConnectionError

        from kombu.transport.redis import get_redis_ConnectionError
        connection_error = get_redis_ConnectionError()
        assert connection_error == ConnectionError

    def test_after_fork_cleanup_channel(self):
        from kombu.transport.redis import _after_fork_cleanup_channel
        channel = Mock()
        _after_fork_cleanup_channel(channel)
        channel._after_fork.assert_called_once()

    def test_after_fork(self):
        self.channel._pool = None
        self.channel._after_fork()

        pool = self.channel._pool = Mock(name='pool')
        self.channel._after_fork()
        pool.disconnect.assert_called_with()

    def test_next_delivery_tag(self):
        assert (self.channel._next_delivery_tag() !=
                self.channel._next_delivery_tag())

    def test_do_restore_message(self):
        client = Mock(name='client')
        pl1 = {'body': 'BODY'}
        spl1 = dumps(pl1)
        lookup = self.channel._lookup = Mock(name='_lookup')
        lookup.return_value = {'george', 'elaine'}
        self.channel._do_restore_message(
            pl1, 'ex', 'rkey', client,
        )
        client.rpush.assert_has_calls([
            call('george', spl1), call('elaine', spl1),
        ], any_order=True)

        client = Mock(name='client')
        pl2 = {'body': 'BODY2', 'headers': {'x-funny': 1}}
        headers_after = dict(pl2['headers'], redelivered=True)
        spl2 = dumps(dict(pl2, headers=headers_after))
        self.channel._do_restore_message(
            pl2, 'ex', 'rkey', client,
        )
        client.rpush.assert_any_call('george', spl2)
        client.rpush.assert_any_call('elaine', spl2)

        client.rpush.side_effect = ValueError()
        with patch('kombu.transport.redis.crit') as crit:
            self.channel._do_restore_message(
                pl2, 'ex', 'rkey', client,
            )
            crit.assert_called()

    def test_do_restore_message_connection_error_propagates(self):
        # A connection error while looking up the bindings must reach the
        # restore transaction, so it aborts instead of deleting the message.
        exc_type = self.channel.connection_errors[0]
        self.channel._lookup = Mock(
            name='_lookup', side_effect=exc_type('Timeout reading from socket'),
        )
        pipe = Mock(name='pipe')
        with patch('kombu.transport.redis.crit') as crit:
            with pytest.raises(exc_type, match='Timeout reading from socket'):
                self.channel._do_restore_message(
                    {'body': 'BODY', 'headers': {}}, 'ex', 'rkey', pipe,
                )
        crit.assert_not_called()
        pipe.rpush.assert_not_called()
        pipe.lpush.assert_not_called()

    def test_do_restore_message_other_error_logged_with_payload(self):
        payload = {'body': 'BODY', 'headers': {}}
        self.channel._lookup = Mock(
            name='_lookup', side_effect=ValueError('bad binding'),
        )
        pipe = Mock(name='pipe')
        with patch('kombu.transport.redis.crit') as crit:
            self.channel._do_restore_message(payload, 'ex', 'rkey', pipe)
        crit.assert_called_once_with(
            'Could not restore message: %r', payload, exc_info=True,
        )
        pipe.rpush.assert_not_called()

    def _stored_unacked_transaction(self, stored):
        # Like redis-py's ``Redis.transaction``: the queued commands are only
        # sent (EXEC) when the callable returns without raising.
        def transaction(func, *watches):
            queued = []
            pipe = Mock(name='pipe')

            def queue(command):
                queued.append(command)
                return pipe

            pipe.hget.side_effect = lambda key, tag: stored[key].get(tag)
            pipe.hdel.side_effect = lambda key, tag: queue(
                lambda: stored[key].pop(tag, None))
            pipe.zrem.side_effect = lambda key, tag: queue(
                lambda: stored[key].pop(tag, None))
            pipe.rpush.side_effect = lambda key, value: queue(
                lambda: stored.setdefault(key, []).append(value))
            pipe.lpush.side_effect = lambda key, value: queue(
                lambda: stored.setdefault(key, []).insert(0, value))
            func(pipe)
            for command in queued:
                command()
        return transaction

    def _stored_unacked_message(self, tag):
        message = [{'body': 'BODY', 'headers': {}, 'properties': {
            'delivery_info': {}}}, 'ex', 'rkey']
        stored = {
            self.channel.unacked_key: {tag: dumps(message)},
            self.channel.unacked_index_key: {tag: 1.0},
        }
        client = self.channel._create_client = Mock(name='client')
        client.return_value.transaction.side_effect = (
            self._stored_unacked_transaction(stored))
        return stored, dumps(message)

    def test_restore_keeps_unacked_message_on_connection_error(self):
        stored, raw = self._stored_unacked_message('tag1')
        exc_type = self.channel.connection_errors[0]
        self.channel._lookup = Mock(
            name='_lookup', side_effect=exc_type('Timeout reading from socket'),
        )
        message = Mock(name='message', delivery_tag='tag1')
        with patch('kombu.transport.redis.crit') as crit:
            with pytest.raises(exc_type, match='Timeout reading from socket'):
                self.channel._restore(message)
        crit.assert_not_called()
        assert stored[self.channel.unacked_key] == {'tag1': raw}

    def test_restore_by_tag_keeps_unacked_message_on_connection_error(self):
        stored, raw = self._stored_unacked_message('tag1')
        exc_type = self.channel.connection_errors[0]
        self.channel._lookup = Mock(
            name='_lookup', side_effect=exc_type('Timeout reading from socket'),
        )
        with patch('kombu.transport.redis.crit') as crit:
            with pytest.raises(exc_type, match='Timeout reading from socket'):
                self.channel.qos.restore_by_tag('tag1', leftmost=True)
        crit.assert_not_called()
        assert stored[self.channel.unacked_key] == {'tag1': raw}
        assert stored[self.channel.unacked_index_key] == {'tag1': 1.0}

    def test_restore_by_tag_requeues_when_lookup_succeeds(self):
        stored, raw = self._stored_unacked_message('tag1')
        self.channel._lookup = Mock(name='_lookup', return_value=['work'])
        self.channel.qos.restore_by_tag('tag1')
        assert stored[self.channel.unacked_key] == {}
        assert stored[self.channel.unacked_index_key] == {}
        requeued = loads(stored[self.channel._q_for_pri('work', 0)][0])
        assert requeued['body'] == 'BODY'
        assert requeued['headers']['redelivered'] is True

    def test_do_restore_message_celery(self):
        # Payload value from real Celery project
        payload = {
            "body": base64.b64encode(dumps([
                [],
                {},
                {
                    "callbacks": None,
                    "errbacks": None,
                    "chain": None,
                    "chord": None,
                },
            ]).encode()).decode(),
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": {
                "lang": "py",
                "task": "common.tasks.test_task",
                "id": "980ad2bf-104c-4ce0-8643-67d1947173f6",
                "shadow": None,
                "eta": None,
                "expires": None,
                "group": None,
                "group_index": None,
                "retries": 0,
                "timelimit": [None, None],
                "root_id": "980ad2bf-104c-4ce0-8643-67d1947173f6",
                "parent_id": None,
                "argsrepr": "()",
                "kwargsrepr": "{}",
                "origin": "gen3437@Desktop",
                "ignore_result": False,
            },
            "properties": {
                "correlation_id": "980ad2bf-104c-4ce0-8643-67d1947173f6",
                "reply_to": "512f2489-ca40-3585-bc10-9b801a981782",
                "delivery_mode": 2,
                "delivery_info": {
                    "exchange": "",
                    "routing_key": "celery",
                },
                "priority": 3,
                "body_encoding": "base64",
                "delivery_tag": "badb725e-9c3e-45be-b0a4-07e44630519f",
            },
        }
        result_payload = copy.deepcopy(payload)
        result_payload['headers']['redelivered'] = True
        result_payload['properties']['delivery_info']['redelivered'] = True
        queue = 'celery'

        client = Mock(name='client')
        lookup = self.channel._lookup = Mock(name='_lookup')
        lookup.return_value = [queue]

        self.channel._do_restore_message(
            payload, 'exchange', 'routing_key', client,
        )

        client.rpush.assert_called_with(self.channel._q_for_pri(queue, 3),
                                        dumps(result_payload))

    def test_restore_no_messages(self):
        message = Mock(name='message')

        with patch('kombu.transport.redis.loads') as loads:
            def transaction_handler(restore_transaction, unacked_key):
                assert unacked_key == self.channel.unacked_key
                pipe = Mock(name='pipe')
                pipe.hget.return_value = None

                restore_transaction(pipe)

                pipe.multi.assert_called_once_with()
                pipe.hdel.assert_called_once_with(
                        unacked_key, message.delivery_tag)
                loads.assert_not_called()

            client = self.channel._create_client = Mock(name='client')
            client = client()
            client.transaction.side_effect = transaction_handler
            self.channel._restore(message)
            client.transaction.assert_called()

    def test_restore_messages(self):
        message = Mock(name='message')

        with patch('kombu.transport.redis.loads') as loads:

            def transaction_handler(restore_transaction, unacked_key):
                assert unacked_key == self.channel.unacked_key
                restore = self.channel._do_restore_message = Mock(
                    name='_do_restore_message',
                )
                result = Mock(name='result')
                loads.return_value = 'M', 'EX', 'RK'
                pipe = Mock(name='pipe')
                pipe.hget.return_value = result

                restore_transaction(pipe)

                loads.assert_called_with(result)
                pipe.multi.assert_called_once_with()
                pipe.hdel.assert_called_once_with(
                        unacked_key, message.delivery_tag)
                loads.assert_called()
                restore.assert_called_with('M', 'EX', 'RK', pipe, False)

            client = self.channel._create_client = Mock(name='client')
            client = client()
            client.transaction.side_effect = transaction_handler
            self.channel._restore(message)

    def test_qos_restore_visible(self):
        client = self.channel._create_client = Mock(name='client')
        client = client()

        def pipe(*args, **kwargs):
            return Pipeline(client)
        client.pipeline = pipe
        client.zrange.return_value = [
            (1, 10),
            (2, 20),
            (3, 30),
        ]
        qos = redis.QoS(self.channel)
        restore = qos.restore_by_tag = Mock(name='restore_by_tag')
        qos._vrestore_count = 1
        qos.restore_visible()
        client.zrange.assert_not_called()
        assert qos._vrestore_count == 2

        qos._vrestore_count = 0
        qos.restore_visible()
        restore.assert_has_calls([
            call(1, client), call(2, client), call(3, client),
        ])
        assert qos._vrestore_count == 1

        qos._vrestore_count = 0
        restore.reset_mock()
        client.zrange.return_value = []
        qos.restore_visible()
        restore.assert_not_called()
        assert qos._vrestore_count == 1

        qos._vrestore_count = 0
        client.setnx.side_effect = redis.MutexHeld()
        qos.restore_visible()

    def test_qos_restore_visible_falls_back_to_zrevrangebyscore(self):
        # Redis < 6.2 rejects ``ZRANGE ... BYSCORE REV`` (#2819).
        client = self.channel._create_client = Mock(name='client')
        client = client()
        client.zrange.side_effect = self.channel.ResponseError(
            'value is not an integer or out of range')
        client.zrevrangebyscore.return_value = [(1, 10), (2, 20)]
        qos = redis.QoS(self.channel)
        restore = qos.restore_by_tag = Mock(name='restore_by_tag')
        qos._vrestore_count = 0

        qos.restore_visible(start=0, num=10)

        client.zrevrangebyscore.assert_called_once_with(
            qos.unacked_index_key, ANY, 0,
            start=0, num=10, withscores=True)
        restore.assert_has_calls([call(1, client), call(2, client)])

    def test_qos_restore_visible_stores_the_process_token_in_the_lock(self):
        client = self.channel._create_client = Mock(name='client')
        client = client()
        client.zrange.return_value = []

        with patch('kombu.transport.redis.Mutex') as Mutex:
            redis.QoS(self.channel).restore_visible()
            # a consumer that reconnected has a new channel and a new QoS
            redis.QoS(self.channel).restore_visible()

        tokens = [c.kwargs['token'] for c in Mutex.call_args_list]
        assert tokens == [redis._restore_lock_token()] * 2
        assert tokens[0]

    def test_restore_lock_token_is_per_process(self):
        token = redis._restore_lock_token()
        assert redis._restore_lock_token() == token

        with patch('kombu.transport.redis.os.getpid', return_value=-1):
            child = redis._restore_lock_token()
            assert child != token
            assert redis._restore_lock_token() == child
        assert redis._restore_lock_token() == token

    def test_restore_lock_token_is_the_same_for_two_threads(self):
        # Both threads miss the token and are making their own before
        # either stores one.
        barrier = threading.Barrier(2, timeout=5)
        made = iter(['first', 'second'])

        def uuid():
            barrier.wait()
            return next(made)

        tokens = []
        with patch.dict(redis._restore_lock_tokens, clear=True), \
                patch('kombu.transport.redis.uuid', uuid):
            threads = [
                threading.Thread(
                    target=lambda: tokens.append(redis._restore_lock_token()))
                for _ in range(2)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(5)
            assert len(tokens) == 2
            assert tokens[0] == tokens[1]
            assert redis._restore_lock_token() == tokens[0]

    def test_qos_restore_visible_interval_throttles(self):
        client = self.channel._create_client = Mock(name='client')
        client = client()

        def pipe(*args, **kwargs):
            return Pipeline(client)
        client.pipeline = pipe
        client.zrange.return_value = []
        qos = redis.QoS(self.channel)
        qos.restore_by_tag = Mock(name='restore_by_tag')

        # interval=3 -> only the 1st and 4th calls perform an actual scan.
        qos._vrestore_count = 0
        qos.restore_visible(interval=3)
        client.zrange.assert_called_once()
        client.zrange.reset_mock()

        qos.restore_visible(interval=3)   # 2nd call -> skip
        qos.restore_visible(interval=3)   # 3rd call -> skip
        client.zrange.assert_not_called()

        qos.restore_visible(interval=3)   # 4th call -> scan
        client.zrange.assert_called_once()

    def test_qos_restore_visible_zero_interval_no_zerodivision(self):
        client = self.channel._create_client = Mock(name='client')
        client = client()

        def pipe(*args, **kwargs):
            return Pipeline(client)
        client.pipeline = pipe
        client.zrange.return_value = []
        qos = redis.QoS(self.channel)
        qos.restore_by_tag = Mock(name='restore_by_tag')

        # interval=0 must not raise ZeroDivisionError and scans on every call.
        qos._vrestore_count = 0
        qos.restore_visible(interval=0)
        qos.restore_visible(interval=0)
        assert client.zrange.call_count == 2

    def test_qos_restore_visible_uses_zrange_byscore_rev(self):
        """Regression test for #2050.

        ``ZREVRANGEBYSCORE`` is deprecated since Redis 6.2 and is not
        implemented by every Redis-compatible server, so ``restore_visible``
        must issue the equivalent ``ZRANGE ... BYSCORE REV`` query.  With
        ``REV`` the first bound is the highest score, so the bounds keep the
        ``(ceil, 0)`` order of the old command.
        """
        client = self.channel._create_client = Mock(name='client')
        client = client()

        def pipe(*args, **kwargs):
            return Pipeline(client)
        client.pipeline = pipe
        client.zrange.return_value = [(1, 10)]

        qos = redis.QoS(self.channel)
        restore = qos.restore_by_tag = Mock(name='restore_by_tag')
        qos._vrestore_count = 0
        with patch('kombu.transport.redis.time', return_value=1000000.0):
            qos.restore_visible(start=0, num=10)

        client.zrevrangebyscore.assert_not_called()
        client.zrange.assert_called_once_with(
            qos.unacked_index_key, 1000000.0 - qos.visibility_timeout, 0,
            desc=True, byscore=True, offset=0, num=10, withscores=True,
        )
        restore.assert_called_once_with(1, client)

    def test_qos_restore_visible_without_limit(self):
        # ``unacked_restore_limit`` defaults to None, which the poller passes
        # through as ``num=None``.  redis-py raises DataError when only one
        # of ``offset``/``num`` is given, so both must be passed as None,
        # which it treats as "no LIMIT clause".
        client = self.channel._create_client = Mock(name='client')
        client = client()

        def pipe(*args, **kwargs):
            return Pipeline(client)
        client.pipeline = pipe
        client.zrange.return_value = []

        qos = redis.QoS(self.channel)
        qos.restore_by_tag = Mock(name='restore_by_tag')
        qos._vrestore_count = 0
        with patch('kombu.transport.redis.time', return_value=1000000.0):
            qos.restore_visible(num=None)

        client.zrange.assert_called_once_with(
            qos.unacked_index_key, 1000000.0 - qos.visibility_timeout, 0,
            desc=True, byscore=True, offset=None, num=None, withscores=True,
        )

    def test_basic_consume_when_fanout_queue(self):
        self.channel.exchange_declare(exchange='txconfan', type='fanout')
        self.channel.queue_declare(queue='txconfanq')
        self.channel.queue_bind(queue='txconfanq', exchange='txconfan')

        assert 'txconfanq' in self.channel._fanout_queues
        self.channel.basic_consume('txconfanq', False, None, 1)
        assert 'txconfanq' in self.channel.active_fanout_queues
        assert self.channel._fanout_to_queue.get('txconfan') == 'txconfanq'

    def test_priority_cycle_preserves_queue_order(self):
        """Regression test for https://github.com/celery/kombu/issues/801.

        The priority queue_order_strategy relies on active_queues preserving
        insertion order so that the queue cycle matches the order queues were
        consumed.

        Queue names are chosen so that alphabetical order (high, low, medium)
        differs from the intended consumption order (high, medium, low),
        ensuring the test fails if ordering is lost.
        """
        with Connection(
            transport=Transport,
            transport_options={
                'queue_order_strategy': 'priority',
                'fanout_patterns': True,
            },
        ) as conn:
            channel = conn.default_channel
            queues = ['priority.high', 'priority.medium', 'priority.low']
            for queue in queues:
                channel.exchange_declare(exchange=queue)
                channel.queue_declare(queue=queue)
                channel.queue_bind(queue=queue, exchange=queue, routing_key=queue)
            for queue in queues:
                channel.basic_consume(queue, False, None, queue)
            assert channel._queue_cycle.items == queues

    def test_basic_cancel_unknown_delivery_tag(self):
        assert self.channel.basic_cancel('txaseqwewq') is None

    def test_subscribe_no_queues(self):
        self.channel.subclient = Mock()
        self.channel.active_fanout_queues.clear()
        self.channel._subscribe()
        self.channel.subclient.subscribe.assert_not_called()

    def test_subscribe(self):
        self.channel.subclient = Mock()
        self.channel.active_fanout_queues.add('a')
        self.channel.active_fanout_queues.add('b')
        self.channel._fanout_queues.update(a=('a', ''), b=('b', ''))

        self.channel._subscribe()
        self.channel.subclient.psubscribe.assert_called()
        s_args, _ = self.channel.subclient.psubscribe.call_args
        assert sorted(s_args[0]) == ['/{db}.a', '/{db}.b']

        self.channel.subclient.connection._sock = None
        self.channel._subscribe()
        self.channel.subclient.connection.connect.assert_called_with()

    def test_handle_unsubscribe_message(self):
        from redis.client import PubSub

        # a real PubSub, so that redis-py's own bookkeeping is exercised
        pool = Mock(name='pool')
        pool.get_encoder.return_value = redis.redis.Redis().get_encoder()
        s = PubSub(connection_pool=pool)
        s.psubscribe(['a', 'b'])
        s.punsubscribe(['a', 'b'])
        assert s.subscribed

        payload = self.channel._handle_message(s, [b'punsubscribe', b'a', 1])
        assert payload == {
            'type': b'punsubscribe', 'pattern': None, 'channel': b'a',
            'data': 1,
        }
        assert s.subscribed
        assert self.channel._handle_message(s, [b'punsubscribe', b'b', 0])
        assert not s.subscribed

    def test_handle_pmessage_message(self):
        res = self.channel._handle_message(
            self.channel.subclient,
            ['pmessage', 'pattern', 'channel', 'data'],
        )
        assert res == {
            'type': 'pmessage',
            'pattern': 'pattern',
            'channel': 'channel',
            'data': 'data',
        }

    def test_handle_message(self):
        res = self.channel._handle_message(
            self.channel.subclient,
            ['type', 'channel', 'data'],
        )
        assert res == {
            'type': 'type',
            'pattern': None,
            'channel': 'channel',
            'data': 'data',
        }

    def test_brpop_start_but_no_queues(self):
        assert self.channel._brpop_start() is None

    def test_brpop_start_records_send_time(self):
        self.channel._queue_cycle = Mock(name='queue_cycle')
        self.channel._queue_cycle.consume.return_value = ['a_queue']
        with patch('kombu.transport.redis.monotonic', return_value=42.0):
            self.channel._brpop_start()
        assert self.channel._in_poll is self.channel.client.connection
        assert self.channel._brpop_sent_at == 42.0

    def test_brpop_start_keeps_pending_command_after_health_retry(self):
        self.channel._queue_cycle = Mock()
        self.channel._queue_cycle.consume.return_value = ['queue']
        connection = self.channel.client.connection
        connection.send_command = Mock(side_effect=lambda *args: (
            self.channel._on_connection_disconnect(connection)))

        self.channel._brpop_start()

        assert self.channel._in_poll is connection

    def test_brpop_health_drop_resets_in_poll(self):
        """Dropping a stale BRPOP connection lets the next tick resend it.

        The disconnect hook clears ``_in_poll``, so ``_register_BRPOP``
        registers the new socket and issues a fresh BRPOP.
        """
        self.channel._queue_cycle = Mock(name='queue_cycle')
        self.channel._queue_cycle.consume.return_value = ['a_queue']
        self.channel.connection.cycle = Mock(name='cycle')
        connection = self.channel.client.connection
        with patch('kombu.transport.redis.monotonic', return_value=0.0):
            self.channel._brpop_start()
        connection.disconnect = Mock(
            side_effect=lambda: self.channel._on_connection_disconnect(
                connection))
        poller = redis.MultiChannelPoller()
        poller._channels = [self.channel]

        with patch('kombu.transport.redis.monotonic', return_value=1000.0), \
                patch('kombu.transport.redis._socket_readable',
                      return_value=False):
            poller.maybe_check_brpop_health()

        connection.disconnect.assert_called_once_with()
        assert self.channel._in_poll is None
        self.channel.connection.cycle._on_connection_disconnect \
            .assert_called_once_with(connection)

    def test_receive(self):
        s = self.channel.subclient = Mock()
        self.channel._fanout_to_queue['a'] = 'b'
        self.channel.connection._deliver = Mock(name='_deliver')
        message = {
            'body': 'hello',
            'properties': {
                'delivery_tag': 1,
                'delivery_info': {'exchange': 'E', 'routing_key': 'R'},
            },
        }
        s.parse_response.return_value = ['message', 'a', dumps(message)]
        self.channel._receive_one(self.channel.subclient)
        self.channel.connection._deliver.assert_called_once_with(
            message, 'b',
        )

    def test_unsubscribe_from(self):
        self.channel.subclient = Mock()
        self.channel._fanout_queues = {'a': ('a', '')}

        self.channel._unsubscribe_from('a')
        self.channel.subclient.punsubscribe.assert_called_once_with(
            ['/{db}.a'])
        self.channel.subclient.unsubscribe.assert_not_called()

        # nothing to do without a live subscription connection
        self.channel.subclient.connection._sock = None
        self.channel._unsubscribe_from('a')
        self.channel.subclient.punsubscribe.assert_called_once()

    def test_receive_final_unsubscribe_reply_is_ignored(self):
        s = self.channel.subclient = Mock()
        self.channel.connection._deliver = Mock(name='_deliver')
        s.parse_response.return_value = ['punsubscribe', '/{db}.a', 0]

        assert self.channel._receive_one(s) is None
        s.handle_message.assert_called_once_with(['punsubscribe', '/{db}.a', 0])
        self.channel.connection._deliver.assert_not_called()

    def test_receive_raises_for_connection_error(self):
        self.channel._in_listen = True
        s = self.channel.subclient = Mock()
        s.parse_response.side_effect = KeyError('foo')

        with pytest.raises(KeyError):
            self.channel._receive_one(self.channel.subclient)
        assert not self.channel._in_listen

    def test_receive_empty(self):
        s = self.channel.subclient = Mock()
        s.parse_response.return_value = None

        assert self.channel._receive_one(self.channel.subclient) is None

    def test_receive_different_message_Type(self):
        s = self.channel.subclient = Mock()
        s.parse_response.return_value = ['message', '/foo/', 0, 'data']

        assert self.channel._receive_one(self.channel.subclient) is None

    def test_receive_invalid_response_type(self):
        s = self.channel.subclient = Mock()
        for resp in ['foo', None]:
            s.parse_response.return_value = resp
            assert self.channel._receive_one(self.channel.subclient) is None

    def test_receive_connection_has_gone(self):
        def _receive_one(c):
            c.connection = None
            _receive_one.called = True
            return True

        _receive_one.called = False
        self.channel._receive_one = _receive_one

        assert self.channel._receive()
        assert _receive_one.called

    def test_brpop_read_raises(self):
        c = self.channel.client = Mock()
        c.parse_response.side_effect = KeyError('foo')

        with pytest.raises(KeyError):
            self.channel._brpop_read()

        c.connection.disconnect.assert_called_with()

    def _consume(self, name, no_ack=False):
        channel = self.channel
        channel.exchange_declare(name)
        channel.queue_declare(name)
        channel.queue_bind(name, name, name)
        callback = Mock(name='callback')
        channel.basic_consume(name, no_ack, callback, name)
        channel.client.hashes[channel.unacked_key].clear()
        return channel, callback

    def _publish(self, channel, name, body='task'):
        channel.basic_publish(channel.prepare_message(body), name, name)

    @pytest.mark.parametrize('killed', [True, False])
    def test_popped_message_is_recorded_once_before_delivery(self, killed):
        # A consumer killed right after Redis hands it a message leaves the
        # message in ``unacked``, where the visibility timeout restores it
        # (#305).  ``_deliver`` raising stands in for the kill.
        channel, callback = self._consume(f'recorded-{killed}')
        self._publish(channel, f'recorded-{killed}')
        channel.qos.pipe_or_acquire = Mock(name='pipe_or_acquire')
        if killed:
            channel.connection._deliver = Mock(side_effect=SystemExit)

        channel._brpop_start()
        try:
            channel._brpop_read()
        except SystemExit:
            assert killed

        (tag, raw), = channel.client.hashes[channel.unacked_key].items()
        payload, exchange, routing_key = loads(raw)
        assert payload['properties']['delivery_tag'] == tag
        assert routing_key == f'recorded-{killed}'
        # The QoS doesn't write it again.
        channel.qos.pipe_or_acquire.assert_not_called()
        assert (tag in channel.qos._delivered) is not killed
        assert not channel.qos._recorded
        channel.qos._delivered.clear()

    @pytest.mark.parametrize('by_keyword', [True, False])
    def test_consumer_records_the_message_unless_no_ack(self, by_keyword):
        name = f'consume-no-ack-{by_keyword}'
        channel, _ = self._consume(name)
        unacked = channel.client.hashes[channel.unacked_key]
        # Only the pop may write the record: a second write by the QoS
        # raises on this mock.
        channel.qos.pipe_or_acquire = Mock(name='pipe_or_acquire')

        # _consume() consumed with acks, so each step changes the queue's
        # mark, and a mark left over from the consumer before would show.
        for no_ack in (True, False):
            channel.basic_cancel(name)
            if by_keyword:
                channel.basic_consume(queue=name, no_ack=no_ack,
                                      callback=Mock(), consumer_tag=name)
            else:
                channel.basic_consume(name, no_ack, Mock(), name)
            self._publish(channel, name)

            channel._brpop_start()
            try:
                channel._brpop_read()
            except redis._CommandSent:
                # Woken from the wait on the wake list: the pop comes next.
                channel._brpop_read()

            assert bool(unacked) is not no_ack
            unacked.clear()
            channel.qos._delivered.clear()

    def test_basic_consume_requires_no_ack(self):
        with pytest.raises(TypeError):
            self.channel.basic_consume('no-ack-missing')

    def test_basic_get_records_the_message_unless_no_ack(self):
        channel, _ = self._consume('basic-get')
        self._publish(channel, 'basic-get', 'one')
        self._publish(channel, 'basic-get', 'two')
        channel.qos.pipe_or_acquire = Mock(name='pipe_or_acquire')

        message = channel.basic_get('basic-get', no_ack=False)
        unacked = channel.client.hashes[channel.unacked_key]
        assert list(unacked) == [message.delivery_tag]
        assert message.delivery_tag in channel.qos._delivered
        channel.qos.pipe_or_acquire.assert_not_called()

        unacked.clear()
        message = channel.basic_get('basic-get', no_ack=True)
        assert message is not None
        assert message.delivery_tag not in channel.qos._delivered
        assert not unacked
        channel.qos._delivered.clear()

    def test_basic_get_keeps_no_state_when_the_message_fails(self):
        channel, _ = self._consume('get-fails')
        self._publish(channel, 'get-fails')

        with patch.object(channel, 'Message', side_effect=KeyError('x')):
            with pytest.raises(KeyError):
                channel.basic_get('get-fails', no_ack=False)

        assert not channel.qos._recorded
        # The record stays for the visibility timeout.
        assert len(channel.client.hashes[channel.unacked_key]) == 1

    @pytest.mark.parametrize('path', ['consume', 'basic_get', 'killed'])
    def test_tag_the_script_read_differently_is_recorded_again(self, path):
        # If the script ever read another tag than kombu does, an ack would
        # leave the script's record behind, to be restored forever.
        channel, callback = self._consume(f'odd-tag-{path}')
        self._publish(channel, f'odd-tag-{path}')
        load = channel._load_popped

        def other_tag(item, tag):
            payload = load(item, tag)
            payload['properties']['delivery_tag'] = 'kombu-tag'
            return payload

        channel._load_popped = other_tag
        if path == 'killed':
            channel.connection._deliver = Mock(side_effect=SystemExit)
        unacked = channel.client.hashes[channel.unacked_key]
        remove = channel.qos._remove_from_indices = Mock(
            wraps=channel.qos._remove_from_indices)
        with patch('kombu.transport.redis.warning') as warning:
            if path == 'basic_get':
                channel.basic_get(f'odd-tag-{path}', no_ack=False)
            else:
                channel._brpop_start()
                try:
                    channel._brpop_read()
                except SystemExit:
                    pass

        warning.assert_called_once()
        assert not channel.qos._recorded
        if path == 'killed':
            # Killed before the QoS recorded it: the script's record stays.
            assert list(unacked) != ['kombu-tag']
            assert len(unacked) == 1
        else:
            # Recorded under kombu's tag, and the script's record dropped
            # in the same transaction.
            assert list(unacked) == ['kombu-tag']
            assert 'kombu-tag' in channel.qos._delivered
            (_, pipe), = (c.args for c in remove.call_args_list)
            assert pipe is not None
        channel.qos._delivered.clear()

    def test_restore_pushes_a_wake_token(self):
        # Every restore (reject with requeue, recover, the visibility
        # timeout, shutdown) goes through ``_do_restore_message``.
        channel, _ = self._consume('wake-restore')
        payload = channel.prepare_message('task')
        pipe = Mock(name='pipe')

        channel._do_restore_message(
            payload, 'wake-restore', 'wake-restore', pipe)

        wake = channel._wake_key('wake-restore')
        pipe.rpush.assert_called_once_with('wake-restore', ANY)
        pipe.lpush.assert_called_once_with(wake, 1)
        pipe.lpush.return_value.ltrim.assert_called_once_with(wake, 0, 0)

    @pytest.mark.parametrize('remove', ['queue_delete', 'queue_purge'])
    def test_queue_removal_removes_the_wake_list(self, remove):
        name = f'wake-{remove}'
        channel, _ = self._consume(name)
        self._publish(channel, name)
        assert channel._wake_key(name) in channel.client.queues

        getattr(channel, remove)(name)

        assert channel._wake_key(name) not in channel.client.queues

    @pytest.mark.parametrize('token', [True, False])
    def test_idle_consumer_waits_on_the_wake_lists(self, token):
        name = f'idle-{token}'
        channel, callback = self._consume(name)
        channel.client.connection.send_command = Mock(
            wraps=channel.client.connection.send_command)
        send = channel.client.connection.send_command
        parse = channel.client.parse_response = Mock(
            wraps=channel.client.parse_response)

        channel._brpop_start()
        # An empty pop: the wait is sent right away.
        with pytest.raises(redis._CommandSent):
            channel._brpop_read()
        assert send.call_args == call('BLPOP', channel._wake_key(name), 1)
        self._publish(channel, name)
        if not token:
            # A publisher without the wake list pushes no token: the wait
            # times out instead.
            channel.client.queues[channel._wake_key(name)].get_nowait()
        parse.reset_mock()

        # Woken: the pop is sent right away, but its reply read only on
        # the next call, so the event loop never blocks on it.
        with pytest.raises(Empty) as exc_info:
            channel._brpop_read()
        assert (exc_info.type is redis._CommandSent) is token
        parse.assert_called_once()
        assert send.call_args[0][0] == 'EVALSHA'
        callback.assert_not_called()
        assert channel._brpop_read()

        callback.assert_called_once()
        # The script found the queue empty after this pop: wait next.
        assert channel._wait_for_wake
        channel.qos._delivered.clear()

    @pytest.mark.parametrize('case', ['credit gone', 'restored',
                                      'popped again', 'no_ack', 'overdue'])
    def test_reply_without_credit_puts_the_message_back(self, case):
        # Held until credit returns, or past the visibility timeout, a
        # recorded message could also be put back by a restore, and be
        # delivered twice.
        name = f'put-back-{case}'
        channel, callback = self._consume(name, no_ack=case == 'no_ack')
        self._publish(channel, name, 'first')
        self._publish(channel, name, 'second')
        channel._brpop_start()
        client = channel.client
        unacked = client.hashes[channel.unacked_key]
        wake = client.queues[channel._wake_key(name)]

        def pop(*args, pop=client.pop_unacked):
            reply = pop(*args)
            wake.queue.clear()
            if case in ('restored', 'popped again'):
                # A restore puts it back before the reply is read.
                client.hdel(channel.unacked_key, reply[2])
                client.sets[channel.unacked_index_key].discard(reply[2])
                client.queues[name].queue.appendleft(reply[1])
            if case == 'popped again':
                # Another consumer pops it, and records the same tag.
                pop(keys=args[0], args=[args[1][0] + 1, *args[1][1:]])
                wake.queue.clear()
            return reply

        client.pop_unacked = pop
        if case == 'overdue':
            channel._brpop_sent_at -= channel.visibility_timeout

        with patch.object(channel.qos, 'can_consume',
                          return_value=case == 'overdue'):
            with pytest.raises(Empty):
                channel._brpop_read()

        callback.assert_not_called()
        if case == 'popped again':
            # The other consumer's record stays, and the message isn't
            # queued again.
            assert len(unacked) == 1
            assert client.queues[name].qsize() == 1
            assert not wake.qsize()
            return
        assert not unacked
        # Back where it was, once: the next pop gets it.
        assert client.queues[name].qsize() == 2
        assert wake.qsize() == (case != 'restored')
        channel._brpop_start()
        assert channel._brpop_read()
        body = callback.call_args[0][0].body
        assert (body.decode() if isinstance(body, bytes) else body) == 'first'
        channel.qos._delivered.clear()

    @pytest.mark.parametrize('closing', [True, False])
    def test_woken_consumer_pops_only_with_credit(self, closing):
        channel, callback = self._consume(f'woken-{closing}')
        channel._wait_for_wake = True
        channel._brpop_start()
        channel._closing = closing
        channel.client.connection.send_command = Mock()

        with patch.object(channel.qos, 'can_consume', return_value=closing):
            with pytest.raises(Empty):
                channel._brpop_read()

        channel.client.connection.send_command.assert_not_called()
        callback.assert_not_called()
        assert not channel._wait_for_wake
        assert channel._in_poll is None

    @pytest.mark.parametrize('tag', [b'tag', b''])
    def test_message_that_does_not_load_drops_its_record(self, tag):
        channel = self.channel
        remove = channel.qos._remove_from_indices = Mock(name='remove')

        with pytest.raises(ValueError):
            channel._load_popped(b'{"properties": {}} not json', tag)

        if tag:
            remove.assert_called_once_with('tag')
            remove.return_value.execute.assert_called_once_with()
        else:
            remove.assert_not_called()

    def test_noscript_loads_the_script_again(self):
        channel, _ = self._consume('noscript')
        channel.client.script_load = Mock(name='script_load')
        channel._brpop_start()
        channel.client.parse_response = Mock(
            side_effect=redis.exceptions.NoScriptError('NOSCRIPT'))

        with pytest.raises(Empty):
            channel._brpop_read()

        channel.client.script_load.assert_called_once_with(redis.POP_UNACKED)
        assert not channel._wait_for_wake
        assert channel._in_poll is None

    def test_brpop_read_unblocked_by_a_role_change(self):
        # Redis ends a blocking pop with this reply when the node becomes
        # a replica.  The consumer has to reconnect, as for a lost
        # connection.
        c = self.channel.client = Mock()
        unblocked = ResponseError(
            'UNBLOCKED force unblock from blocking operation, '
            'instance state changed (master -> replica?)')
        c.parse_response.side_effect = unblocked

        with pytest.raises(redis.redis.exceptions.ConnectionError) as exc:
            self.channel._brpop_read()

        assert exc.value.__cause__ is unblocked
        assert 'UNBLOCKED' in str(exc.value)
        assert isinstance(
            exc.value, redis.get_redis_error_classes().connection_errors)
        c.connection.disconnect.assert_called_once_with()

    def test_brpop_read_other_response_errors_are_channel_errors(self):
        c = self.channel.client = Mock()
        c.parse_response.side_effect = ResponseError('WRONGTYPE')

        with pytest.raises(ResponseError):
            self.channel._brpop_read()

        c.connection.disconnect.assert_not_called()

    def test_brpop_read_gives_None(self):
        c = self.channel.client = Mock()
        c.parse_response.return_value = None

        with pytest.raises(redis.Empty):
            self.channel._brpop_read()

    def test_poll_error(self):
        c = self.channel.client = Mock()
        c.parse_response = Mock()
        self.channel._poll_error('BRPOP')

        c.parse_response.assert_called_with(c.connection, 'EVALSHA')

        self.channel._wait_for_wake = True
        self.channel._poll_error('BRPOP')

        c.parse_response.assert_called_with(c.connection, 'BLPOP')

        c.parse_response.side_effect = KeyError('foo')
        with pytest.raises(KeyError):
            self.channel._poll_error('BRPOP')

    def test_poll_error_on_type_LISTEN(self):
        c = self.channel.subclient = Mock()
        c.parse_response = Mock()
        self.channel._poll_error('LISTEN')

        c.parse_response.assert_called_with()

        c.parse_response.side_effect = KeyError('foo')
        with pytest.raises(KeyError):
            self.channel._poll_error('LISTEN')

    def test_put_fanout(self):
        self.channel._in_poll = False
        c = self.channel._create_client = Mock()

        body = {'hello': 'world'}
        self.channel._put_fanout('exchange', body, '')
        c().publish.assert_called_with('/{db}.exchange', dumps(body))

    def test_put_priority(self):
        _, pipeline = self._recording_batch_client()
        msg1 = {'properties': {'priority': 3}}

        self.channel._put('george', msg1)
        assert pipeline.lpush.call_args_list[-2] == call(
            self.channel._q_for_pri('george', 3), dumps(msg1),
        )

        msg2 = {'properties': {'priority': 313}}
        self.channel._put('george', msg2)
        assert pipeline.lpush.call_args_list[-2] == call(
            self.channel._q_for_pri('george', 9), dumps(msg2),
        )

        msg3 = {'properties': {}}
        self.channel._put('george', msg3)
        assert pipeline.lpush.call_args_list[-2] == call(
            self.channel._q_for_pri('george', 0), dumps(msg3),
        )

    @pytest.mark.parametrize('expires', [None, 5000])
    def test_put_uses_a_transaction_only_to_expire_the_queue(self, expires):
        client, pipeline = self._recording_batch_client()
        if expires:
            self.channel._expires['george'] = expires

        self.channel._put('george', {'properties': {}})

        client.pipeline.assert_called_once_with(transaction=bool(expires))
        wake = self.channel._wake_key('george')
        assert pipeline.lpush.call_args_list == [
            call('george', ANY), call(wake, 1)]
        pipeline.lpush.return_value.ltrim.assert_called_once_with(wake, 0, 0)
        assert pipeline.pexpire.call_count == (5 if expires else 0)
        pipeline.execute.assert_called_once_with()

    def test_delete(self):
        x = self.channel
        x._create_client = Mock()
        x._create_client.return_value = x.client
        delete = x.client.delete = Mock()
        srem = x.client.srem = Mock()

        x._delete('queue', 'exchange', 'routing_key', None)
        delete.assert_has_calls([
            call(x._q_for_pri('queue', pri)) for pri in redis.PRIORITY_STEPS
        ])
        member = x.sep.join(['routing_key', '', 'queue'])
        srem.assert_has_calls([
            call(x.keyprefix_queue % ('exchange',), member),
            call(x.keyprefix_binding_permanent % ('exchange',), member),
        ])

    def test_has_queue(self):
        self.channel._create_client = Mock()
        self.channel._create_client.return_value = self.channel.client
        exists = self.channel.client.exists = Mock()
        exists.return_value = True
        assert self.channel._has_queue('foo')
        exists.assert_has_calls([
            call(self.channel._q_for_pri('foo', pri))
            for pri in redis.PRIORITY_STEPS
        ])

        exists.return_value = False
        assert not self.channel._has_queue('foo')

    @pytest.mark.parametrize('prefix', ['', 'prefix_'])
    @pytest.mark.parametrize('existing_priority', [None, *redis.PRIORITY_STEPS])
    def test_has_queue_with_global_keyprefix(self, prefix, existing_priority):
        client = redis.PrefixedStrictRedis(global_keyprefix=prefix)
        self.channel._create_client = Mock(return_value=client)
        commands = []
        existing_keys = set()
        if existing_priority is not None:
            existing_keys.add(
                prefix + self.channel._q_for_pri('foo', existing_priority)
            )

        def execute(pipe):
            assert pipe.transaction
            commands.extend(args for args, _ in pipe.command_stack)
            return [int(args[1] in existing_keys)
                    for args, _ in pipe.command_stack]

        with patch('redis.client.Pipeline.execute', autospec=True,
                   side_effect=execute):
            assert self.channel._has_queue('foo') == (
                existing_priority is not None
            )

        assert commands == [
            ('EXISTS', prefix + self.channel._q_for_pri('foo', pri))
            for pri in self.channel.priority_steps
        ]

    def test_close_when_closed(self):
        self.channel.closed = True
        self.channel.close()

    def test_close_deletes_autodelete_fanout_queues(self):
        self.channel._fanout_queues = {'foo': ('foo', ''), 'bar': ('bar', '')}
        self.channel.auto_delete_queues = ['foo']
        self.channel.queue_delete = Mock(name='queue_delete')

        client = self.channel.client
        self.channel.close()
        self.channel.queue_delete.assert_has_calls([
            call('foo', client=client),
        ])

    @pytest.mark.parametrize('pending', [False, True])
    def test_close_in_fork_skips_autodelete_fanout_queues(self, pending):
        channel = self.channel
        channel._fanout_queues = {'foo': ('foo', '')}
        channel.auto_delete_queues = ['foo']
        channel.queue_delete = Mock()
        client_connection = channel.client.connection
        channel._owner_pid = os.getpid() + 1
        channel._in_poll = client_connection if pending else None
        channel._brpop_read = Mock()
        cycle = channel.connection.cycle

        channel.close()

        channel.queue_delete.assert_not_called()
        channel._brpop_read.assert_not_called()
        assert channel.closed
        assert channel not in cycle._channels
        assert client_connection.disconnected

    def test_close_client_close_raises(self):
        c = self.channel.client = Mock()
        connection = c.connection
        connection.disconnect.side_effect = self.channel.ResponseError()

        self.channel.close()
        connection.disconnect.assert_called_with()

    def test_close_when_in_poll_read_fails(self):
        chan = self.channel
        chan._in_poll = chan.client.connection

        def _brpop_read(**options):
            chan._in_poll = None
            raise chan.connection_errors[0]('connection lost')
        chan._brpop_read = Mock(side_effect=_brpop_read)
        cycle = chan.connection.cycle

        chan.close()

        chan._brpop_read.assert_called_once_with()
        assert chan.closed
        assert chan not in cycle._channels

    def test_close_after_collect_while_server_is_down(self):
        # celery/celery#11054: after a connection error the worker calls
        # collect() and then close().  Deleting the fanout bindings failed
        # while the server was down, which left the channel open, so the
        # close() after the server came back restored unacked messages
        # through the transport collect() had detached.
        chan = self.channel
        chan._fanout_queues = {'foo': ('foo', '')}
        chan.auto_delete_queues = ['foo']
        chan.client
        server_down = True

        def queue_delete(queue, client=None):
            if server_down:
                raise chan.connection_errors[0]('connection lost')
        chan.queue_delete = queue_delete
        transport = chan.connection
        restored_with = []
        chan.qos.restore_unacked_once = Mock(
            side_effect=lambda: restored_with.append(transport.client))

        self.connection.collect()
        server_down = False
        self.connection.close()

        assert chan.closed
        assert restored_with == [self.connection]

    def test_invalid_database_raises_ValueError(self):

        with pytest.raises(ValueError):
            self.channel.connection.client.virtual_host = 'dwqeq'
            self.channel._connparams()

    def test_process_credential_provider(self):
        connparams = {
            "username": "test",
            "password": "test"
        }
        credential_provider = "redis.CredentialProvider"
        self.channel._process_credential_provider(credential_provider, connparams)
        assert "username" not in connparams
        assert "password" not in connparams
        assert "credential_provider" in connparams

        # test with nonexistent provider
        credential_provider = "nonExist.CredentialProvider"
        with pytest.raises(ImportError):
            self.channel._process_credential_provider(credential_provider, connparams)

        # check for ValueError when credential provider is not a subclass of CredentialProvider
        credential_provider = "abc.ABC"
        with pytest.raises(ValueError):
            self.channel._process_credential_provider(credential_provider, connparams)

        # test with provider instance
        class MockCredentialProvider:
            pass

        with patch('kombu.transport.redis.CredentialProvider', new=MockCredentialProvider):
            provider = MockCredentialProvider()
            connparams = {"username": "test", "password": "test"}
            self.channel._process_credential_provider(provider, connparams)
            assert connparams['credential_provider'] is provider
            assert "username" not in connparams

    def test_connparams_allows_slash_in_db(self):
        self.channel.connection.client.virtual_host = '/123'
        assert self.channel._connparams()['db'] == 123

    def test_connparams_db_can_be_int(self):
        self.channel.connection.client.virtual_host = 124
        assert self.channel._connparams()['db'] == 124

    def test_new_queue_with_auto_delete(self):
        redis.Channel._new_queue(self.channel, 'george', auto_delete=False)
        assert 'george' not in self.channel.auto_delete_queues
        redis.Channel._new_queue(self.channel, 'elaine', auto_delete=True)
        assert 'elaine' in self.channel.auto_delete_queues

    def test_connparams_regular_hostname(self):
        self.channel.connection.client.hostname = 'george.vandelay.com'
        assert self.channel._connparams()['host'] == 'george.vandelay.com'

    def test_connparams_username(self):
        self.channel.connection.client.userid = 'kombu'
        assert self.channel._connparams()['username'] == 'kombu'

    def test_connparams_client_credentials(self):
        self.channel.connection.client.hostname = \
            'redis://foo:bar@127.0.0.1:6379/0'
        connection_parameters = self.channel._connparams()

        assert connection_parameters['username'] == 'foo'
        assert connection_parameters['password'] == 'bar'

    def test_connparams_no_credential_provider(self):
        self.channel.connection.client.credential_provider = None
        connection_parameters = self.channel._connparams()
        assert 'credential_provider' not in connection_parameters

    def test_connparams_client_credentials_with_credential_provider_as_kwargs(self):
        self.channel.connection.client.credential_provider = redis.CredentialProvider()
        connection_parameters = self.channel._connparams()
        assert 'username' not in connection_parameters
        assert 'password' not in connection_parameters
        assert 'credential_provider' in connection_parameters

        # test for non existent cred provider
        self.channel.connection.client.credential_provider = "not_exist.CredentialProvider"
        with pytest.raises(ImportError):
            self.channel._connparams()

        # check for ValueError when credential provider is not a subclass of CredentialProvider
        class NonCredentialProvider:
            pass
        self.channel.connection.client.credential_provider = NonCredentialProvider()
        with pytest.raises(ValueError):
            self.channel._connparams()

    def test_connparams_client_credentials_with_credential_provider_as_query_param(self):
        self.channel.connection.client.hostname = \
            'redis://foo:bar@127.0.0.1:6379/0?credential_provider=redis.CredentialProvider'
        connection_parameters = self.channel._connparams()

        assert 'username' not in connection_parameters
        assert 'password' not in connection_parameters
        assert 'credential_provider' in connection_parameters

        self.channel.connection.client.hostname = \
            'redis://foo:bar@127.0.0.1:6379/0?credential_provider=nonexit.CredentialProvider'

        with pytest.raises(ImportError):
            self.channel._connparams()

        # check for ValueError when credential provider is not a subclass of CredentialProvider
        self.channel.connection.client.hostname = \
            'redis://foo:bar@127.0.0.1:6379/0?credential_provider=abc.ABC'

        with pytest.raises(ValueError):
            self.channel._connparams()

    def test_create_client_passes_credential_provider_from_pool(self):
        provider = object()
        client_factory = Mock(name='Client')
        self.channel.Client = client_factory
        self.channel._pool = Mock(connection_kwargs={'credential_provider': provider})
        self.channel._async_pool = Mock(connection_kwargs={'credential_provider': provider})

        self.channel._create_client()
        client_factory.assert_called_with(
            connection_pool=self.channel.pool,
            credential_provider=provider,
        )

        client_factory.reset_mock()
        self.channel._create_client(asynchronous=True)
        client_factory.assert_called_with(
            connection_pool=self.channel.async_pool,
            credential_provider=provider,
        )

    def test_connparams_password_for_unix_socket(self):
        self.channel.connection.client.hostname = \
            'socket://:foo@/var/run/redis.sock'
        connection_parameters = self.channel._connparams()
        password = connection_parameters['password']
        path = connection_parameters['path']
        assert (password, path) == ('foo', '/var/run/redis.sock')
        self.channel.connection.client.hostname = \
            'socket://@/var/run/redis.sock'
        connection_parameters = self.channel._connparams()
        password = connection_parameters['password']
        path = connection_parameters['path']
        assert (password, path) == (None, '/var/run/redis.sock')

    def test_connparams_health_check_interval_not_supported(self):
        # Simulate a legacy/custom connection class that has no **kwargs and
        # therefore genuinely cannot accept health_check_interval.
        class _LegacyConnection:
            def __init__(self, host, port):
                pass

        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection('redis+socket:///tmp/redis.sock') as conn:
                conn.default_channel.connection_class = _LegacyConnection
                connparams = conn.default_channel._connparams()
                assert 'health_check_interval' not in connparams

    def test_connparams_health_check_interval_supported(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection('redis+socket:///tmp/redis.sock') as conn:
                connparams = conn.default_channel._connparams()
                assert connparams['health_check_interval'] == 25

    def test_connparams_includes_client_name_from_transport_options(self):
        # Ensure that when client_name is provided via transport options,
        # it is propagated into the connection parameters used to build
        # the Redis connection/pool.
        with Connection(
            transport=Transport,
            transport_options={'client_name': 'kombu-worker'},
        ) as conn:
            params = conn.default_channel._connparams()
            assert params['client_name'] == 'kombu-worker'

    def test_rotate_cycle_ValueError(self):
        cycle = self.channel._queue_cycle
        cycle.update(['kramer', 'jerry'])
        cycle.rotate('kramer')
        assert cycle.items, ['jerry' == 'kramer']
        cycle.rotate('elaine')

    def test_get_client(self):
        import redis as R
        KombuRedis = redis.Channel._get_client(self.channel)
        assert isinstance(KombuRedis(), R.StrictRedis)

        Rv = getattr(R, 'VERSION', None)
        try:
            R.VERSION = (2, 4, 0)
            with pytest.raises(VersionMismatch):
                redis.Channel._get_client(self.channel)

            # The floor matches requirements/extras/redis.txt: anything
            # below 6.1.0 is refused, 6.1.0 itself is accepted.
            R.VERSION = (5, 3, 0)
            with pytest.raises(VersionMismatch, match='6.1.0 or later'):
                redis.Channel._get_client(self.channel)
            R.VERSION = (6, 1, 0)
            assert redis.Channel._get_client(self.channel)
        finally:
            if Rv is not None:
                R.VERSION = Rv

    def test_get_prefixed_client(self):
        from kombu.transport.redis import PrefixedStrictRedis
        self.channel.global_keyprefix = "test_"
        PrefixedRedis = redis.Channel._get_client(self.channel)
        assert isinstance(PrefixedRedis(), PrefixedStrictRedis)

    def test_get_response_error(self):
        from redis.exceptions import ResponseError
        assert redis.Channel._get_response_error(self.channel) is ResponseError

    def test_avail_client(self):
        self.channel._pool = Mock()
        cc = self.channel._create_client = Mock()
        with self.channel.conn_or_acquire():
            pass
        cc.assert_called_with()

    def test_register_with_event_loop(self):
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {12: 'LISTEN', 13: 'BRPOP'}
        conn = Mock(name='conn')
        conn.client = Mock(name='client', transport_options={})
        loop = Mock(name='loop')
        redis.Transport.register_with_event_loop(transport, conn, loop)
        transport.cycle.on_poll_init.assert_called_with(loop.poller)
        loop.call_repeatedly.assert_has_calls([
            call(10, transport.cycle.maybe_restore_messages),
            call(25, transport.cycle.maybe_check_subclient_health),
            call(25, transport.cycle.maybe_check_brpop_health),
            call(10, transport.cycle.maybe_reauth),
        ])
        loop.on_tick.add.assert_called()
        on_poll_start = loop.on_tick.add.call_args[0][0]

        on_poll_start()
        transport.cycle.on_poll_start.assert_called_with()
        loop.add_reader.assert_has_calls([
            call(12, transport.on_readable, 12),
            call(13, transport.on_readable, 13),
        ])

    def test_register_with_event_loop__restore_interval_from_options(self):
        """A non-default ``unacked_restore_interval`` transport option is
        forwarded as the delay of the periodic restore timer, instead of the
        built-in default of 10 seconds."""
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {}
        conn = Mock(name='conn')
        conn.client = Mock(
            name='client',
            transport_options={'unacked_restore_interval': 5},
        )
        loop = Mock(name='loop')
        redis.Transport.register_with_event_loop(transport, conn, loop)
        loop.call_repeatedly.assert_has_calls([
            call(5, transport.cycle.maybe_restore_messages),
            call(25, transport.cycle.maybe_check_subclient_health),
        ])

    @pytest.mark.parametrize('restore_interval', [0, -5])
    def test_register_with_event_loop__non_positive_interval_falls_back(
            self, restore_interval):
        """A non-positive ``unacked_restore_interval`` would stall the restore
        timer, so it falls back to the default cadence of 10 seconds."""
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {}
        conn = Mock(name='conn')
        conn.client = Mock(
            name='client',
            transport_options={'unacked_restore_interval': restore_interval},
        )
        loop = Mock(name='loop')
        redis.Transport.register_with_event_loop(transport, conn, loop)
        loop.call_repeatedly.assert_has_calls([
            call(10, transport.cycle.maybe_restore_messages),
            call(25, transport.cycle.maybe_check_subclient_health),
        ])

    def test_cycle__on_connection_disconnect__poller_ValueError(self):
        """MultiChannelPoller._on_connection_disconnect swallows ValueError.

        redis-py >= 5.x disconnect() unconditionally sets
        connection._sock to None before calling the disconnect handler.
        MultiChannelPoller then calls poller.unregister(None), which
        raises ValueError ("file descriptor is None").  This error must
        be swallowed so that sentinel connection cleanup can proceed
        (celery/kombu#1108).
        """
        from kombu.transport.redis import MultiChannelPoller

        cycle = MultiChannelPoller()
        cycle.poller = Mock()
        cycle.poller.unregister.side_effect = ValueError(
            'file descriptor is None')
        connection = Mock(name='connection')
        connection._sock = None

        # Must not raise
        cycle._on_connection_disconnect(connection)
        cycle.poller.unregister.assert_called_once_with(None)

    def test_configurable_health_check(self):
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {12: 'LISTEN', 13: 'BRPOP'}
        conn = Mock(name='conn')
        conn.client = Mock(name='client', transport_options={
            'health_check_interval': 15,
        })
        loop = Mock(name='loop')
        redis.Transport.register_with_event_loop(transport, conn, loop)
        transport.cycle.on_poll_init.assert_called_with(loop.poller)
        loop.call_repeatedly.assert_has_calls([
            call(10, transport.cycle.maybe_restore_messages),
            call(15, transport.cycle.maybe_check_subclient_health),
            call(15, transport.cycle.maybe_check_brpop_health),
            call(10, transport.cycle.maybe_reauth),
        ])
        loop.on_tick.add.assert_called()
        on_poll_start = loop.on_tick.add.call_args[0][0]

        on_poll_start()
        transport.cycle.on_poll_start.assert_called_with()
        loop.add_reader.assert_has_calls([
            call(12, transport.on_readable, 12),
            call(13, transport.on_readable, 13),
        ])

    def test_register_with_event_loop_stores_trefs_on_cycle(self):
        """call_repeatedly return values (trefs) must be stored on cycle.

        Without storing the trefs, stale timer entries accumulate in
        hub.timer._queue across reconnects (each reconnect adds a new entry
        without removing the old one).
        """
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {}
        conn = Mock(name='conn')
        conn.client = Mock(name='client', transport_options={})
        loop = Mock(name='loop')
        tref1, tref2, tref3, tref4, tref5 = (
            Mock(name='tref_restore'),
            Mock(name='tref_health'),
            Mock(name='tref_brpop_health'),
            Mock(name='tref_reauth'),
            Mock(name='tref_binding_expiry'))
        loop.call_repeatedly.side_effect = [tref1, tref2, tref3, tref4, tref5]

        redis.Transport.register_with_event_loop(transport, conn, loop)

        assert transport.cycle._restore_messages_tref is tref1
        assert transport.cycle._subclient_health_tref is tref2
        assert transport.cycle._brpop_health_tref is tref3
        assert transport.cycle._reauth_tref is tref4
        assert transport.cycle._binding_expiry_tref is tref5

    def test_register_with_event_loop_cancels_stale_trefs_on_reconnect(self):
        """Stale timer entries from a previous connection must be cancelled.

        Each call to register_with_event_loop (i.e. each reconnect) must
        cancel the previous trefs before registering new ones, so that
        hub.timer._queue never accumulates duplicate entries.
        """
        transport = self.connection.transport
        transport.cycle = Mock(name='cycle')
        transport.cycle.fds = {}
        conn = Mock(name='conn')
        conn.client = Mock(name='client', transport_options={})
        loop = Mock(name='loop')

        old_restore_tref = Mock(name='old_restore_tref')
        old_health_tref = Mock(name='old_health_tref')
        old_brpop_health_tref = Mock(name='old_brpop_health_tref')
        old_reauth_tref = Mock(name='old_reauth_tref')
        old_binding_expiry_tref = Mock(name='old_binding_expiry_tref')
        transport.cycle._restore_messages_tref = old_restore_tref
        transport.cycle._subclient_health_tref = old_health_tref
        transport.cycle._brpop_health_tref = old_brpop_health_tref
        transport.cycle._reauth_tref = old_reauth_tref
        transport.cycle._binding_expiry_tref = old_binding_expiry_tref

        redis.Transport.register_with_event_loop(transport, conn, loop)

        old_restore_tref.cancel.assert_called_once()
        old_health_tref.cancel.assert_called_once()
        old_brpop_health_tref.cancel.assert_called_once()
        old_reauth_tref.cancel.assert_called_once()
        old_binding_expiry_tref.cancel.assert_called_once()

    def test_transport_on_readable(self):
        transport = self.connection.transport
        cycle = transport.cycle = Mock(name='cyle')
        cycle.on_readable.return_value = None

        redis.Transport.on_readable(transport, 13)
        cycle.on_readable.assert_called_with(13)

    def test_transport_connection_errors(self):
        """Ensure connection_errors are populated."""
        assert redis.Transport.connection_errors

    def test_transport_channel_errors(self):
        """Ensure connection_errors are populated."""
        assert redis.Transport.channel_errors

    def test_transport_driver_version(self):
        assert redis.Transport.driver_version(self.connection.transport)

    def test_transport_errors_when_InvalidData_used(self):
        from redis import exceptions

        from kombu.transport.redis import get_redis_error_classes

        class ID(Exception):
            pass

        DataError = getattr(exceptions, 'DataError', None)
        InvalidData = getattr(exceptions, 'InvalidData', None)
        exceptions.InvalidData = ID
        exceptions.DataError = None
        try:
            errors = get_redis_error_classes()
            assert errors
            assert ID in errors[1]
        finally:
            if DataError is not None:
                exceptions.DataError = DataError
            if InvalidData is not None:
                exceptions.InvalidData = InvalidData

    def test_a_read_only_reply_is_a_connection_error(self):
        # After a failover that keeps the old primary running, every write
        # on a connection to it gets this reply.
        from redis import exceptions

        from kombu.transport.redis import get_redis_error_classes

        errors = get_redis_error_classes()
        assert exceptions.ReadOnlyError in errors.connection_errors
        assert isinstance(
            exceptions.ReadOnlyError("You can't write against a read only "
                                     "replica."),
            errors.connection_errors)
        # other replies stay channel errors
        assert exceptions.ResponseError not in errors.connection_errors
        assert exceptions.ResponseError in errors.channel_errors

    def test_empty_queues_key(self):
        channel = self.channel
        channel._in_poll = False
        key = channel.keyprefix_queue % 'celery'

        # Everything is fine, there is a list of queues.
        channel.client.sadd(key, 'celery\x06\x16\x06\x16celery')
        assert channel.get_table('celery') == [
            ('celery', '', 'celery'),
        ]

        # Remove one last queue from exchange. After this call no queue
        # is in bound to exchange.
        channel.client.srem(key)

        # get_table() should return empty list of queues
        assert self.channel.get_table('celery') == []

    def test_socket_connection(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection('redis+socket:///tmp/redis.sock') as conn:
                connparams = conn.default_channel._connparams()
                assert issubclass(
                    connparams['connection_class'],
                    redis.redis.UnixDomainSocketConnection,
                )
                assert connparams['path'] == '/tmp/redis.sock'

    def test_ssl_argument__dict(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            # Expected format for redis-py's SSLConnection class
            ssl_params = {
                'ssl_cert_reqs': 2,
                'ssl_ca_certs': '/foo/ca.pem',
                'ssl_certfile': '/foo/cert.crt',
                'ssl_keyfile': '/foo/pkey.key'
            }
            with Connection('redis://', ssl=ssl_params) as conn:
                params = conn.default_channel._connparams()
                assert params['ssl_cert_reqs'] == ssl_params['ssl_cert_reqs']
                assert params['ssl_ca_certs'] == ssl_params['ssl_ca_certs']
                assert params['ssl_certfile'] == ssl_params['ssl_certfile']
                assert params['ssl_keyfile'] == ssl_params['ssl_keyfile']
                assert params.get('ssl') is None

    def test_ssl_connection(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection('redis://', ssl={'ssl_cert_reqs': 2}) as conn:
                connparams = conn.default_channel._connparams()
                assert issubclass(
                    connparams['connection_class'],
                    redis.redis.SSLConnection,
                )

    def test_rediss_connection(self):
        with patch('kombu.transport.redis.Channel._create_client'):
            with Connection('rediss://') as conn:
                connparams = conn.default_channel._connparams()
                assert issubclass(
                    connparams['connection_class'],
                    redis.redis.SSLConnection,
                )

    def test_sep_transport_option(self):
        with Connection(transport=Transport, transport_options={
            'sep': ':',
        }) as conn:
            key = conn.default_channel.keyprefix_queue % 'celery'
            conn.default_channel.client.sadd(key, 'celery::celery')

            assert conn.default_channel.sep == ':'
            assert conn.default_channel.get_table('celery') == [
                ('celery', '', 'celery'),
            ]

    @patch("redis.StrictRedis.execute_command")
    def test_global_keyprefix(self, mock_execute_command):
        from kombu.transport.redis import PrefixedStrictRedis

        with Connection(transport=Transport) as conn:
            client = PrefixedStrictRedis(global_keyprefix='foo_')

            channel = conn.channel()
            channel._create_client = Mock()
            channel._create_client.return_value = client

            body = {'hello': 'world'}
            channel._put_fanout('exchange', body, '')
            mock_execute_command.assert_called_with(
                'PUBLISH',
                'foo_/{db}.exchange',
                dumps(body)
            )

    @patch("redis.client.Pipeline.execute_command")
    def test_global_keyprefix_queue_bind(self, mock_execute_command):
        from kombu.transport.redis import PrefixedStrictRedis

        with Connection(transport=Transport) as conn:
            client = PrefixedStrictRedis(global_keyprefix='foo_')

            channel = conn.channel()
            channel._create_client = Mock()
            channel._create_client.return_value = client

            channel._queue_bind('default', '', None, 'queue')
            assert [c.args for c in mock_execute_command.mock_calls] == [
                ('SADD', 'foo__kombu.binding.default',
                 '\x06\x16\x06\x16queue'),
                ('SADD', 'foo__kombu.binding_permanent.default',
                 '\x06\x16\x06\x16queue'),
            ]

    @patch("redis.client.PubSub.execute_command")
    def test_global_keyprefix_pubsub(self, mock_execute_command):
        from kombu.transport.redis import PrefixedStrictRedis

        with Connection(transport=Transport) as conn:
            client = PrefixedStrictRedis(global_keyprefix='foo_')

            channel = conn.channel()
            channel.global_keyprefix = 'foo_'
            channel._create_client = Mock()
            channel._create_client.return_value = client
            channel.subclient.connection = Mock()
            channel.active_fanout_queues.add('a')

            channel._subscribe()
            mock_execute_command.assert_called_with(
                'PSUBSCRIBE',
                'foo_/{db}.a',
            )

    @patch("redis.client.Pipeline.execute_command")
    def test_global_keyprefix_transaction(self, mock_execute_command):
        from kombu.transport.redis import PrefixedStrictRedis

        with Connection(transport=Transport) as conn:
            def pipeline(transaction=True, shard_hint=None):
                pipeline_obj = original_pipeline(
                    transaction=transaction, shard_hint=shard_hint
                )
                mock_execute_command.side_effect = [
                    None, None, pipeline_obj, pipeline_obj
                ]
                return pipeline_obj

            client = PrefixedStrictRedis(global_keyprefix='foo_')
            original_pipeline = client.pipeline
            client.pipeline = pipeline

            channel = conn.channel()
            channel._create_client = Mock()
            channel._create_client.return_value = client

            channel.qos.restore_by_tag('test-tag')
            assert mock_execute_command is not None
            # https://github.com/redis/redis-py/pull/3038 (redis>=5.1.0a1)
            # adds keyword argument `keys` to redis client.
            # To be compatible with all supported redis versions,
            # take into account only `call.args`.
            call_args = [call.args for call in mock_execute_command.mock_calls]
            assert call_args == [
                ('WATCH', 'foo_unacked'),
                ('HGET', 'foo_unacked', 'test-tag'),
                ('ZREM', 'foo_unacked_index', 'test-tag'),
                ('HDEL', 'foo_unacked', 'test-tag')
            ]

    @patch("redis.StrictRedis.execute_command")
    def test_global_keyprefix_restore_visible(self, mock_execute_command):
        from kombu.transport.redis import PrefixedStrictRedis

        def execute_command(command, *args, **kwargs):
            # Let the mutex ``SET ... NX`` and its release succeed, and
            # report no visible tags for the range query.
            return [] if command == 'ZRANGE' else True
        mock_execute_command.side_effect = execute_command

        with Connection(transport=Transport) as conn:
            client = PrefixedStrictRedis(global_keyprefix='foo_')

            channel = conn.channel()
            channel._create_client = Mock()
            channel._create_client.return_value = client

            channel.qos._vrestore_count = 0
            with patch('kombu.transport.redis.time', return_value=1000000.0):
                channel.qos.restore_visible(start=0, num=10)

            commands = [
                call.args for call in mock_execute_command.mock_calls
                if call.args
            ]
            assert not any(
                args[0] == 'ZREVRANGEBYSCORE' for args in commands
            )
            # The key is prefixed and the query has the ZREVRANGEBYSCORE
            # semantics: highest score first, then LIMIT and WITHSCORES.
            assert [args for args in commands if args[0] == 'ZRANGE'] == [(
                'ZRANGE', 'foo_unacked_index',
                1000000.0 - channel.visibility_timeout, 0,
                'BYSCORE', 'REV', 'LIMIT', 0, 10, 'WITHSCORES',
            )]

    @patch("redis.StrictRedis.execute_command")
    def test_global_keyprefix_restore_visible_fallback(self, mock_execute_command):
        # On Redis < 6.2 the fallback command must read the prefixed key too.
        from kombu.transport.redis import PrefixedStrictRedis

        def execute_command(command, *args, **kwargs):
            if command == 'ZRANGE':
                raise ResponseError('value is not an integer or out of range')
            return [] if command == 'ZREVRANGEBYSCORE' else True
        mock_execute_command.side_effect = execute_command

        with Connection(transport=Transport) as conn:
            client = PrefixedStrictRedis(global_keyprefix='foo_')

            channel = conn.channel()
            channel._create_client = Mock()
            channel._create_client.return_value = client

            channel.qos._vrestore_count = 0
            with patch('kombu.transport.redis.time', return_value=1000000.0):
                channel.qos.restore_visible(start=0, num=10)

            fallback, = (
                call.args for call in mock_execute_command.mock_calls
                if call.args and call.args[0] == 'ZREVRANGEBYSCORE'
            )
            assert fallback[1] == 'foo_unacked_index'

    @pytest.mark.parametrize('version, logged', [
        ('6.0.20', True),
        ('5.0.14', True),
        ('6.2.0', False),
        ('8.2.1', False),
        ('7.2.4', False),
    ])
    def test_check_server_version(self, version, logged, monkeypatch):
        monkeypatch.setattr(redis, '_server_version_checked', False)
        self.channel.client.info = Mock(return_value={'redis_version': version})
        with patch.object(redis.logger, 'error') as error:
            self.channel._check_server_version()
            self.channel._check_server_version()
        assert error.call_count == (1 if logged else 0)
        self.channel.client.info.assert_called_once_with('server')

    @pytest.mark.parametrize('info', [
        Mock(side_effect=ResponseError('unknown command')),
        Mock(return_value={}),
        Mock(return_value={'redis_version': 'unknown'}),
    ])
    def test_check_server_version_unreadable(self, info, monkeypatch):
        monkeypatch.setattr(redis, '_server_version_checked', False)
        self.channel.client.info = info
        with patch.object(redis.logger, 'error') as error:
            self.channel._check_server_version()
        error.assert_not_called()

    def test_get_queue_expire_valid_string(self):
        """Test _get_queue_expire with valid string value."""
        args = {"arguments": {"x-expires": "5000"}}
        result = self.channel._get_queue_expire(args)
        assert result == 5000

    def test_get_queue_expire_valid_int(self):
        """Test _get_queue_expire with valid integer value."""
        args = {"arguments": {"x-expires": 5000}}
        result = self.channel._get_queue_expire(args)
        assert result == 5000

    def test_get_queue_expire_missing_arguments(self):
        """Test _get_queue_expire with empty args dictionary."""
        args = {}
        result = self.channel._get_queue_expire(args)
        assert result is None

    def test_get_queue_expire_missing_x_expires(self):
        """Test _get_queue_expire with missing x-expires key."""
        args = {"arguments": {}}
        result = self.channel._get_queue_expire(args)
        assert result is None

    def test_get_queue_expire_non_numeric(self):
        """Test _get_queue_expire with non-numeric value."""
        args = {"arguments": {"x-expires": "invalid"}}
        result = self.channel._get_queue_expire(args)
        assert result is None

    def test_get_queue_expire_none(self):
        """Test _get_queue_expire with None args."""
        result = self.channel._get_queue_expire(None)
        assert result is None

    def test_maybe_update_queues_expire(self):
        with Connection(transport=Transport) as conn:
            channel = conn.channel()
            channel._expires = {'test_queue': 5000}

            client_mock = Mock()
            pipeline_mock = Mock()
            pipeline_mock.__enter__ = lambda self: pipeline_mock
            pipeline_mock.__exit__ = lambda self, *args: None
            client_mock.pipeline.return_value = pipeline_mock

            channel._maybe_update_queues_expire(client_mock, 'test_queue')

            expected_calls = [
                call.pexpire('test_queue', 5000)
            ]
            actual_calls = pipeline_mock.method_calls
            for expected_call in expected_calls:
                assert expected_call in actual_calls

    def test_queue_bind_raises_deadline_of_expiring_queue(self):
        channel = self.channel
        channel._expires = {'q': 2_000_000}
        channel.global_keyprefix = 'foo_'
        client, _ = self._recording_batch_client(channel)
        channel._refresh_binding = Mock()

        channel._queue_bind('ex', 'rk', None, 'q')

        # The client prefixes only the first key of a script call.
        channel._refresh_binding.assert_called_once_with(
            keys=['_kombu.binding.ex', 'foo__kombu.binding_deadlines'],
            args=[channel.sep.join(['rk', '', 'q']), 'ex', 4_000_000],
            client=client)

    def test_queue_bind_without_expires_marks_the_table_permanent(self):
        channel = self.channel
        _, pipeline = self._recording_batch_client(channel)
        channel._refresh_binding = Mock()

        channel._queue_bind('ex', 'rk', None, 'q')

        member = channel.sep.join(['rk', '', 'q'])
        pipeline.sadd.assert_has_calls([
            call('_kombu.binding.ex', member),
            call('_kombu.binding_permanent.ex', member),
        ])
        pipeline.zadd.assert_not_called()
        pipeline.execute.assert_called_once_with()
        channel._refresh_binding.assert_not_called()

    def _consume_expiring(self, channel, expires=2_000_000):
        channel.exchange_declare('ex', type='direct')
        channel._expires = {'q': expires}
        channel._active_queues = ['q']
        channel.state.binding_declare('q', 'ex', 'rk', None)
        channel.sweep_bindings = Mock()

    # A host that booted a second ago, like a fresh CI runner.
    @patch('kombu.transport.redis.monotonic', new=lambda: 1.0)
    def test_refresh_binding_expiry_of_consumed_queue(self):
        channel = self.channel
        self._consume_expiring(channel)
        _, pipeline = self._recording_batch_client(channel)
        channel._refresh_binding = Mock()

        channel.maybe_refresh_binding_expiry()
        channel.maybe_refresh_binding_expiry()

        channel._refresh_binding.assert_called_once_with(
            keys=['_kombu.binding.ex', '_kombu.binding_deadlines'],
            args=[channel.sep.join(['rk', '', 'q']), 'ex', 4_000_000],
            client=pipeline)
        pipeline.execute.assert_called_once_with()

    # A host that booted a second ago, like a fresh CI runner.
    @patch('kombu.transport.redis.monotonic', new=lambda: 1.0)
    def test_refresh_binding_expiry_retries_after_failure(self):
        channel = self.channel
        self._consume_expiring(channel)
        _, pipeline = self._recording_batch_client(channel)
        channel._refresh_binding = Mock()
        pipeline.execute.side_effect = [KeyError('down'), None]

        with pytest.raises(KeyError):
            channel.maybe_refresh_binding_expiry()
        channel.maybe_refresh_binding_expiry()

        assert pipeline.execute.call_count == 2

    def test_refresh_binding_expiry_skips_queues_without_expires(self):
        channel = self.channel
        channel._active_queues = ['q']
        channel.state.binding_declare('q', 'ex', 'rk', None)
        channel.sweep_bindings = Mock()
        channel._refresh_binding = Mock()

        channel.maybe_refresh_binding_expiry()

        channel._refresh_binding.assert_not_called()

    # A host that booted a second ago, like a fresh CI runner.
    @patch('kombu.transport.redis.monotonic', new=lambda: 1.0)
    def test_refresh_binding_expiry_sweeps_once_per_interval(self):
        channel = self.channel
        self._consume_expiring(channel)
        self._recording_batch_client(channel)
        channel._refresh_binding = Mock()

        channel.maybe_refresh_binding_expiry()
        channel.maybe_refresh_binding_expiry()

        channel.sweep_bindings.assert_called_once_with()

    # A host that booted a second ago, like a fresh CI runner.
    @patch('kombu.transport.redis.monotonic', new=lambda: 1.0)
    def test_refresh_binding_expiry_refreshes_before_sweeping(self):
        channel = self.channel
        self._consume_expiring(channel)
        calls = Mock()
        channel._refresh_bindings = calls.refresh
        channel.sweep_bindings = calls.sweep

        channel.maybe_refresh_binding_expiry()

        assert calls.mock_calls == [call.refresh(['q']), call.sweep()]

    def test_refresh_and_sweep_repeat_after_their_intervals(self):
        channel = self.channel
        self._consume_expiring(channel)
        channel._refresh_bindings = Mock()
        clock = [1.0]

        with patch('kombu.transport.redis.monotonic', lambda: clock[0]):
            channel.maybe_refresh_binding_expiry()
            clock[0] += redis.BINDING_SWEEP_INTERVAL
            channel.maybe_refresh_binding_expiry()
            clock[0] += channel._binding_ttl('q') / 1000 / 3
            channel.maybe_refresh_binding_expiry()

        assert channel.sweep_bindings.call_count == 3
        assert channel._refresh_bindings.call_count == 2

    def test_channel_without_expiring_queues_never_sweeps(self):
        channel = self.channel
        channel._active_queues = ['q']
        channel.state.binding_declare('q', 'ex', 'rk', None)
        channel.sweep_bindings = Mock()

        channel.maybe_refresh_binding_expiry()

        channel.sweep_bindings.assert_not_called()

    def test_sweep_bindings_passes_the_key_prefixes(self):
        channel = self.channel
        channel.global_keyprefix = 'foo_'
        client, _ = self._recording_batch_client(channel)
        channel._sweep_bindings = Mock(return_value=2)

        assert channel.sweep_bindings() == 2

        channel._sweep_bindings.assert_called_once_with(
            keys=['_kombu.binding_deadlines'],
            args=['foo__kombu.binding.', 'foo__kombu.binding_permanent.', 100],
            client=client)

    @pytest.mark.parametrize('name,script', [
        ('_refresh_binding', 'REFRESH_BINDING'),
        ('_sweep_bindings', 'SWEEP_BINDINGS'),
    ])
    def test_binding_scripts_register_once(self, name, script):
        channel = self.channel
        channel._create_client = Mock()
        register = channel._create_client.return_value.register_script

        assert getattr(channel, name) is register.return_value
        assert getattr(channel, name) is register.return_value
        register.assert_called_once_with(getattr(redis, script))

    @staticmethod
    def _run_refresh_binding(zset, ttl, now=(1000, 0)):
        # Runs REFRESH_BINDING against a stub of the Redis 6.0 commands it
        # uses. ZADD on 6.0 takes no GT/LT flags.
        lupa = pytest.importorskip('lupa')
        runtime = lupa.LuaRuntime()

        def call(command, *args):
            if command == 'SADD':
                return 1
            if command == 'TIME':
                return runtime.table(str(now[0]), str(now[1]))
            if command == 'ZSCORE':
                score = zset.get(args[1])
                return False if score is None else str(score)
            if command == 'ZADD':
                if len(args) != 3:
                    raise RuntimeError('ERR syntax error')
                zset[args[2]] = int(args[1])
                return 1
            raise AssertionError(command)

        script = runtime.eval(
            'function(call, KEYS, ARGV) redis = {call = call}\n'
            + redis.REFRESH_BINDING + '\nend')
        script(call, runtime.table('table', 'deadlines'),
               runtime.table('q', 'ex', str(ttl)))

    def test_refresh_binding_runs_on_redis_6_0(self):
        zset = {}
        self._run_refresh_binding(zset, 5000)
        assert zset == {'ex': 1_005_000}

    @pytest.mark.parametrize('current,expected', [
        (1_000_500, 1_005_000), (2_000_000, 2_000_000),
        # Fewer digits: as strings '999999' > '1005000', so this only
        # passes if the script compares the scores as numbers.
        (999_999, 1_005_000)])
    def test_refresh_binding_only_raises_the_deadline(self, current,
                                                      expected):
        zset = {'ex': current}
        self._run_refresh_binding(zset, 5000)
        assert zset == {'ex': expected}

    def _brpop_queue(self, channel):
        channel._active_queues = ['q']
        channel._queue_cycle.update(['q'])
        channel.client.connection = Mock()
        return [channel._q_for_pri('q', pri) for pri in channel.priority_steps]

    def test_brpop_start_pops_with_the_script(self):
        channel = self.channel
        keys = self._brpop_queue(channel)

        with patch('kombu.transport.redis.time', return_value=42.0):
            channel._brpop_start(timeout=5)

        channel.client.connection.send_command.assert_called_once_with(
            'EVALSHA', 'pop-unacked', 7, 'unacked', 'unacked_index', *keys,
            channel._wake_key('q'), 42.0, '1')

    def test_brpop_start_waits_on_the_wake_lists_after_an_empty_pop(self):
        channel = self.channel
        self._brpop_queue(channel)
        channel._wait_for_wake = True

        channel._brpop_start(timeout=5)

        channel.client.connection.send_command.assert_called_once_with(
            'BLPOP', channel._wake_key('q'), 5)

    @pytest.mark.parametrize('wait', [False, True])
    def test_brpop_start_prefixes_keys(self, wait):
        channel = self.channel
        keys = self._brpop_queue(channel)
        channel.global_keyprefix = 'foo_'
        channel._wait_for_wake = wait
        channel.client._prefix_args = Mock(return_value=['CMD', 'x'])

        with patch('kombu.transport.redis.time', return_value=42.0):
            channel._brpop_start()

        # The client prefixes only the first key of a script call.
        channel.client._prefix_args.assert_called_once_with(
            ['BLPOP', channel._wake_key('q'), channel.brpop_timeout] if wait
            else ['EVALSHA', 'pop-unacked', 7, 'unacked', 'foo_unacked_index',
                  *(f'foo_{key}' for key in keys),
                  f"foo_{channel._wake_key('q')}", 42.0, '1'])
        channel.client.connection.send_command.assert_called_once_with(
            'CMD', 'x')

    @pytest.mark.parametrize('expires,ttl', [
        (500, 3_600_000), (2_000_000, 4_000_000)])
    def test_binding_ttl_has_a_minimum(self, expires, ttl):
        self.channel._expires = {'q': expires}
        assert self.channel._binding_ttl('q') == ttl


class test_Channel_streaming_reauth:
    """Streaming credential re-authentication of long-lived connections.

    Redis-py defers re-authentication (``AUTH``) for *in-use* pooled
    connections until they are released back to the pool.  The transport's
    BRPOP and pub/sub (LISTEN) connections are held for the whole lifetime of
    the worker and never released, so rotated tokens emitted by a
    ``StreamingCredentialProvider`` never reach them.  The channel therefore
    flushes them itself at safe points.

    See https://github.com/celery/kombu/issues/2509.
    """

    def setup_method(self):
        self.connection = Connection(
            transport=Transport,
            transport_options={'fanout_patterns': True},
        )
        self.channel = self.connection.default_channel

    def _conn(self, token=None, protocol=2, connected=True):
        conn = Mock(name='connection')
        conn._re_auth_token = token
        conn.get_protocol.return_value = protocol
        # redis-py sets Connection._sock to the socket when connected and back
        # to None on disconnect; the flush guards off it.
        conn._sock = object() if connected else None
        return conn

    def _prime_client(self, conn):
        client = Mock(name='client')
        client.connection = conn
        self.channel.__dict__['client'] = client
        return client

    def _prime_subclient(self, conn):
        subclient = Mock(name='subclient')
        subclient.connection = conn
        self.channel.__dict__['subclient'] = subclient
        return subclient

    # -- _pending_reauth_token -------------------------------------------

    def test_pending_reauth_token_none_connection(self):
        assert self.channel._pending_reauth_token(None) is None

    def test_pending_reauth_token_missing_attr(self):
        assert self.channel._pending_reauth_token(object()) is None

    def test_pending_reauth_token_unset(self):
        conn = Mock()
        conn._re_auth_token = None
        assert self.channel._pending_reauth_token(conn) is None

    def test_pending_reauth_token_present(self):
        token = object()
        conn = Mock()
        conn._re_auth_token = token
        assert self.channel._pending_reauth_token(conn) is token

    def test_pending_reauth_token_reads_real_redis_attribute(self):
        """Guard against redis-py renaming the stored-token attribute."""
        conn = redis.redis.Connection()
        assert self.channel._pending_reauth_token(conn) is None
        token = Mock(name='token')
        conn.set_re_auth_token(token)
        assert self.channel._pending_reauth_token(conn) is token

    # -- _pubsub_reauth_handled_by_redis ---------------------------------

    def test_pubsub_reauth_handled_by_redis_resp3_int(self):
        assert self.channel._pubsub_reauth_handled_by_redis(
            self._conn(protocol=3)) is True

    def test_pubsub_reauth_handled_by_redis_resp3_str(self):
        assert self.channel._pubsub_reauth_handled_by_redis(
            self._conn(protocol="3")) is True

    def test_pubsub_reauth_handled_by_redis_resp2(self):
        assert self.channel._pubsub_reauth_handled_by_redis(
            self._conn(protocol=2)) is False

    def test_pubsub_reauth_handled_by_redis_no_get_protocol(self):
        conn = Mock(spec=['protocol'])
        conn.protocol = 3
        assert self.channel._pubsub_reauth_handled_by_redis(conn) is True

    def test_pubsub_reauth_handled_by_redis_real_connection(self):
        assert self.channel._pubsub_reauth_handled_by_redis(
            redis.redis.Connection(protocol=2)) is False
        assert self.channel._pubsub_reauth_handled_by_redis(
            redis.redis.Connection(protocol=3)) is True

    # -- _flush_brpop_reauth ---------------------------------------------

    def test_flush_brpop_reauth_sends_auth_when_idle(self):
        self.channel._in_poll = False
        conn = self._conn(token=object())
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()
        conn.re_auth.assert_called_once_with()

    def test_flush_brpop_reauth_skips_while_brpop_in_flight(self):
        # A BRPOP is outstanding: sending AUTH now would interleave with the
        # blocking pop's reply, so it must be deferred.
        self.channel._in_poll = Mock(name='outstanding-brpop')
        conn = self._conn(token=object())
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()
        conn.re_auth.assert_not_called()

    def test_flush_brpop_reauth_noop_without_pending_token(self):
        self.channel._in_poll = False
        conn = self._conn(token=None)
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()
        conn.re_auth.assert_not_called()

    def test_flush_brpop_reauth_noop_without_cached_client(self):
        self.channel._in_poll = False
        self.channel.__dict__.pop('client', None)
        self.channel._flush_brpop_reauth()  # must not raise

    def test_flush_brpop_reauth_skips_when_socket_down(self):
        # If the BRPOP socket is already disconnected (e.g. a connection error
        # just dropped it), re_auth must NOT be called: sending AUTH would
        # transparently reconnect a fresh socket behind the poller's back,
        # which _register_BRPOP would never re-register -> silent stall.
        self.channel._in_poll = False
        conn = self._conn(token=object(), connected=False)
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()
        conn.re_auth.assert_not_called()

    def test_flush_brpop_reauth_disconnects_and_clears_token_on_error(self):
        self.channel._in_poll = False

        class ConnError(Exception):
            pass

        self.channel.connection_errors = (ConnError,)
        conn = self._conn(token=object())
        conn.re_auth.side_effect = ConnError('boom')
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()  # must not raise
        conn.disconnect.assert_called_once_with()
        # The token is cleared so we do not re-send the same failing token in
        # place on every tick (reconnect re-auths via on_connect instead).
        conn.set_re_auth_token.assert_called_once_with(None)

    def test_flush_brpop_reauth_disconnects_on_response_error(self):
        # A rejected token surfaces as a ResponseError (a channel error, not a
        # connection error); it must still be recovered from by reconnecting,
        # and must not escape _brpop_read's finally block.
        self.channel._in_poll = False
        conn = self._conn(token=object())
        conn.re_auth.side_effect = self.channel.ResponseError('WRONGPASS')
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()  # must not raise
        conn.disconnect.assert_called_once_with()
        conn.set_re_auth_token.assert_called_once_with(None)

    def test_flush_brpop_reauth_swallows_disconnect_error(self):
        self.channel._in_poll = False

        class ConnError(Exception):
            pass

        self.channel.connection_errors = (ConnError,)
        conn = self._conn(token=object())
        conn.re_auth.side_effect = ConnError('boom')
        conn.disconnect.side_effect = ConnError('still down')
        self._prime_client(conn)
        self.channel._flush_brpop_reauth()  # must not raise

    # -- _flush_listen_reauth --------------------------------------------

    def test_flush_listen_reauth_reconnects_under_resp2(self):
        conn = self._conn(token=object(), protocol=2)
        self._prime_subclient(conn)
        self.channel._in_listen = conn
        self.channel._flush_listen_reauth()
        conn.set_re_auth_token.assert_called_once_with(None)
        conn.disconnect.assert_called_once_with()
        assert self.channel._in_listen is None

    def test_flush_listen_reauth_left_to_redis_under_resp3(self):
        conn = self._conn(token=object(), protocol=3)
        self._prime_subclient(conn)
        self.channel._flush_listen_reauth()
        conn.disconnect.assert_not_called()
        conn.set_re_auth_token.assert_not_called()

    def test_flush_listen_reauth_noop_without_pending_token(self):
        conn = self._conn(token=None, protocol=2)
        self._prime_subclient(conn)
        self.channel._flush_listen_reauth()
        conn.disconnect.assert_not_called()

    def test_flush_listen_reauth_noop_without_cached_subclient(self):
        self.channel.__dict__.pop('subclient', None)
        self.channel._flush_listen_reauth()  # must not raise

    def test_flush_listen_reauth_tolerates_missing_set_token(self):
        conn = Mock(spec=['get_protocol', 'disconnect', '_re_auth_token'])
        conn._re_auth_token = object()
        conn.get_protocol.return_value = 2
        self._prime_subclient(conn)
        self.channel._flush_listen_reauth()  # must not raise
        conn.disconnect.assert_called_once_with()

    # -- maybe_reauth / _brpop_read integration --------------------------

    def test_maybe_reauth_flushes_both_connections(self):
        self.channel._flush_brpop_reauth = Mock(name='brpop')
        self.channel._flush_listen_reauth = Mock(name='listen')
        self.channel.maybe_reauth()
        self.channel._flush_brpop_reauth.assert_called_once_with()
        self.channel._flush_listen_reauth.assert_called_once_with()

    def test_brpop_read_flushes_reauth_on_completion(self):
        # _brpop_read must flush the BRPOP re-auth token in its finally block,
        # i.e. at the exact moment the connection becomes idle again.
        self.channel._flush_brpop_reauth = Mock(name='flush')
        client = Mock(name='client')
        client.parse_response.return_value = None  # BRPOP timed out (nil)
        self.channel.__dict__['client'] = client
        with pytest.raises(Empty):
            self.channel._brpop_read()
        assert self.channel._in_poll is None
        self.channel._flush_brpop_reauth.assert_called_once_with()

    def test_brpop_read_connection_error_does_not_eager_reconnect(self):
        # Regression guard for #2509: after a BRPOP connection error drops the
        # socket, the finally-block re-auth flush must NOT reconnect it (via
        # re_auth -> send_command).  An eagerly-reconnected socket would be
        # skipped by _register_BRPOP (its _chan_to_sock entry survives the
        # disconnect) and never handed to the poller, silently stalling the
        # channel.  The socket must be left down for _register_BRPOP to
        # reconnect *and* re-register.
        class ConnError(Exception):
            pass

        self.channel.connection_errors = (ConnError,)

        conn = self._conn(token=object(), connected=True)

        def _disconnect():
            conn._sock = None  # mirror redis-py: disconnect clears the socket

        conn.disconnect.side_effect = _disconnect
        client = Mock(name='client')
        client.connection = conn
        client.parse_response.side_effect = ConnError('server closed')
        self.channel.__dict__['client'] = client

        with pytest.raises(ConnError):
            self.channel._brpop_read()

        conn.disconnect.assert_called_once_with()   # from the error path
        conn.re_auth.assert_not_called()            # no eager reconnect
        assert conn._sock is None                   # left down for _register


class test_DisconnectRegistration:

    def setup_method(self):
        self.connection = Connection(transport=Transport)
        self.channel = self.connection.default_channel
        self.loop = Mock(on_tick=set())
        with patch.object(self.channel.qos, 'restore_visible'):
            self.connection.register_with_event_loop(self.loop)
        self.cycle = self.connection.transport.cycle
        self.cycle._register(self.channel, self.channel.client, 'BRPOP')

    def teardown_method(self):
        self.connection.close()

    def test_disconnect_does_not_create_unused_subclient(self):
        assert 'subclient' not in self.channel.__dict__

        self.cycle._on_connection_disconnect(Mock(_sock=None))

        assert 'subclient' not in self.channel.__dict__
        assert len(self.loop.on_tick) == 1

    @pytest.mark.parametrize('socket_state', ['connected', 'cleared', 'closed'])
    def test_disconnect_clears_both_registration_indexes(self, socket_state):
        client = self.channel.client
        sock = client.connection._sock
        old_fd = sock.fileno()
        if socket_state == 'cleared':
            client.connection._sock = None
        elif socket_state == 'closed':
            sock._fileno = -1

        self.cycle._on_connection_disconnect(client.connection)

        assert not self.cycle.fds
        assert not self.cycle._chan_to_sock
        self.loop.remove.assert_called_once_with(old_fd)
        assert len(self.loop.on_tick) == 1

    def test_disconnect_clears_registration_when_fd_already_removed(self):
        self.cycle._fd_to_chan.clear()

        self.cycle._on_connection_disconnect(self.channel.client.connection)

        assert not self.cycle._chan_to_sock
        self.loop.remove.assert_not_called()

    def test_disconnect_when_not_registered(self):
        self.cycle._fd_to_chan.clear()
        self.cycle._chan_to_sock.clear()

        self.cycle._on_connection_disconnect(self.channel.client.connection)

        self.loop.remove.assert_not_called()
        assert len(self.loop.on_tick) == 1

    def test_disconnect_clears_shared_connection_registrations(self):
        client = self.channel.client
        subclient = self.channel.__dict__['subclient'] = Client()
        subclient.connection = client.connection
        self.cycle._register(self.channel, subclient, 'LISTEN')
        old_fd = client.connection._sock.fileno()
        poll_callbacks = self.loop.on_tick.copy()
        client.connection._sock = None

        for _ in range(2):
            self.cycle._on_connection_disconnect(client.connection)

            assert not self.cycle._chan_to_sock
            assert not self.cycle._fd_to_chan
            self.loop.remove.assert_called_once_with(old_fd)
            assert self.loop.on_tick == poll_callbacks

    def test_disconnect_preserves_another_channel(self):
        another_channel = self.connection.channel()
        another_client = another_channel.client
        self.cycle._register(another_channel, another_client, 'BRPOP')
        retained_socket = another_client.connection._sock
        retained_fd = retained_socket.fileno()
        disconnected = self.channel.client.connection
        old_fd = disconnected._sock.fileno()
        poll_callbacks = self.loop.on_tick.copy()
        disconnected._sock = None

        self.cycle._on_connection_disconnect(disconnected)

        assert self.cycle._chan_to_sock == {
            (another_channel, another_client, 'BRPOP'): retained_socket,
        }
        assert self.cycle.fds == {retained_fd: (another_channel, 'BRPOP')}
        self.loop.remove.assert_called_once_with(old_fd)
        assert self.loop.on_tick == poll_callbacks

    @pytest.mark.parametrize('mode', ['BRPOP', 'LISTEN'])
    def test_disconnect_preserves_other_mode(self, mode):
        client = self.channel.client
        subclient = self.channel.__dict__['subclient'] = Client()
        self.cycle._register(self.channel, subclient, 'LISTEN')
        disconnected, retained = (client, subclient) if mode == 'BRPOP' else (subclient, client)
        retained_mode = 'LISTEN' if mode == 'BRPOP' else 'BRPOP'
        old_fd = disconnected.connection._sock.fileno()
        retained_fd = retained.connection._sock.fileno()
        disconnected.connection._sock = None

        self.cycle._on_connection_disconnect(disconnected.connection)

        assert self.cycle.fds == {retained_fd: (self.channel, retained_mode)}
        assert (self.channel, disconnected, mode) not in self.cycle._chan_to_sock
        assert (self.channel, retained, retained_mode) in self.cycle._chan_to_sock
        self.loop.remove.assert_called_once_with(old_fd)
        assert len(self.loop.on_tick) == 1

    def test_disconnect_then_reconnect_registers_new_socket(self):
        client = self.channel.client
        old_fd = client.connection._sock.fileno()
        client.connection._sock = None
        self.channel._on_connection_disconnect(client.connection)
        # redis-py can reconnect during send_command, before the next poll tick.
        client.connection._sock = Client._sconnection._socket()
        new_fd = client.connection._sock.fileno()

        self.cycle._register_BRPOP(self.channel)

        assert self.cycle.fds == {new_fd: (self.channel, 'BRPOP')}
        self.loop.remove.assert_called_once_with(old_fd)


class test_PausedBRPOP:

    def setup_method(self):
        self.connection = Connection(transport=Transport)
        self.channel = self.connection.default_channel
        self.channel.queue_declare('paused-brpop')
        self.channel.basic_consume(
            'paused-brpop', no_ack=False, callback=Mock(),
            consumer_tag='paused-consumer',
        )
        self.cycle = self.connection.transport.cycle
        self.cycle.poller = Mock()
        self.cycle.poller.poll.return_value = []
        # A pending wait: a pop's reply is put back instead (below).
        self.channel._wait_for_wake = True
        self.cycle._register_BRPOP(self.channel)
        self.client = self.channel.client
        self.pending = self.client.connection
        self.sock = self.pending._sock
        self.fd = self.sock.fileno()
        self.ident = self.channel, self.client, 'BRPOP'
        self.read = self.channel.handlers['BRPOP'] = Mock()
        self.qos_patch = patch.object(
            self.channel.qos, 'can_consume', return_value=False,
        )
        self.can_consume = self.qos_patch.start()
        self.channel.qos.restore_visible = Mock()
        self.cycle.poller.reset_mock()

    def teardown_method(self):
        self.qos_patch.stop()
        self.channel._in_poll = None
        self.connection.close()

    def bind_hub(self):
        loop = Mock(on_tick=set())
        with patch.object(self.channel.qos, 'restore_visible'):
            self.connection.register_with_event_loop(loop)
        return loop

    def test_pause_preserves_pending_reply_and_connection(self):
        registrations = self.cycle._fd_to_chan.copy()
        sockets = self.cycle._chan_to_sock.copy()
        commands = self.sock.data[:]

        with patch.object(self.pending, 'disconnect') as disconnect:
            self.cycle.on_readable(self.fd)

        self.cycle.poller.unregister.assert_called_once_with(self.fd)
        assert self.fd not in self.cycle.fds
        assert self.cycle._fd_to_chan == registrations
        assert self.cycle._chan_to_sock == sockets
        assert self.cycle._paused_brpop[self.fd] == (
            self.channel, self.client, self.pending, self.sock,
        )
        assert self.channel._in_poll is self.pending
        assert self.pending._sock is self.sock
        assert self.sock.data == commands
        self.read.assert_not_called()
        disconnect.assert_not_called()

    def test_pop_reply_without_credit_is_read_not_paused(self):
        self.channel._wait_for_wake = False
        self.cycle._update_brpop_polling()
        assert self.fd not in self.cycle._paused_brpop

        self.cycle.on_readable(self.fd)

        self.read.assert_called_once_with()
        assert self.fd not in self.cycle._paused_brpop

    def test_pause_is_idempotent_for_stale_read_events(self):
        self.cycle.on_readable(self.fd)
        self.cycle.on_readable(self.fd)

        self.cycle.poller.unregister.assert_called_once_with(self.fd)
        self.read.assert_not_called()
        assert self.channel._in_poll is self.pending

    @pytest.mark.parametrize('poll_method', ['on_poll_start', 'get'])
    def test_full_qos_pauses_before_polling(self, poll_method):
        if poll_method == 'get':
            with pytest.raises(Empty):
                self.cycle.get(Mock(), timeout=0)
        else:
            self.cycle.on_poll_start()

        self.cycle.poller.unregister.assert_called_once_with(self.fd)
        assert self.fd not in self.cycle.fds
        assert self.channel._in_poll is self.pending
        self.read.assert_not_called()

    @pytest.mark.parametrize(
        ('timeout', 'expected_wait'),
        [(0, 0), (0.1, 0.1), (5, 1), (None, 1)],
    )
    def test_paused_only_polling_wait_is_bounded(
        self, timeout, expected_wait,
    ):
        self.cycle.on_readable(self.fd)

        with patch('kombu.transport.redis.sleep') as sleep, \
                patch.object(self.cycle, 'maybe_check_brpop_health') as health:
            with pytest.raises(Empty):
                self.cycle.get(Mock(), timeout=timeout)

        sleep.assert_called_once_with(expected_wait)
        self.cycle.poller.poll.assert_not_called()
        health.assert_called_once_with()
        self.channel.qos.restore_visible.assert_called_once()
        self.read.assert_not_called()
        assert self.channel._in_poll is self.pending

    def test_paused_channel_keeps_polling_other_socket(self):
        other = self.connection.channel()
        self.cycle._register(other, other.client, 'BRPOP')
        self.cycle.on_readable(self.fd)

        with patch('kombu.transport.redis.sleep') as sleep:
            with pytest.raises(Empty):
                self.cycle.get(Mock(), timeout=0.1)

        sleep.assert_not_called()
        self.cycle.poller.poll.assert_called_once_with(0.1)
        assert other.client.connection._sock.fileno() in self.cycle.fds

    @pytest.mark.parametrize('event', [redis.ERR, redis.READ | redis.ERR])
    def test_stale_events_do_not_read_paused_reply(self, event):
        self.cycle.on_readable(self.fd)

        with patch.object(self.channel, '_poll_error') as poll_error:
            self.cycle.handle_event(self.fd, event)

        self.read.assert_not_called()
        poll_error.assert_not_called()
        assert self.channel._in_poll is self.pending

    @pytest.mark.parametrize('poll_method', ['on_poll_start', 'get'])
    @pytest.mark.parametrize('cancel_consumer', [False, True])
    def test_credit_resumes_pending_brpop_without_sending_another(
        self, poll_method, cancel_consumer,
    ):
        self.cycle.on_readable(self.fd)
        if cancel_consumer:
            self.channel.basic_cancel('paused-consumer')
            assert not self.channel.active_queues
        self.cycle.poller.reset_mock()
        self.can_consume.return_value = True

        with patch.object(self.channel, '_brpop_start') as start:
            if poll_method == 'get':
                with pytest.raises(Empty):
                    self.cycle.get(Mock(), timeout=0)
            else:
                self.cycle.on_poll_start()

        assert self.cycle.fds[self.fd] == (self.channel, 'BRPOP')
        assert not self.cycle._paused_brpop
        assert self.cycle._chan_to_sock[self.ident] is self.sock
        assert self.channel._in_poll is self.pending
        self.cycle.poller.register.assert_called_once_with(
            self.sock, self.cycle.eventflags,
        )
        start.assert_not_called()
        self.cycle.on_readable(self.fd)
        self.read.assert_called_once_with()

    def test_hub_does_not_readd_paused_reader(self):
        loop = self.bind_hub()

        self.cycle.on_readable(self.fd)
        for _ in range(3):
            for callback in loop.on_tick:
                callback()

        loop.remove_reader.assert_called_once_with(self.fd)
        loop.add_reader.assert_not_called()
        self.read.assert_not_called()

        self.can_consume.return_value = True
        for callback in loop.on_tick:
            callback()

        loop.add_reader.assert_called_once_with(
            self.fd, self.connection.transport.on_readable, self.fd,
        )
        assert self.channel._in_poll is self.pending

    def test_pause_preserves_other_channel_and_listen(self):
        other = self.connection.channel()
        other.qos.can_consume = Mock(return_value=True)
        self.cycle._register(other, other.client, 'BRPOP')
        other_fd = other.client.connection._sock.fileno()
        self.cycle._register(
            self.channel, self.channel.subclient, 'LISTEN',
        )
        listen_fd = self.channel.subclient.connection._sock.fileno()

        self.cycle.on_readable(self.fd)

        assert self.cycle.fds == {
            other_fd: (other, 'BRPOP'),
            listen_fd: (self.channel, 'LISTEN'),
        }
        self.cycle.poller.unregister.assert_called_once_with(self.fd)

    @pytest.mark.parametrize('use_hub', [False, True])
    @pytest.mark.parametrize('reuse_fd', [False, True])
    def test_disconnect_clears_pause_before_reconnect(
        self, use_hub, reuse_fd,
    ):
        if use_hub:
            self.bind_hub()
        self.cycle.on_readable(self.fd)
        self.pending._sock = None

        self.channel._on_connection_disconnect(self.pending)

        assert not self.cycle._fd_to_chan
        assert not self.cycle._chan_to_sock
        assert not self.cycle._paused_brpop
        assert self.channel._in_poll is None

        replacement = Client._sconnection._socket()
        if reuse_fd:
            replacement._fileno = self.fd
        self.pending._sock = replacement
        self.can_consume.return_value = True
        self.cycle.on_poll_start()

        assert self.cycle.fds == {
            replacement.fileno(): (self.channel, 'BRPOP'),
        }
        assert self.cycle._chan_to_sock[self.ident] is replacement
        assert self.channel._in_poll is self.pending
        assert len(replacement.data) == 1

    @pytest.mark.parametrize('use_hub', [False, True])
    def test_late_disconnect_preserves_replacement_with_same_fd(self, use_hub):
        if use_hub:
            self.bind_hub()
        self.cycle.on_readable(self.fd)
        replacement = Client._sconnection(self.client)
        replacement._sock._fileno = self.fd
        self.client.connection = replacement
        self.channel._in_poll = replacement
        self.cycle._register(self.channel, self.client, 'BRPOP')
        self.pending._sock = None

        self.channel._on_connection_disconnect(self.pending)

        assert not self.cycle._paused_brpop
        assert self.cycle.fds == {self.fd: (self.channel, 'BRPOP')}
        assert self.cycle._chan_to_sock[self.ident] is replacement._sock
        assert self.channel._in_poll is replacement

    def test_poll_start_preserves_replacement_before_disconnect_callback(self):
        self.cycle.on_readable(self.fd)
        replacement = Client._sconnection(self.client)
        replacement._sock._fileno = self.fd
        self.client.connection = replacement
        self.channel._in_poll = replacement
        self.cycle._register(self.channel, self.client, 'BRPOP')
        self.can_consume.return_value = True
        self.cycle.poller.reset_mock()

        with patch.object(self.channel, '_brpop_start') as start:
            self.cycle.on_poll_start()
            self.cycle.on_readable(self.fd)

        assert not self.cycle._paused_brpop
        assert self.cycle.fds == {self.fd: (self.channel, 'BRPOP')}
        assert self.cycle._chan_to_sock[self.ident] is replacement._sock
        assert self.channel._in_poll is replacement
        self.cycle.poller.register.assert_not_called()
        start.assert_not_called()
        self.read.assert_called_once_with()

    @pytest.mark.parametrize('operation', ['discard', 'disconnect'])
    def test_removing_paused_channel_preserves_another(self, operation):
        self.cycle.on_readable(self.fd)
        other = self.connection.channel()
        other.queue_declare('other-paused-brpop')
        other.basic_consume(
            'other-paused-brpop', no_ack=False, callback=Mock(),
            consumer_tag='other-paused-consumer',
        )
        other._wait_for_wake = True
        self.cycle._register_BRPOP(other)
        other.qos.can_consume = Mock(return_value=False)
        other_connection = other.client.connection
        other_socket = other_connection._sock
        other_fd = other_socket.fileno()
        self.cycle.on_readable(other_fd)
        other_pause = self.cycle._paused_brpop[other_fd]

        if operation == 'discard':
            self.cycle.discard(self.channel)
        else:
            self.pending._sock = None
            self.channel._on_connection_disconnect(self.pending)

        assert self.cycle._paused_brpop == {other_fd: other_pause}
        assert self.cycle._fd_to_chan == {other_fd: (other, 'BRPOP')}
        assert self.cycle._chan_to_sock == {
            (other, other.client, 'BRPOP'): other_socket,
        }
        assert not self.cycle.fds
        assert other._in_poll is other_connection
        assert other_connection._sock is other_socket

    def test_late_disconnect_preserves_fd_reused_by_another_channel(self):
        self.cycle.on_readable(self.fd)
        other = self.connection.channel()
        other_socket = other.client.connection._sock
        other_socket._fileno = self.fd
        self.cycle._register(other, other.client, 'BRPOP')
        self.pending._sock = None

        self.channel._on_connection_disconnect(self.pending)

        assert not self.cycle._paused_brpop
        assert self.cycle.fds == {self.fd: (other, 'BRPOP')}
        assert self.cycle._chan_to_sock == {
            (other, other.client, 'BRPOP'): other_socket,
        }
        assert other.client.connection._sock is other_socket

    @pytest.mark.parametrize('operation', ['close', 'discard'])
    def test_poller_removal_cannot_resume_paused_channel(self, operation):
        self.cycle.on_readable(self.fd)
        if operation == 'discard':
            self.cycle.discard(self.channel)
        else:
            self.cycle.close()
        self.can_consume.return_value = True
        self.cycle.poller.reset_mock()

        self.cycle.on_poll_start()

        assert not self.cycle.fds
        assert not self.cycle._fd_to_chan
        assert not self.cycle._chan_to_sock
        assert not self.cycle._paused_brpop
        self.cycle.poller.register.assert_not_called()

    def test_channel_close_drains_pending_reply_and_removes_pause(self):
        self.cycle.on_readable(self.fd)
        with patch.object(self.channel, '_brpop_read',
                          side_effect=Empty) as read:
            self.channel.close()

        read.assert_called_once_with()
        assert not self.cycle.fds
        assert not self.cycle._fd_to_chan
        assert not self.cycle._chan_to_sock
        assert not self.cycle._paused_brpop

    def test_health_check_preserves_readable_paused_connection(self):
        self.cycle.on_readable(self.fd)
        self.channel._brpop_sent_at = 0
        with patch('kombu.transport.redis.monotonic', return_value=1000), \
                patch('kombu.transport.redis._socket_readable',
                      return_value=True), \
                patch.object(self.pending, 'disconnect') as disconnect:
            self.cycle.maybe_check_brpop_health()

        disconnect.assert_not_called()
        assert self.channel._in_poll is self.pending
        assert self.fd not in self.cycle.fds


class test_Redis:

    def setup_method(self):
        self.connection = Connection(transport=Transport)
        self.exchange = Exchange('test_Redis', type='direct')
        self.queue = Queue('test_Redis', self.exchange, 'test_Redis')

    def teardown_method(self):
        self.connection.close()

    @pytest.mark.replace_module_value(redis.redis, 'VERSION', [3, 0, 0])
    def test_publish__get_redispyv3(self, replace_module_value):
        channel = self.connection.channel()
        producer = Producer(channel, self.exchange, routing_key='test_Redis')
        self.queue(channel).declare()

        producer.publish({'hello': 'world'})

        assert self.queue(channel).get().payload == {'hello': 'world'}
        assert self.queue(channel).get() is None
        assert self.queue(channel).get() is None
        assert self.queue(channel).get() is None

    @pytest.mark.replace_module_value(redis.redis, 'VERSION', [2, 5, 10])
    def test_publish__get_redispyv2(self, replace_module_value):
        channel = self.connection.channel()
        producer = Producer(channel, self.exchange, routing_key='test_Redis')
        self.queue(channel).declare()

        producer.publish({'hello': 'world'})

        assert self.queue(channel).get().payload == {'hello': 'world'}
        assert self.queue(channel).get() is None
        assert self.queue(channel).get() is None
        assert self.queue(channel).get() is None

    def test_publish__consume(self):
        connection = Connection(transport=Transport)
        channel = connection.channel()
        producer = Producer(channel, self.exchange, routing_key='test_Redis')
        consumer = Consumer(channel, queues=[self.queue])

        producer.publish({'hello2': 'world2'})
        _received = []

        def callback(message_data, message):
            _received.append(message_data)
            message.ack()

        consumer.register_callback(callback)
        consumer.consume()

        assert channel in channel.connection.cycle._channels
        try:
            connection.drain_events(timeout=1)
            assert _received
            with pytest.raises(socket.timeout):
                connection.drain_events(timeout=0.01)
        finally:
            channel.close()

    def test_purge(self):
        channel = self.connection.channel()
        producer = Producer(channel, self.exchange, routing_key='test_Redis')
        self.queue(channel).declare()

        for i in range(10):
            producer.publish({'hello': f'world-{i}'})

        assert channel._size('test_Redis') == 10
        assert self.queue(channel).purge() == 10
        channel.close()

    def test_db_values(self):
        Connection(virtual_host=1,
                   transport=Transport).channel()

        Connection(virtual_host='1',
                   transport=Transport).channel()

        Connection(virtual_host='/1',
                   transport=Transport).channel()

        with pytest.raises(Exception):
            Connection('redis:///foo').channel()

    def test_db_port(self):
        c1 = Connection(port=None, transport=Transport).channel()
        c1.close()

        c2 = Connection(port=9999, transport=Transport).channel()
        c2.close()

    def test_close_poller_not_active(self):
        c = Connection(transport=Transport).channel()
        cycle = c.connection.cycle
        c.client.connection
        c.close()
        assert c not in cycle._channels

    def test_close_ResponseError(self):
        c = Connection(transport=Transport).channel()
        c.client.bgsave_raises_ResponseError = True
        c.close()

    def test_close_disconnects(self):
        c = Connection(transport=Transport).channel()
        conn1 = c.client.connection
        conn2 = c.subclient.connection
        c.close()
        assert conn1.disconnected
        assert conn2.disconnected

    def test_close_in_poll(self):
        c = Connection(transport=Transport).channel()
        conn1 = c.client.connection
        del conn1.pid
        keys, args = c._pop_unacked_args(['test_Redis'], [True])
        conn1._sock.data = [('EVALSHA', ('pop-unacked', len(keys), *keys, *args))]
        c._pop_queues = ['test_Redis']
        c._in_poll = conn1
        c.close()
        assert conn1.disconnected
        assert conn1._sock.data == []

    def test_close_in_poll_skips_read_in_forked_process(self):
        c = Connection(transport=Transport).channel()
        conn1 = c.client.connection
        conn1._sock.data = [('BRPOP', ('test_Redis',))]
        c._owner_pid = os.getpid() + 1
        c._in_poll = conn1

        c.close()

        assert conn1.disconnected
        assert conn1._sock.data == [('BRPOP', ('test_Redis',))]

    def test_get__Empty(self):
        channel = self.connection.channel()
        with pytest.raises(Empty):
            channel._get('does-not-exist')
        channel.close()

    @pytest.mark.ensured_modules(*_redis_modules())
    def test_get_client(self, module_exists):
        # with module_exists(*_redis_modules()):
        conn = Connection(transport=Transport)
        chan = conn.channel()
        assert chan.Client
        assert chan.ResponseError
        assert conn.transport.connection_errors
        assert conn.transport.channel_errors

    def test_brpop_timeout_propagates_from_transport_options(self):
        # Set either polling_interval or brpop_timeout to 2
        conn = Connection("redis://localhost/0", transport_options={"polling_interval": 2})

        # Avoid network I/O during Channel.__init__()
        with patch("kombu.transport.redis.redis.Redis.ping", return_value=True):
            chan = conn.channel()

        assert conn.transport.brpop_timeout == 2
        assert chan.brpop_timeout == 2
        assert chan.brpop_timeout == conn.transport.brpop_timeout
        assert conn.transport.polling_interval == 2

        conn.release()


class test_MultiChannelPoller:

    def setup_method(self):
        self.Poller = redis.MultiChannelPoller

    @pytest.mark.parametrize('command', ['BRPOP', 'LISTEN'])
    @pytest.mark.parametrize('socket_state', ['cleared', 'closed'])
    def test_sync_disconnect_clears_stored_registration(
            self, command, socket_state):
        poller = self.Poller()
        poller.poller = Mock()
        channel, other = Mock(), Mock()
        client = channel.client
        sock = client.connection._sock
        sock.fileno.return_value = 13
        poller._register(channel, client, command)
        poller._fd_to_chan[14] = other, 'BRPOP'
        if socket_state == 'cleared':
            client.connection._sock = None
        else:
            sock.fileno.return_value = -1
            poller.poller.unregister.side_effect = OSError(
                errno.EBADF, 'Bad file descriptor')

        poller._on_connection_disconnect(client.connection)

        assert (channel, client, command) not in poller._chan_to_sock
        assert poller._fd_to_chan == {14: (other, 'BRPOP')}
        poller.poller.unregister.assert_any_call(13)

    @pytest.mark.parametrize('error', [
        KeyError, AttributeError, TypeError, ValueError,
    ])
    def test_sync_disconnect_ignores_stale_poller_registration(self, error):
        poller = self.Poller()
        poller.poller = Mock()
        channel = Mock()
        client = channel.client
        client.connection._sock.fileno.return_value = 13
        poller._register(channel, client, 'BRPOP')
        client.connection._sock = None
        poller.poller.unregister.side_effect = error('stale registration')

        poller._on_connection_disconnect(client.connection)

        assert poller._chan_to_sock == {}
        assert poller._fd_to_chan == {}
        poller.poller.unregister.assert_called_once_with(13)

    def test_sync_disconnect_propagates_unexpected_poller_error(self):
        poller = self.Poller()
        poller.poller = Mock()
        channel = Mock()
        client = channel.client
        client.connection._sock.fileno.return_value = 13
        poller._register(channel, client, 'BRPOP')
        client.connection._sock = None
        error = OSError(errno.EIO, 'Unexpected poller failure')
        poller.poller.unregister.side_effect = error

        with pytest.raises(OSError) as exc:
            poller._on_connection_disconnect(client.connection)

        assert exc.value is error
        assert poller._chan_to_sock == {}
        assert poller._fd_to_chan == {}
        poller.poller.unregister.assert_called_once_with(13)

    def test_register_brpop_polls_socket_replaced_while_sending(self):
        poller = self.Poller()
        poller.poller = Mock()
        channel = Mock()
        channel._in_poll = None
        connection = channel.client.connection
        connection._sock.fileno.return_value = 13
        replacement = Mock()
        replacement.fileno.return_value = 14

        def reconnect():
            connection._sock = None
            poller._on_connection_disconnect(connection)
            connection._sock = replacement
            channel._in_poll = connection

        channel._brpop_start.side_effect = reconnect
        poller._register_BRPOP(channel)

        assert poller._fd_to_chan == {14: (channel, 'BRPOP')}
        assert poller._chan_to_sock[
            channel, channel.client, 'BRPOP'] is replacement
        poller.poller.register.assert_called_with(
            replacement, poller.eventflags)
        assert channel._brpop_start.call_count == 1

    def test_maybe_refresh_binding_expiry(self):
        p = self.Poller()
        chan1, chan2 = Mock(name='chan1'), Mock(name='chan2')
        chan1.connection_errors = chan2.connection_errors = (KeyError,)
        chan1.maybe_refresh_binding_expiry.side_effect = KeyError('down')
        p._channels = [chan1, chan2]

        p.maybe_refresh_binding_expiry()

        chan2.maybe_refresh_binding_expiry.assert_called_once_with()

    def test_maybe_refresh_binding_expiry_survives_redis_errors(self):
        p = self.Poller()
        chan1, chan2 = Mock(name='chan1'), Mock(name='chan2')
        chan1.connection_errors = chan2.connection_errors = (KeyError,)
        chan1.ResponseError = chan2.ResponseError = ValueError
        chan1.maybe_refresh_binding_expiry.side_effect = ValueError('OOM')
        p._channels = [chan1, chan2]

        p.maybe_refresh_binding_expiry()

        chan2.maybe_refresh_binding_expiry.assert_called_once_with()

    def test_on_poll_start(self):
        p = self.Poller()
        p._channels = []
        p.on_poll_start()
        p._register_BRPOP = Mock(name='_register_BRPOP')
        p._register_LISTEN = Mock(name='_register_LISTEN')

        chan1 = Mock(name='chan1')
        p._channels = [chan1]
        chan1.active_queues = []
        chan1.active_fanout_queues = []
        p.on_poll_start()

        chan1.active_queues = ['q1']
        chan1.active_fanout_queues = ['q2']
        chan1.qos.can_consume.return_value = False

        p.on_poll_start()
        p._register_LISTEN.assert_called_with(chan1)
        p._register_BRPOP.assert_not_called()

        chan1.qos.can_consume.return_value = True
        p._register_LISTEN.reset_mock()
        p.on_poll_start()

        p._register_BRPOP.assert_called_with(chan1)
        p._register_LISTEN.assert_called_with(chan1)

    def test_on_poll_init(self):
        p = self.Poller()
        chan1 = Mock(name='chan1')
        p._channels = []
        poller = Mock(name='poller')
        p.on_poll_init(poller)
        assert p.poller is poller

        p._channels = [chan1]
        p.on_poll_init(poller)
        chan1.qos.restore_visible.assert_called_with(
            num=chan1.unacked_restore_limit,
            interval=chan1.unacked_restore_throttle,
        )

    def test_maybe_restore_messages_calls_restore_visible(self):
        """Happy path: restore_visible is called for a channel with active queues."""
        p = self.Poller()
        channel = Mock(name='channel')
        channel.active_queues = ['a_queue']
        p._channels = [channel]

        p.maybe_restore_messages()

        channel.qos.restore_visible.assert_called_once_with(
            num=channel.unacked_restore_limit,
            interval=channel.unacked_restore_throttle,
        )

    def test_maybe_restore_messages_skips_channel_without_active_queues(self):
        """Channels with no active queues must be ignored."""
        p = self.Poller()
        channel = Mock(name='channel')
        channel.active_queues = []
        p._channels = [channel]

        p.maybe_restore_messages()

        channel.qos.restore_visible.assert_not_called()

    def test_maybe_restore_messages_swallows_connection_error(self):
        """Connection errors from timer callbacks must not propagate.

        maybe_restore_messages is scheduled via call_repeatedly and runs
        inside fire_timers. If a ConnectionError escapes, it matches
        hub.propagate_errors and tears down the entire event loop.
        The fix catches channel.connection_errors and returns early.
        """
        p = self.Poller()

        class ConnError(Exception):
            pass

        channel = Mock(name='channel')
        channel.active_queues = ['a_queue']
        channel.connection_errors = (ConnError,)
        channel.qos.restore_visible.side_effect = ConnError('connection lost')
        p._channels = [channel]

        # Must not raise
        p.maybe_restore_messages()

        channel.qos.restore_visible.assert_called_once()

    def test_maybe_check_subclient_health_calls_check_health(self):
        """Happy path: check_health is called when subclient is cached."""
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient')
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()

        client.check_health.assert_called_once()

    def test_maybe_check_subclient_health_skips_when_no_subclient(self):
        """Channels with no cached subclient must be silently skipped."""
        p = self.Poller()
        channel = Mock(name='channel')
        # Ensure 'subclient' is not in __dict__ (not yet accessed/cached)
        channel.__dict__.pop('subclient', None)
        p._channels = [channel]

        p.maybe_check_subclient_health()  # must not raise

    def test_maybe_check_subclient_health_swallows_connection_error(self):
        """Connection errors from timer callbacks must not propagate.

        Same reasoning as test_maybe_restore_messages_swallows_connection_error:
        the fix catches channel.connection_errors and returns early instead of
        letting the exception bubble up through fire_timers.
        """
        p = self.Poller()

        class ConnError(Exception):
            pass

        channel = Mock(name='channel')
        channel.connection_errors = (ConnError,)
        client = Mock(name='subclient')
        client.check_health.side_effect = ConnError('connection lost')
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        # Must not raise
        p.maybe_check_subclient_health()

        client.check_health.assert_called_once()

    def test_maybe_check_subclient_health_drops_stale_connection(self):
        """Unanswered PINGs mean the pub/sub path is half-open.

        check_health() only sends PING, and a half-open socket accepts the
        write without error, so once health_check_response_counter reaches
        the threshold the connection must be dropped to force a resubscribe.
        """
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient')
        client.health_check_response_counter = \
            redis.SUBCLIENT_MAX_MISSED_HEALTH_CHECKS
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()

        client.connection.disconnect.assert_called_once()
        assert client.health_check_response_counter == 0
        client.check_health.assert_not_called()

    def test_maybe_check_subclient_health_below_threshold_still_pings(self):
        """A single outstanding PONG is tolerated (event loop may stall)."""
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient')
        client.health_check_response_counter = \
            redis.SUBCLIENT_MAX_MISSED_HEALTH_CHECKS - 1
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()

        client.check_health.assert_called_once()
        client.connection.disconnect.assert_not_called()

    def test_maybe_check_subclient_health_counter_reset_after_drop(self):
        """The counter survives redis-py reconnects; reset it on our drop.

        clean_health_check_responses() only drains responses that actually
        arrive, so a counter inflated by the dead connection would otherwise
        stay at the threshold forever and cause a reconnect loop.
        """
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient')
        client.health_check_response_counter = \
            redis.SUBCLIENT_MAX_MISSED_HEALTH_CHECKS + 3
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()

        assert client.health_check_response_counter == 0
        client.connection.disconnect.assert_called_once()

    def test_maybe_check_subclient_health_no_counter_attribute(self):
        """redis-py without health_check_response_counter: just send PING."""
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient', spec=['check_health'])
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()

        client.check_health.assert_called_once()

    def test_maybe_check_subclient_health_stale_without_connection(self):
        """Stale counter with no connection object must not raise."""
        p = self.Poller()
        channel = Mock(name='channel')
        client = Mock(name='subclient')
        client.health_check_response_counter = \
            redis.SUBCLIENT_MAX_MISSED_HEALTH_CHECKS
        client.connection = None
        channel.__dict__['subclient'] = client
        p._channels = [channel]

        p.maybe_check_subclient_health()  # must not raise

        assert client.health_check_response_counter == 0
        client.check_health.assert_not_called()

    def _brpop_channel(self, sent_at=0.0, brpop_timeout=1,
                       health_check_interval=25):
        channel = Mock(name='channel')
        channel._in_poll = Mock(name='connection')
        channel._brpop_sent_at = sent_at
        channel.brpop_timeout = brpop_timeout
        channel.health_check_interval = health_check_interval
        channel.connection_errors = (ConnectionError,)
        return channel

    def _check_brpop_health(self, *channels, now, readable=False):
        p = self.Poller()
        p._channels = list(channels)
        with patch('kombu.transport.redis.monotonic', return_value=now), \
                patch('kombu.transport.redis._socket_readable',
                      return_value=readable) as socket_readable:
            p.maybe_check_brpop_health()
        return socket_readable

    def test_maybe_check_brpop_health_drops_overdue_reply(self):
        """BRPOP always gets a reply within ``brpop_timeout``.

        A half-open socket never becomes readable and no socket timeout
        applies to the event loop, so an overdue reply means the connection
        is gone and must be dropped to force a reconnect.
        """
        channel = self._brpop_channel(sent_at=100.0)
        connection = channel._in_poll

        self._check_brpop_health(channel, now=126.0)

        connection.disconnect.assert_called_once_with()

    def test_maybe_check_brpop_health_tolerates_pending_reply(self):
        channel = self._brpop_channel(sent_at=100.0)

        self._check_brpop_health(channel, now=125.9)

        channel._in_poll.disconnect.assert_not_called()

    def test_maybe_check_brpop_health_keeps_unread_reply(self):
        """A reply that arrived while the event loop was busy is not lost."""
        channel = self._brpop_channel(sent_at=100.0)

        socket_readable = self._check_brpop_health(
            channel, now=500.0, readable=True)

        socket_readable.assert_called_once_with(channel._in_poll._sock)
        channel._in_poll.disconnect.assert_not_called()

    def test_maybe_check_brpop_health_skips_disconnected_socket(self):
        channel = self._brpop_channel(sent_at=100.0)
        channel._in_poll._sock = None

        self._check_brpop_health(channel, now=500.0)

        channel._in_poll.disconnect.assert_not_called()

    def test_socket_readable_does_not_consume_data(self):
        """The check must leave the reply for the event loop to read."""
        a, b = socket.socketpair()
        # this module replaces eventio.poll with a fake; use a real poller
        with patch('kombu.transport.redis.poll', eventio._select):
            try:
                assert not redis._socket_readable(a)
                b.sendall(b'$-1\r\n')
                assert redis._socket_readable(a)
                assert redis._socket_readable(a)
                assert a.recv(16) == b'$-1\r\n'
            finally:
                a.close()
                b.close()

    @pytest.mark.parametrize('in_poll', [False, None])
    def test_maybe_check_brpop_health_skips_idle_channel(self, in_poll):
        channel = self._brpop_channel(sent_at=100.0)
        channel._in_poll = in_poll

        self._check_brpop_health(channel, now=500.0)  # must not raise

    def test_maybe_check_brpop_health_skips_blocking_brpop(self):
        """``brpop_timeout`` 0 blocks forever, so no reply is ever due."""
        channel = self._brpop_channel(sent_at=100.0, brpop_timeout=0)

        self._check_brpop_health(channel, now=10000.0)

        channel._in_poll.disconnect.assert_not_called()

    def test_maybe_check_brpop_health_disabled_by_interval(self):
        channel = self._brpop_channel(sent_at=100.0, health_check_interval=0)

        self._check_brpop_health(channel, now=10000.0)

        channel._in_poll.disconnect.assert_not_called()

    def test_maybe_check_brpop_health_checks_every_channel(self):
        stale = self._brpop_channel(sent_at=100.0)
        fresh = self._brpop_channel(sent_at=499.0)

        self._check_brpop_health(stale, fresh, now=500.0)

        stale._in_poll.disconnect.assert_called_once_with()
        fresh._in_poll.disconnect.assert_not_called()

    def test_maybe_reauth_delegates_to_channels(self):
        """Happy path: the timer flushes re-auth on every channel."""
        p = self.Poller()
        channel = Mock(name='channel')
        p._channels = [channel]

        p.maybe_reauth()

        channel.maybe_reauth.assert_called_once_with()

    def test_maybe_reauth_swallows_connection_error(self):
        """Connection errors from the re-auth timer must not tear down the loop.

        Same reasoning as test_maybe_restore_messages_swallows_connection_error.
        """
        p = self.Poller()

        class ConnError(Exception):
            pass

        channel = Mock(name='channel')
        channel.connection_errors = (ConnError,)
        channel.maybe_reauth.side_effect = ConnError('connection lost')
        p._channels = [channel]

        # Must not raise
        p.maybe_reauth()

        channel.maybe_reauth.assert_called_once()

    def test_handle_event(self):
        p = self.Poller()
        p.poller = Mock()
        chan = Mock(name='chan')
        chan.client.connection._sock.fileno.return_value = 13
        chan._in_poll = chan.client.connection
        p._register(chan, chan.client, 'BRPOP')
        chan.handlers = {'BRPOP': Mock(name='BRPOP')}

        chan.qos.can_consume.return_value = False
        p.handle_event(13, redis.READ)
        chan.handlers['BRPOP'].assert_not_called()

        chan.qos.can_consume.return_value = True
        p.on_poll_start()
        p.handle_event(13, redis.READ)
        chan.handlers['BRPOP'].assert_called_with()

        p.handle_event(13, redis.ERR)
        chan._poll_error.assert_called_with('BRPOP')

        p.handle_event(13, ~(redis.READ | redis.ERR))

    def test_connection_errors_include_keyerror(self):
        errors = redis.Transport.connection_errors
        assert KeyError in errors

    def test_on_readable_ignores_unmapped_fd(self):
        p = self.Poller()
        assert 35 not in p._fd_to_chan
        p.on_readable(35)

    def test_on_readable_drops_idle_brpop_connection(self):
        # The QoS cannot consume and no BRPOP is pending, so the socket is
        # readable only because the server closed it.
        p = self.Poller()
        chan = Mock(name='chan')
        chan._in_poll = None
        chan.qos.can_consume.return_value = False
        chan.handlers = {'BRPOP': Mock(name='BRPOP')}
        p._fd_to_chan[13] = chan, 'BRPOP'

        p.on_readable(13)

        chan.client.connection.disconnect.assert_called_once_with()
        chan.handlers['BRPOP'].assert_not_called()

    @pytest.mark.parametrize(
        ('type', 'pending'),
        [
            ('BRPOP', True),
            ('LISTEN', False),
        ],
    )
    def test_on_readable_keeps_connection(self, type, pending):
        p = self.Poller()
        chan = Mock(name='chan')
        chan._in_poll = chan.client.connection if pending else None
        chan.qos.can_consume.return_value = False
        chan.handlers = {type: Mock(name=type)}
        p._fd_to_chan[13] = chan, type

        p.on_readable(13)

        chan.client.connection.disconnect.assert_not_called()
        chan.subclient.connection.disconnect.assert_not_called()
        chan.handlers[type].assert_not_called()

    def test_handle_event_ignores_unmapped_fd(self):
        p = self.Poller()
        assert 35 not in p._fd_to_chan
        assert p.handle_event(35, redis.READ) is None
        assert p.handle_event(35, redis.ERR) is None

    def test_fds(self):
        p = self.Poller()
        p._fd_to_chan = {1: 2}
        assert p.fds == p._fd_to_chan

    def test_close_unregisters_fds(self):
        p = self.Poller()
        poller = p.poller = Mock()
        p._chan_to_sock.update({1: 1, 2: 2, 3: 3})

        p.close()

        assert poller.unregister.call_count == 3
        u_args = poller.unregister.call_args_list

        assert sorted(u_args) == [
            ((1,), {}),
            ((2,), {}),
            ((3,), {}),
        ]

    def test_close_when_unregister_raises_KeyError(self):
        p = self.Poller()
        p.poller = Mock()
        p._chan_to_sock.update({1: 1})
        p.poller.unregister.side_effect = KeyError(1)
        p.close()

    def test_close_resets_state(self):
        p = self.Poller()
        p.poller = Mock()
        p._channels = Mock()
        p._fd_to_chan = Mock()
        p._chan_to_sock = Mock()

        p._chan_to_sock.itervalues.return_value = []
        p._chan_to_sock.values.return_value = []  # py3k

        p.close()
        p._channels.clear.assert_called_with()
        p._fd_to_chan.clear.assert_called_with()
        p._chan_to_sock.clear.assert_called_with()

    def test_register_when_registered_reregisters(self):
        p = self.Poller()
        p.poller = Mock()
        channel, client, type = Mock(), Mock(), Mock()
        sock = client.connection._sock = Mock()
        sock.fileno.return_value = 10

        p._chan_to_sock = {(channel, client, type): 6}
        p._register(channel, client, type)
        p.poller.unregister.assert_called_with(6)
        assert p._fd_to_chan[10] == (channel, type)
        assert p._chan_to_sock[(channel, client, type)] == sock
        p.poller.register.assert_called_with(sock, p.eventflags)

        # when client not connected yet
        client.connection._sock = None

        def after_connected():
            client.connection._sock = Mock()
        client.connection.connect.side_effect = after_connected

        p._register(channel, client, type)
        client.connection.connect.assert_called_with()

    def test_register_BRPOP(self):
        p = self.Poller()
        channel = Mock()
        channel.client.connection._sock = None
        p._register = Mock()

        channel._in_poll = False
        p._register_BRPOP(channel)
        assert channel._brpop_start.call_count == 1
        assert p._register.call_count == 1

        channel.client.connection._sock = Mock()
        p._chan_to_sock[(channel, channel.client, 'BRPOP')] = True
        channel._in_poll = True
        p._register_BRPOP(channel)
        assert channel._brpop_start.call_count == 1
        assert p._register.call_count == 1

    def test_register_LISTEN(self):
        p = self.Poller()
        channel = Mock()
        channel.subclient.connection._sock = None
        channel._in_listen = False
        p._register = Mock()

        p._register_LISTEN(channel)
        p._register.assert_called_with(channel, channel.subclient, 'LISTEN')
        assert p._register.call_count == 1
        assert channel._subscribe.call_count == 1

        channel._in_listen = True
        p._chan_to_sock[(channel, channel.subclient, 'LISTEN')] = 3
        channel.subclient.connection._sock = Mock()
        p._register_LISTEN(channel)
        assert p._register.call_count == 1
        assert channel._subscribe.call_count == 1

    def create_get(self, events=None, queues=None, fanouts=None):
        _pr = [] if events is None else events
        _aq = [] if queues is None else queues
        _af = [] if fanouts is None else fanouts
        p = self.Poller()
        p.poller = Mock()
        p.poller.poll.return_value = _pr

        p._register_BRPOP = Mock()
        p._register_LISTEN = Mock()
        p.maybe_check_brpop_health = Mock()

        channel = Mock()
        p._channels = [channel]
        channel.active_queues = _aq
        channel.active_fanout_queues = _af

        return p, channel

    def test_get_no_actions(self):
        p, channel = self.create_get()

        with pytest.raises(redis.Empty):
            p.get(Mock())

    def test_qos_reject(self):
        p, channel = self.create_get()
        qos = redis.QoS(channel)
        qos._remove_from_indices = Mock(name='_remove_from_indices')
        qos.reject(1234)
        qos._remove_from_indices.assert_called_with(1234)

    def test_qos_requeue(self):
        p, channel = self.create_get()
        qos = redis.QoS(channel)
        qos.restore_by_tag = Mock(name='restore_by_tag')
        qos.reject(1234, True)
        qos.restore_by_tag.assert_called_with(1234, leftmost=True)

    def test_get_brpop_qos_allow(self):
        p, channel = self.create_get(queues=['a_queue'])
        channel.qos.can_consume.return_value = True

        with pytest.raises(redis.Empty):
            p.get(Mock())

        p._register_BRPOP.assert_called_with(channel)

    def test_get_brpop_qos_disallow(self):
        p, channel = self.create_get(queues=['a_queue'])
        channel.qos.can_consume.return_value = False

        with pytest.raises(redis.Empty):
            p.get(Mock())

        p._register_BRPOP.assert_not_called()

    def test_get_runs_after_read_callbacks(self):
        p, channel = self.create_get()
        callback = Mock()
        p.after_read.add(callback)

        with pytest.raises(redis.Empty):
            p.get(Mock())

        callback.assert_called_once_with()
        assert not p.after_read

    def test_get_refreshes_binding_expiry_while_qos_disallows(self):
        p, channel = self.create_get(queues=['a_queue'])
        channel.qos.can_consume.return_value = False

        with pytest.raises(redis.Empty):
            p.get(Mock())

        channel.maybe_refresh_binding_expiry.assert_called_once_with()
        p._register_BRPOP.assert_not_called()

    def test_get_listen(self):
        p, channel = self.create_get(fanouts=['f_queue'])

        with pytest.raises(redis.Empty):
            p.get(Mock())

        p._register_LISTEN.assert_called_with(channel)

    def test_get_waits_for_the_reply_to_a_command_a_handler_sent(self):
        p = self.Poller()
        p.poller = Mock(name='poller')
        p.poller.poll.side_effect = [[(1, eventio.READ)], [(1, eventio.READ)]]
        p.handle_event = Mock(name='handle_event', side_effect=[
            redis._CommandSent(), (True, p)])

        with patch('kombu.transport.redis.monotonic', side_effect=[10, 12]):
            p.get(Mock(), timeout=5)

        assert p.poller.poll.call_args_list == [call(5), call(3)]
        assert p.handle_event.call_count == 2

    def test_get_receives_ERR(self):
        p, channel = self.create_get(events=[(1, eventio.ERR)])
        p._fd_to_chan[1] = (channel, 'BRPOP')

        with pytest.raises(redis.Empty):
            p.get(Mock())

        channel._poll_error.assert_called_with('BRPOP')

    def test_get_receives_multiple(self):
        p, channel = self.create_get(events=[(1, eventio.ERR),
                                             (1, eventio.ERR)])
        p._fd_to_chan[1] = (channel, 'BRPOP')

        with pytest.raises(redis.Empty):
            p.get(Mock())

        channel._poll_error.assert_called_with('BRPOP')

    def test_get_checks_brpop_health_when_idle(self):
        """drain_events() has no timer, so get() runs the BRPOP check."""
        p, channel = self.create_get(queues=['a_queue'])

        with pytest.raises(redis.Empty):
            p.get(Mock())

        p.maybe_check_brpop_health.assert_called_once_with()

    def test_get_skips_brpop_health_on_events(self):
        p, channel = self.create_get(events=[(1, eventio.ERR)])
        p._fd_to_chan[1] = (channel, 'BRPOP')

        with pytest.raises(redis.Empty):
            p.get(Mock())

        p.maybe_check_brpop_health.assert_not_called()


class test_Mutex:

    def test_mutex(self, lock_id='xxx'):
        client = Mock(name='client')
        lock = client.lock.return_value = Mock(name='lock')

        # Won
        lock.acquire.return_value = True
        held = False
        with redis.Mutex(client, 'foo1', 100):
            held = True
        assert held
        lock.acquire.assert_called_with(blocking=False, token=None)
        client.lock.assert_called_with('foo1', timeout=100)

        client.reset_mock()
        lock.reset_mock()

        # Did not win
        lock.acquire.return_value = False
        held = False
        with pytest.raises(redis.MutexHeld):
            with redis.Mutex(client, 'foo1', 100):
                held = True
            assert not held
        lock.acquire.assert_called_with(blocking=False, token=None)
        client.lock.assert_called_with('foo1', timeout=100)

        client.reset_mock()
        lock.reset_mock()

        # Wins but raises LockNotOwnedError (and that is ignored)
        lock.acquire.return_value = True
        lock.release.side_effect = redis.redis.exceptions.LockNotOwnedError()
        held = False
        with redis.Mutex(client, 'foo1', 100):
            held = True
        assert held

    def test_without_a_token_a_held_lock_is_never_taken_over(self):
        client = Mock(name='client')
        lock = client.lock.return_value
        lock.acquire.return_value = False

        with pytest.raises(redis.MutexHeld):
            with redis.Mutex(client, 'foo1', 100):
                pass

        lock.reacquire.assert_not_called()
        lock.release.assert_not_called()

    def test_token_is_stored_in_the_lock(self):
        client = Mock(name='client')
        lock = client.lock.return_value
        lock.acquire.return_value = True

        with redis.Mutex(client, 'foo1', 100, token='mine'):
            pass

        lock.acquire.assert_called_once_with(blocking=False, token='mine')
        lock.reacquire.assert_not_called()
        lock.release.assert_called_once_with()

    def test_takes_over_a_lock_that_holds_its_token(self):
        # The lock was left by this caller: its release failed.
        client = Mock(name='client')
        lock = client.lock.return_value
        lock.acquire.return_value = False
        lock.reacquire.return_value = True

        held = False
        with redis.Mutex(client, 'foo1', 100, token='mine'):
            held = True

        assert held
        client.get_encoder.return_value.encode.assert_called_once_with('mine')
        assert lock.local.token is client.get_encoder().encode.return_value
        lock.reacquire.assert_called_once_with()
        lock.release.assert_called_once_with()

    def test_lock_with_another_token_is_held(self):
        client = Mock(name='client')
        lock = client.lock.return_value
        lock.acquire.return_value = False
        lock.reacquire.side_effect = (
            redis.redis.exceptions.LockNotOwnedError())

        held = False
        with pytest.raises(redis.MutexHeld):
            with redis.Mutex(client, 'foo1', 100, token='mine'):
                held = True

        assert not held
        assert lock.local.token is None
        lock.release.assert_not_called()

    def test_lock_stays_when_the_release_fails(self):
        client = Mock(name='client')
        lock = client.lock.return_value
        lock.acquire.return_value = True
        lock.release.side_effect = redis.redis.exceptions.ConnectionError()

        with pytest.raises(redis.redis.exceptions.ConnectionError):
            with redis.Mutex(client, 'foo1', 100, token='mine'):
                pass


class test_RedisSentinel:

    def test_method_called(self):
        from kombu.transport.redis import SentinelChannel

        with patch.object(SentinelChannel, '_sentinel_managed_pool') as p:
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'master_name': 'not_important',
                },
            )

            connection.channel()
            p.assert_called()

    def test_keyprefix_fanout(self):
        from kombu.transport.redis import SentinelChannel
        with patch.object(SentinelChannel, '_sentinel_managed_pool'):
            connection = Connection(
                'sentinel://localhost:65532/1',
                transport_options={
                    'master_name': 'not_important',
                },
            )
            channel = connection.channel()
            assert channel.keyprefix_fanout == '/1.'

    def test_getting_master_from_sentinel(self):
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://localhost/;'
                'sentinel://localhost:65532/;'
                'sentinel://user@localhost:65533/;'
                'sentinel://:password@localhost:65534/;'
                'sentinel://user:password@localhost:65535/;',
                transport_options={
                    'master_name': 'not_important',
                },
            )

            connection.channel()
            patched.assert_called_once_with(
                [
                    ('localhost', 26379),
                    ('localhost', 65532),
                    ('localhost', 65533),
                    ('localhost', 65534),
                    ('localhost', 65535),
                ],
                connection_class=ANY, db=0, max_connections=10,
                min_other_sentinels=0, password=None, sentinel_kwargs=None,
                socket_connect_timeout=None, socket_keepalive=None,
                socket_keepalive_options=None, socket_timeout=None,
                username=None, retry_on_timeout=None, client_name=None,
                health_check_interval=25)

            master_for = patched.return_value.master_for
            master_for.assert_called()
            master_for.assert_called_with(
                'not_important', ANY,
                username=None, password=None
            )
            master_for().connection_pool.get_connection.assert_called()

    def test_getting_master_from_sentinel_single_node(self):
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://localhost:65532/',
                transport_options={
                    'master_name': 'not_important',
                },
            )

            connection.channel()
            patched.assert_called_once_with(
                [('localhost', 65532)],
                connection_class=ANY, db=0, max_connections=10,
                min_other_sentinels=0, password=None, sentinel_kwargs=None,
                socket_connect_timeout=None, socket_keepalive=None,
                socket_keepalive_options=None, socket_timeout=None,
                username=None, retry_on_timeout=None, client_name=None,
                health_check_interval=25)

            master_for = patched.return_value.master_for
            master_for.assert_called()
            master_for.assert_called_with(
                'not_important', ANY,
                username=None, password=None
            )
            master_for().connection_pool.get_connection.assert_called()

    def test_getting_master_from_sentinel_with_client_name(self):
        # When client_name is provided in transport options, ensure it is
        # forwarded to the redis.sentinel.Sentinel constructor.
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://localhost:65532/',
                transport_options={
                    'master_name': 'not_important',
                    'client_name': 'kombu-worker',
                },
            )

            connection.channel()
            patched.assert_called_once_with(
                [
                    ('localhost', 65532),
                ],
                connection_class=ANY, db=0, max_connections=10,
                min_other_sentinels=0, password=None, sentinel_kwargs=None,
                socket_connect_timeout=None, socket_keepalive=None,
                socket_keepalive_options=None, socket_timeout=None,
                username=None, retry_on_timeout=None, client_name='kombu-worker',
                health_check_interval=25)

            master_for = patched.return_value.master_for
            master_for.assert_called()
            master_for.assert_called_with(
                'not_important', ANY,
                username=None, password=None
            )
            master_for().connection_pool.get_connection.assert_called()

    def test_getting_master_from_sentinel_with_acl_credentials(self):
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://myuser:mypassword@localhost:65532/',
                transport_options={
                    'master_name': 'not_important',
                },
            )

            connection.channel()

            patched.assert_called_once_with(
                [
                    ('localhost', 65532),
                ],
                connection_class=ANY, db=0, max_connections=10,
                min_other_sentinels=0, password='mypassword',
                sentinel_kwargs=None,
                socket_connect_timeout=None, socket_keepalive=None,
                socket_keepalive_options=None, socket_timeout=None,
                username='myuser', retry_on_timeout=None, client_name=None,
                health_check_interval=25)

            master_for = patched.return_value.master_for
            master_for.assert_called()
            master_for.assert_called_with(
                'not_important', ANY,
                username='myuser', password='mypassword'
            )
            master_for().connection_pool.get_connection.assert_called()

    def test_getting_master_from_sentinel_with_password_only(self):
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://:mypassword@localhost:65532/',
                transport_options={
                    'master_name': 'not_important',
                },
            )

            connection.channel()

            patched.assert_called_once_with(
                [
                    ('localhost', 65532),
                ],
                connection_class=ANY, db=0, max_connections=10,
                min_other_sentinels=0, password='mypassword',
                sentinel_kwargs=None,
                socket_connect_timeout=None, socket_keepalive=None,
                socket_keepalive_options=None, socket_timeout=None,
                username=None, retry_on_timeout=None, client_name=None,
                health_check_interval=25)

            master_for = patched.return_value.master_for
            master_for.assert_called()
            master_for.assert_called_with(
                'not_important', ANY,
                username=None, password='mypassword'
            )
            master_for().connection_pool.get_connection.assert_called()

    def test_can_create_connection(self):
        from redis.exceptions import ConnectionError

        connection = Connection(
            'sentinel://localhost:65534/',
            transport_options={
                'master_name': 'not_important',
            },
        )
        with pytest.raises(ConnectionError):
            connection.channel()

    def test_missing_master_name_transport_option(self):
        connection = Connection(
            'sentinel://localhost:65534/',
        )
        with patch('redis.sentinel.Sentinel'),  \
             pytest.raises(ValueError) as excinfo:
            connection.connect()
        expected = "'master_name' transport option must be specified."
        assert expected == excinfo.value.args[0]

    def test_sentinel_with_ssl(self):
        ssl_params = {
            'ssl_cert_reqs': 2,
            'ssl_ca_certs': '/foo/ca.pem',
            'ssl_certfile': '/foo/cert.crt',
            'ssl_keyfile': '/foo/pkey.key'
        }
        with patch('redis.sentinel.Sentinel'):
            with Connection(
                    'sentinel://',
                    transport_options={'master_name': 'not_important'},
                    ssl=ssl_params) as conn:
                params = conn.default_channel._connparams()
                assert params['ssl_cert_reqs'] == ssl_params['ssl_cert_reqs']
                assert params['ssl_ca_certs'] == ssl_params['ssl_ca_certs']
                assert params['ssl_certfile'] == ssl_params['ssl_certfile']
                assert params['ssl_keyfile'] == ssl_params['ssl_keyfile']
                assert params.get('ssl') is None
                from kombu.transport.redis import SentinelManagedSSLConnection
                assert (params['connection_class'] is
                        SentinelManagedSSLConnection)

    def test_can_create_connection_with_global_keyprefix(self):
        from redis.exceptions import ConnectionError

        try:
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'global_keyprefix': 'some_prefix',
                    'master_name': 'not_important',
                },
            )
            with pytest.raises(ConnectionError):
                connection.channel()
        finally:
            connection.close()

    def test_can_create_correct_mixin_with_global_keyprefix(self):
        from kombu.transport.redis import GlobalKeyPrefixMixin

        with patch('redis.sentinel.Sentinel'):
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'global_keyprefix': 'some_prefix',
                    'master_name': 'not_important',
                },
            )

            assert isinstance(
                connection.channel().client,
                GlobalKeyPrefixMixin
            )
            assert (
                connection.channel().client.global_keyprefix
                == 'some_prefix'
            )
            connection.close()

    def test_sentinel_managers_saved_by_managed_pool(self):
        # The Sentinel instance created by _sentinel_managed_pool must be
        # kept around so that _disconnect_pools can close the connections
        # it opened to the sentinel nodes themselves (celery/kombu#1108).
        # The async pool is created eagerly by ``channel.client``, the sync
        # pool lazily on first access.
        with patch('redis.sentinel.Sentinel') as patched:
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'master_name': 'not_important',
                },
            )
            channel = connection.channel()

            assert channel._async_sentinel_manager is patched.return_value
            assert channel._sentinel_manager is None

            channel.pool  # force sync pool creation
            assert channel._sentinel_manager is patched.return_value

            connection.close()

    def test_disconnect_pools_closes_sentinel_manager_once(self):
        # close() must be called exactly once, and a repeated call must
        # not close again (references are cleared -> idempotent).
        with patch('redis.sentinel.Sentinel'):
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'master_name': 'not_important',
                },
            )
            channel = connection.channel()
            manager = Mock()
            channel._sentinel_manager = manager
            channel._async_sentinel_manager = object()  # no aclose on old redis-py

            channel._disconnect_pools()
            manager.close.assert_called_once_with()

            channel._disconnect_pools()
            manager.close.assert_called_once_with()  # not called again

            assert channel._sentinel_manager is None
            assert channel._async_sentinel_manager is None

            connection.close()

    def test_disconnect_pools_without_sentinel_close_is_noop(self):
        # Older redis-py (< 8.1.0) has no Sentinel.close(); this must be a
        # safe no-op, not an AttributeError.
        with patch('redis.sentinel.Sentinel'):
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'master_name': 'not_important',
                },
            )
            channel = connection.channel()
            channel._sentinel_manager = object()  # no close attribute
            channel._async_sentinel_manager = object()  # no aclose attribute

            channel._disconnect_pools()  # must not raise

            connection.close()

    def test_disconnect_pools_closes_async_sentinel_manager(self):
        # _async_sentinel_manager does not hold a redis.asyncio Sentinel:
        # asynchronous=True only switches the master/slave connection
        # class via _connparams, while _sentinel_managed_pool still
        # creates the synchronous redis.sentinel.Sentinel.  So close()
        # must be used for it as well; skipping it (e.g. because aclose
        # is missing) would leak the sentinel-node connections
        # (celery/kombu#1108).  spec limits the mock to the real API so
        # a regression back to hasattr(aclose) fails this test.
        RedisSentinel = redis.redis.sentinel.Sentinel  # real class, pre-patch
        with patch('redis.sentinel.Sentinel'):
            connection = Connection(
                'sentinel://localhost:65534/',
                transport_options={
                    'master_name': 'not_important',
                },
            )
            channel = connection.channel()

            async_manager = Mock(spec=RedisSentinel)
            channel._async_sentinel_manager = async_manager

            channel._disconnect_pools()
            if hasattr(RedisSentinel, 'close'):
                async_manager.close.assert_called_once_with()

            assert channel._async_sentinel_manager is None

            connection.close()


class test_SentinelChannel_fanout_compat:
    """The ``sentinel_fanout_compat`` transport option.

    kombu < 5.4.0 used the literal ``/{db}.`` fanout prefix with Redis
    Sentinel, while newer versions substitute the database number, so
    mixed-version workers publish and listen on different PUB/SUB topics.
    See https://github.com/celery/kombu/issues/2152.
    """

    def _channel(self, db=0, **transport_options):
        from kombu.transport.redis import SentinelChannel

        transport_options.setdefault('master_name', 'not_important')
        with patch.object(SentinelChannel, '_sentinel_managed_pool'):
            connection = Connection(
                f'sentinel://localhost:65532/{db}',
                transport_options=transport_options,
            )
            return connection.channel()

    def _receiving_channel(self, **transport_options):
        channel = self._channel(**transport_options)
        channel._fanout_to_queue['celery.pidbox'] = 'q'
        channel.connection._deliver = Mock(name='_deliver')
        channel.subclient = Mock(name='subclient')
        return channel

    @staticmethod
    def _receive(channel, topic, message):
        channel.subclient.parse_response.return_value = [
            'pmessage', topic, topic, dumps(message),
        ]
        return channel._receive_one(channel.subclient)

    @staticmethod
    def _message(tag):
        return {
            'body': 'ping',
            'properties': {
                'delivery_tag': tag,
                'delivery_info': {'exchange': 'celery.pidbox',
                                  'routing_key': ''},
            },
        }

    def test_disabled_by_default(self):
        channel = self._channel()

        assert channel.sentinel_fanout_compat is False
        assert channel.keyprefix_fanout == '/0.'
        assert channel._legacy_keyprefix_fanout == '/{db}.'
        assert not channel._fanout_compat_active
        assert channel._get_publish_topics('celery.pidbox', '') == [
            '/0.celery.pidbox',
        ]

    def test_enabled_uses_current_and_legacy_topics(self):
        channel = self._channel(db=3, sentinel_fanout_compat=True)

        assert channel.sentinel_fanout_compat is True
        assert channel.keyprefix_fanout == '/3.'
        assert channel._legacy_keyprefix_fanout == '/{db}.'
        assert channel._fanout_compat_active
        assert channel._get_publish_topics('celery.pidbox', '') == [
            '/3.celery.pidbox', '/{db}.celery.pidbox',
        ]

    def test_legacy_prefix_survives_creating_a_second_pool(self):
        from kombu.transport.redis import SentinelChannel

        channel = self._channel(sentinel_fanout_compat=True)
        with patch.object(SentinelChannel, '_sentinel_managed_pool'):
            channel._get_pool(asynchronous=True)

        assert channel.keyprefix_fanout == '/0.'
        assert channel._legacy_keyprefix_fanout == '/{db}.'
        assert channel._fanout_compat_active

    def test_enabled_topics_honour_fanout_patterns(self):
        channel = self._channel(sentinel_fanout_compat=True)

        assert channel._get_publish_topics('celery.pidbox', 'worker.*') == [
            '/0.celery.pidbox/worker.*', '/{db}.celery.pidbox/worker.*',
        ]

    @pytest.mark.parametrize('fanout_prefix', [False, 'custom.'])
    def test_inactive_when_prefix_has_no_db_placeholder(self, fanout_prefix):
        channel = self._channel(
            sentinel_fanout_compat=True, fanout_prefix=fanout_prefix)

        assert not channel._fanout_compat_active
        assert len(channel._get_publish_topics('celery.pidbox', '')) == 1

    def test_put_fanout_publishes_to_both_topics(self):
        channel = self._channel(sentinel_fanout_compat=True)
        client = Mock(name='client')
        channel._create_client = Mock(return_value=client)
        body = {'hello': 'world'}

        channel._put_fanout('celery.pidbox', body, '')

        channel._create_client.assert_called_once()
        assert client.publish.call_args_list == [
            call('/0.celery.pidbox', dumps(body)),
            call('/{db}.celery.pidbox', dumps(body)),
        ]

    def test_put_fanout_batch_publishes_to_both_topics(self):
        channel = self._channel(sentinel_fanout_compat=True)
        batch = Mock(name='publish_batch')
        body = {'hello': 'world'}

        channel._put_fanout('celery.pidbox', body, '', _publish_batch=batch)

        assert batch.add.call_args_list == [
            call('publish', '/0.celery.pidbox', dumps(body)),
            call('publish', '/{db}.celery.pidbox', dumps(body)),
        ]

    def test_put_fanout_disabled_publishes_to_current_topic_only(self):
        channel = self._channel()
        client = Mock(name='client')
        channel._create_client = Mock(return_value=client)
        body = {'hello': 'world'}

        channel._put_fanout('celery.pidbox', body, '')

        client.publish.assert_called_once_with(
            '/0.celery.pidbox', dumps(body))

    def test_subscribe_to_both_topics(self):
        channel = self._channel(sentinel_fanout_compat=True)
        channel.subclient = Mock(name='subclient')
        channel._fanout_queues = {'q': ('celery.pidbox', '')}
        channel.active_fanout_queues.add('q')

        channel._subscribe()

        channel.subclient.psubscribe.assert_called_once_with(
            ['/0.celery.pidbox', '/{db}.celery.pidbox'])

    def test_subscribe_disabled_uses_current_topic_only(self):
        channel = self._channel()
        channel.subclient = Mock(name='subclient')
        channel._fanout_queues = {'q': ('celery.pidbox', '')}
        channel.active_fanout_queues.add('q')

        channel._subscribe()

        channel.subclient.psubscribe.assert_called_once_with(
            ['/0.celery.pidbox'])

    def test_unsubscribe_from_both_topics(self):
        channel = self._channel(sentinel_fanout_compat=True)
        channel.subclient = Mock(name='subclient')
        channel._fanout_queues = {'q': ('celery.pidbox', '')}

        channel._unsubscribe_from('q')

        channel.subclient.punsubscribe.assert_called_once_with(
            ['/0.celery.pidbox', '/{db}.celery.pidbox'])
        channel.subclient.unsubscribe.assert_not_called()

    def test_message_received_on_both_topics_is_delivered_once(self):
        channel = self._receiving_channel(sentinel_fanout_compat=True)
        message = self._message('tag-1')

        assert self._receive(channel, '/0.celery.pidbox', message) is True
        assert self._receive(channel, '/{db}.celery.pidbox', message) is False

        channel.connection._deliver.assert_called_once_with(message, 'q')

    def test_distinct_messages_are_all_delivered(self):
        channel = self._receiving_channel(sentinel_fanout_compat=True)
        first, second = self._message('tag-1'), self._message('tag-2')

        assert self._receive(channel, '/0.celery.pidbox', first) is True
        assert self._receive(channel, '/{db}.celery.pidbox', second) is True

        assert channel.connection._deliver.call_args_list == [
            call(first, 'q'), call(second, 'q'),
        ]

    def test_messages_without_delivery_tag_are_not_deduplicated(self):
        channel = self._receiving_channel(sentinel_fanout_compat=True)
        message = {'body': 'ping', 'properties': {}}

        assert self._receive(channel, '/0.celery.pidbox', message) is True
        assert self._receive(channel, '/{db}.celery.pidbox', message) is True

        assert channel.connection._deliver.call_count == 2

    def test_deduplication_history_is_bounded(self):
        channel = self._receiving_channel(sentinel_fanout_compat=True)
        channel._fanout_compat_dedup_size = 2

        for tag in ('tag-1', 'tag-2', 'tag-3'):
            self._receive(channel, '/0.celery.pidbox', self._message(tag))

        assert list(channel._seen_fanout_tags) == [
            ('celery.pidbox', 'tag-2'), ('celery.pidbox', 'tag-3'),
        ]
        # An evicted tag is no longer recognised as a duplicate.
        assert self._receive(
            channel, '/{db}.celery.pidbox', self._message('tag-1')) is True

    def test_disabled_does_not_deduplicate(self):
        channel = self._receiving_channel()
        message = self._message('tag-1')

        assert self._receive(channel, '/0.celery.pidbox', message) is True
        assert self._receive(channel, '/0.celery.pidbox', message) is True

        assert channel.connection._deliver.call_count == 2
        assert not channel._seen_fanout_tags


class test_GlobalKeyPrefixMixin:

    from kombu.transport.redis import GlobalKeyPrefixMixin

    global_keyprefix = "prefix_"
    mixin = GlobalKeyPrefixMixin()
    mixin.global_keyprefix = global_keyprefix

    @pytest.mark.parametrize('prefix', ['', 'prefix_'])
    @pytest.mark.parametrize('keys', [('queue',), ('queue', 'other_queue')])
    def test_prefix_exists_args(self, prefix, keys):
        mixin = self.GlobalKeyPrefixMixin()
        mixin.global_keyprefix = prefix

        assert mixin._prefix_args(('EXISTS', *keys)) == [
            'EXISTS', *(prefix + key for key in keys)
        ]

    @pytest.mark.parametrize('prefix', ['', 'prefix_'])
    @pytest.mark.parametrize('keys', [('queue',), ('queue', 'other_queue')])
    @patch('redis.Redis.execute_command')
    def test_exists_with_global_keyprefix(self, execute_command, prefix, keys):
        client = redis.PrefixedStrictRedis(global_keyprefix=prefix)

        client.exists(*keys)

        execute_command.assert_called_once()
        assert execute_command.call_args.args == (
            'EXISTS', *(prefix + key for key in keys)
        )

    def test_prefix_simple_args(self):
        for command in self.mixin.PREFIXED_SIMPLE_COMMANDS:
            prefixed_args = self.mixin._prefix_args([command, "fake_key"])
            assert prefixed_args == [
                command,
                f"{self.global_keyprefix}fake_key"
            ]

    def test_prefix_delete_args(self):
        prefixed_args = self.mixin._prefix_args([
            "DEL",
            "fake_key",
            "fake_key2",
            "fake_key3"
        ])

        assert prefixed_args == [
            "DEL",
            f"{self.global_keyprefix}fake_key",
            f"{self.global_keyprefix}fake_key2",
            f"{self.global_keyprefix}fake_key3",
        ]

    def test_prefix_brpop_args(self):
        prefixed_args = self.mixin._prefix_args([
            "BRPOP",
            "fake_key",
            "fake_key2",
            "not_prefixed"
        ])

        assert prefixed_args == [
            "BRPOP",
            f"{self.global_keyprefix}fake_key",
            f"{self.global_keyprefix}fake_key2",
            "not_prefixed",
        ]

    def test_prefix_evalsha_args(self):
        prefixed_args = self.mixin._prefix_args([
            "EVALSHA",
            "not_prefixed",
            "not_prefixed",
            "fake_key",
            "not_prefixed",
        ])

        assert prefixed_args == [
            "EVALSHA",
            "not_prefixed",
            "not_prefixed",
            f"{self.global_keyprefix}fake_key",
            "not_prefixed",
        ]


def test_transport_imports_when_redis_parent_module_was_evicted():
    import kombu.transport

    saved_redis = sys.modules.pop('redis')
    saved_transport = sys.modules.pop('kombu.transport.redis')
    try:
        assert not hasattr(importlib.import_module('redis'), 'client')
        assert importlib.import_module('kombu.transport.redis').Transport
    finally:
        sys.modules['redis'] = saved_redis
        sys.modules['kombu.transport.redis'] = saved_transport
        kombu.transport.redis = saved_transport


def test_import_without_packaging():
    # packaging is only in the redis extra; the transport must not need it.
    code = (
        "import sys\n"
        "sys.modules['packaging'] = None\n"
        "sys.modules['packaging.version'] = None\n"
        "import kombu.transport.redis as r\n"
        "assert r.redis is not None\n"
    )
    subprocess.run([sys.executable, '-c', code], check=True)


def test_transport_imports_with_prerelease_redis_version():
    import redis as real_redis

    import kombu.transport

    saved_transport = sys.modules.pop('kombu.transport.redis')
    try:
        with patch.object(real_redis, 'VERSION', (5, 3, '0b5')):
            mod = importlib.import_module('kombu.transport.redis')
            assert mod._REDIS_GET_CONNECTION_WITHOUT_ARGS is True
    finally:
        sys.modules['kombu.transport.redis'] = saved_transport
        kombu.transport.redis = saved_transport


class test_MultiChannelPoller_pubsub_instantiation_event:
    """Pub/sub instantiation event for pre-acquired LISTEN connections.

    The poller pre-acquires the pub/sub (LISTEN) connection in
    ``_client_registered`` so it can register the socket before SUBSCRIBE.
    Redis-py only dispatches
    ``AfterPubSubConnectionInstantiationEvent`` — which attaches streaming
    re-authentication (``RegisterReAuthForPubSub``) — when PubSub acquires
    the connection itself, so the pre-acquired connection would never be
    re-authenticated when a RESP3 streaming credential provider rotates
    its token.

    See https://github.com/celery/kombu/issues/2927.
    """

    def setup_method(self):
        self.Poller = redis.MultiChannelPoller

    def test_dispatches_event_for_preacquired_pubsub_connection(self):
        pytest.importorskip('redis.event')
        from redis.event import AfterPubSubConnectionInstantiationEvent
        poller = self.Poller()
        channel = Mock()
        client = Mock(name='subclient')
        client.connection = None
        connection = Mock(name='connection')
        client.connection_pool.get_connection.return_value = connection

        poller._client_registered(channel, client, 'LISTEN')

        client._event_dispatcher.dispatch.assert_called_once()
        (event,), _ = client._event_dispatcher.dispatch.call_args
        assert isinstance(event, AfterPubSubConnectionInstantiationEvent)
        assert event.pubsub_connection is connection
        assert event.connection_pool is client.connection_pool
        assert event.connection_lock is client._lock

    def test_no_event_when_connection_already_acquired(self):
        poller = self.Poller()
        channel = Mock()
        client = Mock(name='subclient')
        client.connection._sock = Mock()
        poller._chan_to_sock[(channel, client, 'LISTEN')] = Mock()

        poller._client_registered(channel, client, 'LISTEN')

        client._event_dispatcher.dispatch.assert_not_called()
        client.connection_pool.get_connection.assert_not_called()

    def test_no_event_for_plain_client(self):
        # The BRPOP client is a plain Redis client.  A real one also
        # carries an ``_event_dispatcher`` but has no pub/sub ``_lock``,
        # so dispatching for it would raise AttributeError; the notify
        # must stay limited to the LISTEN path.
        class FakeConnection(redis.redis.Connection):
            def connect(self):
                self._sock = Mock(name='sock')
                self._sock.fileno.return_value = 13

        pool = redis.redis.ConnectionPool(connection_class=FakeConnection)
        client = redis.redis.Redis(connection_pool=pool)
        assert client._event_dispatcher is not None  # plain client has one
        assert not hasattr(client, '_lock')  # ... but no pub/sub lock

        poller = self.Poller()
        poller.poller = Mock()
        assert poller._client_registered(Mock(), client, 'BRPOP') is False

    def test_streaming_provider_attaches_and_reauths_resp3(self):
        """End-to-end with real redis-py objects, offline.

        A pre-acquired RESP3 pub/sub connection must end up with the
        provider's re-auth callback attached, and a rotated token must be
        flushed as an in-place AUTH on that connection.
        """
        credentials = pytest.importorskip('redis.credentials')
        pytest.importorskip('redis.event')

        class FakeToken:
            def try_get(self, key):
                return None

            def get_value(self):
                return 'rotated-token'

        class FakeStreamingProvider(
                credentials.StreamingCredentialProvider):
            def __init__(self):
                self.next_callbacks = []
                self.error_callbacks = []

            def get_credentials(self):
                return 'initial-token'

            def on_next(self, callback):
                self.next_callbacks.append(callback)

            def on_error(self, callback):
                self.error_callbacks.append(callback)

            def is_streaming(self):
                return True

        class FakeConnection(redis.redis.Connection):
            def connect(self):
                self._sock = Mock(name='sock')
                self._sock.fileno.return_value = 13

        provider = FakeStreamingProvider()
        pool = redis.redis.ConnectionPool(
            connection_class=FakeConnection,
            credential_provider=provider,
            protocol=3,
        )
        pubsub = redis.redis.Redis(connection_pool=pool).pubsub()
        assert pubsub.connection is None

        poller = self.Poller()
        poller._client_registered(Mock(name='channel'), pubsub, 'LISTEN')

        connection = pubsub.connection
        assert connection is not None
        # The event attached the provider's re-auth callback.
        assert len(provider.next_callbacks) == 1

        connection.send_command = Mock(name='send_command')
        connection.read_response = Mock(name='read_response')
        provider.next_callbacks[0](FakeToken())

        connection.send_command.assert_called_once()
        assert connection.send_command.call_args[0][0] == 'AUTH'
        connection.read_response.assert_called_once_with()

    def _fake_streaming_setup(self, protocol=3):
        credentials = pytest.importorskip('redis.credentials')
        pytest.importorskip('redis.event')

        class FakeToken:
            def try_get(self, key):
                return None

            def get_value(self):
                return 'rotated-token'

        class FakeStreamingProvider(
                credentials.StreamingCredentialProvider):
            def __init__(self):
                self.next_callbacks = []
                self.error_callbacks = []

            def get_credentials(self):
                return 'initial-token'

            def on_next(self, callback):
                self.next_callbacks.append(callback)

            def on_error(self, callback):
                self.error_callbacks.append(callback)

            def is_streaming(self):
                return True

        class FakeConnection(redis.redis.Connection):
            def connect(self):
                self._sock = Mock(name='sock')
                self._sock.fileno.return_value = 13

        provider = FakeStreamingProvider()
        pool = redis.redis.ConnectionPool(
            connection_class=FakeConnection,
            credential_provider=provider,
            protocol=protocol,
        )
        pubsub = redis.redis.Redis(connection_pool=pool).pubsub()
        return provider, pubsub

    def test_repeated_registration_does_not_accumulate_listeners(self):
        """Reconnect cycles must not stack re-auth callbacks.

        Kombu never releases the pub/sub connection back to the pool (it
        disconnects in place), so the pre-acquire branch runs once per
        subclient lifetime and the provider ends up with exactly one
        re-auth callback, however often the poller re-registers.
        """
        provider, pubsub = self._fake_streaming_setup()
        poller = self.Poller()
        channel = Mock(name='channel')

        poller._client_registered(channel, pubsub, 'LISTEN')
        poller._client_registered(channel, pubsub, 'LISTEN')
        # kombu's reconnect path: in-place disconnect, same object.
        pubsub.connection.disconnect()
        poller._client_registered(channel, pubsub, 'LISTEN')
        poller._client_registered(channel, pubsub, 'LISTEN')

        assert len(provider.next_callbacks) == 1

    def test_non_streaming_provider_gets_no_callback(self):
        credentials = pytest.importorskip('redis.credentials')

        class PlainProvider(credentials.CredentialProvider):
            def get_credentials(self):
                return 'static-token'

        class FakeConnection(redis.redis.Connection):
            def connect(self):
                self._sock = Mock(name='sock')
                self._sock.fileno.return_value = 13

        pool = redis.redis.ConnectionPool(
            connection_class=FakeConnection,
            credential_provider=PlainProvider(),
            protocol=3,
        )
        pubsub = redis.redis.Redis(connection_pool=pool).pubsub()
        poller = self.Poller()
        # Must not raise, even though the event is dispatched.
        poller._client_registered(Mock(name='channel'), pubsub, 'LISTEN')
        assert pubsub.connection is not None
