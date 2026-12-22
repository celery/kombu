"""What only a Redis Cluster with several masters can show.

The suite in ``test_redis.py`` sets ``hash_tag``, which puts every key in one
slot. These tests spread the keys, and check first that they really did.
"""

from __future__ import annotations

import os
from collections import Counter
from itertools import count
from time import monotonic, sleep
from uuid import uuid4

import pytest
import redis

import kombu
from kombu.asynchronous.hub import Hub

pytestmark = [
    pytest.mark.env('redis'),
    pytest.mark.skipif(
        os.environ.get('REDIS_CLUSTER', '').lower() not in ('1', 'true', 'yes'),
        reason='needs a Redis Cluster',
    ),
]

HOST = os.environ.get('REDIS_HOST', '127.0.0.1')
PORT = int(os.environ.get('REDIS_6379_TCP', '6370'))


@pytest.fixture
def cluster():
    client = redis.RedisCluster(host=HOST, port=PORT, decode_responses=True)
    assert len(client.get_primaries()) >= 3
    yield client
    client.close()


@pytest.fixture
def name():
    return f'cluster-{uuid4().hex}'


def connect(name, **options):
    return kombu.Connection(
        f'rediscluster://{HOST}:{PORT}',
        transport_options={
            'unacked_key': f'{name}-unacked',
            'unacked_index_key': f'{name}-unacked-index',
            'unacked_mutex_key': f'{name}-unacked-mutex',
            **options,
        },
    )


def port_of(cluster, key):
    return cluster.get_node_from_key(key).port


def names_where(name, wanted):
    """Yield names based on ``name`` that ``wanted`` accepts."""
    return (n for n in (f'{name}-{i}' for i in count()) if wanted(n))


def consume_until(conn, done, timeout=10):
    deadline = monotonic() + timeout
    while not done() and monotonic() < deadline:
        try:
            conn.drain_events(timeout=1)
        except TimeoutError:
            pass
    assert done()


@pytest.mark.parametrize('options', [
    {'hash_tag': '{%s}'},
    {'hash_tag': '{%s}', 'global_keyprefix': '%s:'},
    {'global_keyprefix': '%s:'},
    {},
], ids=lambda options: '+'.join(options) or 'plain')
def test_restore_visible_redelivers(cluster, name, options):
    options = {key: value % name for key, value in options.items()}
    prefix = options.get('hash_tag', '') + options.get('global_keyprefix', '')
    # Pick a lock whose prefixed and bare names are on different masters.
    mutex = next(names_where(name, lambda n: not prefix or (
        port_of(cluster, prefix + n) != port_of(cluster, n))))
    queue = kombu.Queue(name, routing_key=name)
    received = []

    def on_message(body, message):
        received.append((body, message.delivery_info.get('redelivered')))
        message.ack()

    with connect(name, unacked_mutex_key=mutex, visibility_timeout=1,
                 **options) as conn:
        try:
            conn.Producer().publish('lost', routing_key=name, declare=[queue])
            channel = conn.channel()
            assert queue(channel).get().payload == 'lost'
            assert cluster.hlen(f'{prefix}{name}-unacked') == 1
            sleep(1.1)

            conn.default_channel.qos.restore_visible(interval=1)

            assert cluster.hlen(f'{prefix}{name}-unacked') == 0
            assert not cluster.exists(prefix + mutex)
            channel.qos._delivered.clear()  # As if its consumer had died.
            with conn.Consumer(queue, callbacks=[on_message]):
                consume_until(conn, lambda: received)
            assert received == [('lost', True)]
        finally:
            queue(conn.default_channel).delete()


@pytest.mark.parametrize('path', ['hub', 'drain_events'])
def test_consumes_queues_in_different_slots_of_one_master(
        cluster, name, path):
    port = port_of(cluster, name)
    names = names_where(name, lambda n: port_of(cluster, n) == port)
    queues = [kombu.Queue(next(names)) for _ in range(3)]
    assert len({cluster.keyslot(queue.name) for queue in queues}) == 3
    received = []

    with connect(name) as conn:
        try:
            for queue in queues:
                conn.Producer().publish(
                    queue.name, routing_key=queue.name, declare=[queue])
            with conn.Consumer(queues, callbacks=[
                    lambda body, message: (received.append(body),
                                           message.ack())]):
                if path == 'hub':
                    hub = Hub()
                    try:
                        conn.register_with_event_loop(hub)
                        deadline = monotonic() + 10
                        while len(received) < 3 and monotonic() < deadline:
                            hub.run_once()
                    finally:
                        hub.close()
                else:
                    consume_until(conn, lambda: len(received) == 3)
            assert sorted(received) == sorted(q.name for q in queues)
            assert cluster.hlen(f'{name}-unacked') == 0
        finally:
            for queue in queues:
                queue(conn.default_channel).delete()


def test_global_keyprefix_without_hash_tag(cluster, name):
    prefix = f'{name}:'
    # Prefixing the name twice would pick another master than prefixing once.
    queue = kombu.Queue(next(names_where(name, lambda n: (
        port_of(cluster, prefix + n) != port_of(cluster, prefix * 2 + n)))))
    received = []

    with connect(name, global_keyprefix=prefix) as conn:
        try:
            conn.Producer().publish(
                'hello', routing_key=queue.name, declare=[queue])
            assert cluster.llen(prefix + queue.name) == 1
            with conn.Consumer(queue, callbacks=[
                    lambda body, message: (received.append(body),
                                           message.ack())]):
                consume_until(conn, lambda: received)
            assert received == ['hello']
            assert cluster.hlen(f'{prefix}{name}-unacked') == 0
        finally:
            queue(conn.default_channel).delete()


@pytest.mark.parametrize('hash_tag', ['', '{%s}'], ids=['plain', 'hash_tag'])
def test_purge_and_delete(cluster, name, hash_tag):
    prefix = hash_tag and hash_tag % name
    queue = kombu.Queue(name, kombu.Exchange(name), routing_key=name)

    with connect(name, hash_tag=prefix) as conn:
        bound = queue(conn.default_channel)
        bound.declare()
        for priority in (0, 3, 9):
            conn.Producer().publish(
                priority, exchange=name, routing_key=name, priority=priority)
        assert bound.purge() == 3
        assert bound.purge() == 0

        conn.Producer().publish('left', exchange=name, routing_key=name)
        assert cluster.exists(prefix + name)
        assert conn.default_channel._has_queue(name)
        assert bound.queue_declare(passive=True).message_count == 1
        bound.delete()
        assert not cluster.exists(prefix + name)
        assert not cluster.exists(f'{prefix}_kombu.binding.{name}')


@pytest.mark.parametrize('hash_tag', ['', '{%s}'], ids=['plain', 'hash_tag'])
def test_expiring_queue(cluster, name, hash_tag):
    prefix = hash_tag and hash_tag % name
    queue = kombu.Queue(name, kombu.Exchange(name), routing_key=name, expires=60)
    received = []

    with connect(name, hash_tag=prefix) as conn:
        try:
            conn.Producer().publish(
                'hello', exchange=name, routing_key=name, declare=[queue])
            assert 0 < cluster.pttl(prefix + name) <= 60_000
            with conn.Consumer(queue, callbacks=[
                    lambda body, message: (received.append(body),
                                           message.ack())]):
                consume_until(conn, lambda: received)
            assert received == ['hello']
        finally:
            queue(conn.default_channel).delete()
        assert not cluster.exists(f'{prefix}_kombu.binding.{name}')


def test_overdue_brpop_is_dropped_while_others_wait(cluster, name):
    stale = kombu.Queue(name)
    live = kombu.Queue(next(names_where(
        name, lambda n: port_of(cluster, n) != port_of(cluster, name))))
    received = []

    with connect(name) as conn:
        try:
            with conn.Consumer([stale, live], callbacks=[
                    lambda body, message: (received.append(body),
                                           message.ack())]) as consumer:
                cycle, channel = conn.transport.cycle, consumer.channel
                cycle.on_poll_start()
                by_queue = {
                    queue.name: cycle._chan_slot_to_conn[
                        channel, cluster.keyslot(queue.name)]
                    for queue in (stale, live)}
                pending = channel._in_poll_connections
                assert set(pending) == set(by_queue.values())
                pending[by_queue[stale.name]] -= 3600

                cycle.maybe_check_brpop_health()

                assert list(pending) == [by_queue[live.name]]
                conn.Producer().publish('after', routing_key=stale.name)
                consume_until(conn, lambda: received)
            assert received == ['after']
        finally:
            for queue in (stale, live):
                queue(conn.default_channel).delete()


def test_batch_publishes_immediately(cluster, name):
    queue = kombu.Queue(name)
    with connect(name) as conn:
        producer = conn.Producer()
        assert not producer.supports_batch_publish
        with producer.batch():
            producer.publish('now', routing_key=name, declare=[queue])
            assert cluster.llen(name) == 1
        queue(conn.default_channel).get(no_ack=True)


def test_busy_queue_sends_no_extra_brpop_for_an_idle_one(cluster, name):
    busy = kombu.Queue(name)
    idle = kombu.Queue(next(names_where(
        name, lambda n: port_of(cluster, n) != port_of(cluster, name))))
    sent = Counter()
    received = []

    def spy(conn):
        send_command = conn.send_command

        def send(*args, **kwargs):
            if args[0] == 'BRPOP':
                sent[args[1]] += 1
            return send_command(*args, **kwargs)
        conn.send_command = send

    with connect(name) as conn:
        try:
            with conn.Consumer([busy, idle], callbacks=[
                    lambda body, message: (received.append(body),
                                           message.ack())]) as consumer:
                cycle = conn.transport.cycle
                for bconn in cycle._get_conns_for_channel(consumer.channel):
                    spy(bconn)
                started = monotonic()
                for i in range(30):
                    conn.Producer().publish(i, routing_key=name)
                consume_until(conn, lambda: len(received) == 30)
                elapsed = monotonic() - started
            assert received == list(range(30))
            # Each unanswered BRPOP blocks for a second.
            assert 1 <= sent[idle.name] <= elapsed + 2
        finally:
            for queue in (busy, idle):
                queue(conn.default_channel).delete()
