"""Redis cluster transport module for Kombu.

Features
========
* Type: Virtual
* Supports Direct: Yes
* Supports Topic: Yes
* Supports Fanout: Yes
* Supports Priority: Yes (If hash_tag is set)
* Supports TTL: No

Hash tags
=========
Redis Cluster spreads keys over hash slots, and the slots over the masters.
Commands on several keys, such as transactions, need all of them in one slot.
Set the ``hash_tag`` transport option to put every key the transport uses in
the same slot. It has to include the braces, and is put in front of every key
as it is, before ``global_keyprefix``:

.. code-block:: python

    # The queue ``celery`` is stored in ``{kombu}myapp:celery``.
    Connection('rediscluster://localhost:6379', transport_options={
        'hash_tag': '{kombu}', 'global_keyprefix': 'myapp:'})

Without the braces (``'kombu'``) it is only a prefix, and the keys still end
up in different slots.

With ``hash_tag``:

* Priorities work, and unacknowledged messages are restored in a transaction.
* One master takes the whole load of the broker. The cluster gives failover,
  but doesn't spread the load.

Without ``hash_tag``:

* Queues are spread over the masters.
* Message priorities are ignored, and a message can be lost or delivered
  twice if a consumer dies while it restores the message.
* Queues with ``expires`` expire, but their bindings stay until the queue is
  deleted.
* A consumer uses a connection for every hash slot that it has queues in, so
  ``max_connections`` (per node, 10 by default) has to be higher than the
  number of queues it consumes.

In both cases, a message is lost if its consumer dies right between taking it
from the queue and recording it as unacknowledged. The standalone transport
does both in one step.

Connection String
=================
Connection string has the following format:

.. code-block::

    rediscluster://[USER:PASSWORD@]REDIS_CLUSTER_ADDRESS[:PORT]
    redisclusters://[USER:PASSWORD@]REDIS_CLUSTER_ADDRESS[:PORT]

Use ``redisclusters://`` (or pass ``ssl=...`` to :class:`~kombu.Connection`)
for TLS. Redis Cluster has no logical databases; the URL path is ignored.

Transport Options
=================
* ``sep``
* ``ack_emulation``: (bool) If set to True transport will
  simulate Acknowledge of AMQP protocol.
* ``unacked_key``
* ``unacked_index_key``
* ``unacked_mutex_key``
* ``unacked_mutex_expire``
* ``visibility_timeout``
* ``unacked_restore_limit``
* ``fanout_prefix``
* ``fanout_patterns``
* ``global_keyprefix``: (str) The global key prefix to be prepended to all keys
* ``hash_tag``: (str) Hash tag, including its braces, such as ``'{kombu}'``,
  to prepend to all keys, before ``global_keyprefix``. See `Hash tags`_.
* ``socket_timeout``
* ``socket_connect_timeout``
* ``socket_keepalive``
* ``socket_keepalive_options``
* ``queue_order_strategy``
* ``max_connections``
* ``health_check_interval``
* ``retry_on_timeout``
* ``priority_steps``
"""

from __future__ import annotations

import errno
import functools
import os
from queue import Empty
from time import monotonic
from urllib.parse import quote

from redis.exceptions import (AskError, MovedError, RedisClusterException,
                              ResponseError, TryAgainError)

from kombu.exceptions import VersionMismatch
from kombu.log import get_logger
from kombu.transport import virtual
from kombu.utils.compat import register_after_fork
from kombu.utils.encoding import bytes_to_str
from kombu.utils.eventio import ERR, READ
from kombu.utils.json import dumps, loads
from kombu.utils.objects import cached_property

from ..utils.scheduling import cycle_by_name
from .redis import Channel as RedisChannel
from .redis import GlobalKeyPrefixMixin as RedisGlobalKeyPrefixMixin
from .redis import MultiChannelPoller as RedisMultiChannelPoller
from .redis import QoS as RedisQoS
from .redis import Transport as RedisTransport
from .redis import _after_fork_cleanup_channel
from .redis import _socket_readable

try:
    import redis
except ImportError:
    redis = None

logger = get_logger(__name__)
crit, warning = logger.critical, logger.warning


class GlobalKeyPrefixMixin(RedisGlobalKeyPrefixMixin):
    """Mixin to provide common logic for global key prefixing.

    ``pipeline`` mirrors :meth:`redis.cluster.RedisCluster.pipeline` so the
    prefixed client stays compatible across redis-py releases.
    """

    def pipeline(self, transaction=None, shard_hint=None):
        if shard_hint:
            raise RedisClusterException(
                "shard_hint is deprecated in cluster mode")

        return PrefixedRedisPipeline(
            nodes_manager=self.nodes_manager,
            commands_parser=self.commands_parser,
            startup_nodes=self.nodes_manager.startup_nodes,
            result_callbacks=self.result_callbacks,
            cluster_response_callbacks=self.cluster_response_callbacks,
            read_from_replicas=self.read_from_replicas,
            load_balancing_strategy=getattr(
                self, 'load_balancing_strategy', None),
            reinitialize_steps=self.reinitialize_steps,
            retry=getattr(self, 'retry', None),
            lock=self._lock,
            transaction=transaction,
            event_dispatcher=getattr(self, '_event_dispatcher', None),
            global_keyprefix=self.global_keyprefix,
        )


class PrefixedStrictRedis(GlobalKeyPrefixMixin, redis.RedisCluster):
    """Returns a ``RedisCluster`` client that prefixes the keys it uses."""

    def __init__(self, *args, **kwargs):
        self.global_keyprefix = kwargs.pop('global_keyprefix', '')
        redis.RedisCluster.__init__(self, *args, **kwargs)

    def pubsub(self, **kwargs):
        return PrefixedRedisPubSub(
            self,
            global_keyprefix=self.global_keyprefix,
            **kwargs,
        )


class PrefixedRedisPipeline(GlobalKeyPrefixMixin, redis.cluster.ClusterPipeline):
    """Custom Redis cluster pipeline that takes global_keyprefix into consideration."""

    def __init__(self, *args, **kwargs):
        self.global_keyprefix = kwargs.pop('global_keyprefix', '')
        redis.cluster.ClusterPipeline.__init__(self, *args, **kwargs)

    # redis-py's versions skip ``execute_command``, and so the prefix, and
    # can't be chained.

    def delete(self, *names):
        return self.execute_command('DEL', *names)

    def exists(self, *names):
        return self.execute_command('EXISTS', *names)


class PrefixedRedisPubSub(redis.cluster.ClusterPubSub):
    """Redis cluster pubsub client that takes global_keyprefix into consideration."""

    PUBSUB_COMMANDS = (
        "SUBSCRIBE",
        "UNSUBSCRIBE",
        "PSUBSCRIBE",
        "PUNSUBSCRIBE",
    )

    def __init__(self, *args, **kwargs):
        self.global_keyprefix = kwargs.pop('global_keyprefix', '')
        super().__init__(*args, **kwargs)

    def _prefix_args(self, args):
        args = list(args)
        command = args.pop(0)

        if command in self.PUBSUB_COMMANDS:
            args = [
                self.global_keyprefix + str(arg)
                for arg in args
            ]

        return [command, *args]

    def parse_response(self, *args, **kwargs):
        ret = super().parse_response(*args, **kwargs)
        if ret is None:
            return ret
        if not isinstance(ret, list):
            return ret

        message_type, *channels, message = ret
        return [
            message_type,
            *[channel[len(self.global_keyprefix):] for channel in channels],
            message,
        ]

    def execute_command(self, *args, **kwargs):
        return super().execute_command(*self._prefix_args(args), **kwargs)


class QoS(RedisQoS):
    """Redis cluster Ack Emulation.

    Redis doesn't support transaction, if keys are located on different slots/nodes.
    We must ensure all keys related to transaction are stored on a single slot.
    We can use hash tag to do that.
    Then we can take the node holding the slot as a single Redis instance, and run transaction on that node.

    Because node.redis_connection(redis.client.Redis) is not override-able, global_prefix cannot
    take effect in transaction. So we need to add prefix manually.
    """

    def restore_by_tag(self, tag, client=None, leftmost=False):

        def restore_transaction(pipe):
            p = pipe.hget(self.channel.global_keyprefix + self.unacked_key, tag)
            pipe.multi()
            self._remove_from_indices(tag, pipe, key_prefix=self.channel.global_keyprefix)
            if p:
                M, EX, RK = loads(bytes_to_str(p))
                self.channel._do_restore_message(M, EX, RK, pipe, leftmost, key_prefix=self.channel.global_keyprefix)

        with self.channel.conn_or_acquire(client) as client:
            if self.channel.hash_tag:
                node = self.channel._node_for_key(client, self.unacked_key)
                node.redis_connection.transaction(restore_transaction,
                                                  self.channel.global_keyprefix + self.unacked_key)
            else:
                # Without transactions, problems may occur
                p = client.hget(self.unacked_key, tag)
                with client.pipeline() as pipe:
                    self._remove_from_indices(tag, pipe)
                    if p:
                        M, EX, RK = loads(bytes_to_str(p))
                        self.channel._do_restore_message(M, EX, RK, pipe, leftmost)
                    pipe.execute()

    def _remove_from_indices(self, delivery_tag, pipe=None, key_prefix=''):
        with self.pipe_or_acquire(pipe) as pipe:
            return pipe.zrem(key_prefix + self.unacked_index_key, delivery_tag) \
                .hdel(key_prefix + self.unacked_key, delivery_tag)


class MultiChannelPoller(RedisMultiChannelPoller):
    """Async I/O poller for Redis cluster transport.

    A blocking pop can only name keys of one hash slot, even if one node has
    several of the slots, so a channel has a connection per slot it consumes
    from: one with ``hash_tag``, and at most one per queue without.
    """

    def __init__(self):
        super().__init__()
        # channel1
        #     |-> redis.connection1(fd1 <-> slot1 on node1)
        #     |-> redis.connection2(fd2 <-> slot2 on node1)
        # channel2
        #     |-> redis.connection3(fd3 <-> slot1 on node1)
        #     |-> redis.connection4(fd4 <-> slot3 on node3)

        # (channel, slot) -> conn
        self._chan_slot_to_conn = {}

    def close(self):
        for fd in self._chan_to_sock.values():
            try:
                self.poller.unregister(fd)
            except (KeyError, ValueError):
                pass
        self._channels.clear()
        self._fd_to_chan.clear()
        self._chan_to_sock.clear()
        self._chan_slot_to_conn.clear()

    def discard(self, channel):
        super().discard(channel)
        for key in [k for k in self._chan_slot_to_conn if k[0] is channel]:
            del self._chan_slot_to_conn[key]

    def _forget_connection(self, connection):
        """Drop the registrations of a connection and return their fds."""
        for key in list(self._chan_to_sock):
            if key[2] is connection:
                del self._chan_to_sock[key]
        fds = [fd for fd, (_, conn, _) in self._fd_to_chan.items()
               if conn is connection]
        for fd in fds:
            del self._fd_to_chan[fd]
        return fds

    def _on_connection_disconnect(self, connection):
        for fd in self._forget_connection(connection):
            try:
                self.poller.unregister(fd)
            except (KeyError, AttributeError, TypeError, ValueError):
                pass
            except OSError as exc:
                if exc.errno != errno.EBADF:
                    raise

    def _register(self, channel, client, conn, type):
        if (channel, client, conn, type) in self._chan_to_sock:
            self._unregister(channel, client, conn, type)
        if conn._sock is None:
            # We closed the connection when exception occurred during `_brpop_read`
            conn.connect()

        sock = conn._sock
        self._fd_to_chan[sock.fileno()] = (channel, conn, type)
        self._chan_to_sock[(channel, client, conn, type)] = sock
        self.poller.register(sock, self.eventflags)

    def _unregister(self, channel, client, conn, type):
        self.poller.unregister(self._chan_to_sock[(channel, client, conn, type)])

    def _get_conns_for_channel(self, channel):
        conns = set()
        client = channel.client
        for queue in channel.active_queues:
            # A queue's priority lists only exist with ``hash_tag``, and so
            # are in the slot of the queue.
            slot = channel._keyslot(client, queue)
            conn = self._chan_slot_to_conn.get((channel, slot))
            if conn is None:
                node = client.nodes_manager.get_node_from_slot(slot)
                pool = node.redis_connection.connection_pool
                try:
                    conn = pool.get_connection()
                except TypeError:
                    conn = pool.get_connection('_')
                self._chan_slot_to_conn[(channel, slot)] = conn
            conns.add(conn)
        return conns

    def _register_BRPOP(self, channel):
        conns = self._get_conns_for_channel(channel)

        for conn in conns:
            ident = (channel, channel.client, conn, 'BRPOP')
            if conn._sock is None or ident not in self._chan_to_sock:
                channel._in_poll = False
                self._register(*ident)
        if not channel._in_poll:
            channel._brpop_start()

    def _register_LISTEN(self, channel):
        conn = channel.subclient.connection
        ident = (channel, channel.subclient, conn, 'LISTEN')
        if conn._sock is None or ident not in self._chan_to_sock:
            channel._in_listen = False
            self._register(*ident)
        if not channel._in_listen:
            channel._subscribe()

    def _update_brpop_polling(self):
        # Cluster stores ``(channel, conn, type)`` in ``_fd_to_chan`` (one
        # BRPOP socket per slot).  The standalone poller's 2-tuple logic does
        # not apply; pause/resume is handled by skipping handlers when QoS is
        # full in ``on_readable``.
        return

    def maybe_check_brpop_health(self):
        # Cluster tracks every outstanding BRPOP in ``_in_poll_connections``
        # rather than a single one in ``channel._in_poll``.
        now = monotonic()
        for channel in self._channels:
            if not channel.brpop_timeout or not channel.health_check_interval:
                continue
            for connection, sent_at in list(
                    channel._in_poll_connections.items()):
                waited = now - sent_at
                if waited < (channel.brpop_timeout +
                             channel.health_check_interval):
                    continue
                sock = getattr(connection, '_sock', None)
                if sock is None or _socket_readable(sock):
                    continue
                warning(
                    'Redis Cluster BRPOP got no reply for %.0f seconds; '
                    'dropping stale connection', waited)
                try:
                    connection.disconnect()
                except Exception:
                    pass

    def on_readable(self, fileno):
        mapped = self._fd_to_chan.get(fileno)
        if mapped is None:
            return
        chan, conn, type = mapped
        if chan.qos.can_consume():
            try:
                chan.handlers[type](**{'conn': conn})
            except MovedError:
                # When a key is moved, the connection previously used to access
                # the key needs to be replaced after the move.
                self._unregister_connection(conn, fileno=fileno)
                raise Empty()

    def _unregister_connection(self, redis_connection, fileno=None):
        if not fileno and redis_connection._sock:
            fileno = redis_connection._sock.fileno()

        self._fd_to_chan.pop(fileno, None)
        for channel, client, conn, type in list(self._chan_to_sock.keys()):
            if conn == redis_connection:
                del self._chan_to_sock[(channel, client, conn, type)]

        for key, conn in list(self._chan_slot_to_conn.items()):
            if conn == redis_connection:
                del self._chan_slot_to_conn[key]
        try:
            self.poller.unregister(redis_connection._sock)
        except (KeyError, ValueError, AttributeError):
            pass

    def handle_event(self, fileno, event):
        mapped = self._fd_to_chan.get(fileno)
        if mapped is None:
            return
        if event & READ:
            return self.on_readable(fileno), self
        elif event & ERR:
            chan, conn, type = mapped
            chan._poll_error(conn, type)


class Channel(RedisChannel):
    """Redis Cluster Channel."""

    QoS = QoS

    _client = None
    _in_poll = False
    _in_listen = False

    hash_tag = ''
    unacked_key = 'unacked'
    unacked_index_key = 'unacked_index'
    unacked_mutex_key = 'unacked_mutex'
    global_keyprefix = ''

    #: Batches need a pool for a single node.
    supports_batch_publish = False

    from_transport_options = (
            RedisChannel.from_transport_options +
            ('hash_tag',)
    )

    def __init__(self, *args, **kwargs):
        # Apply transport options / virtual channel state first, then the
        # cluster-specific bits.  Do not call RedisChannel.__init__: it pings
        # a standalone pool client and registers a single BRPOP connection.
        virtual.Channel.__init__(self, *args, **kwargs)

        if not self.ack_emulation:
            self.QoS = virtual.QoS
        self._owner_pid = os.getpid()
        #: Connections with an unanswered BRPOP: when it was sent.
        self._in_poll_connections = {}
        self._registered = False
        self._sentinel_manager = None
        self._async_sentinel_manager = None
        self._expires = {}
        self._no_ack_queues = set()
        self._binding_expiry_refreshed_at = float('-inf')
        self._bindings_swept_at = float('-inf')
        self._queue_cycle = cycle_by_name(self.queue_order_strategy)()
        self.ResponseError = self._get_response_error()
        self.active_fanout_queues = set()
        self.auto_delete_queues = set()
        self._fanout_to_queue = {}
        self.handlers = {'BRPOP': self._brpop_read, 'LISTEN': self._receive}
        self.brpop_timeout = getattr(self.connection, 'brpop_timeout', None)

        if self.fanout_prefix:
            if isinstance(self.fanout_prefix, str):
                self.keyprefix_fanout = self.fanout_prefix
        else:
            self.keyprefix_fanout = ''

        if not self.hash_tag:
            self.priority_steps = [0]
        else:
            self.global_keyprefix = f'{self.hash_tag}{self.global_keyprefix}'

        self.Client = self._get_client()

        # Evaluate connection (matches RedisChannel).
        try:
            self.client.ping()
        except Exception:
            self._disconnect_pools()
            raise

        self.connection.cycle.add(self)
        self._registered = True
        self.connection_errors = self.connection.connection_errors

        if register_after_fork is not None:
            register_after_fork(self, _after_fork_cleanup_channel)

    def _after_fork(self):
        self._disconnect_pools()

    def _disconnect_pools(self):
        client = self._client
        if client is not None:
            client.disconnect_connection_pools()
            client.close()
        self._client = None
        self._in_poll_connections.clear()

    def _keyslot(self, client, key):
        # The prefixed client only prefixes the keys of commands.
        return client.keyslot(self.global_keyprefix + key)

    def _node_for_key(self, client, key):
        return client.nodes_manager.get_node_from_slot(
            self._keyslot(client, key))

    def _on_connection_disconnect(self, connection):
        if self._in_poll_connections.pop(connection, None) is not None:
            self._in_poll = None
        if self._in_listen is connection:
            self._in_listen = None
        if self.connection and self.connection.cycle:
            self.connection.cycle._on_connection_disconnect(connection)

    def _restore(self, message, leftmost=False):
        if not self.ack_emulation:
            return super()._restore(message)
        tag = message.delivery_tag

        def restore_transaction(pipe):
            P = pipe.hget(self.global_keyprefix + self.unacked_key, tag)
            pipe.multi()
            pipe.hdel(self.global_keyprefix + self.unacked_key, tag)
            if P:
                M, EX, RK = loads(bytes_to_str(P))
                self._do_restore_message(M, EX, RK, pipe, leftmost, key_prefix=self.global_keyprefix)

        with self.conn_or_acquire() as client:
            if self.hash_tag:
                node = self._node_for_key(client, self.unacked_key)
                node.redis_connection.transaction(restore_transaction, self.global_keyprefix + self.unacked_key)
            else:
                # Without transactions, problems may occur
                P = client.hget(self.unacked_key, tag)
                with client.pipeline() as pipe:
                    pipe.hdel(self.unacked_key, tag)
                    if P:
                        M, EX, RK = loads(bytes_to_str(P))
                        self._do_restore_message(M, EX, RK, pipe, leftmost)
                    pipe.execute()

    # The standalone transport pops with a script that also records the
    # message in ``unacked``, and wakes consumers through a list per queue.
    # A script's keys must share a hash slot, which only ``hash_tag``
    # guarantees, so this transport pops with RPOP and BRPOP instead and
    # needs no wake lists.

    def _pop(self, queue, record=False):
        with self.conn_or_acquire() as client:
            try:
                for pri in self.priority_steps:
                    item = client.rpop(self._q_for_pri(queue, pri))
                    if item:
                        return loads(bytes_to_str(item)), ''
            finally:
                self._maybe_update_queues_expire(client, queue)
        raise Empty()

    def _put(self, queue, message, **kwargs):
        pri = self._get_message_priority(message, reverse=False)
        key = self._q_for_pri(queue, pri)
        with self.conn_or_acquire() as client:
            if queue in self._expires:
                with client.pipeline() as pipe:
                    pipe.lpush(key, dumps(message))
                    for p in self.priority_steps:
                        pipe.pexpire(
                            self._q_for_pri(queue, p), self._expires[queue])
                    pipe.execute()
            else:
                client.lpush(key, dumps(message))

    # The scripts that expire binding tables use a table and the set of all
    # deadlines, so they need ``hash_tag`` as well. Without it, the binding
    # of an expiring queue stays until the queue is deleted.

    def _queue_bind(self, exchange, routing_key, pattern, queue):
        if self.hash_tag or queue not in self._expires:
            return super()._queue_bind(exchange, routing_key, pattern, queue)
        expires = self._expires.pop(queue)
        try:
            super()._queue_bind(exchange, routing_key, pattern, queue)
        finally:
            self._expires[queue] = expires

    def maybe_refresh_binding_expiry(self):
        if self.hash_tag:
            super().maybe_refresh_binding_expiry()

    def _brpop_start(self, timeout=1):
        queues = self._queue_cycle.consume(len(self.active_queues))
        if not queues:
            return
        pri_queues = [self._q_for_pri(queue, pri) for pri in self.priority_steps
                      for queue in queues]
        self._in_poll = True

        slot_to_keys = {}
        for key in pri_queues:
            slot_to_keys.setdefault(
                self._keyslot(self.client, key), []).append(key)

        for slot, keys in slot_to_keys.items():
            conn = self.connection.cycle._chan_slot_to_conn.get((self, slot))
            # A reply on one connection starts the next round for all. Those
            # still blocked must not get another BRPOP, or they pile up.
            if conn is None or conn in self._in_poll_connections:
                continue
            command_args = ['BRPOP', *keys, timeout]
            if self.global_keyprefix:
                command_args = self.client._prefix_args(command_args)
            conn.send_command(*command_args)
            self._in_poll_connections[conn] = monotonic()

    def _brpop_read(self, **options):
        conn = options.pop('conn', None)
        try:
            try:
                dest__item = conn.read_response('BRPOP', **options)
                if dest__item:
                    key, value = dest__item
                    key = key[len(self.global_keyprefix):]
                    dest__item = key, value
            except self.connection_errors:
                if conn is not None:
                    conn.disconnect()
                # Remove the failed node from the startup nodes before we try
                # to reinitialize the cluster
                target_node = self.client.nodes_manager.startup_nodes.pop(
                    f'{conn.host}:{conn.port}', None)
                # Reset the cluster node's connection
                if target_node is not None:
                    target_node.redis_connection = None
                self.client.nodes_manager.initialize()
                raise
            except MovedError:
                # poller need to remove conn
                self.client.nodes_manager.initialize()
                raise
            except (TryAgainError, AskError):
                # Must run before ResponseError: both are ResponseError subclasses.
                raise Empty()
            except ResponseError as exc:
                # Master -> replica transitions unblock outstanding BRPOP with
                # this error; refresh topology and treat as empty.
                if 'UNBLOCKED' not in str(exc):
                    raise
                if conn is not None:
                    try:
                        conn.disconnect()
                    except Exception:
                        pass
                self.client.nodes_manager.initialize()
                raise Empty()

            if dest__item:
                dest, item = dest__item
                dest = bytes_to_str(dest).rsplit(self.sep, 1)[0]
                self._queue_cycle.rotate(dest)
                self.connection._deliver(loads(bytes_to_str(item)), dest)
                return True
            else:
                raise Empty()
        finally:
            self._in_poll_connections.pop(conn, None)
            # To avoid inconsistencies between _in_poll and _in_poll_connections
            # in abnormal situations, _in_poll is set to None after any
            # connection being read.
            self._in_poll = None

    def _receive(self, **kwargs):
        super()._receive()

    def _poll_error(self, conn, type, **options):
        if type == 'LISTEN':
            self.subclient.parse_response()
        else:
            conn.read_response(type)

    def close(self):
        self._closing = True
        forked = self._owner_pid != os.getpid()

        # Only the owning process may consume the pending BRPOP responses.
        if not forked:
            for conn in list(self._in_poll_connections):
                try:
                    self._brpop_read(conn=conn)
                except (Empty, MovedError) + self.connection_errors:
                    pass
        if not self.closed:
            self.connection.cycle.discard(self)
            client = self.__dict__.get('client')
            if client is not None and not forked:
                try:
                    for queue in self._fanout_queues:
                        if queue in self.auto_delete_queues:
                            self.queue_delete(queue, client=client)
                except self.connection_errors:
                    pass
            self._disconnect_pools()
            self._close_clients()
        virtual.Channel.close(self)

    def _close_clients(self):
        for attr in 'client', 'subclient':
            try:
                client = self.__dict__[attr]
                if attr == 'client':
                    client.disconnect_connection_pools()
                    client.close()
                if attr == 'subclient':
                    connection, client.connection = client.connection, None
                    # The Redis server will automatically detect the disconnection of the client connection
                    # and clean up all subscription states of the client.
                    connection.disconnect()
            except (KeyError, AttributeError, self.ResponseError):
                pass

    def _connparams(self, asynchronous=False):
        conn_params = super()._connparams(asynchronous=asynchronous)
        # Redis Cluster has no SELECT / logical databases.
        conn_params.pop('db', None)
        conn_params.pop('connection_class', None)
        connection_cls = redis.Connection
        use_ssl = bool(self.connection.client.ssl)
        if use_ssl:
            connection_cls = redis.SSLConnection

        if asynchronous:
            channel = self

            class ManagedConnection(connection_cls):
                def disconnect(self, *args):
                    super().disconnect(*args)
                    if channel._registered:
                        channel._on_connection_disconnect(self)

            class ManagedConnectionPool(redis.ConnectionPool):
                def __init__(self, *args, **kwargs):
                    kwargs['connection_class'] = ManagedConnection
                    super().__init__(*args, **kwargs)

            conn_params['connection_pool_class'] = ManagedConnectionPool

        # RedisCluster bootstraps from ``url``; use rediss:// for TLS so
        # redis-py selects SSLConnection (and keep password/username).
        host = conn_params.get('host') or '127.0.0.1'
        port = conn_params.get('port') or self.connection.default_port
        username = conn_params.get('username')
        password = conn_params.get('password')
        scheme = 'rediss' if use_ssl else 'redis'
        if username is not None or password is not None:
            user = quote(username or '', safe='')
            pwd = quote(password or '', safe='')
            auth = f'{user}:{pwd}@'
        else:
            auth = ''
        conn_params['url'] = f'{scheme}://{auth}{host}:{port}'
        return conn_params

    def _create_client(self, asynchronous=False):
        if self._client is None:
            conn_params = self._connparams(asynchronous=asynchronous)
            self._client = self.Client(**conn_params)
        return self._client

    def _get_client(self):
        if redis.VERSION < (4, 1, 0):
            raise VersionMismatch(
                'Redis cluster transport requires redis-py versions 4.1.0 or later. '
                'You have {0.__version__}'.format(redis))

        return functools.partial(
            PrefixedStrictRedis,
            global_keyprefix=self.global_keyprefix,
        )

    @cached_property
    def subclient(self):
        client = self._create_client(asynchronous=True)
        pubsub_client = client.pubsub()
        # Init connection and connection pool in client.
        # `ClusterPubSub` initializes the connection and connection pool
        # when `execute_command` is called for the first time
        pubsub_client.ping()
        return pubsub_client

    def _do_restore_message(self, payload, exchange, routing_key,
                            pipe, leftmost=False, key_prefix=''):
        try:
            try:
                payload['headers']['redelivered'] = True
                payload['properties']['delivery_info']['redelivered'] = True
            except KeyError:
                pass
            for queue in self._lookup(exchange, routing_key):
                pri = self._get_message_priority(payload, reverse=False)

                (pipe.lpush if leftmost else pipe.rpush)(
                    key_prefix + self._q_for_pri(queue, pri), dumps(payload),
                )
        except self.connection_errors:
            # Abort the transaction: it would otherwise remove the message
            # from the unacked hash without requeueing it.
            raise
        except Exception:
            crit('Could not restore message: %r', payload, exc_info=True)


class Transport(RedisTransport):
    """Redis Cluster Transport."""

    Channel = Channel

    driver_type = 'rediscluster'
    driver_name = 'rediscluster'
    supports_batch_publish = False

    # Bootstrap / topology failures surface as RedisClusterException.
    connection_errors = RedisTransport.connection_errors + (
        RedisClusterException,)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cycle = MultiChannelPoller()

    def register_with_event_loop(self, connection, loop):
        super().register_with_event_loop(connection, loop)
        cycle = self.cycle

        def _on_disconnect(conn):
            for fd in cycle._forget_connection(conn):
                loop.remove(fd)

        cycle._on_connection_disconnect = _on_disconnect
