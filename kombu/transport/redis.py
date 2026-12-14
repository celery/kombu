"""Redis transport module for Kombu.

Features
========
* Type: Virtual
* Supports Direct: Yes
* Supports Topic: Yes
* Supports Fanout: Yes
* Supports Priority: Yes
* Supports Queue TTL: Yes
* Supports Message TTL: No

Supported Servers
=================
Redis 6.2 and later is supported (6.2, 7.2, 7.4 and 8.x), and so is
Valkey 7.2 and later. Redis 6.0 works on a best-effort basis for the
5.7 series, but it no longer gets security fixes, so kombu logs an error
when it connects to a server older than 6.2. Upgrade the server.

Connection String
=================
Connection string has the following format:

.. code-block::

    redis://[USER:PASSWORD@]REDIS_ADDRESS[:PORT][/VIRTUALHOST]
    rediss://[USER:PASSWORD@]REDIS_ADDRESS[:PORT][/VIRTUALHOST]

To use sentinel for dynamic Redis discovery,
the connection string has following format:

.. code-block::

    sentinel://[USER:PASSWORD@]SENTINEL_ADDRESS[:PORT]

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
* ``unacked_restore_interval``: (int) Seconds between periodic
  ``restore_visible`` sweeps in the async (event loop / prefork) path.
  Defaults to ``10``. Lower this to recover abandoned messages faster when
  using a low ``visibility_timeout``.
* ``unacked_restore_throttle``: (int) Only run an actual Redis scan on every
  Nth ``restore_visible`` call. Defaults to ``10``. The effective async sweep
  period is roughly ``unacked_restore_interval * unacked_restore_throttle``
  seconds, so set this to ``1`` to make ``unacked_restore_interval`` the sole
  control.
* ``fanout_prefix``
* ``fanout_patterns``
* ``global_keyprefix``: (str) The global key prefix to be prepended to all keys
  used by Kombu
* ``socket_timeout``: (float) Timeout in seconds for blocking socket
  operations. Defaults to ``None`` (wait forever). Set it when the broker
  can disappear without closing the TCP connection (failover, NAT or
  firewall timeout): without it, a synchronous command such as a publish
  waits forever on the dead connection, and the checks enabled by
  ``health_check_interval`` never get a chance to run.
* ``socket_connect_timeout``
* ``socket_keepalive``
* ``socket_keepalive_options``
* ``queue_order_strategy``
* ``max_connections``
* ``health_check_interval``: (int) Passed to redis-py, and also the
  interval in seconds of kombu's own checks of the long-lived pub/sub and
  BRPOP connections. Defaults to ``25``; ``0`` disables them. A BRPOP
  connection whose reply is overdue by more than
  ``brpop_timeout + health_check_interval`` is dropped and reconnected, so a
  consumer stuck on a half-open connection recovers within about
  ``brpop_timeout + 2 * health_check_interval`` seconds (51 by default).
  The BRPOP check runs with the event loop and with
  :meth:`~kombu.Connection.drain_events`; the pub/sub check only with the
  event loop. See ``socket_timeout``.

  .. versionchanged:: 5.7.0
     The BRPOP connection is checked too.
* ``reauth_check_interval``: (int) How often, in seconds, to flush pending
  streaming re-authentication tokens (emitted by a
  ``redis.credentials.StreamingCredentialProvider`` such as the Entra ID /
  IAM providers) onto the long-lived BRPOP and pub/sub connections held by
  the transport. Defaults to ``10``. See :meth:`Channel.maybe_reauth`.
* ``retry_on_timeout``
* ``priority_steps``
* ``client_name``: (str) The name to use when connecting to Redis server.
* ``sentinel_fanout_compat``: (bool) Sentinel only.  When enabled the
  channel also publishes to, and subscribes on, the legacy fanout topic
  (literally ``/{db}.<exchange>``) used by kombu < 5.4.0, next to the
  current ``/<db>.<exchange>`` topic.  Enable it on every upgraded
  participant of fanout traffic (workers as well as Flower or any other
  client sending control commands) while performing a rolling upgrade
  from kombu < 5.4.0, so that mixed-version participants keep exchanging
  broadcast messages, and remove it once everything has been upgraded.
  Defaults to ``False``.

  .. versionadded:: 5.7.0

Queue Arguments
===============
* ``x-expires``: (int) Time in milliseconds for queues to expire if there's no activity.
  The queue will be automatically deleted after this period of inactivity.
  This is a per-queue argument and should be supplied via ``Queue(expires=...)``
  or ``Queue(..., queue_arguments={'x-expires': ...})`` rather than as a
  connection-level transport option.

Replicas and failover
=====================
A node that answers a write with ``READONLY``, or ends a blocking read with
``UNBLOCKED``, is handled as a lost connection: the consumer reconnects and
tries again. This is what happens when the primary becomes a replica in a
failover that keeps the old node running.

A consumer whose URL points at a node that stays a replica (a reader
endpoint, or a failover that was not reverted) therefore retries until the
node accepts writes, where it used to stop with a channel error. Connecting
to a replica works and the first write fails, so the wait between connection
attempts does not apply: a Celery worker logs ``You can't write against a
read only replica`` and reconnects several times a second.

.. versionchanged:: 5.7.1
    ``READONLY`` and ``UNBLOCKED`` replies are connection errors.
"""

from __future__ import annotations

import errno
import functools
import inspect
import numbers
import os
import socket
from bisect import bisect
from collections import OrderedDict, namedtuple
from contextlib import ExitStack, contextmanager
from queue import Empty
from time import monotonic, sleep, time

from vine import promise

from kombu.exceptions import (BatchPublishError, InconsistencyError,
                              VersionMismatch)
from kombu.log import get_logger
from kombu.transport.base import to_rabbitmq_queue_arguments
from kombu.utils import symbol_by_name
from kombu.utils.compat import register_after_fork
from kombu.utils.encoding import bytes_to_str
from kombu.utils.eventio import ERR, READ, poll
from kombu.utils.json import dumps, loads
from kombu.utils.objects import cached_property
from kombu.utils.scheduling import cycle_by_name
from kombu.utils.url import _parse_url
from kombu.utils.uuid import uuid

from . import virtual

try:
    import redis
    from redis import client, exceptions
    _REDIS_GET_CONNECTION_WITHOUT_ARGS = redis.VERSION[:2] >= (5, 3)
except ImportError:  # pragma: no cover
    redis = None
    _REDIS_GET_CONNECTION_WITHOUT_ARGS = None

try:
    from redis import CredentialProvider, sentinel
except ImportError:  # pragma: no cover
    sentinel = None
    CredentialProvider = None


logger = get_logger('kombu.transport.redis')

#: Oldest Redis server kombu supports. Older ones get an error in the log.
MIN_SERVER_VERSION = (6, 2)
_server_version_checked = False
crit, warning = logger.critical, logger.warning

DEFAULT_PORT = 6379
DEFAULT_DB = 0

DEFAULT_HEALTH_CHECK_INTERVAL = 25

#: Unanswered subclient PINGs tolerated before the pub/sub connection is
#: treated as half-open and dropped.  Two full intervals must pass without
#: a PONG, so a stalled event loop alone cannot trigger a reconnect.
SUBCLIENT_MAX_MISSED_HEALTH_CHECKS = 2

#: How often (in seconds) to flush pending streaming re-authentication
#: tokens onto the long-lived BRPOP and pub/sub connections.  See
#: :meth:`Channel.maybe_reauth` for why this is needed.
DEFAULT_REAUTH_CHECK_INTERVAL = 10

#: A binding table is swept once no consumer has refreshed it for this many
#: times its queue's x-expires, and never under MIN_BINDING_TTL, so a consumer
#: whose event loop stalls briefly does not lose its bindings.
BINDING_EXPIRES_FACTOR = 2

#: A binding table's lifetime in ms is never below this, so a consumer that
#: can't run kombu for a while, such as a long task on Celery's solo pool,
#: keeps its routing.
MIN_BINDING_TTL = 60 * 60 * 1000

#: Seconds between sweeps of overdue binding tables by each channel.
BINDING_SWEEP_INTERVAL = 60

#: Adds member ARGV[1] to binding table KEYS[1] and raises exchange ARGV[2]'s
#: deadline in sorted set KEYS[2] to ARGV[3] ms from now, by the server clock.
#: Binding tables never get a TTL, so a volatile-* eviction policy can't drop
#: them. The deadline is compared in Lua rather than with ZADD GT, which needs
#: Redis 6.2.
REFRESH_BINDING = """
redis.call('SADD', KEYS[1], ARGV[1])
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local deadline = ms + tonumber(ARGV[3])
local current = redis.call('ZSCORE', KEYS[2], ARGV[2])
if not current or tonumber(current) < deadline then
    redis.call('ZADD', KEYS[2], deadline, ARGV[2])
end
"""

#: Deletes up to ARGV[3] binding tables whose deadline in sorted set KEYS[1]
#: has passed. ARGV[1] and ARGV[2] are the table and permanent-set keys
#: without the exchange name. A table whose permanent set still lists a queue
#: without x-expires is kept, and only its deadline is dropped.
SWEEP_BINDINGS = """
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local overdue = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', ms, 'LIMIT', 0, tonumber(ARGV[3]))
for _, exchange in ipairs(overdue) do
    if redis.call('EXISTS', ARGV[2] .. exchange) == 0 then
        redis.call('DEL', ARGV[1] .. exchange)
    end
    redis.call('ZREM', KEYS[1], exchange)
end
return #overdue
"""

#: Pops one message from the first non-empty list in KEYS[3..], the queues'
#: priority lists in the order BRPOP took them, and, when ARGV[1 + q] is '1'
#: for its queue q, records it in the unacked hash KEYS[1] and index KEYS[2]
#: with score ARGV[1] in the same step, so a consumer that dies right after
#: the pop leaves the message in ``unacked``. RPOP comes first: a full
#: ``noeviction`` server allows it, and a script that wrote may write again.
#: kombu writes ``properties`` last, so only that part is decoded, unless the
#: message is laid out otherwise. A message that isn't kombu JSON is returned
#: unrecorded. The last #ARGV - 1 keys are the queues' wake lists: while a
#: queue has messages left, its wake list keeps a token, so another idle
#: consumer wakes up. Returns ``{queue index (1-based), message, delivery tag
#: recorded or '', 1 if every queue is now empty else 0, list index}``, or
#: nil.
POP_UNACKED = """
-- Encodes s as Python's json.dumps does, if s is printable ASCII.
local function encode(s)
    if type(s) == 'string' and not string.find(s, '[%c\\128-\\255]') then
        return '"' .. string.gsub(s, '[\\\\"]', '\\\\%0') .. '"'
    end
end

local function properties(item)
    -- The last '"properties": {' near the end, if its object runs to the
    -- message's closing brace, is the top-level one.
    local from, at = math.max(2, #item - 2048), nil
    while true do
        local i = string.find(item, '"properties": {', from, true)
        if not i then
            break
        end
        at, from = i, i + 1
    end
    if at and string.sub(item, -1) == '}' then
        local c = string.sub(item, at - 1, at - 1)
        if c == ' ' or c == '{' then
            local ok, p = pcall(cjson.decode, string.sub(item, at + 14, -2))
            if ok and type(p) == 'table' then
                return p
            end
        end
    end
    local ok, m = pcall(cjson.decode, item)
    if ok and type(m) == 'table' and type(m['properties']) == 'table' then
        return m['properties']
    end
end

local nqueues = #ARGV - 1
local nlists = #KEYS - 2 - nqueues
for i = 1, nlists do
    local item = redis.call('RPOP', KEYS[2 + i])
    if item then
        local q = (i - 1) % nqueues + 1
        local lists = {}
        for j = q, nlists, nqueues do
            lists[#lists + 1] = KEYS[2 + j]
        end
        local empty = 0
        if redis.call('EXISTS', unpack(lists)) > 0 then
            local wake = KEYS[2 + nlists + q]
            if redis.call('LLEN', wake) == 0 then
                redis.call('LPUSH', wake, '1')
                for _, key in ipairs(lists) do
                    local ttl = redis.call('PTTL', key)
                    if ttl ~= -2 then
                        if ttl > 0 then
                            redis.call('PEXPIRE', wake, ttl)
                        end
                        break
                    end
                end
            end
        elseif nqueues == 1 or
                redis.call('EXISTS', unpack(KEYS, 3, 2 + nlists)) == 0 then
            empty = 1
        end
        local tag = ''
        if ARGV[1 + q] == '1' then
            local p = properties(item) or {}
            local di = type(p['delivery_info']) == 'table'
                and p['delivery_info'] or {}
            -- As QoS.append writes it: '[message, exchange, routing key]'.
            local exchange = encode(di['exchange'])
            local routing_key = encode(di['routing_key'])
            if encode(p['delivery_tag']) and #p['delivery_tag'] > 0
                    and exchange and routing_key then
                tag = p['delivery_tag']
                redis.call('ZADD', KEYS[2], ARGV[1], tag)
                redis.call('HSET', KEYS[1], tag, '[' .. item .. ', ' ..
                    exchange .. ', ' .. routing_key .. ']')
            end
        end
        return {q, item, tag, empty, i}
    end
end
"""

#: Puts message ARGV[2] back at the end of list KEYS[3] that RPOP takes from,
#: and pushes a token to wake list KEYS[4]. If the pop script recorded it
#: under tag ARGV[1] in the unacked hash KEYS[1], it drops that record first,
#: and does nothing if the record is gone, or is another delivery's: its
#: score in the index KEYS[2] is no longer ARGV[3], the pop's. A restore
#: already put the message back then, and it may have been popped again.
PUT_BACK = """
if ARGV[1] ~= '' then
    local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
    if not score or tonumber(score) ~= tonumber(ARGV[3]) then
        return 0
    end
    redis.call('HDEL', KEYS[1], ARGV[1])
    redis.call('ZREM', KEYS[2], ARGV[1])
end
redis.call('RPUSH', KEYS[3], ARGV[2])
redis.call('LPUSH', KEYS[4], '1')
redis.call('LTRIM', KEYS[4], 0, 0)
return 1
"""

PRIORITY_STEPS = [0, 3, 6, 9]

error_classes_t = namedtuple('error_classes_t', (
    'connection_errors', 'channel_errors',
))


# This implementation may seem overly complex, but I assure you there is
# a good reason for doing it this way.
#
# Consuming from several connections enables us to emulate channels,
# which means we can have different service guarantees for individual
# channels.
#
# So we need to consume messages from multiple connections simultaneously,
# and using epoll means we don't have to do so using multiple threads.
#
# Also it means we can easily use PUBLISH/SUBSCRIBE to do fanout
# exchanges (broadcast), as an alternative to pushing messages to fanout-bound
# queues manually.


def get_redis_error_classes():
    """Return tuple of redis error classes."""
    from redis import exceptions

    # This exception suddenly changed name between redis-py versions
    if hasattr(exceptions, 'InvalidData'):
        DataError = exceptions.InvalidData
    else:
        DataError = exceptions.DataError
    return error_classes_t(
        (virtual.Transport.connection_errors + (
            InconsistencyError,
            socket.error,
            IOError,
            OSError,
            exceptions.ConnectionError,
            exceptions.BusyLoadingError,
            exceptions.AuthenticationError,
            exceptions.TimeoutError,
            # The node became a replica (a failover that keeps it running):
            # no write works on this connection any more, so the consumer
            # has to reconnect, as it does when the node is down.
            exceptions.ReadOnlyError,
            # A stale fd can still fire on_readable for a channel that was
            # already dropped after a broker restart (#2582): the poller
            # guard from #2561 makes the common path a debug log, but any
            # KeyError that still escapes must be treated as a connection
            # error so the consumer reconnects instead of dying.
            KeyError)),
        (virtual.Transport.channel_errors + (
            DataError,
            exceptions.InvalidResponse,
            exceptions.ResponseError)),
    )


def get_redis_ConnectionError():
    """Return the redis ConnectionError exception class."""
    from redis import exceptions
    return exceptions.ConnectionError


class _CommandSent(Empty):
    """A reply delivered nothing, and the channel sent its next command."""


class MutexHeld(Exception):
    """Raised when another party holds the lock."""


_restore_lock_tokens = {}


def _restore_lock_token():
    """Return what this process stores in the restore lock (see Mutex).

    One token per process, kept for its lifetime: a consumer that lost its
    connection in the sweep comes back on a new channel, and has to find
    its own lock.  A forked child gets a token of its own, since the
    tokens are kept by process id.
    """
    pid = os.getpid()
    token = _restore_lock_tokens.get(pid)
    if token is None:
        # setdefault: two threads on their first sweep get the same token.
        token = _restore_lock_tokens.setdefault(pid, uuid())
    return token


def _take_over_own_lock(client, lock, token):
    """Take over a lock that still holds ``token``, and reset its expiry.

    The check and the new expiry are one script on the server, so a lock
    that another client took in the meantime is left alone.
    """
    lock.local.token = client.get_encoder().encode(token)
    try:
        return lock.reacquire()
    except exceptions.LockNotOwnedError:
        lock.local.token = None
        return False


@contextmanager
def Mutex(client, name, expire, token=None):
    """Acquire redis lock in non blocking way.

    Raise MutexHeld if not successful.

    ``token`` is the value stored in the lock. A caller that passes the
    same token every time gets back a lock it could not release, for
    example because the connection was lost in the block: without that,
    nobody enters until the lock expires.
    """
    lock = client.lock(name, timeout=expire)
    lock_acquired = False
    try:
        lock_acquired = lock.acquire(blocking=False, token=token)
        if not lock_acquired and token is not None:
            lock_acquired = _take_over_own_lock(client, lock, token)
        if lock_acquired:
            yield
        else:
            raise MutexHeld()
    finally:
        if lock_acquired:
            try:
                lock.release()
            except exceptions.LockNotOwnedError:
                # when lock is expired
                pass


def _after_fork_cleanup_channel(channel):
    channel._after_fork()


class GlobalKeyPrefixMixin:
    """Mixin to provide common logic for global key prefixing.

    Overriding all the methods used by Kombu with the same key prefixing logic
    would be cumbersome and inefficient. Hence, we override the command
    execution logic that is called by all commands.
    """

    PREFIXED_SIMPLE_COMMANDS = [
        "HDEL",
        "HGET",
        "HLEN",
        "HSET",
        "LLEN",
        "LPUSH",
        "LTRIM",
        "PUBLISH",
        "RPUSH",
        "RPOP",
        "SADD",
        "SREM",
        "SET",
        "SMEMBERS",
        "ZADD",
        "ZRANGE",
        "ZREM",
        "ZREVRANGEBYSCORE",
        "PEXPIRE",
    ]

    PREFIXED_COMPLEX_COMMANDS = {
        "DEL": {"args_start": 0, "args_end": None},
        "BRPOP": {"args_start": 0, "args_end": -1},
        "BLPOP": {"args_start": 0, "args_end": -1},
        "EVALSHA": {"args_start": 2, "args_end": 3},
        "EXISTS": {"args_start": 0, "args_end": None},
        "WATCH": {"args_start": 0, "args_end": None},
    }

    def _prefix_args(self, args):
        args = list(args)
        command = args.pop(0)

        if command in self.PREFIXED_SIMPLE_COMMANDS:
            args[0] = self.global_keyprefix + str(args[0])
        elif command in self.PREFIXED_COMPLEX_COMMANDS:
            args_start = self.PREFIXED_COMPLEX_COMMANDS[command]["args_start"]
            args_end = self.PREFIXED_COMPLEX_COMMANDS[command]["args_end"]

            pre_args = args[:args_start] if args_start > 0 else []
            post_args = []

            if args_end is not None:
                post_args = args[args_end:]

            args = pre_args + [
                self.global_keyprefix + str(arg)
                for arg in args[args_start:args_end]
            ] + post_args

        return [command, *args]

    def parse_response(self, connection, command_name, **options):
        """Parse a response from the Redis server.

        Method wraps ``redis.parse_response()`` to remove prefixes of keys
        returned by redis command.
        """
        ret = super().parse_response(connection, command_name, **options)
        if command_name == 'BRPOP' and ret:
            key, value = ret
            key = key[len(self.global_keyprefix):]
            return key, value
        return ret

    def execute_command(self, *args, **kwargs):
        return super().execute_command(*self._prefix_args(args), **kwargs)

    def pipeline(self, transaction=True, shard_hint=None):
        return PrefixedRedisPipeline(
            self.connection_pool,
            self.response_callbacks,
            transaction,
            shard_hint,
            global_keyprefix=self.global_keyprefix,
        )


class PrefixedStrictRedis(GlobalKeyPrefixMixin, redis.Redis):
    """Returns a ``StrictRedis`` client that prefixes the keys it uses."""

    def __init__(self, *args, **kwargs):
        self.global_keyprefix = kwargs.pop('global_keyprefix', '')
        redis.Redis.__init__(self, *args, **kwargs)

    def pubsub(self, **kwargs):
        return PrefixedRedisPubSub(
            self.connection_pool,
            global_keyprefix=self.global_keyprefix,
            **kwargs,
        )


class PrefixedRedisPipeline(GlobalKeyPrefixMixin, client.Pipeline):
    """Custom Redis pipeline that takes global_keyprefix into consideration.

    As the ``PrefixedStrictRedis`` client uses the `global_keyprefix` to prefix
    the keys it uses, the pipeline called by the client must be able to prefix
    the keys as well.
    """

    def __init__(self, *args, **kwargs):
        self.global_keyprefix = kwargs.pop('global_keyprefix', '')
        client.Pipeline.__init__(self, *args, **kwargs)


class PrefixedRedisPubSub(client.PubSub):
    """Redis pubsub client that takes global_keyprefix into consideration."""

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
        """Parse a response from the Redis server.

        Method wraps ``PubSub.parse_response()`` to remove prefixes of keys
        returned by redis command.
        """
        ret = super().parse_response(*args, **kwargs)
        if ret is None:
            return ret

        # response formats
        # SUBSCRIBE and UNSUBSCRIBE
        #  -> [message type, channel, message]
        # PSUBSCRIBE and PUNSUBSCRIBE
        #  -> [message type, pattern, channel, message]
        message_type, *channels, message = ret
        return [
            message_type,
            *[channel[len(self.global_keyprefix):] for channel in channels],
            message,
        ]

    def execute_command(self, *args, **kwargs):
        return super().execute_command(*self._prefix_args(args), **kwargs)


class QoS(virtual.QoS):
    """Redis Ack Emulation."""

    restore_at_shutdown = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._vrestore_count = 0
        #: Tags of messages the pop script recorded in ``unacked``: to
        #: None, or to the other tag it recorded the message under.
        self._recorded = {}

    def append(self, message, delivery_tag):
        replaces = None
        if delivery_tag in self._recorded:
            replaces = self._recorded.pop(delivery_tag)
            if replaces is None:
                return self._append_recorded(message, delivery_tag)
        delivery = message.delivery_info
        EX, RK = delivery['exchange'], delivery['routing_key']
        # TODO: Remove this once we solely on Redis-py 3.0.0+
        if redis.VERSION[0] >= 3:
            # Redis-py changed the format of zadd args in v3.0.0
            zadd_args = [{delivery_tag: time()}]
        else:
            zadd_args = [time(), delivery_tag]

        with self.pipe_or_acquire() as pipe:
            pipe.zadd(self.unacked_index_key, *zadd_args) \
                .hset(self.unacked_key, delivery_tag,
                      dumps([message._raw, EX, RK]))
            if replaces:
                # In the same transaction, drop the record the pop script
                # wrote under another tag.
                self._remove_from_indices(replaces, pipe)
            pipe.execute()
            super().append(message, delivery_tag)

    def _append_recorded(self, message, delivery_tag):
        """Track a message the pop script already recorded in unacked."""
        super().append(message, delivery_tag)

    def restore_unacked(self, client=None):
        with self.channel.conn_or_acquire(client) as client:
            for tag in self._delivered:
                self.restore_by_tag(tag, client=client)
        self._delivered.clear()

    def ack(self, delivery_tag):
        self._remove_from_indices(delivery_tag).execute()
        super().ack(delivery_tag)

    def reject(self, delivery_tag, requeue=False):
        if requeue:
            self.restore_by_tag(delivery_tag, leftmost=True)
        else:
            self._remove_from_indices(delivery_tag).execute()
        super().ack(delivery_tag)

    @contextmanager
    def pipe_or_acquire(self, pipe=None, client=None):
        if pipe:
            yield pipe
        else:
            with self.channel.conn_or_acquire(client) as client:
                yield client.pipeline()

    def _remove_from_indices(self, delivery_tag, pipe=None):
        with self.pipe_or_acquire(pipe) as pipe:
            return pipe.zrem(self.unacked_index_key, delivery_tag) \
                       .hdel(self.unacked_key, delivery_tag)

    def restore_visible(self, start=0, num=10, interval=10):
        self._vrestore_count += 1
        # ``interval or 1`` avoids a ZeroDivisionError if the throttle is
        # misconfigured to 0; 1 means "scan on every call".
        if (self._vrestore_count - 1) % (interval or 1):
            return
        with self.channel.conn_or_acquire() as client:
            ceil = time() - self.visibility_timeout
            try:
                with Mutex(client, self.unacked_mutex_key,
                           self.unacked_mutex_expire,
                           token=_restore_lock_token()):
                    # ZREVRANGEBYSCORE is deprecated since Redis 6.2 and is
                    # not implemented by every Redis-compatible server
                    # (#2050); ``ZRANGE ... BYSCORE REV`` is the documented
                    # replacement.  With ``REV`` the first bound is the
                    # highest score, so ``(ceil, 0)`` keeps the same order
                    # and returns the same rows as the old command.  The
                    # ``byscore``/``offset``/``num`` arguments need redis-py
                    # >= 4.0, which ``_get_client`` guarantees.
                    try:
                        visible = client.zrange(
                            self.unacked_index_key, ceil, 0,
                            desc=True, byscore=True,
                            offset=num and start, num=num, withscores=True)
                    except self.channel.ResponseError:
                        # Redis < 6.2 has no ``BYSCORE``/``REV`` on ZRANGE
                        # (#2819), so fall back to the old command there.
                        visible = client.zrevrangebyscore(
                            self.unacked_index_key, ceil, 0,
                            start=num and start, num=num, withscores=True)
                    for tag, score in visible or []:
                        self.restore_by_tag(tag, client)
            except MutexHeld:
                pass

    def restore_by_tag(self, tag, client=None, leftmost=False):

        def restore_transaction(pipe):
            p = pipe.hget(self.unacked_key, tag)
            pipe.multi()
            self._remove_from_indices(tag, pipe)
            if p:
                M, EX, RK = loads(bytes_to_str(p))  # json is unicode
                self.channel._do_restore_message(M, EX, RK, pipe, leftmost)

        with self.channel.conn_or_acquire(client) as client:
            client.transaction(restore_transaction, self.unacked_key)

    @cached_property
    def unacked_key(self):
        return self.channel.unacked_key

    @cached_property
    def unacked_index_key(self):
        return self.channel.unacked_index_key

    @cached_property
    def unacked_mutex_key(self):
        return self.channel.unacked_mutex_key

    @cached_property
    def unacked_mutex_expire(self):
        return self.channel.unacked_mutex_expire

    @cached_property
    def visibility_timeout(self):
        return self.channel.visibility_timeout


def _socket_readable(sock):
    """Return whether ``sock`` has data to read, without consuming it.

    ``Connection.can_read()`` would pull the pending reply into the parser
    buffer, where the event loop no longer sees the socket as readable.
    """
    poller = poll()
    try:
        poller.register(sock, READ)
        return bool(poller.poll(0))
    finally:
        poller.close()


class MultiChannelPoller:
    """Async I/O poller for Redis transport."""

    eventflags = READ | ERR

    #: Set by :meth:`get` while reading from the socket.
    _in_protected_read = False

    #: Set of one-shot callbacks to call after reading from socket.
    after_read = None

    def __init__(self):
        # active channels
        self._channels = set()
        # file descriptor -> channel map.
        self._fd_to_chan = {}
        # channel -> socket map
        self._chan_to_sock = {}
        # Paused BRPOP replies retain their connection and registration.
        self._paused_brpop = {}
        # poll implementation (epoll/kqueue/select)
        self.poller = poll()
        # one-shot callbacks called after reading from socket.
        self.after_read = set()

    def close(self):
        for fd in self._chan_to_sock.values():
            try:
                self.poller.unregister(fd)
            except (KeyError, ValueError):
                pass
        self._channels.clear()
        self._fd_to_chan.clear()
        self._chan_to_sock.clear()
        self._paused_brpop.clear()

    def add(self, channel):
        self._channels.add(channel)

    def discard(self, channel):
        self._channels.discard(channel)
        for fd, (chan, _, _, _) in list(self._paused_brpop.items()):
            if chan is channel:
                self._discard_paused_brpop(fd)

    def _on_connection_disconnect(self, connection):
        self._discard_paused_connection(connection)
        disconnected = set()
        for key in list(self._chan_to_sock):
            channel, client, type = key
            if client.connection is connection:
                del self._chan_to_sock[key]
                disconnected.add((channel, type))
        for fd, channel_and_type in list(self._fd_to_chan.items()):
            if channel_and_type in disconnected:
                del self._fd_to_chan[fd]
                try:
                    self.poller.unregister(fd)
                except (KeyError, AttributeError, TypeError, ValueError):
                    pass
                except OSError as exc:
                    if exc.errno != errno.EBADF:
                        raise
        if disconnected:
            return
        try:
            self.poller.unregister(connection._sock)
        except (AttributeError, TypeError, ValueError):
            pass

    def _unregister_from_poll(self, fileno):
        self.poller.unregister(fileno)

    def _pause_brpop(self, channel, fileno):
        if fileno not in self._paused_brpop:
            connection = channel._in_poll
            self._unregister_from_poll(fileno)
            self._paused_brpop[fileno] = (
                channel, channel.client, connection, connection._sock,
            )

    def _discard_paused_brpop(self, fileno):
        channel, client, _, sock = self._paused_brpop.pop(fileno)
        ident = channel, client, 'BRPOP'
        # A reconnect may already have replaced this registration, possibly
        # reusing the same fd. Never remove the new socket's registration.
        if self._chan_to_sock.get(ident) is sock:
            del self._chan_to_sock[ident]
            if self._fd_to_chan.get(fileno) == (channel, 'BRPOP'):
                del self._fd_to_chan[fileno]

    def _discard_paused_connection(self, connection):
        for fd, (_, _, conn, _) in list(self._paused_brpop.items()):
            if conn is connection:
                self._discard_paused_brpop(fd)

    def _update_brpop_polling(self):
        for fd, (channel, redis_client, connection, sock) in list(
                self._paused_brpop.items()):
            ident = channel, redis_client, 'BRPOP'
            if (channel._in_poll is not connection or
                    connection._sock is not sock or
                    self._chan_to_sock.get(ident) is not sock or
                    self._fd_to_chan.get(fd) != (channel, 'BRPOP')):
                self._discard_paused_brpop(fd)
            elif channel.qos.can_consume():
                self.poller.register(sock, self.eventflags)
                del self._paused_brpop[fd]

        for fd, (channel, type) in list(self._fd_to_chan.items()):
            if (type == 'BRPOP' and channel._in_poll and
                    channel._wait_for_wake and
                    not channel.qos.can_consume()):
                # A pending wait holds at most a wake-up token. Keep it
                # intact until credit returns, but stop polling the readable
                # socket so it cannot spin the event loop. A pop's reply is
                # read instead, to put its message back.
                self._pause_brpop(channel, fd)

    def _register(self, channel, client, type):
        if (channel, client, type) in self._chan_to_sock:
            self._unregister(channel, client, type)
        if client.connection._sock is None:   # not connected yet.
            client.connection.connect()
        sock = client.connection._sock
        self._fd_to_chan[sock.fileno()] = (channel, type)
        self._chan_to_sock[(channel, client, type)] = sock
        self.poller.register(sock, self.eventflags)

    def _unregister(self, channel, client, type):
        self.poller.unregister(self._chan_to_sock[(channel, client, type)])

    def _client_registered(self, channel, client, cmd):
        if getattr(client, 'connection', None) is None:
            if _REDIS_GET_CONNECTION_WITHOUT_ARGS:
                client.connection = client.connection_pool.get_connection()
            else:
                client.connection = client.connection_pool.get_connection('_')
            if cmd == 'LISTEN':
                self._notify_pubsub_connection_instantiated(client)
        return (client.connection._sock is not None and
                (channel, client, cmd) in self._chan_to_sock)

    @staticmethod
    def _notify_pubsub_connection_instantiated(client):
        """Dispatch redis-py's pub/sub instantiation event, if applicable.

        The poller pre-acquires the LISTEN connection here so it can
        register the socket with the event loop before SUBSCRIBE.  Redis-py
        only dispatches
        :class:`~redis.event.AfterPubSubConnectionInstantiationEvent` from
        ``PubSub.execute_command`` while its connection is still ``None``;
        a connection pre-acquired here therefore never gets the event, so
        the streaming-credential re-authentication listener
        (:class:`~redis.event.RegisterReAuthForPubSub`) never attaches and
        a RESP3 pub/sub connection is never re-authenticated when the
        credential provider rotates its token.

        Re-dispatch the event for the pre-acquired connection.  The
        listener is a no-op unless a RESP3 ``StreamingCredentialProvider``
        is in use, so non-streaming providers are unaffected.  Only called
        for the LISTEN (pub/sub) client: a plain client also carries an
        ``_event_dispatcher`` but has no pub/sub ``_lock`` to pass.
        """
        dispatcher = getattr(client, '_event_dispatcher', None)
        connection = getattr(client, 'connection', None)
        if dispatcher is None or connection is None:
            return
        try:
            from redis.event import (AfterPubSubConnectionInstantiationEvent,
                                     ClientType)
        except ImportError:  # redis-py without the event API: nothing to do
            return
        dispatcher.dispatch(AfterPubSubConnectionInstantiationEvent(
            connection, client.connection_pool, ClientType.SYNC,
            client._lock,
        ))

    def _register_BRPOP(self, channel):
        """Enable BRPOP mode for channel."""
        ident = channel, channel.client, 'BRPOP'
        if not self._client_registered(channel, channel.client, 'BRPOP'):
            channel._in_poll = False
            self._register(*ident)
        if not channel._in_poll:  # send BRPOP
            sock = channel.client.connection._sock
            channel._brpop_start()
            if channel.client.connection._sock is not sock:
                # A health-check retry can replace the socket while sending.
                self._register(*ident)

    def _register_LISTEN(self, channel):
        """Enable LISTEN mode for channel."""
        if not self._client_registered(channel, channel.subclient, 'LISTEN'):
            channel._in_listen = False
            self._register(channel, channel.subclient, 'LISTEN')
        if not channel._in_listen:
            channel._subscribe()  # send SUBSCRIBE

    def on_poll_start(self):
        self._update_brpop_polling()
        for channel in self._channels:
            if channel.active_queues:           # BRPOP mode?
                if channel.qos.can_consume():
                    self._register_BRPOP(channel)
            if channel.active_fanout_queues:    # LISTEN mode?
                self._register_LISTEN(channel)

    def on_poll_init(self, poller):
        self.poller = poller
        for channel in self._channels:
            return channel.qos.restore_visible(
                num=channel.unacked_restore_limit,
                interval=channel.unacked_restore_throttle,
            )

    def maybe_restore_messages(self):
        for channel in self._channels:
            if channel.active_queues:
                # only need to do this once, as they are not local to channel.
                try:
                    return channel.qos.restore_visible(
                        num=channel.unacked_restore_limit,
                        interval=channel.unacked_restore_throttle,
                    )
                except channel.connection_errors:
                    # Connection is broken; skip this cycle and retry next tick.
                    # The main polling loop handles reconnection independently.
                    logger.debug(
                        'maybe_restore_messages: connection error, '
                        'will retry on next cycle', exc_info=True
                    )
                    return

    def maybe_refresh_binding_expiry(self):
        for channel in self._channels:
            try:
                channel.maybe_refresh_binding_expiry()
            except channel.connection_errors:
                logger.debug('maybe_refresh_binding_expiry: connection '
                             'error, will retry', exc_info=True)
            except channel.ResponseError:
                # Such as scripts refused on a full noeviction server, where
                # BRPOP still works, so consuming goes on.
                logger.warning('maybe_refresh_binding_expiry: Redis error, '
                               'will retry', exc_info=True)

    def maybe_check_subclient_health(self):
        for channel in self._channels:
            # only if subclient property is cached
            client = channel.__dict__.get('subclient')
            if client is not None \
                    and callable(getattr(client, 'check_health', None)):
                try:
                    missed = getattr(
                        client, 'health_check_response_counter', None)
                    if isinstance(missed, int) and \
                            missed >= SUBCLIENT_MAX_MISSED_HEALTH_CHECKS:
                        # check_health() only *sends* PING; a half-open
                        # socket accepts the write and the missing PONG is
                        # never an error, so count unanswered pings and
                        # drop the connection to force a resubscribe.
                        warning(
                            'Redis pub/sub connection missed %d health '
                            'check responses; dropping stale connection',
                            missed)
                        client.health_check_response_counter = 0
                        connection = client.connection
                        if connection is not None:
                            connection.disconnect()
                        continue
                    client.check_health()
                except channel.connection_errors:
                    logger.debug(
                        'maybe_check_subclient_health: connection error, '
                        'will retry on next cycle', exc_info=True
                    )
                    return

    def maybe_check_brpop_health(self):
        now = monotonic()
        for channel in self._channels:
            connection = channel._in_poll
            if not connection or channel._brpop_sent_at is None \
                    or not channel.brpop_timeout \
                    or not channel.health_check_interval:
                continue
            # BRPOP is sent with a server-side timeout, so a live server
            # always replies within ``brpop_timeout``.  A half-open socket
            # never becomes readable and no socket timeout applies to the
            # event loop, so drop the connection once the reply is overdue.
            waited = now - channel._brpop_sent_at
            if waited < channel.brpop_timeout + channel.health_check_interval:
                continue
            sock = getattr(connection, '_sock', None)
            if sock is None or _socket_readable(sock):
                continue
            warning(
                'Redis BRPOP got no reply for %.0f seconds; '
                'dropping stale connection', waited)
            connection.disconnect()

    def maybe_reauth(self):
        for channel in self._channels:
            try:
                channel.maybe_reauth()
            except channel.connection_errors:
                # Connection is broken; skip this cycle and retry next tick.
                # Stop iterating to avoid repeated exceptions/log spam when
                # the broker is down (channels share the broken connection).
                logger.debug(
                    'maybe_reauth: connection error, '
                    'will retry on next cycle', exc_info=True
                )
                return

    def on_readable(self, fileno):
        if fileno in self._paused_brpop:
            return
        chan_type = self._fd_to_chan.get(fileno)
        if chan_type is None:
            logger.debug('on_readable: fd %r not mapped, ignoring', fileno)
            return
        chan, type = chan_type
        if chan.qos.can_consume() or (
                type == 'BRPOP' and chan._in_poll and
                not chan._wait_for_wake):
            # Without credit, a pop's reply puts its message back.
            chan.handlers[type]()
        elif type == 'BRPOP':
            if chan._in_poll:
                self._pause_brpop(chan, fileno)
            else:
                # Nothing is expected without a pending BRPOP: the server
                # closed the idle connection. Reconnect once credit returns.
                chan.client.connection.disconnect()

    def handle_event(self, fileno, event):
        if fileno in self._paused_brpop:
            return
        chan_type = self._fd_to_chan.get(fileno)
        if chan_type is None:
            logger.debug('handle_event: fd %r not mapped, ignoring', fileno)
            return
        if event & READ:
            return self.on_readable(fileno), self
        elif event & ERR:
            chan, type = chan_type
            chan._poll_error(type)

    def get(self, callback, timeout=None):
        self._in_protected_read = True
        try:
            # Without an event loop there is no timer, so refresh here,
            # before can_consume() can skip BRPOP below.
            self.maybe_refresh_binding_expiry()
            self.on_poll_start()

            if self._paused_brpop and not self.fds:
                # select() cannot wait on empty sets on Windows. Also recheck
                # credit periodically when drain_events has no timeout.
                sleep(min(timeout, 1) if timeout is not None else 1)
                events = []
            else:
                events = self._poll_and_handle(timeout)
                if events is None:
                    return
            if not events:
                # drain_events() consumers have no event loop timer to
                # catch a half-open BRPOP connection.
                self.maybe_check_brpop_health()
            # - no new data, so try to restore messages.
            # - reset active redis commands.
            self.maybe_restore_messages()
            raise Empty()
        finally:
            self._in_protected_read = False
            while self.after_read:
                try:
                    fun = self.after_read.pop()
                except KeyError:
                    break
                else:
                    fun()

    def _poll_and_handle(self, timeout):
        """Handle the events of one poll; None once a handler returned.

        A handler that sent its next command gets its reply waited for,
        within what's left of ``timeout``.
        """
        deadline = None if timeout is None else monotonic() + timeout
        while True:
            events = self.poller.poll(timeout)
            try:
                for fileno, event in events:
                    if self.handle_event(fileno, event):
                        return None
            except _CommandSent:
                if deadline is not None:
                    timeout = max(deadline - monotonic(), 0)
                continue
            return events

    @property
    def fds(self):
        return {fd: chan for fd, chan in self._fd_to_chan.items()
                if fd not in self._paused_brpop}


def _batch_publish_retry_safe(connection_kwargs):
    """Return whether Redis will execute a pipeline without retrying it."""
    return not (
        connection_kwargs.get('retry_on_timeout')
        or connection_kwargs.get('retry_on_error')
        or connection_kwargs.get('retry') is not None
    )


class PublishBatch:
    """Buffer Redis publish commands in a non-transactional pipeline."""

    def __init__(self, channel, max_size):
        self.channel = channel
        self.max_size = max_size
        self._buffered = 0
        self._collecting = None
        self._failed = None
        self._aborted = False
        self._closed = False
        self._stack = ExitStack()
        try:
            client = self._stack.enter_context(channel.conn_or_acquire())
            self.pipeline = self._stack.enter_context(
                client.pipeline(transaction=False),
            )
        except BaseException:
            self._stack.close()
            raise

    def publish(self, message, **kwargs):
        """Route one prepared message and buffer its final Redis commands."""
        self._check_usable()
        commands = []
        self._collecting = commands
        try:
            result = self.channel.basic_publish(
                message,
                _publish_batch=self,
                **kwargs,
            )
        finally:
            self._collecting = None

        if commands:
            if self._buffered and self._buffered + len(commands) > self.max_size:
                self.flush()
            try:
                for name, args in commands:
                    getattr(self.pipeline, name)(*args)
            except BaseException as exc:
                self._failed = exc
                self._buffered = 0
                self.pipeline.reset()
                raise
            self._buffered += len(commands)
            if self._buffered >= self.max_size:
                self.flush()
        return result

    def add(self, name, *args):
        """Add one final Redis command for the message being routed."""
        if self._collecting is None:
            raise RuntimeError('Redis publish command added outside publication')
        self._collecting.append((name, args))

    def flush(self):
        """Execute all pending Redis commands once, without automatic retry."""
        self._check_usable()
        if not self._buffered:
            return
        try:
            self.pipeline.execute()
        except BaseException as exc:
            self._failed = exc
            self._buffered = 0
            self.pipeline.reset()
            if isinstance(exc, Exception):
                raise BatchPublishError(
                    'Redis publish batch failed; delivery is uncertain',
                ) from exc
            raise
        self._buffered = 0

    def discard(self):
        """Discard commands that have not already been executed."""
        self._aborted = True
        self._buffered = 0
        self.pipeline.reset()

    def close(self):
        """Reset the pipeline and release its resources."""
        if not self._closed:
            self._closed = True
            self._stack.close()

    def _check_usable(self):
        if self._closed:
            raise RuntimeError('Redis publish batch is closed')
        if self._aborted:
            raise RuntimeError('Redis publish batch is aborted')
        if self._failed is not None:
            raise BatchPublishError(
                'Redis publish batch cannot be reused after a previous failure',
            ) from self._failed


class Channel(virtual.Channel):
    """Redis Channel."""

    QoS = QoS

    _client = None
    _subclient = None
    _closing = False
    supports_fanout = True
    keyprefix_queue = '_kombu.binding.%s'
    keyprefix_binding_deadlines = '_kombu.binding_deadlines'
    keyprefix_binding_permanent = '_kombu.binding_permanent.%s'
    keyprefix_fanout = '/{db}.'
    sep = '\x06\x16'
    _in_poll = False
    _brpop_sent_at = None
    #: The index score the pop in flight records its message with.
    _pop_score = None
    #: Set once a pop finds every queue empty: the next command then waits
    #: on the queues' wake lists instead.
    _wait_for_wake = False
    #: Queues of the pop in flight.
    _pop_queues = ()
    _in_listen = False
    _fanout_queues = {}
    ack_emulation = True
    unacked_key = 'unacked'
    unacked_index_key = 'unacked_index'
    unacked_mutex_key = 'unacked_mutex'
    unacked_mutex_expire = 300  # 5 minutes
    unacked_restore_limit = None
    #: Seconds between periodic ``restore_visible`` sweeps in the async
    #: (event loop / prefork) path.  Lower this to recover abandoned messages
    #: faster when using a low ``visibility_timeout``.
    unacked_restore_interval = 10
    #: Only run an actual Redis scan on every Nth ``restore_visible`` call.
    #: Protects the synchronous poll path (restore is attempted on every empty
    #: poll) from hitting Redis too often.  Set to 1 to scan on every call.
    #: Effective async sweep period is roughly
    #: ``unacked_restore_interval * unacked_restore_throttle`` seconds.
    unacked_restore_throttle = 10
    visibility_timeout = 3600   # 1 hour
    priority_steps = PRIORITY_STEPS
    socket_timeout = None
    socket_connect_timeout = None
    socket_keepalive = None
    socket_keepalive_options = None
    retry_on_timeout = None
    max_connections = 10
    health_check_interval = DEFAULT_HEALTH_CHECK_INTERVAL
    client_name = None

    @property
    def supports_batch_publish(self):
        """Return whether pipelines can run without ambiguous write replay."""
        return (
            not self.retry_on_timeout
            and _batch_publish_retry_safe(self.pool.connection_kwargs)
        )
    #: Transport option to disable fanout keyprefix.
    #: Can also be string, in which case it changes the default
    #: prefix ('/{db}.') into to something else.  The prefix must
    #: include a leading slash and a trailing dot.
    #:
    #: Enabled by default since Kombu 4.x.
    #: Disable for backwards compatibility with Kombu 3.x.
    fanout_prefix = True

    #: If enabled the fanout exchange will support patterns in routing
    #: and binding keys (like a topic exchange but using PUB/SUB).
    #:
    #: Enabled by default since Kombu 4.x.
    #: Disable for backwards compatibility with Kombu 3.x.
    fanout_patterns = True

    #: The global key prefix will be prepended to all keys used
    #: by Kombu, which can be useful when a redis database is shared
    #: by different users. By default, no prefix is prepended.
    global_keyprefix = ''

    #: Order in which we consume from queues.
    #:
    #: Can be either string alias, or a cycle strategy class
    #:
    #: - ``round_robin``
    #:   (:class:`~kombu.utils.scheduling.round_robin_cycle`).
    #:
    #:    Make sure each queue has an equal opportunity to be consumed from.
    #:
    #: - ``sorted``
    #:   (:class:`~kombu.utils.scheduling.sorted_cycle`).
    #:
    #:    Consume from queues in alphabetical order.
    #:    If the first queue in the sorted list always contains messages,
    #:    then the rest of the queues will never be consumed from.
    #:
    #: - ``priority``
    #:   (:class:`~kombu.utils.scheduling.priority_cycle`).
    #:
    #:    Consume from queues in original order, so that if the first
    #:    queue always contains messages, the rest of the queues
    #:    in the list will never be consumed from.
    #:
    #: The default is to consume from queues in round robin.
    queue_order_strategy = 'round_robin'

    _async_pool = None
    _pool = None

    from_transport_options = (
        virtual.Channel.from_transport_options +
        ('sep',
         'ack_emulation',
         'unacked_key',
         'unacked_index_key',
         'unacked_mutex_key',
         'unacked_mutex_expire',
         'visibility_timeout',
         'unacked_restore_limit',
         'unacked_restore_interval',
         'unacked_restore_throttle',
         'fanout_prefix',
         'fanout_patterns',
         'global_keyprefix',
         'socket_timeout',
         'socket_connect_timeout',
         'socket_keepalive',
         'socket_keepalive_options',
         'queue_order_strategy',
         'max_connections',
         'health_check_interval',
         'retry_on_timeout',
         'priority_steps',
         'client_name')  # <-- do not add comma here!
    )

    connection_class = redis.Connection if redis else None
    connection_class_ssl = redis.SSLConnection if redis else None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self._owner_pid = os.getpid()
        if not self.ack_emulation:  # disable visibility timeout
            self.QoS = virtual.QoS
        self._registered = False
        #: redis.Sentinel instance(s) created by :meth:`_sentinel_managed_pool`,
        #: kept so their per-sentinel-node connections can be closed again in
        #: :meth:`_disconnect_pools` (celery/kombu#1108).
        self._sentinel_manager = None
        self._async_sentinel_manager = None
        self._expires = {}
        self._no_ack_queues = set()
        self._binding_expiry_refreshed_at = float('-inf')
        self._bindings_swept_at = float('-inf')
        self._queue_cycle = cycle_by_name(self.queue_order_strategy)()
        self.Client = self._get_client()
        self.ResponseError = self._get_response_error()
        self.active_fanout_queues = set()
        self.auto_delete_queues = set()
        self._fanout_to_queue = {}
        self.handlers = {'BRPOP': self._brpop_read, 'LISTEN': self._receive}
        self.brpop_timeout = self.connection.brpop_timeout

        if self.fanout_prefix:
            if isinstance(self.fanout_prefix, str):
                self.keyprefix_fanout = self.fanout_prefix
        else:
            # previous versions did not set a fanout, so cannot enable
            # by default.
            self.keyprefix_fanout = ''

        # Evaluate connection.
        try:
            self.client.ping()
        except Exception:
            self._disconnect_pools()
            raise
        self._check_server_version()

        self.connection.cycle.add(self)  # add to channel poller.
        # and set to true after successfully added channel to the poll.
        self._registered = True

        # copy errors, in case channel closed but threads still
        # are still waiting for data.
        self.connection_errors = self.connection.connection_errors

        if register_after_fork is not None:
            register_after_fork(self, _after_fork_cleanup_channel)

    def _after_fork(self):
        self._disconnect_pools()

    def _disconnect_pools(self):
        pool = self._pool
        async_pool = self._async_pool

        self._async_pool = self._pool = None

        if pool is not None:
            pool.disconnect()

        if async_pool is not None:
            async_pool.disconnect()

        # Close the connections kombu opened to the Sentinel nodes
        # themselves.  ``pool.disconnect()`` above only tears down the
        # master/slave connection pool; every ``redis.Sentinel`` instance
        # keeps its own pool per sentinel node which was previously left
        # open (celery/kombu#1108): when a sentinel node goes away, kombu
        # never closes the socket whose peer is gone, and those
        # connections linger in CLOSE_WAIT until the file descriptor
        # limit is reached.
        manager = self._sentinel_manager
        async_manager = self._async_sentinel_manager

        self._sentinel_manager = self._async_sentinel_manager = None

        for sentinel_manager in (manager, async_manager):
            if sentinel_manager is not None and hasattr(sentinel_manager, 'close'):
                # redis-py >= 8.1.0 provides Sentinel.close()
                # (redis/redis-py#4184); older versions have no such API
                # and keep the previous behaviour.  Both managers hold the
                # same kind of synchronous ``redis.sentinel.Sentinel``:
                # ``asynchronous=True`` only switches the master/slave
                # connection class via ``_connparams`` and never creates a
                # ``redis.asyncio`` Sentinel, so ``close()`` is the API to
                # use for both (see review on celery/kombu#2631).
                sentinel_manager.close()

    def _on_connection_disconnect(self, connection):
        if self._in_poll is connection:
            self._in_poll = None
        if self._in_listen is connection:
            self._in_listen = None
        if self.connection and self.connection.cycle:
            self.connection.cycle._on_connection_disconnect(connection)

    def _do_restore_message(self, payload, exchange, routing_key,
                            pipe, leftmost=False):
        try:
            try:
                payload['headers']['redelivered'] = True
                payload['properties']['delivery_info']['redelivered'] = True
            except KeyError:
                pass
            for queue in self._lookup(exchange, routing_key):
                pri = self._get_message_priority(payload, reverse=False)

                (pipe.lpush if leftmost else pipe.rpush)(
                    self._q_for_pri(queue, pri), dumps(payload),
                )
                pipe.lpush(self._wake_key(queue), 1).ltrim(
                    self._wake_key(queue), 0, 0)
        except self.connection_errors:
            # Abort the transaction: it would otherwise remove the message
            # from the unacked hash without requeueing it.
            raise
        except Exception:
            crit('Could not restore message: %r', payload, exc_info=True)

    def _restore(self, message, leftmost=False):
        if not self.ack_emulation:
            return super()._restore(message)
        tag = message.delivery_tag

        def restore_transaction(pipe):
            P = pipe.hget(self.unacked_key, tag)
            pipe.multi()
            pipe.hdel(self.unacked_key, tag)
            if P:
                M, EX, RK = loads(bytes_to_str(P))  # json is unicode
                self._do_restore_message(M, EX, RK, pipe, leftmost)

        with self.conn_or_acquire() as client:
            client.transaction(restore_transaction, self.unacked_key)

    def _restore_at_beginning(self, message):
        return self._restore(message, leftmost=True)

    def basic_consume(self, queue, *args, **kwargs):
        if queue in self._fanout_queues:
            exchange, _ = self._fanout_queues[queue]
            self.active_fanout_queues.add(queue)
            self._fanout_to_queue[exchange] = queue
        ret = super().basic_consume(queue, *args, **kwargs)
        # The base class requires no_ack, so the call above raised unless
        # it was passed by keyword or as the first positional argument.
        no_ack = kwargs['no_ack'] if 'no_ack' in kwargs else args[0]
        if no_ack:
            self._no_ack_queues.add(queue)
        else:
            self._no_ack_queues.discard(queue)

        # Update fair cycle between queues.
        #
        # We cycle between queues fairly to make sure that
        # each queue is equally likely to be consumed from,
        # so that a very busy queue will not block others.
        #
        # This works by using Redis's `BRPOP` command and
        # by rotating the most recently used queue to the
        # and of the list.  See Kombu github issue #166 for
        # more discussion of this method.
        self._update_queue_cycle()
        return ret

    def basic_cancel(self, consumer_tag):
        # If we are busy reading messages we may experience
        # a race condition where a message is consumed after
        # canceling, so we must delay this operation until reading
        # is complete (Issue celery/celery#1773).
        connection = self.connection
        if connection:
            if connection.cycle._in_protected_read:
                return connection.cycle.after_read.add(
                    promise(self._basic_cancel, (consumer_tag,)),
                )
            return self._basic_cancel(consumer_tag)

    def _basic_cancel(self, consumer_tag):
        try:
            queue = self._tag_to_queue[consumer_tag]
        except KeyError:
            return
        try:
            self.active_fanout_queues.remove(queue)
        except KeyError:
            pass
        else:
            self._unsubscribe_from(queue)
        try:
            exchange, _ = self._fanout_queues[queue]
            self._fanout_to_queue.pop(exchange)
        except KeyError:
            pass
        ret = super().basic_cancel(consumer_tag)
        self._update_queue_cycle()
        return ret

    def _get_publish_topic(self, exchange, routing_key):
        if routing_key and self.fanout_patterns:
            return ''.join([self.keyprefix_fanout, exchange, '/', routing_key])
        return ''.join([self.keyprefix_fanout, exchange])

    def _get_publish_topics(self, exchange, routing_key):
        """Return every PUB/SUB topic a fanout message is published to.

        Subclasses can return additional topics when the same message
        has to reach subscribers that use a different topic layout.
        """
        return [self._get_publish_topic(exchange, routing_key)]

    def _get_subscribe_topic(self, queue):
        exchange, routing_key = self._fanout_queues[queue]
        return self._get_publish_topic(exchange, routing_key)

    def _get_subscribe_topics(self, queue):
        exchange, routing_key = self._fanout_queues[queue]
        return self._get_publish_topics(exchange, routing_key)

    def _subscribe(self):
        keys = [topic
                for queue in self.active_fanout_queues
                for topic in self._get_subscribe_topics(queue)]
        if not keys:
            return
        c = self.subclient
        if c.connection._sock is None:
            c.connection.connect()
        self._in_listen = c.connection
        c.psubscribe(keys)

    def _unsubscribe_from(self, queue):
        topics = self._get_subscribe_topics(queue)
        c = self.subclient
        if c.connection and c.connection._sock:
            # topics were registered with PSUBSCRIBE, so only PUNSUBSCRIBE
            # removes them again.
            c.punsubscribe(topics)

    def _handle_message(self, client, r):
        message_type = bytes_to_str(r[0])
        if message_type == 'pmessage':
            pattern, channel, data = r[1], r[2], r[3]
        else:
            pattern, channel, data = None, r[1], r[2]
        if message_type in ('unsubscribe', 'punsubscribe'):
            # Let redis-py update its own subscription bookkeeping, so that
            # ``client.subscribed`` is cleared once nothing is left and a
            # cancelled pattern is not re-subscribed to on reconnect.
            client.handle_message(r)
        return {
            'type': r[0],
            'pattern': pattern,
            'channel': channel,
            'data': data,
        }

    def _receive(self):
        c = self.subclient
        ret = []
        try:
            ret.append(self._receive_one(c))
        except Empty:
            pass
        while c.connection is not None and c.connection.can_read(timeout=0):
            ret.append(self._receive_one(c))
        return any(ret)

    def _receive_one(self, c):
        response = None
        try:
            response = c.parse_response()
        except self.connection_errors:
            self._in_listen = None
            raise
        if isinstance(response, (list, tuple)):
            payload = self._handle_message(c, response)
            if bytes_to_str(payload['type']).endswith('message'):
                channel = bytes_to_str(payload['channel'])
                if payload['data']:
                    if channel[0] == '/':
                        _, _, channel = channel.partition('.')
                    try:
                        message = loads(bytes_to_str(payload['data']))
                    except (TypeError, ValueError):
                        warning('Cannot process event on channel %r: %s',
                                channel, repr(payload)[:4096], exc_info=1)
                        raise Empty()
                    exchange = channel.split('/', 1)[0]
                    return self._deliver_fanout_message(message, exchange)

    def _deliver_fanout_message(self, message, exchange):
        """Deliver a decoded fanout *message* received for *exchange*.

        Returns True once the message has been delivered.
        """
        self.connection._deliver(message, self._fanout_to_queue[exchange])
        return True

    def _check_server_version(self):
        """Log an error, once per process, if the server is too old."""
        global _server_version_checked
        if _server_version_checked:
            return
        _server_version_checked = True
        try:
            version = self.client.info('server').get('redis_version', '')
            parsed = tuple(int(part) for part in version.split('.')[:2])
        except Exception:  # pylint: disable=broad-except
            return  # Not answered, or not a version: nothing to say.
        if parsed < MIN_SERVER_VERSION:
            logger.error(
                'Redis server %s is older than %s, the oldest version kombu '
                'supports. It works on a best-effort basis only, and it no '
                'longer gets security fixes: upgrade the server.',
                version, '.'.join(map(str, MIN_SERVER_VERSION)))

    def _wake_key(self, queue):
        return f'{queue}{self.sep}wake'

    def _pop_unacked_args(self, queues, record):
        """Return the keys and args of :data:`POP_UNACKED` for ``queues``.

        ``record`` says, per queue, whether to record its message.
        """
        lists = [self._q_for_pri(queue, pri) for pri in self.priority_steps
                 for queue in queues]
        # The prefixed client prefixes only the first key of an EVALSHA.
        keys = [self.unacked_key, *(
            self.global_keyprefix + key for key in
            [self.unacked_index_key, *lists, *map(self._wake_key, queues)])]
        return keys, [time(), *('1' if r else '0' for r in record)]

    def _brpop_start(self, timeout=None):
        if timeout is None:
            timeout = self.brpop_timeout
        queues = self._queue_cycle.consume(len(self.active_queues))
        if not queues:
            return
        if self._wait_for_wake:
            # Wait for a publisher's token. The timeout ends the wait too,
            # for messages published without one.
            command_args = ['BLPOP', *map(self._wake_key, queues),
                            timeout or 0]
        else:
            self._pop_queues = queues
            keys, args = self._pop_unacked_args(queues, [
                self.ack_emulation and queue not in self._no_ack_queues
                for queue in queues])
            command_args = ['EVALSHA', self._pop_unacked.sha, len(keys),
                            *keys, *args]
            self._pop_score = args[0]
        if self.global_keyprefix:
            command_args = self.client._prefix_args(command_args)

        self.client.connection.send_command(*command_args)
        self._in_poll = self.client.connection
        self._brpop_sent_at = monotonic()

    def _brpop_read(self, **options):
        waited = self._wait_for_wake
        try:
            try:
                reply = self.client.parse_response(
                    self.client.connection, 'BLPOP' if waited else 'EVALSHA',
                    **options)
            except self.connection_errors:
                # if there's a ConnectionError, disconnect so the next
                # iteration will reconnect automatically.
                self.client.connection.disconnect()
                raise
            except exceptions.NoScriptError:
                # A restart or failover emptied the script cache.
                self.client.script_load(POP_UNACKED)
                raise Empty()
            except self.ResponseError as exc:
                if not str(exc).startswith('UNBLOCKED'):
                    raise
                # The server ended the blocking pop: the node became a
                # replica, or an operator sent CLIENT UNBLOCK <id> ERROR.
                # Both are handled as a lost connection (see ReadOnlyError
                # in get_redis_error_classes()), so don't narrow this to
                # the replica message.
                self.client.connection.disconnect()
                raise exceptions.ConnectionError(str(exc)) from exc
            if reply and not waited:
                index, item, tag, empty, position = reply
                dest = self._pop_queues[int(index) - 1]
                if (not self.qos.can_consume() or monotonic() -
                        self._brpop_sent_at >= self.visibility_timeout):
                    # The credit went while the reply was on its way, or
                    # the reply is as old as the visibility timeout, so a
                    # restore may have put the message back already: put
                    # it back rather than deliver it, unless that happened.
                    self._put_back(dest, int(position), item, tag)
                    raise Empty()
                # Every queue is empty: wait for a token next.
                self._wait_for_wake = bool(int(empty))
                self._queue_cycle.rotate(dest)
                self._deliver_popped(self._load_popped(item, tag), dest,
                                     bytes_to_str(tag))
                return True
        finally:
            self._in_poll = None
            # The BRPOP connection is now idle (its reply has been fully
            # consumed and no new BRPOP has been issued yet): this is the
            # safe moment to flush any pending streaming re-auth token.
            self._flush_brpop_reauth()
        # Delivered nothing: send the next command now, the wait on the wake
        # lists after an empty pop, or the pop after a wait.
        self._wait_for_wake = not waited
        if not self._closing and self.qos.can_consume():
            self._brpop_start()
            if self._in_poll and (reply or not waited):
                # Not after a wait that timed out: drain_events() waits for
                # the reply rather than sleep ``polling_interval`` first.
                raise _CommandSent()
        raise Empty()

    def _put_back(self, queue, position, item, tag):
        pri = self.priority_steps[(position - 1) // len(self._pop_queues)]
        # The prefixed client prefixes only the first key of an EVALSHA.
        keys = [self.unacked_key, *(self.global_keyprefix + key for key in [
            self.unacked_index_key, self._q_for_pri(queue, pri),
            self._wake_key(queue)])]
        with self.conn_or_acquire() as client:
            self._put_back_script(keys=keys, args=[tag, item, self._pop_score],
                                  client=client)

    @cached_property
    def _put_back_script(self):
        return self._create_client().register_script(PUT_BACK)

    def _load_popped(self, item, tag):
        try:
            return loads(bytes_to_str(item))
        except Exception:
            # Not JSON after all: drop the record, as a message that can't
            # be loaded is dropped without one.
            if tag:
                self._drop_record(bytes_to_str(tag))
            raise

    def _deliver_popped(self, payload, queue, tag):
        """Deliver a message the script recorded under ``tag``, if any."""
        if not tag:
            return self.connection._deliver(payload, queue)
        own = payload['properties']['delivery_tag']
        # The QoS records it again under its own tag, if the script read
        # another one.
        self.qos._recorded[own] = None if self._recorded_as(
            payload, tag) else tag
        try:
            self.connection._deliver(payload, queue)
        finally:
            self.qos._recorded.pop(own, None)

    def _recorded_as(self, payload, tag):
        """Whether the script recorded the message under kombu's tag."""
        own = payload.get('properties', {}).get('delivery_tag')
        if not tag or tag == own:
            return bool(tag)
        warning('Redis pop script recorded delivery tag %r for a message '
                'with tag %r: recording it under %r instead.', tag, own, own)
        return False

    def _drop_record(self, tag):
        self.qos._remove_from_indices(tag).execute()

    def _poll_error(self, type, **options):
        if type == 'LISTEN':
            self.subclient.parse_response()
        else:
            self.client.parse_response(
                self.client.connection,
                'BLPOP' if self._wait_for_wake else 'EVALSHA')

    @staticmethod
    def _pending_reauth_token(connection):
        """Return a streaming re-auth token stored on ``connection``, if any.

        redis-py's :class:`~redis.event.RegisterReAuthForPooledConnections`
        listener calls ``Connection.set_re_auth_token`` for every *in-use*
        pooled connection whenever a
        :class:`~redis.credentials.StreamingCredentialProvider` emits a fresh
        token.  The token is stored on the connection and only turned into an
        actual ``AUTH`` command when the connection is released back to the
        pool.  We key off this attribute so that we do not have to couple to
        the credential provider itself; it is only ever set when streaming
        re-authentication is in effect.
        """
        if connection is None:
            return None
        return getattr(connection, '_re_auth_token', None)

    @staticmethod
    def _pubsub_reauth_handled_by_redis(connection):
        """Whether redis-py re-authenticates ``connection`` itself.

        redis-py only re-authenticates *subscribed* connections in place when
        the RESP3 protocol has been negotiated (see
        ``redis.event.RegisterReAuthForPubSub``); a RESP2 subscriber
        connection cannot process an ``AUTH`` command at all.  When RESP3 is in
        use we therefore leave the pub/sub connection to redis-py and avoid
        interfering with it.
        """
        get_protocol = getattr(connection, 'get_protocol', None)
        if get_protocol is not None:
            protocol = get_protocol()
        else:
            protocol = getattr(connection, 'protocol', 2)
        return str(protocol) == '3'

    def maybe_reauth(self):
        """Flush pending streaming re-auth tokens onto long-lived connections.

        The transport holds two connections for the lifetime of the worker
        that are never released back to the pool: the ``BRPOP`` connection
        (used to consume from ordinary queues) and the pub/sub ``LISTEN``
        connection (used to consume from fanout queues).  Because they are
        never released, redis-py's release-triggered re-authentication never
        fires for them, so a streaming credential provider's rotated tokens
        never reach them and the broker eventually severs the connections when
        the original credentials expire (e.g. the 12h limit imposed by AWS
        ElastiCache with IAM auth).

        This is called periodically from the event loop (a single thread), so
        it can safely flush the tokens without racing the socket reads.
        """
        self._flush_brpop_reauth()
        self._flush_listen_reauth()

    def _flush_brpop_reauth(self):
        """Send a pending re-auth token's ``AUTH`` on the BRPOP connection.

        Only safe to do while no ``BRPOP`` command is in flight, otherwise the
        ``AUTH`` reply would interleave with the blocking pop's reply.  We are
        called both from the periodic timer and from :meth:`_brpop_read` (right
        after a reply has been fully consumed), so the token is flushed at the
        first idle moment after it is emitted.
        """
        if self._in_poll:
            # A BRPOP is outstanding; retry at the next idle opportunity.
            return
        client = self.__dict__.get('client')  # only if property is cached
        connection = getattr(client, 'connection', None)
        if self._pending_reauth_token(connection) is None:
            return
        if getattr(connection, '_sock', None) is None:
            # The socket is already down (e.g. a BRPOP connection error just
            # disconnected it, or a previous flush failed).  ``re_auth`` would
            # transparently reconnect a *fresh* socket via ``send_command``,
            # but behind the poller's back: ``_register_BRPOP`` would then skip
            # re-registering it (its ``_chan_to_sock`` entry survives the
            # disconnect and ``_sock`` is no longer ``None``), so the new fd is
            # never handed to the event loop and the channel silently stalls.
            # Leave it to ``_register_BRPOP`` to reconnect *and* re-register;
            # ``on_connect`` re-authenticates with the current credentials.
            return
        try:
            connection.re_auth()
        except self.connection_errors + (self.ResponseError,):
            # The AUTH failed: a network/auth error (ConnectionError,
            # AuthenticationError, ...) or a rejected token surfacing as a
            # ResponseError.  Drop the socket so the next poll reconnects and
            # authenticates with fresh credentials from the credential
            # provider.  Also clear the stored token: ``re_auth`` only clears
            # it on success, and once the socket is dropped the reconnect
            # applies the current credentials via ``on_connect`` — re-sending
            # this same (possibly expired/rejected) token in place would just
            # fail again on every tick.  This runs from ``_brpop_read``'s
            # ``finally`` block, so it must never raise.
            warning('Redis streaming re-auth failed on BRPOP connection; '
                    'reconnecting', exc_info=True)
            try:
                connection.set_re_auth_token(None)
            except AttributeError:
                pass
            try:
                connection.disconnect()
            except self.connection_errors:
                pass

    def _flush_listen_reauth(self):
        """Refresh credentials on the long-lived pub/sub (LISTEN) connection.

        A subscribed RESP2 connection cannot process an ``AUTH`` command, so
        the stored re-auth token can never be flushed in place.  Instead we
        drop the connection; the poller reconnects and re-subscribes on the
        next tick, authenticating with the current credentials from the
        credential provider.  Fanout delivery is best-effort, so the brief
        reconnect is far less disruptive than a broker-forced disconnect.

        Under RESP3, redis-py re-authenticates pub/sub connections itself, so
        we leave those untouched.
        """
        subclient = self.__dict__.get('subclient')  # only if property cached
        connection = getattr(subclient, 'connection', None)
        if self._pending_reauth_token(connection) is None:
            return
        if self._pubsub_reauth_handled_by_redis(connection):
            return
        logger.info('Refreshing Redis pub/sub connection to apply rotated '
                    'streaming credentials')
        # Clear the stored token first so we do not reconnect again on the
        # next cycle, then drop the socket.  The poller re-registers the
        # LISTEN connection and re-subscribes on the next tick.
        try:
            connection.set_re_auth_token(None)
        except AttributeError:
            pass
        self._in_listen = None
        connection.disconnect()

    def basic_get(self, queue, no_ack=False, **kwargs):
        """Get message by direct access (synchronous)."""
        try:
            payload, tag = self._pop(queue, record=not no_ack)
        except Empty:
            return None
        message = self.Message(payload, channel=self)
        if self._recorded_as(payload, tag):
            self.qos._append_recorded(message, message.delivery_tag)
        elif not no_ack:
            if tag:
                # Recorded under another tag: append() replaces that record.
                self.qos._recorded[message.delivery_tag] = tag
            self.qos.append(message, message.delivery_tag)
        return message

    def _get(self, queue):
        return self._pop(queue)[0]

    def _pop(self, queue, record=False):
        """Pop a message: the payload, and the tag the script recorded."""
        keys, args = self._pop_unacked_args(
            [queue], [record and self.ack_emulation])
        with self.conn_or_acquire() as client:
            reply = self._pop_unacked(keys=keys, args=args, client=client)
            self._maybe_update_queues_expire(client, queue)
        if not reply:
            raise Empty()
        _, item, tag, _, _ = reply
        return self._load_popped(item, tag), bytes_to_str(tag)

    @cached_property
    def _pop_unacked(self):
        return self._create_client().register_script(POP_UNACKED)

    def _size(self, queue):
        with self.conn_or_acquire() as client:
            with client.pipeline() as pipe:
                for pri in self.priority_steps:
                    pipe = pipe.llen(self._q_for_pri(queue, pri))
                sizes = pipe.execute()
                return sum(size for size in sizes
                           if isinstance(size, numbers.Integral))

    def _q_for_pri(self, queue, pri):
        pri = self.priority(pri)
        if pri:
            return f"{queue}{self.sep}{pri}"
        return queue

    def priority(self, n):
        steps = self.priority_steps
        return steps[bisect(steps, n) - 1]

    def create_publish_batch(self, max_size):
        """Create a producer-scoped Redis publish batch."""
        return PublishBatch(self, max_size)

    def _put(self, queue, message, **kwargs):
        """Deliver message."""
        pri = self._get_message_priority(message, reverse=False)
        key = self._q_for_pri(queue, pri)
        publish_batch = kwargs.pop('_publish_batch', None)

        # A token in the queue's wake list wakes an idle consumer.
        wake = self._wake_key(queue)

        if publish_batch is not None:
            publish_batch.add('lpush', key, dumps(message))
            publish_batch.add('lpush', wake, 1)
            publish_batch.add('ltrim', wake, 0, 0)
            if self._expires and queue in self._expires:
                for p in self.priority_steps:
                    publish_batch.add(
                        'pexpire',
                        self._q_for_pri(queue, p),
                        self._expires[queue],
                    )
                publish_batch.add('pexpire', wake, self._expires[queue])
            return

        expiring = bool(self._expires and queue in self._expires)
        with self.conn_or_acquire() as client:
            # A transaction only where main had one: to expire the queue.
            with client.pipeline(transaction=expiring) as pipe:
                pipe.lpush(key, dumps(message))
                pipe.lpush(wake, 1).ltrim(wake, 0, 0)
                if expiring:
                    for p in self.priority_steps:
                        pipe.pexpire(self._q_for_pri(queue, p), self._expires[queue])
                    pipe.pexpire(wake, self._expires[queue])
                pipe.execute()

    def _put_fanout(self, exchange, message, routing_key, **kwargs):
        """Deliver fanout message."""
        publish_batch = kwargs.pop('_publish_batch', None)
        topics = self._get_publish_topics(exchange, routing_key)
        payload = dumps(message)
        if publish_batch is not None:
            for topic in topics:
                publish_batch.add('publish', topic, payload)
            return
        with self.conn_or_acquire() as client:
            for topic in topics:
                client.publish(topic, payload)

    def _new_queue(self, queue, auto_delete=False, **kwargs):
        if auto_delete:
            self.auto_delete_queues.add(queue)

        expire = self._get_queue_expire(kwargs)
        if expire is not None:
            self._expires[queue] = expire
        else:
            # If the queue is redeclared without an expiration, ensure that
            # any previous expiration configuration is cleared so that
            # stale TTLs are not applied unexpectedly.
            self._expires.pop(queue, None)

    def _queue_bind(self, exchange, routing_key, pattern, queue):
        if self.typeof(exchange).type == 'fanout':
            # Mark exchange as fanout.
            self._fanout_queues[queue] = (
                exchange, routing_key.replace('#', '*'),
            )
        key = self.keyprefix_queue % (exchange,)
        member = self.sep.join([routing_key or '', pattern or '', queue or ''])
        with self.conn_or_acquire() as client:
            if queue in self._expires:
                self._refresh_binding(
                    keys=[key, self._script_binding_deadlines],
                    args=[member, exchange, self._binding_ttl(queue)],
                    client=client)
            else:
                with client.pipeline() as pipe:
                    pipe.sadd(key, member)
                    # The sweep keeps the table while this set has members.
                    pipe.sadd(self.keyprefix_binding_permanent % (exchange,),
                              member)
                    pipe.execute()

    @cached_property
    def _refresh_binding(self):
        return self._create_client().register_script(REFRESH_BINDING)

    @cached_property
    def _sweep_bindings(self):
        return self._create_client().register_script(SWEEP_BINDINGS)

    @property
    def _script_binding_deadlines(self):
        # The prefixed client prefixes only the first key of an EVALSHA.
        return self.global_keyprefix + self.keyprefix_binding_deadlines

    def _binding_ttl(self, queue):
        return max(self._expires[queue] * BINDING_EXPIRES_FACTOR,
                   MIN_BINDING_TTL)

    def sweep_bindings(self, limit=100):
        """Delete binding tables that no consumer refreshed in time.

        Returns the number of tables removed from the deadline set.
        """
        prefixes = [self.global_keyprefix + keyprefix % ('',) for keyprefix in
                    (self.keyprefix_queue, self.keyprefix_binding_permanent)]
        with self.conn_or_acquire() as client:
            return self._sweep_bindings(
                keys=[self.keyprefix_binding_deadlines],
                args=[*prefixes, limit], client=client)

    def maybe_refresh_binding_expiry(self):
        """Keep the binding tables of consumed, expiring queues alive.

        Also sweeps overdue tables at most every BINDING_SWEEP_INTERVAL
        seconds, so a channel consuming an expiring queue cleans up after
        stopped ones. A channel without one runs no script.
        """
        queues = [q for q in self._active_queues if q in self._expires]
        if not queues:
            return
        now = monotonic()
        refresh_every = min(self._binding_ttl(q) for q in queues) / 1000 / 3
        # Refresh first, so a sweep never deletes this channel's own tables.
        if now - self._binding_expiry_refreshed_at >= refresh_every:
            self._refresh_bindings(queues)
            self._binding_expiry_refreshed_at = now
        if now - self._bindings_swept_at >= BINDING_SWEEP_INTERVAL:
            self.sweep_bindings()
            self._bindings_swept_at = now

    def _refresh_bindings(self, queues):
        with self.conn_or_acquire() as client:
            with client.pipeline() as pipe:
                for queue in queues:
                    for exchange, routing_key, args in \
                            self.state.queue_bindings(queue):
                        # Passing the member re-creates a wiped table.
                        _, pattern, _ = self.typeof(exchange).prepare_bind(
                            queue, exchange, routing_key, args)
                        self._refresh_binding(
                            keys=[self.keyprefix_queue % (exchange,),
                                  self._script_binding_deadlines],
                            args=[self.sep.join(
                                [routing_key or '', pattern or '', queue]),
                                exchange, self._binding_ttl(queue)],
                            client=pipe)
                pipe.execute()

    def _maybe_update_queues_expire(self, client, queue):
        """Update expiration on queue keys.

        For each queue, set expiration time in milliseconds.
        Will only be set if x-expires argument was provided when creating the queue.
        """
        if not self._expires or queue not in self._expires:
            return

        with client.pipeline() as pipe:
            for priority in self.priority_steps:
                pipe = pipe.pexpire(self._q_for_pri(queue, priority), self._expires[queue])
            pipe.execute()

    def _get_queue_expire(self, args):
        """Get expiration header named `x-expires` of queue definition.

        Returns expiration time in milliseconds or None if not set.

        Arguments:
        ---------
            args (dict): Queue arguments dictionary
        """
        try:
            value = args['arguments']['x-expires']
            return int(value)
        except (KeyError, TypeError, ValueError):
            return None

    def prepare_queue_arguments(self, arguments, **kwargs):
        return to_rabbitmq_queue_arguments(arguments, **kwargs)

    def _delete(self, queue, exchange, routing_key, pattern, *args, **kwargs):
        self.auto_delete_queues.discard(queue)
        member = self.sep.join([routing_key or '', pattern or '', queue or ''])
        with self.conn_or_acquire(client=kwargs.get('client')) as client:
            client.srem(self.keyprefix_queue % (exchange,), member)
            client.srem(self.keyprefix_binding_permanent % (exchange,), member)
            with client.pipeline() as pipe:
                for pri in self.priority_steps:
                    pipe = pipe.delete(self._q_for_pri(queue, pri))
                pipe.delete(self._wake_key(queue))
                pipe.execute()

    def _has_queue(self, queue, **kwargs):
        with self.conn_or_acquire() as client:
            with client.pipeline() as pipe:
                for pri in self.priority_steps:
                    pipe = pipe.exists(self._q_for_pri(queue, pri))
                return any(pipe.execute())

    def get_table(self, exchange):
        key = self.keyprefix_queue % exchange
        with self.conn_or_acquire() as client:
            values = client.smembers(key)
            if not values:
                # table does not exists since all queues bound to the exchange
                # were deleted. We need just return empty list.
                return []
            return [tuple(bytes_to_str(val).split(self.sep)) for val in values]

    def _purge(self, queue):
        with self.conn_or_acquire() as client:
            with client.pipeline() as pipe:
                pipe.delete(self._wake_key(queue))
                for pri in self.priority_steps:
                    priq = self._q_for_pri(queue, pri)
                    pipe = pipe.llen(priq).delete(priq)
                sizes = pipe.execute()
                return sum(sizes[1::2])

    def close(self):
        # The drain and the fanout cleanup need the server.  If it is gone,
        # skip them and still close: a channel left open is closed again
        # later, possibly after Connection.collect() detached the transport
        # it needs (celery/celery#11054).
        self._closing = True
        forked = self._owner_pid != os.getpid()

        # Only the owning process may consume the pending BRPOP response.
        if self._in_poll and not forked:
            try:
                self._brpop_read()
            except (Empty,) + self.connection_errors:
                pass
        if not self.closed:
            # remove from channel poller.
            self.connection.cycle.discard(self)

            # delete fanout bindings
            client = self.__dict__.get('client')  # only if property cached
            if client is not None and not forked:
                try:
                    for queue in self._fanout_queues:
                        if queue in self.auto_delete_queues:
                            self.queue_delete(queue, client=client)
                except self.connection_errors:
                    pass
            self._disconnect_pools()
            self._close_clients()
        super().close()

    def _close_clients(self):
        # Close connections
        for attr in 'client', 'subclient':
            try:
                client = self.__dict__[attr]
                connection, client.connection = client.connection, None
                connection.disconnect()
            except (KeyError, AttributeError, self.ResponseError):
                pass

    def _prepare_virtual_host(self, vhost):
        if not isinstance(vhost, numbers.Integral):
            if not vhost or vhost == '/':
                vhost = DEFAULT_DB
            elif vhost.startswith('/'):
                vhost = vhost[1:]
            try:
                vhost = int(vhost)
            except ValueError:
                raise ValueError(
                    'Database is int between 0 and limit - 1, not {}'.format(
                        vhost,
                    ))
        return vhost

    def _filter_tcp_connparams(self, socket_keepalive=None,
                               socket_keepalive_options=None, **params):
        return params

    def _process_credential_provider(self, credential_provider, connparams):
        if credential_provider:
            if isinstance(credential_provider, str):
                credential_provider_cls = symbol_by_name(credential_provider)
                credential_provider = credential_provider_cls()

            if not isinstance(credential_provider, CredentialProvider):
                raise ValueError(
                    "Credential provider is not an instance of a redis.CredentialProvider or a subclass"
                )

            connparams['credential_provider'] = credential_provider
            # drop username and password if credential provider is configured
            connparams.pop("username", None)
            connparams.pop("password", None)

    def _connparams(self, asynchronous=False):
        conninfo = self.connection.client
        connparams = {
            'host': conninfo.hostname or '127.0.0.1',
            'port': conninfo.port or self.connection.default_port,
            'virtual_host': conninfo.virtual_host,
            'username': conninfo.userid,
            'password': conninfo.password,
            'max_connections': self.max_connections,
            'socket_timeout': self.socket_timeout,
            'socket_connect_timeout': self.socket_connect_timeout,
            'socket_keepalive': self.socket_keepalive,
            'socket_keepalive_options': self.socket_keepalive_options,
            'health_check_interval': self.health_check_interval,
            'retry_on_timeout': self.retry_on_timeout,
            'client_name': self.client_name,
        }

        self._process_credential_provider(conninfo.credential_provider, connparams)

        conn_class = self.connection_class

        # If the connection class does not support the `health_check_interval`
        # argument then remove it.
        if hasattr(conn_class, '__init__'):
            # Check the class and its direct bases (but skip `object`: `inspect` may report
            # `object.__init__` as accepting **kwargs, which would otherwise match anything).
            classes = [conn_class]
            if hasattr(conn_class, '__bases__'):
                classes += [b for b in conn_class.__bases__ if b is not object]
            for klass in classes:
                arg_spec = inspect.getfullargspec(klass.__init__)
                if ('health_check_interval' in arg_spec.args
                        or 'health_check_interval' in arg_spec.kwonlyargs
                        or arg_spec.varkw is not None):
                    break
            else:  # no break
                connparams.pop('health_check_interval')

        if conninfo.ssl:
            # Connection(ssl={}) must be a dict containing the keys:
            # 'ssl_cert_reqs', 'ssl_ca_certs', 'ssl_certfile', 'ssl_keyfile'
            try:
                connparams.update(conninfo.ssl)
                connparams['connection_class'] = self.connection_class_ssl
            except TypeError:
                pass
        host = connparams['host']
        if '://' in host:
            scheme, _, _, username, password, path, query = _parse_url(host)
            if scheme == 'socket':
                connparams = self._filter_tcp_connparams(**connparams)
                connparams.update({
                    'connection_class': redis.UnixDomainSocketConnection,
                    'path': '/' + path}, **query)

                connparams.pop('socket_connect_timeout', None)
                connparams.pop('socket_keepalive', None)
                connparams.pop('socket_keepalive_options', None)
            connparams['username'] = username
            connparams['password'] = password

            # credential provider as query string
            credential_provider = query.pop("credential_provider", None)
            self._process_credential_provider(credential_provider, connparams)

            connparams.pop('host', None)
            connparams.pop('port', None)
        connparams['db'] = self._prepare_virtual_host(
            connparams.pop('virtual_host', None))

        channel = self
        connection_cls = (
            connparams.get('connection_class') or
            self.connection_class
        )

        if asynchronous:
            class Connection(connection_cls):
                def disconnect(self, *args, **kwargs):
                    super().disconnect(*args, **kwargs)
                    # We remove the connection from the poller
                    # only if it has been added properly.
                    if channel._registered:
                        channel._on_connection_disconnect(self)
            connection_cls = Connection

        connparams['connection_class'] = connection_cls

        return connparams

    def _create_client(self, asynchronous=False):
        if asynchronous:
            client_kwargs = {'connection_pool': self.async_pool}
            credential_provider = self.async_pool.connection_kwargs.get(
                'credential_provider',
            )
            if credential_provider is not None:
                client_kwargs['credential_provider'] = credential_provider
            return self.Client(**client_kwargs)
        client_kwargs = {'connection_pool': self.pool}
        credential_provider = self.pool.connection_kwargs.get(
            'credential_provider',
        )
        if credential_provider is not None:
            client_kwargs['credential_provider'] = credential_provider
        return self.Client(**client_kwargs)

    def _get_pool(self, asynchronous=False):
        params = self._connparams(asynchronous=asynchronous)
        self.keyprefix_fanout = self.keyprefix_fanout.format(db=params['db'])
        return redis.ConnectionPool(**params)

    def _get_client(self):
        # Keep in sync with requirements/extras/redis.txt.
        if redis.VERSION < (6, 1, 0):
            raise VersionMismatch(
                'Redis transport requires redis-py versions 6.1.0 or later. '
                'You have {0.__version__}'.format(redis))

        if self.global_keyprefix:
            return functools.partial(
                PrefixedStrictRedis,
                global_keyprefix=self.global_keyprefix,
            )

        return redis.Redis

    @contextmanager
    def conn_or_acquire(self, client=None):
        if client:
            yield client
        else:
            yield self._create_client()

    @property
    def pool(self):
        if self._pool is None:
            self._pool = self._get_pool()
        return self._pool

    @property
    def async_pool(self):
        if self._async_pool is None:
            self._async_pool = self._get_pool(asynchronous=True)
        return self._async_pool

    @cached_property
    def client(self):
        """Client used to publish messages, BRPOP etc."""
        return self._create_client(asynchronous=True)

    @cached_property
    def subclient(self):
        """Pub/Sub connection used to consume fanout queues."""
        client = self._create_client(asynchronous=True)
        return client.pubsub()

    def _update_queue_cycle(self):
        self._queue_cycle.update(self.active_queues)

    def _get_response_error(self):
        from redis import exceptions
        return exceptions.ResponseError

    @property
    def active_queues(self):
        """List of queues being consumed from (excluding fanout queues)."""
        return list(dict.fromkeys(
            queue for queue in self._active_queues
            if queue not in self.active_fanout_queues
        ))


class Transport(virtual.Transport):
    """Redis Transport."""

    Channel = Channel

    polling_interval = None  # disable sleep between unsuccessful polls.
    brpop_timeout = 1
    default_port = DEFAULT_PORT
    driver_type = 'redis'
    driver_name = 'redis'

    implements = virtual.Transport.implements.extend(
        asynchronous=True,
        batch_publish=True,
        exchange_type=frozenset(['direct', 'topic', 'fanout']),
    )

    @property
    def supports_batch_publish(self):
        """Return whether configured timeout handling permits safe batching."""
        if not _batch_publish_retry_safe(self.client.transport_options):
            return False
        hostname = self.client.hostname or ''
        if '://' not in hostname:
            return True
        *_, query = _parse_url(hostname)
        return _batch_publish_retry_safe(query)

    if redis:
        connection_errors, channel_errors = get_redis_error_classes()

    def __init__(self, *args, **kwargs):
        if redis is None:
            raise ImportError('Missing redis library (pip install redis)')
        super().__init__(*args, **kwargs)

        # All channels share the same poller.
        self.cycle = MultiChannelPoller()
        # Use polling_interval to set brpop_timeout if provided, but do not modify polling_interval itself.
        if self.polling_interval is not None:
            self.brpop_timeout = self.polling_interval

    def driver_version(self):
        return redis.__version__

    def register_with_event_loop(self, connection, loop):
        cycle = self.cycle
        cycle.on_poll_init(loop.poller)
        cycle_poll_start = cycle.on_poll_start
        add_reader = loop.add_reader
        on_readable = self.on_readable
        cycle._unregister_from_poll = loop.remove_reader

        def _on_disconnect(connection):
            cycle._discard_paused_connection(connection)
            # redis-py clears connection._sock before calling us. Use existing
            # registrations, without evaluating cached client/subclient properties.
            disconnected = set()
            for key in list(cycle._chan_to_sock):
                channel, client, type = key
                if client.connection is connection:
                    del cycle._chan_to_sock[key]
                    disconnected.add((channel, type))
            for fd, channel_and_type in list(cycle._fd_to_chan.items()):
                if channel_and_type in disconnected:
                    loop.remove(fd)
                    del cycle._fd_to_chan[fd]
            # Keep on_poll_start registered so reconnected sockets are polled.
        cycle._on_connection_disconnect = _on_disconnect

        def on_poll_start():
            cycle_poll_start()
            [add_reader(fd, on_readable, fd) for fd in cycle.fds]
        loop.on_tick.add(on_poll_start)

        # Cancel stale timer entries from a previous connection before
        # registering new ones. Without this, each reconnect accumulates
        # an extra entry in hub.timer._queue; they all fire against the
        # same cycle and can crash the event loop during reconnect.
        for attr in ('_restore_messages_tref', '_subclient_health_tref',
                     '_brpop_health_tref', '_reauth_tref',
                     '_binding_expiry_tref'):
            old_tref = getattr(cycle, attr, None)
            if old_tref is not None:
                old_tref.cancel()

        restore_interval = connection.client.transport_options.get(
            'unacked_restore_interval', Channel.unacked_restore_interval
        )
        if restore_interval <= 0:
            restore_interval = Channel.unacked_restore_interval
        cycle._restore_messages_tref = loop.call_repeatedly(
            restore_interval, cycle.maybe_restore_messages
        )
        health_check_interval = connection.client.transport_options.get(
            'health_check_interval',
            DEFAULT_HEALTH_CHECK_INTERVAL
        )
        cycle._subclient_health_tref = loop.call_repeatedly(
            health_check_interval,
            cycle.maybe_check_subclient_health
        )
        cycle._brpop_health_tref = loop.call_repeatedly(
            health_check_interval,
            cycle.maybe_check_brpop_health
        )
        reauth_check_interval = connection.client.transport_options.get(
            'reauth_check_interval',
            DEFAULT_REAUTH_CHECK_INTERVAL
        )
        cycle._reauth_tref = loop.call_repeatedly(
            reauth_check_interval,
            cycle.maybe_reauth
        )
        cycle._binding_expiry_tref = loop.call_repeatedly(
            1, cycle.maybe_refresh_binding_expiry
        )

    def on_readable(self, fileno):
        """Handle AIO event for one of our file descriptors."""
        self.cycle.on_readable(fileno)


if sentinel:
    class SentinelManagedSSLConnection(
            sentinel.SentinelManagedConnection,
            redis.SSLConnection):
        """Connect to a Redis server using Sentinel + TLS.

        Use Sentinel to identify which Redis server is the current master
        to connect to and when connecting to the Master server, use an
        SSL Connection.
        """

        pass


class SentinelChannel(Channel):
    """Channel with explicit Redis Sentinel knowledge.

    Broker url is supposed to look like:

    .. code-block::

        sentinel://0.0.0.0:26379;sentinel://0.0.0.0:26380/...

    where each sentinel is separated by a `;`.

    Other arguments for the sentinel should come from the transport options
    (see `transport_options` of :class:`~kombu.connection.Connection`).

    You must provide at least one option in Transport options:
     * `master_name` - name of the redis group to poll

    Optional transport options:
     * `sentinel_fanout_compat` - also use the fanout topic of kombu < 5.4.0
       while performing a rolling upgrade, see :attr:`sentinel_fanout_compat`.

    Example:
    -------
    .. code-block:: python

        >>> import kombu
        >>> c = kombu.Connection(
             'sentinel://sentinel1:26379;sentinel://sentinel2:26379',
             transport_options={'master_name': 'mymaster'}
        )
        >>> c.connect()
    """

    from_transport_options = Channel.from_transport_options + (
        'master_name',
        'min_other_sentinels',
        'sentinel_kwargs',
        'sentinel_fanout_compat')

    connection_class = sentinel.SentinelManagedConnection if sentinel else None
    connection_class_ssl = SentinelManagedSSLConnection if sentinel else None

    #: Also publish to, and subscribe on, the legacy fanout topic used by
    #: kombu < 5.4.0 (literally ``/{db}.<exchange>``) in addition to the
    #: current ``/<db>.<exchange>`` topic, so that participants running
    #: either version keep exchanging broadcast messages (for example
    #: Celery control commands) during a rolling upgrade.  A message that
    #: arrives on both topics is delivered only once.
    #:
    #: Disabled by default; enable it via ``transport_options`` on every
    #: upgraded worker and control client for the duration of the upgrade.
    #:
    #: .. versionadded:: 5.7.0
    sentinel_fanout_compat = False

    #: Number of recently delivered fanout messages remembered for
    #: de-duplication while :attr:`sentinel_fanout_compat` is enabled.
    _fanout_compat_dedup_size = 1000

    #: The unformatted fanout prefix (``/{db}.``), captured before
    #: :meth:`_get_pool` substitutes the database number into it.
    _legacy_keyprefix_fanout = None

    def __init__(self, *args, **kwargs):
        self._seen_fanout_tags = OrderedDict()
        super().__init__(*args, **kwargs)

    def _sentinel_managed_pool(self, asynchronous=False):
        connparams = self._connparams(asynchronous)

        additional_params = connparams.copy()

        additional_params.pop('host', None)
        additional_params.pop('port', None)

        sentinels = []
        for url in self.connection.client.alt:
            url = _parse_url(url)
            if url.scheme == 'sentinel':
                port = url.port or self.connection.default_port
                sentinels.append((url.hostname, port))

        # Fallback for when only one sentinel is provided.
        if not sentinels:
            sentinels.append((connparams['host'], connparams['port']))

        sentinel_inst = sentinel.Sentinel(
            sentinels,
            min_other_sentinels=getattr(self, 'min_other_sentinels', 0),
            sentinel_kwargs=getattr(self, 'sentinel_kwargs', None),
            **additional_params)

        # Keep a reference to the Sentinel instance so that the
        # connections it opened to the sentinel nodes can be closed again
        # in :meth:`_disconnect_pools` (celery/kombu#1108).
        if asynchronous:
            self._async_sentinel_manager = sentinel_inst
        else:
            self._sentinel_manager = sentinel_inst

        master_name = getattr(self, 'master_name', None)

        if master_name is None:
            raise ValueError(
                "'master_name' transport option must be specified."
            )

        master_kwargs = {
            k: additional_params[k]
            for k in ('username', 'password') if k in additional_params
        }

        return sentinel_inst.master_for(
            master_name,
            redis.Redis,
            **master_kwargs,
        ).connection_pool

    def _get_pool(self, asynchronous=False):
        params = self._connparams(asynchronous=asynchronous)
        if self._legacy_keyprefix_fanout is None:
            # kombu < 5.4.0 never substituted the database number into the
            # sentinel fanout prefix, so older workers publish and listen
            # on the literal '/{db}.' topic.  Keep the unformatted prefix
            # so that ``sentinel_fanout_compat`` can still address them.
            self._legacy_keyprefix_fanout = self.keyprefix_fanout
        self.keyprefix_fanout = self.keyprefix_fanout.format(db=params['db'])
        return self._sentinel_managed_pool(asynchronous)

    @property
    def _fanout_compat_active(self):
        """Whether fanout traffic must also use the legacy topic.

        This is the case when :attr:`sentinel_fanout_compat` is enabled
        and formatting the prefix actually changed it: with a custom
        prefix that has no ``{db}`` placeholder, old and new workers
        already share the same topic.
        """
        return bool(
            self.sentinel_fanout_compat
            and self._legacy_keyprefix_fanout is not None
            and self._legacy_keyprefix_fanout != self.keyprefix_fanout
        )

    def _get_legacy_publish_topic(self, exchange, routing_key):
        # Same layout as _get_publish_topic, using the unformatted prefix.
        if routing_key and self.fanout_patterns:
            return ''.join([
                self._legacy_keyprefix_fanout, exchange, '/', routing_key,
            ])
        return ''.join([self._legacy_keyprefix_fanout, exchange])

    def _get_publish_topics(self, exchange, routing_key):
        topics = super()._get_publish_topics(exchange, routing_key)
        if self._fanout_compat_active:
            topics.append(
                self._get_legacy_publish_topic(exchange, routing_key))
        return topics

    def _deliver_fanout_message(self, message, exchange):
        if (self._fanout_compat_active and
                self._is_duplicate_fanout_message(message, exchange)):
            return False
        return super()._deliver_fanout_message(message, exchange)

    def _is_duplicate_fanout_message(self, message, exchange):
        """Return True if *message* was already received on the other topic.

        Every message published through kombu carries a unique
        ``delivery_tag`` (see
        :meth:`kombu.transport.virtual.Channel._inplace_augment_message`),
        so seeing a tag again means the message arrived on both the
        current and the legacy topic.  Messages without a tag cannot be
        told apart and are never treated as duplicates.
        """
        try:
            tag = message['properties']['delivery_tag']
        except (KeyError, TypeError):
            return False
        key = (exchange, tag)
        seen = self._seen_fanout_tags
        if key in seen:
            return True
        seen[key] = None
        if len(seen) > self._fanout_compat_dedup_size:
            seen.popitem(last=False)
        return False


class SentinelTransport(Transport):
    """Redis Sentinel Transport."""

    default_port = 26379
    Channel = SentinelChannel
