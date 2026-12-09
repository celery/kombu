"""Sending and receiving messages."""

from __future__ import annotations

from itertools import count
from threading import local
from typing import (TYPE_CHECKING, Callable, Iterable, Protocol, Self,
                    TypedDict, Unpack)

from .common import maybe_declare
from .compression import compress
from .connection import PooledConnection, is_connection, maybe_channel
from .entity import Exchange, Queue, maybe_delivery_mode
from .exceptions import ContentDisallowed
from .serialization import dumps, prepare_accept_content
from .utils.functional import ChannelPromise, maybe_list

if TYPE_CHECKING:
    from types import TracebackType

    from .connection import Connection
    from .message import Message
    from .transport._types import Channel

__all__ = ('Exchange', 'Queue', 'Producer', 'Consumer')

DEFAULT_BATCH_SIZE = 1000


class _RetryPolicy(TypedDict, total=False):
    errback: Callable[[Exception, float], object] | None
    max_retries: int | None
    interval_start: float
    interval_step: float
    interval_max: float
    on_revive: Callable[[Channel], object] | None
    retry_errors: tuple[type[Exception], ...] | None


class _PublishOptions(TypedDict):
    exchange: str
    routing_key: str
    mandatory: bool
    immediate: bool
    timeout: float | None
    confirm_timeout: float | None


class _PublishBatch(Protocol):
    channel: Channel

    def publish(
        self, message: object, **kwargs: Unpack[_PublishOptions]
    ) -> object: ...
    def flush(self) -> None: ...
    def discard(self) -> None: ...
    def close(self) -> None: ...


class _ProducerBatchState:
    """State shared by nested batch contexts in one producer thread."""

    def __init__(self, max_size: int) -> None:
        self.max_size = max_size
        self.aborted = False
        self.session: _PublishBatch | None = None
        self.immediate = False

    def _get_session(self, channel: Channel) -> _PublishBatch | None:
        if self.immediate:
            return None
        if self.session is None:
            create_batch = getattr(channel, 'create_publish_batch', None)
            supports_batch = getattr(channel, 'supports_batch_publish', True)
            if create_batch is None or not supports_batch:
                self.immediate = True
                return None
            self.session = create_batch(max_size=self.max_size)
        elif self.session.channel is not channel:
            raise RuntimeError(
                'Producer channel changed while a publish batch was active',
            )
        return self.session

    def publish(
        self,
        channel: Channel,
        message: object,
        **kwargs: Unpack[_PublishOptions],
    ) -> object:
        if self.aborted:
            raise RuntimeError('Cannot publish through an aborted batch')
        session = self._get_session(channel)
        if session is None:
            return channel.basic_publish(message, **kwargs)
        return session.publish(message, **kwargs)

    def flush(self) -> None:
        if self.aborted:
            raise RuntimeError('Cannot flush an aborted batch')
        if self.session is not None:
            self.session.flush()

    def abort(self) -> None:
        if self.aborted:
            return
        self.aborted = True
        if self.session is not None:
            self.session.discard()

    def close(self) -> None:
        if self.session is not None:
            self.session.close()


class _ProducerBatch:
    """Context manager returned by :meth:`Producer.batch`."""

    def __init__(self, producer: Producer, max_size: int) -> None:
        self.producer = producer
        self.max_size = max_size
        self.state: _ProducerBatchState | None = None
        self.is_outermost = False
        self.entered = False
        self.active = False

    def __enter__(self) -> Self:
        if self.entered:
            raise RuntimeError('Publish batch context cannot be re-entered')
        self.entered = True
        self.active = True

        state = getattr(self.producer._batch_local, 'current', None)
        if state is None:
            state = _ProducerBatchState(self.max_size)
            self.producer._batch_local.current = state
            self.is_outermost = True
        self.state = state
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        state = self.state
        if state is None:
            return None

        cleanup_error: BaseException | None = None
        try:
            if self.is_outermost:
                del self.producer._batch_local.current

            if exc_type is not None:
                try:
                    state.abort()
                except BaseException as exc:
                    cleanup_error = exc

            if self.is_outermost:
                if exc_type is None and not state.aborted:
                    try:
                        state.flush()
                    except BaseException as exc:
                        cleanup_error = exc
                try:
                    state.close()
                except BaseException as exc:
                    if cleanup_error is None:
                        cleanup_error = exc
        finally:
            self.active = False

        if exc_type is None and cleanup_error is not None:
            raise cleanup_error
        return None

    def flush(self) -> None:
        """Flush messages buffered by the active batch."""
        if not self.active:
            raise RuntimeError('Publish batch context is not active')
        assert self.state is not None
        self.state.flush()


class Producer:
    """Message Producer.

    Arguments:
    ---------
        channel (kombu.Connection, ChannelT): Connection or channel.
        exchange (kombu.entity.Exchange, str): Optional default exchange.
        routing_key (str): Optional default routing key.
        serializer (str): Default serializer. Default is `"json"`.
        compression (str): Default compression method.
            Default is no compression.
        auto_declare (bool): Automatically declare the default exchange
            at instantiation. Default is :const:`True`.
        on_return (Callable): Callback to call for undeliverable messages,
            when the `mandatory` or `immediate` arguments to
            :meth:`publish` is used. This callback needs the following
            signature: `(exception, exchange, routing_key, message)`.
            Note that the producer needs to drain events to use this feature.
    """

    #: Default exchange
    exchange: Exchange

    #: Default routing key.
    routing_key = ''

    #: Default serializer to use. Default is JSON.
    serializer: str | None = None

    #: Default compression method.  Disabled by default.
    compression: str | None = None

    #: By default, if a default exchange is set,
    #: that exchange will be declare when publishing a message.
    auto_declare = True

    #: Basic return callback.
    on_return: Callable[[Exception, str, str, Message], object] | None = None

    #: Set if channel argument was a Connection instance (using
    #: default_channel).
    __connection__: Connection | None = None

    def __init__(
        self,
        channel: Channel | Connection | ChannelPromise | None,
        exchange: Exchange | None = None,
        routing_key: str | None = None,
        serializer: str | None = None,
        auto_declare: bool | None = None,
        compression: str | None = None,
        on_return: Callable[[Exception, str, str, Message], object]
        | None = None,
    ) -> None:
        self._channel: Channel | ChannelPromise | None = None
        self.exchange = exchange if exchange is not None else Exchange('')
        self.routing_key = routing_key or self.routing_key
        self.serializer = serializer or self.serializer
        self.compression = compression or self.compression
        self.on_return = on_return or self.on_return
        self._channel_promise = None
        self._batch_local = local()
        if auto_declare is not None:
            self.auto_declare = auto_declare

        if channel:
            self.revive(channel)

    def __repr__(self) -> str:
        return f'<Producer: {self._channel}>'

    def __reduce__(self) -> tuple[type[Self], tuple[object, ...]]:
        return self.__class__, self.__reduce_args__()

    def __reduce_args__(self) -> tuple[object, ...]:
        return (None, self.exchange, self.routing_key, self.serializer,
                self.auto_declare, self.compression)

    def declare(self) -> None:
        """Declare the exchange.

        Note:
        ----
            This happens automatically at instantiation when
            the :attr:`auto_declare` flag is enabled.
        """
        if self.exchange.name:
            self.exchange.declare()

    def maybe_declare(
        self,
        entity: Exchange | Queue,
        retry: bool = False,
        **retry_policy: Unpack[_RetryPolicy],
    ) -> bool | None:
        """Declare exchange if not already declared during this session."""
        if entity:
            if retry:
                connection = self.connection
                on_revive = retry_policy.get('on_revive')

                def revive(channel: Channel) -> None:
                    if channel.connection.client is connection:
                        self.revive(channel)
                    if on_revive:
                        on_revive(channel)

                retry_policy['on_revive'] = revive
            return maybe_declare(entity, self.channel, retry, **retry_policy)
        return None

    @property
    def supports_batch_publish(self) -> bool:
        """Return whether the active transport can defer batched publishes."""
        connection = self.connection
        if connection is None:
            return False
        try:
            transport_support = connection.transport.implements.batch_publish
        except AttributeError:
            return False
        channel = self._channel
        if channel is not None and not isinstance(channel, ChannelPromise):
            configured_support = getattr(
                channel,
                'supports_batch_publish',
                transport_support,
            )
        else:
            configured_support = getattr(
                connection.transport,
                'supports_batch_publish',
                transport_support,
            )
        return bool(transport_support and configured_support)

    def batch(self, max_size: int = DEFAULT_BATCH_SIZE) -> _ProducerBatch:
        """Group normal :meth:`publish` calls into transport-owned batches.

        Unsupported transports retain immediate publication.  A successful
        outermost context exit flushes pending messages; an exceptional exit
        discards messages that have not already been flushed.

        :param max_size: Maximum transport operations to buffer before an
            automatic flush. Must be a positive integer.
        :type max_size: int
        """
        if (isinstance(max_size, bool) or
                not isinstance(max_size, int) or max_size <= 0):
            raise ValueError('max_size must be a positive integer')
        return _ProducerBatch(self, max_size)

    def _delivery_details(
        self,
        exchange: Exchange | str,
        delivery_mode: str | int | None = None,
        maybe_delivery_mode: Callable[
            [str | int | None], int
        ] = maybe_delivery_mode,
        Exchange: type[Exchange] = Exchange,
    ) -> tuple[str, int]:
        if isinstance(exchange, Exchange):
            return exchange.name, maybe_delivery_mode(
                delivery_mode or exchange.delivery_mode,
            )
        # exchange is string, so inherit the delivery
        # mode of our default exchange.
        assert isinstance(exchange, str)
        return exchange, maybe_delivery_mode(
            delivery_mode or self.exchange.delivery_mode,
        )

    def publish(
        self,
        body: object,
        routing_key: str | None = None,
        delivery_mode: str | int | None = None,
        mandatory: bool = False,
        immediate: bool = False,
        priority: int = 0,
        content_type: str | None = None,
        content_encoding: str | None = None,
        serializer: str | None = None,
        headers: dict[str, object] | None = None,
        compression: str | None = None,
        exchange: Exchange | str | None = None,
        retry: bool = False,
        retry_policy: _RetryPolicy | None = None,
        declare: list[Exchange | Queue] | None = None,
        expiration: float | None = None,
        timeout: float | None = None,
        confirm_timeout: float | None = None,
        **properties: object,
    ) -> object:
        """Publish message to the specified exchange.

        Arguments:
        ---------
            body (Any): Message body.
            routing_key (str): Message routing key.
            delivery_mode (enum): See :attr:`delivery_mode`.
            mandatory (bool): Currently not supported.
            immediate (bool): Currently not supported.
            priority (int): Message priority. A number between 0 and 9.
            content_type (str): Content type. Default is auto-detect.
            content_encoding (str): Content encoding. Default is auto-detect.
            serializer (str): Serializer to use. Default is auto-detect.
            compression (str): Compression method to use.  Default is none.
            headers (Dict): Mapping of arbitrary headers to pass along
                with the message body.
            exchange (kombu.entity.Exchange, str): Override the exchange.
                Note that this exchange must have been declared.
            declare (Sequence[EntityT]): Optional list of required entities
                that must have been declared before publishing the message.
                The entities will be declared using
                :func:`~kombu.common.maybe_declare`.
            retry (bool): Retry publishing, or declaring entities if the
                connection is lost.
            retry_policy (Dict): Retry configuration, this is the keywords
                supported by :meth:`~kombu.Connection.ensure`.
            expiration (float): A TTL in seconds can be specified per message.
                Default is no expiration.
            timeout (float): Set timeout to wait maximum timeout second
                for message to publish.
            confirm_timeout (float): Set confirm timeout to wait maximum timeout second
                for message to confirm publishing if the channel is set to confirm publish mode.
            ``**properties`` (Any): Additional message properties, see AMQP spec.
        """
        _publish = self._publish

        declare = [] if declare is None else declare
        headers = {} if headers is None else headers
        retry_policy = {} if retry_policy is None else retry_policy
        routing_key = self.routing_key if routing_key is None else routing_key
        compression = self.compression if compression is None else compression

        exchange_name, properties['delivery_mode'] = self._delivery_details(
            exchange or self.exchange, delivery_mode,
        )

        if expiration is not None:
            properties['expiration'] = str(int(expiration * 1000))

        body, content_type, content_encoding = self._prepare(
            body, serializer, content_type, content_encoding,
            compression, headers)

        if self.auto_declare and self.exchange.name:
            if self.exchange not in declare:
                # XXX declare should be a Set.
                declare.append(self.exchange)

        if retry:
            connection = self.connection
            assert connection is not None
            connection.transport_options.update(retry_policy)
            _publish = connection.ensure(self, _publish, **retry_policy)
        return _publish(
            body, priority, content_type, content_encoding,
            headers, properties, routing_key, mandatory, immediate,
            exchange_name, declare, timeout, confirm_timeout, retry, retry_policy
        )

    def _publish(
        self,
        body: object,
        priority: int,
        content_type: str | None,
        content_encoding: str | None,
        headers: dict[str, object],
        properties: dict[str, object],
        routing_key: str,
        mandatory: bool,
        immediate: bool,
        exchange: str,
        declare: list[Exchange | Queue],
        timeout: float | None = None,
        confirm_timeout: float | None = None,
        retry: bool = False,
        retry_policy: _RetryPolicy | None = None,
    ) -> object:
        retry_policy = {} if retry_policy is None else retry_policy
        if declare:
            maybe_declare = self.maybe_declare
            for entity in declare:
                maybe_declare(entity, retry=retry, **retry_policy)

        channel = self.channel
        message = channel.prepare_message(
            body, priority, content_type,
            content_encoding, headers, properties,
        )

        # handle autogenerated queue names for reply_to
        reply_to = properties.get('reply_to')
        if isinstance(reply_to, Queue):
            properties['reply_to'] = reply_to.name
        publish_kwargs: _PublishOptions = {
            'exchange': exchange,
            'routing_key': routing_key,
            'mandatory': mandatory,
            'immediate': immediate,
            'timeout': timeout,
            'confirm_timeout': confirm_timeout,
        }
        batch = getattr(self._batch_local, 'current', None)
        if batch is not None:
            return batch.publish(channel, message, **publish_kwargs)
        return channel.basic_publish(message, **publish_kwargs)

    def _get_channel(self) -> Channel | None:
        channel = self._channel
        if isinstance(channel, ChannelPromise):
            channel = self._channel = channel()
            self.exchange.revive(channel)
            if self.on_return:
                channel.events['basic_return'].add(self.on_return)
        return channel

    def _set_channel(self, channel: Channel | ChannelPromise | None) -> None:
        self._channel = channel

    channel = property(_get_channel, _set_channel)

    def revive(self, channel: Channel | Connection | ChannelPromise) -> None:
        """Revive the producer after connection loss."""
        if is_connection(channel):
            connection = channel
            self.__connection__ = connection
            channel = ChannelPromise(lambda: connection.default_channel)
        if isinstance(channel, ChannelPromise):
            self._channel = channel
            self.exchange = self.exchange(channel)
        else:
            # Channel already concrete
            channel = maybe_channel(channel)
            self._channel = channel
            if self.on_return:
                self._channel.events['basic_return'].add(self.on_return)
            self.exchange = self.exchange(channel)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        # In case the connection is part of a pool it needs to be
        # replaced in case of an exception
        if self.__connection__ is not None and exc_type is not None:
            if isinstance(self.__connection__, PooledConnection):
                self.__connection__._pool.replace(self.__connection__)

        self.release()

    def release(self) -> None:
        pass

    close = release

    def _prepare(
        self,
        body: object,
        serializer: str | None = None,
        content_type: str | None = None,
        content_encoding: str | None = None,
        compression: str | None = None,
        headers: dict[str, object] | None = None,
    ) -> tuple[object, str | None, str | None]:

        # No content_type? Then we're serializing the data internally.
        if not content_type:
            serializer = serializer or self.serializer
            (content_type, content_encoding,
             body) = dumps(body, serializer=serializer)
        else:
            # If the programmer doesn't want us to serialize,
            # make sure content_encoding is set.
            if isinstance(body, str):
                if not content_encoding:
                    content_encoding = 'utf-8'
                body = body.encode(content_encoding)

            # If they passed in a string, we can't know anything
            # about it. So assume it's binary data.
            elif not content_encoding:
                content_encoding = 'binary'

        if compression:
            assert headers is not None
            body, headers['compression'] = compress(body, compression)

        return body, content_type, content_encoding

    @property
    def connection(self) -> Connection | None:
        try:
            return self.__connection__ or self.channel.connection.client
        except AttributeError:
            return None


class Consumer:
    """Message consumer.

    Arguments:
    ---------
        channel (kombu.Connection, ChannelT): see :attr:`channel`.
        queues (Sequence[kombu.Queue]): see :attr:`queues`.
        no_ack (bool): see :attr:`no_ack`.
        auto_declare (bool): see :attr:`auto_declare`
        callbacks (Sequence[Callable]): see :attr:`callbacks`.
        on_message (Callable): See :attr:`on_message`
        on_decode_error (Callable): see :attr:`on_decode_error`.
        prefetch_count (int): see :attr:`prefetch_count`.
    """

    ContentDisallowed = ContentDisallowed

    #: The connection/channel to use for this consumer.
    channel: Channel

    #: Flag for automatic message acknowledgment.
    #: If enabled the messages are automatically acknowledged by the
    #: broker.  This can increase performance but means that you
    #: have no control of when the message is removed.
    #:
    #: Disabled by default.
    no_ack: bool | None = None

    #: By default all entities will be declared at instantiation, if you
    #: want to handle this manually you can set this to :const:`False`.
    auto_declare = True

    #: List of callbacks called in order when a message is received.
    #:
    #: The signature of the callbacks must take two arguments:
    #: `(body, message)`, which is the decoded message body and
    #: the :class:`~kombu.Message` instance.
    callbacks: list[Callable[[object, Message], object]] | None = None

    #: Optional function called whenever a message is received.
    #:
    #: When defined this function will be called instead of the
    #: :meth:`receive` method, and :attr:`callbacks` will be disabled.
    #:
    #: So this can be used as an alternative to :attr:`callbacks` when
    #: you don't want the body to be automatically decoded.
    #: Note that the message will still be decompressed if the message
    #: has the ``compression`` header set.
    #:
    #: The signature of the callback must take a single argument,
    #: which is the :class:`~kombu.Message` object.
    #:
    #: Also note that the ``message.body`` attribute, which is the raw
    #: contents of the message body, may in some cases be a read-only
    #: :class:`buffer` object.
    on_message: Callable[[Message], object] | None = None

    #: Callback called when a message can't be decoded.
    #:
    #: The signature of the callback must take two arguments: `(message,
    #: exc)`, which is the message that can't be decoded and the exception
    #: that occurred while trying to decode it.
    on_decode_error: Callable[[Message, Exception], object] | None = None

    #: List of accepted content-types.
    #:
    #: An exception will be raised if the consumer receives
    #: a message with an untrusted content type.
    #: By default all content-types are accepted, but not if
    #: :func:`kombu.disable_untrusted_serializers` was called,
    #: in which case only json is allowed.
    accept: set[str] | None = None

    #: Initial prefetch count
    #:
    #: If set, the consumer will set the prefetch_count QoS value at startup.
    #: Can also be changed using :meth:`qos`.
    prefetch_count: int | None = None

    #: Mapping of queues we consume from.
    _queues: dict[str, Queue]

    _tags = count(1)  # global

    def __init__(
        self,
        channel: Channel | Connection,
        queues: Queue | Iterable[Queue] | None = None,
        no_ack: bool | None = None,
        auto_declare: bool | None = None,
        callbacks: list[Callable[[object, Message], object]] | None = None,
        on_decode_error: Callable[[Message, Exception], object] | None = None,
        on_message: Callable[[Message], object] | None = None,
        accept: Iterable[str] | None = None,
        prefetch_count: int | None = None,
        tag_prefix: str | None = None,
    ) -> None:
        self.channel = maybe_channel(channel)
        self.queues = maybe_list(queues or [])
        self.no_ack = self.no_ack if no_ack is None else no_ack
        self.callbacks = (self.callbacks or [] if callbacks is None
                          else callbacks)
        self.on_message = on_message
        self.tag_prefix = tag_prefix
        self._active_tags: dict[str, str] = {}
        self._active_queue_no_ack: dict[str, bool | None] = {}
        if auto_declare is not None:
            self.auto_declare = auto_declare
        if on_decode_error is not None:
            self.on_decode_error = on_decode_error
        self.accept = prepare_accept_content(accept)
        self.prefetch_count = prefetch_count

        if self.channel:
            self.revive(self.channel)

    @property
    def queues(self) -> list[Queue]:
        """The queues to consume from."""
        return list(self._queues.values())

    @queues.setter
    def queues(self, queues: Iterable[Queue]) -> None:
        self._queues = {q.name: q for q in queues}

    def revive(self, channel: Channel | Connection) -> None:
        """Revive consumer after connection loss."""
        previous_no_ack = self._active_queue_no_ack.copy()
        self._active_tags.clear()
        self._active_queue_no_ack.clear()
        channel = self.channel = maybe_channel(channel)
        # modify dict size while iterating over it is not allowed
        for qname, queue in list(self._queues.items()):
            # name may have changed after declare
            self._queues.pop(qname, None)
            queue = self._queues[queue.name] = queue(self.channel)
            queue.revive(channel)

        if self.auto_declare:
            self.declare()

        if self.prefetch_count is not None:
            self.qos(prefetch_count=self.prefetch_count)

        # re-register the AMQP consumers, but only for queues that were
        # actually being consumed from before (not merely registered).
        self._consume_previously_active(previous_no_ack)

    def declare(self) -> None:
        """Declare queues, exchanges and bindings.

        Note:
        ----
            This is done automatically at instantiation
            when :attr:`auto_declare` is set.
        """
        for queue in self._queues.values():
            queue.declare()

    def register_callback(
        self, callback: Callable[[object, Message], object]
    ) -> None:
        """Register a new callback to be called when a message is received.

        Note:
        ----
            The signature of the callback needs to accept two arguments:
            `(body, message)`, which is the decoded message body
            and the :class:`~kombu.Message` instance.
        """
        assert self.callbacks is not None
        self.callbacks.append(callback)

    def __enter__(self) -> Self:
        self.consume()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self.channel and self.channel.connection:
            conn_errors = self.channel.connection.client.connection_errors
            if not isinstance(exc_val, conn_errors):
                try:
                    self.cancel()
                except Exception:
                    pass

    def add_queue(self, queue: Queue) -> Queue:
        """Add a queue to the list of queues to consume from.

        Note:
        ----
            This will not start consuming from the queue,
            for that you will have to call :meth:`consume` after.
        """
        queue = queue(self.channel)
        if self.auto_declare:
            queue.declare()
        self._queues[queue.name] = queue
        return queue

    def consume(self, no_ack: bool | None = None) -> None:
        """Start consuming messages.

        Can be called multiple times, but note that while it
        will consume from new queues added since the last call,
        it will not cancel consuming from removed queues (
        use :meth:`cancel_by_queue`).

        Arguments:
        ---------
            no_ack (bool): See :attr:`no_ack`.
        """
        no_ack = self.no_ack if no_ack is None else no_ack
        self._consume_queues(
            {queue.name: no_ack for queue in self._queues.values()}
        )

    def _consume_previously_active(
        self, active_no_ack: dict[str, bool | None]
    ) -> None:
        """Start consuming only from the given, previously active queues.

        Unlike :meth:`consume`, this will not start consuming from
        queues that were registered (e.g. via :meth:`add_queue`) but
        never actually consumed from, and it restores each queue's
        own effective ``no_ack`` value instead of applying one value
        to every queue.

        Arguments:
        ---------
            active_no_ack (dict): Mapping of queue name to the
                ``no_ack`` value it was consumed with.
        """
        # thin wrapper kept for readability/intent at the revive() call site
        self._consume_queues(active_no_ack)

    def _consume_queues(self, no_ack_by_queue: dict[str, bool | None]) -> None:
        queues = [
            q for q in self._queues.values() if q.name in no_ack_by_queue
        ]
        if not queues:
            return
        H, T = queues[:-1], queues[-1]
        for queue in H:
            self._basic_consume(
                queue, no_ack=no_ack_by_queue[queue.name], nowait=True
            )
        self._basic_consume(
            T, no_ack=no_ack_by_queue[T.name], nowait=False
        )

    def cancel(self) -> None:
        """End all active queue consumers.

        Note:
        ----
            This does not affect already delivered messages, but it does
            mean the server will not send any more messages for this consumer.
        """
        cancel = self.channel.basic_cancel
        for tag in self._active_tags.values():
            cancel(tag)
        self._active_tags.clear()
        self._active_queue_no_ack.clear()

    close = cancel

    def cancel_by_queue(self, queue: Queue | str) -> None:
        """Cancel consumer by queue name."""
        qname = queue.name if isinstance(queue, Queue) else queue
        self._active_queue_no_ack.pop(qname, None)
        try:
            tag = self._active_tags.pop(qname)
        except KeyError:
            pass
        else:
            self.channel.basic_cancel(tag)
        finally:
            self._queues.pop(qname, None)

    def consuming_from(self, queue: Queue | str) -> bool:
        """Return :const:`True` if currently consuming from queue'."""
        name = queue
        if isinstance(queue, Queue):
            name = queue.name
        return name in self._active_tags

    def purge(self) -> int:
        """Purge messages from all queues.

        Warning:
        -------
            This will *delete all ready messages*, there is no undo operation.
        """
        return sum(queue.purge() for queue in self._queues.values())

    def flow(self, active: bool) -> None:
        """Enable/disable flow from peer.

        This is a simple flow-control mechanism that a peer can use
        to avoid overflowing its queues or otherwise finding itself
        receiving more messages than it can process.

        The peer that receives a request to stop sending content
        will finish sending the current content (if any), and then wait
        until flow is reactivated.
        """
        self.channel.flow(active)

    def qos(
        self,
        prefetch_size: int = 0,
        prefetch_count: int = 0,
        apply_global: bool = False,
    ) -> object:
        """Specify quality of service.

        The client can request that messages should be sent in
        advance so that when the client finishes processing a message,
        the following message is already held locally, rather than needing
        to be sent down the channel. Prefetching gives a performance
        improvement.

        The prefetch window is Ignored if the :attr:`no_ack` option is set.

        Arguments:
        ---------
            prefetch_size (int): Specify the prefetch window in octets.
                The server will send a message in advance if it is equal to
                or smaller in size than the available prefetch size (and
                also falls within other prefetch limits). May be set to zero,
                meaning "no specific limit", although other prefetch limits
                may still apply.

            prefetch_count (int): Specify the prefetch window in terms of
                whole messages.

            apply_global (bool): Apply new settings globally on all channels.
        """
        return self.channel.basic_qos(prefetch_size,
                                      prefetch_count,
                                      apply_global)

    def recover(self, requeue: bool = False) -> object:
        """Redeliver unacknowledged messages.

        Asks the broker to redeliver all unacknowledged messages
        on the specified channel.

        Arguments:
        ---------
            requeue (bool): By default the messages will be redelivered
                to the original recipient. With `requeue` set to true, the
                server will attempt to requeue the message, potentially then
                delivering it to an alternative subscriber.
        """
        return self.channel.basic_recover(requeue=requeue)

    def receive(self, body: object, message: Message) -> None:
        """Method called when a message is received.

        This dispatches to the registered :attr:`callbacks`.

        Arguments:
        ---------
            body (Any): The decoded message body.
            message (~kombu.Message): The message instance.

        Raises
        ------
            NotImplementedError: If no consumer callbacks have been
                registered.
        """
        callbacks = self.callbacks
        if not callbacks:
            raise NotImplementedError('Consumer does not have any callbacks')
        [callback(body, message) for callback in callbacks]

    def _basic_consume(
        self,
        queue: Queue,
        consumer_tag: str | None = None,
        no_ack: bool | None = no_ack,
        nowait: bool = True,
    ) -> str:
        tag = self._active_tags.get(queue.name)
        if tag is None:
            no_ack = queue.no_ack if no_ack is None else no_ack
            tag = self._add_tag(queue, consumer_tag)
            self._active_queue_no_ack[queue.name] = no_ack
            queue.consume(tag, self._receive_callback,
                          no_ack=no_ack, nowait=nowait)
        return tag

    def _add_tag(self, queue: Queue, consumer_tag: str | None = None) -> str:
        tag = consumer_tag or '{}{}'.format(
            self.tag_prefix, next(self._tags))
        self._active_tags[queue.name] = tag
        return tag

    def _receive_callback(self, message: Message) -> object:
        accept = self.accept
        on_m, channel, decoded = self.on_message, self.channel, None
        try:
            m2p = getattr(channel, 'message_to_python', None)
            if m2p:
                message = m2p(message)
            if accept is not None:
                message.accept = accept
            if message.errors:
                return message._reraise_error(self.on_decode_error)
            decoded = None if on_m else message.decode()
        except Exception as exc:
            if not self.on_decode_error:
                raise
            self.on_decode_error(message, exc)
        else:
            if on_m:
                return on_m(message)
            self.receive(decoded, message)
        return None

    def __repr__(self) -> str:
        return f'<{type(self).__name__}: {self.queues}>'

    @property
    def connection(self) -> Connection | None:
        try:
            return self.channel.connection.client
        except AttributeError:
            return None
