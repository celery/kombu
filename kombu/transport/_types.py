"""Structural types shared by AMQP and virtual transports.

Command results are deliberately opaque: AMQP channels can return promises or
broker replies where virtual channels return None. Prepared messages likewise
have transport-specific representations (AMQP objects, dictionaries or tuples).
"""

from __future__ import annotations

from typing import (TYPE_CHECKING, Any, Callable, Literal, Mapping, Protocol,
                    overload)

if TYPE_CHECKING:
    from kombu.connection import Connection
    from kombu.message import Message


class _ChannelConnection(Protocol):
    @property
    def client(self) -> Connection: ...


class Channel(Protocol):
    """Channel operations used by declarations, producers and consumers."""

    @property
    def connection(self) -> _ChannelConnection: ...

    @property
    def events(self) -> Mapping[str, set[Callable[..., object]]]: ...

    def flow(self, active: bool = True) -> object: ...

    def basic_qos(
        self,
        prefetch_size: int = 0,
        prefetch_count: int = 0,
        apply_global: bool = False,
    ) -> object: ...

    def basic_recover(self, requeue: bool = False) -> object: ...

    def close(self) -> object: ...

    @property
    def channel_id(self) -> int | str: ...

    def exchange_declare(
        self,
        exchange: str,
        type: str,
        durable: bool = False,
        auto_delete: bool = False,
        arguments: dict[str, object] | None = None,
        nowait: bool = False,
        passive: bool = False,
    ) -> None: ...

    def exchange_bind(
        self,
        destination: str,
        source: str | None = '',
        routing_key: str = '',
        nowait: bool = False,
        arguments: dict[str, object] | None = None,
    ) -> object: ...

    def exchange_unbind(
        self,
        destination: str,
        source: str | None = '',
        routing_key: str = '',
        nowait: bool = False,
        arguments: dict[str, object] | None = None,
    ) -> object: ...

    def exchange_delete(
        self,
        exchange: str,
        if_unused: bool = False,
        nowait: bool = False,
    ) -> object: ...

    # Each transport accepts different message options (and some expose extra
    # constructor arguments), so only the opaque result is shared here.
    @property
    def prepare_message(self) -> Callable[..., object]: ...

    def basic_publish(
        self,
        message: object,
        /,
        exchange: str,
        routing_key: str | None,
        mandatory: bool = False,
        immediate: bool = False,
        timeout: float | None = None,
        confirm_timeout: float | None = None,
    ) -> object: ...

    def prepare_queue_arguments(
        self,
        arguments: dict[str, object],
        **kwargs: float | None,
    ) -> Mapping[str, object] | Mapping[bytes, object]: ...

    def queue_declare(
        self,
        queue: str,
        passive: bool = False,
        durable: bool = False,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Mapping[str, object] | Mapping[bytes, object] | None = None,
        nowait: bool = False,
    ) -> tuple[str, int, int] | None: ...

    def queue_bind(
        self,
        queue: str,
        exchange: str | None = '',
        routing_key: str = '',
        arguments: dict[str, object] | None = None,
        nowait: bool = False,
    ) -> object: ...

    def queue_unbind(
        self,
        queue: str,
        exchange: str,
        routing_key: str = '',
        arguments: dict[str, object] | None = None,
        nowait: bool = False,
    ) -> object: ...

    # Raw messages from third-party AMQP clients are untyped. Queue.get converts
    # them to kombu.message.Message using the optional message_to_python hook.
    def basic_get(self, queue: str, no_ack: bool = False) -> Any: ...

    @overload
    def queue_purge(
        self, queue: str, nowait: Literal[False] = False
    ) -> int | None: ...

    @overload
    def queue_purge(self, queue: str, nowait: bool) -> object: ...

    def basic_consume(
        self,
        queue: str,
        no_ack: bool,
        callback: Callable[[Message], object] | None,
        consumer_tag: str,
        nowait: bool = False,
        arguments: dict[str, object] | None = None,
        on_cancel: Callable[[str], None] | None = None,
    ) -> str | None: ...

    def basic_cancel(self, consumer_tag: str) -> object: ...

    def queue_delete(
        self,
        queue: str,
        if_unused: bool = False,
        if_empty: bool = False,
        nowait: bool = False,
    ) -> object: ...
