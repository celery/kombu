from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
from pathlib import PurePosixPath, PureWindowsPath
from queue import Empty
from typing import Generator
from unittest.mock import call, mock_open, patch

import pytest

import t.skip
from kombu import Connection, Consumer, Exchange, Producer, Queue
from kombu.exceptions import ChannelError
from kombu.transport.filesystem import Channel as FilesystemChannel
from kombu.transport.virtual import Channel
from kombu.utils.json import dumps


class WithJanitorMixin:
    def _remove_temporary_folders(self):
        for path in (self.data_folder_in, self.data_folder_out, self.control_folder):
            try:
                shutil.rmtree(path)
            except OSError:
                pass


@contextlib.contextmanager
def managed_consumer(channel, queues=None, *args, **kwargs) -> Generator[Consumer]:
    consumer = Consumer(channel, queues, *args, **kwargs)
    try:
        yield consumer
    finally:
        for q in consumer.queues:
            q: Queue
            with contextlib.suppress(Exception):
                q(consumer.channel).delete()


@t.skip.if_win32
class test_FilesystemTransport(WithJanitorMixin):

    def setup_method(self):
        self.channels: set[Channel] = set()
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip('filesystem transport: cannot create tempfiles')
        self.c = Connection(transport='filesystem',
                            transport_options={
                                'data_folder_in': self.data_folder_in,
                                'data_folder_out': self.data_folder_out,
                                'control_folder': self.control_folder,
                            })
        self.channels.add(self.c.default_channel)
        self.p = Connection(transport='filesystem',
                            transport_options={
                                'data_folder_in': self.data_folder_out,
                                'data_folder_out': self.data_folder_in,
                                'control_folder': self.control_folder,
                            })
        self.channels.add(self.p.default_channel)
        self.e_name = 'test_transport_filesystem'
        self.e = Exchange(self.e_name)
        self.q = Queue('test_transport_filesystem',
                       exchange=self.e,
                       routing_key='test_transport_filesystem')
        self.q2 = Queue('test_transport_filesystem2',
                        exchange=self.e,
                        routing_key='test_transport_filesystem2')

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in self.channels:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

        self._remove_temporary_folders()

    def _add_channel(self, channel) -> Channel:
        self.channels.add(channel)
        return channel

    def _prepare_bind(self, channel: Channel, queue: Queue) -> tuple:
        # create exchange_queue_t tuple (see transport/filesystem.py)
        bind: tuple = channel.typeof(self.e_name).prepare_bind(queue.name, self.e_name, queue.routing_key, None)
        return tuple(map(lambda v: v or '', bind))

    def test_produce_consume_noack(self):
        consumer_channel = self._add_channel(self.c.channel())
        producer = Producer(self._add_channel(self.p.channel()), self.e)
        with managed_consumer(consumer_channel, self.q,
                              no_ack=True) as consumer:
            for i in range(10):
                producer.publish({'foo': i},
                                 routing_key='test_transport_filesystem')

            _received = []

            def callback(message_data, message):
                _received.append(message)

            consumer.register_callback(callback)
            consumer.consume()

            while 1:
                if len(_received) == 10:
                    break
                self.c.drain_events()

            assert len(_received) == 10

    def test_produce_consume(self):
        producer_channel = self._add_channel(self.p.channel())
        consumer_channel = self._add_channel(self.c.channel())
        producer = Producer(producer_channel, self.e)
        with (
            managed_consumer(consumer_channel, self.q) as consumer1,
            managed_consumer(consumer_channel, self.q2) as consumer2,
        ):
            self.q2(consumer_channel).declare()

            for i in range(10):
                producer.publish({'foo': i},
                                 routing_key='test_transport_filesystem')
            for i in range(10):
                producer.publish({'foo': i},
                                 routing_key='test_transport_filesystem2')

            _received1 = []
            _received2 = []

            def callback1(message_data, message):
                _received1.append(message)
                message.ack()

            def callback2(message_data, message):
                _received2.append(message)
                message.ack()

            consumer1.register_callback(callback1)
            consumer2.register_callback(callback2)

            consumer1.consume()
            consumer2.consume()

            while 1:
                if len(_received1) + len(_received2) == 20:
                    break
                self.c.drain_events()

            assert len(_received1) + len(_received2) == 20

            # compression
            producer.publish({'compressed': True},
                             routing_key='test_transport_filesystem',
                             compression='zlib')
            m = self.q(consumer_channel).get()
            assert m.payload == {'compressed': True}

            # queue.delete
            for i in range(10):
                producer.publish({'foo': i},
                                 routing_key='test_transport_filesystem')
            assert self.q(consumer_channel).get()

            # assert q and q2 are in consumer_channel's table
            consumer_channel_table: list[tuple] = consumer_channel.get_table(self.e_name)
            assert len(consumer_channel_table) == 2
            assert self._prepare_bind(consumer_channel, self.q) in consumer_channel_table
            assert self._prepare_bind(consumer_channel, self.q2) in consumer_channel_table

            self.q(consumer_channel).delete()

            # assert only q2 is in consumer_channel's table after .delete()
            consumer_channel_table2: list[tuple] = consumer_channel.get_table(self.e_name)
            assert len(consumer_channel_table2) == 1
            assert self._prepare_bind(consumer_channel, self.q) not in consumer_channel_table2
            assert self._prepare_bind(consumer_channel, self.q2) in consumer_channel_table2

            self.q(consumer_channel).declare()
            assert self.q(consumer_channel).get() is None

            # queue.purge
            for i in range(10):
                producer.publish({'foo': i},
                                 routing_key='test_transport_filesystem2')
            assert self.q2(consumer_channel).get()
            self.q2(consumer_channel).purge()
            assert self.q2(consumer_channel).get() is None

    def test_dotted_queue_name_not_matched_by_suffix(self):
        producer_channel = self._add_channel(self.p.channel())
        consumer_channel = self._add_channel(self.c.channel())
        producer = Producer(producer_channel, self.e)
        # 'b' is a dotted suffix of 'a.b', the two must not share messages
        dotted = Queue('a.b', exchange=self.e, routing_key='a.b')
        suffix = Queue('b', exchange=self.e, routing_key='b')
        with (
            managed_consumer(consumer_channel, dotted),
            managed_consumer(consumer_channel, suffix),
        ):
            dotted(consumer_channel).declare()
            suffix(consumer_channel).declare()

            producer.publish({'foo': 1}, routing_key='a.b')

            assert suffix(consumer_channel).queue_declare(
                passive=True).message_count == 0
            assert suffix(consumer_channel).get() is None

            # purging 'b' must leave the message routed to 'a.b' in place
            suffix(consumer_channel).purge()
            assert dotted(consumer_channel).get()

    def test_store_processed_creates_missing_processed_folder(self):
        processed_folder = os.path.join(self.data_folder_in, 'processed')
        channel = self._add_channel(Connection(
            transport='filesystem',
            transport_options={
                'data_folder_in': self.data_folder_in,
                'data_folder_out': self.data_folder_in,
                'control_folder': self.control_folder,
                'store_processed': True,
                'processed_folder': processed_folder,
            }).channel())
        channel._put('q', {'n': 1})
        channel._put('q', {'n': 2})

        assert {channel._get('q')['n'], channel._get('q')['n']} == {1, 2}
        assert os.path.isdir(processed_folder)
        assert len(os.listdir(processed_folder)) == 2

    def test_store_processed_folder_is_a_file_raises_channel_error(self):
        processed_file = os.path.join(self.data_folder_in, 'processed')
        with open(processed_file, 'w'):
            pass
        channel = self._add_channel(Connection(
            transport='filesystem',
            transport_options={
                'data_folder_in': self.data_folder_in,
                'data_folder_out': self.data_folder_in,
                'control_folder': self.control_folder,
                'store_processed': True,
                'processed_folder': processed_file,
            }).channel())
        channel._put('q', {'n': 1})

        with pytest.raises(ChannelError):
            channel._get('q')


@t.skip.if_win32
class test_FilesystemFanout(WithJanitorMixin):
    def setup_method(self):
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")

        self.consumer_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_in,
                "data_folder_out": self.data_folder_out,
                "control_folder": self.control_folder,
            },
        )
        self.consume_channel = self.consumer_connection.channel()
        self.produce_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_out,
                "data_folder_out": self.data_folder_in,
                "control_folder": self.control_folder,
            },
        )
        self.producer_channel = self.produce_connection.channel()
        self.exchange = Exchange("filesystem_exchange_fanout", type="fanout")
        self.q1 = Queue("queue1", exchange=self.exchange)
        self.q2 = Queue("queue2", exchange=self.exchange)

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in [self.producer_channel, self.consumer_connection]:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

        self._remove_temporary_folders()

    def test_produce_consume(self):

        producer = Producer(self.producer_channel, self.exchange)
        consumer1 = Consumer(self.consume_channel, self.q1)
        consumer2 = Consumer(self.consume_channel, self.q2)
        self.q2(self.consume_channel).declare()

        for i in range(10):
            producer.publish({"foo": i})

        _received1 = []
        _received2 = []

        def callback1(message_data, message):
            _received1.append(message)
            message.ack()

        def callback2(message_data, message):
            _received2.append(message)
            message.ack()

        consumer1.register_callback(callback1)
        consumer2.register_callback(callback2)

        consumer1.consume()
        consumer2.consume()

        while 1:
            try:
                self.consume_channel.drain_events()
            except Empty:
                break

        assert len(_received1) + len(_received2) == 20

        # queue.delete
        for i in range(10):
            producer.publish({"foo": i})
        assert self.q1(self.consume_channel).get()
        self.q1(self.consume_channel).delete()
        self.q1(self.consume_channel).declare()
        assert self.q1(self.consume_channel).get() is None

        # queue.purge
        assert self.q2(self.consume_channel).get()
        self.q2(self.consume_channel).purge()
        assert self.q2(self.consume_channel).get() is None

    def test_queue_unbind_updates_exchange_file(self):
        # broker state is shared between channels, so use unique names
        exchange = Exchange("unbind_exchange_fanout", type="fanout")
        q1 = Queue("unbind_queue1", exchange=exchange)
        q2 = Queue("unbind_queue2", exchange=exchange)
        q1(self.consume_channel).declare()
        q2(self.consume_channel).declare()
        q1(self.consume_channel).unbind_from(exchange)

        assert [q.queue for q in
                self.producer_channel.get_table(exchange.name)
                ] == ["unbind_queue2"]
        Producer(self.producer_channel, exchange).publish({"foo": 1})
        assert q1(self.consume_channel).get() is None
        assert q2(self.consume_channel).get()

    @pytest.mark.parametrize("exchange_type,key", [
        ("direct", "k"), ("topic", "a.*"),
    ])
    def test_queue_unbind_direct_and_topic(self, exchange_type, key):
        exchange = Exchange(f"unbind_exchange_{exchange_type}",
                            type=exchange_type)
        q = Queue(f"unbind_queue_{exchange_type}", exchange=exchange,
                  routing_key=key)
        q(self.consume_channel).declare()
        assert len(self.producer_channel.get_table(exchange.name)) == 1
        q(self.consume_channel).unbind_from(exchange, routing_key=key)
        assert self.producer_channel.get_table(exchange.name) == []
        # unbinding again is a no-op
        q(self.consume_channel).unbind_from(exchange, routing_key=key)
        assert self.producer_channel.get_table(exchange.name) == []

    def test_queue_unbind_default_exchange(self):
        self.consume_channel.exchange_declare("amq.direct", "direct")
        self.consume_channel.queue_bind("unbind_default_q", routing_key="k")
        self.consume_channel.queue_unbind("unbind_default_q", routing_key="k")
        assert not [q for q in self.producer_channel.get_table("amq.direct")
                    if q.queue == "unbind_default_q"]

    def test_queue_unbind_topic_unknown_to_this_process(self):
        exchange = Exchange("unbind_exchange_topic_x", type="topic")
        q = Queue("unbind_queue_topic_x", exchange=exchange,
                  routing_key="a.*")
        q(self.consume_channel).declare()
        self.consume_channel.state.exchanges.pop(exchange.name)
        self.consume_channel.queue_unbind(
            q.name, exchange.name, routing_key="a.*")
        assert self.producer_channel.get_table(exchange.name) == []

    def test_queue_unbind_trims_in_memory_table(self):
        exchange = Exchange("unbind_table_ex", type="direct")
        q = Queue("unbind_table_q", exchange=exchange, routing_key="k")
        q(self.consume_channel).declare()
        table = self.consume_channel.state.exchanges[exchange.name]['table']
        assert any(m[2] == q.name for m in table)
        self.consume_channel.queue_unbind(q.name, exchange.name, "k")
        assert not any(m[2] == q.name for m in table)

    def test_queue_unbind_trims_in_memory_table_none_routing_key(self):
        self.consume_channel.exchange_declare("unbind_none_ex", "direct")
        self.consume_channel.queue_bind("unbind_none_q", "unbind_none_ex", None)
        table = self.consume_channel.state.exchanges["unbind_none_ex"]["table"]
        assert any(m[2] == "unbind_none_q" for m in table)
        self.consume_channel.queue_unbind(
            "unbind_none_q", "unbind_none_ex", None)
        assert not any(m[2] == "unbind_none_q" for m in table)
        assert self.producer_channel.get_table("unbind_none_ex") == []

    def test_queue_unbind_without_exchange_file(self):
        self.consume_channel.queue_unbind("q", "unbind_never_bound", "rk")

    def test_queue_unbind_empty_exchange_file(self):
        path = self.consume_channel._exchange_file("unbind_empty_ex")
        path.write_bytes(b"")
        self.consume_channel.queue_unbind("q", "unbind_empty_ex", "rk")
        assert path.read_bytes() == b""


@t.skip.if_win32
class test_FilesystemLock(WithJanitorMixin):
    def setup_method(self):
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")

        self.consumer_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_in,
                "data_folder_out": self.data_folder_out,
                "control_folder": self.control_folder,
            },
        )
        self.consume_channel = self.consumer_connection.channel()
        self.produce_connection = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_out,
                "data_folder_out": self.data_folder_in,
                "control_folder": self.control_folder,
            },
        )
        self.producer_channel = self.produce_connection.channel()
        self.exchange = Exchange("filesystem_exchange_lock", type="fanout")
        self.q = Queue("queue1", exchange=self.exchange)

    def teardown_method(self):
        # make sure we don't attempt to restore messages at shutdown.
        for channel in [self.producer_channel, self.consumer_connection]:
            try:
                channel._qos._dirty.clear()
            except AttributeError:
                pass
            try:
                channel._qos._delivered.clear()
            except AttributeError:
                pass

        self._remove_temporary_folders()

    def test_lock_during_process(self):
        pytest.importorskip('fcntl')
        from fcntl import LOCK_EX, LOCK_SH

        producer = Producer(self.producer_channel, self.exchange)

        with patch("kombu.transport.filesystem.lock") as lock_m, patch(
            "kombu.transport.filesystem.unlock"
        ) as unlock_m:
            Consumer(self.consume_channel, self.q)
            assert unlock_m.call_count == 1
            lock_m.assert_called_once_with(unlock_m.call_args[0][0], LOCK_EX)

        self.q(self.consume_channel).declare()
        with patch("kombu.transport.filesystem.lock") as lock_m, patch(
            "kombu.transport.filesystem.unlock"
        ) as unlock_m:
            producer.publish({"foo": 1})
            assert unlock_m.call_count == 2
            assert lock_m.call_count == 2
            exchange_file_obj = unlock_m.call_args_list[0][0][0]
            msg_file_obj = unlock_m.call_args_list[1][0][0]
            assert lock_m.call_args_list == [call(exchange_file_obj, LOCK_SH),
                                             call(msg_file_obj, LOCK_EX)]


@t.skip.if_win32
class test_FilesystemExchangeNameSanitization(WithJanitorMixin):
    # An exchange name is used to build a filename under control_folder; a
    # name containing path separators or ".." must not escape that folder.

    def setup_method(self):
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")
        self.conn = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_in,
                "data_folder_out": self.data_folder_out,
                "control_folder": self.control_folder,
            },
        )
        self.channel = self.conn.default_channel

    def teardown_method(self):
        self._remove_temporary_folders()

    def test_legitimate_dotted_exchange_name_allowed(self):
        # ordinary exchange names contain dots but no separators
        self.channel._queue_bind("reply.celery.pidbox", "rk", "", "q")
        assert ("rk", "", "q") in self.channel.get_table("reply.celery.pidbox")

    @pytest.mark.parametrize("exchange", [
        "../../tmp/evil", "../escape", "/etc/passwd", "sub/child",
        ".", "..", "./.", "./reply.celery.pidbox",
        # Windows-shaped payloads.  The guard is not OS-conditional, so
        # these are rejected here too rather than only on Windows.
        "D:evil", "C:evil", "sub\\child", "..\\..\\evil", "CON", "NUL",
    ])
    def test_invalid_exchange_name_rejected_on_bind(self, exchange):
        with pytest.raises(ChannelError):
            self.channel._queue_bind(exchange, "rk", "", "q")

    @pytest.mark.parametrize("exchange", [
        "../../etc/passwd", "/etc/passwd", "./reply.celery.pidbox",
        "D:evil", "C:evil", "CON",
    ])
    def test_invalid_exchange_name_rejected_on_get_table(self, exchange):
        with pytest.raises(ChannelError):
            self.channel.get_table(exchange)

    def test_no_file_created_outside_control_folder(self):
        target = os.path.join(
            os.path.dirname(self.control_folder), "escaped.exchange")
        with pytest.raises(ChannelError):
            self.channel._queue_bind("../escaped", "rk", "", "q")
        assert not os.path.exists(target)

    def test_relative_name_cannot_alias_another_exchange(self):
        # a legit exchange and a "./"-prefixed variant must not normalise to
        # the same file (which would let one poison the other's table)
        self.channel._queue_bind("reply.celery.pidbox", "rk", "", "q")
        with pytest.raises(ChannelError):
            self.channel._queue_bind("./reply.celery.pidbox", "evil", "", "q")
        assert self.channel.get_table("reply.celery.pidbox") == [("rk", "", "q")]


class test_exchange_file_name_guard:
    """Name validation alone, with no filesystem and no locking.

    Deliberately *not* skipped on win32, and parametrized over both path
    flavours, so the Windows behaviour of the guard is executed by the
    suite on a POSIX runner instead of being reasoned about.
    """

    def _exchange_file(self, exchange, folder):
        class _Channel(FilesystemChannel):
            # the real guard, with control_folder pinned to the flavour
            # under test and no connection or filesystem behind it
            def __init__(self):
                pass

            @property
            def control_folder(self):
                return folder

        return _Channel()._exchange_file(exchange)

    @pytest.mark.parametrize("folder", [
        PureWindowsPath(r"C:\app\control"), PurePosixPath("/app/control"),
    ], ids=["windows", "posix"])
    @pytest.mark.parametrize("exchange", [
        # traversal and separators
        "..", ".", "...", "./x", "../escape", "a/../b",
        "/etc/passwd", "sub/child", "sub\\child", "..\\..\\evil",
        # Windows drive-relative names: neither contains a separator, and
        # pathlib drops the control folder for the non-anchor drive while
        # the anchor drive silently aliases another exchange.
        "D:evil", "C:evil", "d:evil",
        # UNC prefix
        "\\\\server\\share\\x",
        # device names, which a suffix does not disarm
        "CON", "NUL", "COM1", "LPT1", "con.foo",
        # characters with no business in a filename
        "a b", "a\x00b", "~/x",
        # not a name at all
        None, 42,
    ])
    def test_rejected(self, exchange, folder):
        with pytest.raises(ChannelError):
            self._exchange_file(exchange, folder)

    @pytest.mark.parametrize("folder", [
        PureWindowsPath(r"C:\app\control"), PurePosixPath("/app/control"),
    ], ids=["windows", "posix"])
    def test_default_exchange_name_still_allowed(self, folder):
        # "" is the AMQP default exchange.  virtual.Channel.queue_bind()
        # rewrites it to "amq.direct", but get_table() and
        # exchange_delete() pass it through, so rejecting it here would
        # break the default exchange rather than close a hole: it yields a
        # plain ".exchange" file inside the control folder.
        file = self._exchange_file("", folder)
        assert file.name == ".exchange"
        assert file.parent == folder

    @pytest.mark.parametrize("folder", [
        PureWindowsPath(r"C:\app\control"), PurePosixPath("/app/control"),
    ], ids=["windows", "posix"])
    @pytest.mark.parametrize("exchange", [
        "good.name", "reply.celery.pidbox", "celeryev", "tasks",
        "my-exchange", "my_exchange", "X2", "a.b.c.d",
    ])
    def test_accepted(self, exchange, folder):
        file = self._exchange_file(exchange, folder)
        assert file.name == f"{exchange}.exchange"
        assert file.parent == folder

    def test_drive_relative_name_cannot_alias_another_exchange(self):
        # "C:evil" would resolve to the same file as "evil" on Windows
        folder = PureWindowsPath(r"C:\app\control")
        assert folder / "C:evil.exchange" == folder / "evil.exchange"
        with pytest.raises(ChannelError):
            self._exchange_file("C:evil", folder)

    def test_drive_relative_name_escapes_when_drive_differs(self):
        # the same name on a control folder hosted elsewhere leaves it
        folder = PureWindowsPath(r"C:\app\control")
        assert (folder / "D:evil.exchange").parent != folder
        with pytest.raises(ChannelError):
            self._exchange_file("D:evil", folder)

    # every name Microsoft documents as reserved, including the superscript
    # COM#/LPT# spellings and the two console devices, in the casings and
    # suffixed forms Windows still resolves to the device
    @pytest.mark.parametrize("name", (
        ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
        + [f"COM{c}" for c in "123456789\xb9\xb2\xb3"]
        + [f"LPT{c}" for c in "123456789\xb9\xb2\xb3"]
    ))
    @pytest.mark.parametrize("shape", ["{}", "{}.exchange", "{}.", "{}.txt"])
    def test_windows_device_names_rejected(self, name, shape):
        folder = PureWindowsPath(r"C:\app\control")
        for spelling in (name, name.lower(), name.capitalize()):
            with pytest.raises(ChannelError):
                self._exchange_file(shape.format(spelling), folder)


@t.skip.if_win32
class test_FilesystemOpenErrors(WithJanitorMixin):
    # A failure to open the message or exchange file must surface as that
    # error, not as an UnboundLocalError from the cleanup in ``finally``.

    def setup_method(self):
        try:
            self.data_folder_in = tempfile.mkdtemp()
            self.data_folder_out = tempfile.mkdtemp()
            self.control_folder = tempfile.mkdtemp()
        except Exception:
            pytest.skip("filesystem transport: cannot create tempfiles")
        self.conn = Connection(
            transport="filesystem",
            transport_options={
                "data_folder_in": self.data_folder_in,
                "data_folder_out": self.data_folder_out,
                "control_folder": self.control_folder,
            },
        )
        self.channel = self.conn.default_channel

    def teardown_method(self):
        self.conn.close()
        self._remove_temporary_folders()

    def test_put_raises_channel_error_when_file_cannot_be_opened(self):
        shutil.rmtree(self.data_folder_out)
        with pytest.raises(ChannelError) as excinfo:
            self.channel._put("q", {"body": "x"})
        assert isinstance(excinfo.value.__cause__, FileNotFoundError)

    def test_queue_bind_raises_channel_error_when_file_cannot_be_opened(self):
        # A directory where the exchange file should be makes open() fail.
        self.channel._exchange_file("ex").mkdir()
        with pytest.raises(ChannelError) as excinfo:
            self.channel._queue_bind("ex", "rk", "", "q")
        assert isinstance(excinfo.value.__cause__, IsADirectoryError)

    def test_queue_unbind_raises_channel_error_when_file_cannot_be_opened(
            self):
        self.channel._exchange_file("ex").write_bytes(b"[]")
        with patch("pathlib.Path.open", side_effect=PermissionError):
            with pytest.raises(ChannelError) as excinfo:
                self.channel.queue_unbind("q", "ex", "rk")
        assert isinstance(excinfo.value.__cause__, PermissionError)

    def test_queue_unbind_raises_channel_error_when_read_fails(self):
        self.channel._exchange_file("ex").write_bytes(b"[]")
        with patch("kombu.transport.filesystem.bytes_to_str",
                   side_effect=OSError("read failed")):
            with pytest.raises(ChannelError) as excinfo:
                self.channel.queue_unbind("q", "ex", "rk")
        assert isinstance(excinfo.value.__cause__, OSError)

    def test_get_closes_file_when_read_fails(self):
        path = os.path.join(self.data_folder_in, "1_x.q.msg")
        with open(path, "w") as f:
            f.write(dumps({"body": "x"}))
        broken = mock_open()
        broken.return_value.read.side_effect = OSError("read failed")
        with (
            patch("tempfile.gettempdir", return_value=self.data_folder_out),
            patch("builtins.open", broken),
        ):
            with pytest.raises(ChannelError) as excinfo:
                self.channel._get("q")
        assert isinstance(excinfo.value.__cause__, OSError)
        broken.return_value.__exit__.assert_called_once()
