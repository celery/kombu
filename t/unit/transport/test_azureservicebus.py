from __future__ import annotations

import base64
import json
import pickle
import random
import threading
from collections import namedtuple
from queue import Empty
from unittest.mock import MagicMock, patch

import pytest

from kombu import Connection, Exchange, Queue, messaging

pytest.importorskip("azure.servicebus")
import azure.core.exceptions  # noqa
import azure.servicebus.exceptions  # noqa
from azure.servicebus import ServiceBusMessage, ServiceBusReceiveMode  # noqa

try:
    from azure.identity import (DefaultAzureCredential,
                                ManagedIdentityCredential)
except ImportError:
    DefaultAzureCredential = None
    ManagedIdentityCredential = None

from kombu.transport import azureservicebus  # noqa


class ASBQueue:
    def __init__(self, kwargs):
        self.options = kwargs
        self.items = []
        self.waiting_ack = []
        self.send_calls = []
        self.recv_calls = []

    def get_receiver(self, kwargs):
        receive_mode = kwargs.get("receive_mode", ServiceBusReceiveMode.PEEK_LOCK)

        class Receiver:
            def close(self):
                pass

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                self.close()
                return False

            def receive_messages(_self, **kwargs2):
                max_message_count = kwargs2.get("max_message_count", 1)
                result = []
                if self.items:
                    while self.items or len(result) > max_message_count:
                        item = self.items.pop(0)
                        if receive_mode is ServiceBusReceiveMode.PEEK_LOCK:
                            self.waiting_ack.append(item)
                        result.append(item)

                self.recv_calls.append(
                    {
                        "receiver_options": kwargs,
                        "receive_messages_options": kwargs2,
                        "messages": result,
                    }
                )
                return result

        return Receiver()

    def get_sender(self):
        class Sender:
            def close(self):
                pass

            def send_messages(_self, msg):
                self.send_calls.append(msg)
                self.items.append(msg)

        return Sender()


class ASBMock:
    def __init__(self):
        self.queues = {}

    def get_queue_receiver(self, queue_name, **kwargs):
        return self.queues[queue_name].get_receiver(kwargs)

    def get_queue_sender(self, queue_name, **kwargs):
        return self.queues[queue_name].get_sender()


class ASBMgmtMock:
    def __init__(self, queues):
        self.queues = queues

    def create_queue(self, queue_name, **kwargs):
        if queue_name in self.queues:
            raise azure.core.exceptions.ResourceExistsError()
        self.queues[queue_name] = ASBQueue(kwargs)

    def delete_queue(self, queue_name):
        self.queues.pop(queue_name, None)

    def get_queue_runtime_properties(self, queue_name):
        count = len(self.queues[queue_name].items)
        mock = MagicMock()
        mock.total_message_count = count
        return mock


URL_NOCREDS = "azureservicebus://"
URL_CREDS_SAS = "azureservicebus://policyname:ke/y@hostname"
URL_CREDS_SAS_FQ = "azureservicebus://policyname:ke/y@hostname.servicebus.windows.net"
URL_CREDS_DA = "azureservicebus://DefaultAzureCredential@hostname"
URL_CREDS_DA_FQ = (
    "azureservicebus://DefaultAzureCredential@hostname.servicebus.windows.net"
)
URL_CREDS_MI = "azureservicebus://ManagedIdentityCredential@hostname"
URL_CREDS_MI_FQ = (
    "azureservicebus://ManagedIdentityCredential@hostname.servicebus.windows.net"
)


def test_queue_service_nocredentials():
    conn = Connection(URL_NOCREDS, transport=azureservicebus.Transport)
    with pytest.raises(ValueError, match="Need a URI like"):
        conn.channel()


def test_queue_service_sas():
    # Test getting queue service without credentials
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    with patch("kombu.transport.azureservicebus.ServiceBusClient") as m:
        channel = conn.channel()

        # Check the SAS token "ke/y" has been parsed from the url correctly
        assert channel._sas_key == "ke/y"

        m.from_connection_string.return_value = "test"

        # Remove queue service to get from service bus again
        channel._queue_service = None
        assert channel.queue_service == "test"
        assert m.from_connection_string.call_count == 1

        # Ensure that queue_service is cached
        assert channel.queue_service == "test"
        assert m.from_connection_string.call_count == 1
        assert channel._namespace == "hostname.servicebus.windows.net"


@pytest.mark.parametrize("key", ["ke/y+z=", "ke%2Fy%2Bz%3D", "ke%2fy+z%3d"])
def test_queue_service_sas_url_escaped(key):
    conn = Connection(
        f"azureservicebus://policyname:{key}@hostname",
        transport=azureservicebus.Transport,
    )
    with patch("kombu.transport.azureservicebus.ServiceBusClient") as client:
        channel = conn.channel()
        assert channel._sas_key == "ke/y+z="
        _ = channel.queue_service
        connection_string = client.from_connection_string.call_args.args[0]
        assert "SharedAccessKey=ke/y+z=" in connection_string
        assert "ke%" not in connection_string


def test_queue_service_da():
    conn = Connection(URL_CREDS_DA, transport=azureservicebus.Transport)
    channel = conn.channel()

    # Check the DefaultAzureCredential has been parsed from the url correctly
    # and the credential is a ManagedIdentityCredential
    assert isinstance(channel._credential, DefaultAzureCredential)
    assert channel._namespace == "hostname.servicebus.windows.net"


def test_queue_service_mi():
    conn = Connection(URL_CREDS_MI, transport=azureservicebus.Transport)
    channel = conn.channel()

    # Check the ManagedIdentityCredential has been parsed from the url
    # correctly and the credential is a ManagedIdentityCredential
    assert isinstance(channel._credential, ManagedIdentityCredential)
    assert channel._namespace == "hostname.servicebus.windows.net"


def test_conninfo():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()
    assert channel.conninfo is conn


def test_transport_type():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()
    assert not channel.transport_options


def test_default_wait_timeout_seconds():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()

    assert (
        channel.wait_time_seconds == azureservicebus.Channel.default_wait_time_seconds
    )


def test_custom_wait_timeout_seconds():
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"wait_time_seconds": 10},
    )
    channel = conn.channel()

    assert channel.wait_time_seconds == 10


def test_default_peek_lock_seconds():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()

    assert (
        channel.peek_lock_seconds == azureservicebus.Channel.default_peek_lock_seconds
    )


def test_custom_peek_lock_seconds():
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"peek_lock_seconds": 65},
    )
    channel = conn.channel()

    assert channel.peek_lock_seconds == 65


def test_invalid_peek_lock_seconds():
    # Max is 300
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"peek_lock_seconds": 900},
    )
    channel = conn.channel()

    assert channel.peek_lock_seconds == 300


@pytest.fixture
def random_queue():
    return f"azureservicebus_queue_{random.randint(1000, 9999)}"


@pytest.fixture
def mock_asb():
    return ASBMock()


@pytest.fixture
def mock_asb_management(mock_asb):
    return ASBMgmtMock(queues=mock_asb.queues)


MockQueue = namedtuple(
    "MockQueue",
    ["queue_name", "asb", "asb_mgmt", "conn", "channel", "producer", "queue"],
)


@pytest.fixture(autouse=True)
def sbac_class_patch():
    with patch(
        "kombu.transport.azureservicebus.ServiceBusAdministrationClient"
    ) as sbac:
        yield sbac


@pytest.fixture(autouse=True)
def sbc_class_patch():
    with patch("kombu.transport.azureservicebus.ServiceBusClient") as sbc:
        yield sbc


@pytest.fixture(autouse=True)
def mock_clients(sbc_class_patch, sbac_class_patch, mock_asb, mock_asb_management):
    sbc_class_patch.from_connection_string.return_value = mock_asb
    sbac_class_patch.from_connection_string.return_value = mock_asb_management


@pytest.fixture
def mock_queue(mock_asb, mock_asb_management, random_queue) -> MockQueue:
    exchange = Exchange("test_servicebus", type="direct")
    queue = Queue(random_queue, exchange, random_queue)
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()

    queue(channel).declare()
    producer = messaging.Producer(channel, exchange, routing_key=random_queue)

    return MockQueue(
        random_queue, mock_asb, mock_asb_management, conn, channel, producer, queue
    )


def test_basic_put_get(mock_queue: MockQueue):
    text_message = "test message"

    # This ends up hitting channel._put
    mock_queue.producer.publish(text_message)

    assert len(mock_queue.asb.queues[mock_queue.queue_name].items) == 1
    azure_msg = mock_queue.asb.queues[mock_queue.queue_name].items[0]
    assert isinstance(azure_msg, ServiceBusMessage)

    message = mock_queue.channel._get(mock_queue.queue_name)
    azure_msg_decoded = json.loads(str(azure_msg))

    assert message["body"] == azure_msg_decoded["body"]

    # Check the message has been annotated with the azure message object
    # which is used to ack later
    assert message["properties"]["delivery_info"]["azure_message"] is azure_msg

    assert base64.b64decode(message["body"]).decode() == text_message

    # Ack is on by default, check an ack is waiting
    assert len(mock_queue.asb.queues[mock_queue.queue_name].waiting_ack) == 1


def test_empty_queue_get(mock_queue: MockQueue):
    with pytest.raises(Empty):
        mock_queue.channel._get(mock_queue.queue_name)


def test_delete_empty_queue(mock_queue: MockQueue):
    chan = mock_queue.channel
    queue_name = f"random_queue_{random.randint(1000, 9999)}"

    chan._new_queue(queue_name)
    assert queue_name in chan._queue_cache
    chan._delete(queue_name)
    assert queue_name not in chan._queue_cache


def test_delete_populated_queue(mock_queue: MockQueue):
    mock_queue.producer.publish("test1234")

    mock_queue.channel._delete(mock_queue.queue_name)
    assert mock_queue.queue_name not in mock_queue.channel._queue_cache


def test_delete_closes_all_cached_entries_for_queue(mock_queue: MockQueue):
    """Regression: _delete must close every cache entry for the queue,
    including mode-keyed receiver entries created via _get_asb_receiver."""
    channel = mock_queue.channel
    queue = mock_queue.queue_name

    sender = MagicMock(name="sender")
    pl_recv = MagicMock(name="peek_lock_recv")
    rad_recv = MagicMock(name="receive_and_delete_recv")
    channel._add_queue_to_cache(queue, sender=sender)
    channel._add_queue_to_cache(f"{queue}::PEEK_LOCK", receiver=pl_recv)
    channel._add_queue_to_cache(f"{queue}::RECEIVE_AND_DELETE", receiver=rad_recv)

    channel._delete(queue)

    transport = mock_queue.conn.transport
    assert queue not in transport._queue_cache
    assert f"{queue}::PEEK_LOCK" not in transport._queue_cache
    assert f"{queue}::RECEIVE_AND_DELETE" not in transport._queue_cache
    sender.close.assert_called_once()
    pl_recv.close.assert_called_once()
    rad_recv.close.assert_called_once()


def test_purge_uses_ephemeral_receiver(mock_queue: MockQueue):
    """Regression: _purge must drain via a one-shot receiver it closes
    itself, not via a cached purge_<queue> entry."""
    channel = mock_queue.channel
    queue = mock_queue.queue_name

    ephemeral_receiver = MagicMock(name="ephemeral_recv")
    ephemeral_receiver.receive_messages = MagicMock(return_value=[])
    ephemeral_receiver.__enter__ = MagicMock(return_value=ephemeral_receiver)
    ephemeral_receiver.__exit__ = MagicMock(return_value=False)
    channel.queue_service.get_queue_receiver = MagicMock(
        return_value=ephemeral_receiver
    )

    channel._purge(queue)

    channel.queue_service.get_queue_receiver.assert_called_once()
    call = channel.queue_service.get_queue_receiver.call_args
    assert call.kwargs["receive_mode"] == ServiceBusReceiveMode.RECEIVE_AND_DELETE
    ephemeral_receiver.__exit__.assert_called_once()
    assert f"purge_{queue}" not in channel._queue_cache
    assert f"{queue}::RECEIVE_AND_DELETE" not in channel._queue_cache


def test_purge(mock_queue: MockQueue):
    mock_queue.producer.publish("test1234")
    mock_queue.producer.publish("test1234")
    mock_queue.producer.publish("test1234")
    mock_queue.producer.publish("test1234")

    size = mock_queue.channel._size(mock_queue.queue_name)
    assert size == 4

    assert mock_queue.channel._purge(mock_queue.queue_name) == 4

    size = mock_queue.channel._size(mock_queue.queue_name)
    assert size == 0
    assert len(mock_queue.asb.queues[mock_queue.queue_name].waiting_ack) == 0


def test_custom_queue_name_prefix():
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"queue_name_prefix": "test-queue"},
    )
    channel = conn.channel()

    assert channel.queue_name_prefix == "test-queue"


def test_custom_entity_name():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()

    # dashes allowed
    assert channel.entity_name("test-celery") == "test-celery"

    # dots allowed
    # cf. https://learn.microsoft.com/en-us/azure/azure-resource-manager/management/resource-name-rules
    assert channel.entity_name("test.celery") == "test.celery"

    # all other punctuation is replaced by underscores
    assert channel.entity_name("test_celery") == "test_celery"
    assert channel.entity_name("test:celery") == "test_celery"
    assert channel.entity_name("test+celery") == "test_celery"


def test_basic_ack_complete_message(mock_queue: MockQueue):
    mock_queue.producer.publish("test message")
    message = mock_queue.channel._get(mock_queue.queue_name)
    mock_queue.channel.qos.get = MagicMock(
        return_value=mock_queue.channel.Message(message, mock_queue.channel)
    )
    receiver_mock = MagicMock()
    receiver_mock.complete_message = MagicMock(return_value=None)
    queue_object_mock = MagicMock()
    queue_object_mock.receiver = receiver_mock
    mock_queue.channel._get_asb_receiver = MagicMock(return_value=queue_object_mock)
    with patch("kombu.transport.virtual.base.Channel.basic_ack") as super_basic_ack:
        mock_queue.channel.basic_ack("test_delivery_tag")
        assert mock_queue.channel.qos.get.call_count == 1
        assert mock_queue.channel._get_asb_receiver.call_count == 1
        assert queue_object_mock.receiver.complete_message.call_count == 1
        assert super_basic_ack.call_count == 1


def test_basic_ack_when_already_settled(mock_queue: MockQueue):
    mock_queue.producer.publish("test message")
    message = mock_queue.channel._get(mock_queue.queue_name)
    mock_queue.channel.qos.get = MagicMock(
        return_value=mock_queue.channel.Message(message, mock_queue.channel)
    )
    receiver_mock = MagicMock()
    receiver_mock.complete_message = MagicMock(
        side_effect=azure.servicebus.exceptions.MessageAlreadySettled()
    )
    queue_object_mock = MagicMock()
    queue_object_mock.receiver = receiver_mock
    mock_queue.channel._get_asb_receiver = MagicMock(return_value=queue_object_mock)
    with patch("kombu.transport.virtual.base.Channel.basic_ack") as super_basic_ack:
        mock_queue.channel.basic_ack("test_delivery_tag")
        assert mock_queue.channel.qos.get.call_count == 1
        assert mock_queue.channel._get_asb_receiver.call_count == 1
        assert queue_object_mock.receiver.complete_message.call_count == 1
        assert super_basic_ack.call_count == 1


def test_basic_ack_when_qos_raises_keyerror(mock_queue: MockQueue):
    """Test that basic_ack calls super method when keyerror"""
    mock_queue.channel.qos.get = MagicMock(side_effect=KeyError())
    with patch("kombu.transport.virtual.base.Channel.basic_ack") as super_basic_ack:
        mock_queue.channel.basic_ack("invented_delivery_tag")
        assert super_basic_ack.call_count == 1
        assert mock_queue.channel.qos.get.call_count == 1


def test_basic_ack_reject_message_when_raises_exception(mock_queue: MockQueue):
    mock_queue.producer.publish("test message")
    message = mock_queue.channel._get(mock_queue.queue_name)
    mock_queue.channel.qos.get = MagicMock(
        return_value=mock_queue.channel.Message(message, mock_queue.channel)
    )
    receiver_mock = MagicMock()
    receiver_mock.complete_message = MagicMock(side_effect=Exception())
    queue_object_mock = MagicMock()
    queue_object_mock.receiver = receiver_mock
    mock_queue.channel._get_asb_receiver = MagicMock(return_value=queue_object_mock)
    with patch(
        "kombu.transport.virtual.base.Channel.basic_reject"
    ) as super_basic_reject:
        mock_queue.channel.basic_ack("test_delivery_tag")
        assert mock_queue.channel.qos.get.call_count == 1
        assert mock_queue.channel._get_asb_receiver.call_count == 1
        assert queue_object_mock.receiver.complete_message.call_count == 1
        assert super_basic_reject.call_count == 1


def test_separate_connections_get_separate_queue_caches(mock_asb, mock_asb_management):
    """Regression: separate Connections must not share _queue_cache."""
    conn_a = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    conn_b = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    chan_a = conn_a.channel()
    chan_b = conn_b.channel()

    assert chan_a._queue_cache is not chan_b._queue_cache

    chan_a._add_queue_to_cache("shared-name", sender=MagicMock())
    assert "shared-name" in chan_a._queue_cache
    assert "shared-name" not in chan_b._queue_cache


def test_separate_connections_get_separate_noack_queues(mock_asb, mock_asb_management):
    """Regression: separate Connections must not share no_ack state."""
    conn_a = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    conn_b = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    chan_a = conn_a.channel()
    chan_b = conn_b.channel()

    chan_a.basic_consume("shared-name", True, lambda m: None, "tag-x")
    assert "shared-name" in chan_a._noack_queues
    assert "shared-name" not in chan_b._noack_queues


def test_channels_on_same_connection_share_queue_cache(mock_queue: MockQueue):
    """Channels on one Connection share Transport-scoped state."""
    chan_a = mock_queue.channel
    chan_b = mock_queue.conn.channel()

    assert chan_a._queue_cache is chan_b._queue_cache
    assert (
        chan_a.connection._noack_consumer_tags is chan_b.connection._noack_consumer_tags
    )


def test_channel_close_does_not_evict_queue_cache(mock_queue: MockQueue):
    """Regression: Channel.close() must not evict siblings' cache entries."""
    chan_a = mock_queue.channel
    chan_b = mock_queue.conn.channel()

    sender = MagicMock()
    chan_a._add_queue_to_cache("q", sender=sender)
    assert "q" in chan_b._queue_cache

    chan_a.close()

    # Sibling still sees the cached entry; SDK object was not closed.
    assert "q" in chan_b._queue_cache
    assert chan_b._queue_cache["q"].sender is sender
    sender.close.assert_not_called()


def test_close_connection_clears_queue_cache(mock_queue: MockQueue):
    """Transport.close_connection() tears down the per-Connection cache."""
    transport = mock_queue.conn.transport
    sender = MagicMock()
    receiver = MagicMock()
    mock_queue.channel._add_queue_to_cache("q1", sender=sender, receiver=receiver)
    transport._noack_consumer_tags.add("tag-x")

    transport.close_connection(mock_queue.conn)

    assert transport._queue_cache == {}
    assert transport._noack_consumer_tags == set()
    sender.close.assert_called_once()
    receiver.close.assert_called_once()


def test_close_connection_continues_on_per_entry_exception(mock_queue: MockQueue):
    """A failing SendReceive.close() must not strand sibling cleanup."""
    transport = mock_queue.conn.transport

    bad = MagicMock()
    bad.close.side_effect = RuntimeError("boom")
    good_sender = MagicMock()

    mock_queue.channel._add_queue_to_cache("bad", sender=bad)
    mock_queue.channel._add_queue_to_cache("good", sender=good_sender)

    transport.close_connection(mock_queue.conn)

    good_sender.close.assert_called_once()
    assert transport._queue_cache == {}


def test_store_after_close_replaces_container(mock_queue: MockQueue):
    """GH issue #2872: a cache store landing after close() must not
    resurrect the sender on the closed container."""
    channel = mock_queue.channel
    old_sender = MagicMock()
    obj = channel._add_queue_to_cache("q", sender=old_sender)

    obj.close()
    assert obj.sender is None

    fresh_sender = MagicMock()
    replacement = channel._add_queue_to_cache("q", sender=fresh_sender)

    assert replacement is not obj
    assert replacement.sender is fresh_sender
    assert obj.sender is None
    fresh_sender.close.assert_not_called()
    assert channel._queue_cache["q"] is replacement


def test_send_receive_store_after_close_returns_false():
    """SendReceive.store() refuses a store once close() has run."""
    obj = azureservicebus.SendReceive(sender=MagicMock())
    obj.close()

    assert obj.store(sender=MagicMock()) is False
    assert obj.sender is None


def test_close_not_undone_by_concurrent_store(mock_queue: MockQueue):
    """GH issue #2872: close() must stick under a concurrent store.

    Either order is fine -- a store first is closed by close(), a
    close first makes the store land in a fresh container -- but the
    closed container must never hold a live sender afterwards.
    """
    channel = mock_queue.channel

    for _ in range(50):
        old_sender = MagicMock()
        obj = channel._add_queue_to_cache("q", sender=old_sender)
        fresh_sender = MagicMock()
        barrier = threading.Barrier(2)

        def closer():
            barrier.wait()
            obj.close()

        def storer():
            barrier.wait()
            # Let close()'s null land first most of the time.
            threading.Event().wait(0.002)
            channel._add_queue_to_cache("q", sender=fresh_sender)

        threads = [threading.Thread(target=closer),
                   threading.Thread(target=storer)]
        [t.start() for t in threads]
        [t.join() for t in threads]

        assert obj.sender is None
        live = channel._queue_cache["q"]
        if live is obj:
            # Store won the race: close() closed the stored sender.
            fresh_sender.close.assert_called_once()
        else:
            # Close won the race: the store replaced the container.
            assert live.sender is fresh_sender
            fresh_sender.close.assert_not_called()
        channel._queue_cache.clear()


def test_store_closes_dropped_sender():
    """GH issue #2872 (follow-up): store() must not silently drop a
    sender it does not keep — the loser is closed, not leaked."""
    kept = MagicMock()
    obj = azureservicebus.SendReceive(sender=kept)

    dropped = MagicMock()
    assert obj.store(sender=dropped) is True
    assert obj.sender is kept
    dropped.close.assert_called_once()
    kept.close.assert_not_called()


def test_store_does_not_close_sender_it_already_holds():
    """Storing the very sender the container already holds is a
    no-op, not a self-close."""
    sender = MagicMock()
    obj = azureservicebus.SendReceive(sender=sender)

    assert obj.store(sender=sender) is True
    assert obj.sender is sender
    sender.close.assert_not_called()


def test_take_sender_empties_slot_for_next_store(mock_queue: MockQueue):
    """GH issue #2872 (follow-up): _reset_cached_sender() takes the
    sender under the lock, so a store landing after the take fills
    the emptied slot instead of being dropped."""
    channel = mock_queue.channel
    old_sender = MagicMock()
    obj = channel._add_queue_to_cache("q", sender=old_sender)

    assert obj.take_sender() is old_sender
    assert obj.sender is None
    assert obj.take_sender() is None

    fresh_sender = MagicMock()
    assert channel._add_queue_to_cache("q", sender=fresh_sender) is obj
    assert obj.sender is fresh_sender
    fresh_sender.close.assert_not_called()


def test_reset_cached_sender_not_undone_by_concurrent_store(
    mock_queue: MockQueue,
):
    """GH issue #2872 (follow-up): a store racing _reset_cached_sender()
    must neither resurrect the old sender nor leak the fresh one."""
    channel = mock_queue.channel

    for _ in range(50):
        old_sender = MagicMock()
        obj = channel._add_queue_to_cache("q", sender=old_sender)
        fresh_sender = MagicMock()
        barrier = threading.Barrier(2)

        def resetter():
            barrier.wait()
            channel._reset_cached_sender("q")

        def storer():
            barrier.wait()
            channel._add_queue_to_cache("q", sender=fresh_sender)

        threads = [threading.Thread(target=resetter),
                   threading.Thread(target=storer)]
        [t.start() for t in threads]
        [t.join() for t in threads]

        old_sender.close.assert_called_once()
        live = channel._queue_cache["q"]
        assert live is obj
        if live.sender is fresh_sender:
            fresh_sender.close.assert_not_called()
        else:
            # Store landed before the take: the take closed the old
            # sender and store() closed the dropped fresh one.
            assert live.sender is None
            fresh_sender.close.assert_called_once()
        channel._queue_cache.clear()


def test_add_queue_to_cache_installs_one_container_under_concurrency(
    mock_queue: MockQueue,
):
    """GH issue #2872 (follow-up): two threads racing first use must
    end up with one container; the loser's sender is closed, not
    leaked into a discarded container."""
    channel = mock_queue.channel
    senders = [MagicMock(), MagicMock()]
    barrier = threading.Barrier(2)
    results = []

    def adder(sender):
        barrier.wait()
        results.append(channel._add_queue_to_cache("q", sender=sender))

    threads = [threading.Thread(target=adder, args=(s,)) for s in senders]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert results[0] is results[1]
    live = channel._queue_cache["q"]
    assert live is results[0]
    assert live.sender in senders
    dropped = next(s for s in senders if s is not live.sender)
    dropped.close.assert_called_once()
    live.sender.close.assert_not_called()


def test_add_queue_to_cache_replaces_closed_container_once_under_concurrency(
    mock_queue: MockQueue,
):
    """GH issue #2872 (follow-up): two threads racing to replace a
    concurrently closed container must still agree on one fresh
    container, with the loser's sender closed."""
    channel = mock_queue.channel
    obj = channel._add_queue_to_cache("q", sender=MagicMock())
    obj.close()

    senders = [MagicMock(), MagicMock()]
    barrier = threading.Barrier(2)
    results = []

    def adder(sender):
        barrier.wait()
        results.append(channel._add_queue_to_cache("q", sender=sender))

    threads = [threading.Thread(target=adder, args=(s,)) for s in senders]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert results[0] is results[1]
    assert results[0] is not obj
    live = channel._queue_cache["q"]
    assert live is results[0]
    assert live.sender in senders
    dropped = next(s for s in senders if s is not live.sender)
    dropped.close.assert_called_once()
    live.sender.close.assert_not_called()


def test_basic_ack_lock_lost_logs_warning_and_rejects(mock_queue: MockQueue, caplog):
    """Regression: lock-lost ack failures must be logged, not silent."""
    mock_queue.producer.publish("test message")
    message = mock_queue.channel._get(mock_queue.queue_name)
    mock_queue.channel.qos.get = MagicMock(
        return_value=mock_queue.channel.Message(message, mock_queue.channel)
    )
    receiver_mock = MagicMock()
    receiver_mock.complete_message = MagicMock(
        side_effect=azure.servicebus.exceptions.MessageLockLostError()
    )
    queue_object_mock = MagicMock()
    queue_object_mock.receiver = receiver_mock
    mock_queue.channel._get_asb_receiver = MagicMock(return_value=queue_object_mock)
    with (
        patch(
            "kombu.transport.virtual.base.Channel.basic_reject"
        ) as super_basic_reject,
        caplog.at_level("WARNING", logger="kombu.transport.azureservicebus"),
    ):
        mock_queue.channel.basic_ack("test_delivery_tag")

    assert super_basic_reject.call_count == 1
    assert any("MessageLockLostError" in record.message for record in caplog.records)


def test_basic_ack_unknown_exception_logs_and_rejects(mock_queue: MockQueue, caplog):
    """Regression: unknown ack failures must be logged with traceback."""
    mock_queue.producer.publish("test message")
    message = mock_queue.channel._get(mock_queue.queue_name)
    mock_queue.channel.qos.get = MagicMock(
        return_value=mock_queue.channel.Message(message, mock_queue.channel)
    )
    receiver_mock = MagicMock()
    receiver_mock.complete_message = MagicMock(
        side_effect=RuntimeError("transient broker error")
    )
    queue_object_mock = MagicMock()
    queue_object_mock.receiver = receiver_mock
    mock_queue.channel._get_asb_receiver = MagicMock(return_value=queue_object_mock)
    with (
        patch(
            "kombu.transport.virtual.base.Channel.basic_reject"
        ) as super_basic_reject,
        caplog.at_level("ERROR", logger="kombu.transport.azureservicebus"),
    ):
        mock_queue.channel.basic_ack("test_delivery_tag")

    assert super_basic_reject.call_count == 1
    error_records = [r for r in caplog.records if r.levelname == "ERROR"]
    assert error_records, "expected an ERROR-level log from logger.exception"
    assert error_records[0].exc_info is not None


def test_returning_sas():
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    assert conn.as_uri(True) == URL_CREDS_SAS_FQ


def test_returning_da():
    conn = Connection(URL_CREDS_DA, transport=azureservicebus.Transport)
    assert conn.as_uri(True) == URL_CREDS_DA_FQ


def test_returning_mi():
    conn = Connection(URL_CREDS_MI, transport=azureservicebus.Transport)
    assert conn.as_uri(True) == URL_CREDS_MI_FQ


def test_lock_renewal_default_config():
    """use_lock_renewal defaults to False; duration defaults to 3600s."""
    conn = Connection(URL_CREDS_SAS, transport=azureservicebus.Transport)
    channel = conn.channel()

    assert channel.use_lock_renewal is False
    assert (
        channel.max_lock_renewal_duration
        == azureservicebus.Channel.default_max_lock_renewal_duration
    )


def test_lock_renewal_config_initialization():
    """Transport options override the renewal defaults."""
    options = {
        "use_lock_renewal": True,
        "max_lock_renewal_duration": 1234.0,
    }
    conn = Connection(
        URL_CREDS_SAS, transport=azureservicebus.Transport, transport_options=options
    )
    channel = conn.channel()

    assert channel.use_lock_renewal is True
    assert channel.max_lock_renewal_duration == 1234.0


@patch("kombu.transport.azureservicebus.AutoLockRenewer")
def test_get_asb_receiver_never_passes_auto_lock_renewer(
    mock_renewer_cls,
    mock_queue,
):
    """Receiver is created without auto_lock_renewer (renewal uses a
    separate connection)."""
    channel = mock_queue.channel
    channel.queue_service.get_queue_receiver = MagicMock()

    channel._get_asb_receiver("some_queue", recv_mode=ServiceBusReceiveMode.PEEK_LOCK)

    mock_renewer_cls.assert_not_called()
    assert "auto_lock_renewer" not in (
        channel.queue_service.get_queue_receiver.call_args.kwargs
    )
    assert channel.connection._renewer is None


@patch("kombu.transport.azureservicebus.AutoLockRenewer")
def test_register_for_renewal_creates_renewer_and_renewal_receiver(
    mock_renewer_cls,
    mock_queue,
):
    """_register_for_renewal creates renewer on first call, reuses it,
    and creates a dedicated renewal receiver on a separate connection."""
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"use_lock_renewal": True},
    )
    channel = conn.channel()
    channel.queue_service.get_queue_receiver = MagicMock()

    msg_a = MagicMock()
    msg_b = MagicMock()

    channel._register_for_renewal("queue_a", msg_a)

    # Renewer created on first call.
    mock_renewer_cls.assert_called_once_with(
        max_lock_renewal_duration=channel.max_lock_renewal_duration,
    )
    renewer = mock_renewer_cls.return_value
    assert channel.connection._renewer is renewer

    # Renewal receiver was created (cached as queue_a::_renewal).
    renewal_receiver = channel.queue_service.get_queue_receiver.return_value
    renewer.register.assert_called_once()
    assert renewer.register.call_args.args == (renewal_receiver, msg_a)
    callback = renewer.register.call_args.kwargs["on_lock_renew_failure"]
    assert callback.func == channel._on_lock_renew_failure
    assert callback.args == (renewal_receiver,)

    # Second call reuses the same renewer.
    channel._register_for_renewal("queue_a", msg_b)
    assert mock_renewer_cls.call_count == 1
    assert renewer.register.call_count == 2


def test_register_for_renewal_keeps_message_pickleable(mock_queue: MockQueue):
    channel = mock_queue.channel
    channel.connection._renewer = MagicMock()
    renewal_receiver = threading.Lock()
    channel._get_renewal_receiver = MagicMock(
        return_value=azureservicebus.SendReceive(receiver=renewal_receiver)
    )
    message = object.__new__(azure.servicebus.ServiceBusReceivedMessage)
    message._receiver = threading.Lock()
    message._uamqp_message = None

    channel._register_for_renewal("queue_a", message)

    assert not hasattr(message, "_kombu_renewal_receiver")
    pickle.dumps(message)


def test_get_renewal_receiver_caches_per_queue(mock_queue: MockQueue):
    """Renewal receiver is cached and separate from the main receiver."""
    channel = mock_queue.channel
    recv_main = MagicMock(name="main_receiver")
    recv_renewal = MagicMock(name="renewal_receiver")
    channel.queue_service.get_queue_receiver = MagicMock(
        side_effect=[recv_main, recv_renewal]
    )

    channel._get_asb_receiver("q", recv_mode=ServiceBusReceiveMode.PEEK_LOCK)
    obj = channel._get_renewal_receiver("q")

    assert obj.receiver is recv_renewal
    assert channel.queue_service.get_queue_receiver.call_count == 2
    recv_renewal._open_with_retry.assert_called_once()

    # Second call returns cached renewal receiver — no second open.
    obj2 = channel._get_renewal_receiver("q")
    assert obj2 is obj
    assert channel.queue_service.get_queue_receiver.call_count == 2
    recv_renewal._open_with_retry.assert_called_once()


@patch("kombu.transport.azureservicebus.AutoLockRenewer")
def test_separate_connections_get_separate_renewers(
    mock_renewer_cls,
    mock_asb,
    mock_asb_management,
):
    """Regression: renewer is per-Connection, not process-wide."""
    options = {"use_lock_renewal": True}
    conn_a = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options=options,
    )
    conn_b = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options=options,
    )
    chan_a = conn_a.channel()
    chan_b = conn_b.channel()
    chan_a.queue_service.get_queue_receiver = MagicMock()
    chan_b.queue_service.get_queue_receiver = MagicMock()

    mock_renewer_cls.side_effect = [MagicMock(), MagicMock()]

    msg_a = MagicMock()
    msg_b = MagicMock()
    chan_a._register_for_renewal("q", msg_a)
    chan_b._register_for_renewal("q", msg_b)

    assert chan_a.connection._renewer is not None
    assert chan_b.connection._renewer is not None
    assert chan_a.connection._renewer is not chan_b.connection._renewer
    assert mock_renewer_cls.call_count == 2


def test_get_still_returns_message_on_renewal_registration_failure(
    mock_queue: MockQueue,
    caplog,
):
    """If _register_for_renewal fails, _get still returns the message."""
    conn = Connection(
        URL_CREDS_SAS,
        transport=azureservicebus.Transport,
        transport_options={"use_lock_renewal": True},
    )
    channel = conn.channel()
    queue_name = mock_queue.queue_name
    mock_queue.producer.publish("test-msg")

    with (
        patch.object(
            channel,
            "_register_for_renewal",
            side_effect=RuntimeError("connection failed"),
        ),
        caplog.at_level("WARNING", logger="kombu.transport.azureservicebus"),
    ):
        msg = channel._get(queue_name)

    assert msg["properties"]["delivery_info"]["azure_message"] is not None
    assert any("renewal" in r.message.lower() for r in caplog.records)


def test_on_lock_renew_failure_reregisters(mock_queue: MockQueue):
    """Transient renewal failure re-registers with the renewal receiver."""
    channel = mock_queue.channel
    renewer = MagicMock()
    channel.connection._renewer = renewer

    renewal_receiver = MagicMock(name="renewal_receiver")
    msg = MagicMock()
    msg._lock_expired = False
    msg._settled = False
    msg._kombu_renew_retries = 0

    channel._on_lock_renew_failure(
        renewal_receiver, msg, Exception("transient")
    )

    assert msg._kombu_renew_retries == 1
    assert msg.auto_renew_error is None
    assert renewer.register.call_args.args == (renewal_receiver, msg)
    callback = renewer.register.call_args.kwargs["on_lock_renew_failure"]
    assert callback.func == channel._on_lock_renew_failure
    assert callback.args == (renewal_receiver,)


def test_on_lock_renew_failure_gives_up_after_max_retries(mock_queue: MockQueue):
    """After 3 retries, stop re-registering."""
    channel = mock_queue.channel
    renewer = MagicMock()
    channel.connection._renewer = renewer

    msg = MagicMock()
    msg._lock_expired = False
    msg._settled = False
    msg._kombu_renew_retries = 3  # already retried 3 times

    channel._on_lock_renew_failure(
        MagicMock(name="renewal_receiver"), msg, Exception("persistent")
    )

    # retries=3, >= 3 → give up without re-registering
    renewer.register.assert_not_called()
    assert msg._kombu_renew_retries == 3  # not incremented


def test_on_lock_renew_failure_skips_expired_lock(mock_queue: MockQueue):
    """Don't re-register if the lock already expired."""
    channel = mock_queue.channel
    renewer = MagicMock()
    channel.connection._renewer = renewer

    msg = MagicMock()
    msg._lock_expired = True
    msg._settled = False

    channel._on_lock_renew_failure(
        MagicMock(name="renewal_receiver"), msg, Exception("expired")
    )

    renewer.register.assert_not_called()


def test_close_connection_without_renewer_is_safe(mock_queue: MockQueue):
    """Connection release with no renewer ever created is a no-op."""
    transport = mock_queue.conn.transport
    assert transport._renewer is None

    mock_queue.conn.release()

    assert transport._renewer is None


def test_close_connection_closes_renewer(mock_queue: MockQueue):
    """Connection release closes the renewer exactly once."""
    transport = mock_queue.conn.transport
    renewer = MagicMock()
    transport._renewer = renewer

    mock_queue.conn.release()

    renewer.close.assert_called_once()
    assert transport._renewer is None


def test_close_connection_continues_on_renewer_close_exception(
    mock_queue: MockQueue,
    caplog,
):
    """A failing renewer.close() must not strand cache teardown."""
    transport = mock_queue.conn.transport
    renewer = MagicMock()
    renewer.close.side_effect = RuntimeError("boom")
    transport._renewer = renewer

    sender = MagicMock()
    mock_queue.channel._add_queue_to_cache("q1", sender=sender)

    with caplog.at_level("ERROR", logger="kombu.transport.azureservicebus"):
        mock_queue.conn.release()

    renewer.close.assert_called_once()
    assert transport._renewer is None
    sender.close.assert_called_once()
    assert transport._queue_cache == {}
    assert any("AutoLockRenewer" in record.message for record in caplog.records)


def test_basic_cancel_does_not_de_noack_when_another_no_ack_consumer_remains(
    mock_queue: MockQueue,
):
    """Regression: cancelling an ack consumer must not remove the queue
    from the no_ack view while a no_ack consumer is still subscribed."""
    channel = mock_queue.channel
    queue = mock_queue.queue_name

    channel.basic_consume(queue, True, lambda m: None, "tag_noack")
    channel.basic_consume(queue, False, lambda m: None, "tag_ack")
    assert queue in channel._noack_queues

    channel.basic_cancel("tag_ack")

    assert queue in channel._noack_queues


def test_get_asb_receiver_creates_separate_receiver_per_recv_mode(
    mock_queue: MockQueue,
):
    """Regression: a receiver created in one recv_mode must not be reused
    for callers requesting the other mode (silently skips renewal wiring
    and applies the wrong receive semantics)."""
    channel = mock_queue.channel
    recv_a = MagicMock(name="peek_lock_receiver")
    recv_b = MagicMock(name="receive_and_delete_receiver")
    channel.queue_service.get_queue_receiver = MagicMock(side_effect=[recv_a, recv_b])

    queue_obj_a = channel._get_asb_receiver(
        "q", recv_mode=ServiceBusReceiveMode.PEEK_LOCK
    )
    queue_obj_b = channel._get_asb_receiver(
        "q", recv_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE
    )

    assert channel.queue_service.get_queue_receiver.call_count == 2
    assert (
        channel.queue_service.get_queue_receiver.call_args_list[0].kwargs[
            "receive_mode"
        ]
        == ServiceBusReceiveMode.PEEK_LOCK
    )
    assert (
        channel.queue_service.get_queue_receiver.call_args_list[1].kwargs[
            "receive_mode"
        ]
        == ServiceBusReceiveMode.RECEIVE_AND_DELETE
    )
    assert queue_obj_a.receiver is recv_a
    assert queue_obj_b.receiver is recv_b


def test_get_raises_empty_on_transient_error(mock_queue: MockQueue):
    """Transient errors in _get should be caught, the broken receiver
    invalidated, and Empty raised so the event loop retries on the next poll."""
    from azure.servicebus.exceptions import ServiceBusConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    receiver = MagicMock(name="receiver")
    receiver.receive_messages.side_effect = ServiceBusConnectionError(
        message="Simulated connection error"
    )

    cache_key = f"{queue_name}::PEEK_LOCK"
    channel._queue_cache[cache_key] = azureservicebus.SendReceive(
        receiver=receiver, sender=None
    )

    with pytest.raises(Empty):
        channel._get(mock_queue.queue_name)

    receiver.close.assert_called_once()
    assert cache_key not in channel._queue_cache


def test_get_catches_raw_amqp_error(mock_queue: MockQueue):
    """Raw AMQP errors (from the private SDK layer) should also be caught."""
    from azure.servicebus._pyamqp.error import AMQPConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    receiver = MagicMock(name="receiver")
    receiver.receive_messages.side_effect = AMQPConnectionError(
        condition=b"amqp:connection:forced", description=b"Simulated connection error"
    )

    cache_key = f"{queue_name}::PEEK_LOCK"
    channel._queue_cache[cache_key] = azureservicebus.SendReceive(
        receiver=receiver, sender=None
    )

    with pytest.raises(Empty):
        channel._get(mock_queue.queue_name)

    receiver.close.assert_called_once()
    assert cache_key not in channel._queue_cache


def test_get_recovers_after_transient_error(mock_queue: MockQueue):
    """After a transient error invalidates the receiver, the next _get call
    should create a fresh receiver and succeed."""
    from azure.servicebus.exceptions import ServiceBusConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    bad_receiver = MagicMock(name="bad_receiver")
    bad_receiver.receive_messages.side_effect = ServiceBusConnectionError(
        message="Simulated connection error"
    )

    cache_key = f"{queue_name}::PEEK_LOCK"
    channel._queue_cache[cache_key] = azureservicebus.SendReceive(
        receiver=bad_receiver, sender=None
    )

    with pytest.raises(Empty):
        channel._get(mock_queue.queue_name)

    assert cache_key not in channel._queue_cache

    mock_queue.producer.publish("recovery message")
    result = channel._get(mock_queue.queue_name)
    assert result is not None


def test_transient_errors_do_not_affect_transport_connection_errors():
    """Transport should NOT override connection_errors or channel_errors.
    Transient ASB errors are handled inside _get, not by Celery's consumer
    restart loop."""
    from kombu.transport.virtual import Transport as VirtualTransport

    assert (
        azureservicebus.Transport.connection_errors
        == VirtualTransport.connection_errors
    )
    assert azureservicebus.Transport.channel_errors == VirtualTransport.channel_errors


def test_put_reconnects_sender_on_connection_lost(mock_queue: MockQueue):
    """A force-closed connection must not poison the cached sender.

    The broker closes idle connections with amqp:connection:forced. Sending
    through the sender bound to that connection keeps failing forever unless
    it is dropped, which is what leaves workers unable to recover.
    """
    from azure.servicebus.exceptions import ServiceBusConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)
    asb_queue = mock_queue.asb.queues[queue_name]

    dead_sender = MagicMock(name="dead_sender")
    dead_sender.send_messages.side_effect = ServiceBusConnectionError(
        message="Connection was already closed. Error condition: "
        "amqp:connection:forced."
    )

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=dead_sender
    )

    channel._put(mock_queue.queue_name, "first message")

    dead_sender.close.assert_called_once()
    assert channel._queue_cache[queue_name].sender is not dead_sender
    # the message reached the broker through the replacement sender
    assert len(asb_queue.send_calls) == 1


def test_put_reconnects_sender_on_raw_amqp_error(mock_queue: MockQueue):
    """The private SDK's force-close error is treated the same way."""
    from azure.servicebus._pyamqp.error import AMQPConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    dead_sender = MagicMock(name="dead_sender")
    dead_sender.send_messages.side_effect = AMQPConnectionError(
        condition=b"amqp:connection:forced", description=b"Connection was already closed."
    )

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=dead_sender
    )

    channel._put(mock_queue.queue_name, "first message")

    dead_sender.close.assert_called_once()
    assert channel._queue_cache[queue_name].sender is not dead_sender


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(azureservicebus.ServiceBusConnectionError(
            message="Connection was already closed."), id="servicebus-connection"),
        pytest.param(azureservicebus.AMQPConnectionError(
            condition=b"amqp:connection:forced",
            description=b"Connection was already closed."), id="amqp-connection"),
        pytest.param(azureservicebus.AMQPSessionError(
            condition=b"amqp:session:forced",
            description=b"Session was closed by the broker."), id="amqp-session"),
        pytest.param(azureservicebus.AMQPLinkError(
            condition=b"amqp:link:forced",
            description=b"Link was detached by the broker."), id="amqp-link"),
    ],
)
def test_put_resends_once_on_connection_lost(mock_queue: MockQueue, error):
    """Every connection-lost error is republished exactly once.

    The send failed before the broker took the message, so a second attempt
    over a fresh sender cannot duplicate it.
    """
    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)
    asb_queue = mock_queue.asb.queues[queue_name]

    senders = []
    original_get_sender = asb_queue.get_sender

    def get_sender():
        sender = original_get_sender()
        senders.append(sender)
        return sender

    dead_sender = MagicMock(name="dead_sender")
    dead_sender.send_messages.side_effect = error
    senders.append(dead_sender)
    asb_queue.get_sender = get_sender

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=dead_sender
    )

    channel._put(mock_queue.queue_name, "first message")

    dead_sender.send_messages.assert_called_once()
    dead_sender.close.assert_called_once()
    assert len(senders) == 2
    assert len(asb_queue.send_calls) == 1


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(azureservicebus.OperationTimeoutError(
            message="Send operation timed out"), id="timeout"),
        pytest.param(azureservicebus.ServiceBusCommunicationError(
            message="Connection lost while sending"), id="communication"),
        pytest.param(azureservicebus.ServiceBusServerBusyError(
            message="The namespace is throttling"), id="server-busy"),
    ],
)
def test_put_resets_sender_without_resending_on_ambiguous_error(
    mock_queue: MockQueue, error
):
    """A send that may have reached the broker is never repeated here.

    The broker may have accepted the message and only the acknowledgement got
    lost, so resending would queue a duplicate task. The sender is still
    dropped, so the next publish gets a healthy one, and the error goes back
    to the caller, which owns at-least-once delivery and the backoff.
    """
    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)
    asb_queue = mock_queue.asb.queues[queue_name]

    senders = []
    original_get_sender = asb_queue.get_sender

    def get_sender():
        sender = original_get_sender()
        senders.append(sender)
        return sender

    slow_sender = MagicMock(name="slow_sender")
    slow_sender.send_messages.side_effect = error
    senders.append(slow_sender)
    asb_queue.get_sender = get_sender

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=slow_sender
    )

    with pytest.raises(type(error)):
        channel._put(mock_queue.queue_name, "first message")

    slow_sender.close.assert_called_once()
    assert channel._queue_cache[queue_name].sender is not slow_sender
    # one send attempt, no replacement sender, nothing published
    slow_sender.send_messages.assert_called_once()
    assert len(senders) == 1
    assert asb_queue.send_calls == []


def test_put_reconnects_only_once_per_publish(mock_queue: MockQueue):
    """A connection loss on the resend propagates instead of looping."""
    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)
    asb_queue = mock_queue.asb.queues[queue_name]

    error = azureservicebus.ServiceBusConnectionError(
        message="Connection was already closed.")
    senders = []

    def get_sender():
        sender = MagicMock(name=f"dead_sender_{len(senders)}")
        sender.send_messages.side_effect = error
        senders.append(sender)
        return sender

    asb_queue.get_sender = get_sender

    with pytest.raises(azureservicebus.ServiceBusConnectionError):
        channel._put(mock_queue.queue_name, "first message")

    assert len(senders) == 2
    assert asb_queue.send_calls == []


def test_transient_error_split_is_complete():
    """Every ambiguous error stays out of the resend group, and vice versa."""
    ambiguous = {
        azureservicebus.ServiceBusCommunicationError,
        azureservicebus.OperationTimeoutError,
        azureservicebus.ServiceBusServerBusyError,
    }
    resend = {
        azureservicebus.ServiceBusConnectionError,
        azureservicebus.AMQPConnectionError,
        azureservicebus.AMQPSessionError,
        azureservicebus.AMQPLinkError,
    }

    assert set(azureservicebus._TRANSIENT_ERRORS) == ambiguous | resend
    assert set(azureservicebus._CONNECTION_LOST_ERRORS) == resend
    assert not set(azureservicebus._CONNECTION_LOST_ERRORS) & ambiguous


def test_put_reraises_non_transient_error(mock_queue: MockQueue):
    """Only transient errors are retried; a broken serializer still raises."""
    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    failing_sender = MagicMock(name="failing_sender")
    failing_sender.send_messages.side_effect = ValueError("bad message")

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=failing_sender
    )

    with pytest.raises(ValueError):
        channel._put(mock_queue.queue_name, "first message")

    assert channel._queue_cache[queue_name].sender is failing_sender


def test_put_survives_sender_close_failure(mock_queue: MockQueue):
    """A sender that errors while closing must not mask the reconnect."""
    from azure.servicebus.exceptions import ServiceBusConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    dead_sender = MagicMock(name="dead_sender")
    dead_sender.send_messages.side_effect = ServiceBusConnectionError(
        message="Connection was already closed."
    )
    dead_sender.close.side_effect = ServiceBusConnectionError(
        message="Connection was already closed."
    )

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=dead_sender
    )

    channel._put(mock_queue.queue_name, "first message")

    assert channel._queue_cache[queue_name].sender is not dead_sender


def test_reset_cached_sender_without_cached_sender(mock_queue: MockQueue):
    """Resetting an unknown queue is a no-op, not an error."""
    channel = mock_queue.channel

    channel._reset_cached_sender("never-cached-queue")

    assert "never-cached-queue" not in channel._queue_cache


def test_put_reuses_healthy_sender(mock_queue: MockQueue):
    """The common path must not churn senders on every publish."""
    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)
    asb_queue = mock_queue.asb.queues[queue_name]

    created = []
    original_get_sender = asb_queue.get_sender

    def get_sender():
        sender = original_get_sender()
        created.append(sender)
        return sender

    asb_queue.get_sender = get_sender

    channel._put(mock_queue.queue_name, "first message")
    channel._put(mock_queue.queue_name, "second message")

    assert len(created) == 1
    assert len(asb_queue.send_calls) == 2


def test_publish_survives_force_closed_connection(mock_queue: MockQueue):
    """End-to-end through the producer: publish must succeed, not raise."""
    from azure.servicebus.exceptions import ServiceBusConnectionError

    channel = mock_queue.channel
    queue_name = channel.entity_name(channel.queue_name_prefix + mock_queue.queue_name)

    asb_queue = mock_queue.asb.queues[queue_name]
    original_get_sender = asb_queue.get_sender
    senders = []

    def get_sender():
        sender = original_get_sender()
        senders.append(sender)
        return sender

    dead_sender = MagicMock(name="dead_sender")
    dead_sender.send_messages.side_effect = ServiceBusConnectionError(
        message="Connection was already closed."
    )
    senders.append(dead_sender)
    asb_queue.get_sender = get_sender

    channel._queue_cache[queue_name] = azureservicebus.SendReceive(
        receiver=None, sender=dead_sender
    )

    mock_queue.producer.publish("payload after forced close")

    assert len(senders) == 2
    assert len(asb_queue.send_calls) == 1
    assert channel._get(mock_queue.queue_name) is not None
