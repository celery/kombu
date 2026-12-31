from __future__ import annotations

import dataclasses
import gc
import os
from _socket import timeout as socket_timeout
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from datetime import datetime, timedelta
from queue import Empty
from threading import Barrier, BrokenBarrierError, Lock
from unittest.mock import ANY, MagicMock, PropertyMock, call, patch

import pytest
from google.api_core.exceptions import (AlreadyExists, DeadlineExceeded,
                                        GoogleAPICallError, NotFound,
                                        PermissionDenied)
from google.api_core.retry import Retry
from google.pubsub_v1.types.pubsub import Subscription

from kombu import Connection, Exchange, Producer, Queue
from kombu.transport.gcpubsub import (_ACK_MODIFY_BATCH_SIZE_DEFAULT,
                                      AckDeadlineExtender, AtomicCounter,
                                      Channel, QueueDescriptor, Transport,
                                      UnackedIds)


class test_UnackedIds:
    def setup_method(self):
        self.unacked_ids = UnackedIds()

    def test_append(self):
        self.unacked_ids.append('test_id')
        assert self.unacked_ids[0] == 'test_id'

    def test_extend(self):
        self.unacked_ids.extend(['test_id1', 'test_id2'])
        assert self.unacked_ids[0] == 'test_id1'
        assert self.unacked_ids[1] == 'test_id2'

    def test_pop(self):
        self.unacked_ids.append('test_id')
        popped_id = self.unacked_ids.pop()
        assert popped_id == 'test_id'
        assert len(self.unacked_ids) == 0

    def test_remove(self):
        self.unacked_ids.append('test_id')
        self.unacked_ids.remove('test_id')
        assert len(self.unacked_ids) == 0

    def test_len(self):
        self.unacked_ids.append('test_id')
        assert len(self.unacked_ids) == 1

    def test_getitem(self):
        self.unacked_ids.append('test_id')
        assert self.unacked_ids[0] == 'test_id'


class test_AtomicCounter:
    def setup_method(self):
        self.counter = AtomicCounter()

    def test_inc(self):
        assert self.counter.inc() == 1
        assert self.counter.inc(5) == 6

    def test_dec(self):
        self.counter.inc(5)
        assert self.counter.dec() == 4
        assert self.counter.dec(2) == 2

    def test_get(self):
        self.counter.inc(7)
        assert self.counter.get() == 7


@pytest.fixture
def channel():
    with patch.object(Channel, '__init__', lambda self: None):
        channel = Channel()
        channel.connection = MagicMock()
        channel.queue_name_prefix = "kombu-"
        channel.project_id = "test_project"
        channel._queue_cache = {}
        channel._known_queues = {}
        channel._queue_cache_lock = Lock()
        channel._fanout_exchanges = set()
        channel._tmp_subscriptions = set()
        channel._n_channels = MagicMock()
        channel._stop_extender = MagicMock()
        channel.subscriber = MagicMock()
        channel.publisher = MagicMock()
        channel.closed = False
        channel.ack_deadline_seconds = 240
        channel.expiration_seconds = 86400
        with patch.object(
            Channel, 'conninfo', new_callable=MagicMock
        ), patch.object(
            Channel, 'transport_options', new_callable=MagicMock
        ), patch.object(
            Channel, 'qos', new_callable=MagicMock
        ):
            yield channel


class test_Channel:
    @patch('kombu.transport.gcpubsub.ThreadPoolExecutor')
    @patch('kombu.transport.gcpubsub.threading.Thread')
    @patch(
        'kombu.transport.gcpubsub.Channel._get_free_channel_id',
        return_value=1,
    )
    def test_channel_init(
        self,
        channel_id_mock,
        mock_thread,
        mock_executor,
    ):
        mock_connection = MagicMock()
        mock_connection._n_channels.inc.return_value = 1
        ch = Channel(mock_connection)
        ch._n_channels.inc.assert_called_once()
        mock_thread.assert_called_once_with(
            target=Channel._extend_unacked_deadline,
            args=(ANY,),
            daemon=True,
        )
        mock_thread.return_value.start.assert_called_once()

    def test_entity_name(self, channel):
        name = "test_queue"
        result = channel.entity_name(name)
        assert result == "kombu-test_queue"

    @patch('kombu.transport.gcpubsub.uuid3', return_value='uuid')
    @patch('kombu.transport.gcpubsub.gethostname', return_value='hostname')
    @patch('kombu.transport.gcpubsub.getpid', return_value=1234)
    def test_queue_bind_direct(
        self, mock_pid, mock_hostname, mock_uuid, channel
    ):
        exchange = 'direct'
        routing_key = 'test_routing_key'
        pattern = 'test_pattern'
        queue = 'test_queue'
        subscription_path = 'projects/project-id/subscriptions/test_queue'
        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel._create_topic = MagicMock(return_value='topic_path')
        channel._create_subscription = MagicMock()

        # Mock the state and exchange type
        mock_connection = MagicMock(name='mock_connection')
        channel.connection = mock_connection
        channel.state.exchanges = {exchange: {'type': 'direct'}}
        mock_exchange = MagicMock(name='mock_exchange', type='direct')
        channel.exchange_types = {'direct': mock_exchange}

        channel._queue_bind(exchange, routing_key, pattern, queue)

        channel._create_topic.assert_called_once_with(
            channel.project_id, exchange, channel.expiration_seconds
        )
        channel._create_subscription.assert_called_once_with(
            topic_path='topic_path',
            subscription_path=subscription_path,
            filter_args={'filter': f'attributes.routing_key="{routing_key}"'},
            msg_retention=channel.expiration_seconds,
        )
        assert channel.entity_name(queue) in channel._queue_cache

    @patch('kombu.transport.gcpubsub.uuid3', return_value='uuid')
    @patch('kombu.transport.gcpubsub.gethostname', return_value='hostname')
    @patch('kombu.transport.gcpubsub.getpid', return_value=1234)
    def test_queue_bind_fanout(
        self, mock_pid, mock_hostname, mock_uuid, channel
    ):
        exchange = 'test_exchange'
        routing_key = 'test_routing_key'
        pattern = 'test_pattern'
        queue = 'test_queue'
        uniq_sub_name = 'test_queue-uuid'
        subscription_path = (
            f'projects/project-id/subscriptions/{uniq_sub_name}'
        )
        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel._create_topic = MagicMock(return_value='topic_path')
        channel._create_subscription = MagicMock()

        # Mock the state and exchange type
        mock_connection = MagicMock(name='mock_connection')
        channel.connection = mock_connection
        channel.state.exchanges = {exchange: {'type': 'fanout'}}
        mock_exchange = MagicMock(name='mock_exchange', type='fanout')
        channel.exchange_types = {'fanout': mock_exchange}

        channel._queue_bind(exchange, routing_key, pattern, queue)

        channel._create_topic.assert_called_once_with(
            channel.project_id, exchange, 600
        )
        channel._create_subscription.assert_called_once_with(
            topic_path='topic_path',
            subscription_path=subscription_path,
            filter_args={},
            msg_retention=600,
        )
        assert channel.entity_name(queue) in channel._queue_cache
        assert subscription_path in channel._tmp_subscriptions
        assert exchange in channel._fanout_exchanges

    def test_queue_bind_not_implemented(self, channel):
        exchange = 'test_exchange'
        routing_key = 'test_routing_key'
        pattern = 'test_pattern'
        queue = 'test_queue'
        channel.typeof = MagicMock(return_value=MagicMock(type='unsupported'))

        with pytest.raises(NotImplementedError):
            channel._queue_bind(exchange, routing_key, pattern, queue)

    def test_create_topic(self, channel):
        channel.project_id = "project_id"
        topic_id = "topic_id"
        channel._is_topic_exists = MagicMock(return_value=False)
        channel.publisher.topic_path = MagicMock(return_value="topic_path")
        channel.publisher.create_topic = MagicMock()
        result = channel._create_topic(channel.project_id, topic_id)
        assert result == "topic_path"
        channel.publisher.create_topic.assert_called_once()

        channel._create_topic(
            channel.project_id, topic_id, message_retention_duration=10
        )
        assert (
            dict(
                request={
                    'name': 'topic_path',
                    'message_retention_duration': timedelta(seconds=10),
                }
            )
            in channel.publisher.create_topic.call_args
        )
        channel.publisher.create_topic.side_effect = AlreadyExists(
            "test_error"
        )
        channel._create_topic(
            channel.project_id, topic_id, message_retention_duration=10
        )

    def test_is_topic_exists(self, channel):
        topic_path = "projects/project-id/topics/test_topic"

        result = channel._is_topic_exists(topic_path)

        assert result is True
        channel.publisher.get_topic.assert_called_once_with(
            request={"topic": topic_path}
        )

    def test_is_topic_not_exists(self, channel):
        topic_path = "projects/project-id/topics/test_topic"
        channel.publisher.get_topic.side_effect = NotFound("not found")

        result = channel._is_topic_exists(topic_path)

        assert result is False
        channel.publisher.get_topic.assert_called_once_with(
            request={"topic": topic_path}
        )

    def test_create_subscription(self, channel):
        channel.project_id = "project_id"
        topic_id = "topic_id"
        subscription_path = "subscription_path"
        topic_path = "topic_path"
        channel.ack_deadline_seconds = 240
        channel.expiration_seconds = 86400
        channel.enable_exactly_once_delivery = False
        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel.publisher.topic_path = MagicMock(return_value=topic_path)
        channel.subscriber.create_subscription = MagicMock()
        result = channel._create_subscription(
            project_id=channel.project_id,
            topic_id=topic_id,
            subscription_path=subscription_path,
            topic_path=topic_path,
        )
        assert result == subscription_path
        channel.subscriber.create_subscription.assert_called_once()
        request = channel.subscriber.create_subscription.call_args.kwargs[
            'request'
        ]
        assert request['expiration_policy']['ttl'] == timedelta(seconds=86400)
        assert request['message_retention_duration'] == timedelta(
            seconds=86400
        )

    def test_create_subscription_coerces_string_msg_retention(self, channel):
        """String retention seconds become timedelta, not \"Ns\" strings."""
        channel.project_id = "project_id"
        channel.ack_deadline_seconds = 60
        channel.expiration_seconds = 120.0
        channel.enable_exactly_once_delivery = False
        channel.subscriber.create_subscription = MagicMock()
        channel._create_subscription(
            project_id=channel.project_id,
            topic_id="topic_id",
            subscription_path="subscription_path",
            topic_path="topic_path",
            msg_retention='90',
        )
        request = channel.subscriber.create_subscription.call_args.kwargs[
            'request'
        ]
        assert request['message_retention_duration'] == timedelta(seconds=90)
        assert request['expiration_policy']['ttl'] == timedelta(seconds=120)

    def test_expiration_seconds_accepts_string(self, channel):
        """Env-style transport options may pass seconds as a string."""
        with patch.object(
            type(channel), 'transport_options',
            new_callable=PropertyMock,
            return_value={'expiration_seconds': '3600'},
        ):
            # cached_property: clear if already evaluated
            channel.__dict__.pop('expiration_seconds', None)
            assert channel.expiration_seconds == 3600.0

    def test_expiration_seconds_invalid_falls_back_to_default(self, channel):
        with patch.object(
            type(channel), 'transport_options',
            new_callable=PropertyMock,
            return_value={'expiration_seconds': 'not-a-number'},
        ):
            channel.__dict__.pop('expiration_seconds', None)
            assert channel.expiration_seconds == float(
                channel.default_expiration_seconds
            )

    def test_create_topic_coerces_string_retention(self, channel):
        channel.project_id = "project_id"
        topic_id = "topic_id"
        channel._is_topic_exists = MagicMock(return_value=False)
        channel.publisher.topic_path = MagicMock(return_value="topic_path")
        channel.publisher.create_topic = MagicMock()
        channel._create_topic(
            channel.project_id, topic_id, message_retention_duration='10'
        )
        assert (
            dict(
                request={
                    'name': 'topic_path',
                    'message_retention_duration': timedelta(seconds=10),
                }
            )
            in channel.publisher.create_topic.call_args
        )

    def test_create_subscription_protobuf_compat(self):

        request = {
            'name': 'projects/my_project/subscriptions/kombu-1111-2222',
            'topic': 'projects/jether-fox/topics/reply.celery.pidbox',
            'ack_deadline_seconds': 240,
            'expiration_policy': {
                'ttl': timedelta(seconds=86400)
            },
            'message_retention_duration': timedelta(seconds=86400),
            'filter': 'attributes.routing_key="1111-2222"',
        }
        subscription = Subscription(request)
        assert subscription.expiration_policy.ttl.total_seconds() == 86400
        assert (
            subscription.message_retention_duration.total_seconds() == 86400
        )

    def test_create_subscription_updates_when_exists(self, channel):
        """Subscription settings are updated when the subscription exists."""
        channel.project_id = "project_id"
        topic_id = "topic_id"
        subscription_path = "subscription_path"
        topic_path = "topic_path"
        channel.ack_deadline_seconds = 60
        channel.expiration_seconds = 86400
        channel.enable_exactly_once_delivery = True

        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel.publisher.topic_path = MagicMock(return_value=topic_path)
        channel.subscriber.create_subscription = MagicMock(
            side_effect=AlreadyExists("Subscription exists")
        )
        channel.subscriber.update_subscription = MagicMock()

        result = channel._create_subscription(
            project_id=channel.project_id,
            topic_id=topic_id,
            subscription_path=subscription_path,
            topic_path=topic_path,
        )

        assert result == subscription_path
        channel.subscriber.create_subscription.assert_called_once()
        channel.subscriber.update_subscription.assert_called_once()
        update_call = channel.subscriber.update_subscription.call_args[1]
        assert 'subscription' in update_call['request']
        assert 'update_mask' in update_call['request']

        subscription = update_call['request']['subscription']
        assert subscription.name == subscription_path
        assert subscription.topic == topic_path
        assert subscription.ack_deadline_seconds == 60
        assert subscription.expiration_policy.ttl.total_seconds() == 86400
        assert subscription.message_retention_duration.total_seconds() == 86400
        assert subscription.enable_exactly_once_delivery is True

        update_mask_paths = update_call['request']['update_mask'].paths
        assert 'ack_deadline_seconds' in update_mask_paths
        assert 'expiration_policy.ttl' in update_mask_paths
        assert 'message_retention_duration' in update_mask_paths
        assert 'enable_exactly_once_delivery' in update_mask_paths

    def test_create_subscription_with_filter(self, channel):
        """Filter is included in update mask when present."""
        channel.project_id = "project_id"
        topic_id = "topic_id"
        subscription_path = "subscription_path"
        topic_path = "topic_path"
        channel.enable_exactly_once_delivery = False
        filter_args = {'filter': 'attributes.routing_key="test"'}

        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel.publisher.topic_path = MagicMock(return_value=topic_path)
        channel.subscriber.create_subscription = MagicMock(
            side_effect=AlreadyExists("Subscription exists")
        )
        channel.subscriber.update_subscription = MagicMock()

        channel._create_subscription(
            project_id=channel.project_id,
            topic_id=topic_id,
            subscription_path=subscription_path,
            topic_path=topic_path,
            filter_args=filter_args,
        )

        channel.subscriber.update_subscription.assert_called_once()
        update_call = channel.subscriber.update_subscription.call_args[1]
        update_mask_paths = update_call['request']['update_mask'].paths
        assert 'filter' in update_mask_paths

    def test_create_subscription_handles_update_failure_gracefully(self, channel):
        """Update failures must not crash the worker."""
        channel.project_id = "project_id"
        topic_id = "topic_id"
        subscription_path = "subscription_path"
        topic_path = "topic_path"
        channel.enable_exactly_once_delivery = False

        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel.publisher.topic_path = MagicMock(return_value=topic_path)
        channel.subscriber.create_subscription = MagicMock(
            side_effect=AlreadyExists("Subscription exists")
        )
        channel.subscriber.update_subscription = MagicMock(
            side_effect=GoogleAPICallError("API Error")
        )

        result = channel._create_subscription(
            project_id=channel.project_id,
            topic_id=topic_id,
            subscription_path=subscription_path,
            topic_path=topic_path,
        )

        assert result == subscription_path
        channel.subscriber.update_subscription.assert_called_once()

    def test_delete(self, channel):
        queue = "test_queue"
        subscription_path = "projects/project-id/subscriptions/test_queue"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id=queue,
            subscription_path=subscription_path,
        )
        channel.subscriber = MagicMock()
        channel._queue_cache[channel.entity_name(queue)] = qdesc

        channel._delete(queue)

        channel.subscriber.delete_subscription.assert_called_once_with(
            request={"subscription": subscription_path}
        )
        assert queue not in channel._queue_cache

    def test_put(self, channel):
        queue = "test_queue"
        message = {
            "properties": {"delivery_info": {"routing_key": "test_key"}}
        }
        channel.entity_name = MagicMock(return_value=queue)
        channel._queue_cache[channel.entity_name(queue)] = QueueDescriptor(
            name=queue,
            topic_path="topic_path",
            subscription_id=queue,
            subscription_path="subscription_path",
        )
        channel._get_routing_key = MagicMock(return_value="test_key")
        channel.publisher.publish = MagicMock()
        channel.retry_timeout_seconds = 300
        channel._put(queue, message)
        channel.publisher.publish.assert_called_once_with(
            "topic_path",
            ANY,
            routing_key="test_key",
            retry=ANY,
        )
        call_kwargs = channel.publisher.publish.call_args[1]
        assert isinstance(call_kwargs['retry'], Retry)
        assert call_kwargs['retry']._timeout == 300

    def test_put_uses_custom_retry_timeout(self, channel):
        queue = "test_queue"
        message = {
            "properties": {"delivery_info": {"routing_key": "test_key"}}
        }
        channel.entity_name = MagicMock(return_value=queue)
        channel._queue_cache[channel.entity_name(queue)] = QueueDescriptor(
            name=queue,
            topic_path="topic_path",
            subscription_id=queue,
            subscription_path="subscription_path",
        )
        channel._get_routing_key = MagicMock(return_value="test_key")
        channel.publisher.publish = MagicMock()
        channel.retry_timeout_seconds = 60
        channel._put(queue, message)
        call_kwargs = channel.publisher.publish.call_args[1]
        assert isinstance(call_kwargs['retry'], Retry)
        assert call_kwargs['retry']._timeout == 60

    def test_put_fanout(self, channel):
        exchange = "test_exchange"
        message = {
            "properties": {"delivery_info": {"routing_key": "test_key"}}
        }
        routing_key = "test_key"

        channel._lookup = MagicMock()
        channel.publisher.topic_path = MagicMock(return_value="topic_path")
        channel.publisher.publish = MagicMock()

        channel._put_fanout(exchange, message, routing_key)

        channel._lookup.assert_called_once_with(exchange, routing_key)
        channel.publisher.topic_path.assert_called_once_with(
            channel.project_id, exchange
        )
        assert 'topic_path', (
            b'{"properties": {"delivery_info": {"routing_key": "test_key"}}}'
            in channel.publisher.publish.call_args
        )

    def test_get(self, channel):
        queue = "test_queue"
        channel.entity_name = MagicMock(return_value=queue)
        channel._queue_cache[queue] = QueueDescriptor(
            name=queue,
            topic_path="topic_path",
            subscription_id=queue,
            subscription_path="subscription_path",
        )
        channel.subscriber.pull = MagicMock(
            return_value=MagicMock(
                received_messages=[
                    MagicMock(
                        ack_id="ack_id",
                        message=MagicMock(
                            data=b'{"properties": '
                            b'{"delivery_info": '
                            b'{"exchange": "exchange"},"delivery_mode": 1}}'
                        ),
                    )
                ]
            )
        )
        channel.subscriber.acknowledge = MagicMock()
        payload = channel._get(queue)
        assert (
            payload["properties"]["delivery_info"]["exchange"] == "exchange"
        )
        channel.subscriber.pull.side_effect = DeadlineExceeded("test_error")
        with pytest.raises(Empty):
            channel._get(queue)

    def test_get_bulk(self, channel):
        queue = "test_queue"
        subscription_path = "projects/project-id/subscriptions/test_queue"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id=queue,
            subscription_path=subscription_path,
        )
        channel._queue_cache[channel.entity_name(queue)] = qdesc

        data = b'{"properties": {"delivery_info": {"exchange": "exchange"}}}'
        received_message = MagicMock(
            ack_id="ack_id",
            message=MagicMock(data=data),
        )
        channel.subscriber.pull = MagicMock(
            return_value=MagicMock(received_messages=[received_message])
        )
        channel.bulk_max_messages = 10
        channel._is_auto_ack = MagicMock(return_value=True)
        channel._do_ack = MagicMock()
        channel.qos.can_consume_max_estimate = MagicMock(return_value=None)
        queue, payloads = channel._get_bulk(queue, timeout=10)

        assert len(payloads) == 1
        assert (
            payloads[0]["properties"]["delivery_info"]["exchange"]
            == "exchange"
        )
        channel._do_ack.assert_called_once_with(["ack_id"], subscription_path)

        channel.subscriber.pull.side_effect = DeadlineExceeded("test_error")
        with pytest.raises(Empty):
            channel._get_bulk(queue, timeout=10)

    def test_lookup(self, channel):
        exchange = "test_exchange"
        routing_key = "test_key"
        default = None

        channel.connection = MagicMock()
        channel.state.exchanges = {exchange: {"type": "direct"}}
        channel.typeof = MagicMock(
            return_value=MagicMock(lookup=MagicMock(return_value=["queue1"]))
        )
        channel.get_table = MagicMock(return_value="table")

        result = channel._lookup(exchange, routing_key, default)

        channel.typeof.return_value.lookup.assert_called_once_with(
            "table", exchange, routing_key, default
        )
        assert result == ["queue1"]

        # Test the case where no queues are bound to the exchange
        channel.typeof.return_value.lookup.return_value = None
        channel.queue_bind = MagicMock()

        result = channel._lookup(exchange, routing_key, default)

        channel.queue_bind.assert_called_once_with(
            exchange, exchange, routing_key
        )
        assert result == [exchange]

    @patch.dict(os.environ, {}, clear=False)
    @patch('kombu.transport.gcpubsub.monitoring_v3')
    @patch('kombu.transport.gcpubsub.query.Query')
    def test_size(self, mock_query, mock_monitor, channel):
        # Ensure emulator env var is not set so we test the real path
        os.environ.pop('PUBSUB_EMULATOR_HOST', None)
        queue = "test_queue"
        subscription_id = "test_subscription"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id=subscription_id,
            subscription_path="projects/project-id/subscriptions/test_subscription",  # E501
        )
        channel._queue_cache[channel.entity_name(queue)] = qdesc

        mock_query_result = MagicMock()
        mock_query_result.select_resources.return_value = [
            MagicMock(points=[MagicMock(value=MagicMock(int64_value=5))])
        ]
        mock_query.return_value = mock_query_result
        size = channel._size(queue)
        assert size == 5

        # Test the case where the queue is not in the cache
        size = channel._size("non_existent_queue")
        assert size == 0

        # Test the case where the query raises PermissionDenied
        mock_item = MagicMock()
        mock_item.points.__getitem__.side_effect = PermissionDenied(
            'test_error'
        )
        mock_query_result.select_resources.return_value = [mock_item]
        size = channel._size(queue)
        assert size == -1

    @patch.dict(os.environ, {"PUBSUB_EMULATOR_HOST": "localhost:8085"})
    @patch('kombu.transport.gcpubsub.query.Query')
    def test_size_with_emulator(self, mock_query, channel):
        queue = "test_queue"
        subscription_id = "test_subscription"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id=subscription_id,
            subscription_path="projects/project-id/subscriptions/test_subscription",  # E501
        )
        channel._queue_cache[channel.entity_name(queue)] = qdesc

        size = channel._size(queue)

        assert size == -1
        # Verify the monitoring query API was never accessed
        mock_query.assert_not_called()

    def test_basic_ack(self, channel):
        delivery_tag = "test_delivery_tag"
        ack_id = "test_ack_id"
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel._queue_cache[queue] = qdesc

        delivery_info = {
            'gcpubsub_message': {
                'queue': queue,
                'ack_id': ack_id,
                'subscription_path': subscription_path,
            }
        }
        channel.qos.get = MagicMock(
            return_value=MagicMock(delivery_info=delivery_info)
        )
        channel._do_ack = MagicMock()

        channel.basic_ack(delivery_tag)

        channel._do_ack.assert_called_once_with([ack_id], subscription_path)
        assert ack_id not in qdesc.unacked_ids

    def test_do_ack(self, channel):
        ack_ids = ["ack_id1", "ack_id2"]
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        channel.subscriber = MagicMock()

        channel._do_ack(ack_ids, subscription_path)
        assert subscription_path, (
            ack_ids in channel.subscriber.acknowledge.call_args
        )

    def test_purge(self, channel):
        queue = "test_queue"
        subscription_path = f"projects/project-id/subscriptions/{queue}"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        channel.subscriber = MagicMock()

        with patch.object(channel, '_size', return_value=10), patch(
            'kombu.transport.gcpubsub.datetime.datetime'
        ) as dt_mock:
            dt_mock.now.return_value = datetime(2021, 1, 1)
            result = channel._purge(queue)
            assert result == 10
            channel.subscriber.seek.assert_called_once_with(
                request={
                    "subscription": subscription_path,
                    "time": datetime(2021, 1, 1),
                }
            )

        # Test the case where the queue is not in the cache
        result = channel._purge("non_existent_queue")
        assert result is None

    def test_extend_unacked_deadline(self, channel):
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        ack_ids = ["ack_id1", "ack_id2"]
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel.transport_options = {"ack_deadline_seconds": 240}
        channel.ack_modify_batch_size = _ACK_MODIFY_BATCH_SIZE_DEFAULT
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        qdesc.unacked_ids.extend(ack_ids)

        channel._stop_extender.wait = MagicMock(side_effect=[False, True])
        channel.subscriber.modify_ack_deadline = MagicMock()

        channel._extend_unacked_deadline()

        channel.subscriber.modify_ack_deadline.assert_called_once_with(
            request={
                "subscription": subscription_path,
                "ack_ids": ack_ids,
                "ack_deadline_seconds": 240,
            }
        )
        for _ in ack_ids:
            qdesc.unacked_ids.pop()
        channel._stop_extender.wait = MagicMock(side_effect=[False, True])
        modify_ack_deadline_calls = (
            channel.subscriber.modify_ack_deadline.call_count
        )
        channel._extend_unacked_deadline()
        assert (
            channel.subscriber.modify_ack_deadline.call_count
            == modify_ack_deadline_calls
        )

    def test_extend_unacked_deadline_handles_exception(self, channel):
        """Test that exceptions in modify_ack_deadline don't crash the thread."""
        # Given: A queue with unacked messages and modify_ack_deadline raises exception
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        ack_ids = ["ack_id1", "ack_id2"]
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel.transport_options = {"ack_deadline_seconds": 240}
        channel.ack_modify_batch_size = _ACK_MODIFY_BATCH_SIZE_DEFAULT
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        qdesc.unacked_ids.extend(ack_ids)
        channel._stop_extender.wait = MagicMock(side_effect=[False, False, True])
        channel.subscriber.modify_ack_deadline = MagicMock(
            side_effect=[Exception("Test error"), None]
        )

        # When: The deadline extension thread runs
        with patch('kombu.transport.gcpubsub.logger') as mock_logger:
            channel._extend_unacked_deadline()

            # Then: The thread continues processing and logs the error
            assert channel.subscriber.modify_ack_deadline.call_count == 2
            mock_logger.error.assert_called_once()
            error_call_args = mock_logger.error.call_args
            assert 'failed to extend ack deadline' in error_call_args[0][0]
            assert error_call_args[1]['exc_info'] is True

    @pytest.mark.parametrize(
        "exception_class,exception_message",
        [
            (DeadlineExceeded, "Timeout"),
            (PermissionDenied, "Access denied"),
        ],
    )
    def test_extend_unacked_deadline_handles_specific_exceptions(
        self, channel, exception_class, exception_message
    ):
        """Test handling of specific exception types."""
        # Given: A queue with unacked messages and modify_ack_deadline raises an exception
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        ack_ids = ["ack_id1"]
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel.transport_options = {"ack_deadline_seconds": 240}
        channel.ack_modify_batch_size = _ACK_MODIFY_BATCH_SIZE_DEFAULT
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        qdesc.unacked_ids.extend(ack_ids)
        channel._stop_extender.wait = MagicMock(side_effect=[False, True])
        channel.subscriber.modify_ack_deadline = MagicMock(
            side_effect=exception_class(exception_message)
        )

        # When: The deadline extension thread runs
        with patch('kombu.transport.gcpubsub.logger') as mock_logger:
            channel._extend_unacked_deadline()

            # Then: The error is logged appropriately
            mock_logger.error.assert_called_once()
            error_call_args = mock_logger.error.call_args
            assert 'failed to extend ack deadline' in error_call_args[0][0]

    def test_extend_unacked_deadline_continues_after_exception(self, channel):
        """Test that the thread continues processing other queues after exception."""
        # Given: Two queues with unacked messages, first raises exception, second succeeds
        queue1 = "test_queue1"
        queue2 = "test_queue2"
        subscription_path1 = (
            "projects/project-id/subscriptions/test_subscription1"
        )
        subscription_path2 = (
            "projects/project-id/subscriptions/test_subscription2"
        )
        ack_ids = ["ack_id1"]

        qdesc1 = QueueDescriptor(
            name=queue1,
            topic_path="projects/project-id/topics/test_topic1",
            subscription_id="test_subscription1",
            subscription_path=subscription_path1,
        )
        qdesc2 = QueueDescriptor(
            name=queue2,
            topic_path="projects/project-id/topics/test_topic2",
            subscription_id="test_subscription2",
            subscription_path=subscription_path2,
        )

        channel.transport_options = {"ack_deadline_seconds": 240}
        channel.ack_modify_batch_size = _ACK_MODIFY_BATCH_SIZE_DEFAULT
        channel._queue_cache[channel.entity_name(queue1)] = qdesc1
        channel._queue_cache[channel.entity_name(queue2)] = qdesc2
        qdesc1.unacked_ids.extend(ack_ids)
        qdesc2.unacked_ids.extend(ack_ids)
        channel._stop_extender.wait = MagicMock(side_effect=[False, True])

        call_count = [0]

        def modify_side_effect(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                raise Exception("First queue error")
            return None

        channel.subscriber.modify_ack_deadline = MagicMock(
            side_effect=modify_side_effect
        )

        # When: The deadline extension thread runs
        with patch('kombu.transport.gcpubsub.logger'):
            channel._extend_unacked_deadline()

            # Then: Both queues are processed despite the first one failing
            assert channel.subscriber.modify_ack_deadline.call_count == 2

    def test_get_assigns_unique_delivery_tag(self, channel):
        queue = "test_queue"
        channel.entity_name = MagicMock(return_value=queue)
        channel._queue_cache[queue] = QueueDescriptor(
            name=queue,
            topic_path="topic_path",
            subscription_id=queue,
            subscription_path="subscription_path",
        )
        original_tag = "original-publish-time-tag"
        data = (
            b'{"properties": {"delivery_tag": "' + original_tag.encode()
            + b'", "delivery_info": {"exchange": "ex"}, "delivery_mode": 1}}'
        )
        channel.subscriber.pull = MagicMock(
            return_value=MagicMock(
                received_messages=[
                    MagicMock(
                        ack_id="ack_A1",
                        message=MagicMock(data=data, message_id="m1"),
                    )
                ]
            )
        )
        channel.subscriber.acknowledge = MagicMock()

        payload1 = channel._get(queue)
        tag1 = payload1['properties']['delivery_tag']
        assert tag1 != original_tag

        channel.subscriber.pull = MagicMock(
            return_value=MagicMock(
                received_messages=[
                    MagicMock(
                        ack_id="ack_A2",
                        message=MagicMock(data=data, message_id="m1"),
                    )
                ]
            )
        )
        payload2 = channel._get(queue)
        tag2 = payload2['properties']['delivery_tag']
        assert tag2 != original_tag
        assert tag1 != tag2

    def test_get_bulk_assigns_unique_delivery_tags(self, channel):
        queue = "test_queue"
        subscription_path = "projects/p/subscriptions/test_queue"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/p/topics/t",
            subscription_id=queue,
            subscription_path=subscription_path,
        )
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        original_tag = "same-tag"
        data = (
            b'{"properties": {"delivery_tag": "' + original_tag.encode()
            + b'", "delivery_info": {"exchange": "ex"}, "delivery_mode": 2}}'
        )
        channel.subscriber.pull = MagicMock(
            return_value=MagicMock(
                received_messages=[
                    MagicMock(
                        ack_id="ack1",
                        message=MagicMock(data=data, message_id="m1"),
                    ),
                    MagicMock(
                        ack_id="ack2",
                        message=MagicMock(data=data, message_id="m1"),
                    ),
                ]
            )
        )
        channel.bulk_max_messages = 10
        channel._is_auto_ack = MagicMock(return_value=False)
        channel.qos.can_consume_max_estimate = MagicMock(return_value=None)

        with patch.object(
            channel, "_next_delivery_tag", side_effect=["det-tag-1", "det-tag-2"]
        ):
            _queue, payloads = channel._get_bulk(queue, timeout=10)
        tags = [p['properties']['delivery_tag'] for p in payloads]
        assert tags == ["det-tag-1", "det-tag-2"]
        assert tags[0] != original_tag
        assert tags[1] != original_tag

    def test_redelivery_ack_uses_correct_ack_id(self, channel):
        """Two deliveries of the same message get distinct delivery_tags.

        basic_ack for each delivery must use the correct ack_id.
        """
        queue = "test_queue"
        subscription_path = "projects/p/subscriptions/q"
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/p/topics/t",
            subscription_id=queue,
            subscription_path=subscription_path,
        )
        channel._queue_cache[queue] = qdesc
        channel.entity_name = MagicMock(return_value=queue)

        from kombu.transport.virtual.base import QoS

        qos = QoS(channel, prefetch_count=10)
        channel.qos = qos

        original_tag = "publish-tag"
        data = (
            b'{"properties": {"delivery_tag": "' + original_tag.encode()
            + b'", "delivery_info": {"exchange": "ex"}, "delivery_mode": 2}}'
        )

        def make_pull(ack_id):
            return MagicMock(
                received_messages=[
                    MagicMock(
                        ack_id=ack_id,
                        message=MagicMock(data=data, message_id="m1"),
                    )
                ]
            )

        with patch.object(
            channel,
            "_next_delivery_tag",
            side_effect=["det-tag-1", "det-tag-2"],
        ):
            channel.subscriber.pull = MagicMock(return_value=make_pull("ack_A1"))
            payload1 = channel._get(queue)
            msg1 = channel.Message(payload1, channel=channel)
            qos.append(msg1, msg1.delivery_tag)

            channel.subscriber.pull = MagicMock(return_value=make_pull("ack_A2"))
            payload2 = channel._get(queue)
            msg2 = channel.Message(payload2, channel=channel)
            qos.append(msg2, msg2.delivery_tag)

        assert msg1.delivery_tag != msg2.delivery_tag
        assert len(qos._delivered) == 2

        channel._do_ack = MagicMock()
        channel.basic_ack(msg1.delivery_tag)
        channel._do_ack.assert_called_once_with(["ack_A1"], subscription_path)

        channel._do_ack.reset_mock()
        channel.basic_ack(msg2.delivery_tag)
        channel._do_ack.assert_called_once_with(["ack_A2"], subscription_path)

    def test_extend_unacked_deadline_batches_requests(self, channel):
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        n_ids = _ACK_MODIFY_BATCH_SIZE_DEFAULT + 50
        ack_ids = [f"ack_{i}" for i in range(n_ids)]
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel.transport_options = {"ack_deadline_seconds": 240}
        channel.ack_modify_batch_size = _ACK_MODIFY_BATCH_SIZE_DEFAULT
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        qdesc.unacked_ids.extend(ack_ids)

        channel._stop_extender.wait = MagicMock(side_effect=[False, True])
        channel.subscriber.modify_ack_deadline = MagicMock()

        channel._extend_unacked_deadline()

        assert channel.subscriber.modify_ack_deadline.call_count == 2
        first_call = channel.subscriber.modify_ack_deadline.call_args_list[0]
        second_call = channel.subscriber.modify_ack_deadline.call_args_list[1]
        assert len(first_call[1]['request']['ack_ids']) == _ACK_MODIFY_BATCH_SIZE_DEFAULT
        assert len(second_call[1]['request']['ack_ids']) == 50

    def test_extend_unacked_deadline_custom_batch_size(self, channel):
        """transport_options['ack_modify_batch_size'] overrides the default."""
        queue = "test_queue"
        subscription_path = (
            "projects/project-id/subscriptions/test_subscription"
        )
        custom_batch = 3
        ack_ids = [f"ack_{i}" for i in range(7)]
        qdesc = QueueDescriptor(
            name=queue,
            topic_path="projects/project-id/topics/test_topic",
            subscription_id="test_subscription",
            subscription_path=subscription_path,
        )
        channel.transport_options = {
            "ack_deadline_seconds": 240,
            "ack_modify_batch_size": custom_batch,
        }
        channel.__dict__.pop("ack_modify_batch_size", None)
        channel._queue_cache[channel.entity_name(queue)] = qdesc
        qdesc.unacked_ids.extend(ack_ids)

        channel._stop_extender.wait = MagicMock(side_effect=[False, True])
        channel.subscriber.modify_ack_deadline = MagicMock()

        channel._extend_unacked_deadline()

        assert channel.subscriber.modify_ack_deadline.call_count == 3
        calls = channel.subscriber.modify_ack_deadline.call_args_list
        assert len(calls[0][1]['request']['ack_ids']) == 3
        assert len(calls[1][1]['request']['ack_ids']) == 3
        assert len(calls[2][1]['request']['ack_ids']) == 1

    def test_after_reply_message_received(self, channel):
        queue = 'test-queue'
        subscription_path = f'projects/test-project/subscriptions/{queue}'

        channel.subscriber.subscription_path.return_value = subscription_path
        channel.after_reply_message_received(queue)

        # Check that the subscription path is added to _tmp_subscriptions
        assert subscription_path in channel._tmp_subscriptions

    def test_subscriber(self, channel):
        assert channel.subscriber

    def test_publisher(self, channel):
        assert channel.publisher

    def test_transport_options(self, channel):
        assert channel.transport_options

    def test_bulk_max_messages_default(self, channel):
        assert channel.bulk_max_messages == channel.transport_options.get(
            'bulk_max_messages'
        )

    @pytest.mark.parametrize(
        "transport_options,expected_value",
        [
            ({}, False),  # default
            ({'enable_exactly_once_delivery': True}, True),  # enabled
            ({'enable_exactly_once_delivery': False}, False),  # disabled
        ],
    )
    def test_enable_exactly_once_delivery(
        self, channel, transport_options, expected_value
    ):
        """Test enable_exactly_once_delivery property with different configurations."""
        # Given: A channel with specific transport_options
        with patch.object(
            type(channel), 'transport_options',
            new_callable=PropertyMock, return_value=transport_options
        ):
            # When: Accessing the enable_exactly_once_delivery property
            # Then: It should return the expected value
            assert channel.enable_exactly_once_delivery is expected_value

    @pytest.mark.parametrize(
        "enable_exactly_once,expected_value",
        [
            (None, False),  # default behaviour
            (True, True),  # with exactly-once delivery
            (False, False),  # without exactly-once delivery
        ],
    )
    def test_create_subscription_exactly_once_delivery(
        self, channel, enable_exactly_once, expected_value
    ):
        """Test that create_subscription correctly handles exactly-once delivery setting."""
        # Given: A channel with specified exactly-once delivery configuration
        channel.project_id = "project_id"
        topic_id = "topic_id"
        subscription_path = "subscription_path"
        topic_path = "topic_path"

        channel.subscriber.subscription_path = MagicMock(
            return_value=subscription_path
        )
        channel.publisher.topic_path = MagicMock(return_value=topic_path)
        channel.subscriber.create_subscription = MagicMock()

        transport_opts = {
            'ack_deadline_seconds': 240,
            'expiration_seconds': 86400,
        }
        if enable_exactly_once is not None:
            transport_opts['enable_exactly_once_delivery'] = enable_exactly_once

        with patch.object(
            type(channel), 'transport_options',
            new_callable=PropertyMock,
            return_value=transport_opts
        ):
            # When: Creating a subscription
            result = channel._create_subscription(
                project_id=channel.project_id,
                topic_id=topic_id,
                subscription_path=subscription_path,
                topic_path=topic_path,
            )

            # Then: The subscription should be created with correct exactly-once delivery setting
            assert result == subscription_path
            channel.subscriber.create_subscription.assert_called_once()
            call_args = channel.subscriber.create_subscription.call_args
            request_config = call_args[1]['request']
            assert request_config['enable_exactly_once_delivery'] is expected_value

    def test_close(self, channel):
        channel._tmp_subscriptions = {'sub1', 'sub2'}
        channel._n_channels.dec.return_value = 0

        mock_join = channel.connection._unacked_extender.join
        with patch(
            'kombu.transport.virtual.Channel.close'
        ) as mock_super_close:
            channel.close()

            channel.subscriber.delete_subscription.assert_has_calls(
                [
                    call(request={"subscription": 'sub1'}),
                    call(request={"subscription": 'sub2'}),
                ],
                any_order=True,
            )
            channel._stop_extender.set.assert_called_once()
            mock_join.assert_called_once()
            mock_super_close.assert_called_once()


class test_ConnectionState:
    """State must not leak from one Connection to another."""

    @pytest.fixture(autouse=True)
    def clients(self, monkeypatch):
        # Keeps _size() from creating a real monitoring client.
        monkeypatch.setenv('PUBSUB_EMULATOR_HOST', 'localhost:0')
        monkeypatch.setattr(Channel, '_known_queues', {}, raising=False)

        def path(kind):
            return lambda project, name: f'projects/{project}/{kind}/{name}'

        with patch(
            'kombu.transport.gcpubsub.SubscriberClient'
        ) as subscriber, patch(
            'kombu.transport.gcpubsub.PublisherClient'
        ) as publisher:
            subscriber.side_effect = lambda: MagicMock(
                subscription_path=path('subscriptions')
            )
            publisher.side_effect = lambda: MagicMock(
                topic_path=path('topics')
            )
            yield

    @pytest.fixture
    def connect(self):
        connections = []

        def _connect(project, **options):
            connection = Connection(
                f'gcpubsub://projects/{project}', transport_options=options
            )
            connections.append(connection)
            return connection

        yield _connect
        for connection in connections:
            connection.close()

    def test_queue_cache_not_shared(self, connect):
        queue = Queue('jobs', Exchange('jobs', 'direct'), routing_key='jobs')
        first = connect('p1').channel()
        second = connect('p2').channel()
        queue(first).declare()
        queue(second).declare()

        Producer(first, queue.exchange, routing_key='jobs').publish('x')

        topic = first.publisher.publish.call_args.args[0]
        assert topic == 'projects/p1/topics/jobs'

    def test_queue_cache_shared_by_channels_of_connection(self, connect):
        queue = Queue('jobs', Exchange('jobs', 'direct'), routing_key='jobs')
        connection = connect('p1')
        first, second = connection.channel(), connection.channel()
        queue(first).declare()
        assert second._queue_cache is first._queue_cache
        assert 'kombu-jobs' in second._queue_cache

    @pytest.mark.parametrize('reconnect', [True, False])
    def test_publish_to_queue_declared_earlier(self, connect, reconnect):
        queue = Queue('early', Exchange('jobs', 'direct'), routing_key='early')
        connection = connect('p1')
        declaring = connection.channel()
        queue(declaring).declare()
        declaring._queue_cache['kombu-early'].unacked_ids.append('ack1')
        if reconnect:
            connection.collect()
        else:
            connection = connect('p1')
        channel = connection.channel()

        Producer(channel).publish('x', routing_key='early')

        topic = channel.publisher.publish.call_args.args[0]
        assert topic == 'projects/p1/topics/jobs'
        assert len(channel._queue_cache['kombu-early'].unacked_ids) == 0

    def test_queue_declared_anew_by_other_connection(self, connect):
        first, second = connect('p1').channel(), connect('p1').channel()
        old = Queue('moved', Exchange('old', 'direct'), routing_key='moved')
        new = Queue('moved', Exchange('new', 'direct'), routing_key='moved')
        old(first).declare()
        Producer(second).publish('x', routing_key='moved')
        old(first).delete()
        new(first).declare()

        Producer(second).publish('x', routing_key='moved')

        topics = [c.args[0] for c in second.publisher.publish.call_args_list]
        assert topics == ['projects/p1/topics/old', 'projects/p1/topics/new']

    def test_delete_queue_deleted_by_other_connection(self, connect):
        queue = Queue('gone', Exchange('jobs', 'direct'), routing_key='gone')
        first, second = connect('p1').channel(), connect('p1').channel()
        queue(first).declare()
        queue(second).declare()
        queue(first).delete()
        second.subscriber.delete_subscription.side_effect = NotFound('gone')

        queue(second).delete()

        assert 'kombu-gone' not in second._queue_cache
        with pytest.raises(KeyError):
            Producer(connect('p1').channel()).publish('x', routing_key='gone')

    def test_publish_does_not_use_queue_of_other_project(self, connect):
        queue = Queue('mine', Exchange('jobs', 'direct'), routing_key='mine')
        queue(connect('p1').channel()).declare()
        with pytest.raises(KeyError):
            Producer(connect('p2').channel()).publish('x', routing_key='mine')

    def test_fanout_exchanges_not_shared(self, connect):
        first = connect('p1').channel()
        second = connect('p2').channel()
        Queue('q', Exchange('events', 'fanout'))(second).declare()

        properties = {
            'delivery_info': {'exchange': 'events'}, 'delivery_mode': 2,
        }
        assert second._is_auto_ack(properties)
        assert second.connection.client.channel()._is_auto_ack(properties)
        assert not first._is_auto_ack(properties)

    @pytest.mark.parametrize('same_connection', [True, False])
    def test_close_keeps_subscriptions_of_other_channels(
        self, connect, same_connection
    ):
        connection = connect('p1')
        first = connection.channel()
        Queue('q', Exchange('events', 'fanout'))(first).declare()
        other = (connection if same_connection else connect('p1')).channel()

        other.close()
        other.subscriber.delete_subscription.assert_not_called()

        first.close()
        first.subscriber.delete_subscription.assert_called_once()

    def test_each_connection_extends_its_own_deadlines(self, connect):
        first = connect('p1', ack_deadline_seconds=240)
        second = connect('p2', ack_deadline_seconds=10)
        first.channel()
        channel = second.channel()
        extenders = [
            c.transport._unacked_extender for c in (first, second)
        ]
        assert extenders[0] is not extenders[1]
        assert all(extender.is_alive() for extender in extenders)

        second.channel()
        assert second.transport._unacked_extender is extenders[1]

        channel.close()
        assert extenders[1].is_alive()
        second.close()
        assert not extenders[1].is_alive()
        assert extenders[0].is_alive()

    def test_extender_restarts_after_last_channel_closed(self, connect):
        connection = connect('p1')
        connection.channel().close()
        assert not connection.transport._unacked_extender.is_alive()
        connection.channel()
        assert connection.transport._unacked_extender.is_alive()
        assert not connection.transport._stop_extender.is_set()

    def test_closing_channel_twice(self, connect):
        connection = connect('p1')
        first, second = connection.default_channel, connection.channel()
        extender = connection.transport._unacked_extender
        first.close()
        first.close()
        assert extender.is_alive()

        connection.close()
        assert second.closed
        assert not extender.is_alive()

    def test_extender_outlives_channel_that_started_it(self, connect):
        connection = connect('p1', ack_modify_batch_size=5)
        first, second = connection.channel(), connection.channel()
        extender = AckDeadlineExtender(first)
        first.close()
        Queue('late', Exchange('jobs', 'direct'))(second).declare()
        second._queue_cache['kombu-late'].unacked_ids.append('ack1')

        extender._stop_extender = MagicMock()
        extender._stop_extender.wait.side_effect = [False, True]
        Channel._extend_unacked_deadline(extender)

        extender.subscriber.modify_ack_deadline.assert_called_once()

    def test_extender_stops_when_connection_is_dropped(self):
        connection = Connection('gcpubsub://projects/p1')
        connection.channel()
        extender = connection.transport._unacked_extender
        del connection
        gc.collect()
        extender.join(timeout=5)
        assert not extender.is_alive()

    def test_second_binding_keeps_unacked_messages(self, connect):
        exchange = Exchange('jobs', 'direct')
        channel = connect('p1').channel()
        Queue('again', exchange, routing_key='a')(channel).declare()
        channel._queue_cache['kombu-again'].unacked_ids.append('ack1')
        Queue('again', exchange, routing_key='b')(channel).declare()
        assert list(channel._queue_cache['kombu-again'].unacked_ids) == ['ack1']

    def test_other_subscription_drops_unacked_messages(self, connect):
        first, second = connect('p1').channel(), connect('p1').channel()
        Queue('swap', Exchange('direct', 'direct'))(first).declare()
        first._queue_cache['kombu-swap'].unacked_ids.append('ack1')
        # A fanout queue has a subscription of its own.
        with patch.object(second, '_create_topic') as create_topic:
            create_topic.return_value = 'projects/p1/topics/direct'
            Queue('swap', Exchange('fanout', 'fanout'))(second).declare()

        qdesc = first._get_queue_descriptor('kombu-swap')

        assert qdesc.subscription_path != (
            'projects/p1/subscriptions/kombu-swap'
        )
        assert len(qdesc.unacked_ids) == 0

    def test_concurrent_first_use_shares_unacked_messages(self, connect):
        Queue('race', Exchange('jobs', 'direct'))(
            connect('p1').channel()
        ).declare()
        channel = connect('p1').channel()
        replace, barrier = dataclasses.replace, Barrier(2)

        def slow_replace(*args, **kwargs):
            # Both threads get here together, unless one holds the lock.
            with suppress(BrokenBarrierError):
                barrier.wait(timeout=0.2)
            return replace(*args, **kwargs)

        with patch(
            'kombu.transport.gcpubsub.dataclasses.replace', slow_replace
        ), ThreadPoolExecutor(2) as pool:
            first, second = pool.map(
                channel._get_queue_descriptor, ['kombu-race'] * 2
            )
        assert first.unacked_ids is second.unacked_ids

    def test_extender_survives_queue_declared_meanwhile(self, connect):
        channel = connect('p1').channel()
        for name in ('one', 'two'):
            Queue(name, Exchange('jobs', 'direct'))(channel).declare()
            channel._queue_cache[f'kombu-{name}'].unacked_ids.append(name)
        extender = AckDeadlineExtender(channel)
        extender._stop_extender = MagicMock()
        extender._stop_extender.wait.side_effect = [False, True]
        extender.subscriber.modify_ack_deadline.side_effect = lambda **_: (
            Queue('new', Exchange('jobs', 'direct'))(channel).declare()
        )

        Channel._extend_unacked_deadline(extender)

        assert extender.subscriber.modify_ack_deadline.call_count == 2

    def test_use_queue_declared_by_other_connection(self, connect):
        queue = Queue('theirs', Exchange('jobs', 'direct'))
        path = 'projects/p1/subscriptions/kombu-theirs'
        queue(connect('p1').channel()).declare()

        def channel():
            channel = connect('p1').channel()
            channel.subscriber.pull.return_value.received_messages = []
            return channel

        ch = channel()
        with pytest.raises(Empty):
            ch._get('theirs')
        assert ch.subscriber.pull.call_args.kwargs['request'][
            'subscription'] == path
        ch = channel()
        with pytest.raises(Empty):
            ch._get_bulk('theirs', timeout=1)
        assert ch.subscriber.pull.call_args.kwargs['request'][
            'subscription'] == path
        assert channel()._size('theirs') == -1
        ch = channel()
        ch._purge('theirs')
        assert ch.subscriber.seek.call_args.kwargs['request'][
            'subscription'] == path
        ch = channel()
        ch._delete('theirs')
        ch.subscriber.delete_subscription.assert_called_once_with(
            request={'subscription': path})

    def test_delete_queue_already_gone_on_server(self, connect):
        queue = Queue('expired', Exchange('jobs', 'direct'))
        channel = connect('p1').channel()
        queue(channel).declare()
        channel.subscriber.delete_subscription.side_effect = NotFound('gone')
        queue(channel).delete()
        assert 'kombu-expired' not in channel._queue_cache

    def test_publish_to_queue_deleted_by_other_connection(self, connect):
        queue = Queue('dead', Exchange('jobs', 'direct'), routing_key='dead')
        first, second = connect('p1').channel(), connect('p1').channel()
        queue(first).declare()
        queue(second).declare()
        queue(first).delete()
        with pytest.raises(KeyError):
            Producer(second).publish('x', routing_key='dead')
        assert second._size('dead') == 0

    def test_fanout_queue_declared_by_other_connection(self, connect):
        first, second = connect('p1').channel(), connect('p1').channel()
        Queue('q', Exchange('events', 'fanout'))(first).declare()
        assert second._get_queue_descriptor('kombu-q')
        assert 'events' in second._fanout_exchanges


@pytest.fixture
def transport():
    return Transport(client=MagicMock())


class test_Transport:
    def test_driver_version(self, transport):
        assert transport.driver_version()

    def test_as_uri(self, transport):
        result = transport.as_uri('gcpubsub://')
        assert result == 'gcpubsub://'

    def test_drain_events_timeout(self, transport):
        transport.polling_interval = 4
        with patch.object(
            transport, '_drain_from_active_queues', side_effect=Empty
        ), patch(
            'kombu.transport.gcpubsub.monotonic',
            side_effect=[0, 1, 2, 3, 4, 5],
        ), patch(
            'kombu.transport.gcpubsub.sleep'
        ) as mock_sleep:
            with pytest.raises(socket_timeout):
                transport.drain_events(None, timeout=3)
            mock_sleep.assert_called()

    def test_drain_events_no_timeout(self, transport):
        with patch.object(
            transport, '_drain_from_active_queues', side_effect=[Empty, None]
        ), patch(
            'kombu.transport.gcpubsub.monotonic', side_effect=[0, 1]
        ), patch(
            'kombu.transport.gcpubsub.sleep'
        ) as mock_sleep:
            transport.drain_events(None, timeout=None)
            mock_sleep.assert_called()

    def test_drain_events_polling_interval(self, transport):
        transport.polling_interval = 2
        with patch.object(
            transport, '_drain_from_active_queues', side_effect=[Empty, None]
        ), patch(
            'kombu.transport.gcpubsub.monotonic', side_effect=[0, 1, 2]
        ), patch(
            'kombu.transport.gcpubsub.sleep'
        ) as mock_sleep:
            transport.drain_events(None, timeout=5)
            mock_sleep.assert_called_with(2)

    def test_drain_from_active_queues_empty(self, transport):
        with patch.object(
            transport, '_rm_empty_bulk_requests'
        ) as mock_rm_empty, patch.object(
            transport, '_submit_get_bulk_requests'
        ) as mock_submit, patch(
            'kombu.transport.gcpubsub.wait', return_value=(set(), set())
        ) as mock_wait:
            with pytest.raises(Empty):
                transport._drain_from_active_queues(timeout=10)
            mock_rm_empty.assert_called_once()
            mock_submit.assert_called_once_with(timeout=10)
            mock_wait.assert_called_once()

    def test_drain_from_active_queues_done(self, transport):
        future = Future()
        future.set_result(('queue', [{'properties': {'delivery_info': {}}}]))

        with patch.object(
            transport, '_rm_empty_bulk_requests'
        ) as mock_rm_empty, patch.object(
            transport, '_submit_get_bulk_requests'
        ) as mock_submit, patch(
            'kombu.transport.gcpubsub.wait', return_value=({future}, set())
        ) as mock_wait, patch.object(
            transport, '_deliver'
        ) as mock_deliver:
            transport._callbacks = {'queue'}
            transport._drain_from_active_queues(timeout=10)
            mock_rm_empty.assert_called_once()
            mock_submit.assert_called_once_with(timeout=10)
            mock_wait.assert_called_once()
            mock_deliver.assert_called_once_with(
                {'properties': {'delivery_info': {}}}, 'queue'
            )

            mock_deliver_call_count = mock_deliver.call_count
            transport._callbacks = {}
            transport._drain_from_active_queues(timeout=10)
            assert mock_deliver_call_count == mock_deliver.call_count

    def test_drain_from_active_queues_exception(self, transport):
        future = Future()
        future.set_exception(Exception("Test exception"))

        with patch.object(
            transport, '_rm_empty_bulk_requests'
        ) as mock_rm_empty, patch.object(
            transport, '_submit_get_bulk_requests'
        ) as mock_submit, patch(
            'kombu.transport.gcpubsub.wait', return_value=({future}, set())
        ) as mock_wait:
            with pytest.raises(Empty):
                transport._drain_from_active_queues(timeout=10)
            mock_rm_empty.assert_called_once()
            mock_submit.assert_called_once_with(timeout=10)
            mock_wait.assert_called_once()

    def test_rm_empty_bulk_requests(self, transport):
        # Create futures with exceptions to simulate empty requests
        future_with_exception = Future()
        future_with_exception.set_exception(Exception("Test exception"))

        transport._get_bulk_future_to_queue = {
            future_with_exception: 'queue1',
        }

        transport._rm_empty_bulk_requests()

        # Assert that the future with exception is removed
        assert (
            future_with_exception not in transport._get_bulk_future_to_queue
        )

    def test_submit_get_bulk_requests(self, transport):
        channel_mock = MagicMock(spec=Channel)
        channel_mock._active_queues = ['queue1', 'queue2']
        transport.channels = [channel_mock]

        with patch.object(
            transport._pool, 'submit', return_value=MagicMock()
        ) as mock_submit:
            transport._submit_get_bulk_requests(timeout=10)

            # Check that submit was called twice, once for each queue
            assert mock_submit.call_count == 2
            mock_submit.assert_any_call(channel_mock._get_bulk, 'queue1', 10)
            mock_submit.assert_any_call(channel_mock._get_bulk, 'queue2', 10)

    def test_submit_get_bulk_requests_with_existing_futures(self, transport):
        channel_mock = MagicMock(spec=Channel)
        channel_mock._active_queues = ['queue1', 'queue2']
        transport.channels = [channel_mock]

        # Simulate existing futures
        future_mock = MagicMock()
        transport._get_bulk_future_to_queue = {future_mock: 'queue1'}

        with patch.object(
            transport._pool, 'submit', return_value=MagicMock()
        ) as mock_submit:
            transport._submit_get_bulk_requests(timeout=10)

            # Check that submit was called only once for the new queue
            assert mock_submit.call_count == 1
            mock_submit.assert_called_with(
                channel_mock._get_bulk, 'queue2', 10
            )
