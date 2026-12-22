from __future__ import annotations

from unittest.mock import Mock

import pytest

pytest.importorskip('confluent_kafka')
from confluent_kafka import TopicPartition  # noqa: E402

from kombu.transport.confluentkafka import Channel, QoS  # noqa: E402
from kombu.utils.json import dumps  # noqa: E402


class test_QoS:

    def test_get_preserves_kafka_message_metadata(self):
        channel = Channel.__new__(Channel)
        channel.connection = Mock()
        channel.connection.client.transport_options = {'wait_time_seconds': 0}

        consumer = Mock()
        record = Mock()
        record.error.return_value = None
        record.value.return_value = dumps({
            'body': None,
            'properties': {'delivery_tag': 'tag-1'},
        })
        record.topic.return_value = 'orders'
        record.partition.return_value = 2
        record.offset.return_value = 42
        consumer.poll.return_value = record
        channel._kafka_consumers = {'orders': consumer}

        payload = channel._get('orders')

        assert payload['topic'] == 'orders'
        assert payload['partition'] == 2
        assert payload['offset'] == 42

        message = channel.Message(payload, channel=channel)

        assert message.topic == 'orders'
        assert message.partition == 2
        assert message.offset == 42

    def test_unacked_messages_are_tracked_per_channel(self):
        busy = QoS(Mock(), prefetch_count=1)
        idle = QoS(Mock(), prefetch_count=1)

        busy.append(Mock(topic='orders'), 'tag-1')

        assert not busy.can_consume()
        assert idle.can_consume()
        assert idle.can_consume_max_estimate() == 1

    def test_ack_commits_consumer_and_frees_prefetch_slot(self):
        channel = Mock()
        qos = QoS(channel, prefetch_count=1)
        qos.append(Mock(topic='orders', partition=0, offset=10), 'tag-1')

        qos.ack('tag-1')

        channel._get_consumer.assert_called_once_with('orders')
        channel._get_consumer.return_value.commit.assert_called_once_with(
            offsets=[TopicPartition('orders', 0, 11)]
        )
        assert qos.can_consume()

    def test_ack_does_not_commit_past_unacked_message(self):
        channel = Mock()
        qos = QoS(channel, prefetch_count=2)
        qos.append(Mock(topic='orders', partition=0, offset=5), 'tag-1')
        qos.append(Mock(topic='orders', partition=0, offset=6), 'tag-2')

        qos.ack('tag-2')

        channel._get_consumer.return_value.commit.assert_called_once_with(
            offsets=[TopicPartition('orders', 0, 5)]
        )

        qos.ack('tag-1')

        assert channel._get_consumer.return_value.commit.call_args_list == [
            ((), {'offsets': [TopicPartition('orders', 0, 5)]}),
            ((), {'offsets': [TopicPartition('orders', 0, 7)]}),
        ]
        assert qos._acked_offsets == {}

    def test_ack_tracking_is_isolated_per_partition(self):
        channel = Mock()
        qos = QoS(channel, prefetch_count=4)
        qos.append(Mock(topic='orders', partition=0, offset=5), 'p0-tag-1')
        qos.append(Mock(topic='orders', partition=0, offset=6), 'p0-tag-2')
        qos.append(Mock(topic='orders', partition=1, offset=10), 'p1-tag-1')
        qos.append(Mock(topic='orders', partition=1, offset=11), 'p1-tag-2')

        qos.ack('p0-tag-2')
        qos.ack('p1-tag-2')
        qos.ack('p0-tag-1')
        qos.ack('p1-tag-1')

        assert channel._get_consumer.return_value.commit.call_args_list == [
            ((), {'offsets': [TopicPartition('orders', 0, 5)]}),
            ((), {'offsets': [TopicPartition('orders', 1, 10)]}),
            ((), {'offsets': [TopicPartition('orders', 0, 7)]}),
            ((), {'offsets': [TopicPartition('orders', 1, 12)]}),
        ]
        assert qos._acked_offsets == {}

    def test_ack_only_commits_offset_for_message_partition(self):
        channel = Mock()
        qos = QoS(channel, prefetch_count=2)
        qos.append(Mock(topic='orders', partition=0, offset=5), 'tag-1')
        qos.append(Mock(topic='orders', partition=1, offset=10), 'tag-2')

        qos.ack('tag-1')

        channel._get_consumer.return_value.commit.assert_called_once_with(
            offsets=[TopicPartition('orders', 0, 6)]
        )


class test_Channel:

    def _channel(self, consumers):
        channel = Channel.__new__(Channel)
        channel._kafka_consumers = consumers
        channel._kafka_producers = {}
        channel._client = Mock()
        return channel

    def test_delete_before_the_first_read_does_not_raise(self):
        # The cache is only filled by _get, so a queue that was declared and
        # then deleted has no consumer yet (issue #2929).
        channel = self._channel({})

        channel._delete('orders')

        channel._client.delete_topics.assert_called_once_with(['orders'])

    def test_delete_closes_a_cached_consumer_and_drops_it(self):
        consumer = Mock()
        channel = self._channel({'orders': consumer})

        channel._delete('orders')

        consumer.close.assert_called_once_with()
        assert 'orders' not in channel._kafka_consumers
        channel._client.delete_topics.assert_called_once_with(['orders'])
