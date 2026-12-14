"""Testing module for the kombu.transport.SQS package.

NOTE: The SQSQueueMock and SQSConnectionMock classes originally come from
http://github.com/pcsforeducation/sqs-mock-python. They have been patched
slightly.
"""
from __future__ import annotations

import base64
import json
import logging
import os
import random
import string
import threading
import time
from datetime import datetime, timedelta, timezone
from queue import Empty
from unittest.mock import Mock, call, patch

import pytest

from kombu import Connection, Exchange, Queue, messaging
from kombu.transport.SQS import UndefinedQueueException, maybe_int

from .conftest import example_predefined_exchanges, example_predefined_queues

boto3 = pytest.importorskip('boto3')

from botocore.exceptions import (ClientError, ConnectTimeoutError,  # noqa
                                 EndpointConnectionError, ReadTimeoutError)

from kombu.transport import SQS  # noqa

SQS_Channel_sqs = SQS.Channel.sqs


class SQSMessageMock:
    def __init__(self):
        """
        Imitate the SQS Message from boto3.
        """
        self.body = ""
        self.receipt_handle = "receipt_handle_xyz"


class QueueMock:
    """ Hold information about a queue. """

    def __init__(self, url, creation_attributes=None, tags=None):
        self.url = url
        # arguments of boto3.sqs.create_queue
        self.creation_attributes = creation_attributes
        self.tags = tags
        self.attributes = {'ApproximateNumberOfMessages': '0'}

        self.messages = []

    def __repr__(self):
        return f'QueueMock: {self.url} {len(self.messages)} messages'


class SQSClientMock:

    def __init__(self, QueueName='unittest_queue'):
        """
        Imitate the SQS Client from boto3.
        """
        self._receive_messages_calls = 0
        # _queues doesn't exist on the real client, here for testing.
        self._queues = {}
        url = self.create_queue(QueueName=QueueName)['QueueUrl']
        self.send_message(QueueUrl=url, MessageBody='hello')

    def _get_q(self, url):
        """ Helper method to quickly get a queue. """
        for q in self._queues.values():
            if q.url == url:
                return q
        raise Exception(f"Queue url {url} not found")

    def create_queue(self, QueueName=None, Attributes=None, tags=None):
        q = self._queues[QueueName] = QueueMock(
            'https://sqs.us-east-1.amazonaws.com/xxx/' + QueueName,
            Attributes,
            tags,
        )
        return {'QueueUrl': q.url}

    def list_queues(self, QueueNamePrefix=None):
        """ Return a list of queue urls """
        urls = (val.url for key, val in self._queues.items()
                if key.startswith(QueueNamePrefix))
        return {'QueueUrls': urls}

    def get_queue_url(self, QueueName=None):
        return self._queues[QueueName]

    def send_message(self, QueueUrl=None, MessageBody=None,
                     MessageAttributes=None):
        for q in self._queues.values():
            if q.url == QueueUrl:
                handle = ''.join(random.choice(string.ascii_lowercase) for
                                 x in range(10))
                q.messages.append({'Body': MessageBody,
                                   'ReceiptHandle': handle,
                                   'MessageAttributes': MessageAttributes})
                break

    def receive_message(
        self,
        QueueUrl=None,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=10,
        MessageAttributeNames=[],
        MessageSystemAttributeNames=[],
    ):
        assert isinstance(MessageAttributeNames, (list, tuple))
        assert isinstance(MessageSystemAttributeNames, (list, tuple))
        self._receive_messages_calls += 1
        for q in self._queues.values():
            if q.url == QueueUrl:
                msgs = q.messages[:MaxNumberOfMessages]
                q.messages = q.messages[MaxNumberOfMessages:]
                for msg in msgs:
                    msg['Attributes'] = {
                        "SenderId": "AIDAEXAMPLE123ABC",
                        "SentTimestamp": "1638368280000"
                    }
                return {'Messages': msgs} if msgs else {}

    def get_queue_attributes(self, QueueUrl=None, AttributeNames=None):
        if 'ApproximateNumberOfMessages' in AttributeNames:
            count = len(self._get_q(QueueUrl).messages)
            return {'Attributes': {'ApproximateNumberOfMessages': count}}

    def purge_queue(self, QueueUrl=None):
        for q in self._queues.values():
            if q.url == QueueUrl:
                q.messages = []

    def delete_queue(self, QueueUrl=None):
        queue_name = None
        for key, val in self._queues.items():
            if val.url == QueueUrl:
                queue_name = key
                break
        if queue_name is None:
            raise Exception(f"Queue url {QueueUrl} not found")
        del self._queues[queue_name]


class test_MaybeInt:
    @pytest.mark.parametrize("input_value", [100, "100", 100.0])
    def test_working(self, input_value):
        assert maybe_int(input_value) == 100

    @pytest.mark.parametrize("input_value", [None, "hello", Mock(), "100.0"])
    def test_nan(self, input_value):
        assert maybe_int(input_value) is input_value


class test_Channel:

    def handleMessageCallback(self, message):
        self.callback_message = message

    def setup_method(self):
        """Mock the back-end SQS classes"""
        # Common variables used in the unit tests
        self.queue_name = 'unittest'

        # Mock the sqs() method that returns an SQSConnection object and
        # instead return an SQSConnectionMock() object.
        sqs_conn_mock = SQSClientMock()
        self.sqs_conn_mock = sqs_conn_mock

        predefined_queues_sqs_conn_mocks = {
            'queue-1': SQSClientMock(QueueName='queue-1'),
            'queue-2': SQSClientMock(QueueName='queue-2'),
            'queue-3.fifo': SQSClientMock(QueueName='queue-3.fifo')
        }

        def mock_sqs():
            def sqs(self, queue=None):
                if queue in predefined_queues_sqs_conn_mocks:
                    return predefined_queues_sqs_conn_mocks[queue]
                return sqs_conn_mock

            return sqs

        SQS.Channel.sqs = mock_sqs()

        # Set up a task exchange for passing tasks through the queue
        self.exchange = Exchange('test_SQS', type='direct')
        self.queue = Queue(self.queue_name, self.exchange, self.queue_name)

        # Mock up a test SQS Queue with the QueueMock class (and always
        # make sure its a clean empty queue)
        self.sqs_queue_mock = QueueMock('sqs://' + self.queue_name)

        # Now, create our Connection object with the SQS Transport and store
        # the connection/channel objects as references for use in these tests.
        self.connection = Connection(transport=SQS.Transport)
        self.channel = self.connection.channel()

        self.queue(self.channel).declare()
        self.producer = messaging.Producer(self.channel,
                                           self.exchange,
                                           routing_key=self.queue_name)

        # Lastly, make sure that we're set up to 'consume' this queue.
        self.channel.basic_consume(self.queue_name,
                                   no_ack=False,
                                   callback=self.handleMessageCallback,
                                   consumer_tag='unittest')

    def teardown_method(self):
        # Removes QoS reserved messages so we don't restore msgs on shutdown.
        try:
            qos = self.channel._qos
        except AttributeError:
            pass
        else:
            if qos:
                qos._dirty.clear()
                qos._delivered.clear()

    def test_init(self):
        """kombu.SQS.Channel instantiates correctly with mocked queues"""
        assert self.queue_name in self.channel._queue_cache

    def test_region(self):
        _environ = dict(os.environ)

        # when the region is unspecified, and Boto3 also does not have a region set
        with patch("kombu.transport.SQS.boto3.Session") as boto_session_mock:
            boto_session_mock().region_name = None
            connection = Connection(transport=SQS.Transport)
            channel = connection.channel()
            assert channel.transport_options.get("region") is None
            # the default region is us-east-1
            assert channel.region == "us-east-1"

        # when boto3 picks a region
        os.environ['AWS_DEFAULT_REGION'] = 'us-east-2'
        assert boto3.Session().region_name == 'us-east-2'
        # the default region should match
        connection = Connection(transport=SQS.Transport)
        channel = connection.channel()
        assert channel.region == 'us-east-2'

        # when transport_options are provided
        connection = Connection(transport=SQS.Transport, transport_options={
            'region': 'us-west-2'
        })
        channel = connection.channel()
        assert channel.transport_options.get('region') == 'us-west-2'
        # the specified region should be used
        assert connection.channel().region == 'us-west-2'

        os.environ.clear()
        os.environ.update(_environ)

    def test_endpoint_url(self):
        url = 'sqs://@localhost:5493'
        self.connection = Connection(hostname=url, transport=SQS.Transport)
        self.channel = self.connection.channel()
        self.channel._sqs = None
        expected_endpoint_url = 'http://localhost:5493'
        assert self.channel.endpoint_url == expected_endpoint_url
        boto3_sqs = SQS_Channel_sqs.__get__(self.channel, SQS.Channel)
        assert boto3_sqs()._endpoint.host == expected_endpoint_url

    def test_none_hostname_persists(self):
        conn = Connection(hostname=None, transport=SQS.Transport)
        assert conn.hostname == conn.clone().hostname

    def test_entity_name(self):
        assert self.channel.entity_name('foo') == 'foo'
        assert self.channel.entity_name('foo.bar-baz*qux_quux') == \
               'foo-bar-baz_qux_quux'
        assert self.channel.entity_name('abcdef.fifo') == 'abcdef.fifo'

    @patch('kombu.transport.virtual.base.Channel.basic_consume')
    @patch('kombu.transport.SQS.Channel._noack_queues')
    def test_basic_consume_no_ack(self, noack_queues_mock, basic_consume_mock):
        # Arrange
        channel = self.connection.channel()

        # Act
        channel.basic_consume(
            self.queue_name,
            no_ack=True,
            callback=self.handleMessageCallback,
            consumer_tag='unittest'
        )

        # Assert
        assert noack_queues_mock.add.call_args_list == [call(self.queue_name)]
        assert basic_consume_mock.call_args_list == [
            call(self.queue_name, True, self.handleMessageCallback, 'unittest')
        ]

    @patch('kombu.transport.virtual.base.Channel.basic_cancel')
    @patch('kombu.transport.SQS.Channel._noack_queues')
    def test_basic_cancel(self, noack_queues_mock, basic_consume_mock):
        # Arrange
        consumer_tag = 'unittest'
        channel = self.connection.channel()
        channel._consumers.add(consumer_tag)
        channel._tag_to_queue[consumer_tag] = 'test-queue'

        # Act
        channel.basic_cancel(consumer_tag)

        # Assert
        assert noack_queues_mock.discard.call_args_list == [call("test-queue")]
        assert basic_consume_mock.call_args_list == [call(consumer_tag)]

    def test_resolve_queue_url(self):
        queue_name = 'unittest_queue'
        assert self.sqs_conn_mock._queues[queue_name].url == \
               self.channel._resolve_queue_url(queue_name)

    def test_new_queue(self):
        queue_name = 'new_unittest_queue'
        try:
            self.channel._new_queue(queue_name)
            assert queue_name in self.sqs_conn_mock._queues.keys()
        finally:
            # For cleanup purposes, delete the queue and the queue file
            self.channel._delete(queue_name)

    def test_new_fifo_queue(self):
        queue_name = 'new_unittest_queue.fifo'
        try:
            self.channel._new_queue(queue_name)

            queue: QueueMock = self.sqs_conn_mock._queues[queue_name]
            assert isinstance(queue, QueueMock)
            assert queue.url == 'https://sqs.us-east-1.amazonaws.com/xxx/' + queue_name
            assert queue.creation_attributes == {'VisibilityTimeout': str(self.channel.visibility_timeout),
                                                 'FifoQueue': 'true'}

        finally:
            # For cleanup purposes, delete the queue and the queue file
            self.channel._delete(queue_name)

    def test_create_queue_with_predefined_queues(self):
        queue_name = 'new_unittest_queue'
        try:
            with pytest.raises(
                UndefinedQueueException,
                match=f"Queue with name '{queue_name}' must be defined in 'predefined_queues'."
            ):
                self.channel.predefined_queues = example_predefined_queues
                self.channel._create_queue(queue_name, {})
        finally:
            self.channel.predefined_queues = set()

    @pytest.mark.parametrize(
        ('input_value', 'expected'),
        [
            (21600.0, '21600'),
            (21600, '21600'),
            ('21600', '21600'),
            ('21600.0', '21600'),
            (0, '0'),
            (0.5, '0'),
            ('0.5', '0'),
        ],
    )
    def test_new_queue_visibility_timeout_is_integer(self, input_value, expected):
        self.connection.transport_options['visibility_timeout'] = input_value
        queue_name = 'new_visibility_timeout_queue'
        channel = self.connection.channel()
        try:
            channel._new_queue(queue_name)
            queue = self.sqs_conn_mock._queues[queue_name]
            assert queue.creation_attributes['VisibilityTimeout'] == expected
        finally:
            channel._delete(queue_name)
            self.connection.transport_options.pop('visibility_timeout', None)

    def test_new_queue_custom_creation_attributes(self):
        self.connection.transport_options['sqs-creation-attributes'] = {
            'KmsMasterKeyId': 'alias/aws/sqs',
        }
        queue_name = 'new_custom_attribute_queue'
        self.channel._new_queue(queue_name)

        assert queue_name in self.sqs_conn_mock._queues.keys()
        queue = self.sqs_conn_mock._queues[queue_name]

        assert 'KmsMasterKeyId' in queue.creation_attributes
        assert queue.creation_attributes['KmsMasterKeyId'] == 'alias/aws/sqs'

        # For cleanup purposes, delete the queue and the queue file
        self.channel._delete(queue_name)
        # Reset transport options to avoid leaking state into other tests
        self.connection.transport_options.pop('sqs-creation-attributes', None)

    def test_new_queue_with_tags(self):
        self.connection.transport_options['queue_tags'] = {
            'Environment': 'test',
            'Team': 'backend',
        }
        queue_name = 'new_tagged_queue'
        self.channel._new_queue(queue_name)

        assert queue_name in self.sqs_conn_mock._queues.keys()
        queue = self.sqs_conn_mock._queues[queue_name]

        assert queue.tags is not None
        assert queue.tags['Environment'] == 'test'
        assert queue.tags['Team'] == 'backend'

        # For cleanup purposes, delete the queue and the queue file
        self.channel._delete(queue_name)
        # Reset transport options to avoid leaking state into other tests
        self.connection.transport_options.pop('queue_tags', None)

    def test_botocore_config_override(self):
        expected_connect_timeout = 5
        client_config = {'connect_timeout': expected_connect_timeout}
        self.connection = Connection(
            transport=SQS.Transport,
            transport_options={'client-config': client_config},
        )
        self.channel = self.connection.channel()
        self.channel._sqs = None
        boto3_sqs = SQS_Channel_sqs.__get__(self.channel, SQS.Channel)
        botocore_config = boto3_sqs()._client_config
        assert botocore_config.connect_timeout == expected_connect_timeout

    def test_dont_create_duplicate_new_queue(self):
        # All queue names start with "q", except "unittest_queue".
        # which is definitely out of cache when get_all_queues returns the
        # first 1000 queues sorted by name.
        queue_name = 'unittest_queue'
        # This should not create a new queue.
        self.channel._new_queue(queue_name)
        assert queue_name in self.sqs_conn_mock._queues.keys()
        queue = self.sqs_conn_mock._queues[queue_name]
        # The queue originally had 1 message in it.
        assert 1 == len(queue.messages)
        assert 'hello' == queue.messages[0]['Body']

    def test_delete(self):
        queue_name = 'new_unittest_queue'
        self.channel._new_queue(queue_name)
        self.channel._delete(queue_name)
        assert queue_name not in self.channel._queue_cache
        assert queue_name not in self.sqs_conn_mock._queues

    def test_delete_with_predefined_queues(self):
        queue_name = 'new_unittest_queue'
        try:
            self.channel.predefined_queues = example_predefined_queues
            assert self.channel._delete(queue_name) is None
        finally:
            self.channel.predefined_queues = set()

    def test_delete_with_no_exchange(
        self, mock_fanout, channel_fixture, connection_fixture
    ):
        # Arrange
        queue_name = "queue-1"
        channel_fixture.supports_fanout = True
        channel_fixture.predefined_queues = {}
        self.sqs_conn_mock._queues[queue_name] = QueueMock(
            url="https://sqs.us-east-1.amazonaws.com/xxx/queue-1"
        )
        channel_fixture._new_queue(queue_name)
        assert queue_name in channel_fixture._queue_cache

        # Act
        channel_fixture._delete(queue_name)

        # Assert
        assert mock_fanout.unsubscribe_queue.call_count == 0
        assert queue_name not in channel_fixture._queue_cache
        assert queue_name not in self.sqs_conn_mock._queues

    def test_delete_with_fanout_exchange(
        self, mock_fanout, channel_fixture, connection_fixture
    ):
        # Arrange
        queue_name = "queue-1"
        channel_fixture.supports_fanout = True
        channel_fixture.predefined_queues = {}
        self.sqs_conn_mock._queues[queue_name] = QueueMock(
            url="https://sqs.us-east-1.amazonaws.com/xxx/queue-1"
        )

        # Declare fanout exchange and queue
        exchange_name = "test_SQS_fanout"
        exchange = Exchange(exchange_name, type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()
        assert queue_name in channel_fixture._queue_cache

        # Act
        channel_fixture._delete(queue_name, exchange_name)

        # Assert
        assert mock_fanout.subscriptions.unsubscribe_queue.call_args_list == [
            call(queue_name="queue-1", exchange_name="test_SQS_fanout")
        ]
        assert queue_name not in channel_fixture._queue_cache
        assert queue_name not in self.sqs_conn_mock._queues

    def test_get_from_sqs(self):
        # Test getting a single message
        message = 'my test message'
        self.producer.publish(message)
        result = self.channel._get(self.queue_name)
        assert 'body' in result.keys()

        # Now test is getting many messages
        for i in range(3):
            message = f'message: {i}'
            self.producer.publish(message)

        self.channel._get_bulk(self.queue_name, max_if_unlimited=3)
        assert len(self.sqs_conn_mock._queues[self.queue_name].messages) == 0

    def test_get_with_empty_list(self):
        with pytest.raises(Empty):
            self.channel._get(self.queue_name)

    def test_get_bulk_raises_empty(self):
        with pytest.raises(Empty):
            self.channel._get_bulk(self.queue_name)

    @pytest.mark.parametrize(
        "raw, expected",
        [
            # valid Base64 == decodes
            (b"VHJ1ZQ==", b"True"),
            (b"YWJjZA==", b"abcd"),
            # with surrounding whitespace/newline → still decodes
            (b"\nVHJ1ZQ==  ", b"True"),

            # “plain text” that happens to be length of 4 == no decode
            (b"True", b"True"),
            (b"abcd", b"abcd"),

            # wrong length == no decode
            (b"abc", b"abc"),
            (b"abcde", b"abcde"),

            # invalid chars == no decode
            (b"@@@@", b"@@@@"),

            # other
            (b'9', b'9'),
            (b'8.15', b'8.15'),
            (b'[1, 2, 3]', b'[1, 2, 3]'),
            (b'1234', b'1234'),

            # json/dict (encoded and raw)
            (
                    b'{"id": "4cc7438e-afd4-4f8f-a2f3-f46567e7ca77","task": "celery.task.PingTask",'
                    b'"args": [],"kwargs": {},"retries": 0,"eta": "2009-11-17T12:30:56.527191"}',
                    b'{"id": "4cc7438e-afd4-4f8f-a2f3-f46567e7ca77","task": "celery.task.PingTask",'
                    b'"args": [],"kwargs": {},"retries": 0,"eta": "2009-11-17T12:30:56.527191"}'
            ),
            (
                    base64.b64encode(
                        b'{"id": "4cc7438e-afd4-4f8f-a2f3-f46567e7ca77","task": "celery.task.PingTask",'
                        b'"args": [],"kwargs": {},"retries": 0,"eta": "2009-11-17T12:30:56.527191"}'),
                    b'{"id": "4cc7438e-afd4-4f8f-a2f3-f46567e7ca77","task": "celery.task.PingTask",'
                    b'"args": [],"kwargs": {},"retries": 0,"eta": "2009-11-17T12:30:56.527191"}'
            )

        ],
    )
    def test_optional_b64_decode(self, raw, expected):
        result = self.channel._optional_b64_decode(raw)
        assert result == expected

    @pytest.mark.parametrize(
        "text, expected",
        [
            ('{"a":1}', {"a": 1}),
            ("[1,2,3]", {}),
            ("not json", {}),
            ('{"x":"y"}', {"x": "y"}),
            ("8", {}),
        ],
    )
    def test_prepare_json_payload(self, text, expected):
        result = self.channel._prepare_json_payload(text)
        assert result == expected

    @pytest.mark.parametrize(
        "queue_name, message, new_q_url",
        [
            ("q1", {"ReceiptHandle": "rh1"}, "new-url-1"),
            ("another", {"ReceiptHandle": "handle-2"}, "new-url-2"),
        ],
    )
    def test_delete_message(self, queue_name, message, new_q_url, monkeypatch):
        monkeypatch.setattr(self.channel, "_new_queue", lambda q: new_q_url)
        fake_sqs = Mock()
        monkeypatch.setattr(self.channel, "asynsqs", lambda queue: fake_sqs)

        self.channel._delete_message(queue_name, message)

        fake_sqs.delete_message.assert_called_once_with(
            new_q_url,
            message["ReceiptHandle"]
        )

    @pytest.mark.parametrize(
        "initial_payload, raw_text, message, q_url, expect_body",
        [
            # No 'properties'
            (
                    {},
                    "raw string",
                    {"ReceiptHandle": "RH"},
                    "http://queue.url",
                    True,
            ),
            # Existing 'properties'
            (
                    {"properties": {"delivery_info": {"foo": "bar"}}},
                    "ignored",
                    {"ReceiptHandle": "TAG"},
                    "https://q.url",
                    False,
            ),
        ],
    )
    def test_envelope_payload(self, initial_payload, raw_text, message, q_url,
                              expect_body):
        payload = initial_payload.copy()
        result = self.channel._envelope_payload(payload, raw_text, message, q_url)

        if expect_body:
            assert result["body"] == raw_text
        else:
            assert "body" not in result

        di = result["properties"]["delivery_info"]
        assert di["sqs_message"] is message
        assert di["sqs_queue"] == q_url
        if not expect_body:
            assert di.get("foo") == "bar"

        assert result["properties"]["delivery_tag"] == message["ReceiptHandle"]

    def test_messages_to_python(self):
        from kombu.asynchronous.aws.sqs.message import Message

        kombu_message_count = 3
        json_message_count = 3
        # Create several test messages and publish them
        for i in range(kombu_message_count):
            message = 'message: %s' % i
            self.producer.publish(message)

        # json formatted message NOT created by kombu
        for i in range(json_message_count):
            message = {'foo': 'bar'}
            self.channel._put(self.producer.routing_key, message)

        q_url = self.channel._new_queue(self.queue_name)
        # Get the messages now
        kombu_messages = []
        for m in self.sqs_conn_mock.receive_message(
            QueueUrl=q_url,
            MaxNumberOfMessages=kombu_message_count
        )['Messages']:
            m['Body'] = Message(body=m['Body']).decode()
            kombu_messages.append(m)
        json_messages = []
        for m in self.sqs_conn_mock.receive_message(
            QueueUrl=q_url,
            MaxNumberOfMessages=json_message_count
        )['Messages']:
            m['Body'] = Message(body=m['Body']).decode()
            json_messages.append(m)

        # Now convert them to payloads
        kombu_payloads = self.channel._messages_to_python(
            kombu_messages, self.queue_name,
        )
        json_payloads = self.channel._messages_to_python(
            json_messages, self.queue_name,
        )

        # We got the same number of payloads back, right?
        assert len(kombu_payloads) == kombu_message_count
        assert len(json_payloads) == json_message_count

        # Make sure they're payload-style objects
        for p in kombu_payloads:
            assert 'properties' in p
        for p in json_payloads:
            assert 'properties' in p

    @pytest.mark.parametrize('body', [
        '',
        'True',
        'False',
        '[]',
        '{}',
        '1',
        '1.0',
        'This is the body as a string'
    ])
    def test_messages_to_python_body_as_a_string(self, body):
        from kombu.asynchronous.aws.sqs.message import Message
        q_url = self.channel._new_queue(self.queue_name)
        msg_attributes = {
            'S3MessageBodyKey': '(the-test-bucket-name)the-test-key-body',
            'python_test_attr': 'python_test_attr_value'
        }
        attributes = {"SenderId": "AIDAEXAMPLE123ABC", "SentTimestamp": "1638368280000"}
        self.sqs_conn_mock.send_message(
            q_url,
            MessageBody=body,
            MessageAttributes=msg_attributes
        )

        received_messages = []
        for m in self.sqs_conn_mock.receive_message(
            QueueUrl=q_url,
            MaxNumberOfMessages=1
        )['Messages']:
            m['Body'] = Message(body=m['Body']).decode()
            received_messages.append(m)

        formatted_messages = self.channel._messages_to_python(
            received_messages,
            self.queue_name
        )

        for msg in formatted_messages:
            delivery_info = msg['properties']['delivery_info']

            assert msg['body'] == body
            assert delivery_info['sqs_message']['Body'] == body
            assert delivery_info['sqs_message']['Attributes'] == attributes
            assert delivery_info['sqs_message']['MessageAttributes'] == msg_attributes

    def test_put_and_get(self):
        message = 'my test message'
        self.producer.publish(message)
        results = self.queue(self.channel).get().payload
        assert message == results

    def test_redelivered(self):
        self.channel.sqs().change_message_visibility = \
            Mock(name='change_message_visibility')
        message = {
            'redelivered': True,
            'properties': {'delivery_tag': 'test_message_id'}
        }
        self.channel._put(self.producer.routing_key, message)
        self.sqs_conn_mock.change_message_visibility.assert_called_once_with(
            QueueUrl='https://sqs.us-east-1.amazonaws.com/xxx/unittest',
            ReceiptHandle='test_message_id', VisibilityTimeout=10)

    def test_put_and_get_bulk(self):
        # With QoS.prefetch_count = 0
        message = 'my test message'
        self.producer.publish(message)
        self.channel.connection._deliver = Mock(name='_deliver')
        self.channel._get_bulk(self.queue_name)
        self.channel.connection._deliver.assert_called_once()

    def test_puts_and_get_bulk(self):
        # Generate 8 messages
        message_count = 8

        # Set the prefetch_count to 5
        self.channel.qos.prefetch_count = 5

        # Now, generate all the messages
        for i in range(message_count):
            message = 'message: %s' % i
            self.producer.publish(message)

        # Count how many messages are retrieved the first time. Should
        # be 5 (message_count).
        self.channel.connection._deliver = Mock(name='_deliver')
        self.channel._get_bulk(self.queue_name)
        assert self.channel.connection._deliver.call_count == 5
        for i in range(5):
            self.channel.qos.append(Mock(name=f'message{i}'), i)

        # Now, do the get again, the number of messages returned should be 1.
        self.channel.connection._deliver.reset_mock()
        self.channel._get_bulk(self.queue_name)
        self.channel.connection._deliver.assert_called_once()

    # hub required for successful instantiation of AsyncSQSConnection
    @pytest.mark.usefixtures('hub')
    def test_get_async(self):
        """Basic coverage of async code typically used via:
        basic_consume > _loop1 > _schedule_queue > _get_bulk_async"""
        # Prepare
        for i in range(3):
            message = 'message: %s' % i
            self.producer.publish(message)

        # SQS.Channel.asynsqs constructs AsyncSQSConnection using self.sqs
        # which is already a mock thanks to `setup` above, we just need to
        # mock the async-specific methods (as test_AsyncSQSConnection does)
        async_sqs_conn = self.channel.asynsqs(self.queue_name)
        async_sqs_conn.get_list = Mock(name='X.get_list')

        # Call key method
        self.channel._get_bulk_async(self.queue_name)

        assert async_sqs_conn.get_list.call_count == 1
        get_list_args = async_sqs_conn.get_list.call_args[0]
        get_list_kwargs = async_sqs_conn.get_list.call_args[1]
        assert get_list_args[0] == 'ReceiveMessage'
        assert get_list_args[1] == {
            'MaxNumberOfMessages': SQS.SQS_MAX_MESSAGES,
            'WaitTimeSeconds': self.channel.wait_time_seconds,
        }
        assert get_list_args[3] == \
               self.channel.sqs().get_queue_url(self.queue_name).url
        assert get_list_kwargs['parent'] == self.queue_name
        assert get_list_kwargs['protocol_params'] == {
            'json': {'MessageSystemAttributeNames': ['ApproximateReceiveCount']},
            'query': {'MessageSystemAttributeName.1': 'ApproximateReceiveCount'},
        }

    # ------------------------------------------------------------------
    # Tests for polling_interval fix (issue #2439)
    # ------------------------------------------------------------------

    def test_on_messages_ready_returns_message_count(self):
        """_on_messages_ready returns the number of messages dispatched."""
        self.channel.connection._callbacks = {
            self.queue_name: Mock(name='callback')
        }
        messages = {
            'Messages': [
                {'Body': '{}', 'ReceiptHandle': 'rh1'},
                {'Body': '{}', 'ReceiptHandle': 'rh2'},
            ]
        }
        self.channel._message_to_python = Mock(return_value={})
        result = self.channel._on_messages_ready(
            self.queue_name, self.queue_name, messages
        )
        assert result == 2

    def test_on_messages_ready_returns_zero_when_empty(self):
        """_on_messages_ready returns 0 when SQS response has no messages."""
        result = self.channel._on_messages_ready(
            self.queue_name, self.queue_name, {}
        )
        assert result == 0

        result = self.channel._on_messages_ready(
            self.queue_name, self.queue_name, {'Messages': []}
        )
        assert result == 0

        # ReceiveMessage times out or returns 5xx (returns [])
        result = self.channel._on_messages_ready(
            self.queue_name, self.queue_name, []
        )
        assert result == 0

        result = self.channel._on_messages_ready(
            self.queue_name, self.queue_name, None
        )
        assert result == 0

    def test_on_messages_ready_after_receive_timeout(self):
        # What _on_list_ready() returns for a ReceiveMessage that timed out (#2854).
        from kombu.asynchronous.aws.connection import AsyncAWSQueryConnection
        conn = AsyncAWSQueryConnection.__new__(AsyncAWSQueryConnection)
        conn.sqs_connection = Mock()
        messages = conn._on_list_ready(None, [], 'ReceiveMessage', Mock(status=599))
        assert messages == []
        assert self.channel._on_messages_ready(
            self.queue_name, self.queue_name, messages
        ) == 0

    @pytest.fixture
    def release_through_mock(self):
        """Release through the mocked sqs() client, not a new boto client."""
        with patch.object(
            SQS.Channel, '_new_release_client', side_effect=lambda client: client,
        ):
            yield

    def test_on_messages_ready_releases_messages_when_consumer_cancelled(
        self, release_through_mock,
    ):
        """Messages received after basic_cancel are released, not dispatched."""
        self.channel.connection._callbacks = {}
        release = self.sqs_conn_mock.change_message_visibility = Mock()
        q_url = self.channel._new_queue(self.queue_name)
        messages = {
            'Messages': [
                {'Body': '{}', 'ReceiptHandle': 'rh1'},
                {'Body': '{}', 'ReceiptHandle': 'rh2'},
            ]
        }

        result = self.channel._on_messages_ready(
            q_url, self.queue_name, messages
        )

        assert result == 0
        assert release.call_args_list == [
            call(QueueUrl=q_url, ReceiptHandle='rh1', VisibilityTimeout=0),
            call(QueueUrl=q_url, ReceiptHandle='rh2', VisibilityTimeout=0),
        ]

    def test_on_messages_ready_release_uses_canonical_queue_name(
        self, release_through_mock,
    ):
        """The release looks the SQS client up by the canonical queue name."""
        self.channel.connection._callbacks = {}
        self.channel.queue_name_prefix = 'prefix-'
        self.sqs_conn_mock.change_message_visibility = Mock()
        messages = {'Messages': [{'Body': '{}', 'ReceiptHandle': 'rh1'}]}

        with patch.object(
            self.channel, 'sqs', wraps=self.channel.sqs,
        ) as sqs:
            self.channel._on_messages_ready(
                'https://sqs.us-east-1.amazonaws.com/xxx/prefix-unittest',
                self.queue_name, messages,
            )

        sqs.assert_called_once_with(queue='prefix-unittest')

    @pytest.mark.parametrize('error', [
        ClientError(
            {'Error': {'Code': 'InternalError', 'Message': 'boom'}},
            'ChangeMessageVisibility',
        ),
        EndpointConnectionError(endpoint_url='https://sqs.example.com/'),
        ConnectionResetError(),
    ])
    def test_on_messages_ready_release_failure_is_logged(
        self, release_through_mock, caplog, error,
    ):
        """A failed release is logged instead of raised, and stops the release."""
        self.channel.connection._callbacks = {}
        release = self.sqs_conn_mock.change_message_visibility = Mock(
            side_effect=error,
        )
        messages = {
            'Messages': [
                {'Body': '{}', 'ReceiptHandle': 'rh1'},
                {'Body': '{}', 'ReceiptHandle': 'rh2'},
            ]
        }

        with caplog.at_level(logging.WARNING):
            result = self.channel._on_messages_ready(
                self.channel._new_queue(self.queue_name),
                self.queue_name, messages,
            )

        assert result == 0
        assert release.call_count == 1
        assert 'Failed to release messages' in caplog.text

    def test_on_messages_ready_client_lookup_failure_is_logged(
        self, release_through_mock, caplog,
    ):
        """A failure to get the SQS client is logged instead of raised."""
        self.channel.connection._callbacks = {}
        messages = {'Messages': [{'Body': '{}', 'ReceiptHandle': 'rh1'}]}
        error = ClientError(
            {'Error': {'Code': 'AccessDenied', 'Message': 'boom'}},
            'AssumeRole',
        )

        with patch.object(self.channel, 'sqs', side_effect=error), \
                caplog.at_level(logging.WARNING):
            result = self.channel._on_messages_ready(
                self.channel._new_queue(self.queue_name),
                self.queue_name, messages,
            )

        assert result == 0
        assert 'Failed to release messages' in caplog.text

    def test_new_release_client_has_short_timeouts_and_no_retries(self):
        """The release client copies the client but does not wait long."""
        connection = Connection(
            transport=SQS.Transport,
            transport_options={
                'client-config': {
                    'connect_timeout': 60,
                    'user_agent_extra': 'kombu-test',
                },
            },
        )
        channel = connection.channel()
        client = channel.new_sqs_client(
            region='eu-west-1',
            access_key_id='access-key',
            secret_access_key='secret-key',
            session_token='session-token',
        )

        release_client = channel._new_release_client(client)

        config = release_client._client_config
        assert config.connect_timeout == 5
        assert config.read_timeout == 5
        assert config.retries['total_max_attempts'] == 1
        assert config.user_agent_extra == 'kombu-test'
        assert release_client.meta.region_name == 'eu-west-1'
        credentials = release_client._request_signer._credentials
        assert credentials.access_key == 'access-key'
        assert credentials.secret_key == 'secret-key'
        assert credentials.token == 'session-token'

    def test_new_release_client_keeps_client_of_overridden_factory(self):
        """A client from an overridden new_sqs_client() is used as is."""
        class CustomChannel(SQS.Channel):
            def new_sqs_client(self, *args, **kwargs):
                return super().new_sqs_client(*args, **kwargs)

        channel = CustomChannel(self.channel.connection)
        client = Mock(name='client')

        assert channel._new_release_client(client) is client

    def test_sqs_client_created_once_under_concurrency(self):
        # Tests GH issue: #2870
        # Concurrent first access to Channel.sqs() must build exactly
        # one boto client; the second caller reuses it instead of
        # building (and dropping) a second one.
        channel = self.channel
        channel._sqs = None
        created = []
        # setup_method mocks Channel.sqs at class level; restore the
        # real method for this test and put the mock back afterwards.
        mocked_sqs = SQS.Channel.sqs
        try:
            SQS.Channel.sqs = SQS_Channel_sqs

            def counting_new_sqs_client(self, *args, **kwargs):
                # Widen the race window so both threads are inside
                # new_sqs_client() before either one assigns _sqs.
                # (A fake client: the real boto3 call would reach the
                # instance-metadata service for credentials.)
                time.sleep(0.2)
                client = Mock(name='sqs-client')
                created.append(client)
                return client

            with patch.object(
                SQS.Channel, 'new_sqs_client', counting_new_sqs_client,
            ):
                threads = [
                    threading.Thread(target=lambda: channel.sqs())
                    for _ in range(2)
                ]
                [t.start() for t in threads]
                [t.join() for t in threads]
        finally:
            SQS.Channel.sqs = mocked_sqs

        assert len(created) == 1
        assert channel._sqs is created[0]

    def test_predefined_queue_client_created_once_under_concurrency(self):
        # Tests GH issue: #2870 (follow-up)
        # Concurrent first access to Channel.sqs(queue) for the same
        # predefined queue must build exactly one boto client, just
        # like the shared client above.
        channel = self.channel
        channel.predefined_queues = example_predefined_queues
        channel._predefined_queue_clients.clear()
        created = []
        # setup_method mocks Channel.sqs at class level; restore the
        # real method for this test and put the mock back afterwards.
        mocked_sqs = SQS.Channel.sqs
        try:
            SQS.Channel.sqs = SQS_Channel_sqs

            def counting_new_sqs_client(self, *args, **kwargs):
                # Widen the race window so both threads are inside
                # new_sqs_client() before either one stores the client.
                time.sleep(0.2)
                client = Mock(name='sqs-client')
                created.append(client)
                return client

            with patch.object(
                SQS.Channel, 'new_sqs_client', counting_new_sqs_client,
            ):
                threads = [
                    threading.Thread(
                        target=lambda: channel.sqs('queue-1'),
                    )
                    for _ in range(2)
                ]
                [t.start() for t in threads]
                [t.join() for t in threads]
        finally:
            SQS.Channel.sqs = mocked_sqs

        assert len(created) == 1
        assert channel._predefined_queue_clients['queue-1'] is created[0]

    def test_fanout_created_once_under_concurrency(self):
        # Tests GH issue: #2871
        # Concurrent first access to Channel.fanout must build exactly
        # one SnsFanout; the second caller reuses it instead of
        # building (and dropping) a second one.
        channel = self.channel
        channel._fanout = None
        created = []

        def counting_fanout(channel_arg):
            # Widen the race window so both threads are inside
            # SnsFanout() before either one assigns _fanout.
            time.sleep(0.2)
            inst = Mock(name='sns-fanout')
            created.append(inst)
            return inst

        with patch.object(SQS, 'SnsFanout', counting_fanout):
            threads = [
                threading.Thread(target=lambda: channel.fanout)
                for _ in range(2)
            ]
            [t.start() for t in threads]
            [t.join() for t in threads]

        assert len(created) == 1
        assert channel._fanout is created[0]

    def test_loop1_calls_call_soon_when_messages_found(self):
        """_loop1 schedules next poll immediately when messages were fetched."""
        hub = Mock(name='hub')
        self.channel.hub = hub

        self.channel._loop1(self.queue_name, messages_fetched=3)

        hub.call_soon.assert_called_once_with(
            self.channel._schedule_queue, self.queue_name
        )
        hub.call_later.assert_not_called()

    def test_loop1_calls_call_later_when_empty_poll_with_polling_interval(self):
        """_loop1 uses call_later(polling_interval) when no messages were found."""
        hub = Mock(name='hub')
        self.channel.hub = hub
        # self.channel.connection IS the Transport (virtual transport returns
        # itself from establish_connection), so set polling_interval directly.
        self.channel.connection.polling_interval = 5

        self.channel._loop1(self.queue_name, messages_fetched=0)

        hub.call_later.assert_called_once_with(
            5, self.channel._schedule_queue, self.queue_name
        )
        hub.call_soon.assert_not_called()

    def test_loop1_calls_call_soon_when_empty_poll_and_no_polling_interval(self):
        """_loop1 falls back to call_soon when polling_interval is 0/None."""
        hub = Mock(name='hub')
        self.channel.hub = hub
        self.channel.connection.polling_interval = 0

        self.channel._loop1(self.queue_name, messages_fetched=0)

        hub.call_soon.assert_called_once_with(
            self.channel._schedule_queue, self.queue_name
        )
        hub.call_later.assert_not_called()

    def test_loop1_default_arg_treated_as_empty_poll(self):
        """_loop1 with no messages_fetched argument applies polling_interval."""
        hub = Mock(name='hub')
        self.channel.hub = hub
        self.channel.connection.polling_interval = 2

        # Called with no second argument (default None → falsy)
        self.channel._loop1(self.queue_name)

        hub.call_later.assert_called_once_with(
            2, self.channel._schedule_queue, self.queue_name
        )

    def test_basic_consume_schedules_directly_via_call_soon(self):
        """basic_consume calls hub.call_soon(_schedule_queue) directly, not via _loop1."""
        hub_mock = Mock(name='hub')
        self.channel.hub = hub_mock

        self.channel.basic_consume(
            'new-queue', no_ack=False,
            callback=Mock(), consumer_tag='tag-test',
        )

        hub_mock.call_soon.assert_called_once_with(
            self.channel._schedule_queue, 'new-queue'
        )

    @patch('kombu.transport.SQS.AsyncSQSConnection')
    def test_asynsqs_with_predefined_queue_creates_queue_existing_client(self, mock_async_sqs):
        # Arrange
        queue_name = 'queue-1'

        mock_async_instance = Mock(name='async_sqs_instance')
        mock_async_sqs.side_effect = AssertionError("This should not have been called")

        self.channel.predefined_queues = example_predefined_queues
        self.channel._predefined_queue_async_clients[queue_name] = mock_async_instance

        # Act
        result = self.channel.asynsqs(queue=queue_name)

        # Assert
        assert result is mock_async_instance
        assert mock_async_sqs.call_count == 0

    @patch('kombu.transport.SQS.AsyncSQSConnection')
    def test_asynsqs_with_predefined_queue_creates_queue_no_existing_client(self, mock_async_sqs):
        # Arrange
        queue_name = 'queue-1'
        expected_queue_mock = self.channel.sqs(queue_name)

        mock_async_instance = Mock(name='async_sqs_instance')
        mock_async_sqs.return_value = mock_async_instance

        self.channel.predefined_queues = example_predefined_queues
        self.channel._predefined_queue_async_clients.clear()

        # Act
        result = self.channel.asynsqs(queue=queue_name)

        # Assert
        assert result is mock_async_instance
        assert mock_async_sqs.call_args_list == [
            call(
                sqs_connection=expected_queue_mock,
                region='us-east-1',
                message_system_attribute_names=['ApproximateReceiveCount'],
                message_attribute_names=[]
            )
        ]

    @patch('kombu.transport.SQS.AsyncSQSConnection')
    def test_asynsqs_with_defined_queues_but_missing(self, mock_async_sqs):
        # Arrange
        queue_name = 'queue-6'

        self.channel.predefined_queues = example_predefined_queues

        # Act
        with pytest.raises(
            UndefinedQueueException,
            match="Queue with name 'queue-6' must be defined in 'predefined_queues'."
        ):
            self.channel.asynsqs(queue=queue_name)

        # Assert
        assert mock_async_sqs.call_count == 0

    @pytest.mark.parametrize('fetch_attributes,expected', [
        # as a list for backwards compatibility
        (
                None,
                {'message_system_attribute_names': ['ApproximateReceiveCount'],
                 'message_attribute_names': []}
        ),
        (
                'incorrect_value',
                {'message_system_attribute_names': ['ApproximateReceiveCount'],
                 'message_attribute_names': []}
        ),
        (
                [],
                {'message_system_attribute_names': ['ApproximateReceiveCount'],
                 'message_attribute_names': []}
        ),
        (
                ['ALL'],
                {'message_system_attribute_names': ['ALL'],
                 'message_attribute_names': []}
        ),
        (
                ['SenderId', 'SentTimestamp'],
                {
                    'message_system_attribute_names': ['SenderId',
                                                       'ApproximateReceiveCount',
                                                       'SentTimestamp'],
                    'message_attribute_names': []
                }
        ),
        # As a dict using only System Attributes
        (
                {'MessageSystemAttributeNames': ['All']},
                {
                    'message_system_attribute_names': ['ALL'],
                    'message_attribute_names': []
                }
        ),
        (
                {'MessageSystemAttributeNames': ['SenderId', 'SentTimestamp']},
                {
                    'message_system_attribute_names': ['SenderId',
                                                       'ApproximateReceiveCount',
                                                       'SentTimestamp'],
                    'message_attribute_names': []
                }
        ),
        (
                {'MessageSystemAttributeNames_BAD_KEY': ['That', 'This']},
                {
                    'message_system_attribute_names': ['ApproximateReceiveCount'],
                    'message_attribute_names': []
                }
        ),
        # As a dict using only Message Attributes
        (
                {'MessageAttributeNames': ['All']},
                {
                    'message_system_attribute_names': ['ApproximateReceiveCount'],
                    'message_attribute_names': ["ALL"]
                }
        ),
        (
                {'MessageAttributeNames': ['CustomProp', 'CustomProp2']},
                {
                    'message_system_attribute_names': ['ApproximateReceiveCount'],
                    'message_attribute_names': ['CustomProp', 'CustomProp2']
                }
        ),
        (
                {'MessageAttributeNames_BAD_KEY': ['That', 'This']},
                {
                    'message_system_attribute_names': ['ApproximateReceiveCount'],
                    'message_attribute_names': []
                }
        ),
        # all together now...
        (
                {
                    'MessageSystemAttributeNames': ['SenderId', 'SentTimestamp'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']},
                {
                    'message_system_attribute_names': ['SenderId', 'SentTimestamp',
                                                       'ApproximateReceiveCount'],
                    'message_attribute_names': ['CustomProp', 'CustomProp2']
                }
        ),
    ])
    @pytest.mark.usefixtures('hub')
    def test_fetch_message_attributes(self, fetch_attributes, expected):
        self.connection.transport_options[
            'fetch_message_attributes'] = fetch_attributes  # type: ignore
        async_sqs_conn = self.channel.asynsqs(self.queue_name)
        assert async_sqs_conn.message_system_attribute_names == sorted(
            expected['message_system_attribute_names'])
        assert async_sqs_conn.message_attribute_names == expected[
            'message_attribute_names']

    @pytest.mark.usefixtures('hub')
    def test_fetch_message_attributes_does_not_exist(self):
        self.connection.transport_options = {}
        async_sqs_conn = self.channel.asynsqs(self.queue_name)
        assert async_sqs_conn.message_system_attribute_names == [
            'ApproximateReceiveCount']
        assert async_sqs_conn.message_attribute_names == []

    def test_drain_events_with_empty_list(self):
        def mock_can_consume():
            return False

        self.channel.qos.can_consume = mock_can_consume
        with pytest.raises(Empty):
            self.channel.drain_events()

    def test_drain_events_with_prefetch_5(self):
        # Generate 20 messages
        message_count = 20
        prefetch_count = 5

        current_delivery_tag = [1]

        # Set the prefetch_count to 5
        self.channel.qos.prefetch_count = prefetch_count
        self.channel.connection._deliver = Mock(name='_deliver')

        def on_message_delivered(message, queue):
            current_delivery_tag[0] += 1
            self.channel.qos.append(message, current_delivery_tag[0])

        self.channel.connection._deliver.side_effect = on_message_delivered

        # Now, generate all the messages
        for i in range(message_count):
            self.producer.publish('message: %s' % i)

        # Now drain all the events
        for i in range(1000):
            try:
                self.channel.drain_events(timeout=0)
            except Empty:
                break
        else:
            assert False, 'disabled infinite loop'

        self.channel.qos._flush()
        assert len(self.channel.qos._delivered) == prefetch_count

        assert self.channel.connection._deliver.call_count == prefetch_count

    def test_drain_events_with_prefetch_none(self):
        # Generate 20 messages
        message_count = 20
        expected_receive_messages_count = 3

        current_delivery_tag = [1]

        # Set the prefetch_count to None
        self.channel.qos.prefetch_count = None
        self.channel.connection._deliver = Mock(name='_deliver')

        def on_message_delivered(message, queue):
            current_delivery_tag[0] += 1
            self.channel.qos.append(message, current_delivery_tag[0])

        self.channel.connection._deliver.side_effect = on_message_delivered

        # Now, generate all the messages
        for i in range(message_count):
            self.producer.publish('message: %s' % i)

        # Now drain all the events
        for i in range(1000):
            try:
                self.channel.drain_events(timeout=0)
            except Empty:
                break
        else:
            assert False, 'disabled infinite loop'

        assert self.channel.connection._deliver.call_count == message_count

        # How many times was the SQSConnectionMock receive_message method
        # called?
        assert (expected_receive_messages_count ==
                self.sqs_conn_mock._receive_messages_calls)

    def test_basic_ack(self, ):
        """Test that basic_ack calls the delete_message properly"""
        message = {
            'sqs_message': {
                'ReceiptHandle': '1'
            },
            'sqs_queue': 'testing_queue'
        }
        mock_messages = Mock()
        mock_messages.delivery_info = message
        self.channel.qos.append(mock_messages, 1)
        self.channel.sqs().delete_message = Mock()
        self.channel.basic_ack(1)
        self.sqs_conn_mock.delete_message.assert_called_with(
            QueueUrl=message['sqs_queue'],
            ReceiptHandle=message['sqs_message']['ReceiptHandle']
        )
        assert {1} == self.channel.qos._dirty

    @patch('kombu.transport.virtual.base.Channel.basic_ack')
    @patch('kombu.transport.virtual.base.Channel.basic_reject')
    def test_basic_ack_with_mocked_channel_methods(self, basic_reject_mock,
                                                   basic_ack_mock):
        """Test that basic_ack calls the delete_message properly"""
        message = {
            'sqs_message': {
                'ReceiptHandle': '1'
            },
            'sqs_queue': 'testing_queue'
        }
        mock_messages = Mock()
        mock_messages.delivery_info = message
        self.channel.qos.append(mock_messages, 1)
        self.channel.sqs().delete_message = Mock()
        self.channel.basic_ack(1)
        self.sqs_conn_mock.delete_message.assert_called_with(
            QueueUrl=message['sqs_queue'],
            ReceiptHandle=message['sqs_message']['ReceiptHandle']
        )
        basic_ack_mock.assert_called_with(1)
        assert not basic_reject_mock.called

    @patch('kombu.transport.virtual.base.Channel.basic_ack')
    @patch('kombu.transport.virtual.base.Channel.basic_reject')
    def test_basic_ack_without_sqs_message(self, basic_reject_mock,
                                           basic_ack_mock):
        """Test that basic_ack calls the delete_message properly"""
        message = {
            'sqs_queue': 'testing_queue'
        }
        mock_messages = Mock()
        mock_messages.delivery_info = message
        self.channel.qos.append(mock_messages, 1)
        self.channel.sqs().delete_message = Mock()
        self.channel.basic_ack(1)
        assert not self.sqs_conn_mock.delete_message.called
        basic_ack_mock.assert_called_with(1)
        assert not basic_reject_mock.called

    @patch('kombu.transport.virtual.base.Channel.basic_ack')
    @patch('kombu.transport.virtual.base.Channel.basic_reject')
    def test_basic_ack_invalid_receipt_handle(self, basic_reject_mock,
                                              basic_ack_mock):
        """Test that basic_ack calls the delete_message properly"""
        message = {
            'sqs_message': {
                'ReceiptHandle': '2'
            },
            'sqs_queue': 'testing_queue'
        }
        error_response = {
            'Error': {
                'Code': 'InvalidParameterValue',
                'Message': 'Value 2 for parameter ReceiptHandle is invalid.'
                           ' Reason: The receipt handle has expired.'
            }
        }
        operation_name = 'DeleteMessage'

        mock_messages = Mock()
        mock_messages.delivery_info = message
        self.channel.qos.append(mock_messages, 2)
        self.channel.sqs().delete_message = Mock()
        self.channel.sqs().delete_message.side_effect = ClientError(
            error_response=error_response,
            operation_name=operation_name
        )
        self.channel.basic_ack(2)
        self.sqs_conn_mock.delete_message.assert_called_with(
            QueueUrl=message['sqs_queue'],
            ReceiptHandle=message['sqs_message']['ReceiptHandle']
        )
        basic_ack_mock.assert_called_once_with(2)
        basic_reject_mock.assert_not_called()

    @pytest.mark.parametrize('queue_name', ['queue-1', 'queue-3.fifo'])
    @pytest.mark.parametrize('error_code', [
        'InvalidParameterValue', 'ReceiptHandleIsInvalid', 'InternalError',
    ])
    def test_basic_ack_delete_error_with_backoff(
        self, queue_name, error_code,
    ):
        task_name = 'svc.tasks.tasks.task1'
        queue_config = {
            **example_predefined_queues[queue_name],
            'backoff_tasks': [task_name],
            'backoff_policy': {1: 10},
        }
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': {queue_name: queue_config},
        })
        channel = connection.channel()
        channel.basic_qos(0, 1, False)
        delivery_tag = 'EXPIRED_RECEIPT_HANDLE'
        message = channel.Message({
            'body': 'COPY_PROBE_123',
            'headers': {'task': task_name},
            'properties': {
                'delivery_tag': delivery_tag,
                'delivery_info': {
                    'routing_key': queue_name,
                    'sqs_queue': queue_config['url'],
                    'sqs_message': {
                        'ReceiptHandle': delivery_tag,
                        'Attributes': {'ApproximateReceiveCount': '1'},
                    },
                },
            },
        }, channel=channel)
        channel.qos.append(message, delivery_tag)
        assert not channel.qos.can_consume()

        error_response = {'Error': {
            'Code': error_code,
            'Message': 'The receipt handle has expired.',
        }}
        client = Mock()
        client.delete_message.side_effect = ClientError(
            error_response, 'DeleteMessage',
        )
        if error_code != 'InternalError':
            client.change_message_visibility.side_effect = ClientError(
                error_response, 'ChangeMessageVisibility',
            )
        channel.sqs = Mock(return_value=client)

        message.ack()

        client.delete_message.assert_called_once_with(
            QueueUrl=queue_config['url'], ReceiptHandle=delivery_tag,
        )
        if error_code == 'InternalError':
            client.change_message_visibility.assert_called_once_with(
                QueueUrl=queue_config['url'], ReceiptHandle=delivery_tag,
                VisibilityTimeout=10,
            )
        else:
            client.change_message_visibility.assert_not_called()
        assert message.acknowledged
        assert channel.qos.can_consume()

    def _prefetched_message(self, queue_name, task_name, delivery_tag):
        """Return a channel holding one delivery in its only prefetch slot."""
        queue_config = {
            **example_predefined_queues[queue_name],
            'backoff_tasks': [task_name],
            'backoff_policy': {1: 10},
        }
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': {queue_name: queue_config},
        })
        channel = connection.channel()
        channel.basic_qos(0, 1, False)
        message = channel.Message({
            'body': 'COPY_PROBE_123',
            'headers': {'task': task_name},
            'properties': {
                'delivery_tag': delivery_tag,
                'delivery_info': {
                    'routing_key': queue_name,
                    'sqs_queue': queue_config['url'],
                    'sqs_message': {
                        'ReceiptHandle': delivery_tag,
                        'Attributes': {'ApproximateReceiveCount': '1'},
                    },
                },
            },
        }, channel=channel)
        channel.qos.append(message, delivery_tag)
        assert not channel.qos.can_consume()
        return connection, channel, message, queue_config

    @pytest.mark.parametrize('error', [
        ConnectTimeoutError(endpoint_url='https://sqs.example.com/'),
        EndpointConnectionError(endpoint_url='https://sqs.example.com/'),
        ReadTimeoutError(endpoint_url='https://sqs.example.com/'),
        OSError('Connection reset by peer'),
        # BaseException, e.g. an interrupt or a gevent Timeout mid-request.
        KeyboardInterrupt(),
    ])
    def test_basic_ack_network_error_releases_delivery(self, error):
        """A delete that fails to complete still frees the prefetch slot."""
        task_name = 'svc.tasks.tasks.task1'
        delivery_tag = 'RECEIPT_HANDLE'
        _, channel, message, queue_config = self._prefetched_message(
            'queue-1', task_name, delivery_tag,
        )
        client = Mock()
        client.delete_message.side_effect = error
        channel.sqs = Mock(return_value=client)

        with pytest.raises(type(error)):
            message.ack()

        client.delete_message.assert_called_once_with(
            QueueUrl=queue_config['url'], ReceiptHandle=delivery_tag,
        )
        # No backoff: changing the visibility would fail the same way.
        client.change_message_visibility.assert_not_called()
        # The message was not deleted, so it is not acknowledged; SQS
        # redelivers it after the visibility timeout.
        assert not message.acknowledged
        assert channel.qos.can_consume()

    def test_basic_ack_access_denied_releases_delivery(self):
        """AccessDenied still raises, but no longer holds the prefetch slot."""
        task_name = 'svc.tasks.tasks.task1'
        delivery_tag = 'RECEIPT_HANDLE'
        _, channel, message, queue_config = self._prefetched_message(
            'queue-1', task_name, delivery_tag,
        )
        client = Mock()
        client.delete_message.side_effect = ClientError({'Error': {
            'Code': 'AccessDenied',
            'Message': 'Access to the resource is denied.',
        }}, 'DeleteMessage')
        channel.sqs = Mock(return_value=client)

        with pytest.raises(SQS.AccessDeniedQueueException):
            message.ack()

        client.delete_message.assert_called_once_with(
            QueueUrl=queue_config['url'], ReceiptHandle=delivery_tag,
        )
        client.change_message_visibility.assert_not_called()
        assert not message.acknowledged
        assert channel.qos.can_consume()

    def test_basic_ack_network_error_logged_by_ack_log_error(self):
        """The failure is logged and the consumer can fetch the next message.

        ``Message.ack_log_error`` (used by Celery) swallows the transport's
        connection errors, so without the slot being freed a consumer with a
        prefetch count of one would never poll SQS again.
        """
        task_name = 'svc.tasks.tasks.task1'
        connection, channel, message, _ = self._prefetched_message(
            'queue-1', task_name, 'RECEIPT_HANDLE',
        )
        client = Mock()
        client.delete_message.side_effect = ConnectTimeoutError(
            endpoint_url='https://sqs.example.com/',
        )
        channel.sqs = Mock(return_value=client)
        logger = Mock()

        message.ack_log_error(logger, connection.connection_errors)

        logger.critical.assert_called_once()
        assert channel.qos.can_consume()
        assert channel.qos.can_consume_max_estimate() == 1

    @patch('kombu.transport.virtual.base.Channel.basic_ack')
    @patch('kombu.transport.virtual.base.Channel.basic_reject')
    def test_basic_ack_access_denied(self, basic_reject_mock, basic_ack_mock):
        """Test that basic_ack raises AccessDeniedQueueException when
           access is denied"""
        message = {
            'sqs_message': {
                'ReceiptHandle': '2'
            },
            'sqs_queue': 'testing_queue'
        }
        error_response = {
            'Error': {
                'Code': 'AccessDenied',
                'Message': """An error occurred (AccessDenied) when calling the
                              DeleteMessage operation."""
            }
        }
        operation_name = 'DeleteMessage'

        mock_messages = Mock()
        mock_messages.delivery_info = message
        self.channel.qos.append(mock_messages, 2)
        self.channel.sqs().delete_message = Mock()
        self.channel.sqs().delete_message.side_effect = ClientError(
            error_response=error_response,
            operation_name=operation_name
        )

        # Expecting the custom AccessDeniedQueueException to be raised
        with pytest.raises(SQS.AccessDeniedQueueException):
            self.channel.basic_ack(2)

        self.sqs_conn_mock.delete_message.assert_called_with(
            QueueUrl=message['sqs_queue'],
            ReceiptHandle=message['sqs_message']['ReceiptHandle']
        )
        assert not basic_reject_mock.called
        basic_ack_mock.assert_called_once_with(2)

    def test_reject_when_no_predefined_queues(self):
        connection = Connection(transport=SQS.Transport, transport_options={})
        channel = connection.channel()

        mock_apply_backoff_policy = Mock()
        channel.qos.apply_backoff_policy = mock_apply_backoff_policy
        queue_name = "queue-1"

        exchange = Exchange('test_SQS', type='direct')
        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        message_mock = Mock()
        message_mock.delivery_info = {'routing_key': queue_name}
        channel.qos._delivered['test_message_id'] = message_mock
        channel.qos.reject('test_message_id')
        mock_apply_backoff_policy.assert_not_called()

    def test_predefined_queues_primes_queue_cache(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        assert 'queue-1' in channel._queue_cache
        assert 'queue-2' in channel._queue_cache

    def test_predefined_queues_new_queue_raises_if_queue_not_exists(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        with pytest.raises(SQS.UndefinedQueueException):
            channel._new_queue('queue-99')

    def test_predefined_queues_get_from_sqs(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        def message_to_python(message, queue_name, queue):
            return message

        channel._message_to_python = Mock(side_effect=message_to_python)

        queue_name = "queue-1"

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)
        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        # Getting a single message
        p.publish('message')
        result = channel._get(queue_name)

        assert 'Body' in result.keys()

        # Getting many messages
        for i in range(3):
            p.publish(f'message: {i}')

        channel.connection._deliver = Mock(name='_deliver')
        channel._get_bulk(queue_name, max_if_unlimited=3)
        channel.connection._deliver.assert_called()

        assert len(channel.sqs(queue_name)._queues[queue_name].messages) == 0

    def test_predefined_queues_backoff_policy(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        def apply_backoff_policy(
            queue_name, delivery_tag, retry_policy, backoff_tasks
        ):
            return None

        mock_apply_policy = Mock(side_effect=apply_backoff_policy)
        channel.qos.apply_backoff_policy = mock_apply_policy
        queue_name = "queue-1"

        exchange = Exchange('test_SQS', type='direct')
        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        message_mock = Mock()
        message_mock.delivery_info = {'routing_key': queue_name}
        channel.qos._delivered['test_message_id'] = message_mock
        channel.qos.reject('test_message_id')
        mock_apply_policy.assert_called_once_with(
            'queue-1', 'test_message_id',
            {1: 10, 2: 20, 3: 40, 4: 80, 5: 320, 6: 640},
            ['svc.tasks.tasks.task1']
        )

    def test_predefined_queues_change_visibility_timeout(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = "queue-1"

        exchange = Exchange('test_SQS', type='direct')
        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        message_mock = Mock()
        message_mock.delivery_info = {'routing_key': queue_name}
        message_mock.headers = {"task": "svc.tasks.tasks.task1"}
        message_mock.properties = {"delivery_info": {"sqs_message": {"Attributes": {"ApproximateReceiveCount": 2}}}}
        channel.qos._delivered['test_message_id'] = message_mock

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        channel.qos.reject('test_message_id')

        sqs_queue_mock.change_message_visibility.assert_called_once_with(
            QueueUrl='https://sqs.us-east-1.amazonaws.com/xxx/queue-1',
            ReceiptHandle='test_message_id', VisibilityTimeout=20)

    QUEUE_1_URL = 'https://sqs.us-east-1.amazonaws.com/xxx/queue-1'

    @pytest.fixture
    def reject_channel(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-1'
        exchange = Exchange('test_SQS', type='direct')
        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        message_mock = Mock()
        message_mock.delivery_info = {
            'routing_key': queue_name,
            'sqs_queue': self.QUEUE_1_URL,
            'sqs_message': {'ReceiptHandle': 'receipt-handle'},
        }
        message_mock.headers = {'task': 'svc.tasks.tasks.task2'}
        message_mock.properties = {'delivery_info': {'sqs_message': {
            'Attributes': {'ApproximateReceiveCount': 2}}}}
        channel.qos._delivered['test_message_id'] = message_mock

        channel.sqs = Mock()
        channel.sqs.return_value.get_queue_attributes.return_value = {
            'Attributes': {},
        }
        channel._restore_at_beginning = Mock()
        yield channel, message_mock
        # A mock left here cannot be pickled when kombu dumps unacked
        # messages at exit.
        channel.qos._delivered.clear()

    def test_basic_reject_without_requeue_deletes_message(
            self, reject_channel):
        channel, _ = reject_channel

        channel.basic_reject('test_message_id', requeue=False)

        channel.sqs.assert_called_with(queue='queue-1')
        sqs = channel.sqs.return_value
        sqs.get_queue_attributes.assert_called_once_with(
            QueueUrl=self.QUEUE_1_URL, AttributeNames=['RedrivePolicy'],
        )
        sqs.delete_message.assert_called_once_with(
            QueueUrl=self.QUEUE_1_URL, ReceiptHandle='receipt-handle',
        )
        sqs.change_message_visibility.assert_not_called()
        channel._restore_at_beginning.assert_not_called()
        assert channel.qos._dirty == {'test_message_id'}

    def test_basic_reject_without_routing_key_deletes_message(
            self, reject_channel):
        channel, message = reject_channel
        del message.delivery_info['routing_key']

        channel.basic_reject('test_message_id', requeue=False)

        channel.sqs.assert_called_with(queue=None)
        channel.sqs.return_value.delete_message.assert_called_once_with(
            QueueUrl=self.QUEUE_1_URL, ReceiptHandle='receipt-handle',
        )
        assert channel.qos._dirty == {'test_message_id'}

    def test_basic_reject_with_requeue_does_not_delete_message(
            self, reject_channel):
        channel, message = reject_channel

        channel.basic_reject('test_message_id', requeue=True)

        channel.sqs.return_value.delete_message.assert_not_called()
        channel._restore_at_beginning.assert_called_once_with(message)
        assert channel.qos._dirty == {'test_message_id'}

    def test_basic_reject_backoff_task_applies_backoff_policy(
            self, reject_channel):
        channel, message = reject_channel
        message.headers = {'task': 'svc.tasks.tasks.task1'}

        channel.basic_reject('test_message_id', requeue=False)

        sqs = channel.sqs.return_value
        sqs.delete_message.assert_not_called()
        sqs.change_message_visibility.assert_called_once_with(
            QueueUrl=self.QUEUE_1_URL,
            ReceiptHandle='test_message_id', VisibilityTimeout=20)
        assert channel.qos._dirty == {'test_message_id'}

    @pytest.mark.parametrize('missing_key', ['sqs_message', 'sqs_queue'])
    def test_basic_reject_without_sqs_info_does_not_delete(
            self, reject_channel, missing_key):
        channel, message = reject_channel
        del message.delivery_info[missing_key]

        channel.basic_reject('test_message_id', requeue=False)

        channel.sqs.return_value.delete_message.assert_not_called()
        assert channel.qos._dirty == {'test_message_id'}

    def test_basic_reject_unknown_delivery_tag(self, reject_channel):
        channel, _ = reject_channel

        channel.basic_reject('unknown', requeue=False)

        channel.sqs.return_value.delete_message.assert_not_called()
        assert channel.qos._dirty == {'unknown'}

    def test_basic_reject_queue_with_redrive_policy_keeps_message(
            self, reject_channel):
        channel, _ = reject_channel
        sqs = channel.sqs.return_value
        sqs.get_queue_attributes.return_value = {'Attributes': {
            'RedrivePolicy': '{"maxReceiveCount": "3"}',
        }}

        channel.basic_reject('test_message_id', requeue=False)

        sqs.delete_message.assert_not_called()
        assert channel.qos._dirty == {'test_message_id'}

    def test_basic_reject_reads_redrive_policy_once_per_queue(
            self, reject_channel):
        channel, message = reject_channel
        channel.qos._delivered['other_message_id'] = message

        channel.basic_reject('test_message_id', requeue=False)
        channel.basic_reject('other_message_id', requeue=False)

        sqs = channel.sqs.return_value
        sqs.get_queue_attributes.assert_called_once()
        assert sqs.delete_message.call_count == 2
        assert [has_policy for has_policy, _ in
                channel.connection._redrive_policies.values()] == [False]

    @pytest.mark.parametrize('first,then', [
        ({}, {'RedrivePolicy': '{"maxReceiveCount": "3"}'}),
        ({'RedrivePolicy': '{"maxReceiveCount": "3"}'}, {}),
    ])
    def test_basic_reject_rereads_redrive_policy_after_ttl(
            self, reject_channel, first, then):
        # A dead-letter queue is usually added to a live queue once
        # messages start looping. Deleting a rejected message can't be
        # undone, so a cached answer must not outlive the TTL.
        channel, message = reject_channel
        channel.qos._delivered['later_message_id'] = message
        channel.qos._delivered['after_ttl_message_id'] = message
        sqs = channel.sqs.return_value
        sqs.get_queue_attributes.side_effect = [
            {'Attributes': first}, {'Attributes': then},
        ]
        clock = [1000.0]

        with patch('kombu.transport.SQS.monotonic', lambda: clock[0]):
            channel.basic_reject('test_message_id', requeue=False)
            clock[0] += channel.redrive_policy_cache_ttl - 1
            channel.basic_reject('later_message_id', requeue=False)
            assert sqs.get_queue_attributes.call_count == 1
            clock[0] += 1
            channel.basic_reject('after_ttl_message_id', requeue=False)

        assert sqs.get_queue_attributes.call_count == 2
        deletes_before_ttl = 0 if 'RedrivePolicy' in first else 2
        deletes_after_ttl = 0 if 'RedrivePolicy' in then else 1
        assert sqs.delete_message.call_count == (
            deletes_before_ttl + deletes_after_ttl)

    @pytest.mark.parametrize('error_code,cached', [
        ('AccessDenied', True),
        ('InternalError', False),
    ])
    def test_basic_reject_redrive_policy_read_fails_keeps_message(
            self, reject_channel, caplog, error_code, cached):
        channel, _ = reject_channel
        sqs = channel.sqs.return_value
        sqs.get_queue_attributes.side_effect = ClientError(
            {'Error': {'Code': error_code, 'Message': 'boom'}},
            'GetQueueAttributes',
        )

        with caplog.at_level(logging.WARNING):
            channel.basic_reject('test_message_id', requeue=False)

        sqs.delete_message.assert_not_called()
        assert channel.qos._dirty == {'test_message_id'}
        assert 'Could not read the redrive policy' in caplog.text
        assert (self.QUEUE_1_URL in channel.connection._redrive_policies) \
            is cached

    @pytest.mark.parametrize('error_code', [
        'InvalidParameterValue', 'ReceiptHandleIsInvalid', 'InternalError',
    ])
    def test_basic_reject_delete_client_error_is_logged(
            self, reject_channel, caplog, error_code):
        channel, _ = reject_channel
        channel.sqs.return_value.delete_message.side_effect = ClientError(
            {'Error': {'Code': error_code, 'Message': 'boom'}},
            'DeleteMessage',
        )

        with caplog.at_level(logging.WARNING):
            channel.basic_reject('test_message_id', requeue=False)

        assert channel.qos._dirty == {'test_message_id'}
        assert 'Could not delete rejected message' in caplog.text

    def test_basic_reject_releases_delivery_when_delete_fails(
            self, reject_channel):
        channel, _ = reject_channel
        channel.sqs.return_value.delete_message.side_effect = OSError()

        with pytest.raises(OSError):
            channel.basic_reject('test_message_id', requeue=False)

        assert channel.qos._dirty == {'test_message_id'}

    @pytest.mark.parametrize(
        'task_name, receive_count, requeued, visibility_timeout', [
            # The backoff delay of the second receive replaces the requeue.
            ('svc.tasks.tasks.task1', '2', False, 20),
            # No backoff delay for a seventh receive: requeued as before.
            ('svc.tasks.tasks.task1', '7', True, 10),
            # Not a backoff task: requeued as before.
            ('svc.tasks.tasks.task2', '2', True, 10),
        ])
    def test_basic_reject_with_requeue_on_backoff_queue(
            self, task_name, receive_count, requeued, visibility_timeout):
        """A requeue on a backoff queue changes the visibility once (#1824)."""
        queue_url = example_predefined_queues['queue-1']['url']
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()
        channel.basic_qos(0, 1, False)
        message = channel.Message({
            'body': 'COPY_PROBE_123',
            'headers': {'task': task_name},
            'properties': {
                'delivery_tag': 'RECEIPT_HANDLE',
                'delivery_info': {
                    'exchange': '',
                    'routing_key': 'queue-1',
                    'sqs_queue': queue_url,
                    'sqs_message': {
                        'ReceiptHandle': 'RECEIPT_HANDLE',
                        'Attributes': {
                            'ApproximateReceiveCount': receive_count,
                        },
                    },
                },
            },
        }, channel=channel)
        channel.qos.append(message, 'RECEIPT_HANDLE')
        client = Mock()
        channel.sqs = Mock(return_value=client)
        put_delivery_info = []
        put = channel._put

        def record_put(queue, payload, **kwargs):
            put_delivery_info.append(
                dict(payload['properties']['delivery_info']))
            return put(queue, payload, **kwargs)

        channel._put = record_put

        message.reject(requeue=True)

        # SQS refuses a second change once the first made it visible.
        client.change_message_visibility.assert_called_once_with(
            QueueUrl=queue_url, ReceiptHandle='RECEIPT_HANDLE',
            VisibilityTimeout=visibility_timeout)
        client.send_message.assert_not_called()
        client.delete_message.assert_not_called()
        assert len(put_delivery_info) == (1 if requeued else 0)
        for delivery_info in put_delivery_info:
            # Restored without the SQS info, which stays on the delivery.
            assert 'sqs_message' not in delivery_info
            assert 'sqs_queue' not in delivery_info
        assert message.delivery_info['sqs_queue'] == queue_url
        assert channel.qos.can_consume()

    def test_is_backoff_task(self, reject_channel):
        channel, message = reject_channel
        message.headers = {'task': 'svc.tasks.tasks.task1'}
        assert channel.qos.is_backoff_task('test_message_id')

        message.headers = {'task': 'svc.tasks.tasks.task2'}
        assert not channel.qos.is_backoff_task('test_message_id')

        message.headers = None
        assert not channel.qos.is_backoff_task('test_message_id')

        assert not channel.qos.is_backoff_task('unknown')

    def test_has_backoff_delay(self, reject_channel):
        channel, message = reject_channel
        attributes = message.properties['delivery_info']['sqs_message'][
            'Attributes']
        message.headers = {'task': 'svc.tasks.tasks.task1'}
        assert channel.qos._has_backoff_delay('test_message_id')

        attributes['ApproximateReceiveCount'] = 7
        assert not channel.qos._has_backoff_delay('test_message_id')

        del attributes['ApproximateReceiveCount']
        assert not channel.qos._has_backoff_delay('test_message_id')

        message.headers = {'task': 'svc.tasks.tasks.task2'}
        assert not channel.qos._has_backoff_delay('test_message_id')

    def test_is_backoff_task_without_backoff_config(self, reject_channel):
        channel, message = reject_channel
        message.headers = {'task': 'svc.tasks.tasks.task1'}
        message.delivery_info['routing_key'] = 'queue-2'
        assert not channel.qos.is_backoff_task('test_message_id')

    def test_predefined_queues_put_to_fifo_queue(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-3.fifo'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message')

        sqs_queue_mock.send_message.assert_called_once()
        assert 'MessageGroupId' in sqs_queue_mock.send_message.call_args[1]
        assert 'MessageDeduplicationId' in \
               sqs_queue_mock.send_message.call_args[1]

    def test_predefined_queues_put_with_message_group_id(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-1'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message', MessageGroupId='test-group-id')

        sqs_queue_mock.send_message.assert_called_once()
        assert 'MessageGroupId' in sqs_queue_mock.send_message.call_args[1]
        assert sqs_queue_mock.send_message.call_args[1]['MessageGroupId'] == 'test-group-id'

    def test_non_fifo_queue_without_message_group_id(self):
        """Test that non-FIFO queues don't get MessageGroupId when not provided"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-1'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message')

        sqs_queue_mock.send_message.assert_called_once()
        assert 'MessageGroupId' not in sqs_queue_mock.send_message.call_args[1]

    def test_fifo_queue_with_custom_message_group_id(self):
        """Test that FIFO queues respect custom MessageGroupId and don't override with 'default'"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-3.fifo'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message', MessageGroupId='custom-group-123')

        sqs_queue_mock.send_message.assert_called_once()
        call_kwargs = sqs_queue_mock.send_message.call_args[1]
        assert 'MessageGroupId' in call_kwargs
        assert call_kwargs['MessageGroupId'] == 'custom-group-123'
        # FIFO queue should also have MessageDeduplicationId
        assert 'MessageDeduplicationId' in call_kwargs

    def test_fifo_queue_with_custom_message_group_id_and_deduplication_id(self):
        """Test FIFO queue with both custom MessageGroupId and MessageDeduplicationId"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-3.fifo'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish(
            'message',
            MessageGroupId='tenant-456',
            MessageDeduplicationId='unique-msg-789'
        )

        sqs_queue_mock.send_message.assert_called_once()
        call_kwargs = sqs_queue_mock.send_message.call_args[1]
        assert call_kwargs['MessageGroupId'] == 'tenant-456'
        assert call_kwargs['MessageDeduplicationId'] == 'unique-msg-789'

    def test_put_keeps_message_attributes_when_the_message_is_sent_again(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()
        channel.sqs = Mock()
        send_message = channel.sqs.return_value.send_message
        attributes = {'tenant': {'DataType': 'String', 'StringValue': '42'}}
        message = channel.prepare_message(
            'body', properties={'message_attributes': attributes},
        )

        channel._put('queue-1', message)
        channel._put('queue-1', message)

        assert [
            sent.kwargs['MessageAttributes']
            for sent in send_message.call_args_list
        ] == [attributes, attributes]
        assert message['properties']['message_attributes'] == attributes
        body = json.loads(
            base64.b64decode(send_message.call_args.kwargs['MessageBody'])
        )
        assert 'message_attributes' not in body['properties']

    def test_put_keeps_message_attributes_on_a_retried_publish(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        sqs_client = Mock()
        sqs_client.send_message.side_effect = [
            EndpointConnectionError(endpoint_url='https://sqs.us-east-1'),
            {'MessageId': '1'},
        ]
        attributes = {'tenant': {'DataType': 'String', 'StringValue': '42'}}

        with patch.object(SQS.Channel, 'sqs', return_value=sqs_client):
            messaging.Producer(connection).publish(
                'body', routing_key='queue-1', retry=True,
                retry_policy={'max_retries': 1, 'interval_start': 0,
                              'interval_step': 0, 'interval_max': 0},
                message_attributes=attributes,
            )

        assert [
            sent.kwargs['MessageAttributes']
            for sent in sqs_client.send_message.call_args_list
        ] == [attributes, attributes]

    def test_fifo_put_reuses_deduplication_id_when_the_message_is_sent_again(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()
        channel.sqs = Mock()
        send_message = channel.sqs.return_value.send_message
        message = channel.prepare_message('body')

        channel._put('queue-3.fifo', message)
        channel._put('queue-3.fifo', message)

        first, second = (
            sent.kwargs['MessageDeduplicationId']
            for sent in send_message.call_args_list
        )
        assert first == second
        assert message['properties']['MessageDeduplicationId'] == first

    def test_fifo_deduplication_id_survives_a_retried_publish(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        sqs_client = Mock()
        sqs_client.send_message.side_effect = [
            ReadTimeoutError(endpoint_url='https://sqs.us-east-1'),
            {'MessageId': '1'},
        ]

        with patch.object(SQS.Channel, 'sqs', return_value=sqs_client):
            messaging.Producer(connection).publish(
                'body', routing_key='queue-3.fifo', retry=True,
                retry_policy={'max_retries': 1, 'interval_start': 0,
                              'interval_step': 0, 'interval_max': 0},
            )

        first, second = (
            sent.kwargs['MessageDeduplicationId']
            for sent in sqs_client.send_message.call_args_list
        )
        assert first == second

    def test_fifo_retried_publish_with_message_attributes_keeps_one_id(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        sqs_client = Mock()
        sqs_client.send_message.side_effect = [
            ReadTimeoutError(endpoint_url='https://sqs.us-east-1'),
            {'MessageId': '1'},
        ]
        attributes = {'tenant': {'DataType': 'String', 'StringValue': '42'}}

        with patch.object(SQS.Channel, 'sqs', return_value=sqs_client):
            messaging.Producer(connection).publish(
                'body', routing_key='queue-3.fifo', retry=True,
                retry_policy={'max_retries': 1, 'interval_start': 0,
                              'interval_step': 0, 'interval_max': 0},
                message_attributes=attributes,
            )

        sent = [c.kwargs for c in sqs_client.send_message.call_args_list]
        first_id, second_id = (s['MessageDeduplicationId'] for s in sent)
        assert first_id == second_id
        assert [s['MessageAttributes'] for s in sent] == [attributes] * 2
        for s in sent:
            body = json.loads(base64.b64decode(s['MessageBody']))
            assert body['properties']['MessageDeduplicationId'] == first_id
            assert 'message_attributes' not in body['properties']

    def test_fifo_each_publish_gets_its_own_deduplication_id(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        sqs_client = Mock()

        with patch.object(SQS.Channel, 'sqs', return_value=sqs_client):
            producer = messaging.Producer(connection)
            producer.publish('first', routing_key='queue-3.fifo')
            producer.publish('second', routing_key='queue-3.fifo')

        first, second = (
            sent.kwargs['MessageDeduplicationId']
            for sent in sqs_client.send_message.call_args_list
        )
        assert first != second

    def test_message_group_id_with_special_characters(self):
        """Test MessageGroupId with special characters"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-1'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock

        # Test with hyphens, underscores, and alphanumeric
        group_id = 'customer-123_tenant-abc-XYZ'
        p.publish('message', MessageGroupId=group_id)

        sqs_queue_mock.send_message.assert_called_once()
        call_kwargs = sqs_queue_mock.send_message.call_args[1]
        assert call_kwargs['MessageGroupId'] == group_id

    def test_standard_queue_with_message_group_id_and_delay(self):
        """Test that non-FIFO queue can have both MessageGroupId and DelaySeconds"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-2'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message', MessageGroupId='group-1', DelaySeconds=5)

        sqs_queue_mock.send_message.assert_called_once()
        call_kwargs = sqs_queue_mock.send_message.call_args[1]
        assert call_kwargs['MessageGroupId'] == 'group-1'
        assert call_kwargs['DelaySeconds'] == 5
        # Non-FIFO queue should not have MessageDeduplicationId
        assert 'MessageDeduplicationId' not in call_kwargs

    def test_message_group_id_with_message_attributes(self):
        """Test that MessageGroupId works alongside message_attributes"""
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-1'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock

        p.publish(
            'message',
            MessageGroupId='group-2',
            message_attributes={
                'CustomAttr': {'DataType': 'String', 'StringValue': 'test'}
            }
        )

        sqs_queue_mock.send_message.assert_called_once()
        call_kwargs = sqs_queue_mock.send_message.call_args[1]
        assert call_kwargs['MessageGroupId'] == 'group-2'
        assert 'MessageAttributes' in call_kwargs
        assert call_kwargs['MessageAttributes']['CustomAttr']['StringValue'] == 'test'

    def test_predefined_queues_put_to_queue(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
        })
        channel = connection.channel()

        queue_name = 'queue-2'

        exchange = Exchange('test_SQS', type='direct')
        p = messaging.Producer(channel, exchange, routing_key=queue_name)

        queue = Queue(queue_name, exchange, queue_name)
        queue(channel).declare()

        channel.sqs = Mock()
        sqs_queue_mock = Mock()
        channel.sqs.return_value = sqs_queue_mock
        p.publish('message', DelaySeconds=10)

        sqs_queue_mock.send_message.assert_called_once()

        assert 'DelaySeconds' in sqs_queue_mock.send_message.call_args[1]
        assert sqs_queue_mock.send_message.call_args[1]['DelaySeconds'] == 10

    @pytest.mark.parametrize('predefined_queues', (
            {
                'invalid-fifo-queue-name': {
                    'url': 'https://sqs.us-east-1.amazonaws.com/xxx/queue.fifo',
                    'access_key_id': 'a',
                    'secret_access_key': 'b'
                }
            },
            {
                'standard-queue.fifo': {
                    'url': 'https://sqs.us-east-1.amazonaws.com/xxx/queue',
                    'access_key_id': 'a',
                    'secret_access_key': 'b'
                }
            }
    ))
    def test_predefined_queues_invalid_configuration(self, predefined_queues):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': predefined_queues,
        })
        with pytest.raises(SQS.InvalidQueueException):
            connection.channel()

    def test_sts_new_session(self):
        # Arrange
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn'
        })
        channel = connection.channel()
        sqs = SQS_Channel_sqs.__get__(channel, SQS.Channel)
        queue_name = 'queue-1'

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client
        mock_generate_sts_session_token.side_effect = [
            {
                'Expiration': 123,
                'SessionToken': 123,
                'AccessKeyId': 123,
                'SecretAccessKey': 123
            }
        ]
        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        sqs(queue=queue_name)

        # Assert
        mock_generate_sts_session_token.assert_called_once()

    def test_sts_new_session_with_buffer_time(self):
        # Arrange
        sts_token_timeout = 900
        sts_token_buffer_time = 60
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn',
            'sts_token_timeout': sts_token_timeout,
            'sts_token_buffer_time': sts_token_buffer_time,
        })
        channel = connection.channel()
        sqs = SQS_Channel_sqs.__get__(channel, SQS.Channel)
        queue_name = 'queue-1'

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client

        expiration_time = datetime.now(timezone.utc) + timedelta(
            seconds=sts_token_timeout)

        mock_generate_sts_session_token.side_effect = [
            {
                'Expiration': expiration_time,
                'SessionToken': 123,
                'AccessKeyId': 123,
                'SecretAccessKey': 123
            }
        ]
        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        sqs(queue=queue_name)

        # Assert
        mock_generate_sts_session_token.assert_called_once()
        assert channel.sts_expiration == expiration_time - timedelta(
            seconds=sts_token_buffer_time)

    def test_sts_session_expired(self):
        # Arrange
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn'
        })
        channel = connection.channel()
        sqs = SQS_Channel_sqs.__get__(channel, SQS.Channel)
        channel.sts_expiration = datetime.now(timezone.utc) - timedelta(days=1)
        queue_name = 'queue-1'

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client
        mock_generate_sts_session_token.side_effect = [
            {
                'Expiration': 123,
                'SessionToken': 123,
                'AccessKeyId': 123,
                'SecretAccessKey': 123
            }
        ]
        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        sqs(queue=queue_name)

        # Assert
        mock_generate_sts_session_token.assert_called_once()

    def test_sts_session_expired_with_buffer_time(self):
        # Arrange
        sts_token_timeout = 900
        sts_token_buffer_time = 60
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn',
            'sts_token_timeout': sts_token_timeout,
            'sts_token_buffer_time': sts_token_buffer_time,
        })
        channel = connection.channel()
        sqs = SQS_Channel_sqs.__get__(channel, SQS.Channel)
        channel.sts_expiration = datetime.now(timezone.utc) - timedelta(days=1)
        queue_name = 'queue-1'

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client

        expiration_time = datetime.now(timezone.utc) + timedelta(
            seconds=sts_token_timeout)

        mock_generate_sts_session_token.side_effect = [
            {
                'Expiration': expiration_time,
                'SessionToken': 123,
                'AccessKeyId': 123,
                'SecretAccessKey': 123
            }
        ]
        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        sqs(queue=queue_name)

        # Assert
        mock_generate_sts_session_token.assert_called_once()
        assert channel.sts_expiration == expiration_time - timedelta(
            seconds=sts_token_buffer_time)

    def test_sts_session_not_expired(self):
        # Arrange
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn'
        })
        channel = connection.channel()
        channel.sts_expiration = datetime.now(timezone.utc) + timedelta(days=1)
        queue_name = 'queue-1'

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client
        channel._predefined_queue_clients.clear()
        channel._predefined_queue_clients[queue_name] = 'mock_client'
        mock_generate_sts_session_token.side_effect = [
            {
                'Expiration': 123,
                'SessionToken': 123,
                'AccessKeyId': 123,
                'SecretAccessKey': 123
            }
        ]
        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        channel.sqs(queue=queue_name)

        # Assert
        mock_generate_sts_session_token.assert_not_called()

    def test_sts_session_with_multiple_predefined_queues(self):
        connection = Connection(transport=SQS.Transport, transport_options={
            'predefined_queues': example_predefined_queues,
            'sts_role_arn': 'test::arn'
        })
        channel = connection.channel()
        sqs = SQS_Channel_sqs.__get__(channel, SQS.Channel)

        mock_generate_sts_session_token = Mock()
        mock_new_sqs_client = Mock()
        channel.new_sqs_client = mock_new_sqs_client
        mock_generate_sts_session_token.return_value = {
            'Expiration': datetime.now(timezone.utc) + timedelta(days=1),
            'SessionToken': 123,
            'AccessKeyId': 123,
            'SecretAccessKey': 123
        }

        channel.generate_sts_session_token = mock_generate_sts_session_token

        # Act
        sqs(queue="queue-1")
        sqs(queue="queue-2")

        # Call queue a second time to check new STS token is not generated
        sqs(queue="queue-2")

        # Assert
        assert mock_generate_sts_session_token.call_count == 2
        assert mock_new_sqs_client.call_count == 2

    def test_message_attribute(self):
        message = 'my test message'
        self.producer.publish(message, message_attributes={
            'Attribute1': {'DataType': 'String',
                           'StringValue': 'STRING_VALUE'}
        }
                              )
        output_message = self.queue(self.channel).get()
        assert message == output_message.payload
        # It's not propagated to the properties
        assert "message_attributes" not in output_message.properties

    def test_exchange_is_fanout_no_defined_queues(self, channel_fixture):
        # Act & assert
        assert channel_fixture._exchange_is_fanout("queue-1") is False

    def test_exchange_is_fanout_with_fanout_exchange(
        self, channel_fixture: SQS.Channel, mock_fanout
    ):
        # Arrange
        channel_fixture.supports_fanout = True

        # One fanout exchange and queue
        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # One direct exchange and queue
        exchange = Exchange("test_SQS", type="direct")
        queue = Queue("queue-2", exchange)
        queue(channel_fixture).declare()

        # Act & Assert
        assert channel_fixture._exchange_is_fanout("test_SQS_fanout") is True
        assert channel_fixture._exchange_is_fanout("test_SQS") is False

    def test_get_exchange_for_queue_with_defined_queue(
        self, channel_fixture: SQS.Channel, mock_fanout
    ):
        # Arrange
        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # Act
        result = channel_fixture._get_exchange_for_queue("queue-1")

        # Assert
        assert result == "test_SQS_fanout"

    def test_get_exchange_for_queue_with_queue_not_defined(
        self, channel_fixture: SQS.Channel, mock_fanout
    ):
        # Arrange
        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # Act
        with pytest.raises(
            UndefinedQueueException, match="Queue 'queue-2' has not been defined."
        ):
            channel_fixture._get_exchange_for_queue("queue-2")

    def test_remove_stale_sns_subscriptions_no_defined_queues(
        self, mock_fanout, channel_fixture
    ):
        # Arrange
        mock_fanout.subscriptions.cleanup.return_value = "This should not be returned"

        # Act
        result = channel_fixture.remove_stale_sns_subscriptions("queue-1")

        # Assert
        assert result is None
        assert mock_fanout.subscriptions.cleanup.call_count == 0

    def test_remove_stale_sns_subscriptions_with_fanout_exchange(
        self, mock_fanout, channel_fixture: SQS.Channel
    ):
        # Arrange
        mock_fanout.subscriptions.cleanup.return_value = None
        channel_fixture.supports_fanout = True

        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # Act
        result = channel_fixture.remove_stale_sns_subscriptions("test_SQS_fanout")

        # Assert
        assert result is None
        assert mock_fanout.subscriptions.cleanup.call_count == 1

    def test_subscribe_queue_to_fanout_exchange_if_required_with_fanout(
        self, mock_fanout, channel_fixture: SQS.Channel
    ):
        # Arrange
        mock_fanout.subscriptions.subscribe_queue.return_value = None
        channel_fixture.supports_fanout = True

        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # Act
        result = channel_fixture._subscribe_queue_to_fanout_exchange_if_required(
            "queue-1"
        )

        # Assert
        assert result is None
        assert mock_fanout.subscriptions.subscribe_queue.call_args_list == [
            call(queue_name="queue-1", exchange_name="test_SQS_fanout")
        ]

    def test_subscribe_queue_to_fanout_exchange_if_required_without_fanout(
        self, mock_fanout, channel_fixture: SQS.Channel
    ):
        # Arrange
        mock_fanout.cleanup.return_value = None
        channel_fixture.supports_fanout = True

        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        exchange = Exchange("test_SQS", type="direct")
        queue = Queue("queue-2", exchange)
        queue(channel_fixture).declare()

        # Act
        result = channel_fixture._subscribe_queue_to_fanout_exchange_if_required(
            "queue-2"
        )

        # Assert
        assert result is None
        assert mock_fanout.subscribe_queue.call_count == 0

    def test_subscribe_queue_to_fanout_exchange_if_required_not_defined(
        self, mock_fanout, channel_fixture: SQS.Channel, caplog
    ):
        # Arrange
        caplog.set_level(logging.DEBUG)
        mock_fanout.cleanup.return_value = None
        channel_fixture.supports_fanout = True

        exchange = Exchange("test_SQS_fanout", type="fanout")
        queue = Queue("queue-1", exchange)
        queue(channel_fixture).declare()

        # Act
        result = channel_fixture._subscribe_queue_to_fanout_exchange_if_required(
            "queue-2"
        )

        # Assert
        assert result is None
        assert mock_fanout.subscribe_queue.call_count == 0
        assert (
                   "Not subscribing queue 'queue-2' to fanout exchange: Queue 'queue-2' has"
                   " not been defined."
               ) in caplog.text

    @patch(
        "kombu.transport.SQS.uuid.uuid4",
        return_value="70c8cdfc-9bec-4d20-bbe1-3c155b794467",
    )
    def test_put_fanout_fifo_queue(
        self, _uuid_mock, mock_fanout, channel_fixture: SQS.Channel
    ):
        # Arrange
        message = {"key1": "This is a value", "key2": 123, "key3": True}

        # Act
        channel_fixture._put_fanout("queue-1.fifo", message, "")

        # Assert
        assert mock_fanout.publish.call_args_list == [
            call(
                exchange_name="queue-1.fifo",
                message='{"key1": "This is a value", "key2": 123, "key3": true}',
                message_attributes=None,
                request_params={
                    "MessageGroupId": "default",
                    "MessageDeduplicationId": "70c8cdfc-9bec-4d20-bbe1-3c155b794467",
                },
            )
        ]

    def test_put_fanout_fifo_queue_custom_msg_groups(
        self, mock_fanout, channel_fixture: SQS.Channel
    ):
        # Arrange
        message = {
            "key1": "This is a value",
            "key2": 123,
            "key3": True,
            "properties": {
                "MessageGroupId": "ThisIsNotDefault",
                "MessageDeduplicationId": "MyDedupId",
            },
        }

        # Act
        channel_fixture._put_fanout("queue-1.fifo", message, "")

        # Assert
        assert mock_fanout.publish.call_args_list == [
            call(
                exchange_name="queue-1.fifo",
                message=(
                    '{"key1": "This is a value", "key2": 123, "key3": true,'
                    ' "properties": {"MessageGroupId": "ThisIsNotDefault", '
                    '"MessageDeduplicationId": "MyDedupId"}}'
                ),
                message_attributes=None,
                request_params={
                    "MessageGroupId": "ThisIsNotDefault",
                    "MessageDeduplicationId": "MyDedupId",
                },
            )
        ]

    def test_put_fanout_fifo_reuses_deduplication_id_when_sent_again(
        self, mock_fanout, channel_fixture: SQS.Channel
    ):
        message = {"body": "This is a value", "properties": {}}

        channel_fixture._put_fanout("queue-1.fifo", message, "")
        channel_fixture._put_fanout("queue-1.fifo", message, "")

        first, second = (
            sent.kwargs["request_params"]["MessageDeduplicationId"]
            for sent in mock_fanout.publish.call_args_list
        )
        assert first == second
        assert message["properties"]["MessageDeduplicationId"] == first

    def test_put_fanout_non_fifo_queue(self, mock_fanout, channel_fixture: SQS.Channel):
        # Arrange
        message = {"key1": "This is a value", "key2": 123, "key3": True}

        # Act
        channel_fixture._put_fanout("queue-1", message, "")

        # Assert
        assert mock_fanout.publish.call_args_list == [
            call(
                exchange_name="queue-1",
                message='{"key1": "This is a value", "key2": 123, "key3": true}',
                message_attributes=None,
                request_params={},
            )
        ]

    def test_put_fanout_with_msg_attrs(self, mock_fanout, channel_fixture: SQS.Channel):
        # Arrange
        message = {
            "key1": "This is a value",
            "key2": 123,
            "key3": True,
            "properties": {
                "message_attributes": {"attr1": "my-attribute-value", "attr2": 123},
            },
        }

        # Act
        channel_fixture._put_fanout("queue-1", message, "")

        # Assert
        assert mock_fanout.publish.call_args_list == [
            call(
                exchange_name="queue-1",
                message=(
                    '{"key1": "This is a value", "key2": 123, "key3": true, '
                    '"properties": {"message_attributes": {"attr1": '
                    '"my-attribute-value", "attr2": 123}}}'
                ),
                message_attributes={"attr1": "my-attribute-value", "attr2": 123},
                request_params={},
            )
        ]

    @pytest.mark.parametrize(
        "sf_transport_value, expected_result",
        [(True, True), (False, False), (None, False)],
    )
    def test_supports_fanout(
        self, sf_transport_value, expected_result, channel_fixture
    ):
        # Arrange
        if sf_transport_value is not None:
            channel_fixture.transport_options["supports_fanout"] = sf_transport_value

        # Act & Assert
        assert channel_fixture.supports_fanout == expected_result

    def test_sqs_client_already_initialised(self, channel_fixture, mock_new_sqs_client):
        # Arrange
        sqs_client_mock = Mock(name="My SQS client")
        channel_fixture._sqs = sqs_client_mock

        # Act
        result = SQS_Channel_sqs.__get__(channel_fixture, SQS.Channel)()

        # Assert
        assert result is sqs_client_mock
        assert mock_new_sqs_client.call_count == 0

    def test_sqs_client_predefined_queue_not_defined(
        self, channel_fixture, mock_new_sqs_client
    ):
        # Arrange
        channel_fixture._sqs = None

        # Act
        with pytest.raises(
            UndefinedQueueException,
            match="Queue with name 'queue-4' must be defined in 'predefined_queues'.",
        ):
            SQS_Channel_sqs.__get__(channel_fixture, SQS.Channel)(queue="queue-4")

        # Assert
        assert mock_new_sqs_client.call_count == 0

    def test_sqs_client_predefined_queue_already_has_client(
        self, channel_fixture, mock_new_sqs_client
    ):
        # Arrange
        mock_client = Mock(name="My SQS client")
        channel_fixture._sqs = None
        channel_fixture._predefined_queue_clients["queue-1"] = mock_client

        # Act
        result = SQS_Channel_sqs.__get__(channel_fixture, SQS.Channel)(queue="queue-1")

        # Assert
        assert result == mock_client
        assert mock_new_sqs_client.call_count == 0

    def test_sqs_client_predefined_queue_does_not_have_client(
        self, channel_fixture, mock_new_sqs_client
    ):
        # Arrange
        queue_2_client = Mock(name="My new SQS client")
        queue_1_client = Mock(name="A different SQS client")
        channel_fixture._sqs = None
        channel_fixture._predefined_queue_clients.clear()
        channel_fixture._predefined_queue_clients["queue-1"] = queue_1_client
        mock_new_sqs_client.return_value = queue_2_client

        # Act
        result = SQS_Channel_sqs.__get__(channel_fixture, SQS.Channel)(queue="queue-2")

        # Assert
        assert channel_fixture._predefined_queue_clients == {
            "queue-1": queue_1_client,
            "queue-2": queue_2_client,
        }
        assert result == queue_2_client
        assert mock_new_sqs_client.call_args_list == [
            call(region="some-aws-region", access_key_id="c", secret_access_key="d")
        ]

    def test_fanout_instance_already_initialised(self, channel_fixture):
        # Arrange
        sns_fanout_mock = Mock(name="SNS Fanout Class")
        channel_fixture._fanout = sns_fanout_mock

        # Act
        result = channel_fixture.fanout

        # Assert
        assert result is sns_fanout_mock

    def test_fanout_client_not_initialised(self, channel_fixture):
        with patch("kombu.transport.SQS.SnsFanout") as fan_mock:
            # Arrange
            channel_fixture._fanout = None

            # Act
            result = channel_fixture.fanout

            # Assert
            assert fan_mock.call_args_list == [call(channel_fixture)]
            assert result == fan_mock()

    @pytest.mark.parametrize("exchanges", [None, example_predefined_exchanges])
    def test_predefined_exchanges(self, exchanges, channel_fixture):
        # Arrange
        if exchanges is None:
            channel_fixture.transport_options.pop("predefined_exchanges", None)
        else:
            channel_fixture.transport_options["predefined_exchanges"] = exchanges

        # Act & Assert
        expected_result = exchanges if exchanges is not None else {}
        assert channel_fixture.predefined_exchanges == expected_result

    @pytest.mark.parametrize('fetch_attributes, call_args', [
        (
                {
                    'MessageSystemAttributeNames': ['SenderId', 'SentTimestamp'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount', 'SenderId', 'SentTimestamp'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
        ),
        (
                {
                    'MessageSystemAttributeNames': ['SenderId', 'SentTimestamp'],
                    'MessageAttributeNames': []
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount', 'SenderId', 'SentTimestamp'],
                },
        ),
        (
                {
                    'MessageSystemAttributeNames': ['SenderId', 'SentTimestamp'],
                    'MessageAttributeNames': None
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount', 'SenderId', 'SentTimestamp'],
                },
        ),
        (
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount', 'SenderId', 'SentTimestamp'],
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount', 'SenderId', 'SentTimestamp'],
                },
        ),
        (
                {
                    'MessageSystemAttributeNames': [],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
        ),
        (
                {
                    'MessageSystemAttributeNames': None,
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
        ),
        (
                {
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
                {
                    'MessageSystemAttributeNames': ['ApproximateReceiveCount'],
                    'MessageAttributeNames': ['CustomProp', 'CustomProp2']
                },
        )
    ])
    def test_receive_message(self, fetch_attributes, call_args):
        # Arrange
        self.connection.transport_options["fetch_message_attributes"] = fetch_attributes

        with patch.object(self.sqs_conn_mock, 'receive_message', wraps=self.sqs_conn_mock.receive_message,
                          name="RxSpy") as rx_spy:
            self.sqs_conn_mock.send_message(QueueUrl=f'https://sqs.us-east-1.amazonaws.com/xxx/{self.queue_name}',
                                            MessageBody='This is a test')

            # Act
            result = self.channel._receive_message(self.queue_name)

            # Assert
            assert 1 == len(result["Messages"])
            assert 'This is a test' == result["Messages"][0]['Body']
            assert rx_spy.call_args_list == [
                call(
                    QueueUrl=f'https://sqs.us-east-1.amazonaws.com/xxx/{self.queue_name}',
                    MaxNumberOfMessages=1, WaitTimeSeconds=10,
                    **call_args
                )]

    @pytest.mark.freeze_time("2025-11-05 14:57:12")
    def test_generate_sts_session_token(self, mock_boto_client):
        # Arrange
        role_arn = "arn:aws:iam::123456789012:role/role-a"
        token_expiry = 123

        # Act
        session_token = self.channel.generate_sts_session_token(role_arn, token_expiry)

        # Assert
        assert session_token == {
            'AccessKeyId': 'AKIAIOSFODNN7EXAMPLE',
            'Expiration': datetime(2025, 11, 5, 14, 57, 12) + timedelta(seconds=token_expiry),
            'SecretAccessKey': 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYzEXAMPLEKEY',
            'SessionToken': 'AQoDYXdzEPT//////////wEXAMPLEtc764bNrC9SAPBSM22wDOk4x4HIZ8j4FZTwdQWLWsKWHGBuFq'
                            'wAeMicRXmxfpSPfIeoIYRqTflfKD8YUuwthAx7mSEI/qkPpKPi/kMcGdQrmGdeehM4IC1NtBmUpp2wU'
                            'E8phUZampKsburEDy0KPkyQDYwT7WZ0wq5VSXDvp75YU9HFvlRd8Tx6q6fE8YQcHNVXAkiY9q6d+xo'
                            '0rKwT38xVqr7ZD0u0iPPkUL64lIZbqBAz+scqKmlzm8FDrypNC9Yjc8fPOLn9FX9KSYvKTr4rvx3iSI'
                            'lTJabIQwj2ICCR/oLxBA==',
        }


class test_SQS_per_connection_state:
    """Queue URLs, the no-ack set and predefined-queue clients are per
    Connection: channels of one Connection share them, separate
    Connections (other region/account/credentials) must not."""

    def setup_method(self):
        self._sqs_patch = patch.object(
            SQS.Channel, 'sqs', lambda self, queue=None: SQSClientMock()
        )
        self._sqs_patch.start()

    def teardown_method(self):
        self._sqs_patch.stop()

    def test_state_not_shared_across_connections(self):
        chan_a = Connection(transport=SQS.Transport).channel()
        chan_b = Connection(transport=SQS.Transport).channel()

        chan_a._queue_cache['orders'] = 'https://sqs.us-east-1/111/orders'
        chan_a._noack_queues.add('orders')
        chan_a._predefined_queue_clients['orders'] = 'client-for-account-a'
        chan_a._predefined_queue_async_clients['orders'] = 'async-for-account-a'

        assert 'orders' not in chan_b._queue_cache
        assert 'orders' not in chan_b._noack_queues
        assert 'orders' not in chan_b._predefined_queue_clients
        assert 'orders' not in chan_b._predefined_queue_async_clients

    def test_state_shared_between_channels_of_one_connection(self):
        conn = Connection(transport=SQS.Transport)
        chan_1 = conn.channel()
        chan_2 = conn.channel()

        chan_1._queue_cache['orders'] = 'https://sqs.us-east-1/111/orders'
        chan_1._noack_queues.add('orders')

        assert chan_2._queue_cache['orders'] == 'https://sqs.us-east-1/111/orders'
        assert 'orders' in chan_2._noack_queues
