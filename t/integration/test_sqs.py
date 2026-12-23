from __future__ import annotations

import ast
import json
import os
import time
import uuid
from unittest.mock import patch

import boto3
import pytest

import kombu
import kombu.asynchronous

from .common import BaseExchangeTypes, BaseMessage, BasicFunctionality


def get_connection(hostname: str = "localhost", port: int = 4100, queue_prefix: str = "") -> kombu.Connection:
    return kombu.Connection(
        f'sqs://{hostname}:{port}',
        userid="TestUsername",  # This can be anything
        password="TestPassword",  # This can be anything
        transport_options={
            "supports_fanout": True,
            "is_secure": False,
            "client-config": {
                "region_name": "us-east-1",
            },
            "queue_name_prefix": queue_prefix,
            "wait_time_seconds": 0,  # Set to 0 to ensure requeue testing works
        },
    )


def _sent_params(params):
    """Return the SendMessage parameters from a ``before-call`` hook.

    The hook receives the prepared *request*, so the delay only appears in the
    serialised body. botocore's ``json`` protocol puts a JSON object there,
    while the ``query`` protocol puts a Python-repr dict literal; this accepts
    both so the test does not depend on the wire protocol.
    """
    body = params.get('body')
    if not body:
        return None
    if isinstance(body, bytes):
        body = body.decode()
    try:
        return json.loads(body)
    except ValueError:
        pass
    try:
        return ast.literal_eval(body)
    except (ValueError, SyntaxError):
        return None


@pytest.fixture()
def hub():
    """Provide a Kombu hub (event loop) for async I/O and callbacks."""
    previous_hub = kombu.asynchronous.get_event_loop()
    h = kombu.asynchronous.Hub()
    kombu.asynchronous.set_event_loop(h)
    yield h
    h.close()
    kombu.asynchronous.set_event_loop(previous_hub)


@pytest.fixture
def test_queue_prefix() -> str:
    """Generate a unique prefix for the test queues to avoid conflicts between test runs."""
    return str(uuid.uuid4())[:8] + "_"


@pytest.fixture()
def invalid_connection(test_queue_prefix):
    return kombu.Connection(
        'sqs://localhost:12345',
        userid="TestUsername",
        password="TestPassword",
        transport_options={
            "supports_fanout": True,
            "is_secure": False,
            "client-config": {
                "region_name": "us-east-1",
            },
            "queue_name_prefix": test_queue_prefix,
        })


@pytest.fixture()
def connection(hub, test_queue_prefix):
    conn = get_connection(
        hostname=os.environ.get('SQS_HOST', 'localhost'),
        port=os.environ.get('SQS_PORT', '4100'),
        queue_prefix=test_queue_prefix,
    )
    conn.transport_options['hub'] = hub
    return conn


@pytest.fixture()
def backoff_queue(connection, test_queue_prefix):
    queue_name = test_queue_prefix + 'ack_backoff'
    with connection as setup:
        client = setup.default_channel.sqs()
        queue_url = client.create_queue(QueueName=queue_name)['QueueUrl']
        try:
            with setup.clone(transport_options={
                **setup.transport_options,
                'queue_name_prefix': '',
                'predefined_queues': {
                    queue_name: {
                        'url': queue_url,
                        'backoff_tasks': ['tasks.example'],
                        'backoff_policy': {1: 10},
                    },
                },
            }) as conn:
                yield conn, kombu.Queue(queue_name, routing_key=queue_name)
        finally:
            client.delete_queue(QueueUrl=queue_url)


@pytest.fixture(autouse=True)
def mock_set_policy():
    """Mock the _set_policy_on_sqs_queue method as this is not supported by GoAws."""
    with patch("kombu.transport.SQS.SNS._SnsSubscription._set_policy_on_sqs_queue") as mock:
        yield mock


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSBasicFunctionality(BasicFunctionality):
    pass


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=5)
class test_SQSBaseExchangeTypes(BaseExchangeTypes):
    def test_fanout(self, connection):
        ex = kombu.Exchange('test_fanout', type='fanout')
        test_queue1 = kombu.Queue('fanout1', exchange=ex)
        consumer1 = self._create_consumer(connection, test_queue1)
        test_queue2 = kombu.Queue('fanout2', exchange=ex)
        consumer2 = self._create_consumer(connection, test_queue2)

        with (
            connection as conn,
            conn.channel() as channel,
            consumer1, consumer2
        ):
            self._publish(channel, ex, [test_queue1, test_queue2])
            conn.drain_events(timeout=1)
            conn.drain_events(timeout=1)


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSMessage(BaseMessage):
    pass


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSPerConnectionState:
    """Queue URLs are cached per Connection, not process-wide."""

    def test_same_queue_name_routes_to_each_connections_own_queue(self, hub, test_queue_prefix):
        # Two Connections whose predefined_queues map `orders` to different
        # SQS queues: opening a channel on the second must not repoint the
        # first one's `orders` at the second one's queue.
        host = os.environ.get('SQS_HOST', 'localhost')
        port = os.environ.get('SQS_PORT', '4100')
        admin = boto3.client(
            'sqs',
            region_name='us-east-1',
            endpoint_url=f'http://{host}:{port}',
            aws_access_key_id='TestUsername',
            aws_secret_access_key='TestPassword',
        )
        url_a = admin.create_queue(QueueName=f'{test_queue_prefix}orders_a')['QueueUrl']
        url_b = admin.create_queue(QueueName=f'{test_queue_prefix}orders_b')['QueueUrl']

        def connection_for(url):
            conn = get_connection(hostname=host, port=port)
            conn.transport_options['predefined_queues'] = {
                'orders': {
                    'url': url,
                    'access_key_id': 'TestUsername',
                    'secret_access_key': 'TestPassword',
                },
            }
            conn.transport_options['hub'] = hub
            return conn

        with connection_for(url_a) as conn_a, connection_for(url_b) as conn_b:
            channel_a = conn_a.channel()
            conn_b.channel()
            kombu.Producer(channel_a).publish({'sent_by': 'a'}, routing_key='orders')

        received_a = admin.receive_message(QueueUrl=url_a, WaitTimeSeconds=1).get('Messages', [])
        received_b = admin.receive_message(QueueUrl=url_b, WaitTimeSeconds=1).get('Messages', [])
        assert len(received_a) == 1
        assert received_b == []


@pytest.mark.env('sqs')
@pytest.mark.parametrize('error_code', [
    'InvalidParameterValue', 'ReceiptHandleIsInvalid',
])
def test_ack_invalid_receipt_with_backoff(backoff_queue, error_code):
    connection, queue = backoff_queue
    messages = []

    def on_message(body, message):
        messages.append(message)

    with connection.channel() as channel, kombu.Consumer(
        channel, [queue], callbacks=[on_message],
        accept=['json'], prefetch_count=1,
    ):
        producer = kombu.Producer(channel)
        producer.publish(
            'first', routing_key=queue.name, serializer='json',
            headers={'task': 'tasks.example'},
        )
        connection.drain_events(timeout=2)
        message = messages.pop()
        assert message.payload == 'first'

        client = channel.sqs(queue.name)
        queue_url = message.delivery_info['sqs_queue']
        client.delete_message(
            QueueUrl=queue_url,
            ReceiptHandle=message.delivery_info['sqs_message']['ReceiptHandle'],
        )
        delete_responses = []

        def invalid_receipt_response(http_response, parsed, **kwargs):
            # GoAws does not return AWS's invalid-receipt error codes.
            delete_responses.append(http_response.status_code)
            parsed['Error']['Code'] = error_code

        event = 'after-call.sqs.DeleteMessage'
        client.meta.events.register(event, invalid_receipt_response)
        try:
            message.ack()
        finally:
            client.meta.events.unregister(event, invalid_receipt_response)
        assert delete_responses == [404]
        assert message.acknowledged

        producer.publish(
            'second', routing_key=queue.name, serializer='json',
            headers={'task': 'tasks.example'},
        )
        connection.drain_events(timeout=2)
        next_message = messages.pop()
        assert next_message.payload == 'second'
        next_message.ack()


@pytest.mark.env('sqs')
def test_reject_no_requeue_is_not_redelivered(connection):
    conn = connection.clone(transport_options={
        **connection.transport_options, 'visibility_timeout': 1,
    })
    with conn, conn.SimpleQueue('reject_no_requeue_vt') as queue:
        queue.put({'Hello': 'World'})
        queue.get(timeout=5).reject(requeue=False)
        time.sleep(2)  # longer than the visibility timeout
        with pytest.raises(queue.Empty):
            queue.get(timeout=2)


@pytest.mark.env('sqs')
def test_reject_no_requeue_with_redrive_policy_is_redelivered(
        connection, test_queue_prefix):
    with connection as conn:
        client = conn.default_channel.sqs()
        dlq_url = client.create_queue(
            QueueName=test_queue_prefix + 'reject_redrive_dlq',
        )['QueueUrl']
        dlq_arn = client.get_queue_attributes(
            QueueUrl=dlq_url, AttributeNames=['QueueArn'],
        )['Attributes']['QueueArn']
        queue_url = client.create_queue(
            QueueName=test_queue_prefix + 'reject_redrive',
            Attributes={
                'VisibilityTimeout': '1',
                'RedrivePolicy': json.dumps({
                    'deadLetterTargetArn': dlq_arn,
                    'maxReceiveCount': '5',
                }),
            },
        )['QueueUrl']
        try:
            with conn.SimpleQueue('reject_redrive') as queue:
                queue.put({'Hello': 'World'})
                queue.get(timeout=5).reject(requeue=False)
                time.sleep(2)  # longer than the visibility timeout
                # Left in the queue, so SQS can move it to the dead-letter
                # queue once it has been received maxReceiveCount times.
                message = queue.get(timeout=5)
                assert message.payload == {'Hello': 'World'}
                message.ack()
        finally:
            client.delete_queue(QueueUrl=queue_url)
            client.delete_queue(QueueUrl=dlq_url)


@pytest.mark.env('sqs')
@pytest.mark.parametrize('task_name, redelivered', [
    # The backoff policy hides a backoff task for 10 seconds.
    ('tasks.example', False),
    # Other tasks are requeued: visible after wait_time_seconds (0 here).
    ('tasks.other', True),
])
def test_reject_requeue_on_backoff_queue(backoff_queue, task_name,
                                         redelivered):
    connection, queue = backoff_queue
    with connection.SimpleQueue(queue) as simple_queue:
        simple_queue.put('payload', headers={'task': task_name})
        simple_queue.get(timeout=5).reject(requeue=True)
        if redelivered:
            simple_queue.get(timeout=5).ack()
        else:
            with pytest.raises(simple_queue.Empty):
                simple_queue.get(timeout=2)


@pytest.mark.env('sqs')
class test_SQSDelaySeconds:
    """Per-message delay reaches SQS from both spellings, coerced and clamped."""

    @pytest.fixture
    def delay_setup(self, connection, test_queue_prefix):
        """One connection for the whole class, plus the params put on the wire.

        The delay is only observable where it is actually consumed, so these
        assertions read the request the transport built rather than the
        properties the caller passed in.

        The recorded entry is read back off the serialised body via
        ``_sent_params``, so the assertions are about what actually went on
        the wire rather than about the properties the caller passed in.
        """
        # The connection applies ``queue_name_prefix`` to whatever routing key
        # it is given, so the queue is created under the prefixed name while
        # publishes address it by the bare name.
        routing_key = 'delayq'
        queue_name = f'{test_queue_prefix}{routing_key}'
        recorded = []

        def record(params, model, **kwargs):
            sent = _sent_params(params)
            if sent is not None:
                recorded.append(sent)

        with connection as conn:
            channel = conn.default_channel
            client = channel.sqs()
            queue_url = client.create_queue(QueueName=queue_name)['QueueUrl']
            event = 'before-call.sqs.SendMessage'
            client.meta.events.register(event, record)
            try:
                yield routing_key, queue_url, channel, client, recorded
            finally:
                client.meta.events.unregister(event, record)
                client.delete_queue(QueueUrl=queue_url)

    @pytest.mark.parametrize('spelling', ['delay_seconds', 'DelaySeconds'])
    def test_both_spellings_reach_sqs(self, delay_setup, spelling):
        """``delay_seconds`` and ``DelaySeconds`` mean the same thing."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'delayed', routing_key=routing_key, serializer='json',
            **{spelling: 30},
        )
        assert recorded[-1].get('DelaySeconds') == 30

    def test_numeric_string_is_coerced(self, delay_setup):
        """A quoted number is still a delay, not a publish-time type error."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'delayed', routing_key=routing_key, serializer='json',
            delay_seconds='30',
        )
        assert recorded[-1].get('DelaySeconds') == 30

    def test_explicit_zero_is_sent(self, delay_setup):
        """SQS accepts a zero delay, so the transport forwards it."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'delayed', routing_key=routing_key, serializer='json',
            delay_seconds=0,
        )
        assert recorded[-1].get('DelaySeconds') == 0

    @pytest.mark.parametrize('spelling', ['delay_seconds', 'DelaySeconds'])
    def test_out_of_range_is_clamped(self, delay_setup, spelling):
        """An out-of-range delay must not fail the publish with an SQS error."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'delayed', routing_key=routing_key, serializer='json',
            **{spelling: 100000},
        )
        assert recorded[-1].get('DelaySeconds') == 900

    @pytest.mark.parametrize('value', ['soon', None, -5])
    def test_unusable_values_publish_without_a_delay(self, delay_setup, value):
        """A typo'd delay costs the delay, not the message."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'immediate', routing_key=routing_key, serializer='json',
            delay_seconds=value,
        )
        assert 'DelaySeconds' not in recorded[-1]

    def test_fifo_queue_sends_no_delay(self, connection, test_queue_prefix):
        """SQS rejects DelaySeconds on a FIFO queue, so none is sent."""
        queue_name = f'{test_queue_prefix}delay.fifo'
        with connection as conn:
            channel = conn.default_channel
            client = channel.sqs()
            queue_url = client.create_queue(
                QueueName=queue_name,
                Attributes={'FifoQueue': 'true'},
            )['QueueUrl']
            recorded = []

            def record(params, model, **kwargs):
                sent = _sent_params(params)
                if sent is not None:
                    recorded.append(sent)

            event = 'before-call.sqs.SendMessage'
            client.meta.events.register(event, record)
            try:
                kombu.Producer(channel).publish(
                    'delayed', routing_key='delay.fifo', serializer='json',
                    delay_seconds=10,
                )
                assert 'DelaySeconds' not in recorded[-1]
            finally:
                client.meta.events.unregister(event, record)
                client.delete_queue(QueueUrl=queue_url)

    def test_no_delay_by_default(self, delay_setup):
        """A publish that asks for nothing must not send a delay."""
        routing_key, _url, channel, _client, recorded = delay_setup
        kombu.Producer(channel).publish(
            'immediate', routing_key=routing_key, serializer='json',
        )
        assert 'DelaySeconds' not in recorded[-1]

    @pytest.mark.flaky(reruns=3, reruns_delay=2)
    def test_delayed_message_is_withheld_until_the_delay_elapses(self, delay_setup):
        """The delay is honoured by the broker, not just sent on the wire."""
        routing_key, queue_url, channel, client, _recorded = delay_setup
        kombu.Producer(channel).publish(
            'delayed', routing_key=routing_key, serializer='json',
            delay_seconds=2,
        )

        def receive():
            return client.receive_message(
                QueueUrl=queue_url, MaxNumberOfMessages=10,
                VisibilityTimeout=1, WaitTimeSeconds=0,
            ).get('Messages', [])

        withheld = [m for m in receive() if m['Body']]
        assert not withheld, 'message became visible before its delay elapsed'

        # Poll rather than sleep a fixed amount: the delay is broker-side, so
        # how long it takes is the broker's business, not this test's.
        deadline = time.monotonic() + 30
        delivered = withheld
        while not delivered and time.monotonic() < deadline:
            time.sleep(0.5)
            delivered = [m for m in receive() if m['Body']]
        assert delivered, 'delayed message never became visible'


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSCancelDuringReceive:
    """A receive that completes after basic_cancel() releases its messages."""

    def test_messages_received_after_cancel_are_released(self, hub, test_queue_prefix):
        host = os.environ.get('SQS_HOST', 'localhost')
        port = os.environ.get('SQS_PORT', '4100')
        conn = get_connection(hostname=host, port=port, queue_prefix=test_queue_prefix)
        # Long poll, so the receive is still in flight when the consumer is cancelled.
        conn.transport_options.update(hub=hub, wait_time_seconds=2)
        queue = kombu.Queue('cancel_during_receive', routing_key='cancel_during_receive')
        received = []
        ready = []
        on_messages_ready = kombu.transport.SQS.Channel._on_messages_ready

        def spy(channel, *args):
            result = on_messages_ready(channel, *args)
            ready.append(result)
            return result

        with conn, patch.object(
            kombu.transport.SQS.Channel, '_on_messages_ready', spy,
        ):
            consumer = kombu.Consumer(
                conn, [queue], callbacks=[lambda body, message: received.append(body)],
                prefetch_count=1,
            )
            consumer.consume()
            conn.register_with_event_loop(hub)
            deadline = time.monotonic() + 0.5
            while time.monotonic() < deadline:
                hub.run_once()

            consumer.cancel()
            kombu.Producer(conn.channel()).publish(
                'late', routing_key=queue.routing_key, declare=[queue],
            )
            deadline = time.monotonic() + 5
            while not ready and time.monotonic() < deadline:
                hub.run_once()

            assert ready == [0]
            assert received == []
            admin = boto3.client(
                'sqs',
                region_name='us-east-1',
                endpoint_url=f'http://{host}:{port}',
                aws_access_key_id='TestUsername',
                aws_secret_access_key='TestPassword',
            )
            queue_url = conn.default_channel._new_queue(queue.name)
            messages = admin.receive_message(
                QueueUrl=queue_url, WaitTimeSeconds=1,
            ).get('Messages', [])
            assert len(messages) == 1
            admin.delete_queue(QueueUrl=queue_url)


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSReconnectAfterHubReset:
    """A consumer reconnected after Hub.reset() keeps receiving messages."""

    def test_reconnected_consumer_receives_after_hub_reset(self, hub, test_queue_prefix):
        # Celery's asynloop calls hub.reset() when a recoverable error
        # escapes the loop, then reconnects on a new connection and channel
        # that share the same hub. The HTTP client cached on the hub must
        # not be the one reset() closed.
        host = os.environ.get('SQS_HOST', 'localhost')
        port = os.environ.get('SQS_PORT', '4100')
        queue = kombu.Queue('reconnect_after_reset', routing_key='reconnect_after_reset')
        wait_time_seconds = 1

        def connect():
            conn = get_connection(hostname=host, port=port, queue_prefix=test_queue_prefix)
            # Long poll, so a receive is in flight when the hub resets.
            conn.transport_options.update(hub=hub, wait_time_seconds=wait_time_seconds)
            return conn

        def run_hub(loop, seconds, until=lambda: False):
            deadline = time.monotonic() + seconds
            while not until() and time.monotonic() < deadline:
                next(loop)

        with connect() as conn:
            kombu.Consumer(conn, [queue]).consume()
            conn.register_with_event_loop(hub)
            run_hub(hub.create_loop(), 0.5)
            hub.reset()

        # The server still completes the receive that was in flight, and a
        # message it returns there stays invisible until its visibility
        # timeout; wait that receive out so the message goes to the new
        # consumer.
        time.sleep(wait_time_seconds + 0.5)
        # reset() also clears the global event loop (#2768), which the new
        # channel reads its hub from; restore it so only #2777 is under test.
        kombu.asynchronous.set_event_loop(hub)
        # Like asynloop on restart, poll through a new loop: the old one is
        # bound to the poller that reset() closed.
        loop = hub.create_loop()
        received = []
        with connect() as conn:
            kombu.Consumer(
                conn, [queue],
                callbacks=[lambda body, message: (received.append(body), message.ack())],
            ).consume()
            conn.register_with_event_loop(hub)
            kombu.Producer(conn.channel()).publish(
                'after reset', routing_key=queue.routing_key, declare=[queue],
            )
            run_hub(loop, 10, until=lambda: received)

            assert received == ['after reset']
            conn.default_channel.sqs().delete_queue(
                QueueUrl=conn.default_channel._new_queue(queue.name),
            )


@pytest.mark.env('sqs')
@pytest.mark.flaky(reruns=5, reruns_delay=2)
class test_SQSHubCloseWithQueuedPoll:
    """Hub.close() with an active consumer whose next poll is queued."""

    def test_hub_close_does_not_raise(self, hub, test_queue_prefix):
        # Hub.close() runs on_close, which closes the HTTP client, before
        # the callbacks still queued on the hub, so the queued poll reaches
        # a closed client.
        host = os.environ.get('SQS_HOST', 'localhost')
        port = os.environ.get('SQS_PORT', '4100')
        conn = get_connection(hostname=host, port=port, queue_prefix=test_queue_prefix)
        conn.transport_options.update(hub=hub, wait_time_seconds=1)
        queue = kombu.Queue('close_with_queued_poll', routing_key='close_with_queued_poll')
        with conn:
            kombu.Consumer(conn, [queue]).consume()
            conn.register_with_event_loop(hub)
            loop = hub.create_loop()
            deadline = time.monotonic() + 0.5
            while time.monotonic() < deadline:
                next(loop)
            channel = conn.default_channel
            # What the channel does after a poll that fetched messages.
            channel._loop1(queue.name, 1)

            hub.close()

            channel.sqs().delete_queue(QueueUrl=channel._new_queue(queue.name))
