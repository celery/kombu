=================================================
 Redis Transport - ``kombu.transport.redis``
=================================================

.. currentmodule:: kombu.transport.redis

.. automodule:: kombu.transport.redis

    .. contents::
        :local:

    Transport
    ---------

    .. autoclass:: Transport
        :members:
        :undoc-members:


    .. rubric:: Transport-specific notes
    .. versionadded:: 5.6.0

    Redis now honours the generic
    :attr:`~kombu.transport.virtual.Transport.polling_interval`
    option (present in SQS, etcd, Zookeeper, …).  When you pass

    .. code-block:: python

        app.conf.broker_transport_options = {"polling_interval": 10}

    the worker uses that value as the *timeout* for the underlying
    ``BRPOP`` call, so it issues at most one poll every 10 seconds
    while the queue is empty.  
    The default remains **1 second** to stay backward-compatible.

    .. versionadded:: 5.7.0

    Supports Queue TTL

    Unacknowledged message restores
    --------------------------------

    With ``ack_emulation`` enabled, delivery records a tag in the unacked
    payload hash and timestamps it in the sorted-set index. A visibility
    timeout makes a tag eligible for a restore scan; it is not an exact
    redelivery deadline. The scanning worker must get an opportunity to run,
    pass the call throttle and acquire the shared restore mutex.

    .. figure:: ../images/redis-restore-sweep.png
        :alt: Restore attempts pass a throttle, compute a cutoff using the scanning worker's visibility timeout, and acquire the shared mutex. Due tags are selected and restored; throttled calls, a held mutex and empty scans do not requeue messages.
        :width: 650px

        Normal Redis restore sweep. The cutoff uses the scanning worker's
        settings. :download:`Editable SVG <../images/redis-restore-sweep.svg>`.
        `Edit diagram <https://svgdiagram.ai/diagram-sources/kombu-redis-restore-sweep?version=1>`__.

    Each selected tag is handled by ``restore_by_tag`` in a Redis transaction:
    the timestamp and payload entry are removed, and a surviving saved payload
    is re-routed with its redelivery flag set. A concurrent acknowledgement may
    have already removed the payload, in which case there is nothing to requeue.
    Acknowledgements also remove the unacked records. This describes broker
    delivery state, not whether application work has completed.

    .. code-block:: python

        app.conf.broker_transport_options = {
            "visibility_timeout": 30,
            "unacked_restore_interval": 5,
            "unacked_restore_throttle": 1,
        }

    .. note::

        ``unacked_restore_interval`` only affects the asynchronous path
        (a prefork worker driven by the event loop on Linux/macOS).  On the
        synchronous path — used by ``eventlet``/``gevent`` pools, on Windows,
        or by any plain ``connection.drain_events()`` loop — there is no
        restore timer; a restore is attempted on every empty poll
        (~``brpop_timeout``, 1 second) and only ``unacked_restore_throttle``
        governs how often Redis is actually scanned.

    .. warning::

        ``restore_visible`` uses the *scanning* worker's own
        ``visibility_timeout`` as the cutoff — the sorted set stores only the
        fetch timestamp, not each message's timeout.  Configure the same
        ``visibility_timeout`` on every worker that may run the sweep,
        otherwise restore timing becomes inconsistent: too low re-queues
        messages that are still being processed (duplicate execution), too
        high delays recovery.

    Dedicated "janitor" worker for green pools
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

    Under the ``eventlet`` and ``gevent`` pools every greenlet runs
    cooperatively in a single OS thread.  A CPU-bound task that does not yield
    blocks the hub, which also stalls the broker consumer loop — so restore
    sweeps (and heartbeats) stop running until the task finishes.  Visibility
    timeouts may then expire without anything re-queuing the affected messages.

    Because the unacked index is global, you can side-step this by running a
    small dedicated **prefork** worker whose only job is to drive restores.
    Point it at the same Redis database and ``global_keyprefix`` as your real
    workers, have it consume a throwaway queue (so ``active_queues`` is
    non-empty and the restore loop fires), give it the *same*
    ``visibility_timeout`` as the rest of the fleet, and tune its restore
    cadence aggressively:

    .. code-block:: python

        # janitor_app.py
        from celery import Celery

        app = Celery("janitor", broker="redis://localhost:6379/0")
        app.conf.broker_transport_options = {
            "visibility_timeout": 3600,        # MUST match the real workers
            "unacked_restore_interval": 5,
            "unacked_restore_throttle": 1,
        }

    .. code-block:: console

        $ celery -A janitor_app worker -P prefork -c 1 -Q janitor_dummy

    The janitor never needs to consume the real queues: ``restore_visible``
    re-routes each recovered message to its original queue using the bindings
    stored in Redis.  Its hub is independent of the green-pool workers, so it
    keeps reaping expired messages even while they are busy with CPU-bound
    work — and it doubles as a safety net for messages stranded by crashed
    workers.

    .. note::

        The janitor only *drives* the sweep; the per-message restore work is
        unchanged, and all workers still contend for the same ``unacked_mutex``
        so a worker holding a live mutex lease prevents another worker from
        starting a sweep.  ``ack_emulation`` must stay enabled
        for the unacked index to exist.

    Streaming credentials / automatic re-authentication
    ----------------------------------------------------
    .. versionadded:: 5.7.0

    The transport supports rotating credentials supplied by a
    ``redis.credentials.StreamingCredentialProvider`` (for example the
    Microsoft Entra ID provider from ``redis-entraid``, or an AWS ElastiCache
    IAM provider).  Configure it like any other credential provider:

    .. code-block:: python

        app.conf.broker_transport_options = {
            "credential_provider": my_streaming_credential_provider,
        }

    Such providers emit a fresh authentication token in the background before
    the current one expires.  redis-py delivers these tokens to *pooled*
    connections when they are released back to the pool, but the Redis
    transport keeps two connections busy for the entire lifetime of the
    worker — the ``BRPOP`` connection (used to consume regular queues) and the
    pub/sub ``LISTEN`` connection (used to consume fanout queues) — so they are
    never released and would otherwise never receive a rotated token.  The
    broker then severs them once the original credentials expire (e.g. AWS
    ElastiCache with IAM auth enforces a hard 12-hour connection limit),
    causing redelivered messages, interrupted in-flight tasks and brief worker
    unavailability.

    To avoid this, the transport periodically flushes any pending token onto
    those long-lived connections from the event loop:

    * the ``BRPOP`` connection is re-authenticated in place with an ``AUTH``
      command, sent only when no blocking pop is in flight;
    * the pub/sub ``LISTEN`` connection cannot process ``AUTH`` while
      subscribed under RESP2, so it is transparently reconnected (and
      re-subscribed) to pick up the new credentials.  Under RESP3, redis-py
      re-authenticates pub/sub connections itself and the transport leaves
      them untouched.

    How often the flush runs is controlled by the ``reauth_check_interval``
    transport option (seconds, default ``10``):

    .. code-block:: python

        app.conf.broker_transport_options = {
            "credential_provider": my_streaming_credential_provider,
            "reauth_check_interval": 10,
        }

    When no streaming credential provider is configured this machinery is a
    cheap no-op, so it is always safe to leave enabled.

    Redis Sentinel: rolling upgrades from kombu < 5.4.0
    ----------------------------------------------------
    .. versionadded:: 5.7.0

    kombu 5.4.0 changed the PUB/SUB topic that the Sentinel transport uses
    for fanout exchanges: it now substitutes the database number into the
    fanout prefix (``/0.celery.pidbox``), where earlier releases used the
    literal prefix (``/{db}.celery.pidbox``).  Fanout is how Celery delivers
    its control commands (``ping``, ``shutdown``, ``rate_limit``, Flower,
    ...), so during a rolling upgrade workers on either side of that release
    no longer see each other's broadcasts.

    Set the ``sentinel_fanout_compat`` transport option on every upgraded
    participant, workers as well as Flower or any other client sending
    control commands, for the duration of the upgrade:

    .. code-block:: python

        app.conf.broker_transport_options = {
            "master_name": "mymaster",
            "sentinel_fanout_compat": True,
        }

    With the option enabled the channel publishes every fanout message to
    both topics and subscribes to both, delivering a message that arrives
    twice only once.  Remove the option once every participant runs a
    release that understands the current topic; turning it off in a rolling
    fashion is safe as well.  The option has no effect when ``fanout_prefix``
    is set to a value without a ``{db}`` placeholder, because old and new
    workers then already share the same topic.

    Recording unacknowledged messages
    ---------------------------------
    .. versionchanged:: 5.7.1

    A consumer takes a message from its queue and records it in ``unacked``
    in the same step, with a Lua script. A consumer killed right after taking
    a message no longer loses it: the message stays in ``unacked`` until the
    ``visibility_timeout`` restores it. Earlier versions took the message with
    ``BRPOP`` and recorded it with a second command, and a kill between the
    two lost the message. A consumer that loses its connection before it
    reads the reply also leaves the message in ``unacked``. ``basic_get``
    records the message the same way, and consumers and ``basic_get`` calls
    with ``no_ack`` record nothing.

    A consumer whose queues are empty waits on a wake list per queue, the key
    ``<queue>\x06\x16wake`` (with ``global_keyprefix`` in front, if set).
    Publishing, batch publishing and restoring a message push a token to that
    list, which holds at most one token, and deleting or purging the queue
    removes it. The wake list expires with a queue that has ``x-expires``.

    Upgrade publishers first. A consumer of this version still receives
    messages from an older publisher, which pushes no token, but only once its
    wait on the wake list times out, after up to ``brpop_timeout`` (1 second,
    or the ``polling_interval`` transport option). Older consumers ignore the
    wake lists.

    Queue arguments
    ---------------
    The following queue argument is supported. Pass it per-queue via
    ``Queue(expires=...)`` or ``Queue(..., queue_arguments={'x-expires': ...})``,
    not as a connection-level transport option.

    ``x-expires`` (int)
        Time in milliseconds for the queue to expire if there is no activity.
        The queue will be automatically deleted after this period of inactivity.

    Channel
    -------

    .. autoclass:: Channel
        :members:
        :undoc-members:

    SentinelChannel
    ---------------

    .. autoclass:: SentinelChannel
        :members:
        :undoc-members:
