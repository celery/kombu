==========================================================
 Connection/Producer Pools - ``kombu.pools``
==========================================================

.. contents::
    :local:
.. currentmodule:: kombu.pools

.. automodule:: kombu.pools
    :members:
    :undoc-members:

.. autoclass:: Connections

.. autoclass:: Producers

.. data:: connections

    The default :class:`Connections` group. Use ``connections[connection]``
    to get the connection pool for a broker.

.. data:: producers

    The default :class:`Producers` group. Use ``producers[connection]``
    to get the producer pool for a broker.
