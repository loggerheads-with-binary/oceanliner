API reference
=============

Everything below is importable from the top-level ``oceanliner`` package.
Messages are ``bytes`` except on object channels. Handles are in-process only
and cannot be pickled or sent to another process. For exception semantics see
:doc:`errors`.

.. currentmodule:: oceanliner

Sync
----

.. autoclass:: Publisher
   :members:
.. autoclass:: Subscriber
   :members:
.. autofunction:: publisher
.. autofunction:: subscriber
.. autofunction:: close
.. autofunction:: reopen
.. autofunction:: sweep_closed
.. autofunction:: list_channels
.. autofunction:: list_closed

Async
-----

.. autoclass:: AsyncPublisher
   :members:
.. autoclass:: AsyncSubscriber
   :members:
.. autofunction:: async_publisher
.. autofunction:: async_subscriber
.. autofunction:: async_close
.. autofunction:: async_reopen
.. autofunction:: async_sweep_closed
.. autofunction:: async_list_channels
.. autofunction:: async_list_closed

Object channels
---------------

.. autoclass:: ObjectPublisher
   :members:
.. autoclass:: ObjectSubscriber
   :members:
.. autoclass:: AsyncObjectPublisher
   :members:
.. autoclass:: AsyncObjectSubscriber
   :members:
.. autofunction:: object_publisher
.. autofunction:: object_subscriber
.. autofunction:: object_close
.. autofunction:: object_reopen
.. autofunction:: object_sweep_closed
.. autofunction:: object_list_channels
.. autofunction:: object_list_closed
.. autofunction:: async_object_publisher
.. autofunction:: async_object_subscriber
.. autofunction:: async_object_close
.. autofunction:: async_object_reopen
.. autofunction:: async_object_sweep_closed
.. autofunction:: async_object_list_channels
.. autofunction:: async_object_list_closed

Errors
------

.. autoexception:: OceanError
.. autoexception:: ChannelClosedError
.. autoexception:: PublishersGoneError
.. autoexception:: SubscriberLagError
   :members:

Logging
-------

.. autofunction:: configure_logging
