API
===

This document details the API of nio.

Logging
-------

matrix-nio writes logs using python's standard `logging` module. In order to see these logs, you will need to configure
`logging`. In order to see all logs matrix-nio produces, you can build off of the following snippet::

    import logging

    logging.basicConfig(level=logging.DEBUG)

This snippet is very loud, and will produce a lot of output. If you want to see less output, you can set the logging
level to `INFO` or `WARNING`. For example::

    import logging

    logging.basicConfig(level=logging.INFO)

In production, it is recommended to use WARNING or higher, as INFO may still be too noisy.

You can also attach your own logs to this system::

    import logging

    logging.basicConfig(level=logging.DEBUG)

    logger = logging.getLogger("my-app")
    logger.info("Hello, world!")

For more information, seek the documentation for the `logging` module at https://docs.python.org/3/library/logging.html

Api
---

.. autoclass:: nio.Api
    :members:
    :undoc-members:

nio Clients
-----------

.. automodule:: nio.client

.. autoclass:: nio.ClientConfig
    :members:

Client
^^^^^^
.. autoclass:: nio.Client
    :members:

AsyncClient
^^^^^^^^^^^

.. autoclass:: nio.AsyncClient
    :members:
    :undoc-members:
    :show-inheritance:

.. autoclass:: nio.TimelineEventProvenance
    :members:

.. autoclass:: nio.TransferMonitor
    :members:
    :undoc-members:
    :show-inheritance:

HttpClient
^^^^^^^^^^

.. autoclass:: nio.HttpClient
    :members:
    :undoc-members:
    :show-inheritance:

Rooms
-----

.. automodule:: nio.rooms
    :members:
    :undoc-members:
    :show-inheritance:

Events
------

.. automodule:: nio.events
    :members:
    :undoc-members:
    :show-inheritance:

.. automodule:: nio.events.misc
    :members:
    :show-inheritance:

Room Events
^^^^^^^^^^^

.. automodule:: nio.events.room_events
    :members:
    :undoc-members:
    :show-inheritance:

Invite Room Events
^^^^^^^^^^^^^^^^^^

.. automodule:: nio.events.invite_events
    :members:
    :undoc-members:
    :show-inheritance:

To-device Events
^^^^^^^^^^^^^^^^

.. automodule:: nio.events.to_device
    :members:
    :undoc-members:
    :show-inheritance:

Ephemeral Events
^^^^^^^^^^^^^^^^

.. automodule:: nio.events.ephemeral
    :members:
    :undoc-members:
    :show-inheritance:

Account Data
^^^^^^^^^^^^

.. automodule:: nio.events.account_data
    :members:
    :undoc-members:
    :show-inheritance:


Building events
---------------
.. automodule:: nio.event_builders
    :members:
    :show-inheritance:

.. autoclass:: nio.event_builders.EventBuilder
    :members:
    :show-inheritance:

Direct messages
^^^^^^^^^^^^^^^

.. automodule:: nio.event_builders.direct_messages
    :members:
    :show-inheritance:

State events
^^^^^^^^^^^^

.. automodule:: nio.event_builders.state_events
    :members:
    :show-inheritance:


Exceptions
----------

.. automodule:: nio.exceptions
    :members:
    :undoc-members:
    :show-inheritance:

Responses
---------

.. automodule:: nio.responses
    :members:
    :undoc-members:


Storage
-------
.. automodule:: nio.store
    :members:
    :undoc-members:

.. autoclass:: nio.store.MatrixStore
    :members:

.. autoclass:: nio.store.DefaultStore
    :show-inheritance:

.. autoclass:: nio.store.SqliteStore
    :show-inheritance:

.. autoclass:: nio.store.SqliteMemoryStore
    :show-inheritance:

Encryption
----------
.. automodule:: nio.crypto

.. autoclass:: nio.crypto.DeviceStore
    :members:

.. autoclass:: nio.crypto.OlmDevice
    :members:

.. autoclass:: nio.crypto.TrustState
    :members:

.. autoclass:: nio.crypto.Sas
    :members:

Encrypted room history for invitees
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

With durable sync, ``AsyncClient.room_invite(room_id, user_id, *, reason=None)``
tries to share past encrypted messages before sending the invite. The room must
be joined, encrypted, and known to have ``shared`` or ``world_readable`` history
visibility. The inviter and recipient devices must be cross-signed. Only keys
marked shareable by their original senders can be included; existing keys without
a mark are not shared. If sharing fails or reaches its 60-second limit, nio still
sends the invite. Ordinary (non-durable) clients can store received shareable
marks and use the common key merge rule, but do not mark their own keys or send
or import history bundles.

The history bundle covers messages sent before the invite. For live messages
between the invite and join, durable sync includes pending invitees as room-key
recipients under ``shared``, ``world_readable``, and ``invited`` visibility, but
not under ``joined``. The normal device verification policy applies: by default,
an unverified invitee device can cause ``OlmUnverifiedDeviceError`` when sending
or encrypting a message.

If you use a custom Classic ``sync_filter``, it must keep
``m.room.history_visibility`` events: nio relies on them to decide whether it
can share encrypted history.

The receiving durable client imports a bundle only from the inviter for a
recent invite it accepted with ``DurableSync.change_membership()``, not
``AsyncClient.join()``. Imported keys let it read old messages; they do not verify
those messages. ``Event.key_shared_by`` and
``CryptoEvidence.key_shared_by`` identify the inviter when such a key was used.
A successful import queues a ``RecordKind.ROOM_HISTORY`` record with the room
ID and ``source={"sender": inviter}``. Use that record to refresh cached history,
not as a new timeline message.

Call ``await durable.wait_for_room_history(room_id)`` before reading history
if you want to wait for a due bundle and its record's acknowledgement. It
returns immediately if nothing is due or pending, and a transient import error
lets the caller continue while the runner retries. Keep the durable runner and
batch consumer active while waiting; do not wait from a callback that is
holding an unacknowledged batch.
