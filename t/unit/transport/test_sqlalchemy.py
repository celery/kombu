from __future__ import annotations

import gc
import os
import sqlite3
from base64 import b64decode
from contextlib import contextmanager, suppress
from unittest.mock import Mock, patch

import pytest

from kombu import Connection, Queue
from kombu.exceptions import OperationalError

pytest.importorskip('sqlalchemy')


@contextmanager
def sqlite_write_lock(db_path):
    """Hold the SQLite write lock from another connection.

    Yields a callable that releases the lock early.
    """
    other = sqlite3.connect(str(db_path), isolation_level=None)

    def release(*args):
        if other.in_transaction:
            other.execute('COMMIT')

    try:
        other.execute('BEGIN IMMEDIATE')
        yield release
        release()
    finally:
        other.close()


class test_SqlAlchemy:

    def test_url_parser(self):
        with patch('kombu.transport.sqlalchemy.Channel._open'):
            url = 'sqlalchemy+sqlite:///celerydb.sqlite'
            Connection(url).connect()

            url = 'sqla+sqlite:///celerydb.sqlite'
            Connection(url).connect()

            url = 'sqlb+sqlite:///celerydb.sqlite'
            with pytest.raises(KeyError):
                Connection(url).connect()

    def test_simple_queueing(self):
        conn = Connection(
            'sqlalchemy+sqlite:///:memory:',
            transport_options={
                "callback": Mock(),
                "errback": Mock(),
                "max_retries": 20,
                "interval_start": 1,
                "interval_step": 2,
                "interval_max": 30,
                "retry_errors": (OperationalError,)
            })
        conn.connect()
        try:
            channel = conn.channel()
            assert channel.queue_cls.__table__.name == 'kombu_queue'
            assert channel.message_cls.__table__.name == 'kombu_message'

            assert channel._size('celery') == 0
            channel._put('celery', 'DATA_SIMPLE_QUEUEING')
            assert channel._size('celery') == 1
            assert channel._get('celery') == 'DATA_SIMPLE_QUEUEING'
        finally:
            conn.release()

    def test_purge_counts_only_pending_messages(self):
        conn = Connection('sqlalchemy+sqlite:///:memory:')
        try:
            channel = conn.channel()
            for i in range(3):
                channel._put('purge', f'DATA_{i}')
            channel._get('purge')

            assert channel._size('purge') == 2
            assert channel._purge('purge') == 2
            assert channel._size('purge') == 0
            assert channel._query_all('purge').count() == 0
        finally:
            conn.release()

    def _locked_db_connection(self, tmp_path):
        db_path = tmp_path / 'broker.sqlite'
        # Short busy timeout so a held write lock fails fast.
        conn = Connection(
            f'sqlalchemy+sqlite:///{db_path}',
            transport_options={'connect_args': {'timeout': 0.05}},
        )
        return conn, db_path

    def test_purge_raises_when_commit_fails(self, tmp_path):
        from sqlalchemy.exc import OperationalError as SAOperationalError

        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('locked')
            for i in range(3):
                channel._put('locked', f'DATA_{i}')
            # A read transaction on another connection does not block the
            # DELETE, but it blocks the COMMIT of the purge.
            reader = sqlite3.connect(str(db_path), isolation_level=None)
            try:
                reader.execute('BEGIN')
                reader.execute('SELECT count(*) FROM kombu_message').fetchall()
                with pytest.raises(SAOperationalError, match='locked'):
                    channel._purge('locked')
            finally:
                reader.close()
            # The purge was rolled back, so the messages are still there.
            assert channel._size('locked') == 3
        finally:
            conn.release()

    def test_purge_returns_count_when_commit_succeeds(self, tmp_path):
        conn, _ = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('open')
            for i in range(3):
                channel._put('open', f'DATA_{i}')
            assert channel._purge('open') == 3
            assert channel._size('open') == 0
        finally:
            conn.release()

    def test_put_raises_when_commit_fails(self, tmp_path):
        from sqlalchemy.exc import OperationalError as SAOperationalError

        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('locked')
            with sqlite_write_lock(db_path):
                with pytest.raises(SAOperationalError, match='locked'):
                    channel._put('locked', 'DATA_LOST')
            assert channel._size('locked') == 0
        finally:
            conn.release()

    def test_publish_raises_when_put_fails(self, tmp_path):
        from sqlalchemy.exc import OperationalError as SAOperationalError

        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('locked')
            producer = conn.Producer(channel)
            with sqlite_write_lock(db_path):
                with pytest.raises(SAOperationalError, match='locked'):
                    producer.publish({'job': 1}, routing_key='locked')
            assert channel._size('locked') == 0
        finally:
            conn.release()

    def test_publish_retry_stores_message_after_failed_put(self, tmp_path):
        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('locked')
            producer = conn.Producer()
            with sqlite_write_lock(db_path) as release:
                # The errback runs after the first failed attempt, before
                # the retry, so the retry finds the lock released.
                errback = Mock(side_effect=release)
                producer.publish(
                    {'job': 1}, routing_key='locked', retry=True,
                    retry_policy={'max_retries': 1, 'errback': errback},
                )
            errback.assert_called_once()
            assert conn.channel()._size('locked') == 1
        finally:
            conn.release()

    def test_requeue_keeps_message_unacked_when_put_fails(self, tmp_path):
        from sqlalchemy.exc import OperationalError as SAOperationalError

        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            queue = Queue('locked')(channel)
            queue.declare()
            conn.Producer(channel).publish({'job': 1}, routing_key='locked')
            message = queue.get(no_ack=False)
            assert message.payload == {'job': 1}
            with sqlite_write_lock(db_path):
                with pytest.raises(SAOperationalError, match='locked'):
                    message.requeue()
            # Still unacked, so closing the channel restores it.
            channel.close()
            assert conn.channel()._size('locked') == 1
        finally:
            conn.release()

    def test_close_dumps_message_when_restore_fails(self, tmp_path):
        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            queue = Queue('locked')(channel)
            queue.declare()
            conn.Producer(channel).publish({'job': 1}, routing_key='locked')
            message = queue.get(no_ack=False)
            assert message.payload == {'job': 1}
            dump = 'kombu.transport.virtual.base.emergency_dump_state'
            with patch(dump) as emergency_dump_state:
                with sqlite_write_lock(db_path):
                    channel.close()
            # The unacked message could not be restored, so it is
            # dumped instead of being silently dropped.
            emergency_dump_state.assert_called_once()
            dumped = emergency_dump_state.call_args[0][0]
            assert len(dumped) == 1
            assert dumped[0]['properties']['body_encoding'] == 'base64'
            assert b64decode(dumped[0]['body']) == message.body
            assert (dumped[0]['properties']['delivery_tag'] ==
                    message.delivery_tag)
        finally:
            conn.release()

    def test_put_after_failed_commit_succeeds(self, tmp_path):
        from sqlalchemy.exc import OperationalError as SAOperationalError

        conn, db_path = self._locked_db_connection(tmp_path)
        try:
            channel = conn.channel()
            channel._new_queue('locked')
            with sqlite_write_lock(db_path):
                with suppress(SAOperationalError):
                    channel._put('locked', 'DATA_LOST')
            # The failed commit was rolled back; the session still works.
            channel._put('locked', 'DATA_KEPT')
            assert channel._size('locked') == 1
            assert channel._get('locked') == 'DATA_KEPT'
        finally:
            conn.release()

    def test_clone(self):
        hostname = 'sqlite:///celerydb.sqlite'
        x = Connection('+'.join(['sqla', hostname]))
        try:
            assert x.uri_prefix == 'sqla'
            assert x.hostname == hostname
            clone = x.clone()
            try:
                assert clone.hostname == hostname
                assert clone.uri_prefix == 'sqla'
            finally:
                clone.release()
        finally:
            x.release()

    @pytest.mark.parametrize('dialect_name, expected', [
        ('mssql', 'BIGINT'),
        ('postgresql', 'INTEGER'),
        ('mysql', 'INTEGER'),
        ('sqlite', 'INTEGER'),
    ])
    def test_id_column_types(self, dialect_name, expected):
        from sqlalchemy.dialects import registry

        conn = Connection('sqlalchemy+sqlite:///:memory:')
        try:
            channel = conn.channel()
            dialect = registry.load(dialect_name)()
            columns = [
                channel.queue_cls.__table__.c.id,
                channel.message_cls.__table__.c.id,
                channel.message_cls.__table__.c.queue_id,
            ]
            for column in columns:
                assert column.type.compile(dialect=dialect) == expected
        finally:
            conn.release()


class test_SqlAlchemy_fork:

    def test_after_fork_disposes_engines_without_closing(self):
        from kombu.transport import sqlalchemy

        engines = {'a': (Mock(), Mock()), 'b': (Mock(), Mock())}
        with patch.dict(sqlalchemy.Channel._engines, engines, clear=True):
            sqlalchemy._after_fork_in_child()
        for engine, _ in engines.values():
            engine.dispose.assert_called_once_with(close=False)

    def test_after_fork_replaces_mutex(self):
        from kombu.transport import sqlalchemy

        old = sqlalchemy._MUTEX
        try:
            with patch.dict(sqlalchemy.Channel._engines, clear=True):
                sqlalchemy._after_fork_in_child()
            assert sqlalchemy._MUTEX is not old
        finally:
            sqlalchemy._MUTEX = old

    @pytest.mark.skipif(not hasattr(os, 'fork'), reason='needs os.fork')
    def test_forked_child_does_not_share_parent_connections(self, tmp_path):
        from sqlalchemy import event

        url = f'sqla+sqlite:///{tmp_path / "broker.sqlite"}'
        conn = Connection(url)
        try:
            queue = conn.SimpleQueue('fork')
            queue.put('from-parent')
            engine, _ = conn.default_channel._engines[conn.hostname]
            # Record which process opened each database connection,
            # including the one the parent has already pooled.
            event.listen(
                engine, 'connect',
                lambda _, record: record.info.setdefault('pid', os.getpid()),
            )
            with engine.connect() as c:
                c.connection.info.setdefault('pid', os.getpid())

            read_fd, write_fd = os.pipe()
            pid = os.fork()
            if pid == 0:  # pragma: no cover - runs in the child
                status = 1
                try:
                    os.close(read_fd)
                    child_conn = Connection(url)
                    child_conn.SimpleQueue('fork').put('from-child')
                    child_engine, _ = (
                        child_conn.default_channel._engines[
                            child_conn.hostname])
                    with child_engine.connect() as c:
                        owner = c.connection.info['pid']
                    os.write(write_fd, str(owner).encode())
                    status = 0
                finally:
                    os._exit(status)
            os.close(write_fd)
            with os.fdopen(read_fd) as reader:
                owner = int(reader.read() or 0)
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0
            assert owner == pid

            # The parent's own connection still works after the child exits.
            bodies = {queue.get(timeout=1).payload for _ in range(2)}
            assert bodies == {'from-parent', 'from-child'}
            queue.close()
        finally:
            conn.release()

    @pytest.mark.skipif(not hasattr(os, 'fork'), reason='needs os.fork')
    def test_inherited_channel_drops_session_from_parent(self, tmp_path):
        from sqlalchemy import event

        conn = Connection(f'sqla+sqlite:///{tmp_path / "broker.sqlite"}')
        try:
            channel = conn.default_channel
            queue = conn.SimpleQueue('fork')
            queue.put('from-parent')
            engine, _ = channel._engines[conn.hostname]
            event.listen(
                engine, 'connect',
                lambda _, record: record.info.setdefault('pid', os.getpid()),
            )
            with engine.connect() as c:
                c.connection.info.setdefault('pid', os.getpid())
            parent = os.getpid()
            # Resets (rollbacks) the child sends on the parent's connection.
            resets_on_parent = []
            event.listen(
                engine, 'reset',
                lambda dbapi, record, reset_state:
                resets_on_parent.append(dbapi)
                if record.info.get('pid') == parent else None,
            )
            # qsize() leaves the session in a transaction, holding a
            # connection checked out of the pool when the fork happens.
            assert queue.qsize() == 1

            read_fd, write_fd = os.pipe()
            pid = os.fork()
            if pid == 0:  # pragma: no cover - runs in the child
                status = 1
                try:
                    os.close(read_fd)
                    # Reuse the channel inherited from the parent.
                    owner = channel.session.connection().connection.info[
                        'pid']
                    gc.collect()
                    os.write(write_fd,
                             f'{owner} {len(resets_on_parent)}'.encode())
                    status = 0
                finally:
                    os._exit(status)
            os.close(write_fd)
            with os.fdopen(read_fd) as reader:
                owner, resets = map(int, (reader.read() or '0 -1').split())
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0
            assert owner == pid
            # Nothing was rolled back over the parent's connection when the
            # child let go of the inherited session.
            assert resets == 0

            # The parent's session and connection still work.
            assert queue.get(timeout=1).payload == 'from-parent'
            queue.close()
        finally:
            conn.release()

    def test_session_from_other_process_is_replaced(self, tmp_path):
        # In-process version of the fork test above, so that coverage sees
        # the code that otherwise only runs in the forked child.
        conn = Connection(f'sqla+sqlite:///{tmp_path / "broker.sqlite"}')
        try:
            channel = conn.default_channel
            queue = conn.SimpleQueue('fork')
            queue.put('message')
            assert queue.qsize() == 1  # leaves a transaction open
            inherited = channel.session
            assert inherited.in_transaction()
            proxy = inherited.connection().connection
            record = proxy._connection_record
            dbapi_connection = proxy.dbapi_connection

            with patch('kombu.transport.sqlalchemy.os.getpid',
                       return_value=os.getpid() + 1):
                session = channel.session
                assert session is not inherited
                assert channel.session is session
                session.close()
                channel._session = None

            # Unhooked, so cleaning up the old session sends nothing on it.
            assert proxy.dbapi_connection is None
            assert record.dbapi_connection is None
            dbapi_connection.close()
            queue.close()
        finally:
            conn.release()

    def test_session_without_transaction_is_replaced(self, tmp_path):
        conn = Connection(f'sqla+sqlite:///{tmp_path / "broker.sqlite"}')
        try:
            channel = conn.default_channel
            conn.SimpleQueue('fork').put('message')  # commits
            inherited = channel.session
            assert not inherited.in_transaction()

            with patch('kombu.transport.sqlalchemy.os.getpid',
                       return_value=os.getpid() + 1):
                session = channel.session
                assert session is not inherited
                session.close()
                channel._session = None

            # Nothing checked a connection out to unhook it.
            assert not inherited.in_transaction()
        finally:
            conn.release()
