"""Tests for kombu.utils.eventio."""
from __future__ import annotations

import errno
import select
import socket
import threading
from unittest.mock import MagicMock, patch

import pytest

import kombu.utils.eventio as eventio
from kombu.utils.eventio import READ, WRITE

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_oserror(err_no):
    exc = OSError()
    exc.errno = err_no
    return exc


# ---------------------------------------------------------------------------
# _epoll
# ---------------------------------------------------------------------------

class test__epoll:

    @pytest.fixture()
    def mock_epoll_cls(self):
        with patch.object(eventio, 'epoll', create=True) as mock_cls:
            mock_cls.return_value = MagicMock(name='select.epoll-instance')
            yield mock_cls

    @pytest.fixture()
    def ep(self, mock_epoll_cls):
        return eventio._epoll()

    def test_register_success(self, ep):
        fd = ep.register(5, READ)
        ep._epoll.register.assert_called_once_with(5, READ)
        assert ep._active == {5: READ}
        assert fd == 5

    def test_register_eexist_is_ignored(self, ep):
        exc = _make_oserror(errno.EEXIST)
        ep._epoll.register.side_effect = exc
        fd = ep.register(5, READ)
        ep._epoll.modify.assert_called_once_with(5, READ)
        assert ep._active == {5: READ}
        assert fd == 5

    def test_register_eexist_merges_active_events(self, ep):
        ep.register(5, READ)
        ep._epoll.register.side_effect = _make_oserror(errno.EEXIST)

        fd = ep.register(5, WRITE)

        ep._epoll.modify.assert_called_once_with(5, READ | WRITE)
        assert ep._active == {5: READ | WRITE}
        assert fd == 5

    def test_register_eexist_skips_modify_when_unchanged(self, ep):
        ep.register(5, READ)
        ep._epoll.register.side_effect = _make_oserror(errno.EEXIST)
        ep.register(5, WRITE)
        ep._epoll.modify.reset_mock()

        ep.register(5, WRITE)
        ep.register(5, READ)

        ep._epoll.modify.assert_not_called()
        assert ep._active == {5: READ | WRITE}

    def test_register_always_attempts_epoll_register_first(self, ep):
        ep.register(5, READ | WRITE)
        ep._epoll.register.reset_mock()

        ep.register(5, READ)

        ep._epoll.register.assert_called_once_with(5, READ)
        ep._epoll.modify.assert_not_called()
        assert ep._active == {5: READ}

    def test_register_other_oserror_is_raised(self, ep):
        exc = _make_oserror(errno.EACCES)
        ep._epoll.register.side_effect = exc
        with pytest.raises(OSError):
            ep.register(5, READ)

    def test_unregister_success(self, ep):
        ep.register(5, READ)
        assert 5 in ep._active

        ep.unregister(5)

        ep._epoll.unregister.assert_called_once_with(5)
        assert 5 not in ep._active

    def test_unregister_resolves_file_object(self, ep):
        ep.register(5, READ)
        file_obj = MagicMock()
        file_obj.fileno.return_value = 5

        ep.unregister(file_obj)

        ep._epoll.unregister.assert_called_once_with(5)
        assert 5 not in ep._active

    @pytest.mark.parametrize('exc_type', [ValueError, KeyError, TypeError])
    def test_unregister_silences_fileno_value_key_type_errors(self, ep, exc_type):
        ep.register(5, READ)
        file_obj = MagicMock()
        file_obj.fileno.side_effect = exc_type('closed')

        ep.unregister(file_obj)

        ep._epoll.unregister.assert_not_called()
        assert 5 in ep._active

    def test_unregister_silences_fileno_bad_fd(self, ep):
        file_obj = MagicMock()
        file_obj.fileno.side_effect = _make_oserror(errno.EBADF)

        ep.unregister(file_obj)

        ep._epoll.unregister.assert_not_called()

    def test_unregister_reraises_fileno_other_oserror(self, ep):
        file_obj = MagicMock()
        file_obj.fileno.side_effect = _make_oserror(errno.EACCES)

        with pytest.raises(OSError) as exc_info:
            ep.unregister(file_obj)
        assert exc_info.value.errno == errno.EACCES
        ep._epoll.unregister.assert_not_called()

    @pytest.mark.parametrize('exc_type', [ValueError, KeyError, TypeError])
    def test_unregister_silences_value_key_type_errors(self, ep, exc_type):
        ep._epoll.unregister.side_effect = exc_type('oops')
        ep.unregister(5)

    @pytest.mark.parametrize('err_no', [errno.ENOENT, errno.EPERM])
    def test_unregister_silences_enoent_and_eperm(self, ep, err_no):
        ep._epoll.unregister.side_effect = _make_oserror(err_no)
        ep.unregister(5)

    def test_unregister_reraises_other_oserror(self, ep):
        ep._epoll.unregister.side_effect = _make_oserror(errno.EACCES)
        with pytest.raises(OSError) as exc_info:
            ep.unregister(5)
        assert exc_info.value.errno == errno.EACCES

    def test_unregister_oserror_without_errno_is_reraised(self, ep):
        """OSError with no errno attr must also propagate."""
        ep._epoll.unregister.side_effect = OSError('bare error')
        with pytest.raises(OSError):
            ep.unregister(5)

    def test_poll_returns_events(self, ep):
        ep._epoll.poll.return_value = [(3, READ)]
        result = ep.poll(1.0)
        ep._epoll.poll.assert_called_once_with(1.0)
        assert result == [(3, READ)]

    def test_poll_none_timeout_passes_minus_one(self, ep):
        ep._epoll.poll.return_value = []
        ep.poll(None)
        ep._epoll.poll.assert_called_once_with(-1)

    def test_poll_eintr_returns_none(self, ep):
        ep._epoll.poll.side_effect = _make_oserror(errno.EINTR)
        assert ep.poll(1.0) is None

    def test_poll_other_exception_is_reraised(self, ep):
        ep._epoll.poll.side_effect = _make_oserror(errno.EACCES)
        with pytest.raises(OSError):
            ep.poll(1.0)

    def test_close(self, ep):
        ep.register(5, READ)
        ep.close()
        ep._epoll.close.assert_called_once()
        assert ep._active == {}


# ---------------------------------------------------------------------------
# _kqueue
# ---------------------------------------------------------------------------

class test__kqueue:

    @pytest.fixture()
    def kq(self):
        with patch.object(eventio, 'kqueue', create=True) as mock_kqueue_cls, \
                patch.object(eventio, 'kevent', create=True) as mock_kevent:
            mock_kqueue_cls.return_value = MagicMock(name='select.kqueue-instance')
            mock_kevent.side_effect = lambda fd, **kw: (fd, kw['filter'], kw['flags'])
            yield eventio._kqueue()

    def test_register_preserves_existing_events(self, kq):
        kq.register(5, READ)
        kq.register(5, WRITE)

        assert kq._active[5] == READ | WRITE

    def test_unregister_deletes_all_registered_filters(self, kq):
        kq.register(5, READ)
        kq.register(5, WRITE)
        kq._kcontrol.reset_mock()

        kq.unregister(5)

        assert 5 not in kq._active
        kq._kcontrol.assert_any_call(
            [(5, eventio.KQ_FILTER_WRITE, eventio.KQ_EV_DELETE)], 0,
        )
        kq._kcontrol.assert_any_call(
            [(5, eventio.KQ_FILTER_READ, eventio.KQ_EV_DELETE)], 0,
        )


# ---------------------------------------------------------------------------
# _poll
# ---------------------------------------------------------------------------

class test__poll:

    @pytest.fixture()
    def p(self):
        with patch.object(eventio, 'xpoll', create=True) as mock_cls:
            mock_cls.return_value = MagicMock(name='select.poll-instance')
            mock_cls.return_value.poll.return_value = []
            yield eventio._poll()

    @pytest.mark.parametrize('timeout, expected', [
        (None, None),  # block until an event, like select.poll itself
        (0, 0),
        (1.5, 1500),
        (0.0001, 1),
        (-1, 0),
    ])
    def test_poll_timeout_is_passed_in_milliseconds(self, p, timeout,
                                                    expected):
        p.poll(timeout)
        p._poller.poll.assert_called_once_with(expected)

    @pytest.mark.skipif(not hasattr(select, 'poll'),
                        reason='select.poll is not available')
    def test_poll_none_timeout_waits_for_an_event(self):
        r, w = socket.socketpair()
        p = eventio._poll()
        p.register(r, READ)
        timer = threading.Timer(0.1, w.send, (b'x',))
        timer.start()
        try:
            assert p.poll(None) == [(r.fileno(), READ)]
        finally:
            timer.cancel()
            timer.join()
            p.close()
            r.close()
            w.close()
