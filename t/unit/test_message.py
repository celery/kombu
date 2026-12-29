from __future__ import annotations

import sys
from unittest.mock import Mock, patch

import pytest

from kombu.message import Message


class test_Message:

    def test_repr(self):
        assert repr(Message('b', channel=Mock()))

    def test_decode(self):
        m = Message('body', channel=Mock())
        decode = m._decode = Mock()
        assert m._decoded_cache is None
        assert m.decode() is m._decode.return_value
        assert m._decoded_cache is m._decode.return_value
        m._decode.assert_called_with()
        m._decode = Mock()
        assert m.decode() is decode.return_value

    @pytest.mark.parametrize('value', [{}, [], 0, False, ''])
    def test_decode_caches_falsy_value(self, value):
        m = Message('body', channel=Mock())
        m._decode = Mock(name='_decode', return_value=value)
        first = m.decode()
        assert first == value
        assert m.decode() is first
        assert m.payload is first
        m._decode.assert_called_once_with()

    @pytest.mark.parametrize('body', [b'{}', b'[]'])
    def test_payload_returns_same_object_for_empty_body(self, body):
        m = Message(body, channel=Mock(),
                    content_type='application/json',
                    content_encoding='utf-8')
        payload = m.payload
        assert not payload
        assert m.payload is payload
        assert m.decode() is payload

    def test_reraise_error(self):
        m = Message('body', channel=Mock())
        callback = Mock(name='callback')
        try:
            raise KeyError('foo')
        except KeyError:
            m.errors.append(sys.exc_info())
        m._reraise_error(callback)
        callback.assert_called()

        with pytest.raises(KeyError):
            m._reraise_error(None)

    @patch('kombu.message.decompress')
    def test_decompression_stores_error(self, decompress):
        decompress.side_effect = RuntimeError()
        m = Message('body', channel=Mock(), headers={'compression': 'zlib'})
        with pytest.raises(RuntimeError):
            m._reraise_error(None)
