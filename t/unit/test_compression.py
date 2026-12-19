from __future__ import annotations

import gzip
import importlib.util
import sys
import zlib

import pytest

from kombu import Connection, compression

_has_brotli = importlib.util.find_spec('brotli') is not None


class test_compression:

    def test_encoders__gzip(self):
        assert 'application/x-gzip' in compression.encoders()

    def test_encoders__bz2(self):
        pytest.importorskip('bz2')
        assert 'application/x-bz2' in compression.encoders()

    def test_encoders__brotli(self):
        pytest.importorskip('brotli' if _has_brotli else 'brotlicffi')

        assert 'application/x-brotli' in compression.encoders()

    def test_encoders__lzma(self):
        pytest.importorskip('lzma')

        assert 'application/x-lzma' in compression.encoders()

    def test_encoders__zstd(self):
        pytest.importorskip('compression.zstd' if sys.version_info >= (3, 14) else 'backports.zstd')

        assert 'application/zstd' in compression.encoders()

    def test_compress__decompress__zlib(self):
        text = b'The Quick Brown Fox Jumps Over The Lazy Dog'
        c, ctype = compression.compress(text, 'zlib')
        assert text != c
        d = compression.decompress(c, ctype)
        assert d == text

    @pytest.mark.parametrize('name', ['gzip', 'zlib', 'application/x-gzip'])
    @pytest.mark.parametrize('compress', [gzip.compress, zlib.compress])
    def test_decompress__gzip_and_zlib_data(self, compress, name):
        text = b'The Quick Brown Fox Jumps Over The Lazy Dog'
        assert compression.decompress(compress(text), name) == text

    def test_decompress__gzip_multiple_members(self):
        body = gzip.compress(b'The Quick Brown Fox ') + gzip.compress(b'Jumps')
        assert compression.decompress(body, 'gzip') == b'The Quick Brown Fox Jumps'

    def test_decompress__gzip_truncated(self):
        body = gzip.compress(b'The Quick Brown Fox Jumps Over The Lazy Dog')
        with pytest.raises(EOFError):
            compression.decompress(body[:-4], 'gzip')

    def test_compress__gzip_still_sends_zlib(self):
        # Consumers running older versions can only read zlib data.
        text = b'The Quick Brown Fox Jumps Over The Lazy Dog'
        body, ctype = compression.compress(text, 'gzip')
        assert ctype == 'application/x-gzip'
        assert zlib.decompress(body) == text

    def test_consume_gzip_message_from_other_producer(self):
        with Connection('memory://') as conn:
            with conn.SimpleQueue('gzip-from-other-producer') as queue:
                queue.producer.publish(
                    gzip.compress(b'{"hello": "world"}'),
                    content_type='application/json',
                    content_encoding='utf-8',
                    headers={'compression': 'application/x-gzip'},
                )
                message = queue.get_nowait()
                assert message.payload == {'hello': 'world'}
                message.ack()

    def test_compress__decompress__bzip2(self):
        text = b'The Brown Quick Fox Over The Lazy Dog Jumps'
        c, ctype = compression.compress(text, 'bzip2')
        assert text != c
        d = compression.decompress(c, ctype)
        assert d == text

    def test_compress__decompress__brotli(self):
        pytest.importorskip('brotli' if _has_brotli else 'brotlicffi')

        text = b'The Brown Quick Fox Over The Lazy Dog Jumps'
        c, ctype = compression.compress(text, 'brotli')
        assert text != c
        d = compression.decompress(c, ctype)
        assert d == text

    def test_compress__decompress__lzma(self):
        pytest.importorskip('lzma')

        text = b'The Brown Quick Fox Over The Lazy Dog Jumps'
        c, ctype = compression.compress(text, 'lzma')
        assert text != c
        d = compression.decompress(c, ctype)
        assert d == text

    def test_compress__decompress__zstd(self):
        pytest.importorskip('compression.zstd' if sys.version_info >= (3, 14) else 'backports.zstd')

        text = b'The Brown Quick Fox Over The Lazy Dog Jumps'
        c, ctype = compression.compress(text, 'zstd')
        assert text != c
        d = compression.decompress(c, ctype)
        assert d == text

    @pytest.mark.masked_modules('bz2')
    def test_no_bz2(self, mask_modules):
        c = sys.modules.pop('kombu.compression')
        try:
            import kombu.compression
            assert not hasattr(kombu.compression, 'bz2')
        finally:
            if c is not None:
                sys.modules['kombu.compression'] = c

    @pytest.mark.masked_modules('lzma')
    def test_no_lzma(self, mask_modules):
        c = sys.modules.pop('kombu.compression')
        try:
            import kombu.compression
            assert not hasattr(kombu.compression, 'lzma')
        finally:
            if c is not None:
                sys.modules['kombu.compression'] = c
