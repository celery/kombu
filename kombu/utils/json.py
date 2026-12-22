"""JSON Serialization Utilities."""

from __future__ import annotations

import base64
import json
import uuid
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Callable, TypeVar

textual_types = ()

try:
    from django.utils.functional import Promise

    textual_types += (Promise,)
except ImportError:
    pass


def _best_match(o):
    """Return the most specific registered encoder for ``o``, if any."""
    best = None
    mro = type(o).__mro__
    for t, entry in _encoders.items():
        if isinstance(o, t):
            # A subclass registration beats a base class one (#1895),
            # no matter which was registered first.
            rank = mro.index(t) if t in mro else len(mro)
            if best is None or rank < best[0]:
                best = (rank, t, entry)
    if best is None:
        return None
    return best[1], best[2]


# Types the stdlib encoder serializes natively without calling default(),
# so registrations for their subclasses need help from _prepare().
_NATIVE_TYPES = (str, int, float, bool, list, tuple, dict)


def _prepare(o, _seen=None):
    """Apply registered encoders to subclasses of native JSON types.

    The stdlib encoder never calls default() for str, int, float, bool,
    list, tuple or dict instances, so a type registered with
    register_type() that subclasses one of them would otherwise be
    serialized as the plain base type and lose its marker (#1895).
    """
    matched = _best_match(o)
    if matched is not None:
        t, (marker, encoder) = matched
        if t not in _NATIVE_TYPES and issubclass(t, _NATIVE_TYPES):
            encoded = encoder(o) if marker is None else _as(marker, encoder(o))
            return o if encoded is o else _prepare(encoded, _seen)

    if isinstance(o, dict):
        _seen = _seen if _seen is not None else set()
        if id(o) in _seen:
            return o
        _seen.add(id(o))
        prepared = {k: _prepare(v, _seen) for k, v in o.items()}
        _seen.discard(id(o))
        return prepared
    if isinstance(o, (list, tuple)):
        _seen = _seen if _seen is not None else set()
        if id(o) in _seen:
            return o
        _seen.add(id(o))
        prepared = [_prepare(v, _seen) for v in o]
        _seen.discard(id(o))
        return tuple(prepared) if isinstance(o, tuple) else prepared
    return o


def _has_native_subclass_encoder():
    return any(
        t not in _NATIVE_TYPES and issubclass(t, _NATIVE_TYPES)
        for t in _encoders
    )


class JSONEncoder(json.JSONEncoder):
    """Kombu custom json encoder."""

    def iterencode(self, o, _one_shot=False):
        if _has_native_subclass_encoder():
            o = _prepare(o)
        return super().iterencode(o, _one_shot)

    def default(self, o):
        reducer = getattr(o, "__json__", None)
        if reducer is not None:
            return reducer()

        if isinstance(o, textual_types):
            return str(o)

        matched = _best_match(o)
        if matched is not None:
            _, (marker, encoder) = matched
            return (
                encoder(o) if marker is None else _as(marker, encoder(o))
            )

        # Bytes is slightly trickier, so we cannot put them directly
        # into _encoders, because we use two formats: bytes, and base64.
        if isinstance(o, bytes):
            try:
                return _as("bytes", o.decode("utf-8"))
            except UnicodeDecodeError:
                return _as("base64", base64.b64encode(o).decode("utf-8"))

        return super().default(o)


def _as(t: str, v: Any):
    return {"__type__": t, "__value__": v}


def dumps(
    s,
    _dumps=json.dumps,
    cls=JSONEncoder,
    default_kwargs=None,
    **kwargs
):
    """Serialize object to json string."""
    default_kwargs = default_kwargs or {}
    return _dumps(s, cls=cls, **dict(default_kwargs, **kwargs))


def object_hook(o: dict):
    """Hook function to perform custom deserialization."""
    if o.keys() == {"__type__", "__value__"}:
        decoder = _decoders.get(o["__type__"])
        if decoder:
            return decoder(o["__value__"])
        else:
            raise ValueError("Unsupported type", type, o)
    else:
        return o


def loads(s, _loads=json.loads, decode_bytes=True, object_hook=object_hook):
    """Deserialize json from string."""
    # None of the json implementations supports decoding from
    # a buffer/memoryview, or even reading from a stream
    #    (load is just loads(fp.read()))
    # but this is Python, we love copying strings, preferably many times
    # over.  Note that pickle does support buffer/memoryview
    # </rant>
    if isinstance(s, memoryview):
        s = s.tobytes().decode("utf-8")
    elif isinstance(s, bytearray):
        s = s.decode("utf-8")
    elif decode_bytes and isinstance(s, bytes):
        s = s.decode("utf-8")

    return _loads(s, object_hook=object_hook)


DecoderT = EncoderT = Callable[[Any], Any]
T = TypeVar("T")
EncodedT = TypeVar("EncodedT")


def register_type(
    t: type[T],
    marker: str | None,
    encoder: Callable[[T], EncodedT],
    decoder: Callable[[EncodedT], T] = lambda d: d,
):
    """Add support for serializing/deserializing native python type.

    If marker is `None`, the encoding is a pure transformation and the result
    is not placed in an envelope, so `decoder` is unnecessary. Decoding must
    instead be handled outside this library.
    """
    _encoders[t] = (marker, encoder)
    if marker is not None:
        _decoders[marker] = decoder


_encoders: dict[type, tuple[str | None, EncoderT]] = {}
_decoders: dict[str, DecoderT] = {
    "bytes": lambda o: o.encode("utf-8"),
    "base64": lambda o: base64.b64decode(o.encode("utf-8")),
}


def _register_default_types():
    # NOTE: datetime should be registered before date,
    # because datetime is also instance of date.
    register_type(datetime, "datetime", datetime.isoformat,
                  datetime.fromisoformat)
    register_type(
        date,
        "date",
        lambda o: o.isoformat(),
        lambda o: datetime.fromisoformat(o).date(),
    )
    register_type(time, "time", lambda o: o.isoformat(), time.fromisoformat)
    register_type(Decimal, "decimal", str, Decimal)
    register_type(
        uuid.UUID,
        "uuid",
        lambda o: {"hex": o.hex},
        lambda o: uuid.UUID(**o),
    )


_register_default_types()
