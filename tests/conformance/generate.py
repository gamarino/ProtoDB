"""Generate the conformance vectors of the storage format (ruling R83, D57).

Run from the repository root::

    python -m tests.conformance.generate

It rewrites ``tests/conformance/vectors/`` and ``tests/conformance/manifest.json`` from the
code of this checkout: every byte is produced by the library's own encoders, never typed by
hand.  Identifiers that are random in normal use (atom oids, segment UUIDs, database origins,
commit timestamps) are made deterministic, so a regeneration with an unchanged format writes
the same bytes.  ``tests/conformance/test_conformance.py`` checks the committed files; it never
regenerates them.  Regenerate only when the format changes, and review the diff.
"""
from __future__ import annotations

import contextlib
import datetime
import enum
import json
import os
import shutil
import uuid
from decimal import Decimal
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

import msgpack

from proto_db.cluster import protocol
from proto_db.cluster import rootlog
from proto_db.collections import avl
from proto_db.tools import notation
from proto_db.collections.base import IndexedCollection
from proto_db.collections.dictionaries import Dictionary, RepeatedKeysDictionary
from proto_db.collections.hash_dictionaries import HashDictionary
from proto_db.collections.lists import List
from proto_db.collections.sets import CountedSet, Set
from proto_db.core import codec
from proto_db.core.atom import BUILTIN_TYPE_ALIASES, Atom, type_name_of
from proto_db.core.dbobject import DBObject
from proto_db.indexing import EqualityIndex, RangeIndex, VectorIndex
from proto_db.indexing.keyspec import KeySpec
from proto_db.storage import cloud, format as fmt, logfile, tiered
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace, SpaceRoot, _ClusterStamp
from proto_db.errors import ProtoValidationError
from proto_db.values import MAX_VALUE_DEPTH, MISSING, NO_VALUE, UNKNOWN, FrozenDict, FrozenList, MutableObject, is_atom
from tests.conformance import typed
from tests.conformance.model import Invoice
from tests.support.persistence import DirectContext

HERE = Path(__file__).resolve().parent
VECTORS = HERE / "vectors"
MANIFEST = HERE / "manifest.json"
PTR_SEGMENT = uuid.UUID("0123456789abcdef0123456789abcdef")


def _pack(data) -> bytes:
    return msgpack.packb(data, use_bin_type=True)


def _write(rel: str, data: bytes) -> str:
    path = VECTORS / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return rel


class _Deterministic:
    """Patches ``uuid.uuid4`` and the commit clock with deterministic sequences."""

    def __init__(self, seed: int):
        self.n = seed
        self.clock = datetime.datetime(2026, 11, 10, 12, 0, 0, tzinfo=datetime.timezone.utc)

    def uuid4(self):
        self.n += 1
        return uuid.UUID(int=(0x5EED << 112) | self.n, version=4)

    def now(self):
        self.clock += datetime.timedelta(seconds=1)
        return self.clock

    def __enter__(self):
        self._patches = [mock.patch("uuid.uuid4", self.uuid4),
                         mock.patch("proto_db.transactions._utc_now", self.now)]
        for p in self._patches:
            p.start()
        return self

    def __exit__(self, *exc):
        for p in reversed(self._patches):
            p.stop()


# -- canonical values ----------------------------------------------------------------------

def _V(kind, body=None):
    return {kind: body}


def _I(n):
    return {"int": str(n)}


def _S(s):
    return {"str": s}


#: (id, value description, note).  Every one round-trips byte for byte.
VALUES = [
    ("nil", _V("nil"), "msgpack nil"),
    ("true", _V("bool", True), "msgpack true"),
    ("false", _V("bool", False), "msgpack false"),
    ("int-zero", _I(0), "positive fixint"),
    ("int-127", _I(127), "largest positive fixint"),
    ("int-128", _I(128), "uint8"),
    ("int-minus-1", _I(-1), "negative fixint"),
    ("int-minus-32", _I(-32), "smallest negative fixint"),
    ("int-minus-33", _I(-33), "int8"),
    ("int-256", _I(256), "uint16"),
    ("int-65536", _I(65536), "uint32"),
    ("int-2p32", _I(2 ** 32), "uint64"),
    ("int-minus-2p31-1", _I(-2 ** 31 - 1), "int64"),
    ("int-max-int64", _I(2 ** 63 - 1), "uint64 (msgpack writes non-negative integers unsigned)"),
    ("int-max-uint64", _I(2 ** 64 - 1), "largest native integer"),
    ("int-min-int64", _I(-2 ** 63), "smallest native integer"),
    ("int-2p64", _I(2 ** 64), "@int: just above the native range"),
    ("int-min-int64-minus-1", _I(-2 ** 63 - 1), "@int: just below the native range"),
    ("int-10p40", _I(10 ** 40), "@int: signed hexadecimal text"),
    ("int-minus-10p40", _I(-10 ** 40), "@int with a minus sign"),
    ("float-1.5", _V("float", float.hex(1.5)), "float64, always 8 bytes"),
    ("float-0.1", _V("float", float.hex(0.1)), "float64"),
    ("float-minus-zero", _V("float", float.hex(-0.0)), "negative zero keeps its sign"),
    ("float-nan", _V("float", "nan"), "NaN: storable as a value, not as a key"),
    ("float-inf", _V("float", "inf"), "positive infinity"),
    ("float-subnormal", _V("float", float.hex(5e-324)), "the smallest subnormal"),
    ("float-max", _V("float", float.hex(1.7976931348623157e308)), "the largest finite float"),
    ("float-minus-inf", _V("float", "-inf"), "negative infinity"),
    ("str-empty", _S(""), "fixstr"),
    ("str-ascii", _S("hello"), "fixstr"),
    ("str-unicode", _S("año € \U0001F600"), "UTF-8"),
    ("str-32", _S("x" * 32), "str8"),
    ("str-256", _S("y" * 256), "str16"),
    ("bytes-empty", _V("bytes", ""), "bin8"),
    ("bytes-short", _V("bytes", "00ff10"), "bin8"),
    ("bytes-256", _V("bytes", "ab" * 256), "bin16"),
    ("decimal", _V("decimal", "1.20"), "@dec: the exact text, trailing zeros kept"),
    ("decimal-exponent", _V("decimal", "-1.5E+30"), "@dec"),
    ("decimal-minus-zero", _V("decimal", "-0"), "@dec"),
    ("decimal-nan", _V("decimal", "NaN"), "@dec"),
    ("decimal-snan", _V("decimal", "sNaN"), "@dec"),
    ("decimal-inf", _V("decimal", "-Infinity"), "@dec"),
    ("decimal-small-exponent", _V("decimal", "1E-7"), "@dec: adjusted exponent below -6 gives the exponent form"),
    ("decimal-small-plain", _V("decimal", "0.000001"), "@dec: adjusted exponent -6 keeps the plain form"),
    ("decimal-positive-exponent", _V("decimal", "1E+2"), "@dec: a positive exponent always gives the exponent form"),
    ("decimal-zero-exponent", _V("decimal", "0E+2"), "@dec: zero with an exponent"),
    ("decimal-nan-payload", _V("decimal", "-NaN123"), "@dec: a signed NaN with a payload"),
    ("date", _V("date", [2026, 11, 10]), "@date"),
    ("date-min", _V("date", [1, 1, 1]), "@date"),
    ("time-naive", _V("time", [23, 59, 58, 999999, 0, None]), "@time, no time zone"),
    ("time-fold", _V("time", [1, 30, 0, 0, 1, None]), "@time with fold 1"),
    ("time-utc", _V("time", [12, 0, 0, 0, 0, ["fixed", 0, "UTC"]]), "@time, fixed offset"),
    ("time-zone", _V("time", [12, 0, 0, 0, 0, ["zone", "America/New_York"]]),
     "@time in an IANA zone: the wall clock (orders as the naive time, rank 7)"),
    ("datetime-naive", _V("datetime", [2026, 11, 10, 12, 30, 45, 123456, 0, None]), "@dt, naive"),
    ("datetime-utc", _V("datetime", [2026, 11, 10, 12, 30, 45, 0, 0, ["fixed", 0, "UTC"]]),
     "@dt, UTC: what DatabaseRoot.committed_at holds"),
    ("datetime-offset", _V("datetime", [2026, 1, 2, 3, 4, 5, 6, 0, ["fixed", 19800000000, "UTC+05:30"]]),
     "@dt, fixed offset whose name is the default one"),
    ("datetime-offset-named", _V("datetime", [2026, 1, 2, 3, 4, 5, 6, 0, ["fixed", -10800000000, "ART"]]),
     "@dt, fixed offset with its own name"),
    ("datetime-zone", _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, ["instant", "America/Argentina/Buenos_Aires"]]),
     "@dt, IANA zone: the UTC instant (09:00 in Buenos Aires)"),
    ("datetime-zone-fold", _V("datetime", [2026, 11, 1, 6, 30, 0, 0, 0, ["instant", "America/New_York"]]),
     "@dt, IANA zone: the instant of the second 01:30 of a DST transition (fold 1 in New York)"),
    ("timedelta", _V("timedelta", [-1, 86399, 999999]), "@td, normalized (days, seconds, microseconds)"),
    ("uuid", _V("uuid", "12345678123456781234567812345678"), "@uuid: the 16 bytes"),
    ("list-empty", _V("list", []), "array"),
    ("list-nested", _V("list", [_I(1), _V("list", [_S("a"), _V("nil")]), _V("tuple", [])]), "array"),
    ("tuple-empty", _V("tuple", []), "@tup"),
    ("tuple", _V("tuple", [_I(1), _S("x"), _V("tuple", [_V("bool", True)])]), "@tup"),
    ("map", _V("map", [[_S("b"), _I(2)], [_S("a"), _V("list", [_I(1)])]]), "@map keeps insertion order"),
    ("map-keys", _V("map", [[_I(1), _S("one")], [_V("tuple", [_I(1), _I(2)]), _V("nil")],
                            [_V("nil"), _V("bool", False)]]), "@map with non-str keys"),
    ("map-empty", _V("map", []), "@map"),
    ("missing", _V("missing", True), "@missing"),
    ("unknown", _V("unknown", True),
     "@unknown (format 8, D83): UNKNOWN, the direct value of an attribute only; a record holding it is version 8"),
    ("novalue", _V("no_value", True),
     "@novalue (format 8, D83): NO_VALUE, the direct value of an attribute only; a record holding it is version 8"),
    ("mutable", _V("mutable", "counter"), "@mut: a MutableObject handle"),
    ("ref-builtin", _V("ref", {"segment": PTR_SEGMENT.hex, "offset": 26, "type": "proto_db.collections.Dictionary"}),
     "@ref to a built-in type: tag 6"),
    ("ref-node", _V("ref", {"segment": PTR_SEGMENT.hex, "offset": 4294967296, "type": "proto_db.avl.CountedKeyNode"}),
     "@ref to a built-in type: tag 21, offset beyond 32 bits"),
    ("ref-user", _V("ref", {"segment": PTR_SEGMENT.hex, "offset": 100, "type": "conformance.Invoice"}),
     "@ref to an application type: tag is the name"),
]


_DT_UTC = _V("datetime", [2026, 11, 10, 12, 30, 45, 0, 0, ["fixed", 0, "UTC"]])

#: Values at the nesting limit (format spec, "Value nesting depth"): (id, levels, leaf, note).
#: ``levels`` lists ``[kind, count]`` from the outside in; a ``map`` level is a map of one pair whose
#: key is the str ``"k"``, a ``keymap`` level a map of one pair whose *key* is the inner value (a
#: tuple, so the deepest path runs through a map key) and whose value is the str ``"v"``.  Every one
#: is exactly MAX_VALUE_DEPTH containers deep and round-trips.
DEPTH_VALUES = [
    ("depth-max-list", [["list", MAX_VALUE_DEPTH]], _I(1),
     "1022 lists around 1: exactly MAX_VALUE_DEPTH containers"),
    ("depth-max-mixed", [["tuple", 200], ["map", 100], ["list", 319]], _DT_UTC,
     "200 tuples (2 each), 100 maps (3 each), 319 lists and an aware @dt (3): exactly MAX_VALUE_DEPTH"),
    ("depth-max-empty-list", [["list", MAX_VALUE_DEPTH - 1]], _V("list", []),
     "1021 lists around an empty list (1): an empty container counts"),
    ("depth-max-empty-tuple", [["list", MAX_VALUE_DEPTH - 2]], _V("tuple", []),
     "1020 lists around an empty tuple (2: {\"@tup\": []})"),
    ("depth-max-empty-map", [["list", MAX_VALUE_DEPTH - 2]], _V("map", []),
     "1020 lists around an empty map (2: {\"@map\": []})"),
    ("depth-max-map-key", [["list", 100], ["keymap", 1], ["tuple", 459]], _V("decimal", "1.5"),
     "100 lists, a map (3) whose key holds 459 tuples around a @dec (1): the deepest path runs "
     "through the map key"),
]

#: One container deeper than the limit; readers refuse them (``invalid``, layer ``value``).  Their
#: bytes come from a raw msgpack packer: no conforming writer produces them.
DEPTH_INVALID = [
    ("value-depth-over-list", [["list", MAX_VALUE_DEPTH + 1]], _I(1), "1023 lists around 1"),
    ("value-depth-over-mixed", [["tuple", 200], ["map", 100], ["list", 320]], _DT_UTC,
     "200 tuples, 100 maps, 320 lists and an aware @dt: 1023 containers"),
    ("value-depth-over-leaf", [["list", MAX_VALUE_DEPTH - 2]], _DT_UTC,
     "1020 lists around an aware @dt, whose time-zone array is container 1023"),
    ("value-depth-over-empty-list", [["list", MAX_VALUE_DEPTH]], _V("list", []),
     "1022 lists around an empty list: 1023 containers"),
    ("value-depth-over-empty-tuple", [["list", MAX_VALUE_DEPTH - 1]], _V("tuple", []),
     "1021 lists around an empty tuple: 1023 containers"),
    ("value-depth-over-empty-map", [["list", MAX_VALUE_DEPTH - 1]], _V("map", []),
     "1021 lists around an empty map: 1023 containers"),
    ("value-depth-over-map-key", [["list", 101], ["keymap", 1], ["tuple", 459]], _V("decimal", "1.5"),
     "101 lists, a map whose key holds 459 tuples around a @dec: 1023 containers through the key"),
]


def nest(levels, leaf, wire: bool = False):
    """``leaf`` inside ``levels`` (``[kind, count]`` from the outside in), built without recursion:
    as a value, or (``wire``) as wire data around ``leaf``'s wire form."""
    value = leaf
    for kind, count in reversed(levels):
        for _ in range(count):
            if kind == "list":
                value = [value]
            elif kind == "tuple":
                value = {"@tup": [value]} if wire else (value,)
            elif kind == "keymap":
                value = {"@map": [[value, "v"]]} if wire else {value: "v"}
            else:
                value = {"@map": [["k", value]]} if wire else {"k": value}
    return value


def wire_depth(data) -> int:
    """The MessagePack containers ``data`` (plain msgpack data) nests, counted with an explicit stack."""
    deepest = 0
    pending = [(data, 0)]
    while pending:
        item, depth = pending.pop()
        if type(item) is list:
            depth += 1
            pending.extend((x, depth) for x in item)
        elif type(item) is dict:
            depth += 1
            pending.extend((x, depth) for pair in item.items() for x in pair)
        deepest = max(deepest, depth)
    return deepest


def gen_depth(manifest):
    out = []
    for vid, levels, leaf, note in DEPTH_VALUES:
        data = _pack(codec.encode_value(nest(levels, typed.build(leaf, stub)), saved_pointer))
        containers = wire_depth(msgpack.unpackb(data, raw=False))
        assert containers == MAX_VALUE_DEPTH, (vid, containers)
        out.append({"id": vid, "file": _write(f"values/{vid}.msgpack", data), "levels": levels, "leaf": leaf,
                    "containers": containers, "note": note})
    manifest["values_depth"] = {"max_value_depth": MAX_VALUE_DEPTH, "values": out}


def depth_invalid_cases() -> list:
    cases = []
    for vid, levels, leaf, note in DEPTH_INVALID:
        data = _pack(nest(levels, codec.encode_value(typed.build(leaf, stub), saved_pointer), wire=True))
        assert wire_depth(msgpack.unpackb(data, raw=False)) == MAX_VALUE_DEPTH + 1, vid
        cases.append((vid, "value", data, f"{note} (deeper than MAX_VALUE_DEPTH = {MAX_VALUE_DEPTH})"))
    return cases


class _NoContext:
    """The context of the stubs that stand for referenced atoms: never used to load."""


def stub(ptr, type_name):
    """A lazy stub of the atom of ``type_name`` at ``ptr``: what a reference decodes to."""
    return Atom._stub(_NoContext(), ptr, type_name)


def saved_pointer(atom):
    return atom.atom_pointer


def _encode(desc) -> bytes:
    return _pack(codec.encode_value(typed.build(desc, stub), saved_pointer))


def gen_values(manifest):
    out = []
    for vid, desc, note in VALUES:
        data = _encode(desc)
        out.append({"id": vid, "file": _write(f"values/{vid}.msgpack", data), "value": desc, "note": note})
    manifest["values"] = out
    # Decode-only: older forms every reader must accept; the writer emits the canonical file.
    legacy = [
        ("ref-format2", _pack({"@ref": [PTR_SEGMENT.hex, 26, "proto_db.collections.Dictionary"]}), "ref-builtin",
         "format 2 @ref: segment as 32 hexadecimal digits, type as its name"),
        ("ref-name-of-builtin", _pack({"@ref": [PTR_SEGMENT.bytes, 26, "proto_db.collections.Dictionary"]}),
         "ref-builtin", "a built-in type spelled by name instead of its alias"),
        ("ref-alias", _pack({"@ref": [PTR_SEGMENT.bytes, 100, "conformance.LegacyInvoice"]}), "ref-user",
         "an application type spelled by an alias (__type_aliases__): read as the declared name"),
        ("datetime-zone-format3", _pack({"@dt": [2026, 11, 1, 1, 30, 0, 0, 1, ["zone", "America/New_York"]]}),
         "datetime-zone-fold", "format 3 zone datetime: the wall clock and fold, resolved with the reader's tz "
                               "database; written back as the instant"),
        ("float-32", b"\xca" + bytes.fromhex("3fc00000"), "float-1.5", "a float 32: read, written as float 64"),
        ("int-wide", b"\xd3" + bytes(8), "int-zero", "an integer in a wider encoding than needed"),
    ]
    zone_key = {"@dt": [2026, 3, 8, 12, 0, 0, 0, 0, ["zone", "America/New_York"]]}
    manifest["values_read_not_rewritten"] = [
        {"id": vid, "file": _write(f"values/{vid}.msgpack", data), "value": typed.describe(_decode_for_manifest(data)),
         "note": note}
        for vid, data, note in [
            ("map-zone-key-format3", _pack({"@map": [[zone_key, "a"], [{"@tup": [zone_key, 1]}, "b"]]}),
             "format 3: a datetime in an IANA zone as a map key (alone and in a tuple)"),
            ("map-nan-keys-format3", _pack({"@map": [[float("nan"), 1], [float("nan"), 2]]}),
             "format 3: two NaN keys with one encoding, kept as two keys"),
            ("map-decimal-nan-keys-format3", _pack({"@map": [[{"@dec": "NaN"}, 1], [{"@dec": "NaN"}, 2]]}),
             "format 3: two decimal NaN keys with one encoding, kept as two keys"),
        ]]
    manifest["values_decode_only"] = [
        {"id": vid, "file": _write(f"values/{vid}.msgpack", data), "canonical": f"values/{canon}.msgpack",
         "value": next(d for i, d, _ in VALUES if i == canon), "note": note}
        for vid, data, canon, note in legacy]


def _decode_for_manifest(data: bytes):
    return codec.decode_value(msgpack.unpackb(data, raw=False, strict_map_key=False), lambda p, t: None)


def gen_invalid(manifest):
    """Inputs a reader must refuse: ``layer`` says how the file is read, ``error`` the refusal
    (``corruption``: ProtoCorruptionError; ``not_supported``: ProtoNotSupportedError;
    ``protocol``: the cluster receiver drops the connection)."""
    seg = PTR_SEGMENT.bytes
    dt = [2026, 1, 1, 0, 0, 0, 0]
    cases = [
        ("value-unknown-tag", "value", _pack({"@nope": 1}), "an unknown tag"),
        ("value-two-keys", "value", _pack({"@int": "1", "@dec": "1"}), "a map value must have exactly one key"),
        ("value-zero-keys", "value", _pack({}), "a map value must have exactly one key"),
        ("value-ext", "value", _pack(msgpack.ExtType(5, b"x")), "msgpack ext types are never values"),
        ("value-timestamp", "value", _pack(msgpack.Timestamp(0, 0)), "the msgpack timestamp extension"),
        ("value-int-not-hex", "value", _pack({"@int": "zz"}), "@int body is not hexadecimal"),
        ("value-int-prefix", "value", _pack({"@int": "0x10000000000000000"}), "@int: only the canonical text"),
        ("value-int-upper", "value", _pack({"@int": "1FFFFFFFFFFFFFFFF"}), "@int: lowercase digits only"),
        ("value-int-native", "value", _pack({"@int": "ff"}), "@int of an integer in the native range"),
        ("value-dec-not-canonical", "value", _pack({"@dec": "1.0E+1"}), "@dec: not the to-scientific-string"),
        ("value-dec-lowercase-nan", "value", _pack({"@dec": "nan"}), "@dec: NaN is spelled NaN"),
        ("value-td-not-normalized", "value", _pack({"@td": [0, 86400, 0]}), "@td seconds must be < 86400"),
        ("value-date-out-of-range", "value", _pack({"@date": [2026, 2, 30]}), "@date: no such day"),
        ("value-unknown-zone", "value", _pack({"@dt": dt + [0, ["instant", "No/Such_Zone"]]}),
         "a time zone key the reader does not know"),
        ("value-instant-fold", "value", _pack({"@dt": dt + [1, ["instant", "America/New_York"]]}),
         "an instant has fold 0"),
        ("value-instant-wall-out-of-range", "value",
         _pack({"@dt": [9999, 12, 31, 23, 0, 0, 0, 0, ["instant", "Asia/Tokyo"]]}),
         "an instant whose wall clock in its zone is after year 9999"),
        ("value-time-instant", "value", _pack({"@time": [12, 0, 0, 0, 0, ["instant", "America/New_York"]]}),
         "the instant form is for @dt only"),
        ("value-ref-short-segment", "value", _pack({"@ref": [seg[:15], 0, 6]}), "@ref segment of 15 bytes"),
        ("value-ref-bad-alias", "value", _pack({"@ref": [seg, 0, 99]}), "@ref alias outside the table"),
        ("value-missing-not-zero", "value", _pack({"@missing": 1}), "@missing body must be 0"),
        ("value-unknown-not-zero", "value", _pack({"@unknown": 1}), "@unknown body must be 0 (D83)"),
        ("value-novalue-not-zero", "value", _pack({"@novalue": False}), "@novalue body must be the integer 0 (D83)"),
        ("value-unknown-in-a-list", "value", _pack([1, {"@unknown": 0}]),
         "@unknown is valid only as the direct value of an attribute, never inside a container (D83)"),
        ("value-novalue-in-a-tuple", "value", _pack({"@tup": [{"@novalue": 0}]}),
         "@novalue is valid only as the direct value of an attribute, never inside a container (D83)"),
        ("value-unknown-as-a-map-key", "value", _pack({"@map": [[{"@unknown": 0}, 1]]}),
         "@unknown is never a map key or a map value (D83)"),
        ("value-mut-empty", "value", _pack({"@mut": ""}), "@mut needs a non-empty name"),
        ("value-symbol", "value", _pack({"@sym": "person"}),
         "@sym is reserved (runtime decision of 2026-11-08) and not implemented by this revision"),
        ("map-key-bool-and-int", "value", _pack({"@map": [[1, "a"], [True, "b"]]}), "true conflicts with 1"),
        ("map-key-equal-numbers", "value", _pack({"@map": [[1, "a"], [{"@dec": "1.0"}, "b"]]}),
         "1 and Decimal('1.0') conflict"),
        ("map-key-same-instant", "value", _pack({"@map": [
            [{"@dt": dt + [0, ["fixed", 0, "UTC"]]}, 1],
            [{"@dt": [2025, 12, 31, 21, 0, 0, 0, 0, ["fixed", -10800000000, "UTC-03:00"]]}, 2]]}),
         "two aware datetimes of one instant conflict"),
        ("map-key-duplicate", "value", _pack({"@map": [["k", 1], ["k", 2]]}), "one key twice"),
        ("map-key-list", "value", _pack({"@map": [[[1], 1]]}), "a list cannot be a map key"),
        ("map-key-snan", "value", _pack({"@map": [[{"@dec": "sNaN"}, 1]]}), "a signaling NaN cannot be a map key"),
        ("map-key-zone-datetime", "value", _pack({"@map": [[{"@dt": dt + [0, ["instant", "America/New_York"]]}, 1]]}),
         "a datetime in an IANA zone cannot be a map key"),
    ]
    cases += depth_invalid_cases()
    out = [(i, layer, data, note, "corruption", None) for i, layer, data, note in cases]
    record = fmt.encode_record(fmt.RecordKind.ATOM, _pack({"t": 19, "oid": bytes(16), "s": {}}))
    bad_header = bytearray(record)
    bad_header[3] ^= 0x01            # a length bit: the header CRC no longer matches
    bad_payload = bytearray(record)
    bad_payload[-1] ^= 0x01
    out += [
        ("record-header-crc", "record", bytes(bad_header), "length changed, header CRC mismatch", "corruption", None),
        ("record-payload-crc", "record", bytes(bad_payload), "payload changed, payload CRC mismatch", "corruption",
         None),
        ("record-bad-kind", "record", _reframe_kind(record, 3), "kind 3 is not defined", "corruption", None),
    ]
    root = fmt.encode_root(fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, PTR_SEGMENT, 26, 1))
    unknown = fmt.FORMAT_VERSION + 1           # the first version this revision does not read
    bad_root = bytearray(root)
    bad_root[-1] ^= 0x01
    out += [
        ("root-crc", "root", bytes(bad_root), "root CRC mismatch", "corruption", None),
        (f"root-version-{unknown}", "root", fmt.encode_root(fmt.RootRecord(unknown, PTR_SEGMENT, 26, 1)),
         "a root record of an unknown version", "not_supported", None),
        ("segment-bad-magic", "segment", b"PDB2SEX\0" + (4).to_bytes(2, "little") + seg, "another magic",
         "corruption", None),
        (f"segment-version-{unknown}", "segment", fmt.SEGMENT_MAGIC + unknown.to_bytes(2, "little") + seg,
         "a segment of an unknown version", "not_supported", None),
    ]
    oid = uuid.UUID(int=1).bytes
    atoms = [
        ("atom-extra-key", {"t": 19, "oid": oid, "s": {}, "x": 1}, "proto_db.core.dbobject.DBObject",
         "an envelope with another key"),
        ("atom-short-oid", {"t": 19, "oid": oid[:15], "s": {}}, "proto_db.core.dbobject.DBObject",
         "an oid of 15 bytes"),
        ("atom-tag-float", {"t": 1.5, "oid": oid, "s": {}}, "proto_db.core.dbobject.DBObject",
         "a type tag that is neither an integer nor a string"),
        ("atom-unknown-alias", {"t": 99, "oid": oid, "s": {}}, "proto_db.core.dbobject.DBObject",
         "an alias outside the table"),
        ("atom-other-type", {"t": 5, "oid": oid, "s": {"root": None, "count": 0, "indexes": None}},
         "proto_db.core.dbobject.DBObject", "a record of another type than the reference's"),
        ("atom-missing-field", {"t": 5, "oid": oid, "s": {"root": None, "indexes": None}},
         "proto_db.collections.List", "a List without its required count"),
        ("atom-reserved-name", {"t": 19, "oid": oid, "s": {"with_": 1}}, "proto_db.core.dbobject.DBObject",
         "an attribute named like behaviour of DBObject"),
        ("atom-underscore-name", {"t": 19, "oid": oid, "s": {"_x": 1}}, "proto_db.core.dbobject.DBObject",
         "an attribute starting with _"),
        ("atom-bytes-name", {"t": 19, "oid": oid, "s": {b"x": 1}}, "proto_db.core.dbobject.DBObject",
         "an attribute name that is not a string"),
    ]
    out += [(i, "atom", _pack(payload), note, "corruption", {"type": t}) for i, payload, t, note in atoms]
    header = logfile.encode_header(rootlog.LOG_KIND)
    entry = rootlog._payload(1, 7, fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, PTR_SEGMENT, 26, 3))
    out += [
        (f"log-version-{logfile.LOG_FORMAT_VERSION + 1}", "log",
         fmt_log_header(logfile.LOG_FORMAT_VERSION + 1, rootlog.LOG_KIND) + logfile.encode_frame(entry),
         "a log of another format version", "not_supported", {"kind": "ROOT"}),
        ("log-kind-mismatch", "log", logfile.encode_header(tiered.MANIFEST_KIND) + logfile.encode_frame(seg),
         "a SEGS log opened as ROOT", "corruption", {"kind": "ROOT"}),
        ("log-mid-corruption", "log", header + _damaged(logfile.encode_frame(entry)) + logfile.encode_frame(entry),
         "a damaged frame followed by a valid one: mid-log corruption, never a torn tail", "corruption",
         {"kind": "ROOT"}),
    ]
    other = fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, PTR_SEGMENT, 90, 3)
    replica = rootlog.encode_replica_entry(7, other, 1, None, [], [], accepted=True)
    bad_flags = bytearray(replica)
    bad_flags[1] |= 0x02
    bad_range = rootlog.encode_replica_entry(7, other, 1, None, [], [(PTR_SEGMENT, 10, 5)], accepted=True)
    out += [
        ("rootlog-unknown-flags", "roots_log", header + logfile.encode_frame(bytes(bad_flags)),
         "a kind-6 entry with an undefined flag bit", "corruption", None),
        ("rootlog-range-reversed", "roots_log", header + logfile.encode_frame(bad_range),
         "a kind-6 range with start > end", "corruption", None),
        ("rootlog-same-label-epoch", "roots_log",
         header + logfile.encode_frame(entry) + logfile.encode_frame(rootlog._payload(1, 7, other)),
         "two different roots with one (label, epoch)", "corruption", None),
        ("rootlog-short-entry", "roots_log", header + logfile.encode_frame(entry[:40]),
         "a kind-1 entry of 40 bytes", "corruption", None),
        ("rootlog-unknown-kind", "roots_log", header + logfile.encode_frame(b"\x09" + entry[1:]),
         "an unknown entry kind", "corruption", None),
    ]
    good = protocol.make_message("renew", "n1", term=7, rid=4, inc=41, vs=3)

    def frame(msg):
        body = msgpack.packb(msg, use_bin_type=True)
        return len(body).to_bytes(4, "big") + body
    out += [
        ("message-version", "message", frame(dict(good, v=protocol.PROTOCOL_VERSION - 1)), "another protocol version",
         "protocol", None),
        ("message-unknown-type", "message", frame(dict(good, type="nope")), "an unknown message type", "protocol",
         None),
        ("message-ill-typed", "message", frame(dict(good, term="7")), "a field of the wrong type", "protocol", None),
        ("message-missing-field", "message", frame({k: v for k, v in good.items() if k != "vs"}),
         "a missing field", "protocol", None),
        ("message-not-a-map", "message", frame([1, 2]), "a body that is not a map", "protocol", None),
        ("message-oversized", "message", (protocol.MAX_FRAME_BYTES + 1).to_bytes(4, "big"),
         "a length over 64 MiB", "protocol", None),
    ]
    manifest["invalid"] = []
    for i, layer, data, note, error, extra in out:
        entry_desc = {"id": i, "layer": layer, "error": error, "file": _write(f"invalid/{i}.bin", data), "note": note}
        if extra:
            entry_desc.update(extra)
        manifest["invalid"].append(entry_desc)


def fmt_log_header(version: int, kind: bytes) -> bytes:
    return logfile.LOG_MAGIC + version.to_bytes(2, "little") + kind


def _damaged(frame: bytes) -> bytes:
    """``frame`` with one payload byte flipped: its header is valid, its payload CRC is not."""
    data = bytearray(frame)
    data[-1] ^= 0x01
    return bytes(data)


def _reframe_kind(record: bytes, kind: int) -> bytes:
    """``record`` with another kind byte and a header CRC recomputed over it."""
    import zlib
    body = bytearray(record[:11])
    body[2] = kind
    return bytes(body) + zlib.crc32(bytes(body)).to_bytes(4, "little") + record[15:]


# -- the value model: order, hash and exact tokens -------------------------------------------

#: Values in ascending ``order_key`` order (equal keys adjacent and marked), covering every rank.
ORDERED = [
    _V("missing", True), _V("nil"), _V("bool", False), _V("bool", True),
    _V("float", "-inf"), _I(-10 ** 40), _V("decimal", "-1.5"), _I(-1), _I(0), _V("float", float.hex(0.5)),
    _I(1), _V("decimal", "1.10"), _I(2 ** 64), _V("float", "inf"),
    _S(""), _S("A"), _S("a"), _S("ab"), _S("\u00e9"), _S("\U0001F600"),
    _V("bytes", ""), _V("bytes", "00"), _V("bytes", "ff"),
    _V("date", [1, 1, 1]), _V("date", [2026, 11, 10]),
    _V("time", [10, 0, 0, 0, 0, None]), _V("time", [23, 0, 0, 0, 0, None]),
    _V("time", [12, 0, 0, 0, 0, ["fixed", 7200000000, "UTC+02:00"]]), _V("time", [11, 0, 0, 0, 0, ["fixed", 0, "UTC"]]),
    _V("datetime", [2026, 1, 1, 0, 0, 0, 0, 0, None]), _V("datetime", [2026, 1, 1, 0, 0, 0, 1, 0, None]),
    _V("datetime", [2026, 1, 1, 0, 0, 0, 0, 0, ["fixed", 3600000000, "UTC+01:00"]]),
    _V("datetime", [2026, 1, 1, 0, 0, 0, 0, 0, ["fixed", 0, "UTC"]]),
    _V("timedelta", [-1, 0, 0]), _V("timedelta", [0, 1, 0]),
    _V("uuid", "00000000000000000000000000000001"), _V("uuid", "ff000000000000000000000000000000"),
    _V("tuple", []), _V("tuple", [_I(1)]), _V("tuple", [_I(1), _S("a")]), _V("tuple", [_I(2)]),
    _V("mutable", "a"), _V("mutable", "b"),
]
#: Values whose ``hash_key`` is published (equal numbers of every type share one hash).
HASHED = [
    _V("missing", True), _V("nil"), _V("bool", False), _V("bool", True), _I(0), _I(1), _V("float", float.hex(1.0)),
    _V("decimal", "1.00"), _I(-1), _V("float", float.hex(0.1)), _V("decimal", "0.1"), _I(2 ** 61 - 1), _I(-10 ** 40),
    _V("float", "inf"), _V("decimal", "-Infinity"), _S(""), _S("person"), _S("a\u00f1o \U0001F600"),
    _V("bytes", ""), _V("bytes", "00ff"), _V("date", [2026, 11, 10]),
    _V("time", [12, 0, 0, 0, 0, None]), _V("time", [12, 0, 0, 0, 0, ["fixed", 3600000000, "UTC+01:00"]]),
    _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, None]),
    _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, ["instant", "America/Argentina/Buenos_Aires"]]),
    _V("time", [12, 0, 0, 0, 0, ["zone", "America/New_York"]]), _V("float", float.hex(-0.5)),
    _V("decimal", "-2.5E-3"), _V("float", "-inf"), _I(-1 - 2 ** 61), _V("uuid", "ffffffffffffffffffffffffffffffff"),
    _V("timedelta", [1, 2, 3]), _V("uuid", "12345678123456781234567812345678"),
    _V("tuple", []), _V("tuple", [_I(1), _S("a"), _V("tuple", [_V("nil")])]), _V("mutable", "counter"),
]

#: Values whose exact token (part of every key-group and vector index member key) is published, as
#: the token of the stored (canonical) value: a stored list is a FrozenList, a dict a FrozenDict.
TOKENS = [
    _V("nil"), _V("bool", True), _I(1), _I(2 ** 64), _V("float", float.hex(1.0)), _V("float", float.hex(0.0)),
    _V("float", float.hex(-0.0)), _V("float", float.hex(5e-324)), _V("float", "inf"), _V("float", "-inf"),
    _V("float", "nan"), _V("decimal", "1.00"), _V("decimal", "1E+2"), _V("decimal", "1E-7"),
    _V("decimal", "-NaN123"), _V("decimal", "sNaN"), _V("decimal", "-Infinity"), _S("a"),
    _V("bytes", "00ff"), _V("date", [2026, 11, 10]), _V("time", [12, 0, 0, 5, 0, None]),
    _V("time", [12, 0, 0, 0, 0, ["fixed", 3600000000, "UTC+01:00"]]),
    _V("time", [12, 0, 0, 0, 0, ["zone", "America/New_York"]]),
    _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, ["fixed", 0, "UTC"]]),
    _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, ["fixed", 19800000000, "UTC+05:30"]]),
    _V("datetime", [2026, 11, 10, 12, 0, 0, 0, 0, ["fixed", -10800000000, "ART"]]),
    _V("datetime", [2026, 11, 1, 6, 30, 0, 0, 0, ["instant", "America/New_York"]]),
    _V("timedelta", [1, 2, 3]), _V("uuid", "12345678123456781234567812345678"),
    _V("tuple", [_I(1), _S("a")]), _V("list", [_I(1)]), _V("map", [[_S("k"), _I(1)]]), _V("mutable", "counter"),
    _V("missing", True),
]
#: Atom oids whose hash (rank 14) is published.
ATOM_OIDS = ["00000000000000000000000000000001", "12345678123456781234567812345678", "ff" * 16]


def gen_value_model(manifest):
    from proto_db.values import canonical, exact_token, hash_key, order_key
    values = [typed.build(d) for d in ORDERED]
    keys = [order_key(v) for v in values]
    assert all(a < b for a, b in zip(keys, keys[1:])), "ORDERED is not strictly ascending"
    manifest["order"] = {"ascending": ORDERED,
                         "equal": [[_I(1), _V("float", float.hex(1.0)), _V("decimal", "1.000")],
                                   [_V("float", float.hex(0.0)), _V("float", float.hex(-0.0)), _V("decimal", "-0")],
                                   [_V("datetime", [2026, 1, 1, 1, 0, 0, 0, 0, ["fixed", 3600000000, "UTC+01:00"]]),
                                    _V("datetime", [2026, 1, 1, 0, 0, 0, 0, 0, ["fixed", 0, "UTC"]]),
                                    _V("datetime", [2026, 1, 1, 0, 0, 0, 0, 0, ["instant", "Asia/Tokyo"]])],
                                   [_V("time", [12, 0, 0, 0, 0, ["zone", "America/New_York"]]),
                                    _V("time", [12, 0, 0, 0, 0, None]),
                                    _V("time", [12, 0, 0, 0, 1, ["zone", "Asia/Tokyo"]])]],
                         "unorderable": [_V("float", "nan"), _V("decimal", "NaN"), _V("list", []), _V("map", []),
                                         _V("tuple", [_V("float", "nan")])]}
    for group in manifest["order"]["equal"]:
        assert len({order_key(typed.build(d)) for d in group}) == 1
    manifest["hashes"] = [{"value": d, "hash_key": str(hash_key(typed.build(d)))} for d in HASHED]
    manifest["exact_tokens"] = [{"value": d, "token": exact_token(canonical(typed.build(d))).hex()} for d in TOKENS]
    manifest["atom_hashes"] = [{"oid": oid, "hash_key": str(hash_key(_atom_with_oid(oid)))} for oid in ATOM_OIDS]
    atom = DBObject(x=1)
    manifest["atom_tokens"] = [
        {"value": "any atom", "token": exact_token(atom).hex()},
        {"value": "the tuple (atom, 1)", "token": exact_token((atom, 1)).hex()},
        {"value": "the list [1, atom] holding a map {\"k\": atom}",
         "token": exact_token(canonical([1, {"k": atom}])).hex()},
    ]


def _atom_with_oid(hex_oid: str):
    atom = DBObject(x=1)
    object.__setattr__(atom, "oid", uuid.UUID(hex=hex_oid))
    return atom


# -- a database written through the public API ---------------------------------------------

def _fill_first(tx):
    people = Dictionary().add_index(EqualityIndex("by_city", "city")).add_index(RangeIndex("by_age", "age"))
    for key, person in (("ann", DBObject(name="ann", city="Paris", age=25)),
                        ("bob", DBObject(name="bob", city="Rome", age=40)),
                        ("cid", DBObject(name="cid", city="Paris"))):
        people = people.set_at(key, person)
    tx.set_root_object("people", people)


def _fill_second(tx):
    tx.set_root_object("tags", List.from_iterable([1, "two", 3.5, None, "z" * 300, b"\x00\x01"]))
    tx.set_root_object("set", Set.from_iterable([1, "a", (1, 2)]))
    tx.set_root_object("bag", CountedSet.from_iterable([1, 1, 2]))
    tx.set_root_object("hash", HashDictionary().set_at("k", "v").set_at(2, datetime.date(2026, 1, 1)))
    tx.set_root_object("multi", RepeatedKeysDictionary().set_at("x", DBObject(n=1)).set_at("x", DBObject(n=2)))
    vectors = List().add_index(VectorIndex("near", "emb", dim=2, metric="l2"))
    for emb in ([1.0, 0.0], [0.0, 1.0]):
        vectors = vectors.append_last(DBObject(emb=emb))
    tx.set_root_object("vectors", vectors)
    ivf = List().add_index(VectorIndex("ivf", "emb", dim=2, metric="l2", backend="ivf_flat", nlist=2, nprobe=1,
                                       train_iters=3, seed=1))
    for emb in ([1.0, 0.0], [0.0, 1.0], [0.9, 0.1], [0.1, 0.8], [5, None]):
        ivf = ivf.append_last(DBObject(emb=emb))
    tx.set_root_object("ivf", ivf)
    tx.set_root_object("hnsw", List().add_index(VectorIndex("hnsw", "emb", dim=2, metric="cosine", backend="hnsw"))
                       .append_last(DBObject(emb=(1, 2))).append_last(DBObject(emb=(2, 1))))
    counter = tx.new_mutable("counter", 5)
    customer = DBObject(name="ACME")
    tx.set_root_object("invoice", Invoice(
        number=Decimal("1001"), total=Decimal("1234.50"),
        issued=datetime.datetime(2026, 11, 10, 9, 0, tzinfo=ZoneInfo("America/Argentina/Buenos_Aires")),
        ref=uuid.UUID("12345678123456781234567812345678"), lines=(("bolt", 3), ("nut", 7)),
        extra={"paid": False, 1: None}, sequence=counter, customer=customer, note=MISSING))


def _records(path: Path) -> list:
    data = path.read_bytes()
    out = []
    pos = fmt.SEGMENT_HEADER_SIZE
    while pos < len(data):
        kind, payload = fmt.read_record(data, pos)
        size = fmt.record_size(data[pos:pos + fmt.RECORD_HEADER_SIZE])
        entry = {"offset": pos, "kind": int(kind), "size": size}
        if kind == fmt.RecordKind.ATOM:
            p = msgpack.unpackb(payload, raw=False)
            state = codec.decode_state(p["s"], stub)
            parents = codec.decode_value(p["p"], stub) if "p" in p else None
            try:
                envelope = {"t": p["t"], "oid": p["oid"], "s": codec.encode_state(state, saved_pointer)}
                if parents is not None:
                    envelope["p"] = codec.encode_value(parents, saved_pointer)
                again = _pack(envelope)
            except ProtoValidationError:          # a format-3 map key form: read, never written again
                again = None
            entry.update({"tag": p["t"], "type": type_name_of(p["t"]), "oid": p["oid"].hex(),
                          "state": [[k, typed.describe(v)] for k, v in state.items()]})
            if parents is not None:
                entry["parents"] = [typed.describe(v) for v in parents]
            entry.update({"canonical": again == payload, "rewritable": again is not None})
        out.append(entry)
        pos += size
    return out


def gen_database(manifest):
    with _Deterministic(0x1000):
        manifest["database"] = _write_space("database", [_fill_first, _fill_second])


def _write_space(directory: str, fills: list, segments_expected: int = 1, **space_kw) -> dict:
    """A file-storage space under ``vectors/<directory>`` holding the database ``db`` written by
    ``fills`` (one transaction each; a ``(fill, attribution)`` pair commits with that attribution, D75),
    and its manifest entry.  A space of one segment is listed
    by ``segment``, ``format`` and ``records``; a space of several by ``segments``, a list of
    those three, in the order they were written (by format version, then name)."""
    target = VECTORS / directory
    shutil.rmtree(target, ignore_errors=True)
    space = ObjectSpace(FileStorage(str(target), create=True), **space_kw)
    db = space.new_database("db")
    for fill in fills:
        fill, attribution = fill if isinstance(fill, tuple) else (fill, None)
        db.run(fill, attribution=attribution)
    space.close()
    for name in os.listdir(target):
        if not (name == "space.root" or name.endswith(".seg")):
            os.remove(target / name)                 # the lock file: no data
    def version(name):
        return int.from_bytes((target / name).read_bytes()[8:10], "little")
    segments = sorted((n for n in os.listdir(target) if n.endswith(".seg")), key=lambda n: (version(n), n))
    assert len(segments) == segments_expected, segments
    root = fmt.decode_root((target / "space.root").read_bytes())
    listed = [{"segment": name, "format": version(name), "records": _records(target / name)} for name in segments]
    entry = {"dir": directory}
    if segments_expected == 1:
        entry.update(segment=listed[0]["segment"], format=listed[0]["format"])
    else:
        entry["segments"] = listed
    entry["root"] = {"version": int(msgpack.unpackb((target / "space.root").read_bytes()[4:])["version"]),
                     "segment": root.segment.hex, "offset": root.offset, "epoch": root.epoch}
    if segments_expected == 1:
        entry["records"] = listed[0]["records"]
    entry["contents"] = _contents(target)
    return entry


# -- a database as format 3 wrote it ------------------------------------------------------------

_FORMAT3_TAGS = {type(None): "N", bool: "b", int: "i", float: "f", Decimal: "D", str: "s", bytes: "y",
                 datetime.date: "d", datetime.time: "t", datetime.datetime: "dt", datetime.timedelta: "td",
                 uuid.UUID: "u", tuple: "T", list: "L", FrozenList: "FL", dict: "M", FrozenDict: "FM"}


def _format3_tz(value):
    tz = value.tzinfo
    if tz is None:
        return None
    offset = value.utcoffset()
    return (None if offset is None else offset // datetime.timedelta(microseconds=1), repr(tz))


def _format3_token(value) -> tuple:
    """The exact token format 3 wrote (D30, replaced by D58): this is the code of 313d085's
    ``exact_token``, kept here so the legacy vector holds the tokens format 3 really wrote."""
    if is_atom(value):
        return ("a",)
    cls = type(value)
    tag = _FORMAT3_TAGS.get(cls) or f"{cls.__module__}.{cls.__qualname__}"
    if value is None:
        return (tag,)
    if isinstance(value, (bool, int)):
        return (tag, int(value))
    if isinstance(value, float):
        return (tag, float.hex(value))
    if isinstance(value, Decimal):
        return (tag, str(value))
    if isinstance(value, (str, bytes)):
        return (tag, value)
    if isinstance(value, datetime.datetime):
        return (tag, value.replace(tzinfo=None).isoformat(), value.fold, _format3_tz(value))
    if isinstance(value, datetime.date):
        return (tag, value.toordinal())
    if isinstance(value, datetime.time):
        return (tag, value.replace(tzinfo=None).isoformat(), value.fold, _format3_tz(value))
    if isinstance(value, datetime.timedelta):
        return (tag, value.days, value.seconds, value.microseconds)
    if isinstance(value, uuid.UUID):
        return (tag, value.int)
    if isinstance(value, (tuple, list)):
        return (tag, tuple(_format3_token(v) for v in value))
    if isinstance(value, dict):
        return (tag, tuple((_format3_token(k), _format3_token(v)) for k, v in value.items()))
    return (tag, repr(value))


def _format3_members(members):
    old = None
    for (eq, _token), entry in avl.key_iter(members):
        old = avl.key_put(old, (eq, _format3_token(entry[0])), entry)[0]
    return old


def _format3_index(index):
    """``index`` as format 3 before D56 wrote it: plain KeyNode trees, format-3 member tokens,
    no ``member_tokens`` field.  A key-group index or a vector index."""
    if isinstance(index, VectorIndex):
        store = None
        for (list_no, (eq, _token)), entry in avl.key_iter(index.store):
            store = avl.key_put(store, (list_no, (eq, _format3_token(entry[0]))), entry)[0]
        members, total = index.invalid
        legacy = index._with(store=store, invalid=(_format3_members(members), total))
    else:
        groups = None
        for key, (members, total) in avl.key_iter(index.groups):
            groups = avl.key_put(groups, key, (_format3_members(members), total))[0]
        side_members, side_total = index.side
        legacy = index._with(groups=groups, side=(_format3_members(side_members), side_total))
    object.__delattr__(legacy, "member_tokens")
    return legacy


def _with_format3_index(collection, name):
    return collection._with(indexes=collection.indexes.without(name).with_index(
        _format3_index(collection.get_index(name))))


#: The elements of the legacy list: every kind of member token format 3 wrote, a zone datetime
#: (written in the wall-clock form) among them.
LEGACY_ELEMENTS = [1, 2, 2, "x", 1.5, -0.0, Decimal("2.50"), (1, "a"), b"\x00",
                   datetime.datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=ZoneInfo("America/New_York")),
                   datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=-3))),
                   datetime.date(2026, 1, 1), None, [1, 2]]


class LegacyColor(str, enum.Enum):
    """A ``(str, Enum)``: format 3 wrote its members through ``str()`` (``"LegacyColor.RED"``) but
    filed them by their value (``"red"``), misfiling them (D58, re-review 2 I-A)."""
    RED = "red"


#: Keys of the misfiled structures; LegacyColor.RED is stored among them as "LegacyColor.RED".
MISFILED_KEYS = ["apple", "dog", "pear", "zebra"]
#: Roots of the legacy space that format 3 misfiled, and every key or element each must hold.
MISFILED_ROOTS = ["misfiled_counted_set", "misfiled_dictionary", "misfiled_hash_dictionary", "misfiled_list",
                  "misfiled_repeated_keys", "misfiled_set"]


def _fill_misfiled(tx):
    keys = MISFILED_KEYS
    red = LegacyColor.RED
    tx.set_root_object("misfiled_dictionary", Dictionary.from_items([(k, 1) for k in keys]).set_at(red, 2))
    tx.set_root_object("misfiled_hash_dictionary", HashDictionary.from_items([(k, 1) for k in keys]).set_at(red, 2))
    tx.set_root_object("misfiled_set", Set.from_iterable(keys).add(red))
    tx.set_root_object("misfiled_counted_set", CountedSet.from_iterable(keys).add(red).add(red))
    tx.set_root_object("misfiled_repeated_keys",
                       RepeatedKeysDictionary.from_items([(k, 1) for k in keys]).add(red, 2))
    tx.set_root_object("misfiled_list", List.from_iterable(keys).add_index(
        EqualityIndex("e", KeySpec.element())).append_last(red))


def _fill_legacy(tx):
    numbers = List.from_iterable(LEGACY_ELEMENTS).add_index(EqualityIndex("e", KeySpec.element()))
    tx.set_root_object("numbers", _with_format3_index(numbers, "e"))
    vectors = List().add_index(VectorIndex("near", "emb", dim=2, metric="l2"))
    for emb in ((1.0, 0.0), (0.0, 1.0), (1, 2, 3)):                     # the last one is invalid
        vectors = vectors.append_last(DBObject(emb=emb))
    tx.set_root_object("vectors", _with_format3_index(vectors, "near"))
    tx.set_root_object("invoice", Invoice(
        number=Decimal("7"), issued=datetime.datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=ZoneInfo("America/New_York"))))
    tx.set_root_object("invoices", List().append_last(Invoice(number=Decimal("8"))))
    zone = datetime.datetime(2026, 3, 8, 12, tzinfo=ZoneInfo("America/New_York"))
    tx.set_root_object("maps", DBObject(
        zone_keys={zone: "a", (zone, 1): "b"},
        nan_keys={float("nan"): 1, float("nan"): 2},
        decimal_nan_keys={Decimal("NaN"): 1, Decimal("NaN"): 2}))


@contextlib.contextmanager
def _format3_subclass_encoding():
    """Built-in subclasses handled as format 3 did: kept as they are by canonical() (so hashed
    and ordered by their base value) and written through their own ``str()``."""
    import proto_db.values as values_module
    real = values_module.plain_scalar

    def keep(value):
        return value if isinstance(value, (str, int, float, Decimal, bytes)) else real(value)

    def written_through_str(value):
        return str(value) if isinstance(value, str) else real(value)
    with mock.patch.object(values_module, "plain_scalar", keep), \
            mock.patch.object(codec, "plain_scalar", written_through_str):
        yield


#: A type name no Python class implements: another implementation's record (D59).
OPAQUE_TYPE = "polyglot.st.Order"
#: The name ``OPAQUE_TYPE`` had before a rename in its owning implementation.
OPAQUE_ALIAS = "polyglot.st.SalesOrder"


def _fill_polyglot_first(tx):
    tx.set_root_object("customer", DBObject(name="ACME"))
    tx.set_root_object("holder", DBObject(name="holder"))


def _fill_polyglot_second(tx):
    """What another implementation does: write a record of its own type, referencing a record
    this one wrote, and make a root reference it."""
    customer = tx.get_root_object("customer")
    state = {"number": 7, "lines": ["a", "b"], "total": Decimal("12.50"), "customer": customer,
             "placed": datetime.date(2026, 12, 3)}
    ptr = tx.storage.push_atom({"t": OPAQUE_TYPE, "oid": uuid.UUID(int=0x5eed).bytes,
                                "s": codec.encode_state(state, lambda a: a.atom_pointer)})
    # An older record of the same type, written under its previous name (an alias only the owner
    # knows) and referenced under the declared name, as the owner writes references (D59, I-1).
    older = tx.storage.push_atom({"t": OPAQUE_ALIAS, "oid": uuid.UUID(int=0x5eef).bytes,
                                  "s": codec.encode_state({"number": 6}, lambda a: a.atom_pointer)})
    tx.storage.flush()
    tx.set_root_object("holder", tx.get_root_object("holder").with_(
        order=tx.load(ptr, OPAQUE_TYPE), older_order=tx.load(older, OPAQUE_TYPE)))


def gen_polyglot_database(manifest):
    """A space holding a record of a type no Python class implements (an opaque atom)."""
    with _Deterministic(0x4000):
        entry = _write_space("polyglot", [_fill_polyglot_first, _fill_polyglot_second])
    entry["opaque_type"] = OPAQUE_TYPE
    entry["opaque_alias"] = OPAQUE_ALIAS
    manifest["polyglot_database"] = entry


#: The registry name the parents vector names as a parent (a plain string, spec Q6).
PARENTS_NAME = "acme.sales.Order"


def _fill_parents_first(tx):
    tx.set_root_object("base", DBObject(kind="base", rate=Decimal("0.21")))


def _fill_parents_second(tx):
    """Records with parents: a saved parent, an unsaved one (saved with its child, once) and a
    registry name; and a record whose only parent is a registry name."""
    mixin = DBObject(kind="mixin")
    tx.set_root_object("order", DBObject(parents=(tx.get_root_object("base"), mixin, PARENTS_NAME), number=7))
    tx.set_root_object("named", DBObject(parents=(PARENTS_NAME,), number=8))


def gen_parents_database(manifest):
    """A space using the format-5 feature ``parents``: its first segment is format 4 (records
    without parents), and the first record with parents opens a format-5 segment (R151)."""
    with _Deterministic(0x5000):
        entry = _write_space("parents", [_fill_parents_first, _fill_parents_second], segments_expected=2)
    entry["registry_name"] = PARENTS_NAME
    manifest["parents_database"] = entry


def _fill_registry_first(tx):
    tx.set_root_object("plain", DBObject(n=1))


def _fill_registry_second(tx):
    """Install a module and its dependency (and, first, the module ``base``): the module list, the
    catalog and its objects."""
    tx.install_module(REGISTRY_MODULE)


#: The module the registry vector installs; it depends on ``conformance.base``.
REGISTRY_MODULE = "conformance.sales"


def gen_registry_database(manifest):
    """A space using the format-5 feature ``registry``: a format-4 segment, then the format-5
    segment the install's first record opened (R151): the catalog objects (records with parents),
    the ``ModuleList`` and the ``Catalog`` (records of the registry's built-in types)."""
    from tests.conformance.registry_fixture import MAPPING
    with _Deterministic(0x6000):
        entry = _write_space("registry", [_fill_registry_first, _fill_registry_second], segments_expected=2,
                             modules_mapping=MAPPING)
    # The module base is installed first, implicitly (ruling R205); it introduces the name base.
    entry["installed"] = ["base", "conformance.base", REGISTRY_MODULE]
    entry["catalog_names"] = ["acme.Partner", "acme.sales.Order", "base"]
    manifest["registry_database"] = entry


#: The neutral model the catalog vector stores (``proto_db.catalog.model``; spec section 8).
CATALOG_MODEL = HERE / "catalog_model.json"
#: The cell names the intent log of the catalog vector names (an order and a product, R260).
CATALOG_ORDER_CELL = "conformance.sales.Order#" + "0123456789abcdef" * 2
CATALOG_PRODUCT_CELL = "conformance.sales.Product#" + "fedcba9876543210" * 2


def _fill_catalog_first(tx):
    tx.set_root_object("plain", DBObject(n=1))


def _fill_catalog_second(tx):
    """The catalog of :data:`CATALOG_MODEL` as the root ``__semanticCatalog``.  It is written through the
    transaction's internal write set, the semantic layer's own path (applications cannot write a ``__``
    root)."""
    from proto_db.catalog.atoms import SEMANTIC_CATALOG_ROOT
    from proto_db.catalog.model import to_atoms
    tx._writes[SEMANTIC_CATALOG_ROOT] = to_atoms(json.loads(CATALOG_MODEL.read_text()), tx)


def _fill_catalog_third(tx):
    """An intent log: the IntentRecords of this commit, which produces version 3 of the database."""
    from proto_db.catalog.atoms import INTENT_LOG_ROOT, IntentRecord
    records = [
        IntentRecord(intent=("conformance.sales.Order", "add_line"), target=CATALOG_ORDER_CELL,
                     arguments={"product": CATALOG_PRODUCT_CELL, "quantity": Decimal("2"), "price": Decimal("10.50")},
                     transaction=3, context=tx),
        IntentRecord(intent=("conformance.sales.Order", "confirm"), target=CATALOG_ORDER_CELL, arguments={},
                     transaction=3, context=tx),
    ]
    tx._writes[INTENT_LOG_ROOT] = List.from_iterable(records)


def gen_catalog_database(manifest):
    """A space using the format-6 feature ``catalog``: a format-4 segment, then the format-6 segment the
    catalog's first record opened (R151), holding the records of :data:`CATALOG_MODEL` as
    ``__semanticCatalog``; a later commit adds an ``__intentLog``.  ``vectors/catalog/canonical.msgpack``
    is the model's canonical form (ruling R258)."""
    from proto_db.catalog.model import canonical_form
    with _Deterministic(0x7000):
        entry = _write_space("catalog/space", [_fill_catalog_first, _fill_catalog_second, _fill_catalog_third],
                             segments_expected=2)
    entry["model"] = CATALOG_MODEL.name
    entry["canonical"] = _write("catalog/canonical.msgpack", canonical_form(json.loads(CATALOG_MODEL.read_text())))
    entry["intent_log_version"] = 3
    manifest["catalog_database"] = entry


#: The attribution of the attribution vector's second commit (D75): every field of an Attribution record.
ATTRIBUTION = {"agent": "conformance-bot", "on_behalf_of": "ann", "activity": "load",
               "source": "conformance:lead/4411"}


def _fill_attribution_first(tx):
    tx.set_root_object("plain", DBObject(n=1))


def _fill_attribution_second(tx):
    tx.set_root_object("plain", DBObject(n=2))


def gen_attribution_database(manifest):
    """A space using the format-8 feature ``semantic_evolution`` (D75): a first commit without attribution
    (a format-4 segment, a DatabaseRoot with no ``attribution`` key), then a commit attributed with
    :data:`ATTRIBUTION`, whose Attribution record (alias 35) opens a format-8 segment; the root is version 8."""
    with _Deterministic(0x8000):
        entry = _write_space("attribution/space",
                             [_fill_attribution_first, (_fill_attribution_second, ATTRIBUTION)],
                             segments_expected=2)
    entry["attribution"] = {"version": 2, "fields": ATTRIBUTION}
    manifest["attribution_database"] = entry


def _fill_unknown_first(tx):
    tx.set_root_object("plain", DBObject(n=1, nothing=None))


def _fill_unknown_second(tx):
    tx.set_root_object("plain", DBObject(n=2, nothing=None))
    tx.set_root_object("held", DBObject(n=3, tax_id=UNKNOWN, score=NO_VALUE))


def gen_unknown_database(manifest):
    """A space using the value kinds ``@unknown`` and ``@novalue`` (format 8, feature ``semantic_evolution``;
    D83): a first commit of records without them (a format-4 segment, byte for byte as master writes it), then a
    commit whose record holding ``UNKNOWN`` and ``NO_VALUE`` opens a format-8 segment; the root is version 8, so
    a reader of format 7 refuses the space instead of reading either value as anything else."""
    with _Deterministic(0x8300):
        entry = _write_space("unknown/space", [_fill_unknown_first, _fill_unknown_second], segments_expected=2)
    manifest["unknown_database"] = entry


#: The statements vector (D74, D76): a list of statements over the catalog vector's model, three in force,
#: one replaced, one restored by the retraction of its replacement, one on a subtype's copy committed before
#: its parent's, and one retracted, whose ids do not sort in commit order.
STATEMENTS_MODEL = HERE / "statements_model.json"
#: The statement of the ``VALUE_OR_RECORD`` vector: its value is a ref to an Extension record at this
#: offset of :data:`PTR_SEGMENT` (the encoding a ``data_extension`` statement uses, spec section 4.1).
STATEMENT_RECORD_OID = bytes.fromhex("5eed0000000040008000000000009001")
STATEMENT_RECORD_EXTENSION_OFFSET = 26


def gen_statements(manifest):
    """``vectors/catalog/statements-canonical.msgpack``: the canonical form of the catalog vector's model
    composed with the statements of :data:`STATEMENTS_MODEL` in commit order (``(transaction, sequence)``,
    never the id order).  ``vectors/catalog/statement-record-value.msgpack``: the atom envelope of a
    ``proto_db.catalog.Statement`` (alias 36) whose ``value`` is a ref to a ``proto_db.catalog.Extension``
    record and which holds its commit's ``attribution`` (D95), written here directly (the kind ``data_extension`` that states one is not implemented yet)."""
    from proto_db.catalog.atoms import Statement
    from proto_db.catalog.model import canonical_form
    from proto_db.core.atom import AtomPointer, type_tag
    from proto_db.semantic.statements import compose_statements
    data = json.loads(STATEMENTS_MODEL.read_text())
    catalog = json.loads((HERE / data["catalog"]).read_text())
    entry = {"model": STATEMENTS_MODEL.name, "catalog": data["catalog"],
             "canonical": _write("catalog/statements-canonical.msgpack",
                                 canonical_form(compose_statements(catalog, data["statements"])))}
    extension = stub(AtomPointer(PTR_SEGMENT, STATEMENT_RECORD_EXTENSION_OFFSET), "proto_db.catalog.Extension")
    record = Statement(id="stmt#" + "7" * 32, kind="data_extension", subject="conformance.sales.Customer",
                       value=extension, status="proposed", reason="a loyalty tier without a code release",
                       transaction=7, sequence=0, attribution={"agent": "ann", "activity": "review"})
    payload = _pack({"t": type_tag(Statement.__type_name__), "oid": STATEMENT_RECORD_OID,
                     "s": codec.encode_state(record._state(), saved_pointer)})
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["record_value"] = {"file": _write("catalog/statement-record-value.msgpack", payload),
                             "tag": type_tag(Statement.__type_name__), "type": Statement.__type_name__,
                             "oid": STATEMENT_RECORD_OID.hex(),
                             "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["statements"] = entry


#: The migrations vector (D78): migration statements over the catalog vector's model (a rename accepted and later
#: moved to ``complete``, a change of type of a subtype's field with its conversion, a retirement), and conversion
#: cases: stored record states, each with the state the migrations of its type convert it to (``null``: none applies,
#: the record converts to itself).
MIGRATIONS_MODEL = HERE / "migrations_model.json"
#: The Migration record vector: its ``from`` and ``to`` are refs to Attribute records and its ``conversion`` a ref to
#: an Expression record, at these offsets of :data:`PTR_SEGMENT`.
MIGRATION_RECORD_OID = bytes.fromhex("5eed0000000040008000000000009002")
MIGRATION_RECORD_OFFSETS = {"from": 40, "to": 41, "conversion": 42}


def gen_migrations(manifest):
    """``vectors/catalog/migrations-canonical.msgpack``: the canonical form of the catalog vector's model composed with
    the migration statements of :data:`MIGRATIONS_MODEL` (D78; a rename renames and leaves an alias on the type and
    the subtype's copy, a change of type sets ``value_type``, a retirement sets ``retired``).
    ``vectors/catalog/migration-record.msgpack``: the atom envelope of a ``proto_db.catalog.Migration`` (alias 38,
    feature ``semantic_evolution``) whose ``from``, ``to`` and ``conversion`` are refs (field kind ``RECORD``)."""
    from proto_db.catalog.atoms import Migration
    from proto_db.catalog.model import canonical_form
    from proto_db.core.atom import AtomPointer, type_tag
    from proto_db.semantic.statements import compose_statements
    data = json.loads(MIGRATIONS_MODEL.read_text())
    catalog = json.loads((HERE / data["catalog"]).read_text())
    entry = {"model": MIGRATIONS_MODEL.name, "catalog": data["catalog"],
             "canonical": _write("catalog/migrations-canonical.msgpack",
                                 canonical_form(compose_statements(catalog, data["statements"])))}
    refs = {name: stub(AtomPointer(PTR_SEGMENT, offset),
                       "proto_db.catalog.Expression" if name == "conversion" else "proto_db.catalog.Attribute")
            for name, offset in MIGRATION_RECORD_OFFSETS.items()}
    record = Migration(op="change_type", state="backfilling", **refs)
    payload = _pack({"t": type_tag(Migration.__type_name__), "oid": MIGRATION_RECORD_OID,
                     "s": codec.encode_state(record._state(), saved_pointer)})
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["record"] = {"file": _write("catalog/migration-record.msgpack", payload),
                       "tag": type_tag(Migration.__type_name__), "type": Migration.__type_name__,
                       "oid": MIGRATION_RECORD_OID.hex(), "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["migrations"] = entry


#: The ``promote_note`` vector (D82, Task 19; added by Task 24): two ``promote_note`` migrations over the catalog vector's
#: model, one with a conversion, and conversion cases: stored record states, each with the entity's stored notes at the
#: record's version (``null``: the record is read with no identity, so no note is read) and the state the migrations
#: convert it to (``null``: none applies).
PROMOTE_NOTE_MODEL = HERE / "promote_note_model.json"


def gen_promote_note(manifest):
    """``vectors/catalog/promote-note-canonical.msgpack``: the canonical form of the catalog vector's model composed
    with the ``promote_note`` statements of :data:`PROMOTE_NOTE_MODEL` (format spec, "Migrations"; D82)."""
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.statements import compose_statements
    data = json.loads(PROMOTE_NOTE_MODEL.read_text())
    catalog = json.loads((HERE / data["catalog"]).read_text())
    manifest["promote_note"] = {
        "model": PROMOTE_NOTE_MODEL.name, "catalog": data["catalog"],
        "canonical": _write("catalog/promote-note-canonical.msgpack",
                            canonical_form(compose_statements(catalog, data["statements"])))}


#: The data extensions vector (D76, Task 18): ``data_extension`` statements over the catalog vector's model, with a
#: definition committed between two of them (layer 2 composes before it whatever the commit order); their ids do not
#: sort in commit order.
DATA_EXTENSIONS_MODEL = HERE / "data_extensions_model.json"


def gen_data_extensions(manifest):
    """``vectors/catalog/data-extensions-canonical.msgpack``: the canonical form of the catalog vector's model composed
    with the statements of :data:`DATA_EXTENSIONS_MODEL` (layer 2 of spec section 4.3: the data extensions folded by
    the module fold after the code modules, in commit order, before the other statements; format spec "Statements",
    "Data extensions")."""
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.statements import compose_statements
    data = json.loads(DATA_EXTENSIONS_MODEL.read_text())
    catalog = json.loads((HERE / data["catalog"]).read_text())
    manifest["data_extensions"] = {
        "model": DATA_EXTENSIONS_MODEL.name, "catalog": data["catalog"],
        "canonical": _write("catalog/data-extensions-canonical.msgpack",
                            canonical_form(compose_statements(catalog, data["statements"])))}


#: The ER and UML additions vector (D84, Task 20): Module items whose composition carries an abstract and complete
#: type, a disjointness stated at both types, a bounded end and a named enforced enumeration restated by a later module.
UML_MODEL = HERE / "uml_model.json"
#: The oid of the Enumeration record vector.
ENUMERATION_RECORD_OID = bytes.fromhex("5eed000000004000800000000000d084")


def gen_uml(manifest):
    """``vectors/catalog/uml-canonical.msgpack``: the canonical form of the composition of the Module items of
    :data:`UML_MODEL` (spec section 11; format spec "Generalization and enumerations").
    ``vectors/catalog/enumeration-record.msgpack``: the atom envelope of a ``proto_db.catalog.Enumeration`` (alias 39,
    feature ``semantic_evolution``)."""
    from proto_db.catalog.atoms import Enumeration
    from proto_db.catalog.model import canonical_form
    from proto_db.core.atom import type_tag
    from proto_db.semantic.compose import compose_modules
    data = json.loads(UML_MODEL.read_text())
    entry = {"model": UML_MODEL.name,
             "canonical": _write("catalog/uml-canonical.msgpack", canonical_form(compose_modules(data["modules"])))}
    record = Enumeration(name="conformance.uml.Priority", values=("low", "high"), enforced=True,
                         meaning="How soon a ticket is handled", provenance=("conformance.uml",))
    payload = _pack({"t": type_tag(Enumeration.__type_name__), "oid": ENUMERATION_RECORD_OID,
                     "s": codec.encode_state(record._state(), saved_pointer)})
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["record"] = {"file": _write("catalog/enumeration-record.msgpack", payload),
                       "tag": type_tag(Enumeration.__type_name__), "type": Enumeration.__type_name__,
                       "oid": ENUMERATION_RECORD_OID.hex(), "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["uml"] = entry


#: The relationship keys and lifecycles vector (D84, Task 21): Module items whose composition carries a keyed
#: relationship (its key added by a later module) and a field with a lifecycle restated identically by a later module.
KEYS_LIFECYCLES_MODEL = HERE / "keys_lifecycles_model.json"
#: The oid of the lifecycle Attribute record vector.
LIFECYCLE_RECORD_OID = bytes.fromhex("5eed000000004000800000000000d021")


def gen_keys_lifecycles(manifest):
    """``vectors/catalog/keys-lifecycles-canonical.msgpack``: the canonical form of the composition of the Module items
    of :data:`KEYS_LIFECYCLES_MODEL` (spec section 11; format spec "Generalization and enumerations").
    ``vectors/catalog/lifecycle-attribute-record.msgpack``: the atom envelope of a ``proto_db.catalog.Attribute`` that
    carries ``transitions`` (feature ``semantic_evolution`` beside ``catalog``)."""
    from proto_db.catalog.atoms import Attribute
    from proto_db.catalog.model import canonical_form
    from proto_db.core.atom import type_tag
    from proto_db.semantic.compose import compose_modules
    data = json.loads(KEYS_LIFECYCLES_MODEL.read_text())
    entry = {"model": KEYS_LIFECYCLES_MODEL.name,
             "canonical": _write("catalog/keys-lifecycles-canonical.msgpack",
                                 canonical_form(compose_modules(data["modules"])))}
    record = Attribute(name="state", kind="field", value_type="str", values=("free", "booked", "closed"),
                       transitions={"booked": ("free",), "free": ("booked", "closed")}, default="free")
    payload = _pack({"t": type_tag(Attribute.__type_name__), "oid": LIFECYCLE_RECORD_OID,
                     "s": codec.encode_state(record._state(), saved_pointer)})
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["record"] = {"file": _write("catalog/lifecycle-attribute-record.msgpack", payload),
                       "tag": type_tag(Attribute.__type_name__), "type": Attribute.__type_name__,
                       "oid": LIFECYCLE_RECORD_OID.hex(), "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["keys_lifecycles"] = entry


#: The oids of the catalog records of relationship identity (D108) and valid time (D109).
IDENTIFIED_RECORD_OID = bytes.fromhex("5eed000000004000800000000000d108")
VALIDITY_RECORD_OID = bytes.fromhex("5eed000000004000800000000000d109")
#: The offsets in :data:`PTR_SEGMENT` of the element records those two records reference (refs to Role and Attribute
#: records, decoded as stubs).
IDENTITY_VALIDITY_ELEMENT_OFFSETS = (40, 41, 42, 43)


def _catalog_record_entry(record, oid: bytes, rel: str) -> dict:
    """The manifest entry of the catalog record ``record`` written as the atom envelope ``rel`` with ``oid``: its tag,
    type, features and version, and its state described."""
    from proto_db.core.atom import type_tag
    payload_map = {"t": type_tag(record.__type_name__), "oid": oid,
                   "s": codec.encode_state(record._state(), saved_pointer)}
    payload = _pack(payload_map)
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    features = fmt.payload_features(payload_map)
    return {"file": _write(rel, payload), "tag": type_tag(record.__type_name__), "type": record.__type_name__,
            "oid": oid.hex(), "features": sorted(features), "version": fmt.atom_version(payload_map, features),
            "state": [[k, typed.describe(v)] for k, v in state.items()]}


def gen_identity_validity(manifest):
    """``vectors/catalog/identified-relationship-record.msgpack``: the atom envelope of a
    ``proto_db.catalog.Relationship`` that carries ``identified`` (D108: its atoms live in cells of their own).
    ``vectors/catalog/validity-entity-record.msgpack``: the atom envelope of a ``proto_db.catalog.Entity`` that carries
    ``validity`` (D109: its record period).  Both use ``semantic_evolution`` beside ``catalog``, so each record is
    version 8; their element references are refs to records of :data:`PTR_SEGMENT`."""
    from proto_db.catalog.atoms import Entity, Relationship
    from proto_db.core.atom import AtomPointer
    refs = [stub(AtomPointer(PTR_SEGMENT, offset), type_name) for offset, type_name in zip(
        IDENTITY_VALIDITY_ELEMENT_OFFSETS, ("proto_db.catalog.Role", "proto_db.catalog.Role",
                                            "proto_db.catalog.Attribute", "proto_db.catalog.Attribute"))]
    relationship = Relationship(type_name="conformance.sales.OrderLine", key=("order", "position"),
                                roles=tuple(refs[:2]), provenance=("conformance.catalog_sales",), key_enforced=True,
                                identified=True)
    entity = Entity(type_name="conformance.sales.PriceList", attributes=tuple(refs[2:]),
                    provenance=("conformance.catalog_sales",),
                    validity={"start": "valid_from", "end": "valid_to", "kind": "date"})
    manifest["identity_validity"] = {
        "identified_relationship": _catalog_record_entry(relationship, IDENTIFIED_RECORD_OID,
                                                         "catalog/identified-relationship-record.msgpack"),
        "validity_entity": _catalog_record_entry(entity, VALIDITY_RECORD_OID, "catalog/validity-entity-record.msgpack")}


#: The oid of the catalog record of a role bound by lineage (D111).
LINEAGE_RECORD_OID = bytes.fromhex("5eed000000004000800000000000d111")


def gen_lineage(manifest):
    """``vectors/catalog/lineage-role-record.msgpack``: the atom envelope of a ``proto_db.catalog.Role`` whose
    ``binding`` is ``lineage`` (D111: it follows the member of its target's lineage whose period holds at the date
    read).  It uses ``semantic_evolution`` beside ``catalog``, so the record is version 8."""
    from proto_db.catalog.atoms import Role
    role = Role(name="standing", target="conformance.sales.PriceAgreement", cardinality="one", participant=True,
                binding="lineage", provenance=("conformance.catalog_sales",))
    manifest["lineage"] = {"lineage_role": _catalog_record_entry(role, LINEAGE_RECORD_OID,
                                                                 "catalog/lineage-role-record.msgpack")}


#: The oid of the catalog record of a rule that declares a hint (agent-ready work), and the offset in
#: :data:`PTR_SEGMENT` of the Expression record its ``expression`` references.
CONSTRAINT_HINT_OID = bytes.fromhex("5eed000000004000800000000000a9e1")
CONSTRAINT_HINT_EXPRESSION_OFFSET = 26


def gen_constraint_hint(manifest):
    """``vectors/catalog/constraint-hint-record.msgpack``: the atom envelope of a ``proto_db.catalog.Constraint`` that
    carries ``hint`` (agent-ready work: how a caller recovers when the rule refuses).  It uses ``agent_ready`` beside
    ``catalog``, so the record is version 9; its ``expression`` is a ref to an Expression record of
    :data:`PTR_SEGMENT`."""
    from proto_db.catalog.atoms import Constraint
    from proto_db.core.atom import AtomPointer
    expression = stub(AtomPointer(PTR_SEGMENT, CONSTRAINT_HINT_EXPRESSION_OFFSET), "proto_db.catalog.Expression")
    record = Constraint(name="within_credit", scope="aggregate", expression=expression, enforced=True,
                        meaning="A customer cannot have open orders above its credit limit",
                        message="The order exceeds the credit limit of {customer} by {excess}",
                        hint="Lower the order, or ask for a higher credit limit",
                        provenance=("conformance.catalog_sales",))
    manifest["constraint_hint"] = {"constraint_hint": _catalog_record_entry(record, CONSTRAINT_HINT_OID,
                                                                            "catalog/constraint-hint-record.msgpack")}


#: The oids of the records of the scope and authentication vectors (agent-ready work, W1a and W5; D115, D117).
SCOPE_ENTITY_OID = bytes.fromhex("5eed000000004000800000000000d115")
AUTHENTICATED_ATTRIBUTION_OID = bytes.fromhex("5eed000000004000800000000000d117")
AUTHENTICATED_STATEMENT_OID = bytes.fromhex("5eed000000004000800000000001d117")


def gen_scopes(manifest):
    """``vectors/catalog/scope-entity-record.msgpack``: the atom envelope of a ``proto_db.catalog.Entity`` that carries
    ``scope`` (D115: the type is sliced by the role key ``company`` and the attribute key ``owner``, and its key is
    declared unique across slices).  ``vectors/catalog/authenticated-attribution-record.msgpack``: an
    ``Attribution`` that carries the authenticated fields ``principal``, ``answerable`` and ``credential`` beside the
    declared ``agent`` (D117).  ``vectors/catalog/authenticated-statement-record.msgpack``: a ``Statement`` that
    carries ``authenticated``.  Each uses ``agent_ready``, so each record is version 9."""
    from proto_db.catalog.atoms import Attribution, Entity, Statement
    entity = Entity(type_name="conformance.sales.Order", key=("company", "number"),
                    scope={"keys": {"company": "company", "owner": "owner"},
                           "unique_across_slices": ["company", "number"]},
                    provenance=("conformance.catalog_sales",))
    attribution = Attribution(agent="north-agent", activity="propose",
                              principal="proto.Principal#0000000000000000000000000000d117",
                              answerable="proto.Principal#0000000000000000000000000001d117",
                              credential="key-00000000d117")
    statement = Statement(id="stmt#" + "0" * 28 + "d117", kind="example", subject="conformance.sales.Order",
                          value={"en": "order 7"}, status="proposed", transaction=3, sequence=0,
                          attribution={"agent": "north-agent"},
                          authenticated={"principal": "proto.Principal#0000000000000000000000000000d117",
                                         "credential": "key-00000000d117"})
    manifest["scopes"] = {
        "scope_entity": _catalog_record_entry(entity, SCOPE_ENTITY_OID, "catalog/scope-entity-record.msgpack"),
        "authenticated_attribution": _catalog_record_entry(attribution, AUTHENTICATED_ATTRIBUTION_OID,
                                                           "catalog/authenticated-attribution-record.msgpack"),
        "authenticated_statement": _catalog_record_entry(statement, AUTHENTICATED_STATEMENT_OID,
                                                         "catalog/authenticated-statement-record.msgpack"),
    }


def gen_scope_ends(manifest):
    """The names of the bucket cells of the per-end scope index (agent-ready work, M9; D150), which are normative so
    that two writers keep one index: for each listed holder cell, end, dimension and key value (in its wire form), the
    name ``~scope-end#<holder>#<end>#<dimension>#<digest>`` and the MessagePack bytes the digest is the first 32
    hexadecimal digits of the SHA-256 of.  A key value that is a cell handle is filed by the handle; an absent value
    as nil.  No vector file: the buckets are ordinary cells holding a ``Set`` or a ``List``, existing value kinds."""
    import hashlib
    from proto_db.semantic.scopes import end_bucket_name
    from proto_db.values import MutableObject
    customer, product = "acme.sales.Customer#" + "0" * 28 + "d150", "acme.catalog.Product#" + "0" * 28 + "d150"
    cases = [(customer, "acme.sales.Customer.orders", "company", MutableObject("acme.core.Company#" + "1" * 32)),
             (customer, "acme.sales.Customer.orders", "owner", "bruno"),
             (customer, "acme.sales.Customer.orders", "owner", None),
             (product, "acme.catalog.Product.order_lines", "company", MutableObject("acme.core.Company#" + "2" * 32))]
    out = []
    for holder, end, dimension, value in cases:
        packed = msgpack.packb(codec.encode_value(value, lambda child: child), use_bin_type=True)
        name = end_bucket_name(holder, end, dimension, value)
        assert name.endswith(hashlib.sha256(packed).hexdigest()[:32])
        out.append({"holder": holder, "end": end, "dimension": dimension,
                    "value": {"cell": value.name} if isinstance(value, MutableObject) else value,
                    "packed": packed.hex(), "name": name})
    manifest["scope_ends"] = {"buckets": out}


#: The oid of the catalog record of an intent that states what an agent may do with it (agent-ready work, W4; D138).
INTENT_AGENT_OID = bytes.fromhex("5eed000000004000800000000000d138")


def gen_intent_agent(manifest):
    """``vectors/catalog/intent-agent-record.msgpack``: the atom envelope of a ``proto_db.catalog.Intent`` that
    carries ``agent`` (D138: ``propose``, an agent records a request that a person accepts).  It uses ``agent_ready``
    beside ``catalog``, so the record is version 9; an intent at the default, ``never``, omits the field and is the
    record of version 6 it was."""
    from proto_db.catalog.atoms import Intent
    record = Intent(name="cancel", meaning="Cancel the order", parameters=(("reason", "str"),), agent="propose",
                    provenance=("conformance.catalog_sales",))
    manifest["intent_agent"] = {"intent_agent": _catalog_record_entry(record, INTENT_AGENT_OID,
                                                                      "catalog/intent-agent-record.msgpack")}


#: The oid of the catalog record of an intent that runs with its definer's rights (agent-ready work, M7b; D149).
INTENT_RUNS_AS_OID = bytes.fromhex("5eed000000004000800000000000d149")


def gen_intent_runs_as(manifest):
    """``vectors/catalog/intent-runs-as-record.msgpack``: the atom envelope of a ``proto_db.catalog.Intent`` that
    carries ``runs_as`` (D149: ``definer``, its body reads every record when a principal applies it) and no ``agent``.
    It uses ``agent_ready`` beside ``catalog``, so the record is version 9; an intent at the default, ``caller``, omits
    the field and is the record of version 6 it was."""
    from proto_db.catalog.atoms import Intent
    record = Intent(name="flag_contested", meaning="Flag the order when another company sells to its customer",
                    runs_as="definer", provenance=("conformance.catalog_sales",))
    manifest["intent_runs_as"] = {"intent_runs_as": _catalog_record_entry(record, INTENT_RUNS_AS_OID,
                                                                          "catalog/intent-runs-as-record.msgpack")}


#: The commit report of the rules vector's second commit (D77): what ``__commitReport`` holds at version 2, each a
#: ``proto_db.catalog.ValidationReport`` (alias 37) of kind ``commit``.
RULES_REPORTS = [
    {"rule": "conformance.sales.Customer.limit_cap", "kind": "commit", "version": 2, "checked": 3, "conforming": 1,
     "exempted": 1, "violators": ["conformance.sales.Customer#" + "1" * 32, "conformance.sales.Customer#" + "2" * 32]},
    {"rule": "conformance.sales.Product.positive_price", "kind": "commit", "version": 2, "checked": 1,
     "conforming": 0, "exempted": 0, "violators": ["conformance.sales.Product#" + "3" * 32]},
]
#: The levelled Constraint of the rules vector: its ``expression`` is a ref to an Expression record at this offset
#: of :data:`PTR_SEGMENT`; it carries ``level``, so it uses ``semantic_evolution`` beside ``catalog`` (D77).
CONSTRAINT_LEVEL_OID = bytes.fromhex("5eed000000004000800000000000a001")
CONSTRAINT_LEVEL_EXPRESSION_OFFSET = 26


def _fill_rules_first(tx):
    tx.set_root_object("plain", DBObject(n=1))


def _fill_rules_second(tx):
    """The commit report of :data:`RULES_REPORTS`, written through the transaction's internal write set (the engine
    writes it from the rules it evaluates; applications cannot write a ``__`` root)."""
    from proto_db.catalog.atoms import COMMIT_REPORT_ROOT, WRITE_REPORTS_ROOT, ValidationReport
    tx.set_root_object("plain", DBObject(n=2))
    records = [ValidationReport(context=tx, **dict(report, violators=tuple(report["violators"])))
               for report in RULES_REPORTS]
    tx._writes[COMMIT_REPORT_ROOT] = List.from_iterable(records)
    # D99: the engine also keeps each under its rule in __semanticWriteReports, which the next commit does not drop.
    table = Dictionary(context=tx)
    for report, record in zip(RULES_REPORTS, records):
        table = table.set_at(report["rule"], record)
    tx._writes[WRITE_REPORTS_ROOT] = table


def _fill_rules_third(tx):
    """A commit without a commit report: it removes ``__commitReport`` from the version it produces and keeps
    ``__semanticWriteReports`` (D99)."""
    tx.set_root_object("plain", DBObject(n=3))


def gen_rules_database(manifest):
    """A space using the format-8 feature ``semantic_evolution`` for the rules of the evolving model (D77): a
    format-4 segment, then the format-8 segment the first ``ValidationReport`` record (alias 37) opened, holding the
    commit report of version 2 (``__commitReport``, a List of two reports, each also the entry of its rule in
    ``__semanticWriteReports``, D99); version 3, a commit without a report, has no ``__commitReport`` and the same
    ``__semanticWriteReports``.  ``vectors/catalog/constraint-level.msgpack`` is the atom envelope of a
    ``proto_db.catalog.Constraint`` that carries ``level``: its features are ``catalog`` and
    ``semantic_evolution``, so its record is version 8."""
    from proto_db.catalog.atoms import Constraint
    from proto_db.core.atom import AtomPointer, type_tag
    with _Deterministic(0xA000):
        entry = _write_space("rules/space", [_fill_rules_first, _fill_rules_second, _fill_rules_third],
                             segments_expected=2)
    entry["commit_report"] = {"version": 2, "reports": RULES_REPORTS, "dropped_at": 3}
    entry["write_reports"] = {"version": 2, "reports": {report["rule"]: report for report in RULES_REPORTS},
                              "kept_at": 3}
    expression = stub(AtomPointer(PTR_SEGMENT, CONSTRAINT_LEVEL_EXPRESSION_OFFSET), "proto_db.catalog.Expression")
    record = Constraint(name="limit_cap", scope="entity", expression=expression, enforced=False, level="warned",
                        meaning="A credit limit above 5000 needs a second approval")
    payload_map = {"t": type_tag(Constraint.__type_name__), "oid": CONSTRAINT_LEVEL_OID,
                   "s": codec.encode_state(record._state(), saved_pointer)}
    payload = _pack(payload_map)
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["constraint_level"] = {"file": _write("catalog/constraint-level.msgpack", payload),
                                 "tag": type_tag(Constraint.__type_name__), "type": Constraint.__type_name__,
                                 "oid": CONSTRAINT_LEVEL_OID.hex(),
                                 "features": sorted(fmt.payload_features(payload_map)),
                                 "version": fmt.atom_version(payload_map, fmt.payload_features(payload_map)),
                                 "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["rules_database"] = entry


#: The audit reports of the reports vector (D77): what ``__semanticReports`` holds at version 2 (a Dictionary from
#: the rule to its latest report), each a ``proto_db.catalog.ValidationReport`` (alias 37) of kind ``audit``, and the
#: report that version 3 stores in place of the first one (the next audit of that rule).
REPORTS_AUDITS = {
    "conformance.sales.Customer.limit_cap": {
        "rule": "conformance.sales.Customer.limit_cap", "kind": "audit", "version": 1, "checked": 3, "conforming": 2,
        "exempted": 0, "violators": ["conformance.sales.Customer#" + "1" * 32]},
    "conformance.sales.Product.positive_price": {
        "rule": "conformance.sales.Product.positive_price", "kind": "audit", "version": 1, "checked": 2,
        "conforming": 2, "exempted": 0, "violators": []},
}
REPORTS_REPLACED = {"conformance.sales.Customer.limit_cap": {
    "rule": "conformance.sales.Customer.limit_cap", "kind": "audit", "version": 2, "checked": 4, "conforming": 4,
    "exempted": 1, "violators": []}}
#: The Constraint of the examples vector: it states ``examples_conforming`` and ``examples_violating`` (maps from an
#: attribute name to a value), so it uses ``semantic_evolution`` beside ``catalog`` (D77).
CONSTRAINT_EXAMPLES_OID = bytes.fromhex("5eed000000004000800000000000a102")


def _reports_table(tx, reports: dict):
    from proto_db.catalog.atoms import ValidationReport
    table = Dictionary(context=tx)
    for rule, report in sorted(reports.items()):
        table = table.set_at(rule, ValidationReport(context=tx, **{**report, "violators": tuple(report["violators"])}
                                                    if report["violators"] else
                                                    {k: v for k, v in report.items() if k != "violators"}))
    return table


def _fill_reports_first(tx):
    tx.set_root_object("plain", DBObject(n=1))


def _fill_reports_second(tx):
    """The audit reports of :data:`REPORTS_AUDITS`, written through the transaction's internal write set (the engine
    writes them from an audit; applications cannot write a ``__`` root)."""
    from proto_db.catalog.atoms import REPORTS_ROOT
    tx.set_root_object("plain", DBObject(n=2))
    tx._writes[REPORTS_ROOT] = _reports_table(tx, REPORTS_AUDITS)


def _fill_reports_third(tx):
    """The next audit of ``limit_cap`` replaces its report; the other rule's stays."""
    from proto_db.catalog.atoms import REPORTS_ROOT
    tx.set_root_object("plain", DBObject(n=3))
    tx._writes[REPORTS_ROOT] = _reports_table(tx, {**REPORTS_AUDITS, **REPORTS_REPLACED})


def gen_reports_database(manifest):
    """A space holding the audit reports of the rules (D77): a format-4 segment, then the format-8 segment the first
    ``ValidationReport`` (alias 37) opened, holding ``__semanticReports`` at version 2 (a Dictionary of two reports)
    and its replacement at version 3.  ``vectors/catalog/constraint-examples.msgpack`` is the atom envelope of a
    ``proto_db.catalog.Constraint`` that carries ``examples_conforming`` and ``examples_violating``: its features are
    ``catalog`` and ``semantic_evolution``, so its record is version 8."""
    from proto_db.catalog.atoms import Constraint
    from proto_db.core.atom import AtomPointer, type_tag
    with _Deterministic(0xA100):
        entry = _write_space("reports/space", [_fill_reports_first, _fill_reports_second, _fill_reports_third],
                             segments_expected=2)
    entry["audit_reports"] = {"version": 2, "reports": REPORTS_AUDITS, "replaced_at": 3,
                              "replaced": {**REPORTS_AUDITS, **REPORTS_REPLACED}}
    expression = stub(AtomPointer(PTR_SEGMENT, CONSTRAINT_LEVEL_EXPRESSION_OFFSET), "proto_db.catalog.Expression")
    record = Constraint(name="positive_price", scope="entity", expression=expression, enforced=False,
                        level="audited", meaning="A product has a positive list price",
                        examples_conforming=({"list_price": Decimal("5")},),
                        examples_violating=({"list_price": Decimal("0")}, {"list_price": Decimal("-1")}))
    payload_map = {"t": type_tag(Constraint.__type_name__), "oid": CONSTRAINT_EXAMPLES_OID,
                   "s": codec.encode_state(record._state(), saved_pointer)}
    payload = _pack(payload_map)
    state = codec.decode_state(msgpack.unpackb(payload, raw=False)["s"], stub)
    entry["constraint_examples"] = {"file": _write("catalog/constraint-examples.msgpack", payload),
                                    "tag": type_tag(Constraint.__type_name__), "type": Constraint.__type_name__,
                                    "oid": CONSTRAINT_EXAMPLES_OID.hex(),
                                    "features": sorted(fmt.payload_features(payload_map)),
                                    "version": fmt.atom_version(payload_map, fmt.payload_features(payload_map)),
                                    "state": [[k, typed.describe(v)] for k, v in state.items()]}
    manifest["reports_database"] = entry


def _expression_cases() -> list:
    """``(id, ast, element, extra)`` of the expression vectors; ``extra`` may hold ``cells`` (cell name ->
    record, what identity handles designate) and ``defaults`` (attribute -> the catalogued default of
    the element's type)."""
    def attr(*names):
        return ["attr", *names]

    def const(value):
        return ["const", value]

    record = DBObject(i=7, j=2, d=Decimal("1.50"), s="open", flag=True, off=False, nil=None, f=1.5)
    lines = [DBObject(quantity=2, price=Decimal("2.50"), state="open"),
             DBObject(quantity=1, price=Decimal("4"), state="cancelled"),
             DBObject(price=Decimal("1.25"), state="open")]
    order = DBObject(state="open", lines=List.from_iterable(lines))
    customer = DBObject(name="ACME", orders=List.from_iterable([
        order, DBObject(state="open", lines=List.from_iterable([DBObject(quantity=5, price=Decimal("1"))])),
        DBObject(state="open")]))
    product_cell = "conformance.sales.Product#" + "fedcba9876543210" * 2
    order_cell = "conformance.sales.Order#" + "0123456789abcdef" * 2
    product = DBObject(sku="p1", price=Decimal("10.50"))
    handled_line = DBObject(quantity=2, product=MutableObject(product_cell))
    handled_order = DBObject(state="open", lines=List.from_iterable([handled_line]))
    handled_customer = DBObject(name="ACME", orders=List.from_iterable([MutableObject(order_cell)]))
    with_handles = {"cells": {product_cell: product, order_cell: handled_order}}
    big = Decimal("12345678901234567890.123456789012345678901")
    # D83: a record holding UNKNOWN and NO_VALUE, and members whose term is one of them.
    absences = DBObject(i=7, u=UNKNOWN, n=NO_VALUE)
    scored = DBObject(lines=List.from_iterable([DBObject(score=3), DBObject(score=UNKNOWN),
                                                DBObject(score=NO_VALUE), DBObject(score=4)]))
    tens = DBObject(lines=List.from_iterable([DBObject(v=Decimal("1E+1")), DBObject(v=Decimal("2E+1"))]))
    # A record's identity is its oid, which a description does not carry: the vectors repeat handles
    # (identified by their cell name), and the unit tests repeat records.
    repeated = DBObject(lines=List.from_iterable([DBObject(quantity=4), MutableObject(product_cell),
                                                  MutableObject("conformance.sales.Product#" + "0" * 32),
                                                  MutableObject(product_cell)]))
    entity = MutableObject(product_cell)
    bound = DBObject(lines=List.from_iterable([{"entity": entity, "version": DBObject(sku="p1", price=Decimal("10.00"))},
                                               {"entity": entity, "version": DBObject(sku="p1", price=Decimal("10.50"))}]))
    # A many end with a maintained key (R262) holds entry records {member, key}: a hop takes the member.
    entries = DBObject(lines=List.from_iterable([DBObject(member=DBObject(quantity=2), key=7),
                                                 DBObject(member=MutableObject(product_cell)),
                                                 DBObject(member=DBObject(quantity=3), key=5)]))
    from proto_db.semantic.expressions import MAX_EXPRESSION_DEPTH

    def nested_not(depth):
        tree = attr("flag")
        for _ in range(depth - 1):
            tree = ["not", tree]
        return tree

    single_list = DBObject(lines=List.from_iterable([DBObject(tags=[1, 2])]))
    single_nan = DBObject(lines=List.from_iterable([DBObject(score=Decimal("NaN"))]))
    amount = ["*", attr("quantity"), attr("price")]
    via_lines = ["via", ["self"], "orders", "lines"]
    return [
        ("const", const(5), record, {}),
        ("attr", attr("s"), record, {}),
        ("attr-absent-is-missing", attr("credit_limit"), record, {}),
        ("attr-absent-reads-the-default", attr("credit_limit"), record, {"defaults": {"credit_limit": Decimal("100")}}),
        ("attr-stored-wins-over-the-default", attr("s"), record, {"defaults": {"s": "closed"}}),
        ("attr-stored-nil-is-a-value", attr("nil"), record, {"defaults": {"nil": 3}}),
        ("attr-path-through-a-handle", attr("product", "price"), handled_line, with_handles),
        ("attr-path-absent-step", attr("product", "price"), record, {}),
        ("plus-int", ["+", attr("i"), attr("j")], record, {}),
        ("minus-int", ["-", attr("j"), attr("i")], record, {}),
        ("times-int", ["*", attr("i"), attr("j")], record, {}),
        ("plus-int-decimal", ["+", attr("i"), attr("d")], record, {}),
        ("times-decimal-int", ["*", attr("d"), attr("i")], record, {}),
        ("minus-decimal-decimal", ["-", const(Decimal("0.3")), const(Decimal("0.10"))], record, {}),
        ("decimal-arithmetic-is-exact", ["*", const(big), const(big)], record, {}),
        ("plus-exponent-is-the-smaller", ["+", const(Decimal("1E+1")), const(Decimal("1E+2"))], record, {}),
        ("plus-int-has-exponent-0", ["+", const(Decimal("1E+1")), const(2)], record, {}),
        ("times-exponent-is-the-sum", ["*", const(Decimal("1E+1")), const(Decimal("1E+1"))], record, {}),
        ("minus-to-zero-keeps-the-exponent", ["-", const(Decimal("0.10")), const(Decimal("0.10"))], record, {}),
        ("missing-and-wrong-kind-refused", ["+", attr("absent"), const("x")], record, {}),
        ("non-finite-decimal-refused", ["+", const(Decimal("Infinity")), const(1)], record, {}),
        ("plus-missing", ["+", attr("absent"), attr("i")], record, {}),
        ("times-decimal-missing", ["*", attr("d"), attr("absent")], record, {}),
        ("eq", ["==", attr("s"), const("open")], record, {}),
        ("eq-int-decimal", ["==", attr("i"), const(Decimal("7.0"))], record, {}),
        ("eq-bool-int", ["==", attr("flag"), const(1)], record, {}),
        ("eq-nil", ["==", attr("nil"), const(None)], record, {}),
        ("ne", ["!=", attr("s"), const("closed")], record, {}),
        ("lt", ["<", attr("j"), attr("i")], record, {}),
        ("le", ["<=", attr("d"), const(Decimal("1.5"))], record, {}),
        ("gt", [">", attr("j"), attr("i")], record, {}),
        ("ge", [">=", attr("i"), const(8)], record, {}),
        ("lt-across-type-ranks", ["<", attr("s"), const(10)], record, {}),
        ("eq-missing", ["==", attr("absent"), const(1)], record, {}),
        ("ne-missing", ["!=", attr("absent"), const(1)], record, {}),
        ("lt-missing", ["<", const(1), attr("absent")], record, {}),
        ("and", ["and", attr("flag"), ["<", attr("j"), attr("i")]], record, {}),
        ("or", ["or", attr("off"), ["==", attr("i"), const(8)]], record, {}),
        ("not", ["not", attr("off")], record, {}),
        ("and-missing-is-false", ["and", const(True), attr("absent")], record, {}),
        ("or-missing-is-false", ["or", attr("absent"), attr("off")], record, {}),
        ("not-missing-is-true", ["not", attr("absent")], record, {}),
        ("and-stops-at-the-first-false", ["and", attr("off"), attr("i")], record, {}),
        ("or-stops-at-the-first-true", ["or", attr("flag"), attr("i")], record, {}),
        ("and-non-boolean-refused", ["and", attr("flag"), attr("i")], record, {}),
        ("not-non-boolean-refused", ["not", attr("s")], record, {}),
        ("sum", ["sum", "lines", attr("quantity")], order, {}),
        ("sum-of-products", ["sum", "lines", amount], order, {}),
        ("sum-of-nothing-is-int-0", ["sum", "lines", amount], customer, {}),
        ("sum-where", ["sum", "lines", amount, ["==", attr("state"), const("open")]], order, {}),
        ("count", ["count", "lines"], order, {}),
        ("count-where", ["count", "lines", ["!=", attr("state"), const("cancelled")]], order, {}),
        ("count-of-nothing-is-int-0", ["count", "lines"], record, {}),
        ("sum-folds-from-int-0", ["sum", "lines", attr("v")], tens, {}),
        ("where-missing-is-not-a-member", ["count", "lines", attr("absent")], order, {}),
        ("sum-term-wrong-kind-refused", ["sum", "lines", attr("state")], order, {}),
        ("where-non-boolean-refused", ["count", "lines", attr("quantity")], order, {}),
        ("via-a-member-reached-twice-counts-once", ["via", ["self"], "lines"], repeated, with_handles),
        ("via-version-bound-members", ["via", ["self"], "lines"], bound, {}),
        ("via-over-a-non-role-refused", ["count", "name"], customer, {}),
        ("via-entry-records-stand-for-their-members", ["via", ["self"], "lines"], entries, with_handles),
        ("sum-over-entry-records", ["sum", "lines", attr("quantity")], entries, with_handles),
        ("via-two-hops", via_lines, customer, {}),
        ("sum-over-via-two-hops", ["sum", via_lines, amount], customer, {}),
        ("via-three-hops-through-handles", ["via", ["self"], "orders", "lines", "product"], handled_customer,
         with_handles),
        ("plus-float-refused", ["+", attr("f"), const(1)], record, {}),
        ("times-float-refused", ["*", attr("d"), const(0.5)], record, {}),
        ("plus-bool-refused", ["+", attr("flag"), const(1)], record, {}),
        ("plus-str-refused", ["+", attr("s"), const("x")], record, {}),
        ("plus-nil-refused", ["+", attr("nil"), const(1)], record, {}),
        ("division-int-by-int", ["/", attr("i"), const(2)], record, {}),
        ("division-exact-quotient", ["/", const(Decimal("1")), const(Decimal("8"))], record, {}),
        ("division-rounds-to-28-digits-half-even", ["/", const(29), const(3)], record, {}),
        ("division-by-zero-refused", ["/", attr("i"), const(0)], record, {}),
        ("division-by-decimal-zero-refused", ["/", attr("i"), const(Decimal("0.00"))], record, {}),
        ("division-missing", ["/", attr("absent"), attr("i")], record, {}),
        ("division-float-refused", ["/", attr("f"), const(1)], record, {}),
        ("in-found-by-value-equality", ["in", const(1), const([Decimal("1.0"), 2])], record, {}),
        ("in-not-found", ["in", attr("s"), const(["closed", "done"])], record, {}),
        ("in-missing-is-in-nothing", ["in", attr("absent"), const([1])], record, {}),
        ("in-non-list-refused", ["in", const(1), const(1)], record, {}),
        ("is-missing-of-an-absent-attribute", ["is_missing", attr("absent")], record, {}),
        ("is-missing-of-a-nil-is-false", ["is_missing", attr("nil")], record, {}),
        ("min", ["min", "lines", attr("quantity")], order, {}),
        ("max", ["max", "lines", attr("quantity")], order, {}),
        ("avg", ["avg", "lines", attr("quantity")], order, {}),
        ("avg-decimal-quotient", ["avg", "lines", amount], order, {}),
        ("max-where", ["max", "lines", amount, ["==", attr("state"), const("open")]], order, {}),
        ("min-of-nothing-is-missing", ["min", "lines", amount], customer, {}),
        ("avg-of-nothing-is-missing", ["avg", "lines", attr("absent")], order, {}),
        ("min-single-list-term-refused", ["min", "lines", attr("tags")], single_list, {}),
        ("max-single-nan-term-refused", ["max", "lines", attr("score")], single_nan, {}),
        ("avg-term-wrong-kind-refused", ["avg", "lines", attr("state")], order, {}),
        ("root-outside-a-query-refused", ["count", ["via", ["root", "orders"], "lines"]], record, {}),
        ("cell-outside-a-query-refused", ["count", ["via", ["cell", order_cell], "lines"]], record, {}),
        ("depth-at-the-limit", nested_not(MAX_EXPRESSION_DEPTH), record, {}),
        ("depth-past-the-limit-refused", nested_not(MAX_EXPRESSION_DEPTH + 1), record, {}),
        ("is-unknown", ["is_unknown", attr("u")], absences, {}),
        ("is-unknown-of-a-missing-is-false", ["is_unknown", attr("absent")], absences, {}),
        ("has-no-value", ["has_no_value", attr("n")], absences, {}),
        ("has-no-value-of-unknown-is-false", ["has_no_value", attr("u")], absences, {}),
        ("is-missing-of-unknown-is-false", ["is_missing", attr("u")], absences, {}),
        ("eq-unknown-is-false", ["==", attr("u"), attr("u")], absences, {}),
        ("ne-unknown-is-false", ["!=", attr("u"), const(1)], absences, {}),
        ("lt-no-value-is-false", ["<", attr("n"), const(1)], absences, {}),
        ("not-of-a-comparison-with-unknown-is-true", ["not", [">", attr("u"), const(1)]], absences, {}),
        ("and-unknown-is-false", ["and", const(True), attr("u")], absences, {}),
        ("in-unknown-is-in-nothing", ["in", attr("u"), const([1])], absences, {}),
        ("plus-unknown", ["+", attr("u"), attr("i")], absences, {}),
        ("plus-no-value", ["+", attr("i"), attr("n")], absences, {}),
        ("unknown-wins-over-no-value", ["*", attr("n"), attr("u")], absences, {}),
        ("no-value-wins-over-missing", ["+", attr("n"), attr("absent")], absences, {}),
        ("division-of-unknown-by-zero", ["/", attr("u"), const(0)], absences, {}),
        ("plus-unknown-wrong-kind-refused", ["+", attr("u"), const("x")], absences, {}),
        ("sum-skips-unknown-and-no-value", ["sum", "lines", attr("score")], scored, {}),
        ("max-skips-unknown-and-no-value", ["max", "lines", attr("score")], scored, {}),
        ("count-counts-unknown-members", ["count", "lines"], scored, {}),
        ("unknown-operator-refused", ["concat", attr("s"), const("x")], record, {}),
        ("reserved-operator-not-supported", ["exists", attr("s")], record, {}),
    ]


def _vector_reader(element, cells: dict, defaults: dict):
    """The reader of an expression vector: its ``cells``, and the ``defaults`` of its element's type."""
    from proto_db.semantic.expressions import Reader

    class VectorReader(Reader):
        def cell(self, name):
            return cells.get(name)

        def default(self, record, name):
            return defaults.get(name, MISSING) if record is element else MISSING

    return VectorReader()


def evaluate_vector(ast, element, cells: dict, defaults: dict):
    """What an expression vector expects: ``check_ast`` (outside a query), then ``evaluate`` on its element
    with its reader; the result's description, or ``{"error": ...}``."""
    from proto_db.errors import ProtoNotSupportedError
    from proto_db.semantic.expressions import check_ast, evaluate
    try:
        check_ast(ast)
        return notation.describe_object(evaluate(ast, element, reader=_vector_reader(element, cells, defaults)))
    except ProtoNotSupportedError:
        return {"error": "not_supported"}
    except ProtoValidationError:
        return {"error": "validation"}


def gen_expressions(manifest):
    """The evaluation vectors of the expression language (spec section 7; format spec, "The expression
    language"): each tree, the element it is evaluated on, and the expected value or error."""
    out = []
    for name, ast, element, extra in _expression_cases():
        cells, defaults = extra.get("cells", {}), extra.get("defaults", {})
        entry = {"id": name, "ast": typed.describe_ast(ast), "element": notation.describe_object(element)}
        if cells:
            entry["cells"] = [[cell, notation.describe_object(value)] for cell, value in sorted(cells.items())]
        if defaults:
            entry["defaults"] = [[attribute, notation.describe(value)] for attribute, value in sorted(defaults.items())]
        entry["expected"] = evaluate_vector(ast, element, cells, defaults)
        out.append(entry)
    manifest["expressions"] = out


def gen_legacy_database(manifest):
    """A format-3 space: format-3 segment and root, a DatabaseRoot without ``origin``, a
    key-group and a vector index without ``member_tokens`` (plain KeyNode trees, format-3
    tokens of every kind), zone datetimes in the wall-clock form, maps with the key forms format
    3 allowed (zone datetimes, NaNs twice), and an application record and reference spelled by
    an alias."""
    from proto_db.core import atom as atom_module
    from proto_db.transactions import DatabaseRoot
    real_tag = atom_module.type_tag

    def alias_tag(name):
        return real_tag("conformance.LegacyInvoice" if name == Invoice.__type_name__ else name)

    def wall_clock(value):
        return [value.year, value.month, value.day, value.hour, value.minute, value.second, value.microsecond,
                value.fold, ["zone", value.tzinfo.key]]
    real_init = DatabaseRoot.__init__

    def no_origin(self, *args, origin=None, **kwargs):
        real_init(self, *args, origin=None, **kwargs)
    import proto_db.values as values_module

    def any_keys(keys, zone_forms=None):
        """Format 3 had no map-key rule: Python's dict decided."""
    patches = [mock.patch.object(atom_module, "type_tag", alias_tag), mock.patch.object(codec, "type_tag", alias_tag),
               mock.patch.object(codec, "_instant_fields", wall_clock),
               mock.patch.object(codec, "check_map_keys", any_keys),
               mock.patch.object(values_module, "check_map_keys", any_keys),
               mock.patch.object(DatabaseRoot, "__init__", no_origin)]
    patches.append(mock.patch.object(fmt, "WRITE_FORMAT_VERSION", 3))   # read at call time by every writer
    # Format 3 wrote a format-3 root: the root floor of format 7 (R63) is read at call time too.
    patches.append(mock.patch.object(fmt, "ROOT_WRITE_VERSION", 3))
    with _Deterministic(0x3000):
        for p in patches:
            p.start()
        try:
            with _format3_subclass_encoding():
                entry = _write_space("legacy", [_fill_legacy, _fill_misfiled])
        finally:
            for p in reversed(patches):
                p.stop()
        # Read by this revision, unpatched: the records' decoded states and the contents.
        entry["records"] = _records(VECTORS / "legacy" / entry["segment"])
        entry["contents"] = _contents(VECTORS / "legacy")
    entry["misfiled"] = {"roots": MISFILED_ROOTS, "keys": MISFILED_KEYS + ["LegacyColor.RED"],
                         "note": "format 3 wrote LegacyColor.RED (a (str, Enum)) as 'LegacyColor.RED' but "
                                 "filed it as 'red': validate() raises ProtoMisfiledError, rebuilt() repairs"}
    manifest["legacy_database"] = entry


def _contents(target: Path) -> dict:
    """What a reader must find in the database vector (checked through the public API)."""
    work = VECTORS.parent / ".contents-work"
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(target, work)
    try:
        space = ObjectSpace(FileStorage(str(work), create=True))
        try:
            db = space.open_database("db")
            return db.run(lambda tx: describe_database(tx))
        finally:
            space.close()
    finally:
        shutil.rmtree(work, ignore_errors=True)


def describe_database(tx) -> dict:
    """A language-neutral description of a vector database's content (also used by the test and
    printed by ``python -m proto_db.tools.verify``), plus the vector index's list assignment."""
    out = notation.describe_database(tx)
    if "ivf" in tx.root_names():
        index = tx.get_root_object("ivf").get_index("ivf")
        out["ivf"] = {"centroids": [[typed.describe(x) for x in c] for c in index.centroids],
                      "trained_size": index.trained_size,
                      "lists": [[key[0], [typed.describe(x) for x in vector]]
                                for key, (_, _, vector) in avl.key_iter(index.store)]}
    return out


# -- framing -------------------------------------------------------------------------------

def gen_framing(manifest):
    atom = _pack({"t": 19, "oid": uuid.UUID("00112233445566778899aabbccddeeff").bytes, "s": {"a": 1}})
    blob = b"opaque bytes"
    root = fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, PTR_SEGMENT, 26, 7)
    root_v2 = msgpack.packb({"version": 2, "segment": PTR_SEGMENT.bytes, "offset": 26, "epoch": 7},
                            use_bin_type=True)
    root_v3 = msgpack.packb({"version": 3, "segment": PTR_SEGMENT.bytes, "offset": 26, "epoch": 7},
                            use_bin_type=True)
    import zlib
    manifest["framing"] = {
        "segment_header": {"file": _write("framing/segment-header.bin", fmt.encode_segment_header(PTR_SEGMENT)),
                           "segment": PTR_SEGMENT.hex, "version": fmt.WRITE_FORMAT_VERSION},
        "segment_header_v3": {"file": _write("framing/segment-header-v3.bin", fmt.SEGMENT_MAGIC
                                             + (3).to_bytes(2, "little") + PTR_SEGMENT.bytes),
                              "segment": PTR_SEGMENT.hex, "version": 3, "note": "format 3: still read"},
        "segment_header_v2": {"file": _write("framing/segment-header-v2.bin", fmt.SEGMENT_MAGIC
                                             + (2).to_bytes(2, "little") + PTR_SEGMENT.bytes),
                              "segment": PTR_SEGMENT.hex, "version": 2, "note": "format 2: still read"},
        "atom_record": {"file": _write("framing/atom.record", fmt.encode_record(fmt.RecordKind.ATOM, atom)),
                        "kind": 1, "payload": typed.describe_raw(msgpack.unpackb(atom, raw=False))},
        "blob_record": {"file": _write("framing/blob.record", fmt.encode_record(fmt.RecordKind.BLOB, blob)),
                        "kind": 2, "payload_hex": blob.hex()},
        "root": {"file": _write("framing/space.root", fmt.encode_root(root)),
                 "fields": {"version": fmt.WRITE_FORMAT_VERSION, "segment": PTR_SEGMENT.hex, "offset": 26, "epoch": 7}},
        "root_v2": {"file": _write("framing/space-v2.root", zlib.crc32(root_v2).to_bytes(4, "little") + root_v2),
                    "fields": {"version": 2, "segment": PTR_SEGMENT.hex, "offset": 26, "epoch": 7},
                    "note": "a format-2 root record is read as a current one"},
        "root_v3": {"file": _write("framing/space-v3.root", zlib.crc32(root_v3).to_bytes(4, "little") + root_v3),
                    "fields": {"version": 3, "segment": PTR_SEGMENT.hex, "offset": 26, "epoch": 7},
                    "note": "a format-3 root record is read as a current one"},
        "cloud_root": {"file": _write("framing/cloud-space.root", cloud._encode_root_object(
                           root, [(PTR_SEGMENT, 10, 6), (PTR_SEGMENT, 0, 5)])),
                       "fields": {"version": fmt.WRITE_FORMAT_VERSION, "segment": PTR_SEGMENT.hex, "offset": 26, "epoch": 7},
                       "recent": [[PTR_SEGMENT.hex, 10, 6], [PTR_SEGMENT.hex, 0, 5]]},
        "tiered_root": {"file": _write("framing/tiered-space.root", tiered._encode_root_object(root, 9)),
                        "fields": {"version": fmt.WRITE_FORMAT_VERSION, "segment": PTR_SEGMENT.hex, "offset": 26, "epoch": 7},
                        "term": 9},
    }


# -- logs and the cluster ------------------------------------------------------------------

def _cluster_commit(directory: Path):
    """Records of one cluster commit: a SpaceRoot stamped with its lease term and epoch, built on
    the database vector's root (its ``cluster_previous``), in a segment of its own."""
    db_dir = VECTORS / "database"
    base = fmt.decode_root((db_dir / "space.root").read_bytes())
    # The plain log and message vectors show roots of the base version (no versioned entry, the
    # four-element wire root); the database vector's root is format 7 (R63), and the versioned
    # forms have vectors of their own (roots_log_v5).
    base = fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, base.segment, base.offset, base.epoch)
    shutil.rmtree(directory, ignore_errors=True)
    shutil.copytree(db_dir, directory)
    with _Deterministic(0x2000):
        storage = FileStorage(str(directory), create=True)
        try:
            ctx = DirectContext(storage)
            previous = ctx.load(base.pointer, SpaceRoot.__type_name__)
            root = SpaceRoot(databases=previous.databases, cluster=_ClusterStamp(7, base.epoch + 1),
                             previous=previous)
            ptr = ctx.save(root)
            storage.flush()
        finally:
            storage.close()
    seg = directory / (ptr.segment.hex + ".seg")
    data = seg.read_bytes()
    records = []
    pos = fmt.SEGMENT_HEADER_SIZE
    while pos < len(data):
        size = fmt.record_size(data[pos:pos + fmt.RECORD_HEADER_SIZE])
        records.append([ptr.segment.bytes, pos, data[pos:pos + size]])
        pos += size
    return base, fmt.RootRecord(fmt.WRITE_FORMAT_VERSION, ptr.segment, ptr.offset, base.epoch + 1), records, data


def gen_cluster(manifest):
    work = VECTORS.parent / ".cluster-work"
    try:
        base, root, records, segment = _cluster_commit(work)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    seg_uuid = root.segment
    seg_file = _write(f"cluster/{seg_uuid.hex}.seg", segment)
    ranges = protocol.record_ranges(records)
    def root_desc(r):
        return None if r is None else {"segment": r.segment.hex, "offset": r.offset, "epoch": r.epoch}

    def items(recs):
        return [[raw.hex(), offset, len(data)] for raw, offset, data in recs]

    def ranges_desc(rs):
        return [[sg.hex, a, b] for sg, a, b in rs]
    entries = [
        ("rejoined", rootlog._payload(4, 0, None), {"kind": 4, "label": 0, "root": None}),
        ("promise", rootlog._payload(3, 7, None), {"kind": 3, "label": 7, "root": None}),
        ("accepted-records", rootlog.encode_records_entry(7, root, 1, (0, base), records),
         {"kind": 5, "label": 7, "root": root_desc(root), "seq": 1, "pred": [0, root_desc(base)],
          "records": items(records)}),
        ("committed", rootlog._payload(2, 7, root), {"kind": 2, "label": 7, "root": root_desc(root)}),
        ("accepted", rootlog._payload(1, 7, root), {"kind": 1, "label": 7, "root": root_desc(root)}),
        ("replica-accepted", rootlog.encode_replica_entry(7, root, 2, (7, root), [], ranges, accepted=True),
         {"kind": 6, "flags": 1, "label": 7, "root": root_desc(root), "seq": 2, "pred": [7, root_desc(root)],
          "ranges": ranges_desc(ranges), "records": []}),
        ("replica-stored", rootlog.encode_replica_entry(7, root, 3, (7, root), records, ranges, accepted=False),
         {"kind": 6, "flags": 0, "label": 7, "root": root_desc(root), "seq": 3, "pred": [7, root_desc(root)],
          "ranges": ranges_desc(ranges), "records": items(records)}),
    ]
    log = logfile.encode_header(rootlog.LOG_KIND) + b"".join(logfile.encode_frame(p) for _, p, _ in entries)
    last = logfile.encode_frame(entries[-1][1])
    torn = log[:-(len(last) // 2)]
    ranges_payload = tiered.TieredStorage._ranges_payload((root.segment, root.offset), (7, root.epoch), ranges)
    ranges_log = logfile.encode_header(tiered.RANGES_KIND) + logfile.encode_frame(ranges_payload)
    segs_log = logfile.encode_header(tiered.MANIFEST_KIND) + logfile.encode_frame(seg_uuid.bytes)
    # A root of storage format 5 (a space holding format-5 data): versioned entries (kind 7) in a
    # log of format 3; a reader of log format 2 refuses it at the header, of entry kinds 1-6 at
    # the entry.  The version is 5 as written (a later format must not rewrite this log vector).
    v5 = 5
    root_v5 = fmt.RootRecord(v5, root.segment, root.offset, root.epoch)
    v5_entries = [
        ("accepted-v5", rootlog._payload(1, 7, root_v5),
         {"kind": 1, "label": 7, "root": root_desc(root), "version": v5}),
        ("committed-v5", rootlog._payload(2, 7, root_v5),
         {"kind": 2, "label": 7, "root": root_desc(root), "version": v5}),
    ]
    log_v5 = logfile.log_contents(rootlog.LOG_KIND, [p for _, p, _ in v5_entries], rootlog.VERSIONED_LOG_VERSION)

    manifest["cluster"] = {
        "segment": {"file": seg_file, "records": _records(VECTORS / seg_file)},
        "roots_log": {
            "file": _write("cluster/roots.log", log), "kind": "ROOT",
            "entries": [{"name": n, "size": len(p), "fields": f} for n, p, f in entries],
            "base": root_desc(base), "root": root_desc(root), "label": 7,
            "loaded": {"accepted": [7, root_desc(root)], "committed": [7, root_desc(root)], "promised": 7,
                       "top": 7, "empty": False},
        },
        "roots_log_v5": {
            "file": _write("cluster/roots-v5.log", log_v5), "kind": "ROOT",
            "log_version": rootlog.VERSIONED_LOG_VERSION, "entry_kind": rootlog.VERSIONED_KIND,
            "entries": [{"name": n, "size": len(p), "fields": f} for n, p, f in v5_entries],
            "loaded": {"accepted": [7, root_desc(root)], "committed": [7, root_desc(root)],
                       "version": v5},
        },
        "roots_log_torn": {
            "file": _write("cluster/roots-torn.log", torn), "kind": "ROOT", "valid_end": len(log) - len(last),
            "entries": len(entries) - 1,
            "note": "the last frame cut in its middle: a torn tail, dropped; every earlier entry is read "
                    "(compare invalid/log-mid-corruption: damaged bytes followed by a valid frame)"},
        "ranges_log": {"file": _write("cluster/ranges.log", ranges_log), "kind": "RANG",
                       "entries": [{"root": root_desc(root), "label": 7,
                                    "ranges": [[s.hex, a, b] for s, a, b in ranges]}]},
        "segments_log": {"file": _write("cluster/segments.log", segs_log), "kind": "SEGS",
                         "entries": [seg_uuid.hex]},
        "messages": _messages(root, base, records, ranges),
    }


def _messages(root, base, records, ranges) -> list:
    wire = protocol.encode_root(root, known=True, term=7)
    wire_base = protocol.encode_root(base, known=True, term=0)
    rng = protocol.encode_ranges(ranges)
    seg = root.segment.bytes
    msgs = [
        ("request", dict(term=7, rid=1, inc=41, vs=3)),
        ("grant", dict(term=7, rid=1, inc=41, root=wire_base, committed=wire_base, certain=True)),
        ("reject", dict(term=7, rid=1, inc=41, root=wire_base, certain=True, reason="promised", highest=9,
                        remaining=0.25)),
        ("release", dict(term=7, inc=41, root=wire, committed=wire, certain=True, held=True, next="n2", more=False)),
        ("want", dict()),
        ("records", dict(term=7, rid=2, inc=41, index=0, records=records[:1])),
        ("replicate", dict(term=7, rid=2, inc=41, root=wire, committed=wire_base, records=records[1:], chunks=1,
                           base=None, base_ranges=None, seq=1, pred=wire_base, vs=3, copies=["n1"], ranges=rng)),
        ("store", dict(term=7, rid=3, inc=41, root=wire, records=records, chunks=0, ranges=rng, copies=["n1"], vs=3)),
        ("propose", dict(term=7, seq=1, inc=41, root=wire, pred=wire_base)),
        ("renew", dict(term=7, rid=4, inc=41, vs=3)),
        ("permit_req", dict(term=7, rid=5, inc=42)),
        ("permit", dict(term=7, rid=5, seq=2, inc=42, root=wire, certain=False, valid=1.5, after=[1, "n1"])),
        ("permit_no", dict(term=7, rid=6, inc=42, reason="not owner")),
        ("done", dict(term=7, seq=1, inc=41, outcome="committed", root=wire, copies=["n1", "n2"], ranges=rng)),
        ("ack", dict(term=7, rid=2, inc=41, ok=True, root=wire, stored=True)),
        ("query", dict(rid=7, inc=43, ballot=0, vs=3)),
        ("answer", dict(rid=7, inc=43, root=wire, committed=wire, certain=True, promised=7, state="ok", ballot=0)),
        ("fetch", dict(rid=8, inc=43, segment=seg, offset=records[0][1])),
        ("fetched", dict(rid=8, inc=43, segment=seg, offset=records[0][1], data=records[0][2])),
        ("fetched-unknown", dict(rid=8, inc=43, segment=seg, offset=records[0][1], data=None, unknown=True)),
        ("warm", dict(term=7, records=records)),
        ("commit_query", dict(rid=9, inc=43, root=wire)),
        ("commit_info", dict(rid=9, inc=43, persisted=False, ranges=rng)),
        ("unknown-root", dict(rid=10, inc=43, root=None)),
    ]
    out = []
    for name, fields in msgs:
        kind = {"unknown-root": "commit_query", "fetched-unknown": "fetched"}.get(name, name)
        msg = protocol.make_message(kind, "n1", **fields)
        frame = protocol.encode_frame(msg)
        out.append({"id": name, "type": kind, "file": _write(f"cluster/messages/{name}.frame", frame),
                    "message": typed.describe_raw(msgpack.unpackb(frame[4:], raw=False))})
    return out


def main():
    shutil.rmtree(VECTORS, ignore_errors=True)
    VECTORS.mkdir(parents=True)
    manifest = {
        "about": "Conformance vectors of the proto_db storage format; see tests/conformance/README.md "
                 "and docs/source/format-spec.rst.",
        "versions": {"format": fmt.FORMAT_VERSION, "readable_formats": sorted(fmt.READABLE_FORMAT_VERSIONS),
                     "log_format": logfile.LOG_FORMAT_VERSION, "protocol": protocol.PROTOCOL_VERSION},
        "builtin_type_aliases": list(BUILTIN_TYPE_ALIASES),
    }
    gen_values(manifest)
    gen_depth(manifest)
    gen_invalid(manifest)
    gen_value_model(manifest)
    gen_framing(manifest)
    gen_database(manifest)
    gen_legacy_database(manifest)
    gen_polyglot_database(manifest)
    gen_parents_database(manifest)
    gen_registry_database(manifest)
    gen_catalog_database(manifest)
    gen_attribution_database(manifest)
    gen_unknown_database(manifest)
    gen_statements(manifest)
    gen_migrations(manifest)
    gen_promote_note(manifest)
    gen_data_extensions(manifest)
    gen_uml(manifest)
    gen_keys_lifecycles(manifest)
    gen_identity_validity(manifest)
    gen_lineage(manifest)
    gen_constraint_hint(manifest)
    gen_scopes(manifest)
    gen_scope_ends(manifest)
    gen_intent_agent(manifest)
    gen_intent_runs_as(manifest)
    gen_rules_database(manifest)
    gen_reports_database(manifest)
    gen_expressions(manifest)
    gen_cluster(manifest)
    MANIFEST.write_text(json.dumps(manifest, indent=1, ensure_ascii=False) + "\n")
    PINS.write_text(pin_lines())


#: The pinned digests of the vectors (format-spec.rst, "Format stability"): one line
#: ``<sha256 hex>  <path under vectors/>`` per file, sorted by path, then the manifest's line, then
#: the lines of the hand-written conformance data that is never generated: the concurrency
#: scenarios (R60) and the frozen spaces of earlier formats (R52), by path relative to ``vectors/``.
PINS = Path(__file__).resolve().parent / "vectors.sha256"
#: The concurrency scenarios (spec R60): data written by hand, pinned with the vectors.
SCENARIOS = Path(__file__).resolve().parent / "concurrency_scenarios.json"
#: Spaces written by earlier releases (spec R52), never regenerated: pinned with the vectors.
FROZEN = Path(__file__).resolve().parent / "frozen"


def pin_lines() -> str:
    """The content of :data:`PINS` for the files on disk now."""
    import hashlib
    lines = [f"{hashlib.sha256(f.read_bytes()).hexdigest()}  {f.relative_to(VECTORS).as_posix()}"
             for f in sorted(VECTORS.rglob("*"), key=lambda f: f.relative_to(VECTORS).as_posix()) if f.is_file()]
    lines.append(f"{hashlib.sha256(MANIFEST.read_bytes()).hexdigest()}  ../manifest.json")
    lines.append(f"{hashlib.sha256(SCENARIOS.read_bytes()).hexdigest()}  ../{SCENARIOS.name}")
    lines += [f"{hashlib.sha256(f.read_bytes()).hexdigest()}  ../frozen/{f.relative_to(FROZEN).as_posix()}"
              for f in sorted(FROZEN.rglob("*"), key=lambda f: f.relative_to(FROZEN).as_posix()) if f.is_file()]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    main()
