"""The conformance vectors decode to their manifest and re-encode byte for byte (R83, R83a, D57).

Catches: any change of the storage, log or cluster wire format that the specification
(``docs/source/format-spec.rst``) and the committed vectors do not follow -- an encoder writing
other bytes, a decoder reading another meaning, a legacy form no longer read, an invalid input
no longer refused.  The vectors are the contract of other implementations (protoBaseST); this
test checks the committed files and never regenerates them (``generate.py`` does, on purpose).
"""
import json
from unittest import mock
from decimal import Decimal
import shutil
import uuid
from pathlib import Path

import msgpack
import pytest

from proto_db.cluster import protocol, rootlog
from proto_db.core import codec
from proto_db.core.atom import BUILTIN_TYPE_ALIASES, type_name_of
from proto_db.cluster.protocol import ClusterProtocolError
from proto_db.errors import ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from proto_db.storage import cloud, format as fmt, logfile, tiered
from proto_db.storage.file import FileStorage
from proto_db.tools import notation
from proto_db.transactions import ObjectSpace
from tests.conformance import typed
from tests.conformance.generate import describe_database, saved_pointer, stub

HERE = Path(__file__).resolve().parent
MANIFEST = json.loads((HERE / "manifest.json").read_text())


def _bytes(rel: str) -> bytes:
    return (HERE / "vectors" / rel).read_bytes()


def _pack(data) -> bytes:
    return msgpack.packb(data, use_bin_type=True)


def _decode(data: bytes):
    return codec.decode_value(msgpack.unpackb(data, raw=False), stub)


def _reencode(value) -> bytes:
    return _pack(codec.encode_value(value, saved_pointer))


def test_versions_and_builtin_type_aliases():
    assert MANIFEST["versions"] == {"format": fmt.FORMAT_VERSION,
                                    "readable_formats": sorted(fmt.READABLE_FORMAT_VERSIONS),
                                    "log_format": logfile.LOG_FORMAT_VERSION,
                                    "protocol": protocol.PROTOCOL_VERSION}
    assert tuple(MANIFEST["builtin_type_aliases"]) == BUILTIN_TYPE_ALIASES


# -- canonical values ----------------------------------------------------------------------

@pytest.mark.parametrize("vector", MANIFEST["values"], ids=lambda v: v["id"])
def test_value_vector(vector):
    data = _bytes(vector["file"])
    value = _decode(data)
    assert typed.describe(value) == vector["value"]
    assert _reencode(value) == data
    assert _reencode(typed.build(vector["value"], stub)) == data      # the description fixes the bytes


@pytest.mark.parametrize("vector", MANIFEST["values_decode_only"], ids=lambda v: v["id"])
def test_legacy_value_vector_decodes_and_reencodes_canonically(vector):
    value = _decode(_bytes(vector["file"]))
    assert typed.describe(value) == vector["value"]
    assert _reencode(value) == _bytes(vector["canonical"])


@pytest.mark.parametrize("vector", MANIFEST["values_read_not_rewritten"], ids=lambda v: v["id"])
def test_format_3_map_keys_are_read_but_not_written_again(vector):
    value = _decode(_bytes(vector["file"]))
    assert typed.describe(value) == vector["value"]
    with pytest.raises(ProtoValidationError, match="map key"):
        _reencode(value)


@pytest.mark.parametrize("vector", MANIFEST["values_depth"]["values"], ids=lambda v: v["id"])
def test_a_value_at_the_nesting_limit_round_trips_and_one_level_more_is_refused(vector):
    from proto_db.values import MAX_VALUE_DEPTH, canonical
    from tests.conformance.generate import nest, wire_depth
    assert MANIFEST["values_depth"]["max_value_depth"] == MAX_VALUE_DEPTH == vector["containers"]
    data = _bytes(vector["file"])
    assert wire_depth(msgpack.unpackb(data, raw=False)) == MAX_VALUE_DEPTH
    value = nest(vector["levels"], typed.build(vector["leaf"], stub))
    assert _reencode(value) == data                       # the description fixes the bytes
    assert _reencode(_decode(data)) == data               # read, written again: the same bytes
    deeper = [value]
    with pytest.raises(ProtoValidationError, match="MAX_VALUE_DEPTH"):
        _reencode(deeper)
    with pytest.raises(ProtoValidationError, match="MAX_VALUE_DEPTH"):
        canonical(deeper)


_ERRORS = {"corruption": ProtoCorruptionError, "not_supported": ProtoNotSupportedError,
           "protocol": ClusterProtocolError}


def _read_layer(vector, data):
    layer = vector["layer"]
    if layer == "value":
        _decode(data)
    elif layer == "record":
        fmt.read_record(data, 0)
    elif layer == "root":
        fmt.decode_root(data)
    elif layer == "segment":
        fmt.decode_segment_header(data)
    elif layer == "atom":
        from proto_db.storage.memory import MemoryStorage
        from tests.support.persistence import DirectContext
        storage = MemoryStorage()
        ptr = storage.push_atom(msgpack.unpackb(data, raw=False, strict_map_key=False))
        stub = DirectContext(storage).load(ptr, vector["type"])
        stub._load()
    elif layer == "log":
        logfile.scan(data, vector["kind"].encode("ascii"), vector["file"])
    elif layer == "roots_log":
        rootlog._decode(logfile.scan(data, rootlog.LOG_KIND, vector["file"]).payloads, vector["file"])
    elif layer == "message":
        protocol.FrameDecoder().feed(data)
    else:
        raise AssertionError(f"unknown layer {layer!r}")


@pytest.mark.parametrize("vector", MANIFEST["invalid"], ids=lambda v: v["id"])
def test_invalid_vector_is_refused(vector):
    with pytest.raises(_ERRORS[vector["error"]]):
        _read_layer(vector, _bytes(vector["file"]))


# -- the value model ---------------------------------------------------------------------------

def test_order_vectors():
    from proto_db.values import order_key, is_orderable
    order = MANIFEST["order"]
    keys = [order_key(typed.build(d)) for d in order["ascending"]]
    assert all(a < b for a, b in zip(keys, keys[1:]))
    for group in order["equal"]:
        assert len({order_key(typed.build(d)) for d in group}) == 1
    for desc in order["unorderable"]:
        assert not is_orderable(typed.build(desc))


@pytest.mark.parametrize("vector", MANIFEST["hashes"], ids=lambda v: json.dumps(v["value"])[:40])
def test_hash_vector(vector):
    from proto_db.values import hash_key
    assert hash_key(typed.build(vector["value"])) == int(vector["hash_key"])


@pytest.mark.parametrize("vector", MANIFEST["exact_tokens"], ids=lambda v: json.dumps(v["value"])[:40])
def test_exact_token_vector(vector):
    from proto_db.values import canonical, exact_token
    value = canonical(typed.build(vector["value"]))
    assert exact_token(value).hex() == vector["token"]
    # The token is the canonical encoding: what the value's own vector file would hold.
    assert exact_token(value) == _reencode(value)


def test_atom_hashes_and_tokens():
    from proto_db.core.dbobject import DBObject
    from proto_db.values import canonical, exact_token, hash_key
    for vector in MANIFEST["atom_hashes"]:
        atom = DBObject(x=1)
        object.__setattr__(atom, "oid", uuid.UUID(hex=vector["oid"]))
        assert hash_key(atom) == int(vector["hash_key"])
    atom = DBObject(x=1)
    tokens = [exact_token(atom), exact_token((atom, 1)), exact_token(canonical([1, {"k": atom}]))]
    assert [t.hex() for t in tokens] == [v["token"] for v in MANIFEST["atom_tokens"]]


# -- framing -------------------------------------------------------------------------------

def test_segment_headers():
    framing = MANIFEST["framing"]
    for name in ("segment_header", "segment_header_v3", "segment_header_v2"):
        vector = framing[name]
        data = _bytes(vector["file"])
        assert len(data) == fmt.SEGMENT_HEADER_SIZE == 26
        assert fmt.decode_segment_header(data) == uuid.UUID(hex=vector["segment"])
        assert int.from_bytes(data[8:10], "little") == vector["version"]
    current = framing["segment_header"]
    assert fmt.encode_segment_header(uuid.UUID(hex=current["segment"])) == _bytes(current["file"])


def test_atom_and_blob_records():
    atom, blob = MANIFEST["framing"]["atom_record"], MANIFEST["framing"]["blob_record"]
    data = _bytes(atom["file"])
    kind, payload = fmt.read_record(data, 0)
    assert kind == atom["kind"] and fmt.record_size(data) == len(data)
    assert typed.describe_raw(msgpack.unpackb(payload, raw=False)) == atom["payload"]
    assert fmt.encode_record(kind, payload) == data
    data = _bytes(blob["file"])
    kind, payload = fmt.read_record(data, 0)
    assert kind == blob["kind"] and payload.hex() == blob["payload_hex"]
    assert fmt.encode_record(kind, payload) == data


def _root_fields(record) -> dict:
    return {"version": record.version, "segment": record.segment.hex, "offset": record.offset,
            "epoch": record.epoch}


def test_root_records():
    framing = MANIFEST["framing"]
    vector = framing["root"]
    record = fmt.decode_root(_bytes(vector["file"]))
    assert _root_fields(record) == vector["fields"]
    assert fmt.encode_root(record) == _bytes(vector["file"])
    for name in ("root_v3", "root_v2"):
        legacy = framing[name]
        record = fmt.decode_root(_bytes(legacy["file"]))
        assert _root_fields(record) == dict(legacy["fields"], version=fmt.WRITE_FORMAT_VERSION)   # read as current

    vector = framing["cloud_root"]
    record, recent = cloud._decode_root_object(_bytes(vector["file"]))
    assert _root_fields(record) == vector["fields"]
    assert [[s.hex, o, e] for s, o, e in recent] == vector["recent"]
    assert cloud._encode_root_object(record, recent) == _bytes(vector["file"])

    vector = framing["tiered_root"]
    label, record = tiered._decode_root_object(_bytes(vector["file"]))
    assert _root_fields(record) == vector["fields"] and label == vector["term"]
    assert tiered._encode_root_object(record, label) == _bytes(vector["file"])


# -- segments: every record of the database and the cluster commit ---------------------------

def _check_segment(rel: str, records: list) -> None:
    data = _bytes(rel)
    segment = fmt.decode_segment_header(data)
    header = fmt.encode_segment_header(segment)          # the version bytes [8:10] are checked by the caller
    assert header[:8] + header[10:] == data[:8] + data[10:fmt.SEGMENT_HEADER_SIZE]
    assert Path(rel).name == segment.hex + ".seg"
    pos = fmt.SEGMENT_HEADER_SIZE
    for entry in records:
        assert entry["offset"] == pos
        kind, payload = fmt.read_record(data, pos)
        size = fmt.record_size(data[pos:pos + fmt.RECORD_HEADER_SIZE])
        assert (int(kind), size) == (entry["kind"], entry["size"])
        envelope = msgpack.unpackb(payload, raw=False)
        # The parents (format 5, feature "parents") are the envelope key "p", after "s".
        assert list(envelope) == ["t", "oid", "s"] + (["p"] if "parents" in entry else [])
        assert envelope["t"] == entry["tag"] and type_name_of(entry["tag"]) == entry["type"]
        assert envelope["oid"].hex() == entry["oid"]
        state = codec.decode_state(envelope["s"], stub)
        assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
        parents = codec.decode_value(envelope["p"], stub) if "p" in envelope else None
        if parents is not None:
            assert type(parents) is tuple and [typed.describe(v) for v in parents] == entry["parents"]
        if entry["rewritable"]:
            written = {"t": envelope["t"], "oid": envelope["oid"], "s": codec.encode_state(state, saved_pointer)}
            if parents is not None:
                written["p"] = codec.encode_value(parents, saved_pointer)
            again = _pack(written)
            # Records of the current format re-encode byte for byte; a legacy record (an alias, a
            # format-3 zone datetime or token) decodes to the listed state and re-encodes canonically.
            assert (again == payload) is entry["canonical"]
            if entry["canonical"]:
                assert fmt.encode_record(kind, again) == data[pos:pos + size]
        else:                                     # a format-3 map key form: read, refused at write
            with pytest.raises(ProtoValidationError, match="map key"):
                codec.encode_state(state, saved_pointer)
        pos += size
    assert pos == len(data), "the manifest lists every record of the segment"


@pytest.mark.parametrize("name", ["database", "legacy_database", "polyglot_database"])
def test_database_segment(name):
    db = MANIFEST[name]
    _check_segment(f"{db['dir']}/{db['segment']}", db["records"])
    assert int.from_bytes(_bytes(f"{db['dir']}/{db['segment']}")[8:10], "little") == db["format"]
    if name != "legacy_database":
        assert all(r["canonical"] for r in db["records"])
    else:
        assert not all(r["rewritable"] for r in db["records"])      # the format-3 maps are there


def test_parents_database_segments():
    """A format-4 segment, then the format-5 segment the first record with parents opened (R151)."""
    db = MANIFEST["parents_database"]
    assert [s["format"] for s in db["segments"]] == [4, 5]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    first, second = db["segments"]
    assert not any("parents" in r for r in first["records"])
    assert "parents" in second["records"][[r["offset"] for r in second["records"]].index(26)]
    with_parents = [r for r in second["records"] if "parents" in r]
    name = {"str": db["registry_name"]}
    assert [r["parents"][-1] for r in with_parents] == [name, name]
    assert sorted(len(r["parents"]) for r in with_parents) == [1, 3]
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    # Format-5 segments, a format-7 root: every root this revision publishes is version 7 (R63).
    assert root.version == fmt.ROOT_WRITE_VERSION == 7 and db["root"]["version"] == 7
    assert fmt.encode_root(root) == _bytes(f"{db['dir']}/space.root")


def test_parents_database_contents_through_the_public_api(tmp_path):
    db = MANIFEST["parents_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        assert space.open_database("db").run(describe_database) == db["contents"]

        def check(tx):
            order = tx.get_root_object("order")
            base, mixin, name = order.parents
            assert base == tx.get_root_object("base") and base.kind == "base"
            assert mixin.kind == "mixin" and name == db["registry_name"] and order.number == 7
            assert tx.get_root_object("named").parents == (db["registry_name"],)
        space.open_database("db").run(check)
    finally:
        space.close()


def test_registry_database_segments():
    """A format-4 segment, then the format-5 segment the install's first record opened (R151): the
    catalog objects (feature ``parents``), the module list and the catalog (feature ``registry``)."""
    db = MANIFEST["registry_database"]
    assert [s["format"] for s in db["segments"]] == [4, 5]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    first, second = db["segments"]
    registry_types = set(fmt.REGISTRY_TYPES)
    assert not any(r.get("type") in registry_types or "parents" in r for r in first["records"])
    assert "parents" in second["records"][0]           # the install's first record opened the segment
    assert registry_types <= {r.get("type") for r in second["records"]}
    for record in second["records"]:
        if record.get("type") in registry_types:
            assert record["tag"] == fmt.REGISTRY_TYPES[record["type"]] and "parents" not in record
    catalog_objects = [r for r in second["records"] if "parents" in r]
    assert sorted(r["parents"][0]["str"] for r in catalog_objects) == db["catalog_names"]
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == fmt.ROOT_WRITE_VERSION == 7 and db["root"]["version"] == 7     # R63


def test_registry_database_contents_through_the_public_api(tmp_path):
    from tests.conformance.registry_fixture import MAPPING
    db = MANIFEST["registry_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True), modules_mapping=MAPPING)
    try:
        assert space.open_database("db").run(describe_database) == db["contents"]

        def check(tx):
            assert tx.installed_modules() == tuple(db["installed"])
            for name in db["catalog_names"]:
                assert tx.catalog_object(name).parents == (name,)
        space.open_database("db").run(check)
    finally:
        space.close()


def test_catalog_database_segments():
    """A format-4 segment, then the format-6 segment the catalog's first record opened (R151): every
    record of the catalog's types (feature ``catalog``, aliases 24 to 34) is there, none with parents."""
    db = MANIFEST["catalog_database"]
    assert [s["format"] for s in db["segments"]] == [4, 6]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    first, second = db["segments"]
    catalog_types = set(fmt.CATALOG_TYPES)
    assert not any(r.get("type") in catalog_types for r in first["records"])
    assert second["records"][0]["type"] in catalog_types       # the catalog's first record opened the segment
    assert {r.get("type") for r in second["records"]} >= catalog_types
    for record in second["records"]:
        if record.get("type") in catalog_types:
            assert record["tag"] == fmt.CATALOG_TYPES[record["type"]] and "parents" not in record
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == fmt.ROOT_WRITE_VERSION == 7 and db["root"]["version"] == 7     # R63
    assert fmt.encode_root(root) == _bytes(f"{db['dir']}/space.root")


def test_catalog_database_contents_through_the_public_api(tmp_path):
    from proto_db.catalog.atoms import intent_log_root, intent_records, semantic_catalog_root
    from proto_db.catalog.model import from_atoms
    db = MANIFEST["catalog_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        assert space.open_database("db").run(describe_database) == db["contents"]

        def check(tx):
            assert from_atoms(semantic_catalog_root(tx._objects)) == json.loads((HERE / db["model"]).read_text())
            records = intent_records(intent_log_root(tx._objects))
            assert [r.intent for r in records] == [("conformance.sales.Order", "add_line"),
                                                   ("conformance.sales.Order", "confirm")]
            assert {r.transaction for r in records} == {db["intent_log_version"]} == {tx._db_root.version}
        space.open_database("db").run(check)
    finally:
        space.close()


def test_attribution_database_segments():
    """README step 15 (D75): a format-4 segment, then the format-8 segment the Attribution record (alias 35,
    feature ``semantic_evolution``) opened; the root is version 8, so a reader of format 7 refuses it."""
    db = MANIFEST["attribution_database"]
    assert [s["format"] for s in db["segments"]] == [4, 8]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    first, second = db["segments"]
    evolution = set(fmt.SEMANTIC_EVOLUTION_TYPES)
    assert not any(r.get("type") in evolution for r in first["records"])
    assert second["records"][0]["type"] == "proto_db.catalog.Attribution"
    assert second["records"][0]["tag"] == 35 and "parents" not in second["records"][0]
    roots = [r for s in db["segments"] for r in s["records"] if r.get("type") == "proto_db.transactions.DatabaseRoot"]
    plain = ["committed_at", "mutables", "objects", "origin", "previous", "version"]
    assert [sorted(k for k, _ in r["state"]) for r in roots] == [plain, plain, sorted(plain + ["attribution"])]
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == 8 == db["root"]["version"]
    assert fmt.encode_root(root) == _bytes(f"{db['dir']}/space.root")


def test_attribution_database_contents_through_the_public_api(tmp_path):
    db = MANIFEST["attribution_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        assert space.open_database("db").run(describe_database) == db["contents"]
        attributed = db["attribution"]
        assert {e.version: e.attribution for e in space.open_database("db").history()} == {
            v: (attributed["fields"] if v == attributed["version"] else None) for v in range(3)}
    finally:
        space.close()


def test_unknown_database_segments():
    """README step 19 (D83): a format-4 segment of records without UNKNOWN or NO_VALUE (byte for byte what master
    writes), then the format-8 segment the record holding them opened (feature ``semantic_evolution``); the root is
    version 8, so a reader of format 7 refuses the space instead of misreading either value."""
    db = MANIFEST["unknown_database"]
    assert [s["format"] for s in db["segments"]] == [4, 8]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    held = db["segments"][1]["records"][0]
    assert held["type"] == "proto_db.core.dbobject.DBObject"
    assert dict((k, v) for k, v in held["state"] if k in ("score", "tax_id")) == {
        "score": {"no_value": True}, "tax_id": {"unknown": True}}
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == 8 == db["root"]["version"]
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        with pytest.raises(ProtoNotSupportedError) as raised:
            fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
        assert not isinstance(raised.value, ProtoCorruptionError)


def test_unknown_database_contents_through_the_public_api(tmp_path):
    db = MANIFEST["unknown_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        database = space.open_database("db")
        assert database.run(describe_database) == db["contents"]
        held = database.new_transaction().get_root_object("held")
        from proto_db.values import NO_VALUE, UNKNOWN
        assert held.tax_id is UNKNOWN and held.score is NO_VALUE
    finally:
        space.close()


def test_catalog_canonical_form_vector(tmp_path):
    """The canonical form of the catalog (R258) is the vector's bytes, from the model and from the
    records stored in the vector space; it decodes to a map of the three catalog fields."""
    from proto_db.catalog.atoms import semantic_catalog_root
    from proto_db.catalog.model import canonical_form, from_atoms
    db = MANIFEST["catalog_database"]
    expected = _bytes(db["canonical"])
    assert canonical_form(json.loads((HERE / db["model"]).read_text())) == expected
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        stored = space.open_database("db").run(lambda tx: from_atoms(semantic_catalog_root(tx._objects)))
    finally:
        space.close()
    assert canonical_form(stored) == expected
    decoded = _decode(expected)
    assert list(decoded) == ["entities", "module_set", "modules"] and _reencode(decoded) == expected


def test_statements_canonical_form_vector():
    """README step 16 (D74, D76): the catalog vector's model composed with the statements of ``model`` in commit
    order is the vector's bytes, whatever order the statements are listed in (their ids do not sort in
    commit order); its code layer is the catalog vector, its full composition carries the statements
    in force (the replacement, not what it replaced; not the retracted one; the statement a retracted
    replacement replaced; a subtype's own statement over its supertype's) after the modules in provenance."""
    import random
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.statements import compose_statements, in_force
    entry = MANIFEST["statements"]
    data = json.loads((HERE / entry["model"]).read_text())
    catalog = json.loads((HERE / entry["catalog"]).read_text())
    expected = _bytes(entry["canonical"])
    items = data["statements"]
    assert canonical_form(compose_statements(catalog, items)) == expected
    shuffled = list(items)
    random.Random(36).shuffle(shuffled)
    assert canonical_form(compose_statements(catalog, shuffled)) == expected
    assert canonical_form(compose_statements(catalog, sorted(items, key=lambda item: item["id"]))) == expected
    assert [item["id"][5] for item in in_force(items)] == ["6", "b", "9"]
    decoded = _decode(expected)
    assert list(decoded) == ["code_entities", "entities", "module_set", "modules"] and _reencode(decoded) == expected
    composed = compose_statements(catalog, items)
    assert composed["code_entities"] == catalog["entities"]
    customer = composed["entities"]["conformance.sales.Customer"]
    assert customer["provenance"][-1] == "stmt#" + "9" * 32
    assert customer["meaning"] == "A company or a person that has placed at least one order"
    totals = {owner: next(a for a in composed["entities"][owner]["attributes"] if a["name"] == "total")
              for owner in ("conformance.sales.Order", "conformance.sales.RushOrder")}
    assert totals["conformance.sales.Order"]["meaning"] == "The sum of the amounts of the order's lines"  # und
    assert totals["conformance.sales.Order"]["provenance"][-1] == "stmt#" + "b" * 32     # restored (4.7)
    assert totals["conformance.sales.RushOrder"]["meaning"] == "The sum of the line amounts, rush surcharge included"
    assert totals["conformance.sales.RushOrder"]["provenance"][-1] == "stmt#" + "6" * 32  # the most specific
    assert composed["entities"]["conformance.sales.Product"] == catalog["entities"]["conformance.sales.Product"]


def test_data_extensions_vector():
    """README step 21 (D76): data extensions compose as layer 2, by the module fold after the code modules and in
    commit order, before every other statement whatever its commit order; the vector's bytes, whatever order the
    statements are listed in."""
    import random
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.statements import compose_statements
    entry = MANIFEST["data_extensions"]
    data = json.loads((HERE / entry["model"]).read_text())
    catalog = json.loads((HERE / entry["catalog"]).read_text())
    expected = _bytes(entry["canonical"])
    items = data["statements"]
    assert canonical_form(compose_statements(catalog, items)) == expected
    shuffled = list(items)
    random.Random(76).shuffle(shuffled)
    assert canonical_form(compose_statements(catalog, shuffled)) == expected
    assert canonical_form(compose_statements(catalog, sorted(items, key=lambda item: item["id"]))) == expected
    composed = compose_statements(catalog, items)
    assert composed["code_entities"] == catalog["entities"]
    entities = composed["entities"]

    def attribute(owner, name):
        return next(a for a in entities[owner].get("attributes", []) + entities[owner].get("constraints", [])
                    if a["name"] == name)
    segment = attribute("conformance.sales.Customer", "segment")
    assert segment["meaning"] == "The segment a statement defines"           # layer 3 over both extensions
    assert segment["provenance"] == ["data:crm", "stmt#" + "c" * 32, "stmt#" + "5" * 32, "stmt#" + "2" * 32]
    assert attribute("conformance.sales.Customer", "referred")["target"] == "conformance.sales.Customer"
    assert attribute("conformance.sales.RushOrder", "channel")["inherited_from"] == "conformance.sales.Order"
    assert attribute("conformance.sales.Order", "date")["provenance"][-2:] == ["data:sales", "stmt#" + "0" * 32]


def test_statement_record_value_vector():
    """README step 16: a Statement (alias 36, feature ``semantic_evolution``) whose ``value`` is a ref to an
    Extension record (``VALUE_OR_RECORD``) decodes to the listed state and re-encodes byte for byte."""
    entry = MANIFEST["statements"]["record_value"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 36 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert fmt.payload_features(payload) == {"semantic_evolution"} and fmt.atom_version(
        payload, {"semantic_evolution"}) == 8
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert type(state["value"]).__type_name__ == "proto_db.catalog.Extension"
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_migrations_vector():
    """README step 20 (D78): migration statements compose into the catalog at the place of their first acceptance,
    whatever order they are listed in, and convert stored records by their shape."""
    import random
    from proto_db.catalog.model import canonical_form
    from proto_db.core.dbobject import DBObject
    from proto_db.semantic.migrations import ConversionReader, convert, type_migrations
    from proto_db.semantic.statements import compose_statements
    entry = MANIFEST["migrations"]
    data = json.loads((HERE / entry["model"]).read_text())
    catalog = json.loads((HERE / entry["catalog"]).read_text())
    expected = _bytes(entry["canonical"])
    items = data["statements"]
    assert canonical_form(compose_statements(catalog, items)) == expected
    shuffled = list(items)
    random.Random(38).shuffle(shuffled)
    assert canonical_form(compose_statements(catalog, shuffled)) == expected
    composed = compose_statements(catalog, items)
    entities = composed["entities"]
    for owner in ("conformance.sales.Order", "conformance.sales.RushOrder"):
        placed = next(a for a in entities[owner]["attributes"] if a["name"] == "placed_on")
        assert placed["aliases"] == ["date"] and not any(a["name"] == "date" for a in entities[owner]["attributes"])
    priority = next(a for a in entities["conformance.sales.RushOrder"]["attributes"] if a["name"] == "priority")
    assert priority["value_type"] == "bool"
    list_price = next(a for a in entities["conformance.sales.Product"]["attributes"] if a["name"] == "list_price")
    assert list_price["retired"] is True
    for case in data["conversions"]:
        record = DBObject(**case["state"])
        found = type_migrations(composed, items, case["type"])
        converted = convert(record, found, ConversionReader())
        if case["converted"] is None:
            assert converted is record, case
        else:
            assert dict(converted._state()) == case["converted"], case
            assert convert(converted, found, ConversionReader()) is converted         # idempotent



def test_promote_note_vector():
    """README step 24 (D82): a ``promote_note`` composes as the field unchanged and converts a stored record that lacks
    the field while its entity carries the note, through the migration's conversion when it states one; a record
    that holds the field, an entity without the note and a record read with no identity convert to themselves."""
    from proto_db.catalog.model import canonical_form
    from proto_db.core.dbobject import DBObject
    from proto_db.semantic.migrations import ConversionReader, convert, type_migrations
    from proto_db.semantic.statements import compose_statements
    entry = MANIFEST["promote_note"]
    data = json.loads((HERE / entry["model"]).read_text())
    catalog = json.loads((HERE / entry["catalog"]).read_text())
    items = data["statements"]
    composed = compose_statements(catalog, items)
    assert canonical_form(composed) == _bytes(entry["canonical"])
    def fields(model):
        return [{k: v for k, v in a.items() if k != "provenance"}
                for a in model["entities"]["conformance.sales.Product"]["attributes"]]
    assert fields(composed) == fields(compose_statements(catalog, []))         # the statement joins the provenance
    assert {case["converted"] is None for case in data["conversions"]} == {True, False}
    for case in data["conversions"]:
        record = DBObject(**case["state"])
        notes = case["notes"]
        reader = ConversionReader(notes=None if notes is None else (lambda: notes))
        converted = convert(record, type_migrations(composed, items, case["type"]), reader)
        if case["converted"] is None:
            assert converted is record, case
        else:
            assert dict(converted._state()) == case["converted"], case
            assert convert(converted, type_migrations(composed, items, case["type"]), reader) is converted, case

def test_migration_record_vector():
    """README step 20: a Migration (alias 38, feature ``semantic_evolution``) whose ``from``, ``to`` and ``conversion``
    are refs decodes to the listed state and re-encodes byte for byte; a reader of format 7 refuses its version."""
    entry = MANIFEST["migrations"]["record"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 38 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert fmt.payload_features(payload) == {"semantic_evolution"} and fmt.atom_version(
        payload, {"semantic_evolution"}) == 8
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert type(state["from"]).__type_name__ == "proto_db.catalog.Attribute"
    assert type(state["conversion"]).__type_name__ == "proto_db.catalog.Expression"
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_uml_canonical_form_vector():
    """README step 22 (D84): the composition of the vector's Module items is the vector's bytes: an abstract and
    complete type, a disjointness stated at both types (in code-point order), a bounded end and its inverse, and a
    named enforced enumeration whose provenance lists both modules that declare it."""
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.compose import compose_modules
    entry = MANIFEST["uml"]
    data = json.loads((HERE / entry["model"]).read_text())
    model = compose_modules(data["modules"])
    assert canonical_form(model) == _bytes(entry["canonical"])
    entities = model["entities"]
    assert entities["conformance.uml.Party"]["abstract"] is True and entities["conformance.uml.Party"]["complete"]
    assert entities["conformance.uml.Individual"]["disjoint_with"] == ["conformance.uml.Company"]
    assert model["enumerations"]["conformance.uml.Priority"]["provenance"] == ["conformance.uml",
                                                                              "conformance.uml_more"]
    decoded = _decode(_bytes(entry["canonical"]))
    assert list(decoded) == ["entities", "enumerations", "module_set", "modules"]


def test_keys_lifecycles_canonical_form_vector():
    """README step 23 (D84, Task 21): the composition of the vector's Module items is the vector's bytes: a
    relationship key added by a later module and a lifecycle restated identically."""
    from proto_db.catalog.model import canonical_form
    from proto_db.semantic.compose import compose_modules
    entry = MANIFEST["keys_lifecycles"]
    data = json.loads((HERE / entry["model"]).read_text())
    model = compose_modules(data["modules"])
    assert canonical_form(model) == _bytes(entry["canonical"])
    entities = model["entities"]
    assert entities["conformance.keys.Booking"]["key"] == ["room", "night"]
    assert entities["conformance.keys.Booking"]["key_enforced"] is True       # its module carries keys_enforced
    described = {**data["modules"], "conformance.keys_more": {
        k: v for k, v in data["modules"]["conformance.keys_more"].items() if k != "keys_enforced"}}
    assert "key_enforced" not in compose_modules(described)["entities"]["conformance.keys.Booking"]
    state = next(a for a in entities["conformance.keys.Room"]["attributes"] if a["name"] == "state")
    assert state["transitions"] == {"free": ["booked", "closed"], "booked": ["free"]}
    assert state["provenance"] == ["conformance.keys", "conformance.keys_more"]


def test_lifecycle_attribute_record_vector():
    """README step 23 (D84, Task 21): an Attribute that carries ``transitions`` uses ``semantic_evolution`` beside
    ``catalog`` (version 8), decodes to the listed state and re-encodes byte for byte."""
    entry = MANIFEST["keys_lifecycles"]["record"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 29 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert fmt.payload_features(payload) == {"catalog", "semantic_evolution"} and fmt.atom_version(
        payload, {"catalog", "semantic_evolution"}) == 8
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_enumeration_record_vector():
    """README step 22 (D84): an Enumeration (alias 39, feature ``semantic_evolution``) decodes to the listed state and
    re-encodes byte for byte; a reader of format 7 refuses its version."""
    entry = MANIFEST["uml"]["record"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 39 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert fmt.payload_features(payload) == {"semantic_evolution"} and fmt.atom_version(
        payload, {"semantic_evolution"}) == 8
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


@pytest.mark.parametrize("name, tag, field", [("identified_relationship", 28, "identified"),
                                               ("validity_entity", 27, "validity")])
def test_identity_and_validity_record_vectors(name, tag, field):
    """README step 25 (D108, D109): a Relationship (alias 28) that carries ``identified`` and an Entity (alias 27) that
    carries ``validity`` use ``semantic_evolution`` beside ``catalog`` (version 8; a writer must declare the feature),
    decode to the listed state and re-encode byte for byte."""
    entry = MANIFEST["identity_validity"][name]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == tag and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["catalog", "semantic_evolution"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 8
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert field in state
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_lineage_role_record_vector():
    """README step 26 (D111): a Role (alias 30) whose ``binding`` is ``lineage`` uses ``semantic_evolution`` beside
    ``catalog`` (version 8; a reader that knows only the bindings ``identity`` and ``version`` refuses it), decodes to
    the listed state and re-encodes byte for byte."""
    entry = MANIFEST["lineage"]["lineage_role"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 30 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["catalog", "semantic_evolution"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 8
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["binding"] == "lineage"
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_constraint_hint_record_vector():
    """README step 27 (agent-ready work): a Constraint (alias 32) that carries ``hint`` uses ``agent_ready`` beside
    ``catalog`` (version 9; a reader of format 8 refuses it instead of reading the rule without its hint), decodes to
    the listed state and re-encodes byte for byte."""
    entry = MANIFEST["constraint_hint"]["constraint_hint"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 32 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["agent_ready", "catalog"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 9
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["hint"] == "Lower the order, or ask for a higher credit limit"
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data
    # Without the hint the same record is a ``catalog`` record of version 6, as before format 9.
    plain = {**payload, "s": {k: v for k, v in payload["s"].items() if k != "hint"}}
    assert fmt.payload_features(plain) == {"catalog"} and fmt.atom_version(plain, {"catalog"}) == 6


@pytest.mark.parametrize("name, tag, base, field", [
    ("scope_entity", 27, "catalog", "scope"),
    ("authenticated_attribution", 35, "semantic_evolution", "principal"),
    ("authenticated_statement", 36, "semantic_evolution", "authenticated"),
])
def test_scope_and_authentication_record_vectors(name, tag, base, field):
    """README step 28 (agent-ready work, D115, D117): an Entity (alias 27) that carries ``scope``, an Attribution
    (alias 35) that carries the authenticated fields and a Statement (alias 36) that carries ``authenticated`` each use
    ``agent_ready`` beside their own feature (version 9; a reader of format 8 refuses them), decode to the listed
    state and re-encode byte for byte; without the field each is the record of its earlier version."""
    entry = MANIFEST["scopes"][name]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == tag and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == sorted(["agent_ready", base])
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 9
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {base})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data
    dropped = ("principal", "answerable", "credential") if field == "principal" else (field,)
    plain = {**payload, "s": {k: v for k, v in payload["s"].items() if k not in dropped}}
    assert fmt.payload_features(plain) == {base}
    assert fmt.atom_version(plain, {base}) == (6 if base == "catalog" else 8)


def test_scope_end_bucket_names():
    """README step 31 (agent-ready work, M9; D150): the bucket cells of the per-end scope index are named
    ``~scope-end#<holder>#<end>#<dimension>#`` followed by the first 32 hexadecimal digits of the SHA-256 of the
    MessagePack bytes of the key value's wire form (a cell handle as ``{"@mut": name}``, an absent value as nil); this
    implementation computes the listed names and bytes from the listed inputs."""
    import hashlib
    from proto_db.semantic.scopes import end_bucket_name
    from proto_db.values import MutableObject
    buckets = MANIFEST["scope_ends"]["buckets"]
    assert len(buckets) == 4
    for entry in buckets:
        value = entry["value"]
        value = MutableObject(value["cell"]) if isinstance(value, dict) else value
        packed = bytes.fromhex(entry["packed"])
        assert msgpack.packb(codec.encode_value(value, stub), use_bin_type=True) == packed
        assert entry["name"] == (f"~scope-end#{entry['holder']}#{entry['end']}#{entry['dimension']}#"
                                 f"{hashlib.sha256(packed).hexdigest()[:32]}")
        assert end_bucket_name(entry["holder"], entry["end"], entry["dimension"], value) == entry["name"]
    handle = next(entry for entry in buckets if isinstance(entry["value"], dict))
    assert msgpack.unpackb(bytes.fromhex(handle["packed"]), raw=False) == {"@mut": handle["value"]["cell"]}


def test_intent_agent_record_vector():
    """README step 29 (agent-ready work, W4; D138): an Intent (alias 31) that carries ``agent`` uses ``agent_ready``
    beside ``catalog`` (version 9; a reader of format 8 refuses it instead of reading the intent as closed to agents),
    decodes to the listed state and re-encodes byte for byte; without ``agent`` (the default, ``never``) it is the
    ``catalog`` record of version 6 it was."""
    entry = MANIFEST["intent_agent"]["intent_agent"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 31 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["agent_ready", "catalog"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 9
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["agent"] == "propose"
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data
    plain = {**payload, "s": {k: v for k, v in payload["s"].items() if k != "agent"}}
    assert fmt.payload_features(plain) == {"catalog"} and fmt.atom_version(plain, {"catalog"}) == 6


def test_intent_runs_as_record_vector():
    """README step 30 (agent-ready work, M7b; D149): an Intent (alias 31) that carries ``runs_as`` (``definer``) and no
    ``agent`` uses ``agent_ready`` beside ``catalog`` (version 9; a reader of format 8 refuses it instead of running
    the intent in its caller's slice), decodes to the listed state and re-encodes byte for byte; without ``runs_as``
    (the default, ``caller``) it is the ``catalog`` record of version 6 it was."""
    entry = MANIFEST["intent_runs_as"]["intent_runs_as"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 31 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["agent_ready", "catalog"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 9
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["runs_as"] == "definer" and "agent" not in state
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data
    plain = {**payload, "s": {k: v for k, v in payload["s"].items() if k != "runs_as"}}
    assert fmt.payload_features(plain) == {"catalog"} and fmt.atom_version(plain, {"catalog"}) == 6


def test_rules_database_segments():
    """README step 17 (D77): a format-4 segment, then the format-8 segment the first ValidationReport record (alias
    37, feature ``semantic_evolution``) opened; the root is version 8, so a reader of format 7 refuses it."""
    db = MANIFEST["rules_database"]
    assert [s["format"] for s in db["segments"]] == [4, 8]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert int.from_bytes(_bytes(f"{db['dir']}/{segment['segment']}")[8:10], "little") == segment["format"]
        assert all(r["canonical"] for r in segment["records"])
    first, second = db["segments"]
    assert not any(r.get("type") in fmt.SEMANTIC_EVOLUTION_TYPES for r in first["records"])
    reports = [r for r in second["records"] if r.get("type") == "proto_db.catalog.ValidationReport"]
    assert second["records"][0] is reports[0] and len(reports) == 2
    assert all(r["tag"] == 37 and "parents" not in r for r in reports)
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == 8 == db["root"]["version"]
    assert fmt.encode_root(root) == _bytes(f"{db['dir']}/space.root")


def test_rules_database_commit_reports_through_the_public_api(tmp_path):
    """README step 17: the version ``commit_report.version`` holds the commit report ``reports``; the next version,
    written by a commit without a report, holds none.  Both hold the write reports ``write_reports.reports`` (D99)."""
    from proto_db.semantic import semantic
    db = MANIFEST["rules_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        database = space.open_database("db")
        assert database.run(describe_database) == db["contents"]
        history = {entry.version: entry for entry in database.history()}
        expected = db["commit_report"]
        assert semantic(database.snapshot_at(history[expected["version"]])).commit_report() == expected["reports"]
        assert semantic(database.snapshot_at(history[expected["dropped_at"]])).commit_report() == []
        written = db["write_reports"]
        for version in (written["version"], written["kept_at"]):
            assert semantic(database.snapshot_at(history[version])).write_reports() == written["reports"]
    finally:
        space.close()


def test_constraint_level_vector():
    """README step 17: a Constraint (alias 32) that carries ``level`` uses the features ``catalog`` and
    ``semantic_evolution``, so its record is version 8; it decodes to the listed state and re-encodes byte for
    byte."""
    entry = MANIFEST["rules_database"]["constraint_level"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 32 and type_name_of(payload["t"]) == entry["type"]
    assert payload["oid"].hex() == entry["oid"] and "p" not in payload
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["catalog", "semantic_evolution"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 8
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(payload, {"catalog"})            # a writer must declare the feature it uses
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["level"] == "warned" and state["enforced"] is False
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_reports_database_segments():
    """README step 18 (D77): a format-4 segment, then the format-8 segment the first ValidationReport (alias 37) of the
    audit reports opened; the root is version 8."""
    db = MANIFEST["reports_database"]
    assert [s["format"] for s in db["segments"]] == [4, 8]
    for segment in db["segments"]:
        _check_segment(f"{db['dir']}/{segment['segment']}", segment["records"])
        assert all(r["canonical"] for r in segment["records"])
    reports = [r for r in db["segments"][1]["records"] if r.get("type") == "proto_db.catalog.ValidationReport"]
    assert db["segments"][1]["records"][0] is reports[0] and len(reports) == 2 + 2       # versions 2 and 3
    assert all(r["tag"] == 37 and "parents" not in r for r in reports)
    root = fmt.decode_root(_bytes(f"{db['dir']}/space.root"))
    assert root.version == 8 == db["root"]["version"]


def test_reports_database_audit_reports_through_the_public_api(tmp_path):
    """README step 18: the version ``audit_reports.version`` holds the audit report of each rule; the version
    ``replaced_at`` holds the next audit of one rule in its place."""
    from proto_db.semantic import semantic
    db = MANIFEST["reports_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        database = space.open_database("db")
        assert database.run(describe_database) == db["contents"]
        history = {entry.version: entry for entry in database.history()}
        expected = db["audit_reports"]
        assert semantic(database.snapshot_at(history[expected["version"]])).reports() == expected["reports"]
        assert semantic(database.snapshot_at(history[expected["replaced_at"]])).reports() == expected["replaced"]
    finally:
        space.close()


def test_constraint_examples_vector():
    """README step 18: a Constraint (alias 32) that carries ``examples_conforming`` and ``examples_violating`` uses the
    features ``catalog`` and ``semantic_evolution``, so its record is version 8; it decodes to the listed state and
    re-encodes byte for byte."""
    entry = MANIFEST["reports_database"]["constraint_examples"]
    data = _bytes(entry["file"])
    payload = msgpack.unpackb(data, raw=False)
    assert payload["t"] == entry["tag"] == 32 and type_name_of(payload["t"]) == entry["type"]
    assert sorted(fmt.payload_features(payload)) == entry["features"] == ["catalog", "semantic_evolution"]
    assert fmt.atom_version(payload, set(entry["features"])) == entry["version"] == 8
    state = codec.decode_state(payload["s"], stub)
    assert [[k, typed.describe(v)] for k, v in state.items()] == entry["state"]
    assert state["examples_conforming"] == ({"list_price": Decimal("5")},)
    again = msgpack.packb({"t": payload["t"], "oid": payload["oid"], "s": codec.encode_state(state, saved_pointer)},
                          use_bin_type=True)
    assert again == data


def test_declared_fixture_composes_to_the_catalog_vector():
    """The catalog vector's model declared in Python (``catalog_fixture.py``, the brief's spelling)
    composes, through the registry, to the vector's canonical form byte for byte (R258; Task 4): the
    declaration API, the module contributions and the composition agree with the format."""
    from proto_db.catalog.model import canonical_form
    from proto_db.registry import Registry
    from proto_db.semantic.compose import compose
    from tests.conformance.catalog_fixture import MAPPING
    db = MANIFEST["catalog_database"]
    registry = Registry.build(("base", "conformance.catalog_base", "conformance.catalog_sales"), mapping=MAPPING)
    model = compose(registry)
    assert model == json.loads((HERE / db["model"]).read_text())
    assert canonical_form(model) == _bytes(db["canonical"])


# -- the expression language (format spec, "The expression language") ---------------------------

@pytest.mark.parametrize("vector", MANIFEST["expressions"], ids=lambda v: v["id"])
def test_expression_vector(vector):
    """README step 14: the tree, checked outside a query and evaluated on the described element with the
    vector's cells and defaults, gives the expected value (its exact description: a decimal keeps its
    exponent) or error; the descriptions of the tree and the element are exact round trips."""
    from tests.conformance.generate import evaluate_vector
    ast = typed.build_ast(vector["ast"])
    assert typed.describe_ast(ast) == vector["ast"]
    element = typed.build_object(vector["element"])
    assert notation.describe_object(element) == vector["element"]
    cells = {name: typed.build_object(desc) for name, desc in vector.get("cells", [])}
    defaults = {name: typed.build(desc) for name, desc in vector.get("defaults", [])}
    assert evaluate_vector(ast, element, cells, defaults) == vector["expected"]


def test_expression_vectors_cover_every_operator():
    """Every operator of the language appears in a vector, and the refusals the chapter names do."""
    from proto_db.semantic.expressions import ARITHMETIC, COMPARISONS
    seen, stack = set(), [v["ast"] for v in MANIFEST["expressions"]]
    while stack:
        node = stack.pop()
        if isinstance(node, list) and node and isinstance(node[0], str):
            seen.add(node[0])
            stack.extend(node[1:] if node[0] != "const" else [])
    assert ARITHMETIC | COMPARISONS | {"const", "attr", "and", "or", "not", "sum", "count", "via", "self", "root",
                                       "cell"} <= seen
    errors = {v["expected"].get("error") for v in MANIFEST["expressions"]}
    assert {"validation", "not_supported"} <= errors


def test_every_persistable_builtin_type_appears():
    seen = {r["type"] for r in MANIFEST["database"]["records"] + MANIFEST["cluster"]["segment"]["records"]}
    seen |= {r["type"] for r in MANIFEST["registry_database"]["segments"][1]["records"]}
    seen |= {r["type"] for r in MANIFEST["catalog_database"]["segments"][1]["records"]}
    seen |= {r["type"] for r in MANIFEST["attribution_database"]["segments"][1]["records"]}
    seen |= {r["type"] for r in MANIFEST["rules_database"]["segments"][1]["records"]}
    seen |= {r["type"] for r in MANIFEST["reports_database"]["segments"][1]["records"]}
    seen.add(MANIFEST["statements"]["record_value"]["type"])
    seen.add(MANIFEST["migrations"]["record"]["type"])
    seen.add(MANIFEST["uml"]["record"]["type"])
    seen.add(MANIFEST["keys_lifecycles"]["record"]["type"])
    abstract = {"proto_db.collections.IndexedCollection", "proto_db.collections.sets._HashBuckets",
                "proto_db.indexing.Index", "proto_db.indexing.keyed.KeyGroupIndex", "proto_db.avl._Node"}
    assert set(BUILTIN_TYPE_ALIASES) - abstract <= seen
    assert "conformance.Invoice" in seen


@pytest.mark.parametrize("name", ["database", "legacy_database", "polyglot_database"])
def test_database_root(name):
    db = MANIFEST[name]
    data = _bytes(f"{db['dir']}/space.root")
    record = fmt.decode_root(data)
    # A format-3 root is read as the base version; a root this revision wrote is version 7 (R63).
    assert _root_fields(record) == dict(db["root"], version=max(db["root"]["version"], fmt.WRITE_FORMAT_VERSION))
    assert db["root"]["version"] == (3 if name == "legacy_database" else fmt.ROOT_WRITE_VERSION)
    assert msgpack.unpackb(data[4:])["version"] == db["root"]["version"]
    if name != "legacy_database":
        assert fmt.encode_root(record) == data


@pytest.mark.parametrize("name", ["database", "legacy_database", "polyglot_database"])
def test_database_contents_through_the_public_api(tmp_path, name):
    db = MANIFEST[name]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / db["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        assert space.open_database("db").run(describe_database) == db["contents"]
    finally:
        space.close()


def test_an_opaque_atom_is_kept_as_written_when_what_references_it_changes(tmp_path):
    vector = MANIFEST["polyglot_database"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / vector["dir"], work)
    record = next(r for r in vector["records"] if r.get("type") == vector["opaque_type"])
    segment = _bytes(f"{vector['dir']}/{vector['segment']}")
    written = segment[record["offset"]:record["offset"] + record["size"]]
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        db = space.open_database("db")

        def change_holder(tx):
            holder = tx.get_root_object("holder")
            assert type(holder.order).__type_name__ == vector["opaque_type"]
            tx.set_root_object("holder", holder.with_(name="changed"))
        db.run(change_holder)

        def check(tx):
            order = tx.get_root_object("holder").order
            assert (order.atom_pointer.segment.hex, order.atom_pointer.offset) == \
                (Path(vector["segment"]).stem, record["offset"])
            assert order.number == 7 and order.customer.name == "ACME"
            older = tx.get_root_object("holder").older_order       # record t is the old name
            assert older.number == 6 and type(older).__type_name__ == vector["opaque_type"]
        db.run(check)
    finally:
        space.close()
    assert (work / vector["segment"]).read_bytes()[record["offset"]:record["offset"] + record["size"]] == written


def test_format_3_indexes_validate_before_their_first_change(tmp_path):
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / MANIFEST["legacy_database"]["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        def check(tx):
            for root, name in (("numbers", "e"), ("vectors", "near")):
                collection = tx.get_root_object(root)
                index = collection.get_index(name)
                assert not index.has_current_tokens()
                index.validate(list(collection.elements()))      # stale, never corrupt
        space.open_database("db").run(check)
    finally:
        space.close()


def _holds_key(collection, key) -> bool:
    from proto_db.collections.lists import List
    from proto_db.collections.sets import CountedSet
    from proto_db.query.terms import EQ, Term
    if isinstance(collection, List):
        return list(collection.get_index("e").plan(Term(None, EQ, key)).execute()) == [key]
    if isinstance(collection, CountedSet):
        return collection.count_of(key) >= 1
    return collection.has(key)


def test_format_3_subclass_damage_is_detected_and_repaired(tmp_path):
    from proto_db.errors import ProtoMisfiledError
    misfiled = MANIFEST["legacy_database"]["misfiled"]
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / MANIFEST["legacy_database"]["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        db = space.open_database("db")

        def detect_and_repair(tx):
            for root in misfiled["roots"]:
                damaged = tx.get_root_object(root)
                assert not all(_holds_key(damaged, k) for k in misfiled["keys"]), root
                with pytest.raises(ProtoMisfiledError):
                    damaged.validate()
                tx.set_root_object(root, damaged.rebuilt())
        db.run(detect_and_repair)
    finally:
        space.close()
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        def check(tx):
            for root in misfiled["roots"]:
                repaired = tx.get_root_object(root)
                repaired.validate()
                assert all(_holds_key(repaired, k) for k in misfiled["keys"]), root
        space.open_database("db").run(check)
    finally:
        space.close()


def _check_rebuilt(collection, name):
    index = collection.get_index(name)
    assert index.has_current_tokens()
    index.validate(list(collection.elements()))


def test_a_format_3_index_is_rebuilt_at_its_first_change(tmp_path):
    from proto_db.query.terms import EQ, Term
    work = tmp_path / "db"
    shutil.copytree(HERE / "vectors" / MANIFEST["legacy_database"]["dir"], work)
    space = ObjectSpace(FileStorage(str(work), create=True))
    try:
        db = space.open_database("db")
        db.run(lambda tx: tx.set_root_object("numbers", tx.get_root_object("numbers").append_last(2)))

        def check(tx):
            numbers = tx.get_root_object("numbers")
            index = numbers.get_index("e")
            assert index.has_current_tokens()
            index.validate(list(numbers.elements()))
            assert list(index.plan(Term(None, EQ, 2)).execute()) == [2, 2, 2]
            vectors = tx.get_root_object("vectors")
            tx.set_root_object("vectors", vectors.remove_at(0))
        db.run(check)
        db.run(lambda tx: _check_rebuilt(tx.get_root_object("vectors"), "near"))
    finally:
        space.close()


# -- the cluster: segment, logs and wire messages --------------------------------------------

def test_cluster_segment():
    _check_segment(MANIFEST["cluster"]["segment"]["file"], MANIFEST["cluster"]["segment"]["records"])
    assert _bytes(MANIFEST["cluster"]["segment"]["file"])[8:10] == fmt.WRITE_FORMAT_VERSION.to_bytes(2, "little")


def _log(vector: dict, kind: bytes) -> list:
    data = _bytes(vector["file"])
    version = vector.get("log_version", logfile.LOG_WRITE_VERSION)
    assert data[:logfile.HEADER_SIZE] == logfile.encode_header(kind, version)
    result = logfile.scan(data, kind, vector["file"])
    assert not result.torn and result.valid_end == len(data)
    assert logfile.log_contents(kind, result.payloads, version) == data
    return result.payloads


def _root(desc, version=fmt.WRITE_FORMAT_VERSION):
    return None if desc is None else fmt.RootRecord(version, uuid.UUID(hex=desc["segment"]),
                                                    desc["offset"], desc["epoch"])


def test_roots_log_of_a_format_5_space():
    """Roots of storage format 5 ride in versioned entries (kind 7) of a log of format 3, read
    back at version 5; a reader that knows only kinds 1-6 refuses the entries, and a reader of
    log format 2 refuses the file at its header."""
    vector = MANIFEST["cluster"]["roots_log_v5"]
    assert vector["log_version"] == rootlog.VERSIONED_LOG_VERSION == 3
    payloads = _log(vector, rootlog.LOG_KIND)
    assert [len(p) for p in payloads] == [e["size"] for e in vector["entries"]]
    for entry, payload in zip(vector["entries"], payloads):
        fields = entry["fields"]
        assert payload[0] == vector["entry_kind"] == rootlog.VERSIONED_KIND, entry["name"]
        assert int.from_bytes(payload[1:3], "little") == fields["version"]
        assert payload[3:] == rootlog._payload(fields["kind"], fields["label"], _root(fields["root"]))
        assert rootlog._payload(fields["kind"], fields["label"], _root(fields["root"], fields["version"])) == payload
    loaded = rootlog._decode(payloads, vector["file"])
    version = vector["loaded"]["version"]
    assert loaded.accepted == (7, _root(vector["loaded"]["accepted"][1])) and loaded.accepted[1].version == version
    assert loaded.committed[1].version == version


def test_roots_log():
    cluster = MANIFEST["cluster"]
    vector = cluster["roots_log"]
    payloads = _log(vector, rootlog.LOG_KIND)
    assert [len(p) for p in payloads] == [e["size"] for e in vector["entries"]]
    for entry, payload in zip(vector["entries"], payloads):
        assert _encode_entry(entry["fields"], segment_records()) == payload, entry["name"]
    loaded = rootlog._decode(payloads, vector["file"])
    expected = vector["loaded"]
    assert loaded.accepted == (expected["accepted"][0], _root(expected["accepted"][1]))
    assert loaded.committed == (expected["committed"][0], _root(expected["committed"][1]))
    assert (loaded.promised, loaded.top, loaded.empty) == (expected["promised"], expected["top"], expected["empty"])
    segment = _bytes(cluster["segment"]["file"])
    seg_id = uuid.UUID(hex=Path(cluster["segment"]["file"]).stem)
    framed = [[seg_id.bytes, r["offset"], segment[r["offset"]:r["offset"] + r["size"]]]
              for r in cluster["segment"]["records"]]
    redo = [rootlog.decode_records_entry(p) for p in payloads if p[0] in rootlog.DATA_KINDS]
    assert [(e.label, e.root, e.accepted, e.records == framed) for e in redo] == [
        (7, _root(vector["root"]), True, True), (7, _root(vector["root"]), True, False),
        (7, _root(vector["root"]), False, True)]
    assert redo[0].pred == (0, _root(vector["base"])) and redo[0].ranges is None
    ranges = protocol.record_ranges(framed)
    assert redo[1].ranges == ranges and redo[2].ranges == ranges


def segment_records() -> dict:
    """``{(segment hex, offset): framed record}`` of the cluster vector's segment."""
    cluster = MANIFEST["cluster"]
    segment = _bytes(cluster["segment"]["file"])
    seg_hex = Path(cluster["segment"]["file"]).stem
    return {(seg_hex, r["offset"]): segment[r["offset"]:r["offset"] + r["size"]]
            for r in cluster["segment"]["records"]}


def _encode_entry(fields: dict, framed: dict) -> bytes:
    """An acceptor-log entry rebuilt from its manifest fields with the entry encoders."""
    kind, label, root = fields["kind"], fields["label"], _root(fields["root"])
    if kind <= 4:
        return rootlog._payload(kind, label, root)
    pred = (fields["pred"][0], _root(fields["pred"][1]))
    records = []
    for seg_hex, offset, size in fields["records"]:
        data = framed[(seg_hex, offset)]
        assert len(data) == size
        records.append([bytes.fromhex(seg_hex), offset, data])
    if kind == 5:
        return rootlog.encode_records_entry(label, root, fields["seq"], pred, records)
    ranges = [(uuid.UUID(hex=s), a, b) for s, a, b in fields["ranges"]]
    return rootlog.encode_replica_entry(label, root, fields["seq"], pred, records, ranges,
                                        accepted=bool(fields["flags"] & rootlog.ACCEPTED))


def test_roots_log_torn_tail_is_dropped():
    vector = MANIFEST["cluster"]["roots_log_torn"]
    result = logfile.scan(_bytes(vector["file"]), rootlog.LOG_KIND, vector["file"])
    assert result.torn and result.valid_end == vector["valid_end"] and len(result.payloads) == vector["entries"]


def test_ranges_and_segments_logs():
    cluster = MANIFEST["cluster"]
    (payload,) = _log(cluster["ranges_log"], tiered.RANGES_KIND)
    entry = cluster["ranges_log"]["entries"][0]
    root = _root(entry["root"])
    ranges = [(uuid.UUID(hex=s), a, b) for s, a, b in entry["ranges"]]
    assert tiered.TieredStorage._ranges_payload((root.segment, root.offset), (entry["label"], root.epoch),
                                                ranges) == payload
    payloads = _log(cluster["segments_log"], tiered.MANIFEST_KIND)
    assert [p.hex() for p in payloads] == cluster["segments_log"]["entries"]


@pytest.mark.parametrize("vector", MANIFEST["cluster"]["messages"], ids=lambda v: v["id"])
def test_cluster_message(vector):
    frame = _bytes(vector["file"])
    assert int.from_bytes(frame[:4], "big") == len(frame) - 4
    (msg,) = protocol.FrameDecoder().feed(frame)
    assert msg["type"] == vector["type"] and msg["v"] == protocol.PROTOCOL_VERSION
    assert typed.describe_raw(msg) == vector["message"]
    assert protocol.encode_frame(msg) == frame


def test_every_message_type_has_a_vector():
    assert {v["type"] for v in MANIFEST["cluster"]["messages"]} == set(protocol.MESSAGE_TYPES)


# -- pinned vectors (format-spec.rst, "Format stability"; Task 10.P A6) ---------------------------

def test_the_committed_vectors_match_their_pinned_digests():
    from tests.conformance.generate import PINS, pin_lines
    assert pin_lines() == PINS.read_text(), "a vector changed: regenerate, and update the spec's pinned digest"


def test_the_spec_pins_the_digest_of_the_vector_manifest():
    import hashlib
    from tests.conformance.generate import PINS
    digest = hashlib.sha256(PINS.read_bytes()).hexdigest()
    spec = (HERE.parents[1] / "docs" / "source" / "format-spec.rst").read_text()
    assert f"``{digest}``" in spec, "the stability section must state the SHA-256 of vectors.sha256"
