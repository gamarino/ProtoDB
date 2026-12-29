"""``python -m proto_db.tools.verify``: checks a space another implementation wrote (Task 10.P A2).

Catches: a verifier that skips atoms it cannot reach through the public API (history versions,
index nodes), that reports success on a damaged space, or whose dump drifts from the conformance
manifest's notation.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from proto_db.core.dbobject import DBObject
from proto_db.indexing import EqualityIndex
from proto_db.indexing.keyspec import KeySpec
from proto_db.storage.file import FileStorage
from proto_db.tools import verify
from proto_db.transactions import ObjectSpace
from tests.conformance import model  # noqa: F401 - registers conformance.Invoice in this process

ROOT = Path(__file__).resolve().parents[2]
VECTORS = ROOT / "tests" / "conformance" / "vectors"
MANIFEST = json.loads((ROOT / "tests" / "conformance" / "manifest.json").read_text())


def _without_ivf(contents: dict) -> dict:
    """The manifest's database contents without ``ivf``, the generator's own addition."""
    return {k: v for k, v in contents.items() if k != "ivf"}


def _copy(name: str, tmp_path) -> Path:
    target = tmp_path / name
    shutil.copytree(VECTORS / name, target)
    return target


def _run(directory, tmp_path, *extra):
    out = tmp_path / "dump.json"
    code = verify.main([str(directory), "--out", str(out), *extra])
    return code, (json.loads(out.read_text()) if out.exists() else None)


def test_the_conformance_database_verifies_and_dumps_its_manifest_contents(tmp_path, capsys):
    code, dump = _run(_copy("database", tmp_path), tmp_path)
    assert code == 0, capsys.readouterr().err
    assert dump["databases"]["db"] == _without_ivf(MANIFEST["database"]["contents"])
    assert dump["opaque_types"] == []
    assert dump["atoms"] > 0 and dump["collections"] > 0 and dump["root"]["epoch"] == MANIFEST["database"]["root"]["epoch"]


def test_the_polyglot_space_verifies_with_its_opaque_atom(tmp_path, capsys):
    code, dump = _run(_copy("polyglot", tmp_path), tmp_path)
    assert code == 0, capsys.readouterr().err
    assert dump["databases"]["db"] == MANIFEST["polyglot_database"]["contents"]
    assert dump["opaque_types"] == ["polyglot.st.Order"]


def test_the_parents_space_verifies_and_walks_parents(tmp_path, capsys):
    vector = MANIFEST["parents_database"]
    code, dump = _run(_copy("parents", tmp_path), tmp_path)
    assert code == 0, capsys.readouterr().err
    assert dump["databases"]["db"] == vector["contents"]
    assert dump["root"]["version"] == 7     # every root of this revision (R63, Task 14)
    # The walk follows the parents (the envelope key "p") as it follows the state's references:
    # it decodes exactly the records reachable from the root through both, the "mixin" record
    # only through a parent.
    records = {(s["segment"][:-4], r["offset"]): r for s in vector["segments"] for r in s["records"]}

    def refs(data):
        if isinstance(data, dict):
            if set(data) == {"ref"}:
                yield data["ref"]["segment"], data["ref"]["offset"]
            for v in data.values():
                yield from refs(v)
        elif isinstance(data, list):
            for v in data:
                yield from refs(v)
    reachable, pending = set(), [(vector["root"]["segment"], vector["root"]["offset"])]
    while pending:
        ptr = pending.pop()
        if ptr not in reachable:
            reachable.add(ptr)
            pending.extend(refs([records[ptr]["state"], records[ptr].get("parents", [])]))
    via_parents_only = set(refs([r.get("parents", []) for r in records.values()])) - \
        set(refs([r["state"] for r in records.values()]))
    assert via_parents_only and via_parents_only <= reachable
    assert dump["atoms"] == len(reachable)


def test_a_space_this_repository_writes_verifies(tmp_path, capsys):
    path = tmp_path / "own"
    space = ObjectSpace(FileStorage(str(path), create=True))
    db = space.new_database("d")
    with db.new_transaction() as tr:
        tr.set_root_object("d", tr.new_dictionary().set_at("a", DBObject(x=1)).set_at("b", 2))
        tr.set_root_object("l", tr.new_list().add_index(EqualityIndex("e", KeySpec.element()))
                           .append_last(1).append_last(2))
    with db.new_transaction() as tr:
        tr.set_root_object("d", tr.get_root_object("d").remove_at("b"))
    space.close()
    code, dump = _run(path, tmp_path)
    assert code == 0, capsys.readouterr().err
    assert [name for name, _ in dump["databases"]["d"]["roots"]] == ["d", "l"]


def test_the_misfiled_legacy_space_fails_naming_each_collection(tmp_path, capsys):
    code, _ = _run(_copy("legacy", tmp_path), tmp_path)
    err = capsys.readouterr().err
    assert code == 1
    assert "ProtoMisfiledError" in err
    for root in MANIFEST["legacy_database"]["misfiled"]["roots"]:
        assert root in err, root


def test_a_root_label_that_cannot_be_found_is_reported_not_hidden(tmp_path, capsys, monkeypatch):
    """A failure while labelling a failed collection is stated in that failure's line, and the
    collection's own failure is still reported (no broad exception is swallowed)."""
    def broken(space, atom):
        raise RuntimeError("label walk broke")
    monkeypatch.setattr(verify, "_find_root_label", broken)
    code, _ = _run(_copy("legacy", tmp_path), tmp_path)
    err = capsys.readouterr().err
    assert code == 1 and "ProtoMisfiledError" in err
    assert "root label not found: RuntimeError: label walk broke" in err


def test_a_corrupted_copy_fails(tmp_path, capsys):
    target = _copy("database", tmp_path)
    segment = target / MANIFEST["database"]["segment"]
    data = bytearray(segment.read_bytes())
    record = MANIFEST["database"]["records"][len(MANIFEST["database"]["records"]) // 2]
    data[record["offset"] + record["size"] - 1] ^= 0x01         # a payload byte: its CRC fails
    segment.write_bytes(bytes(data))
    code, _ = _run(target, tmp_path)
    err = capsys.readouterr().err
    assert code == 1 and "ProtoCorruptionError" in err


def test_a_directory_without_a_space_fails(tmp_path, capsys):
    assert verify.main([str(tmp_path / "nothing")]) == 2
    assert "space.root" in capsys.readouterr().err


def test_the_module_runs_from_the_command_line(tmp_path):
    target = _copy("database", tmp_path)
    result = subprocess.run([sys.executable, "-m", "proto_db.tools.verify", str(target)], cwd=ROOT,
                            capture_output=True, text=True, env={**os.environ, "PYTHONPATH": str(ROOT)})
    assert result.returncode == 0, result.stderr
    dump = json.loads(result.stdout)
    # A fresh process has no class for the application type conformance.Invoice: its records are
    # read as opaque atoms (D59), described by type name and fields, and the space verifies.
    assert dump["opaque_types"] == ["conformance.Invoice"]
    expected = json.dumps(_without_ivf(MANIFEST["database"]["contents"])).replace(
        '"object": "conformance.Invoice"', '"opaque": "conformance.Invoice"')
    assert dump["databases"]["db"] == json.loads(expected)


# -- pre-tag review: I-6 (writer-forbidden encodings), m7 (exit codes) ----------------------------

def _space_with_raw_record(path, state_bytes: bytes):
    """A space whose root ``r`` is a DBObject record whose state map is ``state_bytes`` verbatim."""
    import uuid as _uuid

    import msgpack
    from proto_db.core.atom import type_tag
    from proto_db.storage.format import RecordKind
    space = ObjectSpace(FileStorage(str(path), create=True))
    db = space.new_database("d")
    with db.new_transaction() as tr:
        tr.set_root_object("h", 0)
    with db.new_transaction() as tr:
        head = msgpack.packb({"t": type_tag("proto_db.core.dbobject.DBObject"), "oid": _uuid.uuid4().bytes},
                             use_bin_type=True)
        payload = bytes([head[0] + 1]) + head[1:] + msgpack.packb("s") + state_bytes
        ptr = space.storage.append_record(RecordKind.ATOM, payload)
        space.storage.flush()
        tr.set_root_object("r", tr.load(ptr, "proto_db.core.dbobject.DBObject"))
    space.close()
    return path


@pytest.mark.parametrize("name, value", [
    ("non-minimal int", b"\xcd\x00\x01"),                       # 1 as uint16
    ("float 32", b"\xca\x3f\xc0\x00\x00"),                     # 1.5 as float 32
    ("non-minimal str", b"\xd9\x01a"),                         # "a" as str 8
])
def test_encodings_writers_must_not_produce_fail_the_verifier(tmp_path, capsys, name, value):
    path = _space_with_raw_record(tmp_path / "db", b"\x81\xa1n" + value)
    code, dump = _run(path, tmp_path)
    err = capsys.readouterr().err
    assert code == 1, (name, err)
    assert "non-canonical" in err
    assert dump["databases"]["d"]["roots"]                      # the dump is still written


def test_a_canonical_raw_record_verifies(tmp_path, capsys):
    path = _space_with_raw_record(tmp_path / "db", b"\x81\xa1n\x01")
    code, _ = _run(path, tmp_path)
    assert code == 0, capsys.readouterr().err


def test_a_missing_segment_is_a_failure_of_the_space_not_exit_2(tmp_path, capsys):
    target = _copy("database", tmp_path)
    (target / MANIFEST["database"]["segment"]).unlink()
    code, _ = _run(target, tmp_path)
    assert code == 1, capsys.readouterr().err


# -- re-review: I-R1 (application aliases are stored spellings), n2 (root body) ------------------

def test_data_written_before_a_supported_rename_verifies(tmp_path, capsys):
    # The re-review's p4: a record of probe.Old written by an earlier process; the class is then
    # renamed probe.New with probe.Old as an alias (D57). Its t and the reference to it keep the old
    # name, a valid spelling: the verifier must not call it non-canonical.
    path = tmp_path / "renamed"
    script = (
        "import sys\n"
        "from proto_db.core.dbobject import DBObject\n"
        "from proto_db.storage.file import FileStorage\n"
        "from proto_db.transactions import ObjectSpace\n"
        "class OldT(DBObject):\n"
        "    __type_name__ = 'probe.Old'\n"
        "space = ObjectSpace(FileStorage(sys.argv[1], create=True))\n"
        "with space.new_database('d').new_transaction() as tr:\n"
        "    tr.set_root_object('h', DBObject(name='h', t=OldT(v=1)))\n"
        "space.close()\n")
    subprocess.run([sys.executable, "-c", script, str(path)], cwd=ROOT, check=True,
                   env={**os.environ, "PYTHONPATH": str(ROOT)})

    class NewT(DBObject):
        __type_name__ = "tests.verify.RenamedNew"
        __type_aliases__ = ("probe.Old",)

    code, dump = _run(path, tmp_path)
    assert code == 0, capsys.readouterr().err
    assert dump["opaque_types"] == []
    holder = dump["databases"]["d"]["roots"][0][1]
    assert dict(holder["attrs"])["t"]["object"] == "tests.verify.RenamedNew"


def test_an_alias_less_built_in_name_is_still_non_canonical(tmp_path, capsys):
    import uuid as _uuid

    import msgpack
    from proto_db.storage.format import RecordKind
    path = tmp_path / "db"
    space = ObjectSpace(FileStorage(str(path), create=True))
    db = space.new_database("d")
    with db.new_transaction() as tr:
        payload = msgpack.packb({"t": "proto_db.core.dbobject.DBObject", "oid": _uuid.uuid4().bytes,
                                 "s": {"n": 1}}, use_bin_type=True)
        ptr = space.storage.append_record(RecordKind.ATOM, payload)
        space.storage.flush()
        tr.set_root_object("r", tr.load(ptr, "proto_db.core.dbobject.DBObject"))
    space.close()
    code, _ = _run(path, tmp_path)
    assert code == 1 and "non-canonical" in capsys.readouterr().err


def test_a_root_record_with_a_wide_integer_is_non_canonical(tmp_path, capsys):
    import struct
    import zlib
    target = _copy("database", tmp_path)
    root = target / "space.root"
    data = root.read_bytes()
    fields = __import__("msgpack").unpackb(data[4:], raw=False)
    body = (b"\x84" + __import__("msgpack").packb("version") + __import__("msgpack").packb(fields["version"])
            + __import__("msgpack").packb("segment") + __import__("msgpack").packb(fields["segment"], use_bin_type=True)
            + __import__("msgpack").packb("offset") + __import__("msgpack").packb(fields["offset"])
            + __import__("msgpack").packb("epoch") + b"\xce" + struct.pack(">I", fields["epoch"]))
    root.write_bytes(struct.pack("<I", zlib.crc32(body)) + body)
    code, _ = _run(target, tmp_path)
    err = capsys.readouterr().err
    assert code == 1 and "non-canonical space.root" in err


# -- any depth the product writes (R128, ruling R138) ---------------------------------------------

DEEP = 10_000


def _deep_space(path):
    space = ObjectSpace(FileStorage(str(path), create=True))
    with space.new_database("d").new_transaction() as tr:
        obj = DBObject(v=0, previous=None)
        for i in range(1, DEEP):
            obj = obj.with_(v=i, previous=obj, note=(i, [obj]) if i % 2500 == 0 else None)
        tr.set_root_object("entity", obj)
    space.close()


def _chain_values(description) -> list:
    """The ``v`` of every record down the ``previous`` links of a described chain (no recursion)."""
    values = []
    node = description
    while "object" in node:
        attrs = dict(node["attrs"])
        values.append(int(attrs["v"]["int"]))
        node = attrs["previous"]
    assert node == {"nil": None}
    return values


def test_a_ten_thousand_version_chain_is_described_and_verifies(tmp_path, capsys):
    assert DEEP >= 10 * sys.getrecursionlimit()
    _deep_space(tmp_path / "db")
    out = tmp_path / "dump.json"
    code = verify.main([str(tmp_path / "db"), "--out", str(out)])
    assert code == 0, capsys.readouterr().err
    text = out.read_text(encoding="utf-8")
    # The chain, plus the chains below the copies held in notes (at 2500, 5000 and 7500, each
    # described in full, holding the notes below it): 10,000 + 7,500 + 2 * 5,000 + 4 * 2,500.
    assert text.count('"object": "proto_db.core.dbobject.DBObject"') == 37_500
    report, failures = verify.verify(str(tmp_path / "db"))
    assert failures == []
    entity = dict(report["databases"]["d"]["roots"])["entity"]
    assert _chain_values(entity) == list(range(DEEP - 1, -1, -1))
    # The nested copy inside a tuple is described in full, like any record.
    attrs = dict(entity["attrs"])
    while int(attrs["v"]["int"]) != 5000:
        attrs = dict(attrs["previous"]["attrs"])
    note = attrs["note"]["tuple"]
    assert note[0] == {"int": "5000"} and _chain_values(note[1]["list"][0]) == list(range(4999, -1, -1))


def _depth(value) -> int:
    if isinstance(value, dict):
        return 1 + max(map(_depth, value.values()), default=0)
    if isinstance(value, list):
        return 1 + max(map(_depth, value), default=0)
    return 0


# The manifest within the indented levels: its expression vectors include the depth-limit cases,
# which nest past ``INDENTED_LEVELS`` and are written on one line by design (covered below).
SHALLOW_MANIFEST = {k: v for k, v in MANIFEST.items() if _depth(v) < verify.INDENTED_LEVELS}


def test_the_dump_writer_keeps_the_whole_manifest_as_the_same_json_value():
    assert _depth(MANIFEST) > verify.INDENTED_LEVELS     # the one-line layout is exercised here
    assert json.loads(verify.dump_text(MANIFEST)) == MANIFEST


@pytest.mark.parametrize("value", [
    SHALLOW_MANIFEST, {}, [], {"a": []}, [{}], {"k": [1, 2.5, None, True, "ñ\U0001F600", {"x": {"y": [[]]}}]},
    {"esc": "quote \" back \\ nl \n tab \t ctl \x01"}, 0, "s", None, float("nan"),
])
def test_the_dump_writer_writes_what_json_dumps_writes(value):
    assert verify.dump_text(value) == json.dumps(value, indent=1, ensure_ascii=False)


def test_the_dump_writer_reaches_any_depth_in_linear_text():
    def nest(levels):
        value = [1, "x"]
        for _ in range(levels):
            value = [{"k": value, "n": None}]
        return value
    # Past the indented levels the same JSON value is written on one line.
    middle = nest(100)
    assert json.loads(verify.dump_text(middle)) == middle
    deep = 5 * sys.getrecursionlimit()
    text = verify.dump_text(nest(deep))
    assert text.count('"k"') == deep
    assert len(text) < 40 * deep + 64 * 64 * 4
