"""A read-only FileStorage never writes (W7; D124).

Catches: a write path of ``FileStorage(read_only=True)`` that writes (a push, a publish, a flush of something buffered,
the root lock, which creates its lock file), a write that reaches the file system through a path the refusals miss
(the file-system adapter refuses too), a read-only open that creates the space directory or opens a directory
that is not a space, a read-only open asked to create that is not refused, a commit through an
``ObjectSpace`` over it that writes anything, and a refusal that is not coded ``store.read_only``.  Reads (the root,
the segments) keep working and open nothing for writing.

Red first: ``test_a_planted_writable_path_is_seen`` writes through an instance whose read-only check is removed and
sees the audit record the write, so the audit the other tests rely on can fail.
"""
from __future__ import annotations

import os

import pytest

from proto_db import ObjectSpace
from proto_db.errors import ProtoNotSupportedError, ProtoValidationError
from proto_db.refusals import coded
from proto_db.storage.file import FileStorage
from proto_db.storage.format import RecordKind
from tests.support.file_audit import recording

pytestmark = [pytest.mark.timeout(120)]


@pytest.fixture
def space_path(tmp_path):
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, durability="none", create=True))
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.set_root_object("greeting", "hello"))
    finally:
        space.close()
    return path


def _refused(call):
    with pytest.raises(ProtoNotSupportedError) as caught:
        call()
    assert coded(caught.value) == "store.read_only"


def test_every_write_path_refuses_and_nothing_is_written(space_path):
    before = sorted(os.listdir(space_path))
    storage = FileStorage(space_path, read_only=True)
    assert storage.read_root() is not None
    with recording() as seen:
        _refused(lambda: storage.push_atom({"a": 1}))
        _refused(lambda: storage.push_blob(b"x"))
        _refused(lambda: storage.append_record(RecordKind.ATOM, b"\x80"))
        _refused(lambda: storage.reserve_framed(b"x"))
        _refused(lambda: storage.publish_root(None, None))
        _refused(lambda: storage.roll_segment())
        _refused(lambda: storage.spill())
        _refused(lambda: storage.root_lock())
        storage.flush()                         # nothing is ever buffered: nothing to write
        storage.sync()
        for method in ("open", "write", "fsync", "close", "replace", "fsync_dir"):
            _refused(lambda method=method: getattr(storage._fs, method)("x", 0))
    storage.close()
    assert seen.written() == []
    assert sorted(os.listdir(space_path)) == before
    assert storage.read_only


def test_a_read_only_open_creates_nothing_and_takes_no_adapter(tmp_path):
    missing = str(tmp_path / "missing")
    with pytest.raises(ProtoValidationError, match="No space at .* never creates one"):
        FileStorage(missing, read_only=True)
    assert not os.path.exists(missing)
    empty = tmp_path / "empty"                      # a directory, but not a space: it holds no space.root (D129)
    empty.mkdir()
    with pytest.raises(ProtoValidationError, match="holds no space.root"):
        FileStorage(str(empty), read_only=True)
    assert os.listdir(empty) == []
    for path in (missing, str(empty)):              # read_only never creates, so asking it to is refused
        with pytest.raises(ProtoValidationError, match="read_only and create exclude each other"):
            FileStorage(path, read_only=True, create=True)
    assert not os.path.exists(missing) and os.listdir(empty) == []
    with pytest.raises(ProtoValidationError, match="file-system adapter"):
        FileStorage(str(tmp_path), read_only=True, _fs=object())
    with pytest.raises(ProtoValidationError, match="bool"):
        FileStorage(str(tmp_path), read_only="yes")


def test_reads_work_and_a_commit_through_the_space_is_refused(space_path):
    before = {name: os.path.getsize(os.path.join(space_path, name)) for name in os.listdir(space_path)}
    with recording() as seen:
        space = ObjectSpace(FileStorage(space_path, read_only=True))
        try:
            db = space.open_database("db")
            tr = db.new_transaction()
            assert tr.get_root_object("greeting") == "hello"
            tr.abort()
            with pytest.raises(ProtoNotSupportedError) as caught:
                db.run(lambda tr: tr.set_root_object("greeting", "bye"))
            assert coded(caught.value) == "store.read_only"
            with pytest.raises(ProtoNotSupportedError):
                space.new_database("other")
        finally:
            space.close()
    assert seen.written() == []
    assert seen.outside(space_path) == []
    assert {name: os.path.getsize(os.path.join(space_path, name)) for name in os.listdir(space_path)} == before
    space = ObjectSpace(FileStorage(space_path))
    try:
        tr = space.open_database("db").new_transaction()
        assert tr.get_root_object("greeting") == "hello"     # the refused commit left nothing behind
        tr.abort()
    finally:
        space.close()


def test_a_planted_writable_path_is_seen(space_path, monkeypatch):
    storage = FileStorage(space_path, read_only=True)
    monkeypatch.setattr(storage, "_read_only", False)            # plant: drop the read-only check
    from proto_db.storage.file import OsFileSystem
    monkeypatch.setattr(storage, "_fs", OsFileSystem())          # ... and the refusing adapter
    with recording() as seen:
        storage.push_atom({"a": 1})
        storage.flush()
    storage.close()
    assert any(path.endswith(".seg") for path in seen.written()), seen.opened
