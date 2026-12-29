"""Attribution on the commit: ``DatabaseRoot.attribution`` and the ``Attribution`` record (alias 35;
evolving semantic model spec section 5, decision D75).

Catches: an attribution lost from history or from a retried run; a commit without attribution whose
DatabaseRoot differs from master's (a format change for data that does not use the feature); an attribution
accepted without an agent, with an empty or non-text value or with a field outside the four; an Attribution
record written at a version other than the ``semantic_evolution`` feature's (8); a reader of format 7 that
reports an attributed space as corrupt instead of refusing it; the alias table and the format's catalog
types out of step.
"""
from unittest import mock

import pytest

from proto_db.catalog import Attribution
from proto_db.core.atom import BUILTIN_TYPE_ALIASES
from proto_db.errors import ProtoConflictError, ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from proto_db.storage import format as fmt
from proto_db.storage.format import CATALOG_TYPES, SEMANTIC_EVOLUTION_TYPES
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage())
    yield space.new_database("db")
    space.close()


def _payload(atom) -> dict:
    return atom.context.storage.get_atom(atom.atom_pointer)


def decode_state_keys(payload: dict) -> list:
    """The names of the fields of a raw atom payload (its envelope's state map)."""
    return list(payload["s"])


def stored_version_of(atom) -> int:
    """The format version the stored record of ``atom`` needs (from its bytes alone)."""
    payload = _payload(atom)
    return fmt.atom_version(payload, fmt.payload_features(payload))


def conflicting_once(fn):
    """``fn`` that raises ``ProtoConflictError`` on its first call only."""
    calls = []

    def wrapped(tr):
        calls.append(tr)
        if len(calls) == 1:
            raise ProtoConflictError("a conflict on the first attempt")
        return fn(tr)
    return wrapped


def test_attribution_is_readable_from_history(db):
    db.run(lambda tr: tr.set_root_object("x", 1),
           attribution={"agent": "ann", "activity": "load", "source": "crm:lead/4411"})
    assert db.history()[0].attribution == {"agent": "ann", "activity": "load", "source": "crm:lead/4411"}


def test_no_attribution_reads_as_unknown(db):
    db.run(lambda tr: tr.set_root_object("x", 1))
    assert db.history()[0].attribution is None
    assert db.history()[0].root.attribution is None
    assert db.history()[-1].attribution is None             # version 0, made by new_database


def test_a_commit_without_attribution_writes_the_master_database_root(db):
    db.run(lambda tr: tr.set_root_object("x", 1))
    payload = db.history()[0].root.context.storage.get_atom(db.history()[0].root.atom_pointer)
    assert set(decode_state_keys(payload)) == {"objects", "mutables", "previous", "version", "committed_at", "origin"}


@pytest.mark.parametrize("bad", [{}, {"agent": ""}, {"agent": "a", "role": "x"}, {"agent": 3}])
def test_an_attribution_needs_an_agent_and_known_fields(db, bad):
    with pytest.raises(ProtoValidationError):
        db.new_transaction(attribution=bad)


@pytest.mark.parametrize("bad", [{"agent": "a", "source": ""}, {"agent": "a", "activity": None},
                                 "ann", [("agent", "ann")]])
def test_an_attribution_is_a_mapping_of_non_empty_text(db, bad):
    with pytest.raises(ProtoValidationError):
        db.new_transaction(attribution=bad)


def test_run_checks_the_attribution_before_running(db):
    calls = []
    with pytest.raises(ProtoValidationError):
        db.run(calls.append, attribution={"agent": "a", "role": "x"})
    assert calls == []


def test_the_transaction_reports_its_attribution(db):
    tr = db.new_transaction(attribution={"agent": "bot", "on_behalf_of": "ann"})
    assert tr.attribution == {"agent": "bot", "on_behalf_of": "ann"}
    tr.abort()
    tr = db.new_transaction()
    assert tr.attribution is None
    tr.abort()


def test_the_caller_mapping_is_copied(db):
    given = {"agent": "ann"}
    tr = db.new_transaction(attribution=given)
    given["agent"] = "eve"
    tr.attribution["agent"] = "mallory"
    tr.set_root_object("x", 1)
    tr.commit()
    assert db.history()[0].attribution == {"agent": "ann"}


def test_an_attribution_record_uses_the_semantic_evolution_feature(db):
    # Amended by the controller's ruling (Task 8): feature ``semantic_evolution``, version 8, not ``catalog``.
    db.run(lambda tr: tr.set_root_object("x", 1), attribution={"agent": "ann"})
    assert stored_version_of(db.history()[0].root.attribution) == 8
    assert fmt.FEATURE_VERSIONS["semantic_evolution"] == 8 and Attribution._format_features == {"semantic_evolution"}
    assert isinstance(db.history()[0].root.attribution, Attribution)


def test_a_retried_run_keeps_its_attribution(db):
    db.run(conflicting_once(lambda tr: tr.set_root_object("x", 2)), attribution={"agent": "bot", "on_behalf_of": "ann"})
    assert db.history()[0].attribution == {"agent": "bot", "on_behalf_of": "ann"}


def test_each_version_keeps_its_own_attribution(db):
    db.run(lambda tr: tr.set_root_object("x", 1), attribution={"agent": "loader"})
    db.run(lambda tr: tr.set_root_object("x", 2))
    db.run(lambda tr: tr.set_root_object("x", 3), attribution={"agent": "ann"})
    assert [e.attribution for e in db.history()[:3]] == [{"agent": "ann"}, None, {"agent": "loader"}]
    assert db.snapshot_at(db.history()[2]).attribution == {"agent": "loader"}
    assert db.snapshot_at(db.history()[1]).attribution is None


def test_an_attribution_survives_reopening(tmp_path):
    from proto_db.storage.file import FileStorage
    space = ObjectSpace(FileStorage(str(tmp_path / "space"), create=True))
    space.new_database("db").run(lambda tr: tr.set_root_object("x", 1),
                                 attribution={"agent": "ann", "source": "crm:lead/1"})
    space.close()
    space = ObjectSpace(FileStorage(str(tmp_path / "space"), create=True))
    try:
        assert space.open_database("db").history()[0].attribution == {"agent": "ann", "source": "crm:lead/1"}
    finally:
        space.close()


def test_an_attribution_record_needs_an_agent():
    with pytest.raises(ProtoValidationError):
        Attribution(activity="load")
    with pytest.raises(ProtoValidationError):
        Attribution(agent="ann", role="x")


def test_the_alias_of_attribution_is_35():
    assert BUILTIN_TYPE_ALIASES[35] == "proto_db.catalog.Attribution"
    assert SEMANTIC_EVOLUTION_TYPES["proto_db.catalog.Attribution"] == 35
    assert "proto_db.catalog.Attribution" not in CATALOG_TYPES


def _attributed_space(directory, attribution):
    space = ObjectSpace(FileStorage(str(directory), create=True))
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.set_root_object("x", 1))
        db.run(lambda tr: tr.set_root_object("x", 2), attribution=attribution)
    finally:
        space.close()


def _segment_versions(directory) -> list:
    return sorted(int.from_bytes(f.read_bytes()[8:10], "little") for f in directory.glob("*.seg"))


def test_a_version_7_reader_refuses_an_attributed_root_cleanly(tmp_path):
    """A reader that knows formats up to 7 (and so alias 34 at most) refuses a space whose root reaches an
    attributed version with ProtoNotSupportedError, never ProtoCorruptionError: the attribution record opens
    a version-8 segment and the roots after it are version 8."""
    directory = tmp_path / "space"
    _attributed_space(directory, {"agent": "ann"})
    assert _segment_versions(directory) == [4, 8]
    data = (directory / "space.root").read_bytes()
    assert fmt.decode_root(data).version == 8
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        with pytest.raises(ProtoNotSupportedError) as raised:
            fmt.decode_root(data)
        assert not isinstance(raised.value, ProtoCorruptionError)
        with pytest.raises(ProtoNotSupportedError):
            FileStorage(str(directory), create=True).read_root()


def test_a_space_without_attribution_stays_below_version_8(tmp_path):
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory), create=True))
    try:
        space.new_database("db").run(lambda tr: tr.set_root_object("x", 1))
    finally:
        space.close()
    assert _segment_versions(directory) == [4]
    assert fmt.decode_root((directory / "space.root").read_bytes()).version == 7
