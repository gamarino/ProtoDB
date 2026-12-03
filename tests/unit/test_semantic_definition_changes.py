"""A query that crosses a change of definition says so (issue #8, D105).

A tree takes ``since``, the version a series started at (a ``ref`` or a version number), and the answer carries one
``definition_changed`` caveat per element it reads (through the dependency walk of the rule caveats, D88) whose
definition differs between the catalog at ``since`` and the catalog of the version read.

Catches: a series point whose number jumps because a module install redefined the aggregate it sums, with nothing in
the answer to say so; a redefinition by an accepted statement whose author and reason are lost; a change of an
attribute the aggregate's expression reads (its unit) that a caveat on the aggregate's own name would miss; an element
only one of the two catalogs has; a ``since`` that is later than, or not in the history of, the version read, or that
is not a version at all, answered instead of refused; raw mode answering ``since`` with nothing to compare; an
``as_of`` point of a series; the agent interface naming an element it withholds, or a statement's reason that
``history`` would redact; the MCP description of ``query`` not telling an agent about ``since``.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.agent import mcp_server, operations
from proto_db.semantic import semantic
from proto_db.semantic.entities import query_stored
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

PIPELINE = {"from": ["extent", "dc.Rep"], "aggregate": ["sum", ["attr", "pipeline"]]}
FORECAST = {"from": ["extent", "dc.Rep"], "aggregate": ["sum", ["attr", "forecast"]]}
CARLA = {"agent": "carla"}


def _accepted(s, subject: str) -> str:
    [item] = [i for i in s.statements(subject=subject) if i["status"] == "accepted" and i["supersedes"] is not None
              and not any(o["supersedes"] == i["id"] for o in s.statements(subject=subject))]
    return item["id"]


@pytest.fixture(scope="module")
def db():
    """Versions: 1 ``dc_base``; 2 the data; 3 ``dc_won`` (``pipeline`` redefined); 4 ``dc_unit`` (``amount`` gains a
    unit); 5 the defined concepts ``weighted`` (reads the personal ``margin``) and ``forecast`` (sums ``weighted``);
    6 ``forecast`` replaced to sum ``amount``; 7 ``weighted`` retracted; 8 a new meaning of ``margin``."""
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    database = space.new_database("dc")
    database.run(lambda tr: tr.install_module("dc_base"))

    def load(tr):
        s = semantic(tr)
        ann = s.create("dc.Rep", login="ann")
        for amount, stage in (("100", "open"), ("50", "won"), ("7", "lost")):
            s.create("dc.Deal", amount=Decimal(amount), stage=stage, owner=ann, margin=Decimal("0.1"))
    database.run(load)
    database.run(lambda tr: tr.install_module("dc_won"))
    database.run(lambda tr: tr.install_module("dc_unit"))

    def concepts(tr):
        s = semantic(tr)
        s.accept(s.propose("defined_concept", "dc.Deal.weighted", ["*", ["attr", "amount"], ["attr", "margin"]]),
                 reason="the margin a deal brings")
        s.accept(s.propose("defined_concept", "dc.Rep.forecast", ["sum", "deals", ["attr", "weighted"]]),
                 reason="what the rep's deals bring")
    database.run(concepts, attribution=CARLA)
    database.run(lambda tr: semantic(tr).replace(_accepted(semantic(tr), "dc.Rep.forecast"),
                                                 ["sum", "deals", ["attr", "amount"]],
                                                 reason="finance: forecast the amounts, not the margins"),
                 attribution={"agent": "dana", "activity": "review"})
    database.run(lambda tr: semantic(tr).retract(_accepted(semantic(tr), "dc.Deal.weighted"),
                                                 reason="no longer used"), attribution=CARLA)

    def margin_meaning(tr):
        s = semantic(tr)
        s.accept(s.propose("definition", "dc.Deal.margin", {"en": "The company's margin on the deal"}),
                 reason="the margin is the company's")
    database.run(margin_meaning, attribution=CARLA)
    yield database
    space.close()


def _query(db, tree, version=None):
    source = db.new_transaction() if version is None else db.snapshot_at(
        next(entry for entry in db.history() if entry.version == version))
    try:
        return semantic(source).query(tree)
    finally:
        if version is None:
            source.abort()


def _definitions(answer) -> dict:
    return {c["element"]: c for c in answer.get("caveats", ()) if c["kind"] == "definition_changed"}


def _ref(db, version: int) -> str:
    return semantic(db.snapshot_at(next(e for e in db.history() if e.version == version))).version()["ref"]


# -- the program API ------------------------------------------------------------------------------------------

def test_a_module_install_that_redefines_an_aggregate_is_a_caveat_of_a_later_point(db):
    then = _query(db, PIPELINE, version=2)
    now = _query(db, {**PIPELINE, "since": 2})
    assert then["rows"] == [{"sum": Decimal("100")}] and now["rows"] == [{"sum": Decimal("150")}]   # the jump
    found = _definitions(now)
    caveat = found["dc.Rep.pipeline"]
    assert caveat["changed"] == ["expression", "meaning"]
    assert caveat["paths"] == ["/aggregate/1"]
    assert caveat["statements"] == []                       # a module install: no statement explains it
    assert caveat["since"] == {"number": 2, "ref": _ref(db, 2)}
    assert caveat["version"] == now["version"]
    assert list(found) == sorted(found)                     # element order


def test_without_since_or_since_the_version_read_there_is_no_definition_caveat(db):
    assert _definitions(_query(db, PIPELINE)) == {}
    now = _query(db, PIPELINE)
    assert _definitions(_query(db, {**PIPELINE, "since": now["version"]["number"]})) == {}
    assert _definitions(_query(db, {**PIPELINE, "since": now["version"]["ref"]})) == {}
    assert _definitions(_query(db, {**PIPELINE, "since": 4}, version=4)) == {}


def test_a_change_of_an_attribute_the_expression_reads_is_a_caveat_on_that_attribute(db):
    found = _definitions(_query(db, {**PIPELINE, "since": 3}))
    assert list(found) == ["dc.Deal.amount"]                # pipeline itself is unchanged since version 3
    assert found["dc.Deal.amount"]["changed"] == ["unit"]
    assert found["dc.Deal.amount"]["paths"] == ["/aggregate/1"]


def test_a_redefinition_by_a_statement_names_who_changed_it_when_and_why(db):
    found = _definitions(_query(db, {**FORECAST, "since": 5}))
    forecast = found["dc.Rep.forecast"]
    assert forecast["changed"] == ["expression"]
    [replacement] = forecast["statements"]
    assert replacement["kind"] == "defined_concept" and replacement["status"] == "replaced"
    assert replacement["version"] == {"number": 6}
    assert replacement["attribution"] == {"agent": "dana", "activity": "review"}
    assert replacement["reason"] == "finance: forecast the amounts, not the margins"
    assert set(replacement) == {"id", "kind", "status", "version", "attribution", "reason"}


def test_an_element_only_one_catalog_has_is_added_or_removed(db):
    added = _definitions(_query(db, {**FORECAST, "since": 4}))
    assert list(added) == ["dc.Rep.forecast"]
    assert added["dc.Rep.forecast"]["changed"] == ["added"]
    assert [s["status"] for s in added["dc.Rep.forecast"]["statements"]] == ["proposed", "accepted", "replaced"]
    # weighted was read by forecast's expression at version 5 only, and is retracted since
    removed = _definitions(_query(db, {**FORECAST, "since": 5}))
    assert removed["dc.Deal.weighted"]["changed"] == ["removed"]
    assert [(s["status"], s["reason"]) for s in removed["dc.Deal.weighted"]["statements"]] == \
        [("retracted", "no longer used")]
    assert removed["dc.Deal.margin"]["changed"] == ["meaning"]      # read through weighted at version 5


def test_a_selected_path_is_compared_too(db):
    tree = {"from": ["extent", "dc.Rep"], "select": ["login", "pipeline"], "since": 2}
    assert _definitions(_query(db, tree))["dc.Rep.pipeline"]["paths"] == ["/select/1"]


def test_definition_caveats_come_after_the_rule_caveats_in_element_order(db):
    kinds = [c["kind"] for c in _query(db, {**FORECAST, "since": 5})["caveats"]]
    assert kinds == sorted(kinds, key=lambda kind: kind != "rule")
    elements = [c["element"] for c in _query(db, {**FORECAST, "since": 5})["caveats"]
                if c["kind"] == "definition_changed"]
    assert elements == sorted(elements)


@pytest.mark.parametrize("since, message", [
    (9, "later than the version the query reads"),
    ("not base64!", "is not the 'ref' of a version"),
    ("aGVsbG8=", "is not the 'ref' of a version"),
    (True, "a version number from history"),
    (1.5, "a version number from history"),
    (-1, "a version number from history"),
    ("", "a version number from history"),
])
def test_a_since_that_is_no_earlier_version_is_refused(db, since, message):
    with pytest.raises(ProtoValidationError, match=message):
        _query(db, {**PIPELINE, "since": since})


def test_a_since_later_than_an_as_of_point_is_refused(db):
    with pytest.raises(ProtoValidationError, match="later than the version the query reads"):
        _query(db, {**PIPELINE, "since": 4}, version=3)
    with pytest.raises(ProtoValidationError, match="later than the version the query reads"):
        _query(db, {**PIPELINE, "since": _ref(db, 4)}, version=3)


def test_a_since_of_another_database_is_refused(db):
    other_space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        other = other_space.new_database("dc")
        other.run(lambda tr: tr.install_module("dc_base"))
        tr = other.new_transaction()
        ref = semantic(tr).version()["ref"]
        tr.abort()
    finally:
        other_space.close()
    with pytest.raises(ProtoValidationError, match="is not the 'ref' of a version of this database"):
        _query(db, {**PIPELINE, "since": ref})


def test_raw_mode_refuses_since(db):
    snapshot = db.snapshot_at(db.history()[0])
    with pytest.raises(ProtoValidationError, match="without the semantic catalog"):
        query_stored(snapshot, {"from": ["root", "nothing"], "since": 2})
    with pytest.raises(ProtoValidationError, match="without the semantic catalog"):
        operations.query(db, {"from": ["root", "nothing"], "since": 2}, raw=True)
    with pytest.raises(ProtoValidationError, match="without the semantic catalog"):
        operations.check_query(db, {"from": ["root", "nothing"], "since": 2}, raw=True)


def test_an_as_of_point_compares_its_own_catalog_with_since(db):
    point = _query(db, {**PIPELINE, "since": 2}, version=3)          # a series point in the past
    assert point["version"]["number"] == 3
    assert list(_definitions(point)) == ["dc.Rep.pipeline"]          # the unit arrives at version 4, after it
    agent = operations.query(db, {**PIPELINE, "as_of": _ref(db, 3), "since": 2})
    assert [c["element"] for c in agent["caveats"] if c["kind"] == "definition_changed"] == ["dc.Rep.pipeline"]


def test_a_version_before_any_catalog_reads_every_element_as_added(db):
    found = _definitions(_query(db, {**PIPELINE, "since": 0}))
    assert {c["changed"][0] for c in found.values()} == {"added"}
    assert "dc.Rep.pipeline" in found and "dc.Deal.amount" in found


# -- the agent interface ----------------------------------------------------------------------------------------

def test_the_agent_query_gives_the_same_caveat(db):
    answer = operations.query(db, {**PIPELINE, "since": 2})
    [caveat] = [c for c in answer["caveats"] if c["element"] == "dc.Rep.pipeline"]
    program = _definitions(_query(db, {**PIPELINE, "since": 2}))["dc.Rep.pipeline"]
    assert caveat == operations.to_json(program)


def test_the_agent_screens_a_withheld_element_and_keeps_what_history_shows(db):
    program = _definitions(_query(db, {**FORECAST, "since": 5}))
    assert set(program) == {"dc.Deal.margin", "dc.Deal.weighted", "dc.Rep.forecast"}
    agent = {c["element"]: c for c in operations.query(db, {**FORECAST, "since": 5})["caveats"]
             if c["kind"] == "definition_changed"}
    # margin is personal; weighted is gone and read margin: neither is named.  forecast is read today.
    assert set(agent) == {"dc.Rep.forecast"}
    assert agent["dc.Rep.forecast"]["statements"][0]["reason"] == "finance: forecast the amounts, not the margins"


def test_the_agent_redacts_a_statement_history_redacts():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        other = space.new_database("dc")
        other.run(lambda tr: tr.install_module("dc_base"))

        def define(tr):
            s = semantic(tr)
            s.accept(s.propose("defined_concept", "dc.Rep.forecast", ["sum", "deals", ["attr", "amount"]]),
                     reason="the amounts")
        other.run(define, attribution=CARLA)
        other.run(lambda tr: semantic(tr).propose("defined_concept", "dc.Rep.forecast",
                                                  ["sum", "deals", ["attr", "margin"]], reason="the margins"),
                  attribution={"agent": "eve"})
        program = _definitions(_query(other, {**FORECAST, "since": 1}))["dc.Rep.forecast"]
        assert [s["reason"] for s in program["statements"]] == [None, "the amounts", "the margins"]
        [agent] = [c for c in operations.query(other, {**FORECAST, "since": 1})["caveats"]
                   if c["kind"] == "definition_changed"]
        history = {s["id"]: s for s in operations.history(other, "dc.Rep.forecast")["statements"]}
        proposal = agent["statements"][-1]
        assert "reason" not in proposal and proposal["redacted"] == history[proposal["id"]]["redacted"]
        assert proposal["redacted"] == {"reads": {"type_name": "dc.Deal", "name": "margin", "sensitivity": "personal"}}
        assert proposal["attribution"] == {"agent": "eve"} == history[proposal["id"]]["attribution"]
        for statement in agent["statements"][:-1]:
            assert "redacted" not in statement and "redacted" not in history[statement["id"]]
    finally:
        space.close()


def test_check_query_accepts_since_and_refuses_what_query_refuses(db):
    assert operations.check_query(db, {**PIPELINE, "since": 2})["ok"] is True
    with pytest.raises(ProtoValidationError, match="later than the version the query reads"):
        operations.check_query(db, {**PIPELINE, "since": 99})


def test_a_verified_query_reference_takes_since(db):
    tree = {"from": ["extent", "dc.Rep"], "aggregate": ["sum", ["attr", "pipeline"]]}

    def verify(tr):
        s = semantic(tr)
        return s.accept(s.propose("verified_query", "dc.Rep", {"question": "What is the pipeline?", "tree": tree}),
                        reason="the weekly number")
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        other = space.new_database("dc")
        other.run(lambda tr: tr.install_module("dc_base"))
        statement = other.run(verify, attribution=CARLA)
        other.run(lambda tr: tr.install_module("dc_won"))
        answer = operations.query(other, {"verified": statement, "since": 2})
        assert [c["element"] for c in answer["caveats"]] == ["dc.Rep.pipeline"]
        assert answer["trust"]["basis"] == "verified"
    finally:
        space.close()


def test_the_mcp_query_description_tells_about_since(db):
    assert "\"since\"" in mcp_server._QUERY_HELP and "definition_changed" in mcp_server._QUERY_HELP
    assert "\"since\"" not in mcp_server._BASELINE_QUERY_HELP        # the experiment's baseline text is unchanged
