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
from proto_db.semantic import rules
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


def _in_force(s, subject: str) -> str:
    from proto_db.semantic.statements import in_force
    [item] = in_force(s.statements(subject=subject))
    return item["id"]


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
    # what took effect only: the proposal of version 5 changed nothing (fix round 1, M2)
    assert [s["status"] for s in added["dc.Rep.forecast"]["statements"]] == ["accepted", "replaced"]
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
    # forecast summed the personal margin from version 3 to version 4; today it sums the amounts.  The acceptance of
    # version 3 states an expression that reads margin: history redacts it, and so does the caveat.
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        other = space.new_database("dc")
        other.run(lambda tr: tr.install_module("dc_base"))

        def define(tr):
            s = semantic(tr)
            s.accept(s.propose("defined_concept", "dc.Rep.forecast", ["sum", "deals", ["attr", "amount"]]),
                     reason="the amounts")
        other.run(define, attribution=CARLA)
        other.run(lambda tr: semantic(tr).replace(_accepted(semantic(tr), "dc.Rep.forecast"),
                                                  ["sum", "deals", ["attr", "margin"]], reason="the margins"),
                  attribution={"agent": "eve"})
        other.run(lambda tr: semantic(tr).replace(_in_force(semantic(tr), "dc.Rep.forecast"),
                                                  ["sum", "deals", ["attr", "amount"]], reason="back to the amounts"),
                  attribution=CARLA)
        program = _definitions(_query(other, {**FORECAST, "since": 1}))["dc.Rep.forecast"]
        assert [s["reason"] for s in program["statements"]] == ["the amounts", "the margins", "back to the amounts"]
        [agent] = [c for c in operations.query(other, {**FORECAST, "since": 1})["caveats"]
                   if c["kind"] == "definition_changed"]
        history = {s["id"]: s for s in operations.history(other, "dc.Rep.forecast")["statements"]}
        margins = agent["statements"][1]
        assert "reason" not in margins and margins["redacted"] == history[margins["id"]]["redacted"]
        assert margins["redacted"] == {"reads": {"type_name": "dc.Deal", "name": "margin", "sensitivity": "personal"}}
        assert margins["attribution"] == {"agent": "eve"} == history[margins["id"]]["attribution"]
        for statement in (agent["statements"][0], agent["statements"][2]):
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


# -- fix round 1: regressions of the review's findings -----------------------------------------------------------

def _space(*modules):
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    database = space.new_database("x")
    for name in modules:
        database.run(lambda tr, name=name: tr.install_module(name))
    return space, database


def test_c1_a_new_default_and_i1_a_new_python_implementation_are_caveats():
    space, other = _space("dcd_base")
    try:
        def load(tr):
            s = semantic(tr)
            rep = s.create("dcd.Rep", login="a")
            s.create("dcd.Deal", amount=Decimal(10), owner=rep)          # the stage is the default
        other.run(load)                                                    # version 2
        other.run(lambda tr: tr.install_module("dcd_v2"))                  # version 3
        pipeline = _query(other, {"from": ["extent", "dcd.Rep"], "aggregate": ["sum", ["attr", "pipeline"]],
                                  "since": 2})
        assert pipeline["rows"] == [{"sum": Decimal("0")}]               # a sum over no member is 0
        assert _definitions(pipeline)["dcd.Deal.stage"]["changed"] == ["default"]
        pyval = _query(other, {"from": ["extent", "dcd.Deal"], "aggregate": ["sum", ["attr", "pyval"]], "since": 2})
        assert pyval["rows"] == [{"sum": Decimal("30")}]
        assert _definitions(pyval)["dcd.Deal.pyval"]["changed"] == ["provenance"]
    finally:
        space.close()


def test_governance_a_promotion_to_required_and_a_new_sensitivity_give_no_caveat():
    # Fix round 2: who may read a value, how it is presented and whether writes are checked are governance, not
    # definition (D105): a promotion to required, a new sensitivity, a certification, a deprecation and a caveat note
    # change neither what amount means nor which members a query counts.
    space, other = _space("dcd_base")
    try:
        def load(tr):
            s = semantic(tr)
            rep = s.create("dcd.Rep", login="a")
            s.create("dcd.Deal", amount=Decimal(10), stage="open", owner=rep)
        other.run(load)                                                    # version 2
        other.run(lambda tr: semantic(tr).promote("dcd.Deal.stage", reason="every deal has a stage"),
                  attribution=CARLA)
        other.run(lambda tr: tr.install_module("dcd_gov"))
        tr = other.new_transaction()
        try:
            stage, amount = (next(a for a in semantic(tr).describe("dcd.Deal")["attributes"] if a["name"] == name)
                             for name in ("stage", "amount"))
        finally:
            tr.abort()
        assert stage["required"] is True and amount["sensitivity"] == "secret"     # the changes did happen
        tree = {"from": ["extent", "dcd.Deal"], "where": ["==", ["attr", "stage"], ["const", "open"]],
                "aggregate": ["sum", ["attr", "amount"]], "since": 2}
        assert _definitions(_query(other, tree)) == {}
    finally:
        space.close()


def test_governance_an_index_and_an_on_delete_give_no_caveat():
    # A module may not add an index to, or change the on_delete of, a composed element (both are structural at
    # composition), so the comparison is checked on two catalogs that differ only there (fix round 2 ruling).
    from proto_db.semantic.rules import definition_changes
    stage = {"name": "stage", "kind": "field", "value_type": "str", "values": ["open", "won"]}
    owner = {"name": "owner", "target": "t.R", "cardinality": "one", "inverse_cardinality": "many"}
    before = {"entities": {"t.T": {"attributes": [stage, owner]}, "t.R": {"attributes": []}}}
    after = {"entities": {"t.T": {"attributes": [{**stage, "indexed": True}, {**owner, "on_delete": "cascade"}]},
                          "t.R": {"attributes": []}}}
    tree = {"from": ["extent", "t.T"], "where": ["==", ["attr", "stage"], ["const", "open"]],
            "group_by": [["attr", "owner"]], "aggregate": ["count"]}
    assert definition_changes(after, before, ["t.T"], tree, {}, {}) == []
    unknown = {"entities": {"t.T": {"attributes": [{**stage, "unknown_allowed": True}, owner]},
                            "t.R": {"attributes": []}}}
    assert [c.changed for c in definition_changes(unknown, before, ["t.T"], tree, {}, {})] == [["unknown_allowed"]]


def test_c1_a_presentation_change_and_a_rename_give_no_caveat():
    from proto_db.semantic.rules import definition_changes
    element = {"name": "amount", "kind": "field", "value_type": "decimal", "meaning": "m", "provenance": ["a"]}
    renamed = {**element, "name": "total", "aliases": ["amount"], "storage": "amount", "label": {"en": "Total"},
               "help": {"en": "h"}, "synonyms": ["sum"], "examples": [1], "group": "g", "order": 1,
               "provenance": ["a", "b"]}
    before = {"entities": {"t.T": {"attributes": [element]}}}
    after = {"entities": {"t.T": {"attributes": [renamed]}}}
    tree = {"from": ["extent", "t.T"], "aggregate": ["sum", ["attr", "total"]]}
    assert definition_changes(after, before, ["t.T"], tree, {}, {}) == []
    unknown = {"entities": {"t.T": {"attributes": [{**renamed, "future_field": True}]}}}
    [change] = definition_changes(unknown, before, ["t.T"], tree, {}, {})
    assert change.changed == ["future_field"]                    # a field not listed counts (fail closed)


def test_i2_a_subtype_s_own_restatement_is_compared_and_named_on_the_subtype():
    space, other = _space("dcs_base")
    try:
        def load(tr):
            s = semantic(tr)
            s.create("dcs.Deal", amount=Decimal(1))
            s.create("dcs.Big", amount=Decimal(2))
        other.run(load)
        other.run(lambda tr: tr.install_module("dcs_v2"))
        tree = {"from": ["extent", "dcs.Deal"], "aggregate": ["sum", ["attr", "score"]], "since": 2}
        answer = _query(other, tree)
        assert answer["rows"] == [{"sum": Decimal("21")}]
        assert {e: c["changed"] for e, c in _definitions(answer).items()} == {"dcs.Big.score": ["expression"]}
        narrowed = _definitions(_query(other, {**tree, "of_type": "dcs.Big"}))
        assert list(narrowed) == ["dcs.Big.score"]
    finally:
        space.close()


def test_i3_the_roles_of_a_via_origin_are_compared():
    space, other = _space("dc_base")
    try:
        rep = other.run(lambda tr: semantic(tr).create("dc.Rep", login="ann"))

        def redefine(tr):
            s = semantic(tr)
            s.accept(s.propose("definition", "dc.Rep.deals", {"en": "only the deals the rep closed"}),
                     reason="redefined")
        other.run(redefine, attribution=CARLA)
        tree = {"from": ["via", ["cell", rep.name], "deals"], "aggregate": ["sum", ["attr", "amount"]], "since": 2}
        caveat = _definitions(_query(other, tree))["dc.Rep.deals"]
        assert caveat["changed"] == ["meaning"] and caveat["paths"] == ["/from/2"]
        assert [s["reason"] for s in caveat["statements"]] == ["redefined"]
    finally:
        space.close()


def test_i4_a_transaction_s_pending_install_is_compared_with_its_base():
    space, other = _space("dc_base")
    try:
        def load(tr):
            s = semantic(tr)
            ann = s.create("dc.Rep", login="ann")
            for amount, stage in (("100", "open"), ("50", "won")):
                s.create("dc.Deal", amount=Decimal(amount), stage=stage, owner=ann)
        other.run(load)
        tr = other.new_transaction()
        try:
            s = semantic(tr)
            base = s.version()
            assert _definitions(s.query({**PIPELINE, "since": base["number"]})) == {}      # nothing pending yet
            tr.install_module("dc_won")
            for since in (base["number"], base["ref"]):
                answer = s.query({**PIPELINE, "since": since})
                assert answer["rows"] == [{"sum": Decimal("150")}]
                caveat = _definitions(answer)["dc.Rep.pipeline"]
                assert caveat["changed"] == ["expression", "meaning"] and caveat["statements"] == []
                assert caveat["since"] == caveat["version"] == base
        finally:
            tr.abort()
    finally:
        space.close()


def test_m1_a_value_meaning_is_a_note_not_a_definition():
    # Documented limit (D105): the meaning of one value (value_meaning, Type.attr=value) is a note, outside the
    # composed element, so it is neither compared nor listed.
    space, other = _space("dc_base")
    try:
        def state(tr):
            s = semantic(tr)
            s.accept(s.propose("value_meaning", "dc.Deal.stage=won", {"en": "invoiced, not signed"}), reason="r")
        other.run(state, attribution=CARLA)
        tree = {"from": ["extent", "dc.Deal"], "where": ["==", ["attr", "stage"], ["const", "won"]],
                "aggregate": ["count"], "since": 1}
        assert _definitions(_query(other, tree)) == {}
    finally:
        space.close()


def test_m3_a_verified_query_does_not_fix_since():
    space, other = _space("dc_base")
    try:
        with pytest.raises(ProtoValidationError, match="does not fix 'since'"):
            other.run(lambda tr: semantic(tr).propose("verified_query", "dc.Rep", {
                "question": "What is the pipeline?", "tree": {**PIPELINE, "since": 0}}))
    finally:
        space.close()


def test_m4_the_agent_judges_a_renamed_element_at_since_by_its_old_name(monkeypatch):
    from proto_db.agent.operations import _definition_screen, _Strictest, _Withholding
    now = {"entities": {"t.T": {"attributes": [{"name": "total", "kind": "field", "aliases": ["note"]}]}}}
    then = {"entities": {"t.T": {"attributes": [{"name": "note", "kind": "field", "sensitivity": "personal"}]}}}
    monkeypatch.setattr(operations, "_stored_model", lambda snapshot: then)

    class FakeDb:
        def snapshot_at(self, ref):
            return None
    screen = _definition_screen(FakeDb(), None, _Strictest(_Withholding(now)))
    caveat = {"kind": "definition_changed", "element": "t.T.total", "since": {"number": 1, "ref": "r"},
              "version": {"number": 2, "ref": "s"}, "changed": ["sensitivity"], "paths": ["/where"],
              "statements": []}
    assert screen(caveat) is None                       # personal at 'since' under its old name: never named
    then["entities"]["t.T"]["attributes"][0]["sensitivity"] = "internal"
    screen = _definition_screen(FakeDb(), None, _Strictest(_Withholding(now)))
    assert screen(caveat) == caveat


def test_m5_a_qualified_definition_on_a_subtype_s_inherited_copy_is_compared():
    space, other = _space("dcs_base")
    try:
        other.run(lambda tr: semantic(tr).create("dcs.Big", amount=Decimal(2)))

        def qualify(tr):
            s = semantic(tr)
            s.accept(s.propose("definition", "dcs.Big.score", {"en": "the retail score"},
                               qualifiers={"business_unit": "retail"}), reason="retail")
        other.run(qualify, attribution=CARLA)
        tree = {"from": ["extent", "dcs.Deal"], "aggregate": ["sum", ["attr", "score"]], "since": 2}
        found = _definitions(_query(other, tree))
        assert {e: c["changed"] for e, c in found.items()} == {"dcs.Big.score": ["qualified_definitions"]}
        assert [s["reason"] for s in found["dcs.Big.score"]["statements"]] == ["retail"]
    finally:
        space.close()


# -- fix round 3 (re-review R-C1, R-I1) ------------------------------------------------------------------------

AMOUNT_N = {"from": ["extent", "dcn.Deal"], "aggregate": ["sum", ["attr", "amount"]]}
PYSCORE_N = {"from": ["extent", "dcn.Deal"], "aggregate": ["sum", ["attr", "pyscore"]]}


def _new_space():
    space, other = _space("dcn_base")
    other.run(lambda tr: semantic(tr).create("dcn.Deal", amount=Decimal(5)))
    return space, other


def test_rc1_an_empty_subtype_added_gives_no_caveat():
    space, other = _new_space()
    try:
        since = other.history()[0].version
        other.run(lambda tr: tr.install_module("dcn_sub"))
        for tree in (AMOUNT_N, PYSCORE_N, {"from": ["extent", "dcn.Big"], "aggregate": ["sum", ["attr", "amount"]]}):
            answer = _query(other, {**tree, "since": since})
            assert _definitions(answer) == {}, tree
    finally:
        space.close()


def test_rc1_an_empty_subtype_removed_gives_no_caveat():
    # No module can be uninstalled, so the removal is the same pair of catalogs read the other way round.
    space, other = _new_space()
    try:
        before = other.history()[0]
        other.run(lambda tr: tr.install_module("dcn_sub"))
        after = other.history()[0]
        models = [semantic(other.snapshot_at(entry))._verified() for entry in (before, after)]
        for tree in (AMOUNT_N, PYSCORE_N):
            assert rules.definition_changes(models[0], models[1], ["dcn.Deal"], tree, {}, {}) == []
            assert rules.definition_changes(models[1], models[0], ["dcn.Deal"], tree, {}, {}) == []
    finally:
        space.close()


def test_rc1_a_subtype_that_restates_amount_gives_a_caveat_on_the_subtype():
    space, other = _new_space()
    try:
        since = other.history()[0].version
        other.run(lambda tr: tr.install_module("dcn_rich"))
        answer = _query(other, {**AMOUNT_N, "since": since})
        assert {e: c["changed"] for e, c in _definitions(answer).items()} == {"dcn.Rich.amount": ["unit"]}
        before = other.snapshot_at(next(e for e in other.history() if e.version == since))
        then, now = semantic(before)._verified(), semantic(other.snapshot_at(other.history()[0]))._verified()
        [removed] = rules.definition_changes(then, now, ["dcn.Deal"], AMOUNT_N, {}, {})
        assert (removed.element, removed.changed) == ("dcn.Rich.amount", ["unit"])
    finally:
        space.close()


def test_ri1_a_label_on_a_python_computed_gives_no_caveat():
    space, other = _new_space()
    try:
        since = other.history()[0].version

        def label(tr):
            s = semantic(tr)
            s.accept(s.propose("pref_label", "dcn.Deal.pyscore", {"en": "Score"}), reason="label")
        other.run(label, attribution=CARLA)
        answer = _query(other, {**PYSCORE_N, "since": since})
        assert answer["rows"] == [{"sum": Decimal("10")}]
        assert _definitions(answer) == {}
    finally:
        space.close()


def test_ri1_a_python_computed_still_compares_its_module_entries():
    element = {"name": "x", "kind": "computed", "languages": ["python"]}
    assert rules.definition_of({**element, "provenance": ["m1", "stmt#" + "0" * 32]}) == \
        rules.definition_of({**element, "provenance": ["m1"]})
    assert rules.definition_of({**element, "provenance": ["m1", "m2"]}) != \
        rules.definition_of({**element, "provenance": ["m1"]})


# -- fix round 4 (re-review 2, R2-I1): a subtype under a restating parent --------------------------------------

SCORE_M = {"from": ["extent", "dcm.A"], "aggregate": ["sum", ["attr", "score"]]}


def _mid_catalogs(module_name):
    space, other = _space("dcm_base")
    other.run(lambda tr: (semantic(tr).create("dcm.A", amount=Decimal(1)),
                          semantic(tr).create("dcm.B", amount=Decimal(2))))
    before = other.history()[0]
    other.run(lambda tr: tr.install_module(module_name))
    after = other.history()[0]
    models = [semantic(other.snapshot_at(entry))._verified() for entry in (before, after)]
    return space, other, before.version, models


@pytest.mark.parametrize("module_name, leaf", [("dcm_leaf", "dcm.C"), ("dcm_mi1", "dcm.D"), ("dcm_mi2", "dcm.E")])
def test_r2i1_an_empty_subtype_under_a_restating_parent_gives_no_caveat(module_name, leaf):
    space, other, since, (then, now) = _mid_catalogs(module_name)
    try:
        [copy] = [e for e in now["entities"][leaf]["attributes"] if e["name"] == "score"]
        assert copy["inherited_from"] == "dcm.A" and "10" in repr(copy["expression"])   # B's copy, A's name
        answer = _query(other, {**SCORE_M, "since": since})
        assert answer["rows"] == [{"sum": Decimal("21")}]
        assert _definitions(answer) == {}
        assert rules.definition_changes(now, then, ["dcm.A"], SCORE_M, {}, {}) == []      # added
        assert rules.definition_changes(then, now, ["dcm.A"], SCORE_M, {}, {}) == []      # removed
    finally:
        space.close()


def test_r2i1_a_subtype_that_restates_again_under_a_restating_parent_gives_a_caveat():
    space, other, since, (then, now) = _mid_catalogs("dcm_rich")
    try:
        answer = _query(other, {**SCORE_M, "since": since})
        assert {e: c["changed"] for e, c in _definitions(answer).items()} == {"dcm.F.score": ["expression"]}
        [removed] = rules.definition_changes(then, now, ["dcm.A"], SCORE_M, {}, {})
        assert (removed.element, removed.changed) == ("dcm.F.score", ["expression"])
    finally:
        space.close()
