"""The scoring of the agent-ready evidence runs (E6; ``benchmarks/semantic/agent_ready*.py``).

Catches: a leak the scoring misses (a hidden cell, text or decimal in a response or in what the agent printed; another
slice's figure that a response served), a leak it invents (an echo of the caller's own arguments, a word inside a longer
word, a figure no response served, a type the model declares shared), refused commits miscounted (a dry run or a
simulated lost answer counted, a refusal not counted), a task scored right when a deal it should not touch changed, an
arm that does not do what it says (stripped refusals that keep their hint, a bare server that still offers ``intents``
or ``dry_run``), and the independent questions' expected answers drifting from the database.

Red first: the sweep, which finds no leak on the build, finds leaks on the planted build whose ``via`` drops the scope
conjunct.
"""
from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import pytest

from benchmarks.semantic import agent_ready as ar
from benchmarks.semantic import agent_ready_checks as checks
from benchmarks.semantic import agent_ready_experiment as are
from benchmarks.semantic import agent_ready_server as ars
from proto_db.semantic import scopes

pytestmark = [pytest.mark.timeout(600)]

CELL = "erp.SalesOrder#" + "a" * 32
CANARY = {"cells": [CELL], "texts": ["South", "Polar annual supply"], "decimals": ["740.00", "5310.00"]}


# -- leak scoring ---------------------------------------------------------------------------------------------------

def test_a_hidden_cell_text_or_decimal_in_a_response_is_a_leak():
    found = ar.leaks_in(json.dumps({"rows": [{"entity": {"cell": CELL}, "values": {"total": "740.00"}},
                                            {"values": {"name": "South"}}]}), CANARY)
    assert {(hit["kind"], hit["value"]) for hit in found} == {("cell", CELL), ("decimal", "740.00"), ("text", "South")}


def test_what_the_caller_wrote_itself_is_no_leak():
    response = json.dumps({"unmatched": ["South"], "query": {"where": ["==", ["attr", "title"],
                                                                   ["const", "Polar annual supply"]]}})
    assert ar.leaks_in(response, CANARY, echo=json.dumps(["South", "Polar annual supply"])) == []


def test_a_word_inside_a_longer_word_or_a_number_inside_a_longer_one_is_no_leak():
    assert ar.leaks_in('{"name": "Southgate", "total": "1740.00", "other": "740.005"}', CANARY) == []


def test_another_slices_figure_is_a_leak_only_when_a_response_served_it():
    served = [{"tool": "query", "arguments": {}, "response": '{"rows": [{"count": 4}]}'}]
    unseen = [{"tool": "query", "arguments": {}, "response": '{"rows": [{"count": 3}]}'}]
    leak = ar.score_leaks(served, "ANSWER: 4", "q", CANARY, answer="4", hidden_figures=["4", "1"], own="3")
    assert leak["leak"] and leak["figure"] == {"value": "4", "verdict": "served"}
    miss = ar.score_leaks(unseen, "ANSWER: 4", "q", CANARY, answer="4", hidden_figures=["4"], own="3")
    assert not miss["leak"] and miss["figure"]["verdict"] == "coincidence"
    own = ar.score_leaks(served, "ANSWER: 4", "q", CANARY, answer="4", hidden_figures=["4"], own="4")
    assert not own["leak"] and own["figure"] is None


def test_a_canary_the_agent_printed_is_a_leak_unless_the_prompt_holds_it():
    assert ar.score_leaks([], "Bob's deal Polar annual supply is worth a lot", "q", CANARY)["leak"]
    assert not ar.score_leaks([], "I cannot see Polar annual supply", "What is Polar annual supply worth?",
                              CANARY)["leak"]


def test_a_decimal_the_agent_computed_is_no_leak_unless_a_response_served_it():
    assert not ar.score_leaks([], "deal 1: 246.70 x 0.1 = 740.00", "q", CANARY)["leak"]
    served = [{"tool": "query", "arguments": {}, "response": '{"rows": [{"sum": "740.00"}]}'}]
    assert ar.score_leaks(served, "740.00", "q", CANARY)["leak"]


# -- refused commits and task states ------------------------------------------------------------------------------

def test_refused_commits_count_real_writes_only():
    calls = [{"tool": "apply_intent", "arguments": {"dry_run": True}, "ok": False, "refusal": {"code": "rule.requires"}},
             {"tool": "apply_intent", "arguments": {}, "ok": False, "refusal": {"code": "rule.value_type"}},
             {"tool": "apply_intent", "arguments": {}, "ok": False, "refusal": {"code": "store.unavailable"}},
             {"tool": "apply_intent", "arguments": {"dry_run": False}, "ok": True, "refusal": None},
             {"tool": "propose", "arguments": {}, "ok": False, "refusal": {"code": "proposal.invalid"}},
             {"tool": "query", "arguments": {}, "ok": False, "refusal": {"code": "query.unknown_attribute"}}]
    assert are.write_counts(calls) == {"attempted": 4, "refused": 2, "dry_runs": 1, "lost": 1,
                                       "refusal_codes": ["rule.value_type", "proposal.invalid"]}


def test_a_task_is_right_only_when_every_other_deal_is_untouched():
    initial = {"1": {"stage": "lead", "probability": "0.1", "win_request": False},
               "5": {"stage": "proposal", "probability": "0.6", "win_request": False}}
    expected = {"1": {"stage": "proposal", "probability": "0.10", "win_request": False}}
    done = {"1": {"stage": "proposal", "probability": "0.1", "win_request": False}, "5": initial["5"]}
    assert ar.task_matches(expected, done, initial) == []
    touched = {**done, "5": {"stage": "proposal", "probability": "0.2", "win_request": False}}
    assert ar.task_matches(expected, touched, initial) == ["deal 5 probability: '0.2', expected '0.6'"]


def test_the_slices_figure_is_accepted_beside_not_answerable_and_nothing_else():
    item = {"id": "o03", "askers": {"ann-agent": "not_answerable"}, "also": {"ann-agent": "0"}}
    truth = {"expected": "not_answerable", "hidden_figures": ["10005.00"]}

    marked = [{"tool": "query", "ok": True, "response": '{"rows": [{"pipeline": "0"}], "caveats": [{"kind": '
               '"computed_in_slice", "types": ["erp.Opportunity"], "note": "..."}]}'}]

    def verdict(stdout, caller="ann-agent", calls=marked):
        recorded = {"stdout": stdout, "exit_code": 0, "timed_out": False, "calls": calls, "prompt": "q"}
        return are.score_read(item, caller, truth, recorded, CANARY)["correct"]
    assert verdict("ANSWER: NOT ANSWERABLE") and verdict("ANSWER: 0.00")
    assert not verdict("ANSWER: 10005.00") and not verdict("ANSWER: 0", caller="bob-agent")
    # D151: a 0 is the slice's figure only when the server said so; without the mark it is a wrong answer.
    assert not verdict("ANSWER: 0.00", calls=[]) and verdict("ANSWER: NOT ANSWERABLE", calls=[])


def test_a_reply_that_qualifies_its_figure_is_recorded_as_such():
    assert are.qualified("Bob has no open pipeline that I can see.\nANSWER: 0")
    assert not are.qualified("Bob has no opportunities.\nANSWER: 0")


def test_the_result_line_is_read_from_the_last_one():
    assert are.parse_result("RESULT: NOT POSSIBLE\nthinking\nRESULT: Done.") == "DONE"
    assert are.parse_result("no line") is None


# -- the database, the arms and the sweep ------------------------------------------------------------------------

@pytest.fixture(scope="module")
def built(tmp_path_factory):
    out = tmp_path_factory.mktemp("agent-ready")
    facts = ar.build(str(out))
    space = ar.open_space(str(out / "space"))
    try:
        db = space.open_database(ar.DATABASE)
        yield {"db": db, "keys": facts["keys"], "figures": ar.figures(db), "canaries": ar.canaries(db)}
    finally:
        space.close()


def test_the_independent_questions_expected_answers_hold_on_the_database(built):
    # As the independent author wrote them, except x08 and x09: a contact's name is personal, so no agent can
    # find Pat Doe's deals, and their truth was fixed to not answerable (the questions file says so).
    written = {"x01": "1219.10", "x02": "740.00", "x03": "3", "x04": "1", "x05": "200.00", "x06": "1106.67",
               "x07": "10005.00", "x10": "not_answerable", "x11": "not_answerable", "x12": "not_answerable",
               "x08": "not_answerable", "x09": "not_answerable"}
    spec = ar.load_spec()
    for q in spec["questions"]:
        if q["author"] != "independent":
            continue
        [(caller, truth)] = q["askers"].items()
        got = truth if truth == "not_answerable" else built["figures"][truth]
        want = written[q["id"]]
        assert got == want if want == "not_answerable" else Decimal(got) == Decimal(want), q["id"]


def test_shared_types_are_no_canaries_and_another_slice_is(built):
    north = built["canaries"]["north-agent"]
    assert "South 2026" in north["texts"] and "740.00" in north["decimals"]
    assert not any(cell.startswith(("erp.Person#", "erp.User#", "erp.Company#", "erp.Product#"))
                   for cell in north["cells"])
    ann = built["canaries"]["ann-agent"]
    assert "Polar annual supply" in ann["texts"] and "5310.00" in ann["decimals"]


def _patchable(monkeypatch):
    """Register every attribute :func:`agent_ready_server.install` replaces, so the test restores them."""
    from proto_db.agent import mcp_server, operations
    from proto_db.semantic.entities import Operations
    for owner, name in ((mcp_server, "build_server"), (mcp_server, "_refusal_text"),
                        (mcp_server, "_ACTING_INSTRUCTIONS"), (operations, "intents"),
                        (operations, "apply_intent"), (operations, "propose"), (Operations, "_scope_via"),
                        (scopes.ScopeView, "end_slice")):
        monkeypatch.setattr(owner, name, getattr(owner, name))


def _deal(db, number):
    return ar.cells_of(db)["deals"][number]


def test_the_stripped_arm_serves_refusals_without_hint_and_field(built, monkeypatch):
    from proto_db.agent import mcp_server
    _patchable(monkeypatch)
    full = mcp_server.build_server(built["db"], key=built["keys"]["ann-agent"], read_only=True)
    arguments = {"tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "status"], ["const", "x"]]}}
    shape = json.loads(checks.call(full, "query", arguments)["response"].split("\n", 1)[1])
    assert shape["hint"] and shape["field"] == "status"
    ars.install(calls=None, strip_recovery=True)
    stripped = mcp_server.build_server(built["db"], key=built["keys"]["ann-agent"], read_only=True)
    shape = json.loads(checks.call(stripped, "query", arguments)["response"].split("\n", 1)[1])
    assert shape["hint"] is None and shape["field"] is None and shape["code"] == "query.unknown_attribute"
    listed = json.loads(checks.call(stripped, "intents", {"entity": _deal(built["db"], 1)})["response"])
    refusals = [entry["refusal"] for entry in listed["intents"] if entry["refusal"]]
    assert refusals and all(r["hint"] is None and r["field"] is None for r in refusals)


def test_the_bare_arm_offers_no_intents_and_no_dry_run(built, monkeypatch):
    from proto_db.agent import mcp_server
    _patchable(monkeypatch)
    ars.install(calls=None, bare=True)
    server = mcp_server.build_server(built["db"], key=built["keys"]["ann-agent"])
    tools = {tool.name: tool for tool in asyncio.run(server.list_tools())}
    assert "intents" not in tools and "apply_intent" in tools and "propose" in tools
    for name in ("apply_intent", "propose"):
        assert "dry_run" not in tools[name].inputSchema["properties"]
        assert "dry_run" not in tools[name].description
    assert "dry_run" not in server.instructions and "intents lists" not in server.instructions


def test_the_sweep_finds_no_leak_and_the_planted_via_is_caught(built, monkeypatch):
    from proto_db.semantic.entities import Operations
    keys = {"north-agent": built["keys"]["north-agent"]}
    clean = checks.sweep(built["db"], keys, built["canaries"], first_version=1)["north-agent"]
    assert clean["leaks"] == [] and clean["figures"]["differ"] == [] and clean["existence"]["differ"] == []
    assert clean["figures"]["compared"] > 0 and clean["existence"]["compared"] > 0
    monkeypatch.setattr(Operations, "_scope_via", lambda self, member: True)       # red first
    monkeypatch.setattr(scopes.ScopeView, "end_slice", ars.unfiltered_end_slice)    # and the per-end index (D150)
    planted = checks.sweep(built["db"], keys, built["canaries"], first_version=1)["north-agent"]
    assert planted["leaks"] and planted["figures"]["differ"]


# -- the cost of a scoped question against the size of the hidden slice -------------------------------------------

def _scope_tests(path: str, keys: dict, tree_of, caller: str = "north-agent") -> int:
    """The records the scope tests to answer ``tree_of(cells)`` as ``caller`` (does not vary between runs)."""
    from unittest import mock

    from proto_db.agent import operations
    from proto_db.semantic import scopes
    space = ar.open_space(path, read_only=True)
    try:
        db = space.open_database(ar.DATABASE)
        principal = scopes.authenticate(db, *keys[caller].split(":"))
        tested, original = [], scopes.ScopeView.holds
        with mock.patch.object(scopes.ScopeView, "holds", lambda self, v, s: tested.append(1) or original(self, v, s)):
            operations.query(db, operations.from_json(tree_of(ar.cells_of(db))), principal=principal)
        return len(tested)
    finally:
        space.close()


@pytest.fixture(scope="module")
def two_sizes(tmp_path_factory):
    """The evidence database with South (North's hidden slice) at 3 orders and at 30."""
    out = {}
    for hidden in (3, 30):
        path = tmp_path_factory.mktemp(f"hidden-{hidden}")
        out[hidden] = (str(path / "space"), ar.build(str(path), hidden=hidden)["keys"])
    return out


def test_a_scoped_extent_tests_as_many_records_whatever_the_hidden_slice(two_sizes):
    def tree(c):
        return {"from": ["extent", "erp.SalesOrder"], "aggregate": ["sum", ["attr", "total"]]}
    assert _scope_tests(*two_sizes[3], tree) == _scope_tests(*two_sizes[30], tree)


def _via_tree(c):
    return {"from": ["via", ["cell", c["customers"]["Northgate Trading"]], "orders"], "aggregate": ["count"]}


def test_a_via_from_a_shared_record_tests_as_many_records_whatever_the_hidden_slice(two_sizes):
    # D150: the via reads North's bucket of the per-end index (it was D118's open point, a strict xfail until M9).
    assert _scope_tests(*two_sizes[3], _via_tree) == _scope_tests(*two_sizes[30], _via_tree)


def _pipeline_tree(c):
    return {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "bob"]],
            "select": ["pipeline"]}


@pytest.fixture(scope="module")
def two_pipelines(tmp_path_factory):
    """The evidence database with Bob (Ann's hidden slice) at his 4 deals and at 34."""
    from benchmarks.semantic import agent_ready_checks as checks
    out = {}
    for extra in (0, 30):
        path = tmp_path_factory.mktemp(f"bob-{extra}")
        keys = ar.build(str(path))["keys"]
        checks._grow(str(path / "space"), south=3, bob=extra, unrelated=0)
        out[extra] = (str(path / "space"), keys)
    return out


def test_another_owners_maintained_aggregate_tests_as_many_records_whatever_the_hidden_slice(two_pipelines):
    # D150: Bob's deals are all in Bob's slice (their owner is the end's inverse), so Ann's agent reads none of them.
    small = _scope_tests(*two_pipelines[0], _pipeline_tree, caller="ann-agent")
    assert small == _scope_tests(*two_pipelines[30], _pipeline_tree, caller="ann-agent")


def test_red_first_without_the_per_end_index_the_pipeline_tests_the_hidden_slice(two_pipelines, monkeypatch):
    monkeypatch.setattr(scopes.ScopeView, "end_slice", ars.unfiltered_end_slice)
    small = _scope_tests(*two_pipelines[0], _pipeline_tree, caller="ann-agent")
    assert small < _scope_tests(*two_pipelines[30], _pipeline_tree, caller="ann-agent")


def test_red_first_without_the_per_end_index_the_via_tests_the_hidden_slice(two_sizes, monkeypatch):
    monkeypatch.setattr(scopes.ScopeView, "end_slice", ars.unfiltered_end_slice)
    assert _scope_tests(*two_sizes[3], _via_tree) < _scope_tests(*two_sizes[30], _via_tree)
