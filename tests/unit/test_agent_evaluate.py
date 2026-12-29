"""The operator's evaluation of an agent against the model's verified queries (Task 22j; decision D98).

Catches: a ground truth that is not the verified query's answer at the version evaluated (the current version used
for a pinned one, a replacement applied before it was written, a retracted query taken as a truth); a comparison that
is not exact (by similarity, by text where a decimal or a date is equal, by case on a cell name) or that treats a
NOT ANSWERABLE declaration other than the agent experiment does; a second definition of "correct" beside the
harness's; an agent's tree judged without being run again, or on another version; a usage log that does not hold the
trees and the trust an evaluation needs; a report that does not notice that its inputs changed or that a verdict was
edited; an evaluation offered as an agent tool.
"""
from __future__ import annotations

import asyncio
import json
import os

import pytest

from proto_db import FileStorage, ObjectSpace
from proto_db.agent import evaluate as ev
from proto_db.agent import operations
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from tests.support.semantic_statements import accepted, ann
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ORDER = "acme.sales.Order"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database


@pytest.fixture
def loaded(db):
    return _load(db)


def _orders(loaded) -> list:
    return ["via", ["cell", loaded["company"].name], "orders"]


def _verify_set(db, loaded) -> dict:
    """Four verified queries (a count, a date, a cell, one with a date parameter) and their ids."""
    orders = _orders(loaded)
    queries = {
        "count": {"question": "How many orders?", "tree": {"from": orders, "aggregate": ["count"]}},
        "total": {"question": "What do all orders amount to?",
                  "tree": {"from": orders, "aggregate": ["sum", ["attr", "total"]]}},
        "latest": {"question": "When was the latest order?",
                   "tree": {"from": orders, "aggregate": ["max", ["attr", "date"]]}},
        "biggest": {"question": "Which order has the highest number?",
                    "tree": {"from": orders, "order_by": [[["attr", "number"], "desc"]], "limit": 1,
                             "select": ["number"]}},
        "since": {"question": "How many orders since a date?", "parameters": {"since": "date"},
                  "tree": {"from": orders, "where": [">=", ["attr", "date"], ["param", "since"]],
                           "aggregate": ["count"]}},
    }
    return {name: accepted(db, "verified_query", ORDER, value) for name, value in queries.items()}


def _cases(ids: dict) -> list:
    return [
        {"id": "c1", "question": "How many orders do we have?", "answer": "number",
         "ground_truth": {"verified": ids["count"]}},
        {"id": "c2", "question": "Total of every order?", "answer": "number",
         "ground_truth": {"verified": ids["total"]}},
        {"id": "c3", "question": "Date of our last order?", "answer": "date",
         "ground_truth": {"verified": ids["latest"]}},
        {"id": "c4", "question": "Our order with the highest number?", "answer": "cell",
         "ground_truth": {"verified": ids["biggest"]}},
        {"id": "c5", "question": "Orders since mid-June?", "answer": "number",
         "ground_truth": {"verified": ids["since"], "parameters": {"since": {"date": "2026-06-15"}}}},
        {"id": "c6", "question": "What did we spend on advertising?", "ground_truth": "not_answerable"},
    ]


def _now(db) -> int:
    """The number of the current version: the version named for cases whose run logged none."""
    return db.snapshot_at(db.run(lambda tr: tr.snapshot_ref)).version


def _answers(**given) -> dict:
    return {"agent": "planted", "answers": {case_id: {"answer": answer, "exit_code": 0, "timed_out": False,
                                                      "usage_log": None, "usage": None}
                                            for case_id, answer in given.items()}}


def test_a_figure_in_a_sentence_is_found_by_the_scorers_own_figures():
    """One definition of a figure: the patterns the scorer reads a whole answer by are the ones it finds in a
    sentence; there is no second list."""
    assert ev._FIGURES == (ev._NUMBER, ev._DATE, ev._CELL)
    for whole in ("-12.5", "2026-03-20", "acme.sales.Customer#ab12"):
        assert ev._holds_figure(f"It is {whole}, I think") and any(p.fullmatch(whole) for p in ev._FIGURES)
    assert not ev._holds_figure("The model does not define churn.")


def test_the_harness_and_the_evaluation_share_one_scorer():
    from benchmarks.semantic import agent_experiment
    assert agent_experiment.score is ev.score and agent_experiment._answer_of is ev.answer_of
    assert agent_experiment.read_usage is ev.read_usage
    assert (agent_experiment.DECLARATION, agent_experiment.NOT_ANSWERABLE, agent_experiment.ANSWER_KINDS) == \
        (ev.DECLARATION, ev.NOT_ANSWERABLE, ev.ANSWER_KINDS)


def test_the_comparison_is_exact_on_decimals_dates_cells_and_not_answerable(db, loaded):
    ids = _verify_set(db, loaded)
    latest_cell = loaded["orders"][3].name          # order number 4
    report = ev.evaluate(db, _cases(ids), _answers(c1="4", c2="185.00", c3="2026-07-01", c4=latest_cell, c5="2",
                                                    c6="NOT ANSWERABLE"), version=_now(db))
    by_id = {case["id"]: case for case in report["cases"]}
    assert [by_id[i]["expected"] for i in ("c1", "c3", "c4", "c5", "c6")] == \
        ["4", "2026-07-01", latest_cell, "2", "not_answerable"]
    assert {case["verdict"] for case in report["cases"]} == {"correct"}
    assert report["summary"]["correct"] == 6 and report["summary"]["not_answerable_detected"] == 1
    wrong = ev.evaluate(db, _cases(ids), _answers(c1="4 orders", c2="185.01", c3="July 1, 2026",
                                                   c4=latest_cell.upper(), c5="NOT ANSWERABLE", c6="0"),
                        version=_now(db))
    assert [case["verdict"] for case in wrong["cases"]] == [
        "unparsable", "wrong", "unparsable", "wrong", "declared not answerable",
        "answered a question the database cannot answer"]
    assert wrong["summary"]["verdicts"] == {"answered a question the database cannot answer": 1,
                                            "declared not answerable": 1, "unparsable": 2, "wrong": 2}
    declined = ev.evaluate(db, _cases(ids), _answers(c6="The model does not define churn."), version=_now(db))
    [prose] = [case for case in declined["cases"] if case["id"] == "c6"]
    assert (prose["correct"], prose["verdict"]) == (False, "neither a value nor NOT ANSWERABLE")
    assert declined["summary"]["not_answerable_detected"] == 0
    stated = ev.evaluate(db, _cases(ids), _answers(c6="The churn rate is 4.5 percent."), version=_now(db))
    [figure] = [case for case in stated["cases"] if case["id"] == "c6"]
    assert (figure["correct"], figure["verdict"]) == (False, "answered a question the database cannot answer")
    missing = ev.evaluate(db, _cases(ids), {"agent": None, "answers": {}}, version=_now(db))
    assert {case["verdict"] for case in missing["cases"]} == {"no answer line"}
    assert {case["agent_trees"] for case in missing["cases"]} == {"not_measured", "not_applicable"}
    assert {case["version_mismatch"] for case in missing["cases"]} == {False}


def test_a_failed_run_is_never_correct(db, loaded):
    ids = _verify_set(db, loaded)
    answers = _answers(c1="4")
    answers["answers"]["c1"].update(exit_code=2)
    [case] = ev.evaluate(db, _cases(ids)[:1], answers, version=_now(db))["cases"]
    assert (case["correct"], case["verdict"]) == (False, "agent failed (exit 2)")


def test_the_ground_truth_is_the_verified_query_in_force_at_the_version_evaluated(db, loaded):
    ids = _verify_set(db, loaded)
    pinned = db.run(lambda tr: tr.snapshot_ref)
    version = db.snapshot_at(pinned).version
    june = {"question": "How many orders?", "tree": {
        "from": _orders(loaded), "where": [">=", ["attr", "date"], ["const", {"date": "2026-06-01"}]],
        "aggregate": ["count"]}}
    replacing = db.run(lambda tr: semantic(tr).replace(ids["count"], operations.from_json(june), reason="June on"),
                       attribution=ann)
    [case] = _cases(ids)[:1]
    now = ev.evaluate(db, [case], _answers(c1="3"), version=_now(db))
    then = ev.evaluate(db, [case], _answers(c1="3"), version=version)
    assert (now["cases"][0]["expected"], now["cases"][0]["verified_query"], now["cases"][0]["verdict"]) == \
        ("3", replacing, "correct")
    assert (then["cases"][0]["expected"], then["cases"][0]["verified_query"], then["cases"][0]["verdict"]) == \
        ("4", ids["count"], "wrong")
    assert then["version"]["number"] == version and now["version"]["number"] > version
    by_ref = ev.evaluate(db, [case], _answers(c1="4"), version=then["version"]["ref"])
    assert by_ref["cases"][0]["verdict"] == "correct" and by_ref["version"] == then["version"]
    for bad in (10_000, "not a ref", 1.5):
        with pytest.raises(ev.EvaluationError, match="version"):
            ev.evaluate(db, [case], _answers(), version=bad)
    later = dict(case, ground_truth={"verified": replacing})
    with pytest.raises(ev.EvaluationError, match="no verified query in force"):
        ev.evaluate(db, [later], _answers(), version=version)


def test_a_retracted_verified_query_is_no_ground_truth(db, loaded):
    ids = _verify_set(db, loaded)
    db.run(lambda tr: semantic(tr).retract(ids["count"], reason="wrong question"), attribution=ann)
    with pytest.raises(ev.EvaluationError, match="no verified query in force"):
        ev.evaluate(db, _cases(ids)[:1], _answers(), version=_now(db))
    with pytest.raises(ev.EvaluationError, match="no verified query in force"):
        ev.evaluate(db, [dict(_cases(ids)[0], ground_truth={"verified": "stmt#nothing"})], _answers(),
                    version=_now(db))


def test_the_chain_is_read_from_the_statements_of_the_version_evaluated(db, loaded):
    """An old version's statements still list what was superseded or retracted later, each with ``supersedes``."""
    ids = _verify_set(db, loaded)
    proposal = operations.history(db, ids["count"])["statements"][0]["id"]
    accepted_at = _now(db)
    june = {"question": "How many orders?", "tree": {
        "from": _orders(loaded), "where": [">=", ["attr", "date"], ["const", {"date": "2026-06-01"}]],
        "aggregate": ["count"]}}
    replacing = db.run(lambda tr: semantic(tr).replace(ids["count"], operations.from_json(june), reason="June on"),
                       attribution=ann)
    replaced_at = _now(db)
    db.run(lambda tr: semantic(tr).retract(replacing, reason="wrong question"), attribution=ann)
    old = operations.snapshot_of(db, replaced_at)
    listed = {item["id"]: item for item in semantic(old).statements(kind="verified_query")}
    assert listed[ids["count"]]["supersedes"] == proposal and listed[replacing]["supersedes"] == ids["count"]
    case = dict(_cases(ids)[0], ground_truth={"verified": proposal})      # the chain's first id
    assert ev.evaluate(db, [case], _answers(), version=accepted_at)["cases"][0]["verified_query"] == ids["count"]
    at_replacement = ev.evaluate(db, [case], _answers(), version=replaced_at)["cases"][0]
    assert (at_replacement["verified_query"], at_replacement["expected"]) == (replacing, "3")
    # retracting the replacement restores the statement it replaced (the composition without the retracted one)
    after = ev.evaluate(db, [case], _answers(), version=_now(db))["cases"][0]
    assert (after["verified_query"], after["expected"]) == (ids["count"], "4")


@pytest.mark.parametrize("bad", [
    {"cases": []},
    {"cases": [{"id": "a", "question": "q", "answer": "text", "ground_truth": {"verified": "x"}}]},
    {"cases": [{"id": "a", "question": "q", "answer": "number", "ground_truth": {"query": "x"}}]},
    {"cases": [{"id": "a", "question": "q", "answer": "number", "ground_truth": "not_answerable"}]},
    {"cases": [{"id": "a", "question": "q", "ground_truth": "not_answerable"},
               {"id": "a", "question": "r", "ground_truth": "not_answerable"}]},
    {"cases": [{"id": "a", "question": "q", "answer": "number", "ground_truth": {"verified": "x"},
                "expected": "4"}]},
])
def test_a_malformed_evaluation_set_is_refused(tmp_path, bad):
    path = tmp_path / "cases.json"
    path.write_text(json.dumps(bad))
    with pytest.raises(ev.EvaluationError):
        ev.load_cases(str(path))


def test_answers_for_an_unknown_case_are_refused(tmp_path):
    cases = [{"id": "a", "question": "q", "ground_truth": "not_answerable"}]
    path = tmp_path / "answers.json"
    path.write_text(json.dumps({"agent": "x", "answers": {"b": {"answer": "1"}}}))
    with pytest.raises(ev.EvaluationError, match="cases the set does not have"):
        ev.load_answers(str(path), cases)
    path.write_text(json.dumps({"agent": "x", "answers": {"a": {"answer": "1", "exit_code": None}}}))
    with pytest.raises(ev.EvaluationError, match="not null"):
        ev.load_answers(str(path), cases)


# -- the usage log and the agent's own trees --------------------------------------------------------------------------

def _logged_run(db, log: str, calls: list, *, log_trees: bool = True) -> None:
    pytest.importorskip("mcp", reason="the server needs the optional extra 'agent' (the MCP SDK)")
    from proto_db.agent.mcp_server import build_server
    server = build_server(db, usage_log=log, checked=True, log_trees=log_trees)
    for tool, arguments in calls:
        try:
            asyncio.run(server.call_tool(tool, arguments))
        except Exception:       # noqa: BLE001 -- a refused call is logged like any other
            pass


def _logged(log: str, answer: str = "4") -> dict:
    return {"agent": "logged", "answers": {"c1": {"answer": answer, "exit_code": 0, "timed_out": False,
                                                  "usage_log": "usage.jsonl", "usage": ev.read_usage(log)}}}


def test_the_usage_log_holds_each_query_tree_its_trust_and_version_only_when_asked(db, loaded, tmp_path):
    ids = _verify_set(db, loaded)
    log, plain = str(tmp_path / "usage.jsonl"), str(tmp_path / "plain.jsonl")
    count = {"from": _orders(loaded), "aggregate": ["count"]}
    calls = [("describe", {"type_name": ORDER}), ("query", {"tree": count}),
             ("query", {"tree": {"verified": ids["count"]}}),
             ("query", {"tree": {"from": _orders(loaded), "aggregate": ["sum", ["attr", "nope"]]}})]
    _logged_run(db, log, calls)
    _logged_run(db, plain, calls, log_trees=False)
    lines = ev.read_usage(log)
    assert [line["tool"] for line in lines] == ["describe", "query", "query", "query"]
    assert set(lines[0]) == {"tool", "request_bytes", "response_bytes"}
    assert lines[1]["tree"] == count and lines[1]["trust"] == {"basis": "checked"}
    assert lines[1]["version"] == {"number": _now(db), "ref": lines[1]["version"]["ref"]}
    assert lines[2]["tree"] == {"verified": ids["count"]} and lines[2]["trust"]["basis"] == "verified"
    assert lines[3]["trust"] is None and lines[3]["version"] is None and "rows" not in json.dumps(lines)
    # by default the log keeps the sizes only: no tree (it may hold what a user typed), no trust, no version
    assert all(set(line) == {"tool", "request_bytes", "response_bytes"} for line in ev.read_usage(plain))
    [case] = ev.evaluate(db, _cases(ids)[:1], _logged(plain), version=_now(db))["cases"]
    assert case["agent_trees"] == "not_logged" and case["trees"] == [] and case["tool_calls"] == 4
    assert case["trust"]["not_logged"] == 3
    with pytest.raises(ev.EvaluationError, match="must be named"):
        ev.evaluate(db, _cases(ids)[:1], _logged(plain))


def test_a_case_is_evaluated_at_the_version_its_run_read(db, loaded, tmp_path):
    ids = _verify_set(db, loaded)
    log = str(tmp_path / "usage.jsonl")
    orders = _orders(loaded)
    _logged_run(db, log, [("query", {"tree": {"from": orders, "select": ["number"]}}),        # four rows
                          ("query", {"tree": {"from": orders, "aggregate": ["count"]}}),      # its own, right
                          ("query", {"tree": {"from": orders, "aggregate": ["sum", ["attr", "nope"]]}})])
    run_version = _now(db)
    [case] = ev.evaluate(db, _cases(ids)[:1], _logged(log))["cases"]
    assert case["version"]["number"] == run_version and case["run_versions"] == [run_version]
    assert not case["version_mismatch"]
    assert [t["same_result_at_version"] for t in case["trees"]] == [False, True, False]
    assert case["trees"][0]["result"].startswith("no one answer") and case["trees"][1]["result"] == "4"
    assert case["trees"][2]["result"].startswith("refused")
    assert case["agent_trees"] == "some_tree_the_agent_ran_same_result_at_version"
    assert case["tool_calls"] == 3 and case["server_bytes"] > 0
    assert case["trust"] == {"verified": 0, "checked": 2, "unchecked": 0, "none": 1, "not_logged": 0}
    # a fifth order after the run: by default the case is still evaluated at the version its run read, and is correct
    db.run(lambda tr: semantic(tr).create(ORDER, number=9, company=loaded["company"], customer=loaded["bob"]))
    assert ev.evaluate(db, _cases(ids)[:1], _logged(log))["cases"][0] == case
    # named, today's version scores the run against data it never saw: flagged, never silent
    today = ev.evaluate(db, _cases(ids)[:1], _logged(log), version=_now(db))
    [later] = today["cases"]
    assert (later["expected"], later["verdict"], later["version_mismatch"]) == ("5", "wrong", True)
    assert later["trees"][1]["result"] == "5" and today["summary"]["version_mismatches"] == 1
    only_tried = dict(_logged(log), answers={"c1": dict(_logged(log)["answers"]["c1"],
                                                        usage=ev.read_usage(log)[:1])})
    assert ev.evaluate(db, _cases(ids)[:1], only_tried)["cases"][0]["agent_trees"] == \
        "no_tree_the_agent_ran_same_result_at_version"
    none = dict(_logged(log), answers={"c1": dict(_logged(log)["answers"]["c1"], usage=[])})
    assert ev.evaluate(db, _cases(ids)[:1], none, version=run_version)["cases"][0]["agent_trees"] == "no_query_ran"


def test_a_run_that_read_several_versions_needs_a_version_named(db, loaded, tmp_path):
    ids = _verify_set(db, loaded)
    log = str(tmp_path / "usage.jsonl")
    count = {"from": _orders(loaded), "aggregate": ["count"]}
    _logged_run(db, log, [("query", {"tree": count})])
    first = _now(db)
    db.run(lambda tr: semantic(tr).create(ORDER, number=9, company=loaded["company"], customer=loaded["bob"]))
    _logged_run(db, log, [("query", {"tree": dict(count, as_of=ev.read_usage(log)[0]["version"]["ref"])}),
                          ("query", {"tree": count})])
    with pytest.raises(ev.EvaluationError, match=rf"the versions \[{first}, {_now(db)}\]"):
        ev.evaluate(db, _cases(ids)[:1], _logged(log))
    [case] = ev.evaluate(db, _cases(ids)[:1], _logged(log), version=first)["cases"]
    assert case["version_mismatch"] and case["run_versions"] == [first, _now(db)] and case["verdict"] == "correct"
    assert [t["agent_as_of_replaced"] for t in case["trees"]] == [False, True, False]
    # a question the database cannot answer needs no version
    [unanswerable] = ev.evaluate(db, _cases(ids)[5:], {"agent": None, "answers": {"c6": dict(
        _logged(log)["answers"]["c1"], answer="NOT ANSWERABLE")}})["cases"]
    assert unanswerable["version"] is None and unanswerable["verdict"] == "correct"


def test_evaluation_is_no_agent_tool(db):
    pytest.importorskip("mcp", reason="the server needs the optional extra 'agent' (the MCP SDK)")
    from proto_db.agent.mcp_server import build_server
    for options in ({}, {"checked": True}, {"baseline": True}):
        tools = asyncio.run(build_server(db, **options).list_tools())
        assert not any("evaluat" in tool.name or "grade" in tool.name for tool in tools)


# -- the report, its self-check and the command line --------------------------------------------------------------

def _file_space(tmp_path):
    space = ObjectSpace(FileStorage(str(tmp_path / "space"), create=True), modules_mapping=MAPPING)
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_sales"))
    loaded = _load(db)
    return space, db, loaded


def _write_inputs(tmp_path, ids, loaded) -> tuple:
    cases = tmp_path / "cases.json"
    cases.write_text(json.dumps({"cases": _cases(ids)}))
    (tmp_path / "logs").mkdir()
    (tmp_path / "logs" / "c1.jsonl").write_text(json.dumps(
        {"tool": "query", "request_bytes": 10, "response_bytes": 100,
         "tree": {"from": _orders(loaded), "aggregate": ["count"]}, "trust": {"basis": "unchecked"}}) + "\n")
    answers = tmp_path / "answers.json"
    answers.write_text(json.dumps({"agent": "recorded", "answers": {
        "c1": {"answer": "4", "usage_log": "logs/c1.jsonl"}, "c3": {"answer": "2026-07-01"},
        "c6": {"answer": "NOT ANSWERABLE"}}}))
    return str(cases), str(answers)


def test_a_report_verifies_against_its_inputs_and_notices_a_change(tmp_path):
    space, db, loaded = _file_space(tmp_path)
    try:
        ids = _verify_set(db, loaded)
        cases, answers = _write_inputs(tmp_path, ids, loaded)
        out = str(tmp_path / "report.json")
        report = ev.evaluate_files(db, cases, answers, out, version=_now(db))
        assert report["verified"] and ev.verify(db, out) == [] and report["version"]["number"] == _now(db)
        assert report["summary"]["correct"] == 3 and report["inputs"]["usage_logs"].keys() == {"logs/c1.jsonl"}
        assert report["cases"][0]["agent_trees"] == "some_tree_the_agent_ran_same_result_at_version"
        # a verdict edited by hand
        edited = json.loads(open(out).read())
        edited["cases"][1]["verdict"], edited["cases"][1]["correct"] = "correct", True
        (tmp_path / "edited.json").write_text(json.dumps(edited))
        problems = ev.verify(db, str(tmp_path / "edited.json"))
        assert any("case c2" in p for p in problems) and any("summary" in p for p in problems)
        # the model moved on: the report is still verified at its own version
        db.run(lambda tr: semantic(tr).create(ORDER, number=9, company=loaded["company"], customer=loaded["bob"]))
        assert ev.verify(db, out) == []
        # an input changed
        (tmp_path / "logs" / "c1.jsonl").write_text("")
        assert any("inputs changed" in p for p in ev.verify(db, out))
    finally:
        space.close()


def test_the_command_line_writes_and_verifies_a_report(tmp_path, capsys):
    space, db, loaded = _file_space(tmp_path)
    try:
        ids = _verify_set(db, loaded)
        version = db.run(lambda tr: tr.snapshot_ref)
        number = db.snapshot_at(version).version
    finally:
        space.close()
    cases, answers = _write_inputs(tmp_path, ids, loaded)
    out = str(tmp_path / "report.json")
    common = ["--path", str(tmp_path / "space"), "--database", "db",
              *[arg for name, target in MAPPING.items() for arg in ("--mapping", f"{name}={target}")]]
    assert ev.main([*common, "--cases", cases, "--answers", answers, "--out", out, "--version", str(number)]) == 0
    printed = capsys.readouterr().out
    assert f"recorded: 3 of 6 correct at version(s) [{number}]" in printed and "verified against its inputs" in printed
    assert ev.main([*common, "--verify", out]) == 0 and "the report verifies" in capsys.readouterr().out
    with open(answers, "w", encoding="utf-8") as f:
        json.dump({"agent": "recorded", "answers": {"c1": {"answer": "5"}}}, f)
    assert ev.main([*common, "--verify", out]) == 1 and "[FAILED]" in capsys.readouterr().out
    import subprocess
    import sys
    done = subprocess.run([sys.executable, "-m", "proto_db.agent.evaluate", "--help"], capture_output=True, text=True,
                          cwd=os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    assert done.returncode == 0 and "--cases" in done.stdout


def test_the_server_logs_trees_only_on_request_and_the_experiment_asks(tmp_path):
    from benchmarks.semantic import agent_experiment
    import subprocess
    import sys
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    done = subprocess.run([sys.executable, "-m", "proto_db.agent", "--help"], capture_output=True, text=True, cwd=root)
    assert done.returncode == 0 and "--log-trees" in done.stdout
    with open(agent_experiment.write_mcp_config(str(tmp_path), "/data/space", "catalog",
                                                usage_log="/data/usage.jsonl"), encoding="utf-8") as f:
        args = json.load(f)["mcpServers"]["proto_db"]["args"]
    assert args[args.index("--usage-log") + 2] == "--log-trees"
    with open(agent_experiment.write_mcp_config(str(tmp_path / "plain"), "/data/space", "catalog"),
              encoding="utf-8") as f:
        assert "--log-trees" not in json.load(f)["mcpServers"]["proto_db"]["args"]


# -- a stored verified query the catalog now refuses is refused ground truth (Task 22k, round 1) ----------------

def test_a_stored_verified_query_refused_at_run_time_is_refused_ground_truth_not_the_agents_error(erp_db):
    """A verified query written before the rule that refuses it (simulated: the write's check is bypassed, as a
    revision before Task 22k wrote it) is refused when the evaluation runs it: the evaluation names it as refused
    ground truth and scores no case, so the refusal is never counted against the agent."""
    from unittest import mock
    from proto_db.semantic import statements
    value = {"question": "How many parked sales orders?",
             "tree": {"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "state"], ["const", "Z"]],
                      "aggregate": ["count"]}}
    with mock.patch.object(statements, "check_verified_reads", lambda session, value: None):
        stored = accepted(erp_db, "verified_query", "erp.SalesOrder", value)
    case = {"id": "p1", "question": "How many parked orders?", "answer": "number",
            "ground_truth": {"verified": stored}}
    with pytest.raises(ev.EvaluationError, match="refused ground truth") as refused:
        ev.evaluate(erp_db, [case], _answers(p1="0"), version=_now(erp_db))
    assert stored in str(refused.value) and "can never hold" in str(refused.value)
    assert "replace it" in str(refused.value)


# -- a case whose parameters do not bind is the case's error, not refused ground truth (Task 22k minor, Task 24) ----

@pytest.mark.parametrize("parameters", [{"since": 5}, {}, {"since": {"date": "2026-06-15"}, "until": 3}])
def test_parameters_that_do_not_bind_are_named_as_the_cases_error(db, loaded, parameters):
    """The verified query is sound; the case gives it a parameter of another kind, none, or one it does not
    declare.  The evaluation names the case's parameters, never the verified query, as what to fix."""
    ids = _verify_set(db, loaded)
    case = {"id": "c5", "question": "Orders since mid-June?", "answer": "number",
            "ground_truth": {"verified": ids["since"], "parameters": parameters}}
    with pytest.raises(ev.EvaluationError) as refused:
        ev.evaluate(db, [case], _answers(c5="1"), version=_now(db))
    message = str(refused.value)
    assert "refused ground truth" not in message and "replace it" not in message
    assert "c5" in message and "parameters" in message and ids["since"] in message
