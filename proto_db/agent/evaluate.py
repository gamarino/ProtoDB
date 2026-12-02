"""Evaluation of an agent against the model's verified queries: does it answer business questions the way the model's
owners do? (Task 22j; decision D98; agent-interface research, improvement 2.)

::

    python -m proto_db.agent.evaluate --path P --database D [--mapping module=import.path ...]
        --cases CASES.json --answers ANSWERS.json --out REPORT.json [--version NUMBER|REF]
    python -m proto_db.agent.evaluate --path P --database D [--mapping ...] --verify REPORT.json

This is the operator's instrument, not an agent tool: no MCP tool serves it (an agent never grades itself), and the
experiment's baseline knows nothing of it.  It reads the database and writes nothing to it.

**The evaluation set** is a plain JSON file the operator keeps, ``{"cases": [...]}``; each case is

- ``{"id", "question", "answer": "number" | "date" | "cell", "ground_truth": {"verified": statement id,
  "parameters"?: {name: value}}}``: the question as a user would ask it, and the verified query whose answer is the
  truth, with the values of its parameters (spelled as in a query's constants: ``{"decimal": "10.50"}``); or
- ``{"id", "question", "ground_truth": "not_answerable"}``: a question the database cannot answer.

The truth itself is never in the file: it is the verified query, a statement a person accepted in the model, run at
the version the case is evaluated at.  The statement id may be any id of the verified query's chain (its proposal,
acceptance or a replacement): the statement of that chain in force in the version evaluated is run, so one case keeps
measuring the same question after the query is replaced, and an evaluation pinned to an earlier version uses the tree
in force then.  A chain retracted, or not yet written, in that version is no ground truth (:class:`EvaluationError`); nor is a
verified query that version refuses (one written before the rule that refuses it, or before the catalog changed: a
verified query is refused when it is written by the rule every query is refused by, so none written since is): the
:class:`EvaluationError` names it as refused ground truth, and no case is scored against it, so the refusal is
never counted as the agent's error.  A case whose ``parameters`` do not bind to the verified query (a value of another
kind, a parameter missing or not declared) is the case's error, and the :class:`EvaluationError` names the case's
parameters, not the verified query.

**The answers** are a JSON file, ``{"agent": free text naming the agent and its model, "answers": {case id:
{"answer": the text after "ANSWER:" or null, "usage_log"?: path of the server's usage log of that run, relative to
the answers file, "exit_code"?: int (default 0), "timed_out"?: bool (default false)}}}``.  A case without an entry
has no answer.  The usage log is the one ``python -m proto_db.agent --usage-log FILE --log-trees`` writes, one
server (one log) per case: each ``query`` line holds the tree the agent ran, the ``trust`` its answer stated and the
``version`` it read.  Without ``--log-trees`` (the default, since a tree may hold constants a user typed) the lines
hold sizes only: the trees are reported ``not_logged``.

**The version.**  A case is evaluated at the version its agent's answer was true of: the one version its query
answers read, from its usage log.  When the run of a case read several versions, or its log names none, the version
must be named (``--version``, a number or a ``ref``), and then every case is evaluated at it; a case whose run read
another version is flagged ``version_mismatch`` in the report and on the command line, never scored silently.  The
report names the version of every case.

**Scoring** is the agent experiment's, defined once here (:func:`score`, :func:`answer_of`; the harness
``benchmarks.semantic.agent_experiment`` imports them): exact, never by similarity.  A number equals after
``Decimal`` parsing, a date is ``YYYY-MM-DD`` and equal, a cell name equal character for character; a question the
database cannot answer is correct only when declared ``NOT ANSWERABLE``, and that declaration is wrong anywhere else.
For such a question, an answer that holds a figure the scorer reads (a number, a date or a cell name, alone or in a
sentence: ``42``, ``The total is 42.``, ``5%``; :data:`_FIGURES`, the patterns a value is read by) is ``answered a
question the database cannot answer``; one that holds none and is not the declaration (a decline in prose, ``N/A``)
is ``neither a value nor NOT ANSWERABLE``: incorrect, and not counted as answering.  The scorer does not read prose,
so it never decides whether such a line declines, and a figure written in words is not found.  Each tree the agent ran (from its usage log) is run again, by this process, at the case's version, and has
``same_result_at_version`` when its one answer scores correct against the ground truth; ``agent_trees`` says whether
some tree the agent ran did.  The same result on that version's data does not prove the same definition: two trees
that state different things may agree on the data one version holds.

**The report** names the database, the version named (or ``null``), the agent, the inputs with their SHA-256, per
case its version, the verdict, the trees, the trust of the answers the agent used, its tool calls and the bytes the
server answered (``server_bytes``: unlike the agent experiment's ``context_bytes``, no prompt), and a summary.  It
is self-checking: before it is written, and again with ``--verify`` (:func:`verify`), the inputs are re-read and
their digests compared, every case is re-evaluated at its recorded version and the summary recounted; a report that does not match is written with ``"verified": false`` and
its ``"problems"``, and the command exits 1.

What it measures is one agent, on one set of questions, at the versions its runs read: no figure it gives is an accuracy of
``proto_db`` or of any model in general, and nothing here publishes one.

This module is not imported by ``proto_db.agent``'s ``__init__`` (its name would shadow the module); import it as
``from proto_db.agent import evaluate`` or ``from proto_db.agent.evaluate import evaluate``.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sys
from decimal import Decimal, InvalidOperation

from ..errors import ProtoValidationError
from . import operations

__all__ = ["ANSWER_KINDS", "NOT_ANSWERABLE", "DECLARATION", "EvaluationError", "score", "answer_of", "read_usage",
           "load_cases", "load_answers", "evaluate", "evaluate_files", "verify", "summarize", "main", "AGENT_TREES",
           "TRUST_BASES"]

ANSWER_KINDS = ("number", "date", "cell")
#: The ground truth of a question the database cannot answer.
NOT_ANSWERABLE = "not_answerable"
#: What an agent answers when the database does not hold what a question needs (case does not matter).
DECLARATION = "NOT ANSWERABLE"
#: What a case says of the trees its agent ran (``agent_trees``): whether some tree the agent ran gives the same
#: result as the verified query on the data of the version evaluated (never whether it states the same definition),
#: or why no tree was compared: the agent ran no query, the log was written without ``--log-trees``, there is no
#: usage log, or the question cannot be answered.
AGENT_TREES = ("some_tree_the_agent_ran_same_result_at_version", "no_tree_the_agent_ran_same_result_at_version",
               "no_query_ran", "not_logged", "not_measured", "not_applicable")
#: The trust bases an answer may state (D96); ``none``: an answer that stated none (a refusal, diagnostics instead of
#: rows, the experiment's baseline); ``not_logged``: a log written without ``--log-trees``.
TRUST_BASES = ("verified", "checked", "unchecked", "none", "not_logged")

_NUMBER = re.compile(r"[+-]?\d+(\.\d+)?")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
#: The shape of a cell name (``<type>#<id>``): with a number and a date, what counts as a value on an answer line.
_CELL = re.compile(r"[^\s#]+#[^\s#]+")
#: The figures the scorer reads: a whole answer is a value when one of them matches all of it, and an answer to a
#: question the database cannot answer answered it when one of them occurs anywhere in it (:func:`_holds_figure`).
_FIGURES = (_NUMBER, _DATE, _CELL)
#: The letters of a declaration that is not written exactly (``NOT ANSWERABLE.``, ``**Not answerable**``).
_MALFORMED_DECLARATION = "notanswerable"


class EvaluationError(Exception):
    """The evaluation cannot run as asked: a malformed case or answers file, or a case without a ground truth in the
    version evaluated."""


# -- the one definition of a correct answer ---------------------------------------------------------------------

def _holds_figure(answer: str) -> bool:
    """Whether ``answer`` holds, anywhere, a figure the scorer reads (:data:`_FIGURES`): a number, a date or a cell
    name, alone or in a sentence."""
    return any(figure.search(answer) for figure in _FIGURES)


def score(kind, expected: str, answer, *, exit_code=0, timed_out: bool = False) -> tuple:
    """``(correct, verdict)`` of one answer (the text after ``ANSWER:``, ``None`` without one).  ``kind`` is
    ``None`` for a question that cannot be answered (``expected`` is then ``"not_answerable"``); ``expected`` is the
    ground truth as :func:`answer_of` gives it.  A run that timed out or exited with an error is never correct."""
    if timed_out:
        return False, "timed out"
    if exit_code != 0:
        return False, f"agent failed (exit {exit_code})"
    if answer is None:
        return False, "no answer line"
    declared = answer.upper() == DECLARATION
    if expected == NOT_ANSWERABLE and declared:
        return True, "correct"
    if declared:
        return False, "declared not answerable"
    if _MALFORMED_DECLARATION in re.sub(r"[^a-z]", "", answer.lower()):
        return False, "malformed declaration"
    if expected == NOT_ANSWERABLE:
        if not _holds_figure(answer):
            # Task 22k, ruling 2 (round 1): a line with no figure ("The model does not define churn.", "N/A")
            # answered nothing, and is not the declaration either; a line with one ("The total is 42.", "5%")
            # answered, by the scorer's own figures.  Prose is never read (no similarity), so a figure written in
            # words ("forty-two") is not found.
            return False, "neither a value nor NOT ANSWERABLE"
        return False, "answered a question the database cannot answer"
    if kind == "number":
        if not _NUMBER.fullmatch(answer):
            return False, "unparsable"
        try:
            equal = Decimal(answer) == Decimal(expected)
        except InvalidOperation:
            return False, "unparsable"
    elif kind == "date":
        if not _DATE.fullmatch(answer):
            return False, "unparsable"
        try:
            equal = _dt.date.fromisoformat(answer) == _dt.date.fromisoformat(expected)
        except ValueError:
            return False, "unparsable"
    else:
        equal = answer == expected
    return (True, "correct") if equal else (False, "wrong")


def answer_of(kind: str, answer: dict) -> str:
    """The answer of a question of ``kind`` from the agent interface's JSON ``answer`` to one tree: the rows must be
    exactly one row; a ``cell`` is its ``entity.cell``; a ``number`` or a ``date`` is the row's only value (the value
    of an aggregate, or the one selected value).  Anything else is ``ValueError``: a question whose tree needs a step
    on the client has no answer here."""
    rows = answer["rows"]
    if len(rows) != 1:
        raise ValueError(f"{len(rows)} rows, not one")
    [row] = rows
    if kind == "cell":
        entity = row.get("entity")
        if not isinstance(entity, dict) or not isinstance(entity.get("cell"), str) or "#" not in entity["cell"]:
            raise ValueError(f"an answer of kind cell is a row of {sorted(row)}")
        return entity["cell"]
    if kind not in ("number", "date"):
        raise ValueError(f"no answer of kind {kind!r}")
    values = row["values"] if "values" in row else row
    if len(values) != 1:
        raise ValueError(f"an answer of kind {kind} is one value, not {sorted(values)}")
    [value] = values.values()
    if kind == "number":
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            raise ValueError(f"an answer of kind number is {value!r}") from None
        if not number.is_finite():
            raise ValueError(f"an answer of kind number is {value!r}")
        return str(number)
    if not isinstance(value, str) or not _DATE.fullmatch(value):
        raise ValueError(f"an answer of kind date is {value!r}")
    return value


def read_usage(usage_log: str) -> list:
    """The usage lines of a server's log (``{"tool", "request_bytes", "response_bytes"}``, and for ``query`` the
    ``tree`` and ``trust``): a line that is not a complete JSON object (the server was killed while writing it) is not
    a tool call that was answered."""
    lines = []
    with open(usage_log, encoding="utf-8", errors="replace") as f:
        for line in f:
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if isinstance(entry, dict):
                lines.append(entry)
    return lines


# -- the inputs ---------------------------------------------------------------------------------------------------

def _read_json(path: str, what: str):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as error:
        raise EvaluationError(f"the {what} file {path} cannot be read: {error}") from None


def load_cases(path: str) -> list:
    """The cases of the evaluation set ``path``, checked (see the module docstring): unique ids and questions, and per
    case either ``"not_answerable"`` without an answer kind, or a kind of :data:`ANSWER_KINDS` and a ground truth that
    names one verified query (``{"verified": id, "parameters"?: {...}}``) and nothing else."""
    data = _read_json(path, "cases")
    cases = data.get("cases") if isinstance(data, dict) else None
    if not isinstance(cases, list) or not cases:
        raise EvaluationError(f"{path}: an evaluation set is {{\"cases\": [case, ...]}} with at least one case")
    ids, texts = set(), set()
    for case in cases:
        where = case.get("id") if isinstance(case, dict) else None
        if not isinstance(where, str) or where in ids or not isinstance(case.get("question"), str) \
                or not case["question"] or case["question"] in texts:
            raise EvaluationError(f"case {where!r}: a missing or duplicated id or question")
        ids.add(where)
        texts.add(case["question"])
        truth = case.get("ground_truth")
        if truth == NOT_ANSWERABLE:
            if set(case) != {"id", "question", "ground_truth"}:
                raise EvaluationError(f"case {where}: a question that cannot be answered has an id, a question and "
                                      f"its ground truth, nothing else")
            continue
        if case.get("answer") not in ANSWER_KINDS:
            raise EvaluationError(f"case {where}: answer kind {case.get('answer')!r} is not one of {ANSWER_KINDS}")
        if set(case) != {"id", "question", "answer", "ground_truth"}:
            raise EvaluationError(f"case {where}: a case has an id, a question, an answer kind and a ground truth, "
                                  f"not {sorted(case)}")
        if not isinstance(truth, dict) or not isinstance(truth.get("verified"), str) \
                or not set(truth) <= {"verified", "parameters"} \
                or not isinstance(truth.get("parameters", {}), dict):
            raise EvaluationError(f"case {where}: a ground truth is {{\"verified\": statement id, \"parameters\"?: "
                                  f"{{name: value}}}} or \"not_answerable\"")
    return cases


def load_answers(path: str, cases: list) -> dict:
    """The answers file ``path`` (see the module docstring) for ``cases``: ``{"agent", "answers": {case id: {"answer",
    "exit_code", "timed_out", "usage_log", "usage"}}}``, ``usage`` the lines of the case's usage log (``None`` when
    the entry names none: not measured).  An entry for no case of the set, or a malformed one, is
    :class:`EvaluationError`."""
    data = _read_json(path, "answers")
    if not isinstance(data, dict) or not isinstance(data.get("answers"), dict):
        raise EvaluationError(f"{path}: answers are {{\"agent\": text, \"answers\": {{case id: entry}}}}")
    known = {case["id"] for case in cases}
    unknown = sorted(set(data["answers"]) - known)
    if unknown:
        raise EvaluationError(f"{path}: answers for cases the set does not have: {unknown}")
    base = os.path.dirname(os.path.abspath(path))
    out = {}
    for case_id, entry in data["answers"].items():
        if not isinstance(entry, dict) or not set(entry) <= {"answer", "usage_log", "exit_code", "timed_out"} \
                or not isinstance(entry.get("answer"), (str, type(None))) \
                or not isinstance(entry.get("usage_log"), (str, type(None))) \
                or type(entry.get("exit_code", 0)) is not int \
                or not isinstance(entry.get("timed_out", False), bool):
            raise EvaluationError(f"{path}: the answer of {case_id} is {{\"answer\": text or null, \"usage_log\"?: "
                                  f"path, \"exit_code\"?: int (not null: a run that timed out says "
                                  f"\"timed_out\": true), \"timed_out\"?: bool}}")
        log = entry.get("usage_log")
        try:
            usage = None if log is None else read_usage(os.path.join(base, log))
        except OSError as error:
            raise EvaluationError(f"{path}: the usage log of {case_id} cannot be read: {error}") from None
        out[case_id] = {"answer": entry.get("answer"), "exit_code": entry.get("exit_code", 0),
                        "timed_out": entry.get("timed_out", False), "usage_log": log, "usage": usage}
    return {"agent": data.get("agent"), "answers": out}


# -- the evaluation -----------------------------------------------------------------------------------------------

def _in_force(snapshot, statement_id: str) -> str:
    """The id of the verified query in force in ``snapshot`` whose chain holds ``statement_id`` (following what
    supersedes it, among the statements of that version); :class:`EvaluationError` when there is none."""
    from ..semantic import semantic
    session = semantic(snapshot)
    successor = {item["supersedes"]: item["id"] for item in session.statements() if item.get("supersedes")}
    seen, current = set(), statement_id
    while session.verified_query(current) is None:
        if current in seen or current not in successor:
            raise EvaluationError(f"{statement_id!r} names no verified query in force in version {snapshot.version} "
                                  f"(not written yet, retracted, or not a verified query)")
        seen.add(current)
        current = successor[current]
    return current


def _run(db, tree, ref: str) -> dict:
    """The JSON answer of ``tree`` (in JSON form) run by the agent interface at the version ``ref``."""
    return operations.to_json(operations.query(db, operations.from_json({**tree, "as_of": ref})))


def _binding_refusal(snapshot, resolved: str, reference: dict) -> str | None:
    """Why the parameters of ``reference`` (a case's ground truth, in JSON form) do not bind to the verified query
    ``resolved`` in force in ``snapshot``, or ``None`` when they do: the case's error, told apart from a verified query
    that the version refuses (refused ground truth)."""
    from ..semantic import semantic
    from ..semantic.statements import bind_parameters
    try:
        bind_parameters(semantic(snapshot).verified_query(resolved),
                        operations.from_json(reference).get("parameters"))
    except ProtoValidationError as error:
        return str(error)
    return None


def _refusal(error: Exception) -> bool:
    from ..semantic.entities import is_evaluation_failure
    return isinstance(error, ProtoValidationError) or is_evaluation_failure(error)


def _tree_result(db, tree, ref: str, kind, expected) -> dict:
    """Whether the agent's ``tree``, run at ``ref``, gives the ground truth ``expected`` of kind ``kind``: the same
    result on that version's data, which says nothing of whether it states the same definition."""
    if not isinstance(tree, dict):
        return {"same_result_at_version": False, "result": "not a query tree"}
    out = {"agent_as_of_replaced": "as_of" in tree}
    try:
        answer = _run(db, tree, ref)
    except Exception as error:      # noqa: BLE001 -- a refusal is a result; anything else propagates
        if not _refusal(error):
            raise
        return {**out, "same_result_at_version": False, "result": f"refused: {error}"}
    try:
        value = answer_of(kind, answer)
    except ValueError as error:
        return {**out, "same_result_at_version": False, "result": f"no one answer: {error}"}
    correct, _ = score(kind, expected, value)
    return {**out, "same_result_at_version": correct, "result": value}


def _trust_basis(line: dict) -> str:
    if "trust" not in line:
        return "not_logged"
    trust = line["trust"]
    return trust.get("basis", "none") if isinstance(trust, dict) else "none"


def _run_versions(usage) -> dict:
    """``{ref: number}`` of the versions the case's ``query`` answers read, from its usage log (``--log-trees``)."""
    found = {}
    for line in usage or ():
        version = line.get("version") if line.get("tool") == "query" else None
        if isinstance(version, dict) and isinstance(version.get("ref"), str) and isinstance(version.get("number"), int):
            found[version["ref"]] = version["number"]
    return found


def _evaluated_at(case: dict, run: dict, pinned: dict | None) -> tuple:
    """``(the version a case is evaluated at or None, whether it differs from the versions its run read)``: the
    version named (``pinned``), else the one version the run's answers read; an answerable case whose run read none,
    or several, needs a version named."""
    if pinned is not None:
        return pinned, bool(run) and set(run) != {pinned["ref"]}
    if len(run) == 1:
        [(ref, number)] = run.items()
        return {"number": number, "ref": ref}, False
    if case["ground_truth"] == NOT_ANSWERABLE:
        return None, False
    read = sorted(run.values())
    named = f"the versions {read}" if read else "no version"
    raise EvaluationError(f"case {case['id']}: its usage log names {named} its answers read (a log written without "
                          f"--log-trees names none), so the version to evaluate at must be named (--version)")


_NO_ANSWER = {"answer": None, "exit_code": 0, "timed_out": False, "usage_log": None, "usage": None}


def _case(db, case: dict, given: dict | None, pinned: dict | None, snapshots: dict) -> dict:
    truth = case["ground_truth"]
    kind = case.get("answer")
    given = given or _NO_ANSWER
    usage = given["usage"]
    run = _run_versions(usage)
    at, mismatch = _evaluated_at(case, run, pinned)
    out = {"id": case["id"], "question": case["question"], "answer_kind": kind, "version": at,
           "run_versions": sorted(run.values()), "version_mismatch": mismatch}
    if truth == NOT_ANSWERABLE:
        out.update(expected=NOT_ANSWERABLE, verified_query=None, parameters=None)
    else:
        if at["ref"] not in snapshots:
            snapshots[at["ref"]] = _snapshot(db, at["ref"])
        resolved = _in_force(snapshots[at["ref"]], truth["verified"])
        reference = {"verified": resolved, **({"parameters": truth["parameters"]} if "parameters" in truth else {})}
        unbound = _binding_refusal(snapshots[at["ref"]], resolved, reference)
        if unbound is not None:
            raise EvaluationError(f"case {case['id']}: its parameters do not bind to the verified query {resolved} in "
                                  f"version {at['number']} (fix the case's parameters): {unbound}")
        try:
            expected = answer_of(kind, _run(db, reference, at["ref"]))
        except Exception as error:      # noqa: BLE001 -- a refusal or an evaluation failure is no ground truth
            if isinstance(error, ProtoValidationError):
                raise EvaluationError(f"case {case['id']}: refused ground truth: the verified query {resolved} is "
                                      f"refused in version {at['number']} (no case is scored against it; replace "
                                      f"it): {error}") from None
            if not (isinstance(error, ValueError) or _refusal(error)):
                raise
            raise EvaluationError(f"case {case['id']}: the verified query {resolved} gives no answer of kind "
                                  f"{kind} in version {at['number']}: {error}") from None
        out.update(expected=expected, verified_query=resolved, parameters=truth.get("parameters"))
    correct, verdict = score(kind, out["expected"], given["answer"], exit_code=given["exit_code"],
                             timed_out=given["timed_out"])
    out.update(answer=given["answer"], correct=correct, verdict=verdict, usage_log=given["usage_log"])
    queries = [line for line in usage or () if line.get("tool") == "query"]
    trees = []
    for line in queries:
        if "tree" not in line:
            continue
        entry = {"tree": line["tree"], "trust": _trust_basis(line)}
        if truth != NOT_ANSWERABLE:
            entry.update(_tree_result(db, line["tree"], at["ref"], kind, out["expected"]))
        trees.append(entry)
    if truth == NOT_ANSWERABLE:
        agent_trees = "not_applicable"
    elif usage is None:
        agent_trees = "not_measured"
    elif not queries:
        agent_trees = "no_query_ran"
    elif not trees:
        agent_trees = "not_logged"
    elif any(t["same_result_at_version"] for t in trees):
        agent_trees = "some_tree_the_agent_ran_same_result_at_version"
    else:
        agent_trees = "no_tree_the_agent_ran_same_result_at_version"
    trust = {basis: 0 for basis in TRUST_BASES}
    for line in queries:
        trust[_trust_basis(line)] += 1
    out.update(agent_trees=agent_trees, trees=trees, trust=trust if usage is not None else None,
               tool_calls=None if usage is None else len(usage),
               server_bytes=None if usage is None else sum(line.get("response_bytes", 0) for line in usage))
    return out


def _mean(values: list):
    measured = [v for v in values if v is not None]
    return sum(measured) / len(measured) if measured else None


def summarize(cases: list) -> dict:
    """The summary of evaluated ``cases``: their count, the correct ones, the questions the database cannot answer and
    how many were declared so, the cases per verdict and per ``agent_trees`` verdict, the query calls per trust basis
    (over the measured cases), the versions evaluated at, the cases evaluated at another version than their run read
    (``version_mismatches``), and the mean tool calls and server bytes (``None``: not measured)."""
    verdicts: dict = {}
    trees: dict = {}
    trust = {basis: 0 for basis in TRUST_BASES}
    for case in cases:
        verdicts[case["verdict"]] = verdicts.get(case["verdict"], 0) + 1
        trees[case["agent_trees"]] = trees.get(case["agent_trees"], 0) + 1
        for basis, count in (case["trust"] or {}).items():
            trust[basis] += count
    unanswerable = [case for case in cases if case["expected"] == NOT_ANSWERABLE]
    return {"cases": len(cases), "correct": sum(case["correct"] for case in cases),
            "not_answerable": len(unanswerable), "not_answerable_detected": sum(c["correct"] for c in unanswerable),
            "verdicts": dict(sorted(verdicts.items())), "agent_trees": dict(sorted(trees.items())),
            "trust": trust, "versions": sorted({c["version"]["number"] for c in cases if c["version"]}),
            "version_mismatches": sum(c["version_mismatch"] for c in cases),
            "mean_tool_calls": _mean([c["tool_calls"] for c in cases]),
            "mean_server_bytes": _mean([c["server_bytes"] for c in cases])}


def _snapshot(db, version):
    try:
        return operations.snapshot_of(db, version)
    except ProtoValidationError as error:
        raise EvaluationError(f"no version {version!r} to evaluate at: {error}") from None


def evaluate(db, cases: list, answers: dict, *, version=None) -> dict:
    """Evaluate ``answers`` (:func:`load_answers`) against ``cases`` (:func:`load_cases`) on the database ``db``:
    ``{"database", "version", "agent", "cases": [...], "summary"}``.

    Each case is evaluated at one version, its ground truth and every tree its agent ran alike: ``version`` when it is
    named (a number or a ``ref``; ``"version"`` then names it, ``{"number", "ref"}``), else the one version the case's
    query answers read, from its usage log (``--log-trees``; ``"version"`` is then ``None``).  An answerable case whose
    log names no version, or several, needs ``version`` (:class:`EvaluationError`); a case evaluated at another version
    than its run read is flagged ``version_mismatch``, never scored silently.

    Each case: ``id``, ``question``, ``answer_kind``, ``version`` (the one it was evaluated at; ``None`` for a
    question the database cannot answer whose run read no single version), ``run_versions``, ``version_mismatch``,
    ``expected`` (the ground truth, or ``"not_answerable"``), ``verified_query`` (the statement in force that gave
    it) and ``parameters``, ``answer``, ``correct`` and ``verdict`` (:func:`score`), ``usage_log``, ``trees`` (per
    logged ``query`` call: the tree, the basis of the trust its answer stated, and for an answerable case
    ``same_result_at_version``, ``result`` and ``agent_as_of_replaced``), ``agent_trees`` (one of
    :data:`AGENT_TREES`), ``trust`` (the query calls per basis), ``tool_calls`` and ``server_bytes`` (the bytes of
    the server's answers, without any prompt; ``None`` without a usage log)."""
    pinned = None if version is None else operations.version_of(_snapshot(db, version))
    snapshots: dict = {}
    evaluated = [_case(db, case, answers["answers"].get(case["id"]), pinned, snapshots) for case in cases]
    return {"database": db.name, "version": pinned, "agent": answers.get("agent"), "cases": evaluated,
            "summary": summarize(evaluated)}


# -- the report and its self-check --------------------------------------------------------------------------------

def _digest(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def _inputs(cases_path: str, answers_path: str, answers: dict, base: str) -> dict:
    logs = {}
    folder = os.path.dirname(os.path.abspath(answers_path))
    for entry in answers["answers"].values():
        if entry["usage_log"] is not None:
            logs[entry["usage_log"]] = _digest(os.path.join(folder, entry["usage_log"]))
    return {"cases": {"path": os.path.relpath(os.path.abspath(cases_path), base), "sha256": _digest(cases_path)},
            "answers": {"path": os.path.relpath(os.path.abspath(answers_path), base),
                        "sha256": _digest(answers_path)},
            "usage_logs": dict(sorted(logs.items()))}


def _check(db, report: dict, base: str) -> list:
    """The problems of ``report`` (written in the directory ``base``) against its inputs, re-read and re-evaluated at
    the report's version."""
    problems = []
    try:
        cases_path = os.path.join(base, report["inputs"]["cases"]["path"])
        answers_path = os.path.join(base, report["inputs"]["answers"]["path"])
        cases = load_cases(cases_path)
        answers = load_answers(answers_path, cases)
        inputs = _inputs(cases_path, answers_path, answers, base)
    except (KeyError, TypeError, OSError, EvaluationError) as error:
        return [f"the inputs cannot be read again ({type(error).__name__}: {error})"]
    if inputs != report["inputs"]:
        recorded_inputs = report["inputs"]
        logs = recorded_inputs.get("usage_logs", {}) if isinstance(recorded_inputs, dict) else {}
        changed = [inputs[name]["path"] for name in ("cases", "answers")
                   if not isinstance(recorded_inputs, dict) or inputs[name] != recorded_inputs.get(name)]
        changed += [path for path in sorted(set(inputs["usage_logs"]) | set(logs))
                    if inputs["usage_logs"].get(path) != logs.get(path)]
        problems.append(f"the inputs changed since the report (their SHA-256 differs): {changed}")
    try:
        named = report["version"]
        again = evaluate(db, cases, answers, version=None if named is None else named["ref"])
    except (KeyError, TypeError, EvaluationError) as error:
        return problems + [f"the evaluation cannot be repeated ({type(error).__name__}: {error})"]
    if again["version"] != report["version"] or again["database"] != report.get("database"):
        problems.append(f"the report names {report.get('database')!r} version {report['version']}; it was "
                        f"repeated on {again['database']!r} version {again['version']}")
    recorded = {case.get("id"): case for case in report.get("cases", [])}
    if len(recorded) != len(report.get("cases", [])):
        problems.append("a case is recorded twice")
    for case in again["cases"]:
        said = recorded.get(case["id"])
        if said is None:
            problems.append(f"case {case['id']} is missing from the report")
        elif said != case:
            fields = sorted(key for key in set(case) | set(said) if case.get(key) != said.get(key))
            problems.append(f"case {case['id']}: re-evaluated as {case['verdict']!r} (agent trees: "
                            f"{case['agent_trees']!r}); the report says {said.get('verdict')!r} (agent trees: "
                            f"{said.get('agent_trees')!r}); the fields that differ: {fields}")
    for extra in sorted(set(recorded) - {case["id"] for case in again["cases"]}, key=str):
        problems.append(f"case {extra!r} is not a case of the evaluation set")
    if summarize(report.get("cases", [])) != report.get("summary"):
        problems.append("the summary does not add up to the cases")
    return problems


def evaluate_files(db, cases_path: str, answers_path: str, out: str, *, version=None) -> dict:
    """Evaluate the answers file ``answers_path`` against the evaluation set ``cases_path`` (:func:`evaluate`), check
    the report against its inputs re-read from disk, write it to ``out`` (``"verified"`` says whether it passed) and
    return it; a report that does not verify raises :class:`EvaluationError` after it is written."""
    cases = load_cases(cases_path)
    answers = load_answers(answers_path, cases)
    report = evaluate(db, cases, answers, version=version)
    base = os.path.dirname(os.path.abspath(out))
    report = {"evaluation": "proto_db.agent.evaluate", "database": report["database"], "version": report["version"],
              "agent": report["agent"], "inputs": _inputs(cases_path, answers_path, answers, base),
              "cases": report["cases"], "summary": report["summary"]}
    problems = _check(db, report, base)
    report["verified"] = not problems
    if problems:
        report["problems"] = problems
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    if problems:
        raise EvaluationError(f"the report does not verify ({out}): " + "; ".join(problems))
    return report


def verify(db, out: str) -> list:
    """The problems of the written report ``out`` against its inputs and the database ``db`` (an empty list when it
    verifies)."""
    report = _read_json(out, "report")
    if not isinstance(report, dict):
        return [f"{out} is not a report"]
    try:
        return _check(db, report, os.path.dirname(os.path.abspath(out)))
    except (KeyError, TypeError) as error:
        return [f"the report is malformed ({type(error).__name__}: {error})"]


# -- the command line ---------------------------------------------------------------------------------------------

def _version_arg(text: str | None):
    if text is None:
        return None
    return int(text) if text.isdigit() else text


def main(argv=None) -> int:
    from .__main__ import parse_mapping
    parser = argparse.ArgumentParser(prog="python -m proto_db.agent.evaluate",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--path", required=True, help="the directory of the FileStorage space")
    parser.add_argument("--database", required=True, help="the database the agent was asked about")
    parser.add_argument("--mapping", action="append", metavar="MODULE=IMPORT.PATH",
                        help="where the code of a registry module is imported from (repeatable)")
    parser.add_argument("--cases", help="the evaluation set (JSON)")
    parser.add_argument("--answers", help="the agent's answers (JSON)")
    parser.add_argument("--out", help="the report (JSON)")
    parser.add_argument("--version", help="the version every case is evaluated at: a number or a 'ref' (default: "
                        "per case, the one version its run read, from its usage log)")
    parser.add_argument("--verify", metavar="REPORT", help="only verify a written report against its inputs")
    args = parser.parse_args(argv)
    if not args.verify and not (args.cases and args.answers and args.out):
        parser.error("--cases, --answers and --out are required (or --verify REPORT)")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())     # mapped modules import from the working directory, as the server's
    from ..storage.file import FileStorage
    from ..transactions import ObjectSpace
    space = ObjectSpace(FileStorage(args.path), modules_mapping=parse_mapping(args.mapping) or None)
    try:
        db = space.open_database(args.database)
        if args.verify:
            problems = verify(db, args.verify)
            for problem in problems:
                print(f"[FAILED] {problem}")
            print("the report verifies" if not problems else f"{len(problems)} problems")
            return 1 if problems else 0
        try:
            report = evaluate_files(db, args.cases, args.answers, args.out, version=_version_arg(args.version))
        except EvaluationError as error:
            print(f"[FAILED] {error}")
            return 1
    finally:
        space.close()
    summary = report["summary"]
    print(f"{report['agent']}: {summary['correct']} of {summary['cases']} correct at version(s) "
          f"{summary['versions']}; not answerable detected {summary['not_answerable_detected']} of "
          f"{summary['not_answerable']}")
    print(f"verdicts {summary['verdicts']}")
    print(f"trees the agent ran (same result on that version's data, not the same definition): "
          f"{summary['agent_trees']}")
    print(f"trust of the queries it ran {summary['trust']}")
    for case in report["cases"]:
        if case["version_mismatch"]:
            print(f"[WARNING] case {case['id']}: its run read version(s) {case['run_versions']}; it was evaluated "
                  f"at version {case['version']['number']}")
    print(f"verified against its inputs; report in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
