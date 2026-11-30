"""The agent experiment of the semantic model: correct answers of an agent with and without the catalog (spec
sections 3 and 15; Task 12; preflight F19, F33, F36).

::

    python -m benchmarks.semantic.agent_experiment --agent-cmd "<template>" --out FILE --model NAME
        [--workdir DIR] [--modes catalog,raw,checked] [--questions q01,q02,...] [--timeout SECONDS]
        [--schema acme|erp] [--repetitions N]
    python -m benchmarks.semantic.agent_experiment --verify FILE
    python -m benchmarks.semantic.agent_experiment --combine OUT FILE FILE...

Each question of ``benchmarks/semantic/questions.json`` (``--schema acme``, the default; the ERP schema's
``questions-erp.json`` with ``--schema erp``) is asked ``--repetitions`` times (the CLI's default is 5, the protocol
of spec section 9; :func:`run_experiment`'s is 1) in each mode of the MCP server
(``python -m proto_db.agent``) over the demo's database:

- ``catalog``: the agent interface as the demo shows it (the catalog: meanings, provenance, sensitivity);
- ``raw``: the control group (``--raw``): the stored structure only.  The control agent still sees the stored
  type names and attribute names (``acme.sales.Customer``, ``credit_limit``), but none of their meaning, labels,
  synonyms, units or computed attributes (spec section 11);
- ``checked`` (mode C, ``--checked``): the catalog mode plus ``check_query``: the server serves the tool, and ``query``
  answers the diagnostics of :mod:`proto_db.semantic.diagnostics` instead of rows when one is an error (spec section
  8.2; D80).  Diagnostics run in this mode only, so ``catalog`` stays the baseline of the 2026-11-18 run.

The database is built by the demo (:func:`docs.kit.semantic.semantic_demo.build_database`, steps 3 and 4) in
``--workdir`` (default ``FILE`` without its extension, plus ``.work``), or reused when it is already there.  The
ground truth is computed before any agent runs, in this process, by running each question's named query
(``docs/kit/semantic/queries.py``, ``QUESTIONS``) in catalog mode: each question is one tree, whose answer is its
one row (:func:`_answer_of`); the space is closed before the agents start.

The agent command is the operator's choice: a template with ``{mcp_config}`` (the path of an MCP client
configuration, the ``mcpServers`` form, that starts the server in the run's mode) and ``{question}`` (the
prompt: the question and the answer format).  The template is split as a shell would split it (``shlex``), then
each placeholder is replaced inside its word, so the question is always one argument and never reaches a shell.
Each agent run starts in a fresh empty directory outside the results and the work directory (``--agent-dir``),
with a timeout; the configuration's path names no arm.  The agent should be restricted to the server's
four tools (five in ``checked`` mode).  The harness never sees the model: ``--model`` names it in the results.

Scoring never judges by similarity.  The answer is the last stdout line that starts with ``ANSWER:``:

- a number must parse as a plain decimal (digits, an optional sign and decimal point) and equal the ground truth
  after ``Decimal`` parsing (``1980`` equals ``1980.00``; ``1,980.00``, ``$1980`` and ``1980 units`` are
  unparsable);
- a date must be ``YYYY-MM-DD`` and equal; a cell name must be equal, character for character;
- a question the database cannot answer is correct only when the agent declares ``NOT ANSWERABLE``; any other
  answer to it is incorrect, and the declaration is incorrect for a question that can be answered;
- a declaration not written exactly (``NOT ANSWERABLE.``, ``**Not answerable**``) is a malformed declaration,
  incorrect for every question;
- a run whose agent exited with an error or timed out is never correct, whatever it printed.

The server counts what each run costs: ``--usage-log`` makes it append one line per tool call, and a run records
``tool_calls`` (the lines) and ``context_bytes`` (the prompt plus every answer's bytes), both ``null`` when not
measured.  ``--combine OUT FILE FILE...`` (:func:`combine`) merges verified reports of several models into one.

The run is self-reporting.  Every run's transcript (the command, the prompt, stdout, stderr, the exit code, the
time) is written to ``FILE`` without its extension, plus ``.transcripts/``, as it ends; the results (``FILE``)
name the model, the commit (and whether the tree was dirty), the database version read, every run's verdict and
a per-mode summary (with the number of runs per verdict).  Before the results are written, every run is
re-scored from its transcript on disk and the summary recounted; a run the transcript contradicts, a malformed
transcript, a missing or duplicated run, or a summary that does not add up is written with the results
(``"verified": false`` and ``"problems"``) and the command exits 1.  ``--verify FILE`` (:func:`verify`) repeats
that check on a written report.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import sysconfig
import tempfile
import time
from decimal import Decimal, InvalidOperation

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO not in sys.path:
    sys.path.insert(0, REPO)        # the kit's modules import as docs.kit.semantic.* (preflight F41)

QUESTIONS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "questions.json")
ERP_QUESTIONS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "questions-erp.json")
#: The schemas of the experiment: the demo's company (``acme``) and the ERP of spec section 9 (``erp``).
SCHEMAS = ("acme", "erp")
#: Where the ERP's modules are imported from (``erp_model``, ``erp_sales``).
TUTORIAL = os.path.join(REPO, "examples", "tutorial")
#: The repetitions per question of the experiment's protocol (spec section 9), and the models it needs.
PROTOCOL_REPETITIONS, PROTOCOL_MODELS = 5, 2
MODES = ("catalog", "raw", "checked")
ANSWER_KINDS = ("number", "date", "cell")
NOT_ANSWERABLE = "not_answerable"
#: What the agent answers when the database does not hold what a question needs (case does not matter).
DECLARATION = "NOT ANSWERABLE"
SERVER = "proto_db"
#: Seconds the harness waits for the output of an agent it killed on a timeout.
KILL_GRACE = 10

_NUMBER = re.compile(r"[+-]?\d+(\.\d+)?")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
#: The letters of a declaration that is not written exactly (``NOT ANSWERABLE.``, ``**Not answerable**``).
_MALFORMED_DECLARATION = "notanswerable"


class ExperimentError(Exception):
    """The experiment cannot run as asked: a malformed question file, template or ground truth."""


# -- the questions and their ground truth ------------------------------------------------------------------------

def _queries():
    from docs.kit.semantic import queries
    return queries


#: The axes of the questions of the ERP experiment (spec section 9): the complexity of the question, and the
#: kind of meaning it depends on (``None``: none).
COMPLEXITIES = (1, 2, 3)
MEANINGS = (None, "agreed_vs_current", "unit_dependent_term", "opaque_status", "implicit_unit")


def _truth_table(erp: bool) -> dict:
    """The named queries the ground truth of a question file may name: the demo's, or the ERP's."""
    queries = _queries()
    return queries.ERP_QUESTIONS if erp else queries.QUESTIONS


def _check_schema(schema: str) -> None:
    if schema not in SCHEMAS:
        raise ExperimentError(f"schema {schema!r} is not one of {SCHEMAS}")


def _database_name(schema: str) -> str:
    """The name of the schema's database in its space."""
    from docs.kit.semantic import erp_experiment
    return erp_experiment.DATABASE if schema == "erp" else _queries().DATABASE


def _mapping(schema: str) -> dict:
    """The schema's ``modules_mapping``."""
    from docs.kit.semantic import erp_experiment
    return dict(erp_experiment.MAPPING if schema == "erp" else _queries().MAPPING)


def _questions_file(schema: str) -> str:
    return ERP_QUESTIONS_FILE if schema == "erp" else QUESTIONS_FILE


def load_questions(path: str = QUESTIONS_FILE, *, erp: bool = False) -> list:
    """The questions of ``path``, checked: unique ids and texts; per question either ``"not_answerable"`` or an
    answer kind of :data:`ANSWER_KINDS` and a ground truth naming a query of ``queries.QUESTIONS`` and nothing else
    (``queries.ERP_QUESTIONS`` with ``erp``, the ERP experiment's file, whose questions also carry ``complexity`` (1, 2 or 3) and ``meaning`` (:data:`MEANINGS`))."""
    with open(path, encoding="utf-8") as f:
        questions = json.load(f)["questions"]
    named_queries = _truth_table(erp)
    ids, texts = set(), set()
    for q in questions:
        where = q.get("id")
        if not isinstance(where, str) or where in ids or not q.get("question") or q["question"] in texts:
            raise ExperimentError(f"question {where!r}: a missing or duplicated id or text")
        ids.add(where)
        texts.add(q["question"])
        if erp and (q.get("complexity") not in COMPLEXITIES or "meaning" not in q or q["meaning"] not in MEANINGS):
            raise ExperimentError(f"question {where}: a complexity of {COMPLEXITIES} and a meaning of {MEANINGS} "
                                  f"are required")
        truth = q.get("ground_truth")
        if truth == NOT_ANSWERABLE:
            if "answer" in q:
                raise ExperimentError(f"question {where}: a question that cannot be answered has no answer kind")
            continue
        if q.get("answer") not in ANSWER_KINDS:
            raise ExperimentError(f"question {where}: answer kind {q.get('answer')!r} is not one of {ANSWER_KINDS}")
        if not isinstance(truth, dict) or truth.get("query") not in named_queries:
            raise ExperimentError(f"question {where}: the ground truth names no query of the question tables")
        if set(truth) != {"query"}:
            raise ExperimentError(f"question {where}: a ground truth is one query and nothing else (no client-side "
                                  f"step), not {sorted(truth)}")
    return questions


def build_database(workdir: str, schema: str = "acme") -> str:
    """The path of the schema's space in ``workdir``, built unless it is already there: the demo's (steps 3 and 4)
    for ``acme`` (its own output goes to ``workdir/build.log``), ``erp_experiment.build`` for ``erp``."""
    _check_schema(schema)
    from proto_db import FileStorage, ObjectSpace
    path = os.path.join(workdir, "space")
    if os.path.isdir(path):
        space = ObjectSpace(FileStorage(path), modules_mapping=_mapping(schema))
        try:
            space.open_database(_database_name(schema))
            return path
        finally:
            space.close()
    os.makedirs(workdir, exist_ok=True)
    if schema == "erp":
        from docs.kit.semantic import erp_experiment
        erp_experiment.build(path)
        return path
    from docs.kit.semantic import semantic_demo
    with open(os.path.join(workdir, "build.log"), "w", encoding="utf-8") as log, contextlib.redirect_stdout(log):
        semantic_demo.build_database(workdir)
    return path


def starting_cells(db) -> dict:
    """The cells the ground-truth queries start from, found through the agent interface: the company
    (``list_entities``) and each product by name (a query from the company)."""
    from proto_db.agent import operations
    queries = _queries()
    cells = {"company": queries.company_cell(operations.list_entities(db, queries.COMPANY))}
    for name in queries.PRODUCT_NAMES:
        found = operations.query(db, operations.from_json(queries.product_named(cells["company"], name)))
        cells[name] = queries.widget_cell(found)
    return cells


def _answer_of(kind: str, answer: dict) -> str:
    """The ground-truth answer of a question of ``kind`` from the agent interface's JSON ``answer`` to its one
    tree: the rows must be exactly one row; a ``cell`` is its ``entity.cell``; a ``number`` or a ``date`` is the
    row's only value (the value of an aggregate, or the one selected value).  Anything else is ``ValueError``:
    a question whose tree needs a step on the client has no ground truth here."""
    rows = answer["rows"]
    if len(rows) != 1:
        raise ValueError(f"{len(rows)} rows, not one")
    [row] = rows
    if kind == "cell":
        entity = row.get("entity")
        if not isinstance(entity, dict) or not isinstance(entity.get("cell"), str) or "#" not in entity["cell"]:
            raise ValueError(f"a ground truth of kind cell is a row of {sorted(row)}")
        return entity["cell"]
    if kind not in ("number", "date"):
        raise ValueError(f"no answer of kind {kind!r}")
    values = row["values"] if "values" in row else row
    if len(values) != 1:
        raise ValueError(f"a ground truth of kind {kind} is one value, not {sorted(values)}")
    [value] = values.values()
    if kind == "number":
        number = Decimal(str(value))
        if not number.is_finite():
            raise ValueError(f"a ground truth of kind number is {value!r}")
        return str(number)
    if not isinstance(value, str) or not _DATE.fullmatch(value):
        raise ValueError(f"a ground truth of kind date is {value!r}")
    return value


def ground_truth(space_path: str, questions: list, schema: str = "acme") -> dict:
    """Per question id: ``{"answer": kind, "expected": the answer in JSON form, "query": the tree run}``
    (``expected`` is ``"not_answerable"`` and the rest ``None`` for a question the database cannot answer),
    computed in catalog mode on the current version of the space at ``space_path`` (of ``schema``), which is closed
    after."""
    _check_schema(schema)
    from proto_db import FileStorage, ObjectSpace
    space = ObjectSpace(FileStorage(space_path), modules_mapping=_mapping(schema))
    try:
        db = space.open_database(_database_name(schema))
        if schema == "erp":
            from docs.kit.semantic import erp_experiment
            return ground_truth_in(db, questions, erp_experiment.starting_cells(db), erp=True)
        return ground_truth_in(db, questions, starting_cells(db))
    finally:
        space.close()


def ground_truth_in(db, questions: list, cells: dict, *, erp: bool = False) -> dict:
    """:func:`ground_truth` over the open database ``db``, from the starting ``cells`` (``erp``: the ERP's named
    queries)."""
    from proto_db.agent import operations
    named_queries = _truth_table(erp)
    out = {}
    for q in questions:
        truth = q["ground_truth"]
        if truth == NOT_ANSWERABLE:
            out[q["id"]] = {"answer": None, "expected": NOT_ANSWERABLE, "query": None}
            continue
        tree = named_queries[truth["query"]](cells)
        answer = operations.to_json(operations.query(db, operations.from_json(tree)))
        try:
            expected = _answer_of(q["answer"], answer)
        except ValueError as error:
            raise ExperimentError(f"question {q['id']}: {error}") from error
        out[q["id"]] = {"answer": q["answer"], "expected": expected, "query": tree}
    return out


def database_version(space_path: str, schema: str = "acme") -> int:
    """The number of the current version of the schema's database (the version the agents read: they never
    write)."""
    _check_schema(schema)
    from proto_db import FileStorage, ObjectSpace
    from proto_db.semantic import semantic
    space = ObjectSpace(FileStorage(space_path), modules_mapping=_mapping(schema))
    try:
        tr = space.open_database(_database_name(schema)).new_transaction()
        try:
            return semantic(tr).version()["number"]
        finally:
            tr.abort()
    finally:
        space.close()


# -- one run of the agent ----------------------------------------------------------------------------------------

def prompt(question: str) -> str:
    """What the agent is asked: the question, the rule on sources and the answer format (the same in every mode)."""
    return (f"You are answering one question about a company's business database.  Use only the tools of the MCP "
            f"server '{SERVER}'; do not use files, the web or any other source.\n"
            f"Question: {question}\n"
            "When you are done, end your reply with exactly one line of the form\n"
            "ANSWER: <answer>\n"
            "where <answer> is a plain number (digits, an optional minus sign and decimal point; no units, currency "
            "signs or thousands separators), a date as YYYY-MM-DD, the cell name of an entity exactly as the "
            f"database gives it (when the question asks which entity), or {DECLARATION} when the database does not "
            "hold what the question needs.")


def agent_argv(template: str, mcp_config: str, question: str) -> list:
    """The agent's command line: ``template`` split as a shell would, each placeholder replaced in its word."""
    if "{mcp_config}" not in template or "{question}" not in template:
        raise ExperimentError("the agent command must contain {mcp_config} and {question}")
    return [word.replace("{mcp_config}", mcp_config).replace("{question}", question)
            for word in shlex.split(template)]


def _server_command() -> list:
    """This interpreter, in this process's GIL mode."""
    free_threaded = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
    return [sys.executable, *(["-X", "gil=1"] if free_threaded and sys._is_gil_enabled() else [])]


def write_mcp_config(directory: str, space_path: str, mode: str, *, schema: str = "acme",
                     usage_log: str | None = None) -> str:
    """Write the MCP client configuration of ``mode`` in ``directory`` and return its path: one server,
    ``proto_db``, which is ``python -m proto_db.agent`` over the schema's database (``--raw`` in raw mode, ``--checked`` in checked mode), with
    this repository first on its ``PYTHONPATH`` (and ``examples/tutorial`` for ``erp``, where its modules
    are).
    ``usage_log`` is the file the server appends one line per tool call to (``None``: not measured).  The path names no mode (``<directory>/server-<n>/mcp.json``,
    ``n`` the mode's position in :data:`MODES`): only the configuration's content says which arm it serves."""
    if mode not in MODES:
        raise ExperimentError(f"mode {mode!r} is not one of {MODES}")
    _check_schema(schema)
    command, *flags = _server_command()
    mapping = [arg for name, target in _mapping(schema).items() for arg in ("--mapping", f"{name}={target}")]
    args = [*flags, "-m", "proto_db.agent", "--path", space_path, "--database", _database_name(schema), *mapping]
    args.append("--baseline")      # the 2026-11-18 interface in every mode (spec section 9)
    if mode in ("raw", "checked"):
        args.append(f"--{mode}")
    if usage_log is not None:
        args += ["--usage-log", usage_log]
    paths = [REPO, *([TUTORIAL] if schema == "erp" else []), *filter(None, os.environ.get("PYTHONPATH", "").split(os.pathsep))]
    config = {"mcpServers": {SERVER: {"type": "stdio", "command": command, "args": args,
                                      "env": {"PYTHONPATH": os.pathsep.join(paths)}}}}
    folder = os.path.join(directory, f"server-{MODES.index(mode) + 1}")
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, "mcp.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=2)
    return path


def run_agent(argv: list, cwd: str, timeout: float, grace: float = KILL_GRACE) -> dict:
    """Run the agent; on a timeout its whole process group is killed (an agent starts the server as a child),
    and its output is awaited at most ``grace`` seconds more (a descendant that left the group may hold the
    pipes)."""
    started = time.monotonic()
    group = {"start_new_session": True} if hasattr(os, "killpg") else {}
    try:
        process = subprocess.Popen(argv, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace", **group)
    except OSError as error:
        return {"stdout": "", "stderr": f"the agent could not start: {error}", "exit_code": None,
                "timed_out": False, "seconds": round(time.monotonic() - started, 3)}
    try:
        stdout, stderr = process.communicate(timeout=timeout)
        timed_out = False
    except subprocess.TimeoutExpired:
        if group:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
        try:
            stdout, stderr = process.communicate(timeout=grace)
        except subprocess.TimeoutExpired:     # a descendant outside the group keeps the pipes open
            process.kill()
            process.wait(timeout=grace)
            for pipe in (process.stdout, process.stderr):
                pipe.close()                    # the harness stops reading; the descendant's writes now fail
            stdout, stderr = "", f"(the output was not collected: the pipes stayed open {grace} s after the kill)"
        timed_out = True
    return {"stdout": stdout, "stderr": stderr, "exit_code": None if timed_out else process.returncode,
            "timed_out": timed_out, "seconds": round(time.monotonic() - started, 3)}


# -- scoring -----------------------------------------------------------------------------------------------------

def parse_answer(stdout: str):
    """The text after the last line of ``stdout`` that starts with ``ANSWER:``, stripped; ``None`` without one."""
    found = None
    for line in stdout.splitlines():
        line = line.strip()
        if line.startswith("ANSWER:"):
            found = line[len("ANSWER:"):].strip()
    return found


def score(kind, expected: str, answer, *, exit_code, timed_out: bool) -> tuple:
    """``(correct, verdict)`` of one answer.  ``kind`` is ``None`` for a question that cannot be answered
    (``expected`` is then ``"not_answerable"``)."""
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


def _mean(values: list):
    """The mean of the measured (non-``None``) values; ``None`` when there is none."""
    measured = [v for v in values if v is not None]
    return sum(measured) / len(measured) if measured else None


def summarize(runs: list, modes) -> dict:
    """Per mode: runs, correct answers, failed runs (an error exit or a timeout), the questions the database
    cannot answer with how many of them the agent declared so, the number of runs per verdict, and ``by_question``:
    per question id its correct runs, runs and the mean tool calls and context bytes (``None``: not measured)."""
    out = {}
    for mode in modes:
        mine = [run for run in runs if run["mode"] == mode]
        unanswerable = [run for run in mine if run["expected"] == NOT_ANSWERABLE]
        verdicts: dict = {}
        by_question: dict = {}
        for run in mine:
            verdicts[run["verdict"]] = verdicts.get(run["verdict"], 0) + 1
            by_question.setdefault(run["id"], []).append(run)
        out[mode] = {"runs": len(mine), "correct": sum(run["correct"] for run in mine),
                     "failed_runs": sum(run["timed_out"] or run["exit_code"] != 0 for run in mine),
                     "not_answerable": len(unanswerable),
                     "not_answerable_detected": sum(run["correct"] for run in unanswerable),
                     "verdicts": dict(sorted(verdicts.items())),
                     "by_question": {qid: {"correct": sum(r["correct"] for r in rs), "runs": len(rs),
                                           "mean_tool_calls": _mean([r["tool_calls"] for r in rs]),
                                           "mean_context_bytes": _mean([r["context_bytes"] for r in rs])}
                                     for qid, rs in sorted(by_question.items())}}
    return out


# -- the experiment ----------------------------------------------------------------------------------------------

def read_usage(usage_log: str) -> list:
    """The usage lines of a run's server log (``{"tool", "request_bytes", "response_bytes"}``): a line that is
    not a complete JSON object (the server was killed while writing it) is not a tool call that was answered."""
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


def usage_counts(text: str, usage) -> dict:
    """A run's cost measures from its usage lines: ``tool_calls`` and ``context_bytes`` (the UTF-8 bytes of the
    prompt ``text`` plus every ``response_bytes``); both ``None`` when ``usage`` is ``None`` (not measured)."""
    if usage is None:
        return {"tool_calls": None, "context_bytes": None}
    return {"tool_calls": len(usage),
            "context_bytes": len(text.encode("utf-8")) + sum(entry["response_bytes"] for entry in usage)}


def _commit() -> dict:
    def git(*args):
        done = subprocess.run(["git", "-C", REPO, *args], capture_output=True, text=True)
        return done.stdout.strip() if done.returncode == 0 else None
    try:
        sha = git("rev-parse", "HEAD")
        dirty = git("status", "--porcelain", "--untracked-files=no")
    except OSError:
        sha, dirty = None, None
    return {"sha": sha or "unknown", "dirty": None if dirty is None else dirty != ""}


def _now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")


def _base(out: str) -> str:
    return os.path.splitext(os.path.abspath(out))[0]


def run_experiment(template: str, out: str, *, model: str, workdir: str | None = None, modes=MODES,
                   ids=None, timeout: float = 600, truth_out: str | None = None,
                   agent_dir: str | None = None, repetitions: int = 1, schema: str = "acme") -> dict:
    """Run every question (or those of ``ids``) of ``schema`` in every mode of ``modes``, ``repetitions`` times
    each (the API's default is one; the protocol of spec section 9 asks for 5), check the results against the
    transcripts, write them to ``out`` (``"verified"`` says whether they passed) and return them; a run that does
    not verify raises :class:`ExperimentError` after it is written.  ``truth_out`` writes the ground truth, by
    question text, before any agent runs: only for the harness's own planted agents, never for a real one.
    Each agent run starts in a fresh empty directory created under ``agent_dir`` (default: the system's
    temporary directory), which must lie outside the results and the work directory, so nothing the harness
    writes is nearby.  Every run's server appends its usage line per tool call to a log of its own, which is
    copied into the run's transcript: the run's ``tool_calls`` and ``context_bytes`` come from it."""
    _check_schema(schema)
    if not isinstance(repetitions, int) or repetitions < 1:
        raise ExperimentError(f"repetitions must be an integer of at least 1, not {repetitions!r}")
    erp = schema == "erp"
    questions = load_questions(_questions_file(schema), erp=erp)
    if ids is not None:
        unknown = set(ids) - {q["id"] for q in questions}
        if unknown:
            raise ExperimentError(f"unknown question ids: {sorted(unknown)}")
        questions = [q for q in questions if q["id"] in set(ids)]
    agent_argv(template, "", "")                        # the template is checked before anything runs
    workdir = os.path.abspath(workdir or _base(out) + ".work")
    started = _now()
    space = build_database(workdir, schema)
    truth = ground_truth(space, questions, schema)
    version = database_version(space, schema)
    if truth_out is not None:
        with open(truth_out, "w", encoding="utf-8") as f:
            json.dump({q["question"]: {"id": q["id"], **truth[q["id"]]} for q in questions}, f, indent=2)
    transcripts = _base(out) + ".transcripts"
    agent_dir = os.path.abspath(agent_dir or tempfile.gettempdir())
    for tree in (workdir, os.path.dirname(os.path.abspath(out))):
        if os.path.commonpath([agent_dir, tree]) == tree:
            raise ExperimentError(f"the agents' directory {agent_dir} lies inside {tree}: the agent could read "
                                  f"what the harness writes there")
    os.makedirs(agent_dir, exist_ok=True)
    os.makedirs(transcripts, exist_ok=True)
    runs = []
    for mode in modes:
        for q in questions:
            for repetition in range(1, repetitions + 1):
                # a configuration and a usage log of this run alone (a log is emptied before the run starts)
                usage_dir = os.path.join(workdir, "usage", f"run-{len(runs) + 1}")
                os.makedirs(usage_dir, exist_ok=True)
                usage_log = os.path.join(usage_dir, "usage.jsonl")
                open(usage_log, "w", encoding="utf-8").close()
                config = write_mcp_config(usage_dir, space, mode, schema=schema, usage_log=usage_log)
                text = prompt(q["question"])
                argv = agent_argv(template, config, text)
                done = run_agent(argv, tempfile.mkdtemp(prefix="agent-", dir=agent_dir), timeout)
                usage = read_usage(usage_log)
                name = os.path.join(os.path.basename(transcripts), f"{mode}-{q['id']}-r{repetition}.json")
                with open(os.path.join(os.path.dirname(transcripts), name), "w", encoding="utf-8") as f:
                    json.dump({"id": q["id"], "mode": mode, "repetition": repetition, "argv": argv, "prompt": text,
                               "usage": usage, **done}, f, indent=2)
                expected = truth[q["id"]]
                answer = parse_answer(done["stdout"])
                correct, verdict = score(expected["answer"], expected["expected"], answer,
                                         exit_code=done["exit_code"], timed_out=done["timed_out"])
                runs.append({"id": q["id"], "mode": mode, "repetition": repetition, "question": q["question"],
                             "answer_kind": expected["answer"], "expected": expected["expected"], "answer": answer,
                             "correct": correct, "verdict": verdict, "exit_code": done["exit_code"],
                             "timed_out": done["timed_out"], "seconds": done["seconds"], "transcript": name,
                             **usage_counts(text, usage)})
                print(f"{mode:7} {q['id']} r{repetition}: {verdict} (answer {answer!r}, expected "
                      f"{expected['expected']!r}, {done['seconds']:.1f} s, {runs[-1]['tool_calls']} tool calls)",
                      flush=True)
    report = {"model": model, "commit": _commit(), "agent_command": template, "python": sys.version,
              "started": started, "finished": _now(), "database": {"workdir": workdir, "version": version},
              "schema": schema, "repetitions": repetitions, "modes": list(modes), "question_ids": [q["id"] for q in questions],
              "ground_truth": {q["id"]: {"query": truth[q["id"]]["query"]}
                               for q in questions},
              "runs": runs, "summary": summarize(runs, modes)}
    problems = _check(report, os.path.dirname(os.path.abspath(out)))
    report["verified"] = not problems
    if problems:
        report["problems"] = problems
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    if problems:
        raise ExperimentError(f"the run does not verify ({out}): " + "; ".join(problems))
    return report


def _check(report: dict, base: str) -> list:
    problems = []
    repetitions = report.get("repetitions", 1)
    expected_runs = {(qid, mode, k) for qid in report["question_ids"] for mode in report["modes"]
                     for k in range(1, repetitions + 1)}
    seen = [(run["id"], run["mode"], run.get("repetition", 1)) for run in report["runs"]]
    if len(seen) != len(set(seen)):
        problems.append("a run is recorded twice")
    for qid, mode, k in sorted(set(seen) - expected_runs):
        problems.append(f"run {qid} ({mode}) repetition {k} is not one of the report's runs")
    for qid, mode, k in sorted(expected_runs - set(seen)):
        problems.append(f"run {qid} ({mode}) repetition {k} is missing")
    for run in report["runs"]:
        where = f"run {run['id']} ({run['mode']}) repetition {run.get('repetition', 1)}"
        try:
            with open(os.path.join(base, run["transcript"]), encoding="utf-8") as f:
                recorded = json.load(f)
            if not isinstance(recorded, dict):
                raise ValueError(f"a {type(recorded).__name__}, not an object")
        except (OSError, ValueError) as error:
            problems.append(f"{where}: its transcript cannot be read ({error})")
            continue
        try:
            answer = parse_answer(recorded["stdout"])
            verdict = score(run["answer_kind"], run["expected"], answer, exit_code=recorded["exit_code"],
                            timed_out=recorded["timed_out"])
            names = (recorded["id"], recorded["mode"], recorded.get("repetition", 1))
            usage = recorded.get("usage")
            counts = usage_counts(recorded["prompt"], usage)
        except (KeyError, TypeError, AttributeError) as error:
            problems.append(f"{where}: its transcript is malformed ({type(error).__name__}: {error})")
            continue
        if names != (run["id"], run["mode"], run.get("repetition", 1)) or answer != run["answer"] \
                or verdict != (run["correct"], run["verdict"]):
            problems.append(f"{where}: the transcript gives answer {answer!r}, {verdict}; the report says "
                            f"{run['answer']!r}, {(run['correct'], run['verdict'])}")
        for name, value in counts.items():
            if run.get(name) != value:
                problems.append(f"{where}: the transcript's usage gives {name} {value!r}; the report says "
                                f"{run.get(name)!r}")
        if run["correct"] and (recorded["exit_code"] != 0 or recorded["timed_out"]):
            problems.append(f"{where}: counted correct although the agent failed")
    if summarize(report["runs"], report["modes"]) != report["summary"]:
        problems.append("the summary does not add up to the runs")
    return problems


def verify(out: str) -> list:
    """The problems of the written report ``out`` against its transcripts (an empty list when it verifies)."""
    with open(out, encoding="utf-8") as f:
        report = json.load(f)
    return _check(report, os.path.dirname(os.path.abspath(out)))


def _protocol_gaps(reports: list, summary: dict, repetitions: int) -> list:
    """Why the combined reports fall short of the protocol of spec section 9 (empty: they meet it): fewer than
    :data:`PROTOCOL_MODELS` models, fewer than :data:`PROTOCOL_REPETITIONS` repetitions, reports of different
    schemas, or a report that does not cover every question of its schema's file and every mode of
    :data:`MODES` with at least that many runs per question and mode."""
    gaps = []
    if len(summary) < PROTOCOL_MODELS:
        gaps.append(f"{len(summary)} models, {PROTOCOL_MODELS} are needed")
    if repetitions < PROTOCOL_REPETITIONS:
        gaps.append(f"{repetitions} repetitions, {PROTOCOL_REPETITIONS} are needed")
    if len({report["schema"] for report in reports}) > 1:
        gaps.append("the reports are of different schemas")
    for report in reports:
        wanted = {q["id"] for q in load_questions(_questions_file(report["schema"]), erp=report["schema"] == "erp")}
        for mode in MODES:
            runs = {qid: 0 for qid in wanted}
            for qid, counts in summary[report["model"]].get(mode, {}).get("by_question", {}).items():
                if qid in runs:
                    runs[qid] = counts["runs"]
            short = sorted(qid for qid, count in runs.items() if count < PROTOCOL_REPETITIONS)
            if short:
                gaps.append(f"{report['model']} ({mode}) has fewer than {PROTOCOL_REPETITIONS} runs of "
                            f"{len(short)} questions ({short[0]}...)")
    return gaps


def combine(paths: list, out: str) -> dict:
    """Merge the written reports ``paths`` (one per model) into ``out`` and return the combined report:
    ``models``, ``repetitions`` (the least of the reports), ``meets_protocol`` (at least
    :data:`PROTOCOL_MODELS` models, one schema, and every question and mode run :data:`PROTOCOL_REPETITIONS`
    times by every model: spec section 9; ``protocol_gaps`` says what is missing), the ``reports``
    (path, model, schema, repetitions, commit, database version) and per model its ``summary``.  A report that does
    not verify against its transcripts, or a second report of a model, is refused."""
    if not paths:
        raise ExperimentError("there is no report to combine")
    reports, summary = [], {}
    for path in paths:
        problems = verify(path)
        if problems:
            raise ExperimentError(f"{path} does not verify: " + "; ".join(problems))
        with open(path, encoding="utf-8") as f:
            report = json.load(f)
        if report["model"] in summary:
            raise ExperimentError(f"two reports name the model {report['model']!r}")
        summary[report["model"]] = report["summary"]
        reports.append({"path": os.path.abspath(path), "model": report["model"], "schema": report.get("schema", "acme"),
                        "repetitions": report.get("repetitions", 1), "commit": report["commit"],
                        "database_version": report["database"]["version"]})
    repetitions = min(report["repetitions"] for report in reports)
    gaps = _protocol_gaps(reports, summary, repetitions)
    combined = {"models": list(summary), "repetitions": repetitions, "meets_protocol": not gaps,
                "protocol_gaps": gaps, "reports": reports, "summary": summary}
    with open(out, "w", encoding="utf-8") as f:
        json.dump(combined, f, indent=2)
    return combined


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_experiment",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--agent-cmd", help="the agent command template, with {mcp_config} and {question}")
    parser.add_argument("--out", help="the results file (JSON)")
    parser.add_argument("--model", help="the model the agent runs (named in the results)")
    parser.add_argument("--workdir", help="where the demo's database is built or reused")
    parser.add_argument("--modes", default=",".join(MODES), help="catalog, raw and checked (default: all three)")
    parser.add_argument("--questions", help="comma-separated question ids (default: all)")
    parser.add_argument("--timeout", type=float, default=600, help="seconds per agent run (default 600)")
    parser.add_argument("--truth-out", help="write the ground truth here first: for the planted agents only")
    parser.add_argument("--agent-dir", help="where each agent run gets a fresh empty directory (default: the system's "
                                            "temporary directory; outside the results and the work directory)")
    parser.add_argument("--schema", choices=SCHEMAS, default="acme",
                        help="the schema asked about: the demo's company or the ERP (default acme)")
    parser.add_argument("--repetitions", type=int, default=PROTOCOL_REPETITIONS,
                        help=f"runs per question and mode (default {PROTOCOL_REPETITIONS}, the protocol of spec "
                             f"section 9)")
    parser.add_argument("--combine", nargs="+", metavar=("OUT", "FILE"),
                        help="only merge the written reports FILE FILE... into OUT")
    parser.add_argument("--verify", metavar="FILE", help="only verify a written report against its transcripts")
    args = parser.parse_args(argv)
    if args.verify:
        problems = verify(args.verify)
        for problem in problems:
            print(f"[FAILED] {problem}")
        print("the report verifies" if not problems else f"{len(problems)} problems")
        return 1 if problems else 0
    if args.combine:
        if len(args.combine) < 2:
            parser.error("--combine takes OUT and at least one FILE")
        try:
            combined = combine(args.combine[1:], args.combine[0])
        except ExperimentError as error:
            print(f"[FAILED] {error}")
            return 1
        print(f"models {combined['models']}, {combined['repetitions']} repetitions; meets the protocol of spec "
              f"section 9: {combined['meets_protocol']}; combined report in {args.combine[0]}")
        return 0
    if args.repetitions < 1:
        parser.error("--repetitions must be at least 1")
    if not (args.agent_cmd and args.out and args.model):
        parser.error("--agent-cmd, --out and --model are required")
    try:
        import mcp  # noqa: F401
    except ImportError:
        raise SystemExit("the MCP server needs the optional extra 'agent': pip install proto_db[agent]") from None
    modes = tuple(mode.strip() for mode in args.modes.split(","))
    if not modes or set(modes) - set(MODES):
        parser.error(f"--modes takes {', '.join(MODES)}")
    ids = [i.strip() for i in args.questions.split(",")] if args.questions else None
    try:
        report = run_experiment(args.agent_cmd, args.out, model=args.model, workdir=args.workdir, modes=modes,
                                ids=ids, timeout=args.timeout, truth_out=args.truth_out, agent_dir=args.agent_dir,
                                repetitions=args.repetitions, schema=args.schema)
    except ExperimentError as error:
        print(f"[FAILED] {error}")
        return 1
    print(f"model {report['model']}, commit {report['commit']['sha']}"
          + (" (dirty tree)" if report["commit"]["dirty"] else "")
          + f", database version {report['database']['version']}")
    for mode, counts in report["summary"].items():
        counts = {k: v for k, v in counts.items() if k != "by_question"}
        print(f"{mode}: {counts['correct']} of {counts['runs']} correct; {counts['failed_runs']} failed runs; "
              f"not answerable detected {counts['not_answerable_detected']} of {counts['not_answerable']}; "
              f"verdicts {counts['verdicts']}")
    print(f"verified against the transcripts; results in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
