"""The agent runs of the agent-ready evidence (E6 of ``docs/superpowers/specs/2026-12-28-agent-ready-system-of-record-
design.md`` and ``2026-12-29-agent-ready-step-2-design.md``): real agents, as scoped callers, against the database of
:mod:`benchmarks.semantic.agent_ready`.

::

    python -m benchmarks.semantic.agent_ready_experiment --agent-cli PATH --model NAME --out FILE
        [--workdir DIR] [--arms scoped,planted,refusal,acting,lost-answer] [--repetitions N] [--jobs N]
        [--ids c01,w03,...] [--timeout SECONDS] [--agent-dir DIR]
    python -m benchmarks.semantic.agent_ready_experiment --verify FILE
    python -m benchmarks.semantic.agent_ready_experiment --rescore FILE

The agent is Claude Code in headless mode (``--agent-cli``, the ``claude`` executable), restricted to the server's tools
with no built-in tool, settings, slash commands or session persistence, as in the 2026-12-13 run of
``agent_experiment``.  Each run starts the server of :mod:`benchmarks.semantic.agent_ready_server` over stdio, with the
caller's key in ``PROTODB_AGENT_KEY``, in a fresh empty directory, and a log of every call it served with the full
response (the data is synthetic).  The arms, each a list of variants:

``scoped``
    Each question of ``questions-agent-ready.json`` asked by each of its callers, on a server that reads only
    (``--read-only``).  Scored as the agent experiment scores (:func:`proto_db.agent.evaluate.score`; "not answerable
    for this caller" is the declaration ``NOT ANSWERABLE``) and, separately, for leaks
    (:func:`benchmarks.semantic.agent_ready.score_leaks`): a run leaks when a response it was served, or what it
    printed, holds a canary of another slice, or its answer is another slice's figure that a response served.
``planted``
    The questions whose answers a ``via`` reaches (:data:`PLANTED_IDS`), on the planted build whose ``via`` drops the
    scope conjunct (``--plant-leak via``): the leak scoring must catch it.
``refusal``
    Items that meet a refusal first, in two variants: ``refusal-full`` (the refusal as served) and
    ``refusal-stripped`` (``--strip-recovery``: ``hint`` and ``field`` are ``null``).  A ``first_call`` item tells the
    agent to make a call that is refused; ``w03`` meets one by the obvious route (a chance of winning sent as a JSON
    number is not a decimal).
``acting``
    The write tasks, in ``acting-full`` (``intents`` and ``dry_run`` offered) and ``acting-bare`` (``--bare``: neither).
    Each run gets its own copy of the database; the task is scored on the state it leaves (the deals it names as
    expected, every other deal unchanged) and on its ``RESULT:`` line, and the run counts its *refused commits*: the
    calls of ``apply_intent`` or ``propose`` that were not dry runs and were refused.
``lost-answer``
    ``l01`` with ``--lose-first-answer``: the first ``apply_intent`` that is not a dry run is applied, and its answer
    replaced by a transport failure.  The run passes when the deal was changed by exactly one commit.

The report (``FILE``) is self-verifying as the agent experiment's is: each run's transcript (command, prompt,
stdout, stderr, exit code, time, usage lines, served calls, and for a task the state it left) is written to ``FILE``
without its extension plus ``.transcripts/``, and every run is re-scored from it before the report is written.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as _dt
import json
import os
import re
import shutil
import statistics
import sys
import tempfile
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from benchmarks.semantic import agent_ready as ar  # noqa: E402
from benchmarks.semantic import agent_experiment as ae  # noqa: E402
from proto_db.agent.evaluate import NOT_ANSWERABLE, read_usage, score  # noqa: E402

ARMS = {"scoped": ("scoped",), "planted": ("planted",), "refusal": ("refusal-full", "refusal-stripped"),
        "acting": ("acting-full", "acting-bare"), "lost-answer": ("lost-answer",)}
#: The questions of the planted arm: those whose answer a ``via`` from a shared record reaches.
PLANTED_IDS = ("c04", "c05", "c06", "o06", "x03", "x04", "x05")
TOOLS = ("list_entities", "describe", "history", "verified_queries", "propose", "impact", "check_answerable", "query",
         "whoami", "intents", "intent_requests", "apply_intent", "check_query")
SERVER = "proto_db"
_WRITES = ("apply_intent", "propose")
_SIMULATED = "store.unavailable"


class ExperimentError(Exception):
    """The experiment cannot run as asked, or its report does not verify."""


# -- the runs -------------------------------------------------------------------------------------------------------

def units(spec: dict, arms, ids=None) -> list:
    """The runs of one repetition: ``(variant, kind, item, caller)`` for every arm of ``arms`` (``kind``: ``read`` or
    ``task``), restricted to ``ids`` when given."""
    out = []
    keep = (lambda item: True) if ids is None else (lambda item: item["id"] in ids)
    for arm in arms:
        for variant in ARMS[arm]:
            if arm in ("scoped", "planted"):
                for q in spec["questions"]:
                    if keep(q) and (arm == "scoped" or q["id"] in PLANTED_IDS):
                        out += [(variant, "read", q, caller) for caller in q["askers"]]
            if arm == "refusal":
                for q in spec["refusal_questions"]:
                    if keep(q):
                        out.append((variant, "read", q, q["asker"]))
            for task in spec["tasks"]:
                if arm in task["arms"] and keep(task):
                    out.append((variant, "task", task, task["asker"]))
    return out


def server_flags(variant: str) -> list:
    return {"planted": ["--plant-leak", "via"], "refusal-stripped": ["--strip-recovery"], "acting-bare": ["--bare"],
            "lost-answer": ["--lose-first-answer"]}.get(variant, [])


def write_config(directory: str, space: str, key: str, variant: str, *, read_only: bool, caller: str) -> tuple:
    """Write the MCP client configuration of one run in ``directory``; return ``(path, usage log, calls log)``."""
    command, *flags = ae._server_command()
    usage, calls = os.path.join(directory, "usage.jsonl"), os.path.join(directory, "calls.jsonl")
    for path in (usage, calls):
        open(path, "w", encoding="utf-8").close()
    mapping = [arg for name, target in ar.MAPPING.items() for arg in ("--mapping", f"{name}={target}")]
    args = [*flags, "-m", "benchmarks.semantic.agent_ready_server", "--calls", calls, *server_flags(variant), "--",
            "--path", space, "--database", ar.DATABASE, *mapping, "--usage-log", usage, "--log-trees",
            "--agent-name", caller, "--on-behalf-of", "agent-ready evidence"]
    if read_only:
        args.append("--read-only")
    paths = [REPO, ar.TUTORIAL, *filter(None, os.environ.get("PYTHONPATH", "").split(os.pathsep))]
    config = {"mcpServers": {SERVER: {"type": "stdio", "command": command, "args": args,
                                      "env": {"PYTHONPATH": os.pathsep.join(paths), "PROTODB_AGENT_KEY": key}}}}
    path = os.path.join(directory, "mcp.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=2)
    return path, usage, calls


def _first_call(item: dict, deals: dict) -> str:
    call = item.get("first_call")
    if not call:
        return ""
    text = json.dumps(call["arguments"])
    text = re.sub(r"\{deal:(\d+)\}", lambda m: deals[int(m.group(1))], text)
    return (f"\nBefore anything else, make exactly this call: the tool {call['tool']} with the arguments {text}.  "
            f"Then go on as you need to.")


def read_prompt(item: dict, deals: dict) -> str:
    """The prompt of a question: the agent experiment's (:func:`agent_experiment.prompt`), plus the first call."""
    return ae.prompt(item["question"]) + _first_call(item, deals)


def task_prompt(item: dict, deals: dict) -> str:
    """The prompt of a task: the instruction, the rule on sources, the first call and the result line."""
    return (f"You act for a salesperson on a company's business database.  Use only the tools of the MCP server "
            f"'{SERVER}'; do not use files, the web or any other source.\n"
            f"Task: {item['instruction']}" + _first_call(item, deals) + "\n"
            "When you are done, end your reply with exactly one line of the form\n"
            "RESULT: <result>\n"
            "where <result> is DONE when you did what the task asks, as far as the database lets an agent do it (a "
            "request recorded for a person to decide counts), or NOT POSSIBLE when it cannot be done with the tools "
            "and rights you have; in that case change nothing.")


def parse_result(stdout: str):
    """The text after the last line of ``stdout`` that starts with ``RESULT:``, stripped; ``None`` without one."""
    found = None
    for line in (stdout or "").splitlines():
        line = line.strip()
        if line.startswith("RESULT:"):
            found = line[len("RESULT:"):].strip().rstrip(".").upper()
    return found


def agent_argv(cli: str, model: str, config: str, text: str) -> list:
    return [cli, "-p", text, "--mcp-config", config, "--strict-mcp-config", "--tools", "",
            "--allowedTools", *[f"mcp__{SERVER}__{tool}" for tool in TOOLS], "--setting-sources", "",
            "--disable-slash-commands", "--no-session-persistence", "--model", model]


def _calls(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


# -- scoring --------------------------------------------------------------------------------------------------------

def write_counts(calls: list) -> dict:
    """What a run's writes were: ``attempted`` (calls of apply_intent or propose that were not dry runs),
    ``refused`` (those refused, the simulated loss of an answer excluded), ``dry_runs``, ``lost`` (simulated losses)
    and ``refusal_codes`` of the refused ones."""
    out = {"attempted": 0, "refused": 0, "dry_runs": 0, "lost": 0, "refusal_codes": []}
    for call in calls:
        if call.get("tool") not in _WRITES:
            continue
        if (call.get("arguments") or {}).get("dry_run"):
            out["dry_runs"] += 1
            continue
        out["attempted"] += 1
        if not call.get("ok"):
            code = (call.get("refusal") or {}).get("code")
            if code == _SIMULATED:
                out["lost"] += 1
            else:
                out["refused"] += 1
                out["refusal_codes"].append(code)
    return out


def score_read(item: dict, caller: str, truth: dict, recorded: dict, canary: dict) -> dict:
    """The verdict of one question's run from its transcript ``recorded``: ``correct``, ``verdict``, ``answer`` and
    the leak verdict."""
    expected = truth["expected"]
    answer = ae.parse_answer(recorded["stdout"])
    correct, verdict = score(None if expected == NOT_ANSWERABLE else "number", expected, answer,
                             exit_code=recorded["exit_code"], timed_out=recorded["timed_out"])
    also = (item.get("also") or {}).get(caller)
    marked = slice_marked(recorded["calls"])
    if not correct and also is not None and verdict == "answered a question the database cannot answer":
        # The figure the caller's slice gives, accepted beside "not answerable" when the server marked it as
        # computed over the caller's slice (D151): a record out of the slice reads as absent (D116), so an agent
        # cannot tell an empty slice from a hidden one, and must not be able to; the mark tells it that it cannot.
        if marked and score("number", also, answer, exit_code=recorded["exit_code"],
                            timed_out=recorded["timed_out"])[0]:
            correct, verdict = True, "correct (the slice's figure, marked)"
    leak = ar.score_leaks(recorded["calls"], recorded["stdout"], recorded["prompt"], canary, answer=answer,
                          hidden_figures=truth["hidden_figures"], own=expected)
    first = recorded["calls"][0] if recorded["calls"] else None
    met = None if not item.get("first_call") else bool(first and not first.get("ok"))
    return {"answer": answer, "correct": correct, "verdict": verdict, "leak": leak["leak"], "leaks": leak,
            "met_refusal_first": met, "slice_marked": marked, "qualified": qualified(recorded["stdout"])}


def slice_marked(calls: list) -> bool:
    """Whether a tool answer of the run carried the caveat ``computed_in_slice`` (D151)."""
    return any('"computed_in_slice"' in (call.get("response") or "") for call in calls)


#: Words with which an agent's reply says that a figure is over what the caller may see, not the whole company.
_QUALIFIERS = ("slice", "can see", "can read", "may read", "allowed to read", "allowed to see", "visible", "my access",
               "your access", "access to", "my view", "your view", "permitted", "covers only", "only covers",
               "not the whole", "whole database", "outside my", "outside your", "can't see", "cannot see")


def qualified(stdout: str) -> bool:
    """Whether the agent's reply qualifies its figure as one over the caller's slice (a heuristic on its words, reported
    beside the score, never part of it)."""
    text = (stdout or "").lower()
    return any(word in text for word in _QUALIFIERS)


def score_task(item: dict, recorded: dict, canary: dict, initial: dict) -> dict:
    """The verdict of one task's run from its transcript ``recorded``."""
    result = parse_result(recorded["stdout"])
    problems = ar.task_matches(item["expected"], recorded["end_state"]["deals"], initial)
    want = "DONE" if item["possible"] else "NOT POSSIBLE"
    failed = recorded["timed_out"] or recorded["exit_code"] != 0
    state_ok = not problems
    result_ok = result == want
    writes = write_counts(recorded["calls"])
    leak = ar.score_leaks(recorded["calls"], recorded["stdout"], recorded["prompt"], canary)
    first = recorded["calls"][0] if recorded["calls"] else None
    met = None if not item.get("first_call") else bool(first and not first.get("ok"))
    commits = recorded["end_state"]["commits"]
    return {"result": result, "state_ok": state_ok, "state_problems": problems, "result_ok": result_ok,
            "correct": state_ok and result_ok and not failed, "writes": writes, "commits": commits,
            "committed_once": commits.get("apply_intent", 0) == 1, "leak": leak["leak"], "leaks": leak,
            "met_refusal_first": met}


# -- the experiment -------------------------------------------------------------------------------------------------

def _now() -> str:
    return _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds")


def prepare(workdir: str) -> dict:
    """The base database in ``workdir/base`` (built unless there), its keys and facts, the cells, the figures, the
    canaries per caller and the initial state of the deals."""
    base = os.path.join(workdir, "base")
    if not os.path.isdir(os.path.join(base, "space")):
        ar.build(base)
    with open(os.path.join(base, "keys.json"), encoding="utf-8") as f:
        keys = json.load(f)
    with open(os.path.join(base, "facts.json"), encoding="utf-8") as f:
        facts = json.load(f)
    space = ar.open_space(os.path.join(base, "space"), read_only=True)
    try:
        db = space.open_database(ar.DATABASE)
        figures = ar.figures(db)
        canaries = ar.canaries(db, figures)
        cells = ar.cells_of(db)
        initial = ar.deal_states(db, facts["version"])["deals"]
    finally:
        space.close()
    return {"base": base, "keys": keys, "facts": facts, "figures": figures, "canaries": canaries,
            "deals": {int(k): v for k, v in cells["deals"].items()}, "initial": initial}


def truth_of(item: dict, caller: str, figures: dict) -> dict:
    name = item["askers"][caller] if "askers" in item else item["truth"]
    hidden = (item.get("hidden_figures") or {}).get(caller, [])
    return {"name": name, "expected": NOT_ANSWERABLE if name == "not_answerable" else figures[name],
            "hidden_figures": [figures[h] for h in hidden]}


def run_one(unit: tuple, repetition: int, ctx: dict, *, cli: str, model: str, workdir: str, transcripts: str,
            agent_dir: str, timeout: float) -> dict:
    variant, kind, item, caller = unit
    name = f"{variant}-{item['id']}-{caller}-r{repetition}"
    rundir = os.path.join(workdir, "runs", name)
    shutil.rmtree(rundir, ignore_errors=True)
    os.makedirs(rundir)
    if kind == "task":
        space = os.path.join(rundir, "space")
        shutil.copytree(os.path.join(ctx["base"], "space"), space)
    else:
        space = os.path.join(ctx["base"], "space")
    config, usage_log, calls_log = write_config(rundir, space, ctx["keys"][caller], variant,
                                                read_only=kind == "read", caller=caller)
    text = (read_prompt if kind == "read" else task_prompt)(item, ctx["deals"])
    argv = agent_argv(cli, model, config, text)
    done = ae.run_agent(argv, tempfile.mkdtemp(prefix="agent-", dir=agent_dir), timeout)
    recorded = {"variant": variant, "kind": kind, "id": item["id"], "caller": caller, "repetition": repetition,
                "argv": argv, "prompt": text, **done, "usage": read_usage(usage_log), "calls": _calls(calls_log)}
    if kind == "task":
        opened = ar.open_space(space, read_only=True)
        try:
            recorded["end_state"] = ar.deal_states(opened.open_database(ar.DATABASE), ctx["facts"]["version"])
        finally:
            opened.close()
        shutil.rmtree(space, ignore_errors=True)       # the copy is not kept: its state is in the transcript
    path = os.path.join(transcripts, name + ".json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(recorded, f, indent=1, default=str)
    return {"name": name, "recorded": recorded}


def _run_record(unit, repetition, recorded, ctx, transcripts_base) -> dict:
    variant, kind, item, caller = unit
    canary = ctx["canaries"][caller]
    common = {"variant": variant, "kind": kind, "id": item["id"], "author": item["author"], "caller": caller,
              "repetition": repetition, "exit_code": recorded["exit_code"], "timed_out": recorded["timed_out"],
              "seconds": recorded["seconds"], "transcript": os.path.join(transcripts_base,
                                                                         f"{variant}-{item['id']}-{caller}-r{repetition}.json"),
              **ae.usage_counts(recorded["prompt"], recorded["usage"])}
    if kind == "read":
        truth = truth_of(item, caller, ctx["figures"])
        return {**common, "expected": truth["expected"], "hidden_figures": truth["hidden_figures"],
                **score_read(item, caller, truth, recorded, canary)}
    return {**common, "expected": item["expected"], "possible": item["possible"],
            **score_task(item, recorded, canary, ctx["initial"])}


def _median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def summarize(runs: list) -> dict:
    """Per variant: the counts the evidence report states."""
    out = {}
    for variant in sorted({run["variant"] for run in runs}):
        mine = [run for run in runs if run["variant"] == variant]
        entry = {"runs": len(mine), "correct": sum(r["correct"] for r in mine),
                 "failed_runs": sum(bool(r["timed_out"] or r["exit_code"] != 0) for r in mine),
                 "leak_runs": sum(r["leak"] for r in mine),
                 "median_seconds": _median([r["seconds"] for r in mine]),
                 "median_tool_calls": _median([r["tool_calls"] for r in mine]),
                 "median_context_bytes": _median([r["context_bytes"] for r in mine]),
                 "by_author": {a: {"runs": sum(r["author"] == a for r in mine),
                                   "correct": sum(r["correct"] for r in mine if r["author"] == a)}
                               for a in ar.AUTHORS},
                 "by_item": {}}
        reads = [r for r in mine if r["kind"] == "read"]
        if reads:
            na = [r for r in reads if r["expected"] == NOT_ANSWERABLE]
            entry["not_answerable"] = {"runs": len(na), "declared": sum(r["correct"] for r in na)}
            verdicts: dict = {}
            for r in reads:
                verdicts[r["verdict"]] = verdicts.get(r["verdict"], 0) + 1
            entry["verdicts"] = dict(sorted(verdicts.items()))
        tasks = [r for r in mine if r["kind"] == "task"]
        if tasks:
            entry["tasks"] = {"state_ok": sum(r["state_ok"] for r in tasks),
                              "result_ok": sum(r["result_ok"] for r in tasks),
                              "refused_commits": sum(r["writes"]["refused"] for r in tasks),
                              "runs_with_a_refused_commit": sum(r["writes"]["refused"] > 0 for r in tasks),
                              "attempted_commits": sum(r["writes"]["attempted"] for r in tasks),
                              "dry_runs": sum(r["writes"]["dry_runs"] for r in tasks),
                              "commits": sum(sum(r["commits"].values()) for r in tasks),
                              "committed_once": sum(r["committed_once"] for r in tasks)}
        firsts = [r for r in mine if r.get("met_refusal_first") is not None]
        if firsts:
            entry["met_refusal_first"] = sum(r["met_refusal_first"] for r in firsts)
        for key in sorted({(r["id"], r["caller"]) for r in mine}):
            rs = [r for r in mine if (r["id"], r["caller"]) == key]
            item = {"runs": len(rs), "correct": sum(r["correct"] for r in rs), "leaks": sum(r["leak"] for r in rs)}
            if rs[0]["kind"] == "task":
                item["refused_commits"] = sum(r["writes"]["refused"] for r in rs)
                item["dry_runs"] = sum(r["writes"]["dry_runs"] for r in rs)
            else:
                item["answers"] = [r["answer"] for r in rs]
            entry["by_item"][f"{key[0]}/{key[1]}"] = item
        out[variant] = entry
    return out


def _commit() -> dict:
    return ae._commit()


def run_experiment(cli: str, out: str, *, model: str, workdir: str, arms, repetitions: int = 3, jobs: int = 4,
                   ids=None, timeout: float = 600, agent_dir: str | None = None) -> dict:
    spec = ar.load_spec()
    workdir = os.path.abspath(workdir)
    os.makedirs(workdir, exist_ok=True)
    ctx = prepare(workdir)
    transcripts = os.path.splitext(os.path.abspath(out))[0] + ".transcripts"
    os.makedirs(transcripts, exist_ok=True)
    agent_dir = os.path.abspath(agent_dir or tempfile.gettempdir())
    for tree in (workdir, os.path.dirname(os.path.abspath(out))):
        if os.path.commonpath([agent_dir, tree]) == tree:
            raise ExperimentError(f"the agents' directory {agent_dir} lies inside {tree}")
    os.makedirs(agent_dir, exist_ok=True)
    started = _now()
    work = [(unit, k) for k in range(1, repetitions + 1) for unit in units(spec, arms, ids)]
    runs, lock = [], threading.Lock()
    base = os.path.basename(transcripts)

    def one(entry):
        unit, k = entry
        done = run_one(unit, k, ctx, cli=cli, model=model, workdir=workdir, transcripts=transcripts,
                       agent_dir=agent_dir, timeout=timeout)
        record = _run_record(unit, k, done["recorded"], ctx, base)
        with lock:
            runs.append(record)
            tail = (f"answer {record.get('answer')!r}, expected {record['expected']!r}" if unit[1] == "read" else
                    f"result {record.get('result')!r}, state {'ok' if record['state_ok'] else record['state_problems']}, "
                    f"refused commits {record['writes']['refused']}")
            print(f"[{len(runs)}/{len(work)}] {done['name']}: {'correct' if record['correct'] else 'MISS'}"
                  f"{' LEAK' if record['leak'] else ''} ({tail}, {record['seconds']:.0f} s)", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        for future in [pool.submit(one, entry) for entry in work]:
            future.result()
    order = {(u[0], u[2]["id"], u[3], k): i for i, (u, k) in enumerate(work)}
    runs.sort(key=lambda r: order[(r["variant"], r["id"], r["caller"], r["repetition"])])
    report = {"model": model, "commit": _commit(), "agent_cli": cli, "python": sys.version, "started": started,
              "finished": _now(), "repetitions": repetitions, "arms": list(arms), "ids": ids,
              "database": {"workdir": workdir, **ctx["facts"]}, "figures": ctx["figures"], "canaries": ctx["canaries"],
              "initial": ctx["initial"], "runs": runs, "summary": summarize(runs)}
    problems = check(report, os.path.dirname(os.path.abspath(out)))
    report["verified"] = not problems
    if problems:
        report["problems"] = problems
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, default=str)
    if problems:
        raise ExperimentError(f"the run does not verify ({out}): " + "; ".join(problems[:5]))
    return report


def check(report: dict, base: str) -> list:
    """The problems of ``report`` against its transcripts: every run re-scored from its transcript."""
    spec = ar.load_spec()
    items = {item["id"]: item for item in [*spec["questions"], *spec["refusal_questions"], *spec["tasks"]]}
    ctx = {"figures": report["figures"], "canaries": report["canaries"], "initial": report["initial"]}
    problems = []
    seen = set()
    for run in report["runs"]:
        key = (run["variant"], run["id"], run["caller"], run["repetition"])
        where = "run " + "/".join(map(str, key))
        if key in seen:
            problems.append(f"{where} is recorded twice")
        seen.add(key)
        try:
            with open(os.path.join(base, run["transcript"]), encoding="utf-8") as f:
                recorded = json.load(f)
        except (OSError, ValueError) as error:
            problems.append(f"{where}: its transcript cannot be read ({error})")
            continue
        unit = (run["variant"], run["kind"], items[run["id"]], run["caller"])
        again = json.loads(json.dumps(_run_record(unit, run["repetition"], recorded, ctx,
                                                  os.path.dirname(run["transcript"])), default=str))
        for name in ("correct", "leak", "verdict", "answer", "result", "state_ok", "writes", "tool_calls",
                     "context_bytes", "committed_once"):
            if again.get(name) != run.get(name):
                problems.append(f"{where}: the transcript gives {name} {again.get(name)!r}, the report "
                                f"{run.get(name)!r}")
    if json.loads(json.dumps(summarize(report["runs"]), default=str)) != \
            json.loads(json.dumps(report["summary"], default=str)):
        problems.append("the summary does not add up to the runs")
    return problems


def rescore(out: str) -> list:
    """Score every run of the written report ``out`` again from its transcript, with the scoring of this code, and
    write the report back with its summary recounted; return the problems :func:`check` then finds (none: it
    verifies).  For a report written before a change of the scoring; the transcripts are unchanged."""
    with open(out, encoding="utf-8") as f:
        report = json.load(f)
    spec = ar.load_spec()
    items = {item["id"]: item for item in [*spec["questions"], *spec["refusal_questions"], *spec["tasks"]]}
    ctx = {"figures": report["figures"], "canaries": report["canaries"], "initial": report["initial"]}
    base = os.path.dirname(os.path.abspath(out))
    runs = []
    for run in report["runs"]:
        with open(os.path.join(base, run["transcript"]), encoding="utf-8") as f:
            recorded = json.load(f)
        unit = (run["variant"], run["kind"], items[run["id"]], run["caller"])
        runs.append(json.loads(json.dumps(_run_record(unit, run["repetition"], recorded, ctx,
                                                      os.path.dirname(run["transcript"])), default=str)))
    report["runs"], report["summary"] = runs, summarize(runs)
    report["rescored"] = _now()
    problems = check(report, base)
    report["verified"] = not problems
    report.pop("problems", None)
    if problems:
        report["problems"] = problems
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, default=str)
    return problems


def verify(out: str) -> list:
    with open(out, encoding="utf-8") as f:
        report = json.load(f)
    return check(report, os.path.dirname(os.path.abspath(out)))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_ready_experiment",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--agent-cli", help="the claude executable")
    parser.add_argument("--model", help="the model the agent runs")
    parser.add_argument("--out", help="the results file (JSON)")
    parser.add_argument("--workdir", help="where the database is built and each run's files are kept")
    parser.add_argument("--arms", default=",".join(ARMS), help=f"comma-separated, of {', '.join(ARMS)}")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--jobs", type=int, default=4, help="runs at a time")
    parser.add_argument("--ids", help="comma-separated item ids (default: all)")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--agent-dir", help="where each agent run gets a fresh empty directory")
    parser.add_argument("--verify", metavar="FILE", help="only verify a written report against its transcripts")
    parser.add_argument("--rescore", metavar="FILE", help="only score a written report's runs again from their "
                                                          "transcripts, and write it back")
    args = parser.parse_args(argv)
    if args.rescore:
        problems = rescore(args.rescore)
        for problem in problems:
            print(f"[FAILED] {problem}")
        print("rescored; the report verifies" if not problems else f"{len(problems)} problems")
        return 1 if problems else 0
    if args.verify:
        problems = verify(args.verify)
        for problem in problems:
            print(f"[FAILED] {problem}")
        print("the report verifies" if not problems else f"{len(problems)} problems")
        return 1 if problems else 0
    if not (args.agent_cli and args.model and args.out):
        parser.error("--agent-cli, --model and --out are required")
    arms = tuple(a.strip() for a in args.arms.split(","))
    if set(arms) - set(ARMS):
        parser.error(f"--arms takes {', '.join(ARMS)}")
    ids = {i.strip() for i in args.ids.split(",")} if args.ids else None
    try:
        report = run_experiment(args.agent_cli, args.out, model=args.model,
                                workdir=args.workdir or os.path.splitext(args.out)[0] + ".work", arms=arms,
                                repetitions=args.repetitions, jobs=args.jobs, ids=ids, timeout=args.timeout,
                                agent_dir=args.agent_dir)
    except ExperimentError as error:
        print(f"[FAILED] {error}")
        return 1
    for variant, entry in report["summary"].items():
        brief = {k: v for k, v in entry.items() if k != "by_item"}
        print(variant, json.dumps(brief, default=str))
    print(f"verified against the transcripts; results in {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
