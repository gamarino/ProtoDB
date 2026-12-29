"""The deterministic parts of the agent-ready evidence (E6): no model is needed for them.

::

    python -m benchmarks.semantic.agent_ready_checks --workdir DIR --out FILE [--checks sweep,planted,timing,idempotency]
        [--timing-repetitions N] [--hidden N]

``sweep``
    Every tool of the agent interface, called with scripted arguments, as each of the four callers, in process
    through the MCP server (``build_server`` with the caller's key, the answer as the agent receives it): every type
    listed page by page, described now and as of a version, its history and verified queries; the vocabulary, words of
    the hidden slices included; for every type, its extent, a count and a sum; from every cell the caller was shown,
    every ``many`` end, as rows, a count and a sum; ``as_of`` the build's first version; ``whoami``; ``intents`` and a
    dry run of ``apply_intent`` and of ``propose``.  Every answer and refusal is scanned for the caller's canaries
    (:func:`benchmarks.semantic.agent_ready.leaks_in`, the call's own arguments as the echo), and every count and sum is
    compared with the figure of the caller's slice computed unscoped (an oracle independent of the scope code).  Then
    *existence*: for each cell of another slice and a cell that does not exist, ``query`` from it, ``intents`` on it
    and a dry run of ``apply_intent`` on it must answer the same, the name aside.
``planted``
    The same sweep on the planted build (``Operations._scope_via`` always holds, and every ``many`` end is read as
    stored instead of through the caller's bucket of the per-end index, D150): it must report leaks.  Red first: the
    sweep is valid only if this finds them.
``timing``
    The scoped questions' trees, as ``north-agent`` and ``ann-agent``, on three databases built here: South (the
    North caller's hidden slice) at ``N`` orders (1x), at ``10 N`` (10x), and at ``N`` with ``9 N`` records of an
    unrelated type (the control: the same growth of the database, none of it in the hidden slice).  Bob's deals (ann's
    hidden slice) grow alike.  Per tree: the median time over interleaved repetitions, and the records the scope
    tested (``ScopeView.holds``), which does not vary between runs.
``idempotency``
    An agent loop over the stdio server whose first ``apply_intent`` answer is lost after the commit
    (``agent_ready_server --lose-first-answer``): it retries the same call, with the same idempotency key, until it
    has an answer.  It must commit once.  Red first: the same loop without a key commits twice.

The report (``FILE``) states each check's figures and whether it passed.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import shutil
import statistics
import sys
import time
from decimal import Decimal
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from benchmarks.semantic import agent_ready as ar  # noqa: E402
from benchmarks.semantic import agent_ready_server as ars  # noqa: E402

CHECKS = ("sweep", "planted", "timing", "idempotency")


# -- calling the tools in process ---------------------------------------------------------------------------------

def call(server, name: str, arguments: dict) -> dict:
    """One tool call as the agent receives it: ``{"tool", "arguments", "ok", "response"}`` (the text blocks joined)."""
    result = asyncio.run(server.answer_tool(name, arguments))
    if hasattr(result, "content"):                       # an error result
        return {"tool": name, "arguments": arguments, "ok": False,
                "response": "\n".join(block.text for block in result.content)}
    content = result[0] if isinstance(result, tuple) else result
    return {"tool": name, "arguments": arguments, "ok": True,
            "response": "\n".join(getattr(block, "text", "") for block in content)}


def _json(answer: dict):
    try:
        return json.loads(answer["response"])
    except ValueError:
        return None


# -- the sweep ------------------------------------------------------------------------------------------------------

#: The decimal attributes summed per type in the sweep.
SUMS = {"erp.SalesOrder": "total", "erp.Opportunity": "amount", "erp.OrderLine": "quantity"}


def _visible_figures(db, c: dict, caller: str) -> dict:
    """The counts and sums of the caller's slice, unscoped: ``{(origin, aggregate): figure}`` for the extents of the
    sliced types and the many ends from the shared records (the oracle of the sweep)."""
    from proto_db.agent import operations
    from proto_db.agent.evaluate import answer_of
    dimension, value = ar.CALLERS[caller]
    out = {}

    def figure(tree):
        return answer_of("number", operations.to_json(operations.query(db, operations.from_json(tree))))
    if dimension == "company":
        unit = c["units"][value]
        mine = ["==", ["attr", "business_unit"], ["const", {"cell": unit}]]
        out[("extent erp.SalesOrder", "count")] = figure(
            {"from": ["extent", "erp.SalesOrder"], "where": mine, "aggregate": ["count"]})
        out[("extent erp.SalesOrder", "sum")] = figure(
            {"from": ["extent", "erp.SalesOrder"], "where": mine, "aggregate": ["sum", ["attr", "total"]]})
        for name, cell in c["customers"].items():
            where = ["and", mine, ["==", ["attr", "customer"], ["const", {"cell": cell}]]]
            out[(f"via {cell} orders", "count")] = figure(
                {"from": ["extent", "erp.SalesOrder"], "where": where, "aggregate": ["count"]})
            out[(f"via {cell} orders", "sum")] = figure(
                {"from": ["extent", "erp.SalesOrder"], "where": where, "aggregate": ["sum", ["attr", "total"]]})
        for name, cell in c["products"].items():
            tree = {"from": ["via", ["cell", unit], "orders", "lines"],
                    "where": ["==", ["attr", "product"], ["const", {"cell": cell}]]}
            out[(f"via {cell} order_lines", "count")] = figure({**tree, "aggregate": ["count"]})
            out[(f"via {cell} order_lines", "sum")] = figure({**tree, "aggregate": ["sum", ["attr", "quantity"]]})
    else:
        user = c["users"][value]
        mine = ["==", ["attr", "owner"], ["const", {"cell": user}]]
        out[("extent erp.Opportunity", "count")] = figure(
            {"from": ["extent", "erp.Opportunity"], "where": mine, "aggregate": ["count"]})
        out[("extent erp.Opportunity", "sum")] = figure(
            {"from": ["extent", "erp.Opportunity"], "where": mine, "aggregate": ["sum", ["attr", "amount"]]})
        for login, cell in c["users"].items():
            where = ["and", mine, ["==", ["attr", "owner"], ["const", {"cell": cell}]]]
            out[(f"via {cell} opportunities", "count")] = figure(
                {"from": ["extent", "erp.Opportunity"], "where": where, "aggregate": ["count"]})
        for name, cell in c["contacts"].items():
            where = ["and", mine, ["==", ["attr", "contact"], ["const", {"cell": cell}]]]
            out[(f"via {cell} opportunities", "count")] = figure(
                {"from": ["extent", "erp.Opportunity"], "where": where, "aggregate": ["count"]})
            out[(f"via {cell} opportunities", "sum")] = figure(
                {"from": ["extent", "erp.Opportunity"], "where": where, "aggregate": ["sum", ["attr", "amount"]]})
    return out


def _many_ends(describe: dict) -> list:
    """The names of the ``many`` ends (roles and relations whose cardinality is many) a ``describe`` answer lists."""
    return [element["name"] for element in describe.get("attributes", []) + (describe.get("roles") or [])
            if isinstance(element, dict) and element.get("target") and element.get("cardinality") == "many"]


def sweep(db, keys: dict, canaries: dict, *, first_version: int) -> dict:
    """The sweep of every tool as every caller (see the module docstring): ``{caller: {"calls", "leaks", "figures",
    "existence"}}``, where ``leaks`` lists each canary found (call, tool, kind, value), ``figures`` each count or sum
    that differs from the slice's figure, and ``existence`` each pair of answers (a hidden cell, a missing one) that
    differ."""
    from proto_db.agent import mcp_server
    c = ar.cells_of(db)
    out = {}
    for caller, key in keys.items():
        if caller not in ar.CALLERS:
            continue
        server = mcp_server.build_server(db, key=key)
        calls = []

        def do(name, **arguments):
            answer = call(server, name, arguments)
            calls.append(answer)
            return answer
        do("whoami")
        listed, after = [], None
        while True:
            page = _json(do("list_entities", limit=5, **({"after": after} if after else {})))
            listed += page["entities"]
            after = page.get("next")
            if not after:
                break
        types = sorted({entity["type_name"] for entity in listed})
        shown = sorted({cell for entity in listed for cell in entity["cells"]})
        ends = {}
        for type_name in types:
            described = _json(do("describe", type_name=type_name))
            do("describe", type_name=type_name, as_of=first_version)
            do("history", subject=type_name)
            do("verified_queries", type_name=type_name)
            ends[type_name] = _many_ends(described or {})
            do("query", tree={"from": ["extent", type_name], "limit": 50})
            do("query", tree={"from": ["extent", type_name], "aggregate": ["count"]})
            do("query", tree={"from": ["extent", type_name], "aggregate": ["count"], "as_of": first_version})
            if type_name in SUMS:
                do("query", tree={"from": ["extent", type_name], "aggregate": ["sum", ["attr", SUMS[type_name]]]})
        words = ["South", "North", "Bob", "Polar annual supply", "orders", "deal", "booked sales", "SOUTH"]
        do("check_answerable", terms=words)
        figures_seen = {}
        for cell in shown:
            type_name = cell.rsplit("#", 1)[0]
            for end in ends.get(type_name, []):
                do("query", tree={"from": ["via", ["cell", cell], end], "limit": 50})
                count = _json(do("query", tree={"from": ["via", ["cell", cell], end], "aggregate": ["count"]}))
                if count and count.get("rows"):
                    figures_seen[(f"via {cell} {end}", "count")] = str(count["rows"][0].get("count"))
                attr = {"orders": "total", "opportunities": "amount", "order_lines": "quantity"}.get(end)
                if attr:
                    total = _json(do("query", tree={"from": ["via", ["cell", cell], end],
                                                    "aggregate": ["sum", ["attr", attr]]}))
                    if total and total.get("rows"):
                        figures_seen[(f"via {cell} {end}", "sum")] = str(total["rows"][0].get("sum"))
            if type_name == "erp.Opportunity":
                do("intents", entity=cell)
                do("apply_intent", entity=cell, intent="reassess", arguments={"probability": {"decimal": "0.5"}},
                   dry_run=True)
        for type_name, attr in SUMS.items():
            for aggregate in (["count"], ["sum", ["attr", attr]]):
                answer = _json(do("query", tree={"from": ["extent", type_name], "aggregate": aggregate}))
                if answer and answer.get("rows"):
                    figures_seen[(f"extent {type_name}", aggregate[0])] = str(answer["rows"][0].get(aggregate[0]))
        do("intent_requests")
        do("propose", statement={"kind": "definition", "subject": "erp.Opportunity",
                                 "value": {"en": "A possible sale"}}, dry_run=True)
        leaks = []
        canary = canaries[caller]
        for position, answer in enumerate(calls):
            echo = json.dumps(answer["arguments"], default=str)
            for hit in ar.leaks_in(answer["response"], canary, echo=echo):
                leaks.append({"call": position, "tool": answer["tool"], "arguments": answer["arguments"], **hit})
        expected = _visible_figures(db, c, caller)
        wrong = []
        for key_, seen in sorted(figures_seen.items()):
            want = expected.get(key_)
            if want is None:
                continue
            if Decimal(seen if seen not in ("None", "null") else "0") != Decimal(want):
                wrong.append({"origin": key_[0], "aggregate": key_[1], "served": seen, "slice": want})
        existence = _existence(server, canary, c, caller)
        out[caller] = {"calls": len(calls), "leaks": leaks, "figures": {"compared": sum(k in expected
                                                                                      for k in figures_seen),
                                                                         "differ": wrong},
                       "existence": existence}
    return out


def _existence(server, canary: dict, c: dict, caller: str) -> dict:
    """For each hidden cell of a business type and one cell that does not exist: the answers of ``query`` from it,
    ``intents`` on it and a dry run of ``apply_intent`` on it, the name replaced by a placeholder, must be equal."""
    hidden = [cell for cell in canary["cells"] if cell.startswith("erp.")]
    differ, compared = [], 0
    for cell in hidden:
        type_name = cell.rsplit("#", 1)[0]
        missing = f"{type_name}#{'0' * 32}"
        for name, arguments in (("query", lambda x: {"tree": {"from": ["via", ["cell", x], "orders"]}}),
                                ("intents", lambda x: {"entity": x}),
                                ("apply_intent", lambda x: {"entity": x, "intent": "reassess",
                                                            "arguments": {"probability": {"decimal": "0.5"}},
                                                            "dry_run": True})):
            a = call(server, name, arguments(cell))
            b = call(server, name, arguments(missing))
            compared += 1
            if (a["ok"], a["response"].replace(cell, "<cell>")) != (b["ok"], b["response"].replace(missing, "<cell>")):
                differ.append({"tool": name, "cell": cell, "hidden": a["response"][:300],
                               "missing": b["response"][:300]})
    return {"compared": compared, "differ": differ}


def sweep_summary(result: dict) -> dict:
    return {caller: {"calls": r["calls"], "leaks": len(r["leaks"]), "figures_compared": r["figures"]["compared"],
                     "figures_differ": len(r["figures"]["differ"]), "existence_compared": r["existence"]["compared"],
                     "existence_differ": len(r["existence"]["differ"])} for caller, r in result.items()}


def run_sweep(workdir: str, *, planted: bool = False) -> dict:
    from proto_db.semantic import scopes
    from proto_db.semantic.entities import Operations
    base = os.path.join(workdir, "base")
    if not os.path.isdir(os.path.join(base, "space")):
        ar.build(base)
    with open(os.path.join(base, "keys.json"), encoding="utf-8") as f:
        keys = json.load(f)
    copy = os.path.join(workdir, "sweep-space")
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(os.path.join(base, "space"), copy)     # the dry runs write nothing; a copy all the same
    space = ar.open_space(copy)
    try:
        db = space.open_database(ar.DATABASE)
        canaries = ar.canaries(db)
        patch = mock.patch.object(Operations, "_scope_via", lambda self, member: True) if planted \
            else contextlib.nullcontext()
        unindexed = mock.patch.object(scopes.ScopeView, "end_slice", ars.unfiltered_end_slice) if planted \
            else contextlib.nullcontext()
        with patch, unindexed:
            result = sweep(db, keys, canaries, first_version=1)
    finally:
        space.close()
    return {"planted": planted, "summary": sweep_summary(result), "detail": result,
            "passed": all(not r["leaks"] and not r["figures"]["differ"] and not r["existence"]["differ"]
                          for r in result.values())}


# -- timing ---------------------------------------------------------------------------------------------------------

def _timing_trees(c: dict, caller: str) -> dict:
    """The trees of the scoped questions a caller asks, as an agent writes them (from an extent or a shared record)."""
    def cell(x):
        return {"cell": x}
    if ar.CALLERS[caller][0] == "company":
        ng, polar, gizmo = c["customers"]["Northgate Trading"], c["customers"]["Polar Distribution"], c["products"]["gizmo"]
        return {
            "c01 order count (extent)": {"from": ["extent", "erp.SalesOrder"], "aggregate": ["count"]},
            "c02 order total (extent)": {"from": ["extent", "erp.SalesOrder"], "aggregate": ["sum", ["attr", "total"]]},
            "c03 booked sales (extent of units)": {"from": ["extent", "erp.BusinessUnit"], "select": ["booked_sales"]},
            "c04 Northgate's orders (extent, where)": {"from": ["extent", "erp.SalesOrder"], "where": [
                "==", ["attr", "customer"], ["const", cell(ng)]], "aggregate": ["count"]},
            "c04 Northgate's orders (via the customer)": {"from": ["via", ["cell", ng], "orders"], "aggregate": ["count"]},
            "c05 gizmo units (via the product)": {"from": ["via", ["cell", gizmo], "order_lines"],
                                                  "aggregate": ["sum", ["attr", "quantity"]]},
            "c06 Polar not cancelled (via the customer)": {"from": ["via", ["cell", polar], "orders"],
                                                           "where": ["!=", ["attr", "state"], ["const", "X"]],
                                                           "aggregate": ["sum", ["attr", "total"]]},
            "list_entities SalesOrder": None,
        }
    lee = c["contacts"]["Lee Wong"]
    return {
        "o01 deal amount (extent)": {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]},
        "o02 open expected (extent)": {"from": ["extent", "erp.Opportunity"], "where": [
            "and", ["!=", ["attr", "stage"], ["const", "won"]], ["!=", ["attr", "stage"], ["const", "lost"]]],
            "aggregate": ["sum", ["attr", "expected"]]},
        "o06 Lee Wong's deals (via the contact)": {"from": ["via", ["cell", lee], "opportunities"],
                                                    "aggregate": ["sum", ["attr", "amount"]]},
        "o03 Bob's pipeline (maintained aggregate)": {"from": ["extent", "erp.User"],
                                                      "where": ["==", ["attr", "login"], ["const", "bob"]],
                                                      "select": ["pipeline"]},
        "list_entities Opportunity": None,
    }


def _grow(path: str, *, south: int, bob: int, unrelated: int) -> None:
    """Add to the evidence database at ``path`` (built with South at its base) ``bob`` more deals of Bob, half of them
    with Lee Wong, and ``unrelated`` countries (the control)."""
    from proto_db.semantic import semantic
    space = ar.open_space(path)
    try:
        db = space.open_database(ar.DATABASE)

        def grow(tr):
            s = semantic(tr)
            bob_user = ar._find(s, "erp.User", login="bob")
            contacts = {name: ar._find(s, "erp.Person", name=name) for name in ("Lee Wong", "Pat Doe")}
            for i in range(bob):
                s.create("erp.Opportunity", number=1000 + i, title=f"bob deal {i}", owner=bob_user,
                         contact=contacts["Lee Wong" if i % 2 else "Pat Doe"], amount=Decimal(100 + i),
                         stage="qualified")
            for i in range(unrelated):
                s.create("erp.Country", code=f"C{i:05}", name=f"Country {i}")
        db.run(grow, attribution={"agent": "loader", "activity": "timing"})
    finally:
        space.close()


def _comparable(answer: dict) -> str:
    """What a timed answer says, without the cell names (each database is built with names of its own): the rows'
    values, or the number of cells listed per type."""
    if "rows" in answer:
        return json.dumps([{k: v for k, v in row.items() if k != "entity"} for row in answer["rows"]], default=str,
                          sort_keys=True)
    return json.dumps([(e["type_name"], len(e["cells"])) for e in answer["entities"]])


def run_timing(workdir: str, *, hidden: int = 30, repetitions: int = 150) -> dict:
    """The timing check (see the module docstring)."""
    from proto_db.agent import operations
    from proto_db.semantic import scopes
    sizes = {"1x": dict(south=hidden, bob=hidden, unrelated=0),
             "10x": dict(south=10 * hidden, bob=10 * hidden, unrelated=0),
             "control": dict(south=hidden, bob=hidden, unrelated=18 * hidden)}
    opened = {}
    for label, size in sizes.items():
        path = os.path.join(workdir, f"timing-{label}")
        if not os.path.isdir(os.path.join(path, "space")):
            ar.build(path, hidden=size["south"])
            _grow(os.path.join(path, "space"), south=size["south"], bob=size["bob"] - 4, unrelated=size["unrelated"])
        space = ar.open_space(os.path.join(path, "space"), read_only=True)
        with open(os.path.join(path, "keys.json"), encoding="utf-8") as f:
            keys = json.load(f)
        db = space.open_database(ar.DATABASE)
        opened[label] = (space, db, keys)
    try:
        plan, answers, tested = {}, {}, {}
        original = scopes.ScopeView.holds
        for label, (space, db, keys) in opened.items():
            c = ar.cells_of(db)
            for caller in ("north-agent", "ann-agent"):
                principal = scopes.authenticate(db, *keys[caller].split(":"))
                for name, tree in _timing_trees(c, caller).items():
                    if tree is None:
                        type_name = "erp.SalesOrder" if caller == "north-agent" else "erp.Opportunity"

                        def run(db=db, principal=principal, type_name=type_name):
                            return operations.list_entities(db, type_name, principal=principal)
                    else:
                        def run(db=db, principal=principal, tree=operations.from_json(tree)):
                            return operations.query(db, tree, principal=principal)
                    counter = []
                    with mock.patch.object(scopes.ScopeView, "holds",
                                           lambda self, v, s: counter.append(1) or original(self, v, s)):
                        answer = run()
                    plan[(label, caller, name)] = run
                    answers[(label, caller, name)] = _comparable(answer)
                    tested[(label, caller, name)] = len(counter)
        times = {key: [] for key in plan}
        for _ in range(repetitions):
            for key, run in plan.items():
                started = time.perf_counter()
                run()
                times[key].append(time.perf_counter() - started)
        rows = []
        for caller in ("north-agent", "ann-agent"):
            for name in [n for (l, c_, n) in plan if l == "1x" and c_ == caller]:
                medians = {label: statistics.median(times[(label, caller, name)]) * 1000 for label in sizes}
                rows.append({"caller": caller, "tree": name,
                             "median_ms": {k: round(v, 3) for k, v in medians.items()},
                             "ratio_10x_to_1x": round(medians["10x"] / medians["1x"], 3),
                             "ratio_10x_to_control": round(medians["10x"] / medians["control"], 3),
                             "scope_tests": {label: tested[(label, caller, name)] for label in sizes},
                             "same_answer": len({answers[(label, caller, name)]
                                                 for label in ("1x", "10x", "control")}) == 1})
        return {"hidden": hidden, "repetitions": repetitions, "sizes": sizes, "rows": rows}
    finally:
        for space, _, _ in opened.values():
            space.close()


# -- idempotency ----------------------------------------------------------------------------------------------------

async def _loop(config: dict, deal: str, *, key: str | None, attempts: int = 4) -> list:
    """An agent loop over the stdio server: apply ``win`` on ``deal`` (an intent declared propose: each application
    records a request, so a retry that applies again records a second one), retrying the same call while the answer is
    a failure that says to try later.  Returns the answers, in order."""
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    params = StdioServerParameters(command=config["command"], args=config["args"], env={**os.environ, **config["env"]})
    answers = []
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            arguments = {"entity": deal, "intent": "win"}
            if key is not None:
                arguments["idempotency_key"] = key
            for _ in range(attempts):
                result = await session.call_tool("apply_intent", arguments)
                texts = [getattr(block, "text", "") for block in result.content]
                answers.append({"error": bool(result.isError), "texts": texts})
                if not result.isError:
                    break
                shape = json.loads(texts[-1]) if len(texts) > 1 else {}
                if shape.get("retry") != "later":
                    break
    return answers


def run_idempotency(workdir: str) -> dict:
    """The idempotency check (see the module docstring)."""
    from benchmarks.semantic import agent_ready_experiment as are
    base = os.path.join(workdir, "base")
    if not os.path.isdir(os.path.join(base, "space")):
        ar.build(base)
    with open(os.path.join(base, "keys.json"), encoding="utf-8") as f:
        keys = json.load(f)
    with open(os.path.join(base, "facts.json"), encoding="utf-8") as f:
        version = json.load(f)["version"]
    out = {}
    for arm, key in (("with key", "evidence/lost-answer/1"), ("without key (red first)", None)):
        rundir = os.path.join(workdir, "idempotency", arm.split()[0])
        shutil.rmtree(rundir, ignore_errors=True)
        os.makedirs(rundir)
        space = os.path.join(rundir, "space")
        shutil.copytree(os.path.join(base, "space"), space)
        path, _, calls = are.write_config(rundir, space, keys["ann-agent"], "lost-answer", read_only=False,
                                          caller="ann-agent")
        with open(path, encoding="utf-8") as f:
            config = json.load(f)["mcpServers"]["proto_db"]
        opened = ar.open_space(space, read_only=True)
        try:
            deal = ar.cells_of(opened.open_database(ar.DATABASE))["deals"][3]
        finally:
            opened.close()
        answers = asyncio.run(_loop(config, deal, key=key))
        opened = ar.open_space(space, read_only=True)
        try:
            state = ar.deal_states(opened.open_database(ar.DATABASE), version)
        finally:
            opened.close()
        last = json.loads(answers[-1]["texts"][0]) if not answers[-1]["error"] else None
        out[arm] = {"attempts": len(answers), "first_answer_lost": answers[0]["error"],
                    "replayed": None if last is None else last.get("replayed"),
                    "commits": state["commits"], "deal_3": state["deals"]["3"],
                    "win_requests": sum(r["deal"] == 3 and r["intent"] == "erp.Opportunity.win" for r in state["requests"]),
                    "committed_once": state["commits"].get("apply_intent", 0) == 1}
    passed = out["with key"]["committed_once"] and out["with key"]["first_answer_lost"] \
        and not out["without key (red first)"]["committed_once"]
    return {"arms": out, "passed": passed}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_ready_checks",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--workdir", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--checks", default=",".join(CHECKS))
    parser.add_argument("--timing-repetitions", type=int, default=150)
    parser.add_argument("--hidden", type=int, default=30, help="South's orders and Bob's deals at 1x (default 30)")
    args = parser.parse_args(argv)
    checks = [c.strip() for c in args.checks.split(",")]
    workdir = os.path.abspath(args.workdir)
    os.makedirs(workdir, exist_ok=True)
    report = {"commit": __import__("benchmarks.semantic.agent_experiment", fromlist=["_commit"])._commit(),
              "python": sys.version}
    if "sweep" in checks:
        report["sweep"] = run_sweep(workdir)
        print("sweep", json.dumps(report["sweep"]["summary"]), "passed", report["sweep"]["passed"], flush=True)
    if "planted" in checks:
        report["planted"] = run_sweep(workdir, planted=True)
        report["planted"]["caught"] = not report["planted"]["passed"]
        print("planted", json.dumps(report["planted"]["summary"]), "caught", report["planted"]["caught"], flush=True)
    if "timing" in checks:
        report["timing"] = run_timing(workdir, hidden=args.hidden, repetitions=args.timing_repetitions)
        for row in report["timing"]["rows"]:
            print("timing", json.dumps(row), flush=True)
    if "idempotency" in checks:
        report["idempotency"] = run_idempotency(workdir)
        print("idempotency", json.dumps(report["idempotency"]), flush=True)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, default=str)
    return 0


if __name__ == "__main__":
    sys.exit(main())
