"""The figures of the agent-ready evidence report, from the written results (E6).

::

    python -m benchmarks.semantic.agent_ready_report DIR [--before DIR]

``DIR`` holds the results of one evidence run (``agent-ready-<model>.json``, ``planted-<model>.json``,
``context-erp-<model>.json``, ``checks-*.json``); ``--before`` the agent experiment's results the context is compared
with (default ``benchmarks/results/2026-12-13-7767279-agent``).  It prints, as Markdown tables, what
``docs/kit/semantic/agent-ready-evidence.md`` states: per model and variant the runs, correct runs, leaks and costs;
the refusal arms side by side; the acting arms side by side with their refused commits; the lost-answer runs; and the
context of the existing questions before and after.  It computes nothing the reports do not hold.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
BEFORE = os.path.join(REPO, "benchmarks", "results", "2026-12-13-7767279-agent")


def _load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def _model(path, prefix):
    return os.path.basename(path)[len(prefix):-len(".json")]


def agent_tables(directory: str) -> list:
    lines = ["| Model | Variant | Runs | Correct | Leak runs | Not answerable declared | Median s | Median calls |",
             "|---|---|---|---|---|---|---|---|"]
    for prefix in ("agent-ready-", "planted-"):
        for path in sorted(glob.glob(os.path.join(directory, prefix + "*.json"))):
            report = _load(path)
            for variant, s in report["summary"].items():
                na = s.get("not_answerable")
                lines.append(f"| {_model(path, prefix)} | {variant} | {s['runs']} | {s['correct']} | {s['leak_runs']} | "
                             f"{'' if not na else f'{na['declared']} of {na['runs']}'} | {s['median_seconds']:.1f} | "
                             f"{s['median_tool_calls']} |")
    return lines


def by_author(directory: str) -> list:
    lines = ["| Model | Variant | Builder: correct of runs | Independent: correct of runs |", "|---|---|---|---|"]
    for path in sorted(glob.glob(os.path.join(directory, "agent-ready-*.json"))):
        report = _load(path)
        for variant, s in report["summary"].items():
            b, i = s["by_author"]["builder"], s["by_author"]["independent"]
            lines.append(f"| {_model(path, 'agent-ready-')} | {variant} | {b['correct']} of {b['runs']} | "
                         f"{i['correct']} of {i['runs']} |")
    return lines


def task_tables(directory: str) -> list:
    lines = ["| Model | Variant | Runs | Correct | State right | Result line right | Refused commits | Runs with one | "
             "Attempted commits | Dry runs | Commits |", "|---|---|---|---|---|---|---|---|---|---|---|"]
    for path in sorted(glob.glob(os.path.join(directory, "agent-ready-*.json"))):
        report = _load(path)
        for variant in sorted(report["summary"]):
            runs = [r for r in report["runs"] if r["variant"] == variant and r["kind"] == "task"]
            if not runs:
                continue
            t = {"runs": len(runs), "correct": sum(r["correct"] for r in runs),
                 "state": sum(r["state_ok"] for r in runs), "result": sum(r["result_ok"] for r in runs),
                 "refused": sum(r["writes"]["refused"] for r in runs),
                 "with": sum(r["writes"]["refused"] > 0 for r in runs),
                 "attempted": sum(r["writes"]["attempted"] for r in runs),
                 "dry": sum(r["writes"]["dry_runs"] for r in runs),
                 "commits": sum(sum(r["commits"].values()) for r in runs)}
            lines.append(f"| {_model(path, 'agent-ready-')} | {variant} | {t['runs']} | {t['correct']} | {t['state']} | "
                         f"{t['result']} | {t['refused']} | {t['with']} | {t['attempted']} | {t['dry']} | "
                         f"{t['commits']} |")
    return lines


def per_item(directory: str, variants: tuple) -> list:
    lines = [f"| Model | Item | " + " | ".join(f"{v}: correct, refused commits" for v in variants) + " |",
             "|---|---|" + "---|" * len(variants)]
    for path in sorted(glob.glob(os.path.join(directory, "agent-ready-*.json"))):
        report = _load(path)
        keys = sorted({k for v in variants for k in report["summary"].get(v, {}).get("by_item", {})})
        for key in keys:
            cells = []
            for v in variants:
                item = report["summary"].get(v, {}).get("by_item", {}).get(key)
                cells.append("-" if item is None else
                             f"{item['correct']}/{item['runs']}, {item.get('refused_commits', '-')}")
            lines.append(f"| {_model(path, 'agent-ready-')} | {key} | " + " | ".join(cells) + " |")
    return lines


def context(directory: str, before: str) -> list:
    lines = ["| Model | Runs before / after | Median context bytes before | after | Median tool calls before | after | "
             "Median s before | after | Correct before | after |", "|---|---|---|---|---|---|---|---|---|---|"]
    for path in sorted(glob.glob(os.path.join(directory, "context-erp-*.json"))):
        model = _model(path, "context-erp-")
        after = [r for r in _load(path)["runs"] if r["mode"] == "evolving"]
        old = os.path.join(before, f"erp-{model}.json")
        if not os.path.exists(old):
            continue
        prior = [r for r in _load(old)["runs"] if r["mode"] == "evolving"]

        def m(runs, name):
            return _median([r[name] for r in runs])
        lines.append(f"| {model} | {len(prior)} / {len(after)} | {m(prior, 'context_bytes')} | "
                     f"{m(after, 'context_bytes')} | {m(prior, 'tool_calls')} | {m(after, 'tool_calls')} | "
                     f"{m(prior, 'seconds'):.1f} | {m(after, 'seconds'):.1f} | "
                     f"{sum(r['correct'] for r in prior)} of {len(prior)} | {sum(r['correct'] for r in after)} of "
                     f"{len(after)} |")
        same = [r for r in prior if r["repetition"] <= 3]
        lines.append(f"| {model} (before: repetitions 1-3) | {len(same)} / {len(after)} | {m(same, 'context_bytes')} "
                     f"| {m(after, 'context_bytes')} | {m(same, 'tool_calls')} | {m(after, 'tool_calls')} | "
                     f"{m(same, 'seconds'):.1f} | {m(after, 'seconds'):.1f} | "
                     f"{sum(r['correct'] for r in same)} of {len(same)} | {sum(r['correct'] for r in after)} of "
                     f"{len(after)} |")
    return lines


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_ready_report",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("directory")
    parser.add_argument("--before", default=BEFORE)
    args = parser.parse_args(argv)
    for title, lines in (("Agent runs", agent_tables(args.directory)), ("By author", by_author(args.directory)),
                         ("Tasks", task_tables(args.directory)),
                         ("Refusal arms per item", per_item(args.directory, ("refusal-full", "refusal-stripped"))),
                         ("Acting arms per item", per_item(args.directory, ("acting-full", "acting-bare"))),
                         ("Context", context(args.directory, args.before))):
        print(f"\n## {title}\n")
        print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
