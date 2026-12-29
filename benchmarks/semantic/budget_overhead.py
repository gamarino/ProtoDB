"""What the evaluation budget costs (decision D123): a caller without a budget, and one with a budget it never spends.

    python benchmarks/semantic/budget_overhead.py [--rounds N] [--repeat N]

Prints one JSON line: per workload, the best and the median time in milliseconds of each arm.  The workloads are the
ones D116 measured: the ground-truth trees of the agent experiment's ERP through ``operations.query`` (the questions'
cells found as the experiment finds them), and an extent with a filter and a sum over 2,000 records.  The arms:

* ``none``: no budget (what every caller that sets none pays; compare it with the code before D123 by running this
  script with that checkout first on ``PYTHONPATH``: the arm ``budget`` is then absent);
* ``budget``: inside ``evaluation_budget(records=10**9, seconds=3600)``, a budget large enough never to refuse.

The arms are interleaved round by round, so a drift of the machine reaches both alike.
"""
import argparse
import json
import os
import statistics
import sys
import tempfile
import time

REPO = os.environ.get("BUDGET_BENCH_REPO") or os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
for path in (REPO, os.path.join(REPO, "examples", "tutorial")):
    if path not in sys.path:
        sys.path.insert(0, path)

from proto_db import FileStorage, MemoryStorage, ObjectSpace  # noqa: E402
from proto_db.agent import operations  # noqa: E402
from proto_db.semantic import semantic  # noqa: E402

try:
    from proto_db.semantic.budget import evaluation_budget  # noqa: E402
except ImportError:                     # the code before D123
    evaluation_budget = None


def _erp(directory: str):
    from docs.kit.semantic import erp_experiment, queries
    erp_experiment.build(directory)
    space = ObjectSpace(FileStorage(directory), modules_mapping=erp_experiment.MAPPING)
    db = space.open_database(erp_experiment.DATABASE)
    cells = erp_experiment.question_cells(db)
    trees = [make(cells) for make in queries.ERP_QUESTIONS.values()]
    return space, lambda: [operations.query(db, tree) for tree in trees]


def _extent():
    space = ObjectSpace(MemoryStorage())
    db = space.new_database("bench")
    for name in ("erp_model", "erp_sales"):
        db.run(lambda tr, name=name: tr.install_module(name))

    def load(tr):
        s = semantic(tr)
        for number in range(2000):
            s.create("erp.Product", name=f"p{number}", sku=f"S{number % 7}")
    db.run(load)
    tree = {"from": ["extent", "erp.Product"], "where": ["!=", ["attr", "sku"], ["const", "S3"]], "aggregate": ["count"]}

    def run():
        tr = db.new_transaction()
        try:
            return semantic(tr).query(tree)
        finally:
            tr.abort()
    return space, run


def _timed(run, repeat: int) -> float:
    best = float("inf")
    for _ in range(repeat):
        start = time.perf_counter()
        run()
        best = min(best, time.perf_counter() - start)
    return best


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--repeat", type=int, default=30)
    args = parser.parse_args(argv)
    arms = ["none"] + (["budget"] if evaluation_budget is not None else [])
    results: dict = {}
    with tempfile.TemporaryDirectory() as directory:
        workloads = {"erp_ground_truth": _erp(os.path.join(directory, "erp")), "extent_2000": _extent()}
        try:
            for _, run in workloads.values():
                run()                                   # warm: imports, caches, the catalog
            for _ in range(args.rounds):
                for name, (_, run) in workloads.items():
                    for arm in arms:
                        if arm == "none":
                            seconds = _timed(run, args.repeat)
                        else:
                            with evaluation_budget(records=10 ** 9, seconds=3600):
                                seconds = _timed(run, args.repeat)
                        results.setdefault(name, {}).setdefault(arm, []).append(seconds * 1000)
        finally:
            for space, _ in workloads.values():
                space.close()
    print(json.dumps({name: {arm: {"best_ms": round(min(times), 3), "median_ms": round(statistics.median(times), 3)}
                             for arm, times in by_arm.items()} for name, by_arm in results.items()}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
