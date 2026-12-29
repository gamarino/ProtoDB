"""What a proposal costs when no impact report is asked for (decision D148): ``operations.propose`` and an acceptance.

    python benchmarks/semantic/propose_overhead.py [--rounds N] [--repeat N]

Prints one JSON line: per workload, the best and the median time in milliseconds of ``--repeat`` runs in each of
``--rounds`` rounds.  The workloads, each on a fresh database (so the statements do not accumulate across runs): 20
proposals through the agent's ``operations.propose`` (each its own commit), and 20 proposals accepted through
``SemanticSession.accept`` (one commit each).  To compare with the code before D148,
run this script with that checkout named by ``IMPACT_BENCH_REPO`` (``git archive`` of the earlier commit), alternating
the two runs so that a drift of the machine reaches both alike.
"""
import argparse
import json
import os
import statistics
import sys
import time

REPO = os.environ.get("IMPACT_BENCH_REPO") or os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
for path in (REPO, os.path.join(REPO, "examples", "tutorial")):
    if path not in sys.path:
        sys.path.insert(0, path)

from proto_db import MemoryStorage, ObjectSpace  # noqa: E402
from proto_db.agent import operations  # noqa: E402
from proto_db.semantic import semantic  # noqa: E402

AGENT = {"agent": "bench", "on_behalf_of": "carla", "activity": "propose"}
PERSON = {"agent": "carla"}


def _database():
    space = ObjectSpace(MemoryStorage())
    db = space.new_database("bench")
    for name in ("erp_model", "erp_sales"):
        db.run(lambda tr, name=name: tr.install_module(name))
    return space, db


def _proposals(db, start: int) -> None:
    for n in range(start, start + 20):
        operations.propose(db, {"kind": "example", "subject": "erp.SalesOrder", "value": {"en": f"order {n}"}},
                           attribution=AGENT, max_open=10 ** 6)


def _acceptances(db, start: int) -> None:
    for n in range(start, start + 20):
        db.run(lambda tr, n=n: semantic(tr).accept(semantic(tr).propose("example", "erp.SalesOrder",
                                                                        {"en": f"line {n}"})), attribution=PERSON)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    times: dict = {"propose": [], "accept": []}
    for _ in range(args.rounds):
        for name, work in (("propose", _proposals), ("accept", _acceptances)):
            for _ in range(args.repeat):
                space, db = _database()
                try:
                    started = time.perf_counter()
                    work(db, 0)
                    times[name].append((time.perf_counter() - started) * 1000)
                finally:
                    space.close()
    print(json.dumps({"repo": REPO, **{name: {"best_ms": round(min(found), 2),
                                              "median_ms": round(statistics.median(found), 2)}
                                       for name, found in times.items()}}))


if __name__ == "__main__":
    main()
