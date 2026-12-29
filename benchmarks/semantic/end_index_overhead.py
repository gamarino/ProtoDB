"""What the per-end scope index (decision D150) costs a commit: unscoped and scoped writes.

    python benchmarks/semantic/end_index_overhead.py [--rounds N] [--repeat N] [--commits N]

Prints one JSON line: per workload, the median and the best of the per-commit time in milliseconds over ``--repeat``
runs in each of ``--rounds`` rounds.  Each run builds a fresh in-memory database of the test fixture modules
(``acme_sales``, and for the scoped workloads ``acme_scoped``): two companies, two customers, a product per company
and 200 orders of one customer spread over both companies, each with a line.  The workloads, each ``--commits``
commits:

* ``create``: one order of that customer with one line (the customer's ``orders``, the company's and the product's
  ``order_lines`` gain a member);
* ``move``: one existing order moved to the other company (unlink and link of ``company``: in the scoped database its
  bucket in the customer's ``orders`` and its line's bucket in the product's ``order_lines`` move).

To compare with the code before D150, run this script with that checkout named by ``END_INDEX_BENCH_REPO`` (``git
archive`` of the earlier commit), alternating the two runs so that a drift of the machine reaches both alike.
"""
import argparse
import json
import os
import statistics
import sys
import time
from decimal import Decimal

REPO = os.environ.get("END_INDEX_BENCH_REPO") or os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from proto_db.semantic import semantic  # noqa: E402
from proto_db.storage.memory import MemoryStorage  # noqa: E402
from proto_db.transactions import ObjectSpace  # noqa: E402
from tests.unit.semantic_modules import MAPPING  # noqa: E402

COMPANY, CUSTOMER, PRODUCT = "acme.core.Company", "acme.sales.Customer", "acme.catalog.Product"
ORDER, LINE = "acme.sales.Order", "acme.sales.OrderLine"


def _database(scoped: bool):
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    db = space.new_database("bench")
    db.run(lambda tr: tr.install_module("acme_scoped" if scoped else "acme_sales"))

    def load(tr):
        s = semantic(tr)
        companies = [s.create(COMPANY, name=name) for name in ("North", "South")]
        customers = [s.create(CUSTOMER, name=name, company=companies[i], credit_limit=Decimal(10 ** 9))
                     for i, name in enumerate(("Ana", "Bob"))]
        products = [s.create(PRODUCT, name=name, company=companies[i], list_price=Decimal(10))
                    for i, name in enumerate(("Pump", "Valve"))]
        orders = []
        for n in range(200):
            fields = {"owner": "alice" if n % 2 else "bruno"} if scoped else {}
            order = s.create(ORDER, number=n + 1, company=companies[n % 2], customer=customers[0], **fields)
            s.relate(LINE, order=order, product=products[n % 2], quantity=Decimal(1), price=Decimal(1))
            orders.append(order)
        return companies, customers, products, orders
    return space, db, db.run(load)


def _create(db, built, scoped: bool, commits: int) -> list:
    companies, customers, products, _ = built
    out = []
    for n in range(commits):
        def write(tr, n=n):
            s = semantic(tr)
            fields = {"owner": "alice"} if scoped else {}
            order = s.create(ORDER, number=10_000 + n, company=companies[n % 2], customer=customers[0], **fields)
            s.relate(LINE, order=order, product=products[n % 2], quantity=Decimal(1), price=Decimal(1))
        started = time.perf_counter()
        db.run(write)
        out.append(time.perf_counter() - started)
    return out


def _move(db, built, scoped: bool, commits: int) -> list:
    companies, _, _, orders = built
    out = []
    for n in range(commits):
        order, here = orders[n], companies[n % 2]

        def write(tr, order=order, here=here, there=companies[(n + 1) % 2]):
            s = semantic(tr)
            s.unlink(order, "company", here)
            s.link(order, "company", there)
        started = time.perf_counter()
        db.run(write)
        out.append(time.perf_counter() - started)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--commits", type=int, default=40)
    args = parser.parse_args()
    workloads = {f"{kind} {name}": (scoped, work) for kind, scoped in (("unscoped", False), ("scoped", True))
                 for name, work in (("create", _create), ("move", _move))}
    times: dict = {name: [] for name in workloads}
    for _ in range(args.rounds):
        for name, (scoped, work) in workloads.items():
            for _ in range(args.repeat):
                space, db, built = _database(scoped)
                try:
                    times[name].extend(work(db, built, scoped, args.commits))
                finally:
                    space.close()
    print(json.dumps({"repo": REPO, **{name: {"median_ms": round(statistics.median(found) * 1000, 3),
                                               "best_ms": round(min(found) * 1000, 3), "commits": len(found)}
                                        for name, found in times.items()}}))


if __name__ == "__main__":
    main()
