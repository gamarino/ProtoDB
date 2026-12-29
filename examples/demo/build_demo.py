#!/usr/bin/env python3
"""Build the demonstration database of the agent-ready system of record, and optionally serve it (decision D125).

    python examples/demo/build_demo.py --out DIR            # build DIR/space, DIR/keys.json, DIR/demo.json
    python examples/demo/build_demo.py --out DIR --serve    # build if DIR/space is absent, then serve it over HTTP

The database ``erp`` tells the pricing and booked-sales story of the semantic model tutorial (chapters 13a, 14 and 15;
decisions D107, D109, D111) for **two companies**, the business units North and South, which ``erp_scopes`` and
``erp_demo`` slice in the dimension ``company``:

* each unit sells from its own price list; North's widget was agreed at 26.47 from 2026-01-01, a typing error the
  pricing desk later **corrected** to 24.67 (a correction: the value was always 24.67), and from 2026-07-01 the price
  **changed in the world** to 27.50 (``supersede``: a new agreement in the lineage of the first);
* North quoted 10 widgets at the January agreement; the quote keeps that agreement (``agreement``, bound by identity)
  and follows its lineage to the one in force (``current``);
* each unit books orders in the states A (active), H (on hold for credit), X (cancelled) and C (closed);
  ``booked_sales`` was defined by the sales glossary (cancelled orders excluded), redefined by the CFO (orders on
  hold excluded too), and restored by the sales director after one more order was booked.

Its principals (system module ``proto``; D116): ``public-reader``, the anonymous principal of a public server,
bound to North; ``north-analyst`` and ``south-analyst``, each bound to its unit and each with a credential; and
``dana``, the person who answers for the three.  The keys are written to ``DIR/keys.json``: they are demonstration
keys, readable by whoever has the directory or the image, and give access to nothing but this database.

The build is deterministic: every value is fixed here, so two builds answer every question the same (the cell names
and the keys carry a random identity; no answer depends on them).  ``DIR/demo.json`` records the version numbers the
questions name (``docs/demo/questions.md``).  The questions themselves, with their expected answers, are
``examples/demo/questions.py``.

``--serve`` runs ``python -m proto_db.agent --http`` on the space, read-only, with ``public-reader`` as the anonymous
principal (``--host``, ``--port``; the MCP endpoint is ``/mcp``).
"""
import argparse
import json
import os
import sys
from datetime import date
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TUTORIAL = os.path.join(REPO, "examples", "tutorial")
for _path in (REPO, TUTORIAL):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from proto_db import FileStorage, ObjectSpace  # noqa: E402
from proto_db.semantic import scopes, semantic  # noqa: E402
from proto_db.semantic.statements import in_force  # noqa: E402

DATABASE = "erp"
#: The registry modules, in install order, and where their code is imported from (``examples/tutorial``).
MODULES = ("erp_model", "erp_sales", "erp_pricing", "erp_scopes", "erp_demo")
MAPPING = {name: name for name in MODULES}
#: The anonymous principal of a public server.
ANONYMOUS = "public-reader"

#: The two companies: (name, code, sales basis, price list).
UNITS = (("North", "NORTH", "orders", "North 2026"), ("South", "SOUTH", "orders", "South 2026"))
CODES = {name: code for name, code, _, _ in UNITS}
PRODUCTS = ("widget", "gadget", "gizmo")
#: The price agreements as first entered: (unit, product, price, valid from).  North's widget price was typed wrong.
AGREEMENTS = (("North", "widget", "26.47", date(2026, 1, 1)), ("North", "gadget", "40.00", date(2026, 1, 1)),
              ("South", "widget", "31.00", date(2026, 1, 1)))
#: The correction of North's widget price (the value was always this one), and the change in the world after it.
CORRECTED, CHANGED, CHANGED_ON = "24.67", "27.50", date(2026, 7, 1)
#: The orders: (number, unit, customer, state, [(product, quantity, agreed price)]).
ORDERS = (
    (101, "North", "Northgate Trading", "A", [("widget", 10, "24.67"), ("gadget", 5, "40.00")]),
    (102, "North", "Northgate Trading", "H", [("widget", 20, "24.67")]),
    (103, "North", "Polar Distribution", "X", [("gadget", 3, "40.00")]),
    (104, "North", "Polar Distribution", "C", [("gizmo", 12, "15.50")]),
    (201, "South", "Polar Distribution", "A", [("widget", 8, "31.00")]),
    (202, "South", "Northgate Trading", "H", [("gizmo", 4, "18.00")]),
    (203, "South", "Polar Distribution", "C", [("gadget", 10, "42.00")]),
)
#: The order booked between the CFO's redefinition and the sales director's reversal.
LATE_ORDER = (105, "North", "Northgate Trading", "A", [("gizmo", 6, "15.50")])

#: The definitions of ``booked_sales`` in the order they were in force, and who stated each and why.
NOT_CANCELLED = ["!=", ["attr", "state"], ["const", "X"]]
NOT_CANCELLED_NOR_ON_HOLD = ["and", NOT_CANCELLED, ["!=", ["attr", "state"], ["const", "H"]]]
GLOSSARY = {"agent": "sales-glossary", "activity": "glossary review"}
CREDIT_POLICY = {"agent": "cfo", "activity": "credit policy"}
CREDIT_REASON = "an order on hold for credit is not booked until credit releases it"
REVERSAL = {"agent": "sales-director", "activity": "sales review"}
REVERSAL_REASON = "an order on hold is booked: the credit hold is reported apart, not taken out of the sales"
LOADER = {"agent": "loader", "activity": "initial load"}
ACCESS = {"agent": "operator", "activity": "access"}
PRICING = {"agent": "pricing-desk", "activity": "price maintenance"}
ORDER_DESK = {"agent": "order-desk", "activity": "order entry"}


def _load(tr) -> dict:
    s = semantic(tr)
    usd = s.create("erp.Currency", code="USD", name="US dollar")
    units = {name: s.create("erp.BusinessUnit", name=name, code=code, sales_basis=basis)
             for name, code, basis, _ in UNITS}
    lists = {name: s.create("erp.PriceList", name=list_name, currency=usd, business_unit=units[name])
             for name, _, _, list_name in UNITS}
    products = {name: s.create("erp.Product", name=name, sku=name[:3].upper() + "-01") for name in PRODUCTS}
    customers = {name: s.create("erp.Company", name=name) for name in ("Northgate Trading", "Polar Distribution")}
    agreements = {(unit, product): s.relate("erp.PriceAgreement", price_list=lists[unit], product=products[product],
                                            price=Decimal(price), valid_from=start).entity
                  for unit, product, price, start in AGREEMENTS}
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Northgate Trading")
    deal = s.create("erp.Opportunity", number=1, title="Widgets for Northgate", amount=Decimal("246.70"), owner=ann,
                    contact=pat)
    widget = agreements[("North", "widget")]
    s.relate("erp.PriceQuote", opportunity=deal, agreement=widget, current=widget, quantity=Decimal(10))
    cells = {"units": units, "customers": customers, "products": products, "widget": widget, "contact": pat,
             "deal": deal}
    for order in ORDERS:
        _order(s, order, cells)
    return cells


def _order(s, order, cells) -> None:
    number, unit, customer, state, lines = order
    products = cells["products"]
    created = s.create("erp.SalesOrder", number=number, state=state, customer=cells["customers"][customer],
                       contact=cells["contact"], opportunity=cells["deal"], business_unit=cells["units"][unit])
    for product, quantity, price in lines:
        s.relate("erp.OrderLine", order=created, product=products[product], quantity=Decimal(quantity),
                 agreed_price=Decimal(price))


def _glossary(tr) -> None:
    s = semantic(tr)
    statements = (
        ("defined_concept", "erp.BusinessUnit.booked_sales", ["sum", "orders", ["attr", "total"], NOT_CANCELLED]),
        ("value_meaning", "erp.SalesOrder.state=A", {"en": "Active: accepted and being fulfilled"}),
        ("value_meaning", "erp.SalesOrder.state=H", {"en": "On hold for credit"}),
        ("value_meaning", "erp.SalesOrder.state=X", {"en": "Cancelled"}),
        ("value_meaning", "erp.SalesOrder.state=C", {"en": "Closed: fulfilled and invoiced"}),
    )
    for kind, subject, value in statements:
        s.accept(s.propose(kind, subject, value))


def _principals(tr, units) -> dict:
    s = semantic(tr)
    reader = scopes.create_role(s, "demo-reader", ["erp.BusinessUnit", "erp.SalesOrder", "erp.OrderLine",
                                                   "erp.PriceList", "erp.PriceAgreement", "erp.PriceQuote"])
    dana = scopes.create_principal(s, "dana", kind="person")

    def bound(name):                    # the unit's handle (the role keys) and its code (the unit's own key)
        return {"company": [units[name], CODES[name]]}
    scopes.create_principal(s, ANONYMOUS, kind="agent", roles=[reader], bindings=bound("North"),
                                     answerable=dana)
    north = scopes.create_principal(s, "north-analyst", kind="agent", roles=[reader], bindings=bound("North"),
                                    answerable=dana)
    south = scopes.create_principal(s, "south-analyst", kind="agent", roles=[reader], bindings=bound("South"),
                                    answerable=dana)
    keys = {}
    for name, principal in (("north-analyst", north), ("south-analyst", south)):
        identifier, secret = scopes.issue_credential(s, principal)
        keys[name] = f"{identifier}:{secret}"
    return keys


def _redefine(expression, reason: str):
    def run(tr) -> None:
        s = semantic(tr)
        [current] = in_force(s.statements(subject="erp.BusinessUnit.booked_sales", kind="defined_concept"))
        s.replace(current["id"], expression, reason=reason)
    return run


def _version(db) -> int:
    tr = db.new_transaction()
    try:
        return semantic(tr).version()["number"]
    finally:
        tr.abort()


def build(out: str) -> dict:
    """Build the demonstration under the directory ``out``: the space ``out/space`` (which must not exist), the keys
    ``out/keys.json`` and the facts ``out/demo.json``; return the facts with the keys under ``"keys"``."""
    space_path = os.path.join(out, "space")
    if os.path.exists(space_path):
        raise SystemExit(f"{space_path} exists: build into a new directory")
    os.makedirs(out, exist_ok=True)
    space = ObjectSpace(FileStorage(space_path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database(DATABASE)
        for name in MODULES:
            db.run(lambda tr, name=name: tr.install_module(name))
        cells = db.run(_load, attribution=LOADER)
        db.run(_glossary, attribution=GLOSSARY)
        keys = db.run(lambda tr: _principals(tr, cells["units"]), attribution=ACCESS)
        before_correction = _version(db)

        def correct(tr):
            s = semantic(tr)
            s.update(cells["widget"], price=Decimal(CORRECTED))
            s.note(cells["widget"], "correction", "the list price was typed as 26.47")
        db.run(correct, attribution=PRICING)
        db.run(_redefine(["sum", "orders", ["attr", "total"], NOT_CANCELLED_NOR_ON_HOLD], CREDIT_REASON),
               attribution=CREDIT_POLICY)

        def late(tr):
            s = semantic(tr)
            _order(s, LATE_ORDER, cells)
        db.run(late, attribution=ORDER_DESK)
        db.run(_redefine(["sum", "orders", ["attr", "total"], NOT_CANCELLED], REVERSAL_REASON), attribution=REVERSAL)
        db.run(lambda tr: semantic(tr).supersede(cells["widget"], CHANGED_ON, price=Decimal(CHANGED)),
               attribution=PRICING)
        facts = {"database": DATABASE, "anonymous": ANONYMOUS, "before_correction": before_correction,
                 "version": _version(db), "modules": list(MODULES)}
    finally:
        space.close()
    with open(os.path.join(out, "keys.json"), "w", encoding="utf-8") as f:
        json.dump(keys, f, indent=2)
        f.write("\n")
    with open(os.path.join(out, "demo.json"), "w", encoding="utf-8") as f:
        json.dump(facts, f, indent=2)
        f.write("\n")
    return {**facts, "keys": keys}


def serve_command(out: str, host: str, port: int) -> list:
    """The command that serves the demonstration built under ``out`` (run from ``examples/tutorial``, where the
    modules' code is)."""
    command = [sys.executable, "-m", "proto_db.agent", "--http", "--host", host, "--port", str(port),
               "--path", os.path.join(out, "space"), "--database", DATABASE, "--anonymous", ANONYMOUS]
    for name in MODULES:
        command += ["--mapping", f"{name}={name}"]
    return command


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, help="the directory to build into (its 'space' must not exist)")
    parser.add_argument("--serve", action="store_true", help="serve the database over HTTP once built (an existing "
                        "build is served as it is)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)
    out = os.path.abspath(args.out)
    if not (args.serve and os.path.exists(os.path.join(out, "space"))):
        facts = build(out)
        print(f"built {os.path.join(out, 'space')}: database {facts['database']!r}, version {facts['version']}, "
              f"anonymous principal {facts['anonymous']!r}; keys in {os.path.join(out, 'keys.json')}")
    if args.serve:
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [REPO, os.environ.get("PYTHONPATH")]))}
        env.pop("PROTODB_AGENT_KEY", None)
        print(f"serving http://{args.host}:{args.port}/mcp", flush=True)
        os.chdir(TUTORIAL)
        os.execvpe(sys.executable, serve_command(out, args.host, args.port), env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
