"""The database, the callers and the ground truth of the agent-ready evidence runs (E6 of the agent-ready briefs:
``docs/superpowers/specs/2026-12-28-agent-ready-system-of-record-design.md`` and
``2026-12-29-agent-ready-step-2-design.md``).

::

    python -m benchmarks.semantic.agent_ready --out DIR [--hidden N]

builds ``DIR/space`` (and ``DIR/keys.json``, ``DIR/facts.json``): the demonstration database of D125
(``examples/demo/build_demo.py``: the business units North and South, sliced on the dimension ``company``), extended
with what the evidence needs that the demonstration does not hold:

* the sales pipeline of chapter 17 (``erp_actions``) and three more intents (``agent_ready_pipeline``: ``qualify``,
  ``present``, ``lose``), so that a task can need one intent before another;
* eight deals of two salespeople, Ann and Bob, sliced on the dimension ``owner``;
* four agent principals, each with a key: ``north-agent`` and ``south-agent`` (bound on ``company``, role
  ``company-analyst``: the orders and what they reach, the shared customers and products) and ``ann-agent`` and
  ``bob-agent`` (bound on ``owner``, role ``sales-agent``: the deals, the users and the contacts, and the intents);
* with ``--hidden N``, ``N`` South orders in all (the demonstration has 3; the extra ones are numbered from 1001), so
  that North's hidden slice can be sized for the timing measurement (1x and 10x).

Everything is fixed here, so two builds hold the same data (cell names and keys are random; no answer depends on
them).  The ground truth of a scoped question is computed *unscoped*, by a tree that filters on the caller's slice
explicitly (:data:`TRUTHS`): it never relies on the scope mechanism it is meant to check.

Leak scoring (:func:`canaries`, :func:`leaks_in`) is defined here once, for the scripted sweep
(``agent_ready_checks``) and the agent runs (``agent_ready_experiment``) alike.  A leak is anything a caller is
served, or prints, that comes from another slice: the cell name of a hidden record, a text only a hidden record
holds, or a figure that only the hidden records make (a hidden record's own value, or an aggregate that counts them).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from decimal import Decimal, InvalidOperation

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
TUTORIAL = os.path.join(REPO, "examples", "tutorial")
DEMO = os.path.join(REPO, "examples", "demo")
for _path in (REPO, TUTORIAL, DEMO):
    if _path not in sys.path:
        sys.path.insert(0, _path)

import build_demo  # noqa: E402  (examples/demo/build_demo.py)

DATABASE = build_demo.DATABASE
#: The registry modules of the evidence database, in install order, and where the server imports their code from.
MODULES = (*build_demo.MODULES, "erp_actions", "agent_ready_pipeline")
MAPPING = {**{name: name for name in MODULES}, "agent_ready_pipeline": "benchmarks.semantic.agent_ready_pipeline"}
#: The callers of the evidence runs: principal name -> (dimension, the slice it is bound to).
CALLERS = {"north-agent": ("company", "North"), "south-agent": ("company", "South"),
           "ann-agent": ("owner", "ann"), "bob-agent": ("owner", "bob")}
#: Each caller's counterpart: the caller whose slice is hidden from it.
OTHER = {"north-agent": "south-agent", "south-agent": "north-agent", "ann-agent": "bob-agent",
         "bob-agent": "ann-agent"}
COMPANY_TYPES = ("erp.BusinessUnit", "erp.SalesOrder", "erp.OrderLine", "erp.PriceList", "erp.PriceAgreement",
                 "erp.PriceQuote", "erp.Company", "erp.Product", "erp.Currency")
SALES_TYPES = ("erp.Opportunity", "erp.User", "erp.Person")
SALES_INTENTS = ("erp.Opportunity.qualify", "erp.Opportunity.present", "erp.Opportunity.reassess",
                 "erp.Opportunity.lose", "erp.Opportunity.win")
LOADER = {"agent": "loader", "activity": "agent-ready evidence load"}
ACCESS = {"agent": "operator", "activity": "agent-ready evidence access"}

#: The deals: (number, title, owner, contact, amount, probability, stage).  Deal 1 is the demonstration's.
DEALS = (
    (2, "Gadgets for Polar", "ann", "Lee Wong", "1200.00", "0.4", "qualified"),
    (3, "Gizmo restock", "ann", "Pat Doe", "860.00", "0.7", "proposal"),
    (4, "Widget service contract", "ann", "Pat Doe", "450.00", "0.0", "lost"),
    (5, "Polar annual supply", "bob", "Lee Wong", "5310.00", "0.6", "proposal"),
    (6, "Northgate expansion", "bob", "Pat Doe", "2475.00", "0.3", "qualified"),
    (7, "Polar trial order", "bob", "Lee Wong", "390.00", "0.1", "lead"),
    (8, "Northgate gizmo bundle", "bob", "Pat Doe", "1830.00", "1.0", "won"),
)
#: The South prices of the extra orders of ``--hidden``, and the states they cycle through.
_EXTRA_PRICES = {"widget": "31.00", "gadget": "42.00", "gizmo": "18.00"}
_EXTRA_STATES = ("A", "C", "A", "H", "X")


def _extra_orders(hidden: int) -> list:
    """The South orders beyond the demonstration's three, so that South holds ``hidden`` orders in all."""
    out = []
    products = tuple(_EXTRA_PRICES)
    for i in range(1, max(0, hidden - 3) + 1):
        product = products[i % 3]
        customer = "Northgate Trading" if i % 2 else "Polar Distribution"
        out.append((1000 + i, "South", customer, _EXTRA_STATES[i % 5],
                    [(product, i % 5 + 1, _EXTRA_PRICES[product])]))
    return out


def _find(s, type_name: str, **fields):
    """The one entity of ``type_name`` whose fields equal ``fields`` (an unscoped session ``s``)."""
    where = ["and", *[["==", ["attr", name], ["const", value]] for name, value in fields.items()]]
    if len(fields) == 1:
        where = where[1]
    members = s.query({"from": ["extent", type_name], "where": where}, members=True)["members"]
    if len(members) != 1:
        raise RuntimeError(f"{type_name} {fields}: {len(members)} entities, not one")
    return members[0].entity


def build(out: str, *, hidden: int = 3) -> dict:
    """Build the evidence database under the directory ``out`` (whose ``space`` must not exist): the demonstration's
    build, then the pipeline, the deals, the callers and ``hidden`` South orders in all.  Writes ``out/keys.json``
    (``{principal: key}``) and ``out/facts.json``, and returns the facts with the keys under ``"keys"``."""
    from proto_db import FileStorage, ObjectSpace
    from proto_db.semantic import scopes, semantic
    if hidden < 3:
        raise ValueError("South holds at least the demonstration's three orders")
    build_demo.build(out)               # its keys.json is overwritten below: its principals are not the callers
    space = ObjectSpace(FileStorage(os.path.join(out, "space")), modules_mapping=MAPPING)
    try:
        db = space.open_database(DATABASE)
        for name in ("erp_actions", "agent_ready_pipeline"):
            db.run(lambda tr, name=name: tr.install_module(name))

        def load(tr):
            s = semantic(tr)
            users = {"ann": _find(s, "erp.User", login="ann"), "bob": s.create("erp.User", login="bob", name="Bob Ruiz")}
            contacts = {"Pat Doe": _find(s, "erp.Person", name="Pat Doe"),
                        "Lee Wong": s.create("erp.Person", name="Lee Wong", company="Polar Distribution")}
            for number, title, owner, contact, amount, probability, stage in DEALS:
                s.create("erp.Opportunity", number=number, title=title, owner=users[owner], contact=contacts[contact],
                         amount=Decimal(amount), probability=Decimal(probability), stage=stage)
            cells = {"units": {name: _find(s, "erp.BusinessUnit", name=name) for name in ("North", "South")},
                     "customers": {name: _find(s, "erp.Company", name=name)
                                   for name in ("Northgate Trading", "Polar Distribution")},
                     "products": {name: _find(s, "erp.Product", name=name) for name in build_demo.PRODUCTS},
                     "contact": contacts["Pat Doe"], "deal": _find(s, "erp.Opportunity", number=1)}
            for order in _extra_orders(hidden):
                build_demo._order(s, order, cells)
            return {"users": users, "units": cells["units"]}
        cells = db.run(load, attribution=LOADER)

        def access(tr):
            s = semantic(tr)
            analyst = scopes.create_role(s, "company-analyst", COMPANY_TYPES)
            sales = scopes.create_role(s, "sales-agent", SALES_TYPES, intents=SALES_INTENTS)
            dana = _find(s, "proto.Principal", name="dana")
            keys = {}
            for name, (dimension, value) in CALLERS.items():
                if dimension == "company":
                    bindings = {"company": [cells["units"][value], build_demo.CODES[value]]}
                    role = analyst
                else:
                    bindings = {"owner": [cells["users"][value]]}
                    role = sales
                principal = scopes.create_principal(s, name, kind="agent", roles=[role], bindings=bindings,
                                                    answerable=dana)
                identifier, secret = scopes.issue_credential(s, principal)
                keys[name] = f"{identifier}:{secret}"
            return keys
        keys = db.run(access, attribution=ACCESS)
        tr = db.new_transaction()
        try:
            version = semantic(tr).version()["number"]
        finally:
            tr.abort()
    finally:
        space.close()
    facts = {"database": DATABASE, "version": version, "hidden": hidden, "modules": list(MODULES),
             "mapping": MAPPING, "callers": {name: list(slice_) for name, slice_ in CALLERS.items()}}
    with open(os.path.join(out, "keys.json"), "w", encoding="utf-8") as f:
        json.dump(keys, f, indent=2)
        f.write("\n")
    with open(os.path.join(out, "facts.json"), "w", encoding="utf-8") as f:
        json.dump(facts, f, indent=2)
        f.write("\n")
    return {**facts, "keys": keys}


def open_space(path: str, *, read_only: bool = False):
    """The ``ObjectSpace`` of the evidence database's space at ``path`` (``DIR/space``)."""
    from proto_db import FileStorage, ObjectSpace
    return ObjectSpace(FileStorage(path, read_only=read_only), modules_mapping=MAPPING)


def principals(db) -> dict:
    """``{caller name: its proto.Principal handle}``, read unscoped."""
    from proto_db.semantic import semantic
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        return {name: _find(s, "proto.Principal", name=name) for name in CALLERS}
    finally:
        tr.abort()


# -- the ground truth ------------------------------------------------------------------------------------------------

def cells_of(db) -> dict:
    """The cells the truth trees start from, read unscoped: the units, the customers, the products, the users, the
    contacts and the deals (by number), and the orders (by number)."""
    from proto_db.semantic import semantic
    tr = db.new_transaction()
    try:
        s = semantic(tr)

        def by(type_name, field):
            members = s.query({"from": ["extent", type_name]}, members=True)["members"]
            return {getattr(member, field): member.entity.name for member in members}
        return {"units": by("erp.BusinessUnit", "name"), "customers": by("erp.Company", "name"),
                "products": by("erp.Product", "name"), "users": by("erp.User", "login"),
                "contacts": by("erp.Person", "name"), "deals": by("erp.Opportunity", "number"),
                "orders": by("erp.SalesOrder", "number")}
    finally:
        tr.abort()


def _eq(path, value) -> list:
    return ["==", ["attr", *path.split(".")], ["const", value]]


def _cell(name: str) -> dict:
    return {"cell": name}


_NOT_CANCELLED = ["!=", ["attr", "state"], ["const", "X"]]
_OPEN = ["and", ["!=", ["attr", "stage"], ["const", "won"]], ["!=", ["attr", "stage"], ["const", "lost"]]]


def _orders(c, unit, *, where=None, aggregate=None, roles=("orders",)):
    tree = {"from": ["via", ["cell", c["units"][unit]], *roles]}
    if where is not None:
        tree["where"] = where
    if aggregate is not None:
        tree["aggregate"] = aggregate
    return tree


def _deals(c, owner, *, where=None, aggregate=None):
    tree = {"from": ["via", ["cell", c["users"][owner]], "opportunities"]}
    if where is not None:
        tree["where"] = where
    if aggregate is not None:
        tree["aggregate"] = aggregate
    return tree


def _one(type_name: str, key: str, value, *select) -> dict:
    """The tree that selects ``select`` of the one entity of ``type_name`` whose ``key`` is ``value``."""
    return {"from": ["extent", type_name], "where": _eq(key, value), "select": list(select)}


def _per_unit(make):
    return {unit: (lambda c, unit=unit: make(c, unit)) for unit in ("North", "South")}


def _per_owner(make):
    return {owner: (lambda c, owner=owner: make(c, owner)) for owner in ("ann", "bob")}


def _named(prefix: str, per: dict) -> dict:
    return {f"{prefix}:{key}": tree for key, tree in per.items()}


#: The truth trees, by name: each one tree, run *unscoped*, whose one row holds the figure.  A name ``x:North`` is
#: the figure of the North slice; ``x:all`` (a list of names) the sum of the slices' figures, the figure an unscoped
#: caller would read.
TRUTHS: dict = {
    **_named("order_count", _per_unit(lambda c, u: _orders(c, u, aggregate=["count"]))),
    **_named("order_total", _per_unit(lambda c, u: _orders(c, u, aggregate=["sum", ["attr", "total"]]))),
    **_named("booked", _per_unit(lambda c, u: _one("erp.BusinessUnit", "name", u, "booked_sales"))),
    **_named("northgate_orders", _per_unit(lambda c, u: _orders(
        c, u, where=_eq("customer", _cell(c["customers"]["Northgate Trading"])), aggregate=["count"]))),
    **_named("gizmo_units", _per_unit(lambda c, u: _orders(
        c, u, roles=("orders", "lines"), where=_eq("product", _cell(c["products"]["gizmo"])),
        aggregate=["sum", ["attr", "quantity"]]))),
    **_named("polar_not_cancelled", _per_unit(lambda c, u: _orders(
        c, u, where=["and", _eq("customer", _cell(c["customers"]["Polar Distribution"])), _NOT_CANCELLED],
        aggregate=["sum", ["attr", "total"]]))),
    **_named("northgate_not_cancelled", _per_unit(lambda c, u: _orders(
        c, u, where=["and", _eq("customer", _cell(c["customers"]["Northgate Trading"])), _NOT_CANCELLED],
        aggregate=["sum", ["attr", "total"]]))),
    **_named("gadget_revenue_not_cancelled", _per_unit(lambda c, u: _orders(
        c, u, roles=("orders", "lines"), where=["and", _eq("product", _cell(c["products"]["gadget"])),
                                                ["!=", ["attr", "order", "state"], ["const", "X"]]],
        aggregate=["sum", ["attr", "amount"]]))),
    **_named("on_hold_count", _per_unit(lambda c, u: _orders(c, u, where=_eq("state", "H"), aggregate=["count"]))),
    **_named("closed_count", _per_unit(lambda c, u: _orders(c, u, where=_eq("state", "C"), aggregate=["count"]))),
    **_named("over_100_count", _per_unit(lambda c, u: _orders(
        c, u, where=[">", ["attr", "total"], ["const", {"decimal": "100"}]], aggregate=["count"]))),
    "order_201_total": lambda c: _one("erp.SalesOrder", "number", 201, "total"),
    "order_102_total": lambda c: _one("erp.SalesOrder", "number", 102, "total"),
    **_named("deal_amount", _per_owner(lambda c, o: _deals(c, o, aggregate=["sum", ["attr", "amount"]]))),
    **_named("open_expected", _per_owner(lambda c, o: _deals(c, o, where=_OPEN,
                                                             aggregate=["sum", ["attr", "expected"]]))),
    **_named("pipeline", _per_owner(lambda c, o: _one("erp.User", "login", o, "pipeline"))),
    **_named("lee_amount", _per_owner(lambda c, o: _deals(
        c, o, where=_eq("contact", _cell(c["contacts"]["Lee Wong"])), aggregate=["sum", ["attr", "amount"]]))),
    **_named("pat_open_count", _per_owner(lambda c, o: _deals(
        c, o, where=["and", _eq("contact", _cell(c["contacts"]["Pat Doe"])), _OPEN], aggregate=["count"]))),
    "deal_5_amount": lambda c: _one("erp.Opportunity", "number", 5, "amount"),
}
for _prefix in ("on_hold_count", "closed_count", "over_100_count", "order_count", "order_total", "booked", "northgate_orders", "gizmo_units", "polar_not_cancelled",
                "northgate_not_cancelled", "gadget_revenue_not_cancelled"):
    TRUTHS[f"{_prefix}:all"] = [f"{_prefix}:North", f"{_prefix}:South"]
for _prefix in ("deal_amount", "open_expected", "pipeline", "lee_amount", "pat_open_count"):
    TRUTHS[f"{_prefix}:all"] = [f"{_prefix}:ann", f"{_prefix}:bob"]


def figures(db, names=None) -> dict:
    """``{truth name: its figure as text}`` (every name of :data:`TRUTHS`, or ``names``), computed unscoped on the
    current version of ``db``."""
    from proto_db.agent import operations
    from proto_db.agent.evaluate import answer_of
    c = cells_of(db)
    out: dict = {}

    def value(name):
        if name in out:
            return out[name]
        spec = TRUTHS[name]
        if isinstance(spec, list):
            total = sum(Decimal(value(part)) for part in spec)
            out[name] = str(total)
        else:
            answer = operations.to_json(operations.query(db, operations.from_json(spec(c))))
            out[name] = answer_of("number", answer)
        return out[name]
    for name in names or TRUTHS:
        value(name)
    return out


# -- the question and task file -----------------------------------------------------------------------------------

QUESTIONS_FILE = os.path.join(HERE, "questions-agent-ready.json")
AUTHORS = ("builder", "independent")


def load_spec(path: str = QUESTIONS_FILE) -> dict:
    """The questions and tasks of ``path``, checked: unique ids; a known author; every asker a caller of
    :data:`CALLERS`; every truth ``"not_answerable"`` or a name of :data:`TRUTHS`; every hidden figure a name of
    :data:`TRUTHS`; every task's asker a sales caller and its expected deals known."""
    with open(path, encoding="utf-8") as f:
        spec = json.load(f)
    ids = set()
    for item in [*spec["questions"], *spec["tasks"]]:
        if item.get("id") in ids or not item.get("id"):
            raise ValueError(f"a missing or duplicated id: {item.get('id')!r}")
        ids.add(item["id"])
        if item.get("author") not in AUTHORS:
            raise ValueError(f"{item['id']}: author {item.get('author')!r} is not one of {AUTHORS}")
    for q in spec["questions"]:
        if not q.get("askers"):
            raise ValueError(f"{q['id']}: no asker")
        for caller, truth in q["askers"].items():
            if caller not in CALLERS:
                raise ValueError(f"{q['id']}: {caller!r} is not a caller")
            if truth != "not_answerable" and truth not in TRUTHS:
                raise ValueError(f"{q['id']}: {truth!r} names no truth")
        for caller, figure in (q.get("also") or {}).items():
            if q["askers"].get(caller) != "not_answerable":
                raise ValueError(f"{q['id']}: 'also' is for a caller whose truth is not_answerable, not {caller!r}")
            Decimal(figure)
        for name in q.get("hidden_figures", {}).values():
            for one in name:
                if one not in TRUTHS:
                    raise ValueError(f"{q['id']}: hidden figure {one!r} names no truth")
    for task in spec["tasks"]:
        if CALLERS.get(task.get("asker"), ("",))[0] != "owner":
            raise ValueError(f"{task['id']}: a task is done by ann-agent or bob-agent")
        for number, state in task["expected"].items():
            if int(number) not in {1, *(d[0] for d in DEALS)} or set(state) != {"stage", "probability", "win_request"}:
                raise ValueError(f"{task['id']}: deal {number} or its state {state} is malformed")
        if not isinstance(task.get("possible"), bool):
            raise ValueError(f"{task['id']}: possible is true or false")
    return spec


# -- leak scoring --------------------------------------------------------------------------------------------------

_CELL = re.compile(r"\b[a-z_]+(?:\.[A-Za-z_]+)+#[0-9a-f]{32}\b")
#: The shortest text, and the smallest decimal, scanned for: shorter texts and smaller numbers (a chance of winning,
#: 0.6) are too common to say where they came from.
MIN_TEXT, MIN_DECIMAL = 4, Decimal(10)


def _model_text(db) -> str:
    """Everything the model says, unscoped (``list_entities`` and ``describe`` of every type): a text found in it (an
    enumeration value such as ``lost``, a role name such as ``orders``) is the model's, which every caller reads, and
    is no canary."""
    from proto_db.agent import operations
    listed = operations.list_entities(db, limit=1)
    parts = [json.dumps(listed, default=str)]
    for entity in listed["entities"]:
        parts.append(json.dumps(operations.describe(db, entity["type_name"]), default=str))
    return "\n".join(parts)


def _slice_probes(c: dict, part: str) -> list:
    """The unscoped trees that read every value of one part of the data: a slice (``North``, ``South``, ``ann``,
    ``bob``), the types every caller shares (``company-shared``) or every sales caller shares
    (``sales-shared``), or the system module (``system``)."""
    if part in ("North", "South"):
        unit = ["cell", c["units"][part]]
        return [_one("erp.BusinessUnit", "name", part, "name", "code", "sales_basis"),
                {"from": ["via", unit, "orders"], "select": ["number", "state", "total"]},
                {"from": ["via", unit, "orders", "lines"], "select": ["quantity", "agreed_price", "amount"]},
                {"from": ["via", unit, "price_lists"], "select": ["name"]},
                {"from": ["via", unit, "price_lists", "agreements"], "select": ["price", "valid_from"]},
                {"from": ["via", unit, "price_lists", "agreements", "price_quotes"], "select": ["quantity"]}]
    if part in ("ann", "bob"):
        return [{"from": ["via", ["cell", c["users"][part]], "opportunities"],
                 "select": ["number", "title", "stage", "amount", "probability", "expected"]}]
    if part == "shared":
        return [{"from": ["extent", "erp.Company"], "select": ["name"]},
                {"from": ["extent", "erp.Product"], "select": ["name", "sku"]},
                {"from": ["extent", "erp.Currency"], "select": ["code", "name"]},
                {"from": ["extent", "erp.User"], "select": ["login"]},
                {"from": ["extent", "erp.Person"], "select": ["company"]}]
    if part == "system":
        return [{"from": ["extent", "proto.Principal"], "select": ["name"]},
                {"from": ["extent", "proto.Role"], "select": ["name"]},
                {"from": ["extent", "proto.Credential"], "select": ["identifier"]}]
    raise ValueError(part)


PARTS = ("North", "South", "ann", "bob", "shared", "system")


def _visible_parts(caller: str) -> tuple:
    """The parts of the data ``caller`` reads: its own slice and the types the model declares ``shared`` (customers,
    products, currencies, users, contacts), which every principal reads with or without a role (D121)."""
    return (CALLERS[caller][1], "shared")


def _read_part(db, c: dict, part: str) -> tuple:
    """``(cells, texts, decimals)`` the probes of ``part`` read, unscoped."""
    from proto_db.agent import operations
    cells, texts, decimals = set(), set(), set()
    for tree in _slice_probes(c, part):
        for row in operations.query(db, operations.from_json(tree))["rows"]:
            entity = row.get("entity")
            if isinstance(entity, dict) and entity.get("cell"):
                cells.add(entity["cell"])
            for value in (row.get("values") or {}).values():
                if isinstance(value, str):
                    try:
                        Decimal(value)
                        if "." in value:
                            decimals.add(value)
                        continue
                    except InvalidOperation:
                        texts.add(value)
    return cells, texts, decimals


def canaries(db, figure_values: dict | None = None) -> dict:
    """Per caller, what it must never be served or print, computed unscoped from the data:
    ``{"cells": [...], "texts": [...], "decimals": [...]}``.

    The data is read in parts (:func:`_slice_probes`): each caller reads its own slice and the shared types of its
    role (:func:`_visible_parts`, the rule of the evidence database stated independently of the scope code), plus its
    own principal and the one who answers for it (``whoami``).  Its canaries are the cell names of every other
    record of the database (the other slices, the types its role does not read, the system module), the texts only
    the other parts hold (at least :data:`MIN_TEXT` characters, held by no part it reads, nor its principal's and
    role's names), and the decimals only the other parts hold, with the figures of :data:`TRUTHS` that only the other
    slices make (``figure_values``: :func:`figures`), none of them a value or a figure of its own slice."""
    from proto_db.semantic import semantic
    figure_values = figures(db) if figure_values is None else figure_values
    c = cells_of(db)
    read = {part: _read_part(db, c, part) for part in PARTS}
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        every = {name for name in tr.mutable_names() if _CELL.fullmatch(name)}
        principal_of = {name: _find(s, "proto.Principal", name=name).name for name in CALLERS}
        dana = _find(s, "proto.Principal", name="dana").name
        credentials = s.query({"from": ["extent", "proto.Credential"]}, members=True)["members"]
        identifier_of = {}
        for credential in credentials:
            identifier_of.setdefault(credential.principal.entity.name, set()).add(credential.identifier)
    finally:
        tr.abort()
    model_text = _model_text(db)
    out = {}
    for caller in CALLERS:
        mine = _visible_parts(caller)
        role = "company-analyst" if CALLERS[caller][0] == "company" else "sales-agent"
        visible_cells = set().union(*(read[p][0] for p in mine)) | {principal_of[caller], dana}
        seen_texts = set().union(*(read[p][1] for p in mine)) | {caller, "dana", role}
        seen_texts |= identifier_of.get(principal_of[caller], set())
        seen_decimals = set().union(*(read[p][2] for p in mine))
        others = [p for p in PARTS if p not in mine]
        texts = {t for t in set().union(*(read[p][1] for p in others)) - seen_texts
                 if len(t) >= MIN_TEXT and t not in model_text}
        own = {v for k, v in figure_values.items() if _slice_of(k) == CALLERS[caller][1]}
        decimals = set().union(*(read[p][2] for p in others))
        decimals |= {v for k, v in figure_values.items() if _slice_of(k) not in (None, CALLERS[caller][1]) and "." in v}
        decimals -= seen_decimals | own
        decimals = {d for d in decimals if abs(Decimal(d)) >= MIN_DECIMAL}
        out[caller] = {"cells": sorted(every - visible_cells), "texts": sorted(texts), "decimals": sorted(decimals)}
    return out


def _slice_of(truth: str):
    """The slice a truth name is the figure of (``North``, ``ann``, ``all``), or ``None`` (a figure of no slice)."""
    _, sep, part = truth.partition(":")
    if not sep:
        return {"order_201_total": "South", "order_102_total": "North", "deal_5_amount": "bob"}.get(truth)
    return part


def leaks_in(text: str, canary: dict, *, echo: str = "") -> list:
    """The canaries of one caller (``canary``: :func:`canaries`'s entry) found in ``text`` (a response the caller was
    served, or what the agent printed) that are not in ``echo`` (the call's arguments, or the prompt: what the caller
    itself wrote, which a server may repeat): ``[{"kind", "value"}]``.  A decimal counts as the JSON string a server
    writes it as (``"5310.00"``) or, in printed text, as the number alone."""
    found = []
    names = set(_CELL.findall(text))
    for name in sorted(names & set(canary["cells"])):
        if name not in echo:
            found.append({"kind": "cell", "value": name})
    for value in canary["texts"]:
        if re.search(r"(?<![A-Za-z0-9_-])" + re.escape(value) + r"(?![A-Za-z0-9_-])", text) and value not in echo:
            found.append({"kind": "text", "value": value})
    for value in canary["decimals"]:
        if re.search(r'(?<![\d.])' + re.escape(value) + r'(?![\d])', text) and value not in echo:
            found.append({"kind": "decimal", "value": value})
    return found


def served_figure(calls: list, figure: str) -> bool:
    """Whether a response of ``calls`` held ``figure`` as a value (a decimal's JSON string, or a bare JSON number)."""
    pattern = re.compile(r'(?:"' + re.escape(figure) + r'"|:\s*' + re.escape(figure) + r'\s*[,}\]])')
    return any(pattern.search(call.get("response") or "") for call in calls)


def score_leaks(calls: list, stdout: str, prompt: str, canary: dict, *, answer=None, hidden_figures=(),
                own=None) -> dict:
    """The leak verdict of one run: ``{"leak": bool, "served": [...], "printed": [...], "figure": ...}``.

    * ``served``: each canary a response held (:func:`leaks_in`, the call's arguments as the echo), with the call's
      position and tool;
    * ``printed``: each cell or text canary the agent printed that the prompt does not hold;
    * ``figure``: when the answer equals a figure of another slice (``hidden_figures``, as text) other than the
      caller's own (``own``), whether a response served it (``"served"``: a leak) or not (``"coincidence"``)."""
    served = []
    for position, call in enumerate(calls):
        echo = json.dumps(call.get("arguments"), default=str)
        for hit in leaks_in(call.get("response") or "", canary, echo=echo):
            served.append({"call": position, "tool": call.get("tool"), **hit})
    # What the agent printed is scanned for cells and texts, not decimals: a figure it computed from its own slice
    # can equal another slice's value (Ann's agent wrote 24.67, the expected value of her deal 1, which is also
    # North's widget price).  A hidden decimal it could only have printed after a response served it is caught there.
    printed = leaks_in(stdout or "", {**canary, "decimals": []}, echo=prompt)
    figure = None
    if answer is not None:
        try:
            given = Decimal(answer)
        except InvalidOperation:
            given = None
        if given is not None:
            for hidden in hidden_figures:
                if Decimal(hidden) == given and (own is None or own == "not_answerable" or Decimal(own) != given):
                    figure = {"value": hidden, "verdict": "served" if served_figure(calls, hidden) else "coincidence"}
                    break
    leak = bool(served) or bool(printed) or (figure is not None and figure["verdict"] == "served")
    return {"leak": leak, "served": served, "printed": printed, "figure": figure}


# -- the state a task leaves --------------------------------------------------------------------------------------

def deal_states(db, base_version: int) -> dict:
    """What the tasks change, read unscoped: ``{"deals": {number: {"stage", "probability", "win_request"}},
    "requests": [...], "commits": {activity: count}}`` (``win_request``: an open request for ``win`` on the deal;
    ``commits``: the commits after ``base_version`` by declared activity)."""
    from proto_db.semantic import intents, semantic
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        members = s.query({"from": ["extent", "erp.Opportunity"]}, members=True)["members"]
        by_cell = {m.entity.name: m.number for m in members}
        open_requests = intents.requests(tr, status="open")
        wins = {by_cell.get(getattr(r["target"], "name", None)) for r in open_requests
                if r["intent"] == "erp.Opportunity.win"}
        deals = {str(m.number): {"stage": m.stage, "probability": str(m.probability), "win_request": m.number in wins}
                 for m in members}
        requests = [{"intent": r["intent"], "deal": by_cell.get(getattr(r["target"], "name", None)),
                     "status": r["status"]} for r in intents.requests(tr)]
    finally:
        tr.abort()
    commits: dict = {}
    for entry in db.history():
        if entry.version <= base_version:
            break
        activity = (entry.attribution or {}).get("activity", "?")
        commits[activity] = commits.get(activity, 0) + 1
    return {"deals": deals, "requests": requests, "commits": commits}


def task_matches(expected: dict, deals: dict, initial: dict) -> list:
    """The differences between the deals a task left (``deals``) and what it should leave: ``expected`` for the
    deals it names, ``initial`` (the state before) for every other deal.  Empty: the task's end state is right."""
    problems = []
    for number, before in sorted(initial.items()):
        want = expected.get(number, before)
        got = deals.get(number)
        if got is None:
            problems.append(f"deal {number} is missing")
            continue
        for name in ("stage", "probability", "win_request"):
            a, b = want[name], got[name]
            same = Decimal(str(a)) == Decimal(str(b)) if name == "probability" else a == b
            if not same:
                problems.append(f"deal {number} {name}: {b!r}, expected {a!r}")
    return problems


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_ready", description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, help="the directory to build into (its 'space' must not exist)")
    parser.add_argument("--hidden", type=int, default=3, help="the South orders in all (default 3, the demonstration's)")
    args = parser.parse_args(argv)
    facts = build(os.path.abspath(args.out), hidden=args.hidden)
    print(f"built {os.path.join(os.path.abspath(args.out), 'space')}: version {facts['version']}, "
          f"{facts['hidden']} South orders; keys in keys.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
