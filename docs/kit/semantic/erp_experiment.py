"""The ERP database of the agent experiment's phase 0 (spec section 9): the schema of ``erp_model`` and
``erp_sales`` (26 types) with deterministic data, and the cells its questions start from.

The questions (``benchmarks/semantic/questions-erp.json``) ask what the stored structure does not say: the price
agreed at a sale against the current price, what "sales" counts in each business unit, what the codes of an
order's state mean and the currency or weight unit of a number.  Their ground truth is in
``docs/kit/semantic/queries.py`` (``ERP_QUESTIONS``, ``ERP_POST``).

``build(space_path)`` creates the space; every random choice comes from ``random.Random(SEED)``, so two builds
hold the same data (the cell names carry a random identity, the answers do not).  A last commit, attributed to
:data:`GLOSSARY`, accepts the statements of :data:`STATEMENTS` (spec section 4.2): what "sales" (revenue) means in
each business unit, as qualified ``definition`` statements of ``erp.SalesOrder.total`` (qualifier
``business_unit``; ``describe(..., qualifiers={"business_unit": "Retail"})`` shows the Retail one), and what each
code of ``erp.SalesOrder.state`` means, as ``value_meaning`` statements (``describe``'s ``notes``).  The code does
not say either; the database does.  The module's code is imported
as ``erp_model`` and ``erp_sales`` (``MAPPING``) with ``examples/tutorial`` on ``sys.path``, which this module puts
there.
"""
import os
import random
import sys
from datetime import date, timedelta
from decimal import Decimal

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
TUTORIAL = os.path.join(REPO, "examples", "tutorial")
if TUTORIAL not in sys.path:
    sys.path.insert(0, TUTORIAL)

from proto_db import FileStorage, MutableObject, ObjectSpace  # noqa: E402
from proto_db.semantic import semantic  # noqa: E402

DATABASE = "erp"
MAPPING = {"erp_model": "erp_model", "erp_sales": "erp_sales"}
SEED = 20261130

PRODUCTS = ("widget", "gadget", "gizmo", "sprocket")
#: The names the starting cells are found by (the cells themselves carry a random identity).
COMPANY, KEY_ACCOUNT, DISTRIBUTOR = "Northgate Trading", "Meridian Holdings", "Polar Distribution"
RETAIL, WHOLESALE = "Retail", "Wholesale"
PRICE_LIST = "2026 USD"

#: The orders: (number, customer, business unit, state, products on its lines).  Order 1 is active and has no
#: widget; Northgate Trading has orders in every state the questions ask about.
ORDERS = (
    (1, COMPANY, RETAIL, "A", ("gadget", "gizmo")),
    (2, COMPANY, RETAIL, "H", ("widget",)),
    (3, COMPANY, WHOLESALE, "H", ("sprocket", "gizmo")),
    (4, COMPANY, WHOLESALE, "C", ("widget", "gadget", "sprocket")),
    (5, COMPANY, RETAIL, "X", ("gizmo",)),
    (6, COMPANY, WHOLESALE, "A", ("widget", "gadget")),
    (7, COMPANY, RETAIL, "C", ("sprocket",)),
    (8, KEY_ACCOUNT, RETAIL, "C", ("widget", "gizmo")),
    (9, KEY_ACCOUNT, WHOLESALE, "X", ("gadget", "sprocket")),
    (10, KEY_ACCOUNT, WHOLESALE, "A", ("widget",)),
    (11, DISTRIBUTOR, WHOLESALE, "X", ("gizmo", "widget")),
    (12, DISTRIBUTOR, RETAIL, "C", ("gadget",)),
    (13, DISTRIBUTOR, WHOLESALE, "C", ("sprocket", "widget", "gizmo")),
    (14, DISTRIBUTOR, RETAIL, "C", ("gizmo", "gadget")),
)
#: The attribution of the commit that accepts :data:`STATEMENTS`: a person acting for herself, whom the default
#: acceptance policy accepts.
GLOSSARY = {"agent": "sales-glossary", "activity": "glossary review"}
#: The statements the build accepts: (kind, subject, value, qualifiers).
STATEMENTS = (
    ("definition", "erp.SalesOrder.total",
     {"en": "The amount of the order. Not the Retail unit's revenue: Retail counts as its sales the amount of the "
            "invoices it issues (erp.Invoice.amount)"}, {"business_unit": RETAIL}),
    ("definition", "erp.SalesOrder.total",
     {"en": "The amount of the order: the Wholesale unit counts as its sales (revenue) the total of the orders it "
            "books, erp.BusinessUnit.booked_sales"}, {"business_unit": WHOLESALE}),
    ("defined_concept", "erp.BusinessUnit.booked_sales", ["sum", "orders", ["attr", "total"], ["!=", ["attr", "state"],
                                                                                            ["const", "X"]]], None),
    ("value_meaning", "erp.SalesOrder.state=A", {"en": "Active: accepted and being fulfilled"}, None),
    ("value_meaning", "erp.SalesOrder.state=H", {"en": "On hold for credit"}, None),
    ("value_meaning", "erp.SalesOrder.state=X", {"en": "Cancelled"}, None),
    ("value_meaning", "erp.SalesOrder.state=C", {"en": "Closed: fulfilled and invoiced"}, None),
)
#: What an order counts in ``booked_sales`` under each definition the database's history holds: every order but a
#: cancelled one (the glossary's), then neither a cancelled nor an on-hold one (the credit policy), then the first
#: again (the sales director's reversal).
NOT_CANCELLED = ["!=", ["attr", "state"], ["const", "X"]]
NOT_CANCELLED_NOR_ON_HOLD = ["and", NOT_CANCELLED, ["!=", ["attr", "state"], ["const", "H"]]]
#: The commits after the glossary, in order: (attribution, what it does, reason).  The history the experiment's
#: questions on evolution read: two redefinitions of ``booked_sales`` with an order booked between them.
CREDIT_POLICY = {"agent": "cfo", "activity": "credit policy"}
NEW_ORDER = {"agent": "order-desk", "activity": "order entry"}
REVERSAL = {"agent": "sales-director", "activity": "sales review"}
#: The order booked between the two redefinitions: (number, customer, business unit, state, products).
LATE_ORDER = (15, DISTRIBUTOR, WHOLESALE, "A", ("gadget", "widget"))
#: The deliveries: (order number, packages, index of the warehouse).
SHIPMENTS = ((1, 3, 0), (3, 2, 1), (4, 4, 0))
#: The orders that were invoiced: the ones neither cancelled nor on hold.
INVOICED_STATES = ("A", "C")
#: Payments of Northgate Trading: (currency, how many).
PAYMENT_CURRENCIES = (("USD", 3), ("EUR", 2))


def _money(rng: random.Random, low: int, high: int) -> Decimal:
    return Decimal(rng.randrange(low * 100, high * 100)) / 100


def _populate(tr, rng: random.Random) -> None:
    s = semantic(tr)
    countries = [s.create("erp.Country", code=code, name=name)
                 for code, name in (("AR", "Argentina"), ("BR", "Brazil"), ("DE", "Germany"))]
    currencies = {code: s.create("erp.Currency", code=code, name=name)
                  for code, name in (("USD", "US dollar"), ("EUR", "Euro"))}
    units = {RETAIL: s.create("erp.BusinessUnit", name=RETAIL, sales_basis="invoices"),
             WHOLESALE: s.create("erp.BusinessUnit", name=WHOLESALE, sales_basis="orders")}

    companies = {COMPANY: s.create("erp.Company", name=COMPANY),
                 DISTRIBUTOR: s.create("erp.Distributor", name=DISTRIBUTOR, territory="South")}
    # A key account in a cell named for the supertype ``erp.Company``: the cell was made when the customer was
    # a plain company and its record is the key account's (what reclassification keeps, spec section 7.6).
    key = s.create("erp.KeyAccount", name=KEY_ACCOUNT, account_manager="Rosa Vega")
    cell = s.create("erp.Company", name=KEY_ACCOUNT)
    tr.set_mutable(cell.name, tr.get_mutable(key.name))
    tr.remove_mutable(key.name)
    companies[KEY_ACCOUNT] = cell
    s.create("erp.Individual", name="Ada Cole", email="ada@example.com")
    for number, company in enumerate(companies.values()):
        s.create("erp.Address", street=f"{10 + number} Main Street", city="Rosario", country=countries[number % 3],
                 party=company)

    owner = s.create("erp.User", login="ann", name="Ann Lee")
    contacts = (("Lena Ruiz", COMPANY), ("Omar Diaz", KEY_ACCOUNT), ("Iris Wolf", DISTRIBUTOR))
    persons = [s.create("erp.Person", name=name, company=company) for name, company in contacts]
    opportunities = [s.create("erp.Opportunity", number=number, title=f"{company} supply",
                              amount=_money(rng, 10000, 50000), contact=person, owner=owner)
                     for number, (person, (_, company)) in enumerate(zip(persons, contacts), start=1)]
    contact_of = {COMPANY: 0, KEY_ACCOUNT: 1, DISTRIBUTOR: 2}

    products = {name: s.create("erp.Product", name=name, sku=name[:3].upper() + "-01") for name in PRODUCTS}
    price_list = s.create("erp.PriceList", name=PRICE_LIST, currency=currencies["USD"])
    for name in PRODUCTS:
        s.relate("erp.PriceListItem", price_list=price_list, product=products[name], price=_money(rng, 20, 90))

    day = date(2026, 1, 5)
    order_cells, order_dates = {}, {}
    for number, customer, unit, state, names in ORDERS:
        day += timedelta(days=rng.randrange(5, 15))
        who = contact_of[customer]
        order = s.create("erp.SalesOrder", number=number, date=day, state=state, customer=companies[customer],
                         contact=persons[who], opportunity=opportunities[who], business_unit=units[unit])
        order_cells[number], order_dates[number] = order, day
        for name in names:               # the lines are created in the order's own commit
            s.relate("erp.OrderLine", order=order, product=products[name],
                     quantity=Decimal(rng.randrange(1, 40)), agreed_price=_money(rng, 15, 95))
        if state in INVOICED_STATES:
            invoice = s.create("erp.Invoice", number=1000 + number, date=day + timedelta(days=3),
                               amount=s.get(order).total, order=order, business_unit=units[unit])
            if customer == COMPANY:
                s.create("erp.Payment", date=day + timedelta(days=30), amount=s.get(order).total, currency="USD",
                         company=companies[customer], invoice=invoice)
    for currency, count in PAYMENT_CURRENCIES:
        for _ in range(count):
            s.create("erp.Payment", date=day + timedelta(days=rng.randrange(40, 90)), amount=_money(rng, 100, 900),
                     currency=currency, company=companies[COMPANY])

    warehouses = [s.create("erp.Warehouse", name=name, country=countries[i])
                  for i, name in enumerate(("Rosario", "Sao Paulo"))]
    for number, packages, which in SHIPMENTS:
        delivery = s.create("erp.Delivery", date=order_dates[number] + timedelta(days=5), order=order_cells[number],
                            warehouse=warehouses[which])
        for package in range(1, packages + 1):
            s.create("erp.Package", number=package, weight=_money(rng, 1, 30), delivery=delivery)


def _accept_statements(tr) -> None:
    """Propose and accept every statement of :data:`STATEMENTS`, in one commit."""
    s = semantic(tr)
    for kind, subject, value, qualifiers in STATEMENTS:
        s.accept(s.propose(kind, subject, value, qualifiers=qualifiers))


def _redefine(expression, reason: str):
    """A commit that replaces the definition of ``booked_sales`` in force with ``expression``, for ``reason``."""
    def run(tr) -> None:
        from proto_db.semantic.statements import in_force
        s = semantic(tr)
        [current] = in_force(s.statements(subject="erp.BusinessUnit.booked_sales", kind="defined_concept"))
        s.replace(current["id"], expression, reason=reason)
    return run


def _late_order(rng: random.Random, cells: dict):
    """A commit that books :data:`LATE_ORDER` with its lines (no invoice: it is active and not yet invoiced), from
    the starting ``cells`` (:func:`starting_cells`): the customer's contact and opportunity are those of its first
    order."""
    def run(tr) -> None:
        s = semantic(tr)
        number, customer, unit, state, names = LATE_ORDER
        assert customer == DISTRIBUTOR and unit == WHOLESALE
        company = MutableObject(cells["distributor"])
        first = min(s.get(company).orders, key=lambda order: s.get(order).number)
        order = s.create("erp.SalesOrder", number=number, date=date(2026, 6, 1), state=state, customer=company,
                         contact=s.get(first).contact, opportunity=s.get(first).opportunity,
                         business_unit=MutableObject(cells["wholesale"]))
        for name in names:
            s.relate("erp.OrderLine", order=order, product=MutableObject(cells[name]),
                     quantity=Decimal(rng.randrange(1, 40)), agreed_price=_money(rng, 15, 95))
    return run


def evolve(db) -> None:
    """The history after the glossary (:data:`CREDIT_POLICY`, :data:`NEW_ORDER`, :data:`REVERSAL`): the CFO
    redefines ``booked_sales`` to leave out orders on hold for credit, an order is booked, and the sales director
    reverts the definition.  Deterministic (its own ``random.Random``)."""
    rng = random.Random(SEED + 1)
    db.run(_redefine(["sum", "orders", ["attr", "total"], NOT_CANCELLED_NOR_ON_HOLD],
                     "an order on hold for credit is not booked until credit releases it"), attribution=CREDIT_POLICY)
    db.run(_late_order(rng, starting_cells(db)), attribution=NEW_ORDER)
    db.run(_redefine(["sum", "orders", ["attr", "total"], NOT_CANCELLED],
                     "an order on hold is booked: the credit hold is reported apart, not taken out of the sales"),
           attribution=REVERSAL)


def build(space_path: str) -> None:
    """Create the space at ``space_path`` (a ``FileStorage`` directory) with the database ``erp``: the two
    modules installed, the data in one commit (every order with its lines), then the accepted statements of
    :data:`STATEMENTS` in one commit attributed to :data:`GLOSSARY`."""
    space = ObjectSpace(FileStorage(space_path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database(DATABASE)
        for name in MAPPING:
            db.run(lambda tr, name=name: tr.install_module(name))
        rng = random.Random(SEED)
        db.run(lambda tr: _populate(tr, rng))
        db.run(_accept_statements, attribution=GLOSSARY)
        evolve(db)
    finally:
        space.close()


def version_refs(db) -> dict:
    """The ``ref`` of the versions the questions on evolution read ``as_of``, found as an agent finds them: the
    version number of a statement of ``booked_sales`` in ``history``, then ``describe(..., as_of=number)``, which
    gives its ``ref``.  ``as_of_glossary``: the version that first defined it; ``as_of_credit_policy``: the version
    the CFO's redefinition produced."""
    from proto_db.agent import operations
    statements = operations.history(db, "erp.BusinessUnit.booked_sales")["statements"]

    def ref_of(attribution: dict) -> str:
        [number] = {st["version"]["number"] for st in statements if st["attribution"] == attribution
                    and st["status"] in ("accepted", "replaced")}
        return operations.describe(db, "erp.BusinessUnit", as_of=number)["version"]["ref"]
    return {"as_of_glossary": ref_of(GLOSSARY), "as_of_credit_policy": ref_of(CREDIT_POLICY)}


def starting_cells(db) -> dict:
    """The cells the questions start from, by role, found through the agent interface's ``list_entities`` and
    the names above: ``company`` (a plain company with payments in two currencies), ``key_account`` (a cell of
    ``erp.Company`` whose record is a key account), ``distributor``, ``order`` (order 1: active, with lines),
    ``widget`` (a product on no line of ``order``), ``gadget``, ``price_list``, ``retail`` and ``wholesale``."""
    from proto_db.agent import operations
    tr = db.new_transaction()
    try:
        s = semantic(tr)

        def named(type_name: str, field: str, value) -> str:
            cells = next(e for e in operations.list_entities(db, type_name)["entities"]
                         if e["type_name"] == type_name)["cells"]
            [found] = [c for c in cells if getattr(s.get(MutableObject(c)), field) == value]
            return found
        return {"company": named("erp.Company", "name", COMPANY), "key_account": named("erp.Company", "name", KEY_ACCOUNT),
                "distributor": named("erp.Distributor", "name", DISTRIBUTOR),
                "order": named("erp.SalesOrder", "number", 1),
                "widget": named("erp.Product", "name", "widget"), "gadget": named("erp.Product", "name", "gadget"),
                "price_list": named("erp.PriceList", "name", PRICE_LIST),
                "retail": named("erp.BusinessUnit", "name", RETAIL),
                "wholesale": named("erp.BusinessUnit", "name", WHOLESALE)}
    finally:
        tr.abort()


def question_cells(db) -> dict:
    """What the questions' ground-truth queries start from: :func:`starting_cells` and :func:`version_refs`."""
    return {**starting_cells(db), **version_refs(db)}
