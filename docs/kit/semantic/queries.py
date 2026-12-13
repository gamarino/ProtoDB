"""The named query trees of the semantic-model kit (preflight F33).

One module defines every query tree the kit asks, so that the demo's step 5, the step-6 expected output
(``proto_db.agent.step6``, the protoBaseST handoff) and the ground truth of the agent experiment's questions
(``benchmarks/semantic/questions.json``: ``QUESTIONS``) ask the same thing.  A tree is the agent
interface's JSON form (spec section 11); the cells it starts from are arguments, because a cell name carries a
random identity.  Import this module as ``docs.kit.semantic.queries`` (preflight F41).
"""
from docs.kit.semantic import erp_experiment

#: Registry module name -> import path of its code (the runtime's ``modules_mapping``), the one canonical path
#: of the kit's modules (preflight F41).
MAPPING = {"acme_sales": "docs.kit.semantic.acme_sales", "acme_delivery": "docs.kit.semantic.acme_delivery"}

#: The demo's database name.
DATABASE = "acme"

COMPANY, WIDGET_NAME = "acme.core.Company", "widget"

#: The demo's products, by name.
PRODUCT_NAMES = (WIDGET_NAME, "gadget", "gizmo")


def between(path: tuple, first: str, last: str) -> list:
    """The predicate ``first <= path <= last`` over ISO dates, as the typed constants of the JSON form."""
    return ["and", [">=", ["attr", *path], ["const", {"date": first}]],
            ["<=", ["attr", *path], ["const", {"date": last}]]]


#: June 2026 for an order line (its order's date).
JUNE = between(("order", "date"), "2026-06-01", "2026-06-30")


def product_named(company: str, name: str) -> dict:
    """The product called ``name`` among the products of ``company`` (a cell name)."""
    return {"from": ["via", ["cell", company], "products"], "where": ["==", ["attr", "name"], ["const", name]]}


def widget_of(company: str) -> dict:
    """The widget among the products of ``company`` (a cell name)."""
    return product_named(company, WIDGET_NAME)


def sold_in_june(widget: str) -> dict:
    """The widget's order lines of June 2026, with their quantities and agreed prices."""
    return {"from": ["via", ["cell", widget], "order_lines"], "where": JUNE, "select": ["quantity", "price"]}


def customer_limits(company: str) -> dict:
    """The customers of ``company`` with what they committed and their credit limit."""
    return {"from": ["via", ["cell", company], "customers"], "select": ["name", "committed", "credit_limit"]}


#: The queries of the step-6 expected output, by name: each maps the cells it needs to its tree.  The
#: starting cells are found through ``list_entities`` (``starting_cells``), never handed over.
STEP6 = {
    "widget": lambda cells: widget_of(cells["company"]),
    "sold_in_june": lambda cells: sold_in_june(cells["widget"]),
    "customer_limits": lambda cells: customer_limits(cells["company"]),
}


def company_cell(listing: dict) -> str:
    """The company's cell in a ``list_entities`` answer (the demo has one company)."""
    [company] = next(e for e in listing["entities"] if e["type_name"] == COMPANY)["cells"]
    return company


def widget_cell(found: dict) -> str:
    """The widget's cell in the answer to :func:`widget_of`."""
    return found["rows"][0]["entity"]["cell"]


# -- the agent experiment's ground truth (Task 12; preflight F19, F33) ------------------------------------------

def _orders(cells: dict, **parts) -> dict:
    return {"from": ["via", ["cell", cells["company"]], "orders"], **parts}


def _lines(cells: dict, product: str, **parts) -> dict:
    return {"from": ["via", ["cell", cells[product]], "order_lines"], **parts}


def _order_number(number: int) -> list:
    return ["==", ["attr", "number"], ["const", number]]


#: What a customer still has available: its credit limit less what it committed.
_LEFT = ["-", ["attr", "credit_limit"], ["attr", "committed"]]


#: The ground-truth queries of the experiment's questions, by name.  Each maps the starting cells (``company``
#: and one per product name, found through ``list_entities`` and :func:`product_named`) to its tree.  The
#: ground truth runs the tree in catalog mode.  Every question is one tree whose answer is its one row (an aggregate,
#: or one row of ``select``, or the first row of an ``order_by`` with ``limit`` 1): there is no client-side step.
QUESTIONS = {
    "widget_units_in_june": lambda cells: _lines(cells, "widget", where=JUNE, aggregate=["sum", ["attr", "quantity"]]),
    "customer_closest_to_limit": lambda cells: {
        "from": ["via", ["cell", cells["company"]], "customers"], "order_by": [[_LEFT, "asc"]], "limit": 1},
    "customer_largest_credit_left": lambda cells: {"from": ["via", ["cell", cells["company"]], "customers"],
                                                   "aggregate": ["max", _LEFT]},
    "order_count": lambda cells: _orders(cells, aggregate=["count"]),
    "orders_total": lambda cells: _orders(cells, aggregate=["sum", ["attr", "total"]]),
    "customer_count": lambda cells: {"from": ["via", ["cell", cells["company"]], "customers"],
                                     "aggregate": ["count"]},
    "credit_limits_total": lambda cells: {"from": ["via", ["cell", cells["company"]], "customers"],
                                          "aggregate": ["sum", ["attr", "credit_limit"]]},
    "widget_list_price": lambda cells: {**product_named(cells["company"], WIDGET_NAME), "select": ["list_price"]},
    "widget_highest_agreed_price": lambda cells: _lines(cells, "widget", aggregate=["max", ["attr", "price"]]),
    "gizmo_units": lambda cells: _lines(cells, "gizmo", aggregate=["sum", ["attr", "quantity"]]),
    "gadget_value_first_quarter": lambda cells: _lines(cells, "gadget",
                                                       where=between(("order", "date"), "2026-01-01", "2026-03-31"),
                                                       aggregate=["sum", ["attr", "amount"]]),
    "widget_value": lambda cells: _lines(cells, "widget", aggregate=["sum", ["attr", "amount"]]),
    "gizmo_line_count": lambda cells: _lines(cells, "gizmo", aggregate=["count"]),
    "orders_second_half_count": lambda cells: _orders(cells, where=between(("date",), "2026-07-01", "2026-12-31"),
                                                      aggregate=["count"]),
    "order_7_total": lambda cells: _orders(cells, where=_order_number(7), select=["total"]),
    "order_15_date": lambda cells: _orders(cells, where=_order_number(15), select=["date"]),
    "order_line_count": lambda cells: {"from": ["via", ["cell", cells["company"]], "orders", "lines"],
                                       "aggregate": ["count"]},
    "customers_over_half_their_limit": lambda cells: {
        "from": ["via", ["cell", cells["company"]], "customers"],
        "where": [">", ["*", ["attr", "committed"], ["const", 2]], ["attr", "credit_limit"]],
        "aggregate": ["count"]},
    "latest_order_date": lambda cells: _orders(cells, aggregate=["max", ["attr", "date"]]),
    "orders_total_second_half": lambda cells: _orders(cells, where=between(("date",), "2026-07-01", "2026-12-31"),
                                                      aggregate=["sum", ["attr", "total"]]),
}


# -- the ERP experiment's ground truth (Task 3, phase 0; one tree each since Task 6) -----------------

#: The ERP database's modules: the import paths of ``erp_model`` and ``erp_sales`` (``examples/tutorial``).
ERP_MAPPING = erp_experiment.MAPPING


def _from(cells: dict, cell: str, *roles: str, **parts) -> dict:
    """The tree from the members reached from the starting cell ``cell`` through ``roles``."""
    return {"from": ["via", ["cell", cells[cell]], *roles], **parts}


def _equals(path: tuple, value) -> list:
    return ["==", ["attr", *path], ["const", value]]


def _sum(name: str) -> list:
    return ["sum", ["attr", name]]


#: The definition of ``booked_sales`` the CFO's credit policy stated, before the sales director reverted it: an order
#: neither cancelled nor on hold for credit (``docs/kit/semantic/erp_experiment.py``, ``NOT_CANCELLED_NOR_ON_HOLD``).
_NOT_CANCELLED_NOR_ON_HOLD = ["and", ["!=", ["attr", "state"], ["const", "X"]], ["!=", ["attr", "state"], ["const", "H"]]]


def _booked(unit: str, **parts) -> dict:
    """The tree of the business unit ``unit``'s ``booked_sales`` (the defined concept), with ``parts`` (``as_of``)."""
    return {"from": ["extent", "erp.BusinessUnit"], "where": _equals(("name",), unit), "select": ["booked_sales"],
            **parts}


#: The ERP questions' ground-truth queries, by name (as :data:`QUESTIONS`, over the ERP's starting cells).
ERP_QUESTIONS = {
    "company_order_count": lambda cells: _from(cells, "company", "orders", aggregate=["count"]),
    "company_orders_on_hold": lambda cells: _from(cells, "company", "orders", where=_equals(("state",), "H"),
                                                  aggregate=["count"]),
    "retail_orders_closed": lambda cells: _from(cells, "retail", "orders", where=_equals(("state",), "C"),
                                                aggregate=["count"]),
    "wholesale_cancelled_total": lambda cells: _from(cells, "wholesale", "orders", where=_equals(("state",), "X"),
                                                     aggregate=_sum("total")),
    "widget_current_price": lambda cells: _from(cells, "widget", "price_items", select=["price"]),
    "order_gadget_agreed_price": lambda cells: _from(cells, "order", "lines",
                                                     where=_equals(("product", "name"), "gadget"),
                                                     select=["agreed_price"]),
    "widget_highest_agreed_price": lambda cells: _from(cells, "widget", "order_lines",
                                                       aggregate=["max", ["attr", "agreed_price"]]),
    "widget_agreed_value": lambda cells: _from(cells, "widget", "order_lines", aggregate=_sum("amount")),
    "retail_invoiced": lambda cells: _from(cells, "retail", "invoices", aggregate=_sum("amount")),
    "wholesale_sales": lambda cells: _booked("Wholesale"),
    "company_paid_eur": lambda cells: _from(cells, "company", "payments", where=_equals(("currency",), "EUR"),
                                            aggregate=_sum("amount")),
    "company_paid_usd": lambda cells: _from(cells, "company", "payments", where=_equals(("currency",), "USD"),
                                            aggregate=_sum("amount")),
    "order_package_weight": lambda cells: _from(cells, "order", "deliveries", "packages", aggregate=_sum("weight")),
    "company_units_ordered": lambda cells: _from(cells, "company", "orders", "lines", aggregate=_sum("quantity")),
    "contact_line_count": lambda cells: _from(cells, "order", "contact", "orders", "lines", aggregate=["count"]),
    "company_lines_on_hold": lambda cells: _from(cells, "company", "orders", "lines",
                                                 where=_equals(("order", "state"), "H"), aggregate=["count"]),
    "retail_invoice_count": lambda cells: _from(cells, "retail", "invoices", aggregate=["count"]),
    # The questions on evolution (h01-h05): booked sales now, under an earlier definition, and as reported then.
    "retail_booked_sales": lambda cells: _booked("Retail"),
    "wholesale_booked_sales_previous_definition": lambda cells: _from(
        cells, "wholesale", "orders", where=_NOT_CANCELLED_NOR_ON_HOLD, aggregate=_sum("total")),
    "wholesale_booked_sales_as_first_defined": lambda cells: _booked("Wholesale", as_of=cells["as_of_glossary"]),
    "wholesale_booked_sales_after_credit_policy": lambda cells: _booked("Wholesale",
                                                                        as_of=cells["as_of_credit_policy"]),
    "wholesale_orders_total_at_credit_policy": lambda cells: _from(cells, "wholesale", "orders", aggregate=_sum("total"),
                                                                  as_of=cells["as_of_credit_policy"]),
}
