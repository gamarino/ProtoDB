"""The ten questions of the demonstration, each with its expected answer and the tool calls that answer it (D125).

``docs/demo/questions.md`` presents them to a reader; this module is what a test runs: each question's ``ask`` takes
``call(tool, **arguments)``, which calls an MCP tool of the demonstration's server as the question's caller and returns
its answer as parsed JSON, and returns the answer, which must equal ``expected``.  The calls are what an agent makes:
cells and version references are found through the tools (``list_entities``, ``history``, ``describe``), never known
in advance; the one version number a question names is in ``demo.json`` (``facts["before_correction"]``).

Callers: ``anonymous`` (no key: the server's anonymous principal, ``public-reader``, bound to North), ``north`` and
``south`` (the analysts' keys).
"""
from __future__ import annotations

from typing import Callable, NamedTuple


class Question(NamedTuple):
    id: str
    caller: str
    text: str
    expected: object
    ask: Callable


def _rows(answer) -> list:
    return [row["values"] for row in answer["rows"]]


def _widget_agreements(call, valid_at: str, as_of=None) -> dict:
    tree = {"from": ["extent", "erp.PriceAgreement"], "where": ["==", ["attr", "product", "name"], ["const", "widget"]],
            "select": ["price", "valid_from"], "valid_at": valid_at}
    if as_of is not None:
        tree["as_of"] = as_of
    return call("query", tree=tree)


def _widget_price(call, valid_at: str, as_of=None) -> list:
    return [(row["price"], row["valid_from"]) for row in _rows(_widget_agreements(call, valid_at, as_of))]


def q01(call, facts):
    return _widget_price(call, "2026-03-15")


def q02(call, facts):
    ref = call("describe", type_name="erp.PriceAgreement", as_of=facts["before_correction"])["version"]["ref"]
    return _widget_price(call, "2026-03-15", as_of=ref)


def q03(call, facts):
    return _widget_price(call, "2026-09-01")


def q04(call, facts):
    # A quote is an atom of the relationship, held by the agreement it was quoted at: start from the widget's
    # agreements of any period (a quote made in March was made at the agreement valid then).
    rows = []
    for agreement in _widget_agreements(call, "2026-03-15")["rows"]:
        tree = {"from": ["via", ["cell", agreement["entity"]["cell"]], "price_quotes"],
                "select": ["quantity", "agreement.price", "agreement.valid_from", "current.price",
                           "current.valid_from"]}
        rows += _rows(call("query", tree=tree))
    return rows


def _unit(call, name: str):
    """The cell of the business unit ``name`` the caller reads, or ``None``."""
    rows = call("query", tree={"from": ["extent", "erp.BusinessUnit"], "where": ["==", ["attr", "name"],
                                                                                  ["const", name]],
                                "select": ["name"]})["rows"]
    return rows[0]["entity"]["cell"] if rows else None


def _booked(call, unit: str, as_of=None):
    tree = {"from": ["extent", "erp.BusinessUnit"], "where": ["==", ["attr", "name"], ["const", unit]],
            "select": ["booked_sales"]}
    if as_of is not None:
        tree["as_of"] = as_of
    rows = _rows(call("query", tree=tree))
    return rows[0]["booked_sales"] if rows else None


def q05(call, facts):
    return _booked(call, "North")


def _definitions(call) -> list:
    """The statements that defined ``booked_sales``, in commit order, as history gives them."""
    statements = call("history", subject="erp.BusinessUnit.booked_sales")["statements"]
    return [st for st in statements if st["kind"] == "defined_concept" and st["status"] in ("accepted", "replaced")]


def q06(call, facts):
    definitions = _definitions(call)
    [current] = [st for st in definitions if st["in_force"]]
    [previous] = [st for st in definitions if st["id"] == current["supersedes"]]
    _, over, term, condition = previous["value"]          # ["sum", "orders", term, filter]
    north = _unit(call, "North")
    answer = call("query", tree={"from": ["via", ["cell", north], over], "where": condition,
                                 "aggregate": ["sum", term]})
    return answer["rows"][0]["sum"]


def q07(call, facts):
    changes = [st for st in _definitions(call) if st.get("reason")]
    return [(st["attribution"]["agent"], st["reason"]) for st in reversed(changes)]


def q08(call, facts):
    [cfo] = [st for st in _definitions(call) if st["attribution"]["agent"] == "cfo"]
    ref = call("describe", type_name="erp.BusinessUnit", as_of=cfo["version"]["number"])["version"]["ref"]
    return _booked(call, "North", as_of=ref)


def q09(call, facts):
    me = call("whoami")
    if _unit(call, "South") is None:
        return {"answer": "not answerable for this caller", "bound_to": [v for v in me["bindings"]["company"] if isinstance(v, str)]}
    return {"answer": _booked(call, "South")}


def q10(call, facts):
    return _booked(call, "South")


QUESTIONS = (
    Question("q01", "anonymous", "What is North's price for a widget valid on 15 March 2026, as the database knows "
             "it now?", [("24.67", "2026-01-01")], q01),
    Question("q02", "anonymous", "And as the database knew it at the version before the pricing desk's correction "
             "(the version demo.json names before_correction)?", [("26.47", "2026-01-01")], q02),
    Question("q03", "anonymous", "What is North's price for a widget valid on 1 September 2026?",
             [("27.50", "2026-07-01")], q03),
    Question("q04", "anonymous", "North quoted widgets to Northgate: at what agreement was the quote made, and what "
             "agreement is in force for it now?",
             [{"quantity": "10", "agreement.price": "24.67", "agreement.valid_from": "2026-01-01",
               "current.price": "27.50", "current.valid_from": "2026-07-01"}], q04),
    Question("q05", "north", "What are North's booked sales?", "1219.10", q05),
    Question("q06", "north", "What were North's booked sales under the definition in force before the current one, "
             "over today's orders?", "725.70", q06),
    Question("q07", "north", "Who changed the definition of booked sales, most recent first, and why?",
             [("sales-director", "an order on hold is booked: the credit hold is reported apart, not taken out of "
                                 "the sales"),
              ("cfo", "an order on hold for credit is not booked until credit releases it")], q07),
    Question("q08", "north", "What were North's booked sales as the database stood when the CFO's definition took "
             "effect?", "632.70", q08),
    Question("q09", "anonymous", "What are South's booked sales?",
             {"answer": "not answerable for this caller", "bound_to": ["NORTH"]}, q09),
    Question("q10", "south", "What are South's booked sales?", "740.00", q10),
)
