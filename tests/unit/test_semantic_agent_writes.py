"""The agent's one write, verified queries and verbalization (phase 3; spec sections 4.8, 8.3, 8.4; Task 11; D81).

Catches: an agent interface that accepts, replaces or retracts (the only write is ``propose``); a proposal written
under an attribution the server did not set (an agent presenting itself as a person); a verified query run
without the screening of ``query``, or listed when it reads a personal or secret attribute; a verbalization that
is stored instead of derived (it must follow the catalog and the statements in force) or that names a type by
its identifier when a label exists.
"""
from __future__ import annotations

import asyncio

import pytest

from proto_db.agent import operations
from proto_db.agent.mcp_server import build_server
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic, verbalize
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import MEANING, accepted
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

AGENT = {"agent": "mcp-agent", "on_behalf_of": "operator", "activity": "propose"}
ORDER, CUSTOMER = "acme.sales.Order", "acme.sales.Customer"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database


@pytest.fixture
def cells(db):
    return {"company": _load(db)["company"].name}


def _count_orders(cells) -> dict:
    return {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}


def test_propose_writes_a_proposal_with_the_agents_attribution(db):
    sid = operations.propose(db, {"kind": "definition", "subject": CUSTOMER, "value": {"en": MEANING}},
                             attribution=AGENT)["id"]
    [st] = semantic(db.new_transaction()).statements(subject=CUSTOMER)
    assert st["id"] == sid and st["status"] == "proposed"
    assert db.history()[0].attribution == AGENT


def test_propose_carries_qualifiers_evidence_and_reason(db):
    sid = operations.propose(db, {"kind": "alt_label", "subject": ORDER, "value": {"en": "deal"},
                                  "qualifiers": {"region": "AR"}, "evidence": ["ticket 4"], "reason": "said so"},
                             attribution=AGENT)["id"]
    [st] = semantic(db.new_transaction()).statements(subject=ORDER)
    assert (st["id"], st["qualifiers"], st["evidence"], st["reason"]) == (sid, {"region": "AR"}, ["ticket 4"], "said so")


@pytest.mark.parametrize("statement", [
    {"kind": "definition", "subject": CUSTOMER},
    {"kind": "definition", "subject": CUSTOMER, "value": {"en": MEANING}, "status": "accepted"},
    {"kind": "definition", "subject": CUSTOMER, "value": {"en": MEANING}, "supersedes": "x"},
    "definition"])
def test_propose_refuses_what_is_not_a_proposal(db, statement):
    with pytest.raises(ProtoValidationError):
        operations.propose(db, statement, attribution=AGENT)
    assert semantic(db.new_transaction()).statements() == []


def test_an_agent_cannot_accept(db):
    assert {t.name for t in asyncio.run(build_server(db).list_tools())} == \
        {"list_entities", "describe", "check_answerable", "query", "propose", "verified_queries"}


def test_the_server_writes_its_own_attribution(db):
    server = build_server(db, agent_name="claude", on_behalf_of="ann")
    asyncio.run(server.call_tool("propose", {"statement": {"kind": "definition", "subject": CUSTOMER,
                                                           "value": {"en": MEANING}}}))
    assert db.history()[0].attribution == {"agent": "claude", "on_behalf_of": "ann", "activity": "propose"}
    [st] = semantic(db.new_transaction()).statements()
    with pytest.raises(ProtoValidationError):         # the agent's attribution never passes the default policy
        db.run(lambda tr: semantic(tr).accept(st["id"]), attribution={"agent": "claude", "on_behalf_of": "ann"})


def test_a_verified_query_is_reused_by_reference(db, cells):
    tree = _count_orders(cells)
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": tree})
    assert operations.query(db, {"verified": vid})["rows"] == [{"count": 4}]
    assert operations.verified_queries(db, ORDER) == [{"id": vid, "question": "How many orders?", "tree": tree}]
    assert semantic(db.new_transaction()).verified_queries(ORDER) == operations.verified_queries(db, ORDER)


def test_only_a_verified_query_in_force_is_listed_or_run(db, cells):
    value = {"question": "How many orders?", "tree": _count_orders(cells)}
    proposed = db.run(lambda tr: semantic(tr).propose("verified_query", ORDER, value), attribution=AGENT)
    assert operations.verified_queries(db, ORDER) == []
    for reference in (proposed, "stmt#" + "0" * 32):
        with pytest.raises(ProtoValidationError):
            operations.query(db, {"verified": reference})


def test_a_verified_query_runs_on_the_version_it_names(db, cells):
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count_orders(cells)})
    ref = operations.query(db, {"verified": vid})["version"]["ref"]
    assert operations.query(db, {"verified": vid, "as_of": ref})["version"]["ref"] == ref


def test_a_verified_query_that_reads_a_personal_attribute_is_neither_run_nor_listed(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "customers"],
            "where": ["==", ["attr", "name"], ["const", "Bob"]]}
    vid = accepted(db, "verified_query", CUSTOMER, {"question": "Who are the customers?", "tree": tree})
    with pytest.raises(ProtoValidationError, match="personal"):
        operations.query(db, {"verified": vid})
    assert operations.verified_queries(db, CUSTOMER) == []
    assert "Who are the customers?" not in str(operations.describe(db, CUSTOMER))


def test_describe_offers_the_verified_queries_of_the_type(db, cells):
    tree = _count_orders(cells)
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": tree})
    assert operations.describe(db, ORDER)["verified_queries"] == [
        {"id": vid, "question": "How many orders?", "tree": tree}]
    assert "verified_queries" not in operations.describe(db, CUSTOMER)


def test_verbalization_follows_the_catalog(db):
    assert "Each Order has exactly one customer: a Customer." in operations.describe(db, ORDER)["verbalization"]
    accepted(db, "pref_label", CUSTOMER, {"und": "Client"})
    assert "Each Order has exactly one customer: a Client." in operations.describe(db, ORDER)["verbalization"]


def test_a_rule_is_verbalized_with_its_level(db):
    assert any(s.startswith("Rule invariant_9d9f212a (structural): A customer cannot have open orders")
               for s in operations.describe(db, CUSTOMER)["verbalization"])


def test_a_many_role_and_a_relationship_role_are_verbalized(db):
    assert "Each Order has any number of lines: an OrderLine." in operations.describe(db, ORDER)["verbalization"]
    assert "Each OrderLine has exactly one order: an Order." in operations.describe(
        db, "acme.sales.OrderLine")["verbalization"]


def test_every_cardinality_has_its_quantity(db):
    model = semantic(db.new_transaction()).catalog()
    link = {"name": "link", "target": CUSTOMER}
    for cardinality, quantity in (("one", "exactly one"), ("0..1", "at most one"), ("many", "any number of"),
                                  ("1..*", "one or more")):
        model["entities"][ORDER]["attributes"] = [dict(link, cardinality=cardinality)]
        assert verbalize.verbalize(model, ORDER) == [f"Each Order has {quantity} link: a Customer."]
    with pytest.raises(ProtoValidationError):
        verbalize.verbalize(model, ORDER, language="xx")


def test_a_verified_query_selecting_a_personal_attribute_returns_no_value_for_it(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "customers"], "select": ["name", "credit_limit"]}
    vid = accepted(db, "verified_query", CUSTOMER, {"question": "Who owes what?", "tree": tree})
    rows = operations.query(db, {"verified": vid})["rows"]
    assert rows and all(set(row["values"]) == {"credit_limit"} for row in rows)
    assert "Bob" not in str(rows)


# -- the experiment's baseline is the 2026-11-18 interface (spec section 9) ------------------------------------------

def test_the_baseline_serves_exactly_the_four_original_tools_and_instructions(db):
    names = lambda server: {t.name for t in asyncio.run(server.list_tools())}
    baseline = build_server(db, baseline=True)
    assert names(baseline) == {"list_entities", "describe", "check_answerable", "query"}
    assert names(build_server(db, baseline=True, checked=True)) == {
        "list_entities", "describe", "check_answerable", "query", "check_query"}
    assert baseline.instructions.endswith("Agents never write.")
    assert {"propose", "verified_queries"} <= names(build_server(db))       # outside the harness they are served
    assert build_server(db).instructions.endswith("verified, which query runs by reference.")


def test_the_baseline_describe_keeps_the_old_shape(db, cells):
    tree = _count_orders(cells)
    accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": tree})
    accepted(db, "scope_note", ORDER, {"en": "a note"})
    old = operations.to_json(semantic(db.new_transaction()).describe(ORDER))
    for attribute in old["attributes"]:
        attribute.pop("value_type_enforced", None)     # every field states it since Task 22e; the baseline never
    baseline = operations.describe(db, ORDER, baseline=True)
    assert "How many orders?" not in str(baseline) and "verified_query" not in str(baseline)   # no unscreened tree
    assert baseline == {**old, "notes": {ORDER: {"scope_note": old["notes"][ORDER]["scope_note"]}}}
    assert set(old["notes"][ORDER]) == {"scope_note", "verified_query"}
    new = operations.describe(db, ORDER)
    assert {"verbalization", "verified_queries"} <= set(new) and not {"verbalization", "verified_queries"} & set(old)
    raw = asyncio.run(build_server(db, baseline=True).call_tool("describe", {"type_name": ORDER}))
    assert "verbalization" not in str(raw)


def test_the_article_follows_the_letter_with_the_regular_exceptions(db):
    model = semantic(db.new_transaction()).catalog()
    for target, article in (("User", "a"), ("Unit", "a"), ("Order", "an"), ("Item", "an"), ("Euro", "a"),
                            ("OneOff", "a"), ("Customer", "a")):
        model["entities"][ORDER]["attributes"] = [{"name": "link", "target": CUSTOMER, "cardinality": "one"}]
        model["entities"][CUSTOMER]["label"] = {"und": target}
        assert verbalize.verbalize(model, ORDER) == [f"Each Order has exactly one link: {article} {target}."]


def test_the_baseline_describe_hides_a_verified_query_that_reads_a_personal_attribute(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "customers"], "where": ["==", ["attr", "name"], ["const", "Bob"]]}
    accepted(db, "verified_query", CUSTOMER, {"question": "Who is Bob?", "tree": tree})
    assert "Bob" not in str(operations.describe(db, CUSTOMER, baseline=True))
    assert "notes" not in operations.describe(db, CUSTOMER, baseline=True)
