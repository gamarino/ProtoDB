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
        {"list_entities", "describe", "check_answerable", "query", "propose", "impact", "verified_queries",
         "history"}


def test_a_read_only_server_offers_no_write(db):
    """A read-only server (the experiment's evolving arm, D107) offers every read of the current interface and no
    propose, and its instructions say that it cannot write."""
    server = build_server(db, read_only=True)
    assert {t.name for t in asyncio.run(server.list_tools())} == \
        {"list_entities", "describe", "check_answerable", "query", "verified_queries", "history"}
    assert "propose states" not in server.instructions and "read-only" in server.instructions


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
    assert {"propose", "verified_queries", "history"} <= names(build_server(db))   # outside the harness they are served
    assert "verified, which query runs by reference." in build_server(db).instructions


def test_the_baseline_describe_keeps_the_old_shape(db, cells):
    tree = _count_orders(cells)
    accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": tree})
    accepted(db, "scope_note", ORDER, {"en": "a note"})
    old = operations.to_json(semantic(db.new_transaction()).describe(ORDER))
    for attribute in old["attributes"]:
        attribute.pop("value_type_enforced", None)     # every field states it since Task 22e; the baseline never
        attribute.pop("values_enforced", None)         # every field with values states it since Task 22h; nor this
    old["constraints"] = [c for c in old.get("constraints", ()) if c.get("kind") != "required"]   # a required
    if not old["constraints"]:                         # field's rule is listed since Task 22i; the baseline never
        del old["constraints"]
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


# -- verified queries take parameters (Task 22f, ruling 4) -----------------------------------------------------------
# A verified query declares named parameters, each with a value kind; its tree reads one as ["param", name]; a
# reference binds them ({"verified": id, "parameters": {name: value}}), each value judged by accepts_value (an int
# widens into a decimal), and a missing or an extra one is refused.  The bound tree is screened as any other.

def _orders_since(cells) -> dict:
    return {"question": "How many orders since a date, of at least an amount?",
            "parameters": {"since": "date", "least": "decimal"},
            "tree": {"from": ["via", ["cell", cells["company"]], "orders"],
                     "where": ["and", [">=", ["attr", "date"], ["param", "since"]],
                               [">=", ["attr", "total"], ["param", "least"]]],
                     "aggregate": ["count"]}}


def _constant(cells, since, least) -> dict:
    return {"from": ["via", ["cell", cells["company"]], "orders"],
            "where": ["and", [">=", ["attr", "date"], ["const", since]], [">=", ["attr", "total"], ["const", least]]],
            "aggregate": ["count"]}


def test_a_verified_query_binds_its_parameters(db, cells):
    from datetime import date
    from decimal import Decimal
    vid = accepted(db, "verified_query", ORDER, _orders_since(cells))
    for since, least in ((date(2026, 6, 1), Decimal("40")), (date(2026, 6, 15), 0), (date(2026, 1, 1), 1000)):
        bound = operations.query(db, {"verified": vid, "parameters": {"since": since, "least": least}})
        assert bound["rows"] == operations.query(db, _constant(cells, since, Decimal(least)))["rows"]
    assert operations.query(db, {"verified": vid, "parameters": {"since": date(2026, 6, 1),
                                                                 "least": Decimal("46")}})["rows"] == [{"count": 1}]


def test_a_reference_must_bind_every_parameter_and_no_other(db, cells):
    from datetime import date
    vid = accepted(db, "verified_query", ORDER, _orders_since(cells))
    count = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count_orders(cells)})
    for reference, message in (
            ({"verified": vid}, r"needs the parameters \['least', 'since'\]"),
            ({"verified": vid, "parameters": {"since": date(2026, 6, 1)}}, r"needs the parameters \['least'\]"),
            ({"verified": vid, "parameters": {"since": date(2026, 6, 1), "least": 1, "extra": 2}},
             r"declares no parameters? \['extra'\]"),
            ({"verified": count, "parameters": {"least": 1}}, r"declares no parameters? \['least'\]"),
            ({"verified": vid, "parameters": [1, 2]}, "a map of parameter names to values")):
        for operation in (operations.query, operations.check_query):
            with pytest.raises(ProtoValidationError, match=message):
                operation(db, reference)


def test_a_parameter_value_is_judged_by_its_declared_kind_and_never_quoted(db, cells):
    from datetime import date
    vid = accepted(db, "verified_query", ORDER, _orders_since(cells))
    for least in ("40", 40.5, True, None):
        with pytest.raises(ProtoValidationError, match="'least' takes a value of the kind 'decimal'") as refused:
            operations.query(db, {"verified": vid, "parameters": {"since": date(2026, 6, 1), "least": least}})
        assert repr(least) not in str(refused.value).replace("'decimal'", "").replace("'least'", "")
    with pytest.raises(ProtoValidationError, match="'since' takes a value of the kind 'date'"):
        operations.query(db, {"verified": vid, "parameters": {"since": "2026-06-01", "least": 1}})


def test_check_query_diagnoses_a_bound_verified_query(db, cells):
    from datetime import date
    vid = accepted(db, "verified_query", ORDER, _orders_since(cells))
    answer = operations.check_query(db, {"verified": vid, "parameters": {"since": date(2026, 6, 1), "least": 1}})
    assert answer["ok"] is True


@pytest.mark.parametrize("value, message", [
    ({"question": "q", "parameters": {"since": "date"}, "tree": {"from": ["root", "x"]}},
     "declares the parameter 'since', which its tree never reads"),
    ({"question": "q", "tree": {"from": ["root", "x"], "where": ["==", ["attr", "a"], ["param", "p"]]}},
     "reads the parameter 'p', which it does not declare"),
    ({"question": "q", "parameters": {"p": "money"}, "tree": {"from": ["root", "x"],
                                                              "where": ["==", ["attr", "a"], ["param", "p"]]}},
     "the kind of the parameter 'p' is one of"),
    ({"question": "q", "parameters": [["p", "int"]], "tree": {"from": ["root", "x"]}},
     "the parameters of a 'verified_query' statement are a map"),
    ({"question": "q", "parameters": {"": "int"}, "tree": {"from": ["root", "x"]}},
     "the parameters of a 'verified_query' statement are a map"),
    ({"question": "q", "parameters": {"c": "str"}, "tree": {"from": ["via", ["cell", ["param", "c"]], "orders"]}},
     "the tree of a 'verified_query' statement is a query"),
])
def test_a_parameter_declaration_is_checked_when_proposed(db, value, message):
    with pytest.raises(ProtoValidationError, match=message):
        db.run(lambda tr: semantic(tr).propose("verified_query", ORDER, value), attribution=AGENT)


def test_a_parameter_is_valid_only_in_a_verified_query(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "where": ["==", ["attr", "state"], ["param", "s"]],
            "aggregate": ["count"]}
    for run in (lambda: operations.query(db, tree), lambda: semantic(db.new_transaction()).query(tree)):
        with pytest.raises(ProtoValidationError, match="'param'"):
            run()


def test_verified_queries_lists_the_parameters(db, cells):
    value = _orders_since(cells)
    vid = accepted(db, "verified_query", ORDER, value)
    listed = {**value, "id": vid}
    assert operations.verified_queries(db, ORDER) == [listed]
    assert semantic(db.new_transaction()).verified_query(vid) == {**listed, "subject": ORDER}
    assert operations.describe(db, ORDER)["verified_queries"] == [listed]


def test_a_parameterised_query_that_reads_a_personal_attribute_is_neither_run_nor_listed(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "customers"],
            "where": ["==", ["attr", "name"], ["param", "who"]]}
    vid = accepted(db, "verified_query", CUSTOMER, {"question": "Is this a customer?", "parameters": {"who": "str"},
                                                     "tree": tree})
    with pytest.raises(ProtoValidationError, match="personal"):
        operations.query(db, {"verified": vid, "parameters": {"who": "Bob"}})
    assert operations.verified_queries(db, CUSTOMER) == []


def test_the_mcp_query_tool_binds_parameters_from_json(db, cells):
    import json
    vid = accepted(db, "verified_query", ORDER, _orders_since(cells))
    server = build_server(db)
    result = asyncio.run(server.call_tool("query", {"tree": {"verified": vid, "parameters": {
        "since": {"date": "2026-06-01"}, "least": 40}}}))
    text = result[0][0].text if isinstance(result, tuple) else result[0].text
    assert json.loads(text)["rows"] == [{"count": 3}]
    listed = asyncio.run(server.call_tool("verified_queries", {"type_name": ORDER}))
    text = listed[0][0].text if isinstance(listed, tuple) else listed[0].text
    assert json.loads(text)[0]["parameters"] == {"since": "date", "least": "decimal"}
    tools = {t.name: t.description for t in asyncio.run(server.list_tools())}
    assert "\"parameters\"" in tools["verified_queries"]


# -- Task 22h: what a refusal and the instructions say ------------------------------------------------------------------

@pytest.mark.parametrize("extra, named", [({"attribution": {"agent": "me"}}, "'attribution'"),
                                          ({"status": "accepted"}, "'status'"),
                                          ({"supersedes": "x", "colour": "red"}, "'colour', 'supersedes'")])
def test_a_propose_refusal_names_the_unexpected_fields(db, extra, named):
    """Task 22h, ruling 2: the refusal names the fields a proposal does not take, not a status it never had."""
    with pytest.raises(ProtoValidationError) as caught:
        operations.propose(db, {"kind": "alt_label", "subject": ORDER, "value": {"en": "deal"}, **extra},
                           attribution=AGENT)
    assert named in str(caught.value) and "states no status" not in str(caught.value)


def test_a_propose_refusal_names_the_missing_fields(db):
    with pytest.raises(ProtoValidationError, match=r"lacks \['value'\]"):
        operations.propose(db, {"kind": "alt_label", "subject": ORDER}, attribution=AGENT)
    with pytest.raises(ProtoValidationError, match="is a map"):
        operations.propose(db, "alt_label", attribution=AGENT)


def test_the_instructions_follow_the_answer_policy_and_the_baseline_texts_are_unchanged(db):
    """Task 22h, ruling 5: an unmatched word is settled from what the model states or not answered; the baseline's
    texts stay byte for byte those the experiment measured."""
    import hashlib
    from proto_db.agent import mcp_server
    instructions = build_server(db).instructions
    assert "cannot be answered from this database" not in instructions
    assert "a value an attribute declares" in instructions and "do not answer that part" in instructions
    digest = lambda text: hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert digest(build_server(db, baseline=True).instructions) == \
        "b5af2caad6f4f0dff4dc82fbef305dd3b7c92b983869f3c296af33d5d1b6a615"
    assert digest(mcp_server._BASELINE_QUERY_HELP) == "2c973e7473a7c8d74ce8facde98bb85cc0772fdfab762dc9665e406816adbcf3"
    tools = {t.name: t.description for t in asyncio.run(build_server(db, baseline=True, checked=True).list_tools())}
    assert digest(tools["check_query"]) == "e5a307041c3de28eb929ef977efddf18821c368b59c9c71d109cedd1674988d3"
    assert digest(tools["query"]) == digest(mcp_server._BASELINE_QUERY_HELP)
    served = {t.name: t.description for t in asyncio.run(build_server(db, checked=True).list_tools())}
    assert "wrong_kind" in served["check_query"] and "wrong_kind" not in tools["check_query"]
