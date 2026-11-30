"""The statement kinds of spec section 4.2, qualifiers and conflicts (4.6), defined concepts and coverage (phase 3;
decision D74).

Catches: a hidden label that reaches ``describe`` (it matches terms, it is never shown); ``check_answerable`` that
does not name what a matched element must not be confused with; an alternative label that does not become a
synonym; a qualified statement that leaks into the unqualified view; two equally specific statements of different
scopes that disagree resolved by commit order instead of reported; a ``value_meaning`` of a value the enumeration
does not declare; a defined concept that cannot be queried (its expression is never evaluated) or that takes a
declared name; a malformed ``mapping``; coverage that counts the source of an entity's first version instead of
the version that last changed it.
"""
from __future__ import annotations

import json
from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic, statements
from proto_db.values import MutableObject
from tests.support.semantic_statements import accepted
from tests.unit.test_agent_operations import _load, db, space   # noqa: F401  (the fixtures and the data)
from tests.unit.test_semantic_compose import element as _element

pytestmark = [pytest.mark.timeout(120)]

ORDER, CUSTOMER = "acme.sales.Order", "acme.sales.Customer"


@pytest.fixture
def cells(db):
    """The names of the cells of ``_load``'s data: orders 1 (45), 2 (45), 3 (70) and 4 (25)."""
    world = _load(db)
    return {"company": world["company"].name, "bob": world["bob"].name, "orders": [o.name for o in world["orders"]]}


def element(entity: dict, name: str) -> dict:
    return _element(entity, name)


def load_with(db, *, attribution):
    return _load(db, attribution=attribution)


def described(db, type_name: str, **kwargs) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).describe(type_name, **kwargs)
    finally:
        tr.abort()


def proposing(db, kind, subject, value, **kwargs):
    return db.run(lambda tr: semantic(tr).propose(kind, subject, value, **kwargs))


# -- the brief's cases ------------------------------------------------------------------------------------

def test_a_hidden_label_matches_but_is_never_shown(db):
    accepted(db, "hidden_label", "acme.sales.Customer", {"en": "client"})
    assert operations.check_answerable(db, ["client"])["answerable"] is True
    assert "client" not in json.dumps(operations.describe(db, "acme.sales.Customer"))


def test_check_answerable_names_what_not_to_confuse_with(db):
    accepted(db, "not_to_confuse_with", "acme.sales.Order.total", "acme.sales.OrderLine.amount")
    assert operations.check_answerable(db, ["total"])["not_to_confuse_with"] == \
        {"acme.sales.Order.total": ["acme.sales.OrderLine.amount"]}


def test_alt_labels_become_synonyms(db):
    accepted(db, "alt_label", "acme.sales.Order", {"en": "sales order"})
    assert semantic(db.new_transaction()).describe("acme.sales.Order")["synonyms"] == ["purchase order", "sales order"]


def test_a_qualified_definition_shows_only_with_its_qualifiers(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "Collected amount"}, qualifiers={"unit": "collections"})
    s = semantic(db.new_transaction())
    assert element(s.describe("acme.sales.Order"), "total").get("meaning") is None
    assert element(s.describe("acme.sales.Order", qualifiers={"unit": "collections"}), "total")["meaning"] == \
        "Collected amount"


def test_equal_specificity_disagreement_is_reported_never_resolved(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "A"}, qualifiers={"unit": "u1"})
    accepted(db, "definition", "acme.sales.Order.total", {"en": "B"}, qualifiers={"country": "AR"})
    d = semantic(db.new_transaction()).describe("acme.sales.Order", qualifiers={"unit": "u1", "country": "AR"})
    assert [c["kind"] for c in d["conflicts"]] == ["definition"] and element(d, "total").get("meaning") is None


def test_a_value_meaning_is_a_note_of_the_value(db):
    accepted(db, "value_meaning", "acme.sales.Order.state=confirmed", {"en": "Accepted by the customer"})
    assert semantic(db.new_transaction()).describe("acme.sales.Order")["notes"]["acme.sales.Order.state=confirmed"] == \
        {"value_meaning": {"en": "Accepted by the customer"}}


def test_a_value_meaning_of_an_undeclared_value_is_refused(db):
    with pytest.raises(ProtoValidationError, match="closed"):
        db.run(lambda tr: semantic(tr).propose("value_meaning", "acme.sales.Order.state=closed", {"en": "x"}))


def test_a_defined_concept_is_queryable(db, cells):
    accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    rows = semantic(db.new_transaction()).query({"from": ["via", ["cell", cells["company"]], "orders"],
                                                 "where": ["attr", "big"], "select": ["number"]})["rows"]
    assert rows == [{"number": 3}]


@pytest.mark.parametrize("value", [("same", "x"), ("exact",), "exact"])
def test_a_mapping_has_a_relation_and_a_term(db, value):
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).propose("mapping", "acme.sales.Customer", value))


def test_coverage_counts_values_and_their_sources(db):
    load_with(db, attribution={"agent": "import", "source": "crm"})
    accepted(db, "origin", "acme.sales.Customer.credit_limit", "imported")
    c = statements.coverage(db, "acme.sales.Customer")
    assert c["attributes"]["credit_limit"] == {"declared_origin": "imported", "with_value": 2, "sources": {"crm": 2}}


# -- further cases ------------------------------------------------------------------------------------------

def test_two_disagreeing_statements_of_one_scope_conflict_and_a_replacement_settles_it(db):
    one = accepted(db, "definition", "acme.sales.Order.total", {"en": "A"}, qualifiers={"unit": "u1"})
    two = accepted(db, "definition", "acme.sales.Order.total", {"en": "B"}, qualifiers={"unit": "u1"})
    d = described(db, ORDER, qualifiers={"unit": "u1"})
    assert d["conflicts"] == [{"subject": ORDER + ".total", "kind": "definition", "statements": [one, two]}]
    assert element(d, "total").get("meaning") is None
    db.run(lambda tr: semantic(tr).retract(one, reason="superseded by B"), attribution={"agent": "ann"})
    d = described(db, ORDER, qualifiers={"unit": "u1"})
    assert element(d, "total")["meaning"] == "B" and "conflicts" not in d


def test_two_disagreeing_unqualified_statements_conflict_in_the_stored_catalog(db):
    one = accepted(db, "definition", CUSTOMER, {"en": "first"})
    two = accepted(db, "definition", CUSTOMER, {"en": "second"})
    d = described(db, CUSTOMER)
    assert d["meaning"] == "A customer of the company"          # neither composes: the code's meaning stays
    assert d["conflicts"] == [{"subject": CUSTOMER, "kind": "definition", "statements": [one, two]}]
    db.run(lambda tr: semantic(tr).replace(two, {"en": "third"}, reason="settled"), attribution={"agent": "ann"})
    assert "conflicts" in described(db, CUSTOMER)                # "first" and "third" still disagree


def test_two_agreeing_statements_are_no_conflict(db):
    accepted(db, "definition", CUSTOMER, {"en": "same"})
    accepted(db, "definition", CUSTOMER, {"en": "same"})
    d = described(db, CUSTOMER)
    assert d["meaning"] == "same" and "conflicts" not in d


def test_the_more_specific_scope_composes_last(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "both"}, qualifiers={"unit": "u1", "country": "AR"})
    accepted(db, "definition", "acme.sales.Order.total", {"en": "unit"}, qualifiers={"unit": "u1"})
    assert element(described(db, ORDER, qualifiers={"unit": "u1", "country": "AR"}), "total")["meaning"] == "both"
    assert element(described(db, ORDER, qualifiers={"unit": "u1"}), "total")["meaning"] == "unit"


def test_a_more_specific_statement_settles_a_conflict_below_it(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "A"}, qualifiers={"unit": "u1"})
    accepted(db, "definition", "acme.sales.Order.total", {"en": "B"}, qualifiers={"country": "AR"})
    accepted(db, "definition", "acme.sales.Order.total", {"en": "C"}, qualifiers={"unit": "u1", "country": "AR"})
    d = described(db, ORDER, qualifiers={"unit": "u1", "country": "AR"})
    assert element(d, "total")["meaning"] == "C" and "conflicts" not in d


def test_the_conflict_names_both_statements(db):
    one = accepted(db, "scope_note", ORDER, {"en": "A"}, qualifiers={"unit": "u1"})
    two = accepted(db, "scope_note", ORDER, {"en": "B"}, qualifiers={"country": "AR"})
    d = described(db, ORDER, qualifiers={"unit": "u1", "country": "AR"})
    assert d["conflicts"] == [{"subject": ORDER, "kind": "scope_note", "statements": [one, two]}]
    assert "scope_note" not in d["notes"].get(ORDER, {})


def test_notes_hold_the_kinds_that_do_not_compose(db):
    accepted(db, "scope_note", ORDER, {"en": "Sales orders only"})
    accepted(db, "example", ORDER, {"en": "Order 3 of ACME"})
    accepted(db, "example", ORDER, {"en": "Order 4 of ACME"})
    accepted(db, "mapping", ORDER + ".total", ("close", "schema:totalPrice"))
    accepted(db, "origin", ORDER + ".date", "entered")
    notes = described(db, ORDER)["notes"]
    assert notes[ORDER] == {"scope_note": {"en": "Sales orders only"},
                            "example": [{"en": "Order 3 of ACME"}, {"en": "Order 4 of ACME"}]}
    assert notes[ORDER + ".total"] == {"mapping": [["close", "schema:totalPrice"]]}
    assert notes[ORDER + ".date"] == {"origin": "entered"}


def test_a_pref_label_composes_into_the_label(db):
    accepted(db, "pref_label", ORDER, {"en": "Sales order"})
    assert described(db, ORDER)["label"] == {"und": "Order", "en": "Sales order"}


def test_operations_describe_takes_qualifiers(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "Collected amount"}, qualifiers={"unit": "collections"})
    d = operations.describe(db, ORDER, qualifiers={"unit": "collections"})
    assert element(d, "total")["meaning"] == "Collected amount"
    assert element(operations.describe(db, ORDER), "total").get("meaning") is None


def test_check_answerable_has_no_not_to_confuse_with_when_none_applies(db):
    assert "not_to_confuse_with" not in operations.check_answerable(db, ["total"])


def test_a_defined_concept_is_read_on_a_version(db, cells):
    accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    s = semantic(db.new_transaction())
    assert [s.get(MutableObject(name)).big for name in cells["orders"]] == [False, False, True, False]
    with pytest.raises(ProtoValidationError, match="computed"):
        s.create(ORDER, number=9, big=True)


def test_a_defined_concept_that_reads_itself_is_refused_on_read(db, cells):
    accepted(db, "defined_concept", "acme.sales.Order.big", ["attr", "big"])
    with pytest.raises(ProtoValidationError, match="reads itself"):
        semantic(db.new_transaction()).get(MutableObject(cells["orders"][0])).big


@pytest.mark.parametrize("subject, value, match", [
    ("acme.sales.Order.total", [">", ["attr", "total"], ["const", 1]], "free"),
    ("acme.sales.Order", ["const", True], "Type.name"),
    ("acme.sales.Order.big", ["attr", "total", ["const", 1]], "attr"),
    ("acme.sales.Order.big", ["via", ["root", "orders"], "lines"], "root"),
])
def test_a_defined_concept_names_a_free_name_with_an_expression(db, subject, value, match):
    with pytest.raises(ProtoValidationError, match=match):
        proposing(db, "defined_concept", subject, value)


def test_a_defined_concept_can_be_replaced(db, cells):
    sid = accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    db.run(lambda tr: semantic(tr).replace(sid, [">", ["attr", "total"], ["const", 40]], reason="lower"),
           attribution={"agent": "ann"})
    rows = semantic(db.new_transaction()).query({"from": ["via", ["cell", cells["company"]], "orders"],
                                                 "where": ["attr", "big"], "select": ["number"]})["rows"]
    assert sorted(r["number"] for r in rows) == [1, 2, 3]


@pytest.mark.parametrize("kind, subject, value, match", [
    ("not_to_confuse_with", ORDER + ".total", "acme.sales.Nothing", "element"),
    ("origin", CUSTOMER + ".credit_limit", "guessed", "origin"),
    ("value_meaning", ORDER + ".state", {"en": "x"}, "Type.attr=value"),
    ("definition", ORDER + ".state=open", {"en": "x"}, "value_meaning"),
    ("verified_query", ORDER + ".total", {"question": "q", "tree": {"from": ["root", "orders"]}}, "subject"),
    ("verified_query", ORDER, {"question": "q", "tree": {"from": "orders"}}, "from"),
    ("verified_query", ORDER, {"question": "", "tree": {"from": ["root", "orders"]}}, "question"),
    ("verified_query", "no_such_module:best", {"question": "q", "tree": {"from": ["root", "orders"]}}, "module"),
    ("alt_label", ORDER + ".confirm", {"en": "x"}, "label"),
    ("scope_note", ORDER, "text", "value"),
])
def test_each_kind_checks_its_subject_and_value(db, kind, subject, value, match):
    with pytest.raises(ProtoValidationError, match=match):
        proposing(db, kind, subject, value)


def test_a_verified_query_of_a_module_is_a_note_nobody_composes(db):
    value = {"question": "How many orders?", "tree": {"from": ["root", "orders"], "aggregate": ["count"]}}
    accepted(db, "verified_query", "acme_sales:order_count", value)
    accepted(db, "verified_query", ORDER, value)
    assert described(db, ORDER)["notes"][ORDER] == {"verified_query": [value]}


def test_coverage_takes_the_source_of_the_version_that_last_changed_the_entity(db, cells):
    db.run(lambda tr: semantic(tr).update(MutableObject(cells["bob"]), credit_limit=Decimal("2000")),
           attribution={"agent": "ann"})
    c = statements.coverage(db, CUSTOMER)
    assert c["type_name"] == CUSTOMER and c["entities"] == 2
    assert c["attributes"]["credit_limit"] == {"declared_origin": None, "with_value": 2,
                                               "sources": {"ann": 1, None: 1}}


def test_a_defined_concept_is_retracted_and_its_attribute_leaves(db, cells):
    sid = accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    db.run(lambda tr: semantic(tr).retract(sid, reason="unused"), attribution={"agent": "ann"})
    assert all(a["name"] != "big" for a in described(db, ORDER)["attributes"])
