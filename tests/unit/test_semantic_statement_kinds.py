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
    assert "scope_note" not in d.get("notes", {}).get(ORDER, {})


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


# -- fix round 1 ------------------------------------------------------------------------------------------------

def test_equal_maps_in_another_key_order_are_the_same_value(db):
    accepted(db, "definition", CUSTOMER, {"en": "x", "fr": "y"})
    accepted(db, "definition", CUSTOMER, {"fr": "y", "en": "x"})
    d = described(db, CUSTOMER)
    assert "conflicts" not in d and d["meaning"] == "x"


def test_equal_maps_stored_and_pending_are_the_same_value(db):
    accepted(db, "definition", CUSTOMER, {"en": "x", "fr": "y"})
    tr = db.new_transaction(attribution={"agent": "ann"})
    s = semantic(tr)
    s.accept(s.propose("definition", CUSTOMER, {"fr": "y", "en": "x"}))
    d = s.describe(CUSTOMER)
    tr.abort()
    assert "conflicts" not in d and d["meaning"] == "x"


def test_a_true_and_a_one_are_different_values():
    assert not statements.same_value(["const", True], ["const", 1])
    assert statements.same_value(["const", Decimal("1")], ("const", 1))


def test_a_type_without_notes_is_described_without_the_key(db):
    assert "notes" not in described(db, CUSTOMER) and "notes" not in operations.describe(db, CUSTOMER)


def test_conflicting_defined_concepts_leave_the_attribute_absent(db):
    accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 40]])
    d = described(db, ORDER)
    assert all(a["name"] != "big" for a in d["attributes"])
    assert [c["subject"] for c in d["conflicts"]] == ["acme.sales.Order.big"]


def test_a_defined_concept_reads_no_cell(db, cells):
    with pytest.raises(ProtoValidationError, match="cell"):
        proposing(db, "defined_concept", "acme.sales.Order.big", ["via", ["cell", cells["company"]], "orders"])


def test_a_parent_pref_label_does_not_overwrite_a_subtype_code_label():
    import copy as _copy
    from proto_db.registry import Registry
    from proto_db.semantic.compose import compose
    from tests.unit.semantic_modules import MAPPING
    model = _copy.deepcopy(compose(Registry.build(("base", "acme_sales", "acme_rush"), mapping=MAPPING)))
    rush = "acme.sales.RushOrder"
    # A module that redefines the label of the inherited ``number`` on the subtype (in the code layer).
    model["modules"]["zz_labels"] = {"name": "zz_labels", "version": "1", "extensions": [
        {"module": "zz_labels", "extends": rush, "elements": [{"name": "number", "label": {"und": "Rush number"}}]}]}
    next(e for e in model["entities"][rush]["attributes"] if e["name"] == "number")["label"] = {"und": "Rush number"}
    item = {"id": "stmt#" + "a" * 32, "kind": "pref_label", "subject": ORDER + ".number",
            "value": {"und": "Order no."}, "status": "accepted", "transaction": 1, "sequence": 0}
    composed = statements.compose_statements(model, [item])["entities"]
    assert next(e for e in composed[rush]["attributes"] if e["name"] == "number")["label"] == {"und": "Rush number"}
    assert next(e for e in composed[ORDER]["attributes"] if e["name"] == "number")["label"] == {"und": "Order no."}


# -- Task 22d: statements describing a defined concept are about the element -----------------------------------

BIG = ORDER + ".big"


def _big(db) -> dict:
    return element(described(db, ORDER), "big")


def test_a_described_defined_concept_is_replaced_and_its_description_stays(db, cells):
    sid = accepted(db, "defined_concept", BIG, [">", ["attr", "total"], ["const", 50]])
    accepted(db, "definition", BIG, {"en": "A large order"})
    accepted(db, "alt_label", BIG, {"en": "large"})
    before = db.history()[0]
    rid = db.run(lambda tr: semantic(tr).replace(sid, [">", ["attr", "total"], ["const", 40]], reason="lower"),
                 attribution={"agent": "ann"})
    big = _big(db)
    assert big["expression"]["ast"] == [">", ["attr", "total"], ["const", 40]]
    assert big["meaning"] == "A large order" and big["synonyms"] == ["large"]
    assert big["provenance"][0] == rid
    rows = semantic(db.new_transaction()).query({"from": ["via", ["cell", cells["company"]], "orders"],
                                                 "where": ["attr", "big"], "select": ["number"]})["rows"]
    assert sorted(r["number"] for r in rows) == [1, 2, 3]
    old = element(semantic(db.snapshot_at(before)).describe(ORDER), "big")    # the past keeps the old definition
    assert old["expression"]["ast"] == [">", ["attr", "total"], ["const", 50]] and old["meaning"] == "A large order"


def test_a_described_defined_concept_is_replaced_twice_and_retracting_the_last_restores_the_first(db):
    sid = accepted(db, "defined_concept", BIG, [">", ["attr", "total"], ["const", 50]])
    accepted(db, "definition", BIG, {"en": "A large order"})
    two = db.run(lambda tr: semantic(tr).replace(sid, [">", ["attr", "total"], ["const", 40]], reason="lower"),
                 attribution={"agent": "ann"})
    three = db.run(lambda tr: semantic(tr).replace(two, [">", ["attr", "total"], ["const", 30]], reason="lower"),
                   attribution={"agent": "ann"})
    assert _big(db)["expression"]["ast"][2] == ["const", 30] and _big(db)["meaning"] == "A large order"
    db.run(lambda tr: semantic(tr).retract(three, reason="too low"), attribution={"agent": "ann"})
    assert _big(db)["expression"]["ast"][2] == ["const", 40] and _big(db)["meaning"] == "A large order"


def test_a_described_defined_concept_is_retracted_only_with_what_describes_it(db):
    sid = accepted(db, "defined_concept", BIG, [">", ["attr", "total"], ["const", 50]])
    did = accepted(db, "definition", BIG, {"en": "A large order"})
    with pytest.raises(ProtoValidationError, match="describe"):
        db.run(lambda tr: semantic(tr).retract(sid, reason="unused"), attribution={"agent": "ann"})

    def both(tr):
        semantic(tr).retract(did, reason="unused")
        semantic(tr).retract(sid, reason="unused")
    db.run(both, attribution={"agent": "ann"})
    assert all(a["name"] != "big" for a in described(db, ORDER)["attributes"])


def test_a_replaced_defined_concept_keeps_its_place_among_the_attributes(db):
    sid = accepted(db, "defined_concept", BIG, [">", ["attr", "total"], ["const", 50]])
    accepted(db, "defined_concept", ORDER + ".small", ["<", ["attr", "total"], ["const", 30]])
    db.run(lambda tr: semantic(tr).replace(sid, [">", ["attr", "total"], ["const", 40]], reason="lower"),
           attribution={"agent": "ann"})
    names = [a["name"] for a in described(db, ORDER)["attributes"]]
    assert names.index("big") < names.index("small")


# -- a defined concept takes no qualifiers (Task 22m, D101) -------------------------------------------------

BIG_TREE = [">", ["attr", "total"], ["const", 50]]


def test_a_qualified_defined_concept_is_refused_with_the_reason_and_the_alternative(db):
    """Queries read the model without qualifiers, so no query would compute it: refused at write, the message in
    plain words (why, and what to state instead), no decision code."""
    with pytest.raises(ProtoValidationError) as refused:
        proposing(db, "defined_concept", ORDER + ".big", BIG_TREE, qualifiers={"region": "AR"})
    text = str(refused.value)
    assert "queries read the model without qualifiers" in text and "no query would ever compute" in text
    assert "one concept per case" in text and "definition or a scope note" in text
    assert "D101" not in text
    assert semantic(db.new_transaction()).statements(kind="defined_concept") == []


def test_a_definition_of_a_defined_concept_still_takes_qualifiers(db):
    """What a concept means may be scoped; how it is computed may not."""
    accepted(db, "defined_concept", ORDER + ".big", BIG_TREE)
    accepted(db, "definition", ORDER + ".big", {"en": "Big for the Argentine unit"}, qualifiers={"region": "AR"})
    assert element(described(db, ORDER, qualifiers={"region": "AR"}), "big")["meaning"] == "Big for the Argentine unit"
    assert "not_computed" not in element(described(db, ORDER, qualifiers={"region": "AR"}), "big")


@pytest.fixture
def stored_qualified(db, cells, monkeypatch):
    """A qualified defined concept ``Order.big`` stored as a catalog written before the refusal holds it: the write
    check is bypassed for its qualifiers only, then restored.  Return ``(proposal id, accepted id)``."""
    original = statements.check_statement
    with monkeypatch.context() as patch:
        patch.setattr(statements, "check_statement", lambda model, item, **kw: original(
            model, {k: v for k, v in item.items() if k != "qualifiers"}, **kw))
        proposal = db.run(lambda tr: semantic(tr).propose("defined_concept", ORDER + ".big", BIG_TREE,
                                                          qualifiers={"region": "AR"}), attribution={"agent": "ann"})
        open_one = db.run(lambda tr: semantic(tr).propose("defined_concept", ORDER + ".huge", BIG_TREE,
                                                          qualifiers={"region": "AR"}), attribution={"agent": "ann"})
        sid = db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "ann"})
    return open_one, sid


def test_a_stored_qualified_defined_concept_keeps_reading_and_is_described_as_not_computed(db, cells, stored_qualified):
    s = semantic(db.new_transaction())
    assert [st["id"] for st in s.statements(kind="defined_concept", status="accepted")] == [stored_qualified[1]]
    assert all(e["name"] != "big" for e in s.describe(ORDER)["attributes"])
    shown = element(s.describe(ORDER, qualifiers={"region": "AR"}), "big")
    assert shown["expression"]["ast"] == BIG_TREE and "no query computes this definition" in shown["not_computed"]
    assert "not_computed" in element(operations.describe(db, ORDER, qualifiers={"region": "AR"}), "big")
    baseline = operations.describe(db, ORDER, qualifiers={"region": "AR"}, baseline=True)
    assert "not_computed" not in element(baseline, "big")              # the 2026-11-18 answer had no such field


def test_a_query_of_a_stored_qualified_defined_concept_is_refused_saying_why(db, cells, stored_qualified):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "where": ["attr", "big"], "select": ["number"]}
    for run in (lambda: semantic(db.new_transaction()).query(tree), lambda: operations.query(db, tree)):
        with pytest.raises(ProtoValidationError, match="declares no attribute or role 'big'") as refused:
            run()
        assert "defined only by the defined concept 'acme.sales.Order.big' stated under qualifiers" in str(refused.value)
        assert "queries read the model without qualifiers" in str(refused.value)


def test_a_stored_qualified_defined_concept_is_retracted_but_never_accepted_or_replaced(db, stored_qualified):
    open_one, sid = stored_qualified
    with pytest.raises(ProtoValidationError, match="takes no qualifiers"):
        db.run(lambda tr: semantic(tr).accept(open_one), attribution={"agent": "ann"})
    with pytest.raises(ProtoValidationError, match="takes no qualifiers"):
        db.run(lambda tr: semantic(tr).replace(sid, [">", ["attr", "total"], ["const", 40]], reason="lower"),
               attribution={"agent": "ann"})
    db.run(lambda tr: semantic(tr).withdraw(open_one, reason="cannot be computed"), attribution={"agent": "ann"})
    db.run(lambda tr: semantic(tr).retract(sid, reason="cannot be computed"), attribution={"agent": "ann"})
    assert all(e["name"] != "big" for e in described(db, ORDER, qualifiers={"region": "AR"})["attributes"])
    accepted(db, "defined_concept", ORDER + ".big", BIG_TREE)
    assert "not_computed" not in element(described(db, ORDER, qualifiers={"region": "AR"}), "big")


def test_the_explanation_names_only_the_type_that_holds_the_qualified_concept(db, cells, stored_qualified):
    """Round 1 (I2): the qualified ``Order.big`` says nothing about a ``Customer`` query of ``big``, which is
    refused as any undeclared name; the explanation names the concept's full subject."""
    with pytest.raises(ProtoValidationError) as refused:
        semantic(db.new_transaction()).query({"from": ["extent", CUSTOMER], "where": ["attr", "big"]})
    assert "declares no attribute or role 'big'" in str(refused.value) and "qualifiers" not in str(refused.value)
    with pytest.raises(ProtoValidationError, match=r"the defined concept 'acme\.sales\.Order\.big' stated under"):
        semantic(db.new_transaction()).query({"from": ["extent", ORDER], "where": ["attr", "big"]})


def test_the_explanation_never_joins_a_refusal_of_another_kind(db, monkeypatch):
    """Round 1 (I2): a qualified ``Customer.total`` stored, a query comparing ``Order.total`` (an ordinary attribute)
    with a date is refused for its kinds only."""
    import datetime
    original = statements.check_statement
    with monkeypatch.context() as patch:
        patch.setattr(statements, "check_statement", lambda model, item, **kw: original(
            model, {k: v for k, v in item.items() if k != "qualifiers"}, **kw))
        proposal = db.run(lambda tr: semantic(tr).propose("defined_concept", CUSTOMER + ".total", ["const", 1],
                                                          qualifiers={"region": "AR"}), attribution={"agent": "ann"})
        db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "ann"})
    tree = {"from": ["extent", ORDER], "where": ["==", ["attr", "total"], ["const", datetime.date(2026, 1, 1)]]}
    with pytest.raises(ProtoValidationError) as refused:
        semantic(db.new_transaction()).query(tree)
    assert "qualifiers" not in str(refused.value)


def test_diagnose_and_describe_explain_a_stored_qualified_concept(db, cells, stored_qualified):
    """Rounds 1 and 2: a program's ``diagnose`` answers a tree that reads it with a ``not_computed`` error finding
    (it never raises for a problem in the tree), the agent's checked query stops on it as on any error, and a plain
    query refuses; ``describe`` in its scope marks it ``not_computed``; a tree that does not read it is diagnosed as
    before."""
    from proto_db.semantic.diagnostics import diagnose
    s = semantic(db.new_transaction())
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "where": ["attr", "big"], "aggregate": ["count"]}
    [finding] = diagnose(s, tree)
    assert (finding["code"], finding["severity"], finding["path"], finding["element"]) == \
        ("not_computed", "error", "/where/1", ORDER + ".big")
    assert "no query computes" in finding["repair"] and finding["catalog"] == {}
    checked = operations.query(db, tree, checked=True)
    assert checked["ok"] is False and [d["code"] for d in checked["diagnostics"]] == ["not_computed"]
    assert operations.check_query(db, tree)["ok"] is False
    with pytest.raises(ProtoValidationError, match="no query computes") as refused:
        s.query(tree)
    assert str(refused.value).endswith("qualifiers).")             # a refusal ends with a period (Task 22m minor)
    assert diagnose(s, {**tree, "where": [">", ["attr", "total"], ["const", 50]]}) == []
    assert diagnose(s, {"from": ["extent", CUSTOMER], "where": ["attr", "big"]}) == []     # another type
    not_computed = element(s.describe(ORDER, qualifiers={"region": "AR"}), "big")["not_computed"]
    assert "no query computes" in not_computed and not_computed.endswith(".")
