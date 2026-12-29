"""Diagnostics of a query tree against the catalog (spec section 8.2; D80).

Catches: a sum across currencies that is not reported (or one grouped by the currency that is); a constant
outside an enumeration that runs as an empty answer; a role followed from the wrong end, or through a ``many``
end, that reads as missing; a caveat that is not told; a diagnostic that blocks a query only in the mode that
asked for it (the catalog mode runs none).
"""
import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.diagnostics import DIAGNOSTIC_CODES, diagnose
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]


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
def caveat_db(space):
    database = space.new_database("caveats")
    for name in ("acme_sales", "acme_caveats"):
        database.run(lambda tr, name=name: tr.install_module(name))
    return database


@pytest.fixture
def cells(request):
    """The cell names of the entities of ``_load``, in the database of the test (``caveat_db`` when it asks for it)."""
    world = _load(request.getfixturevalue("caveat_db" if "caveat_db" in request.fixturenames else "db"))
    return {key: value.name for key, value in world.items() if isinstance(value, MutableObject)}


def test_the_codes_are_the_five_of_the_spec_wrong_kind_and_not_computed():
    """Spec section 8.2's five, ``wrong_kind`` (Task 22h, D93; the section as amended) and ``not_computed`` (Task 22m,
    D101)."""
    assert DIAGNOSTIC_CODES == ("mixed_units", "undeclared_value", "wrong_direction", "many_step", "caveat",
                                "wrong_kind", "not_computed")


def test_a_sum_across_currencies_is_mixed_units(erp_db, erp_cells):
    found = diagnose(semantic(erp_db.new_transaction()),
                     {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]]})
    assert [(d["code"], d["severity"], d["element"]) for d in found] == [("mixed_units", "error", "erp.Payment.amount")]
    assert found[0]["path"] == "/aggregate/1" and found[0]["catalog"]["unit"] == "currency:currency"
    assert diagnose(semantic(erp_db.new_transaction()),
                    {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]],
                     "group_by": [["attr", "currency"]]}) == []


def test_a_unit_that_reaches_an_entity_is_not_checked_where_a_group_reaches_more_than_one(db, cells):
    """The catalog does not state the unit of an entity (a company's currency): where the members of a group reach
    more than one such entity, the unit is not checked, and the answer says so (Task 22f, ruling 7: never silent),
    grouped or not; a group whose members reach one entity has one unit, which is a check."""
    order_lines = ["via", ["cell", cells["widget"]], "order_lines"]
    for tree in ({"from": order_lines, "aggregate": ["sum", ["attr", "amount"]]},
                 {"from": order_lines, "aggregate": ["sum", ["attr", "amount"]],
                  "group_by": [["attr", "order", "customer"]]}):
        [d] = diagnose(semantic(db.new_transaction()), tree)
        assert (d["code"], d["severity"], d["element"]) == ("mixed_units", "warning", "acme.sales.OrderLine.amount")
        assert d["repair"].startswith("unit not checked: ") and "depends on order" in d["repair"]
    by_order = {"from": order_lines, "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "order"]]}
    assert diagnose(semantic(db.new_transaction()), by_order) == []


def test_a_unit_whose_source_is_not_a_path_is_stated_as_not_checked(erp_db):
    """``erp.Opportunity.amount`` is in ``currency:company``, and ``company`` is no path of an opportunity: the
    catalog cannot say which currency each amount is in, so check_query states the unit as not checked instead of
    passing it in silence (Task 22f, ruling 7)."""
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
    answer = operations.check_query(erp_db, tree)
    [d] = [d for d in answer["diagnostics"] if d["code"] == "mixed_units"]
    assert answer["ok"] is True and d["severity"] == "warning" and d["element"] == "erp.Opportunity.amount"
    assert d["path"] == "/aggregate/1" and d["catalog"]["unit"] == "currency:company"
    assert d["repair"].startswith("unit not checked: ") and "'company'" in d["repair"]
    checked = operations.query(erp_db, tree, checked=True)
    assert "rows" in checked and any(d["code"] == "mixed_units" for d in checked["diagnostics"])


def test_a_count_reads_no_unit(erp_db):
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["count"]}
    assert operations.check_query(erp_db, tree)["diagnostics"] == []


def test_an_undeclared_enumeration_value(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["company"]], "orders"],
                                                    "where": ["==", ["attr", "state"], ["const", "closed"]]})
    assert d["code"] == "undeclared_value" and d["catalog"]["values"] == ["open", "confirmed", "cancelled"]
    assert d["path"] == "/where" and "open" in d["repair"]


def test_a_declared_value_and_an_in_list(db, cells):
    origin = ["via", ["cell", cells["company"]], "orders"]
    assert diagnose(semantic(db.new_transaction()),
                    {"from": origin, "where": ["==", ["attr", "state"], ["const", "open"]]}) == []
    [d] = diagnose(semantic(db.new_transaction()),
                   {"from": origin, "where": ["in", ["attr", "state"], ["const", ["open", "closed"]]]})
    assert d["code"] == "undeclared_value" and "'closed'" in d["repair"] and "'open' is" not in d["repair"]


def test_a_role_followed_in_the_wrong_direction(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["bob"]], "customer"]})
    assert d["code"] == "wrong_direction" and "orders" in d["repair"] and d["path"] == "/from/2"
    assert d["element"] == "acme.sales.Order.customer"


def test_an_attribute_path_in_the_wrong_direction(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["company"]], "customers"],
                                                    "where": ["==", ["attr", "customer", "number"], ["const", 1]]})
    assert (d["code"], d["path"]) == ("wrong_direction", "/where/1/1") and "orders" in d["repair"]


def test_a_path_across_a_many_end(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["company"]], "orders"],
                                                    "where": [">", ["attr", "lines", "quantity"], ["const", 1]]})
    assert d["code"] == "many_step" and d["element"] == "acme.sales.Order.lines"
    assert "via" in d["repair"] and d["catalog"]["cardinality"] == "many"


def test_a_caveat_warns_and_rows_still_come(caveat_db, cells):
    answer = operations.query(caveat_db, {"from": ["via", ["cell", cells["widget"]], "order_lines"],
                                          "aggregate": ["sum", ["attr", "amount"]]}, checked=True)
    assert answer["rows"] == [{"sum": "135"}]
    assert [d["code"] for d in answer["diagnostics"]] == ["caveat", "mixed_units"]   # the lines reach two orders
    assert answer["diagnostics"][0]["catalog"]["caveats"] == "Excludes taxes and discounts"
    assert answer["diagnostics"][1]["repair"].startswith("unit not checked: ")


def test_a_checked_query_answers_diagnostics_instead_of_rows(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["bob"]], "customer"]}, checked=True)
    assert answer["ok"] is False and "rows" not in answer and set(answer) == {"ok", "diagnostics", "version"}
    assert [d["code"] for d in answer["diagnostics"]] == ["wrong_direction"]


def test_catalog_mode_carries_the_check_every_query_runs_and_the_unit_findings(db, cells):
    """Catalog mode carries the static check of every query (Task 22k) and, since Task 22m (D102), the unit findings
    (``total`` is in ``currency:order``, and ``order`` is no path of an order, so its unit is not checked: a
    warning), never a refusal."""
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"],
                                   "where": ["==", ["attr", "state"], ["const", "closed"]],
                                   "aggregate": ["sum", ["attr", "total"]]})
    assert [(d["code"], d["severity"]) for d in answer["diagnostics"]] == [("undeclared_value", "warning"),
                                                                          ("mixed_units", "warning")]


def test_a_clean_checked_query_answers_as_before(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}
    checked, plain = operations.query(db, tree, checked=True), operations.query(db, tree)
    assert (checked.pop("trust"), plain.pop("trust")) == ({"basis": "checked"}, {"basis": "unchecked"})
    assert checked == plain


def test_check_query_answers_ok_or_the_diagnostics(db, cells):
    bad = {"from": ["via", ["cell", cells["bob"]], "customer"]}
    answer = operations.check_query(db, bad)
    assert answer["ok"] is False and [d["code"] for d in answer["diagnostics"]] == ["wrong_direction"]
    good = {"from": ["via", ["cell", cells["company"]], "orders"]}
    assert operations.check_query(db, good)["ok"] is True
    assert operations.check_query(db, bad, raw=True) == {"ok": True, "diagnostics": []}


# -- sensitivity and conflict surface (review of Task 7) -------------------------------------------------------

def _personal_oracle(cells, guess):
    """A grouped sum whose ``where`` compares a personal attribute (``Customer.name``) with ``guess``."""
    return {"from": ["via", ["cell", cells["widget"]], "order_lines"],
            "where": ["==", ["attr", "order", "customer", "name"], ["const", guess]],
            "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "order", "company"]]}


@pytest.mark.parametrize("operation", ["check_query", "query_checked"])
def test_a_personal_attribute_is_no_oracle_for_the_diagnostics(db, cells, operation):
    def ask(guess):
        tree = _personal_oracle(cells, guess)
        try:
            if operation == "check_query":
                return operations.check_query(db, tree)
            return operations.query(db, tree, checked=True)
        except ProtoValidationError as error:
            return str(error)
    present, absent = ask("Bob"), ask("Zed")
    assert isinstance(present, str) and "name" in present       # refused, as query refuses it
    assert present == absent                                    # and the guess cannot be told apart


def test_check_query_refuses_what_query_refuses(db, cells):
    absent_cell = {"from": ["via", ["cell", "acme.core.Company#absent"], "orders"]}
    with pytest.raises(ProtoValidationError):
        operations.query(db, absent_cell)
    with pytest.raises(ProtoValidationError):
        operations.check_query(db, absent_cell)
    with pytest.raises(ProtoValidationError):
        operations.check_query(db, {"from": ["via", ["cell", cells["company"]], "orders"], "of_type": "no.Such"})


def test_diagnose_records_no_reads_in_a_transaction(db, cells):
    tr = db.new_transaction()
    before = len(tr._read_log._preconditions)
    found = diagnose(semantic(tr), {"from": ["via", ["cell", cells["widget"]], "order_lines"],
                                    "aggregate": ["sum", ["attr", "amount"]],
                                    "group_by": [["attr", "order", "company"]]})
    assert [d["code"] for d in found] == ["mixed_units"]        # the probe did run
    assert len(tr._read_log._preconditions) == before
    tr.abort()


# -- a step of the 'from' path that the catalog does not declare (Task 22c) ------------------------------------------
# A step naming no relation used to read as an end with no members, so a count answered 0 with confidence while an
# undeclared attribute in a term was refused; the path is checked against the catalog as the terms are.

UNKNOWN_STEPS = [
    (["deals"], "the type 'acme.core.Company' declares no attribute or role 'deals'"),
    (["orders", "nope"], "the type 'acme.sales.Order' declares no attribute or role 'nope'"),
]


@pytest.mark.parametrize("steps, message", UNKNOWN_STEPS)
def test_the_session_query_refuses_an_undeclared_step(db, cells, steps, message):
    tree = {"from": ["via", ["cell", cells["company"]], *steps], "aggregate": ["count"]}
    with pytest.raises(ProtoValidationError, match=f"^the query's 'from': {message}$"):
        semantic(db.new_transaction()).query(tree)


@pytest.mark.parametrize("steps, message", UNKNOWN_STEPS)
def test_the_agent_query_refuses_an_undeclared_step(db, cells, steps, message):
    tree = {"from": ["via", ["cell", cells["company"]], *steps], "aggregate": ["count"]}
    with pytest.raises(ProtoValidationError, match=f"^the query's 'from': {message}$"):
        operations.query(db, tree)
    with pytest.raises(ProtoValidationError, match=f"^the query's 'from': {message}$"):
        operations.query(db, tree, checked=True)


@pytest.mark.parametrize("steps, message", UNKNOWN_STEPS)
def test_check_query_refuses_an_undeclared_step(db, cells, steps, message):
    tree = {"from": ["via", ["cell", cells["company"]], *steps], "aggregate": ["count"]}
    with pytest.raises(ProtoValidationError, match=f"^the query's 'from': {message}$"):
        operations.check_query(db, tree)


def test_check_query_refuses_an_undeclared_attribute_as_query_does(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "where": ["==", ["attr", "revenue"], ["const", 1]]}
    message = "^the query's 'where': the type 'acme.sales.Order' declares no attribute or role 'revenue'$"
    with pytest.raises(ProtoValidationError, match=message):
        operations.query(db, tree)
    with pytest.raises(ProtoValidationError, match=message):
        operations.check_query(db, tree)


def test_a_step_in_the_wrong_direction_is_refused_and_check_query_still_names_the_inverse(db, cells):
    tree = {"from": ["via", ["cell", cells["bob"]], "customer"]}
    with pytest.raises(ProtoValidationError, match="declares no attribute or role 'customer'"):
        operations.query(db, tree)
    answer = operations.check_query(db, tree)
    assert answer["ok"] is False and [d["code"] for d in answer["diagnostics"]] == ["wrong_direction"]
    assert "follow 'orders' instead" in answer["diagnostics"][0]["repair"]


@pytest.mark.parametrize("operation", ["query", "check_query"])
def test_a_withheld_step_is_still_refused_as_withheld_not_as_undeclared(db, cells, operation):
    """The screen for withheld attributes runs first: a step through a personal attribute is refused for what it is,
    whatever the catalog check would say, so the new refusal tells an agent nothing about what is withheld."""
    tree = {"from": ["via", ["cell", cells["bob"]], "name"], "aggregate": ["count"]}
    with pytest.raises(ProtoValidationError, match="reads the attribute 'name' of acme.sales.Customer, which is "
                                                   "personal") as refused:
        getattr(operations, operation)(db, tree)
    assert "declares no" not in str(refused.value)


def test_a_declared_path_still_answers(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}
    assert operations.check_query(db, tree)["ok"] is True
    assert operations.query(db, tree)["rows"] == semantic(db.new_transaction()).query(tree)["rows"]


# -- a step through a many end inside an 'attr' (Task 22f, ruling 1) -------------------------------------------------
# An 'attr' path through a many end names no single value: it used to be refused only by the diagnostic, while a query
# raised a confusing storage message, or answered [] silently over members whose end was empty.  It is now refused
# before anything is read, with the diagnostic's own text (one check).

MANY_STEP = "the query's 'where': acme.sales.Order.lines is a many end, so the path does not name one value: use a via"


def _many_step_tree(cells):
    return {"from": ["via", ["cell", cells["company"]], "orders"],
            "where": [">", ["attr", "lines", "quantity"], ["const", 1]]}


def test_the_session_query_refuses_a_step_through_a_many_end(db, cells):
    with pytest.raises(ProtoValidationError, match=f"^{MANY_STEP}"):
        semantic(db.new_transaction()).query(_many_step_tree(cells))


@pytest.mark.parametrize("checked", [False, True])
def test_the_agent_query_refuses_a_step_through_a_many_end(db, cells, checked):
    if checked:
        answer = operations.query(db, _many_step_tree(cells), checked=True)
        assert answer["ok"] is False and "rows" not in answer
        assert [d["code"] for d in answer["diagnostics"]] == ["many_step"]
        return
    with pytest.raises(ProtoValidationError, match=f"^{MANY_STEP}"):
        operations.query(db, _many_step_tree(cells))


def test_check_query_and_query_give_the_same_text_for_a_many_step(db, cells):
    with pytest.raises(ProtoValidationError) as refused:
        operations.query(db, _many_step_tree(cells))
    answer = operations.check_query(db, _many_step_tree(cells))
    [d] = answer["diagnostics"]
    assert answer["ok"] is False and d["code"] == "many_step"
    assert str(refused.value) == f"the query's 'where': {d['repair']}"


def test_a_many_step_over_entities_whose_end_is_empty_is_refused_not_an_empty_answer(erp_db):
    tree = {"from": ["extent", "erp.User"], "where": [">", ["attr", "opportunities", "amount"], ["const", 0]]}
    with pytest.raises(ProtoValidationError, match="erp.User.opportunities is a many end.*use a via over "
                                                   "'opportunities'"):
        semantic(erp_db.new_transaction()).query(tree)
    with pytest.raises(ProtoValidationError, match="erp.User.opportunities is a many end"):
        operations.query(erp_db, tree)
    select = {"from": ["extent", "erp.User"], "select": ["opportunities.amount"]}
    with pytest.raises(ProtoValidationError, match="erp.User.opportunities is a many end"):
        operations.query(erp_db, select)


def test_a_many_end_as_the_last_step_or_in_the_from_path_is_not_a_many_step(db, cells):
    assert semantic(db.new_transaction()).query(
        {"from": ["via", ["cell", cells["company"]], "orders", "lines"], "aggregate": ["count"]})["rows"]


# -- a value outside the declared values, for every query (Task 22k, ruling 3) ------------------------------------

def _orders_where(cells, value, op="=="):
    return {"from": ["via", ["cell", cells["company"]], "orders"], "where": [op, ["attr", "state"], ["const", value]],
            "aggregate": ["count"]}


def _erp_orders_where(value):
    return {"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "state"], ["const", value]],
            "aggregate": ["count"]}


def test_a_program_query_outside_described_values_answers_with_a_warning(db, cells):
    """acme.sales.Order.state is an unnamed Enum: its values are described, so a stored value may lie outside them."""
    answer = semantic(db.new_transaction()).query(_orders_where(cells, "closed"))
    assert answer["rows"] == [{"count": 0}]
    [d] = answer["diagnostics"]
    assert (d["code"], d["severity"], d["path"]) == ("undeclared_value", "warning", "/where")
    assert "'closed'" in d["repair"] and "not enforced" in d["repair"]


def test_a_program_query_outside_enforced_values_is_refused_before_reading(erp_db, monkeypatch):
    from proto_db.semantic import entities
    monkeypatch.setattr(entities.Operations, "query",
                        lambda *a, **k: pytest.fail("the query was run"))
    with pytest.raises(ProtoValidationError, match="erp.SalesOrder.state takes only") as refused:
        semantic(erp_db.new_transaction()).query(_erp_orders_where("Z"))
    assert "'Z'" in str(refused.value) and "enforced" in str(refused.value)


def test_a_declared_value_or_nil_raises_nothing(db, cells, erp_db):
    for value in ("open", None):
        assert "diagnostics" not in semantic(db.new_transaction()).query(_orders_where(cells, value))
        assert "diagnostics" not in semantic(erp_db.new_transaction()).query(_erp_orders_where("A" if value else None))
        assert diagnose(semantic(db.new_transaction()), _orders_where(cells, value)) == []


def test_the_agent_query_warns_or_refuses_as_a_program_does(db, cells, erp_db):
    plain = operations.query(db, _orders_where(cells, "closed"))
    assert plain["rows"] == [{"count": 0}] and [d["code"] for d in plain["diagnostics"]] == ["undeclared_value"]
    assert plain["diagnostics"][0]["severity"] == "warning" and plain["trust"] == {"basis": "unchecked"}
    checked = operations.query(db, _orders_where(cells, "closed"), checked=True)
    assert checked["rows"] == [{"count": 0}] and checked["trust"] == {"basis": "checked"}
    assert [d["severity"] for d in checked["diagnostics"]] == ["warning"]
    with pytest.raises(ProtoValidationError, match="erp.SalesOrder.state takes only"):
        operations.query(erp_db, _erp_orders_where("Z"))
    refused = operations.query(erp_db, _erp_orders_where("Z"), checked=True)
    assert refused["ok"] is False and [d["severity"] for d in refused["diagnostics"]] == ["error"]
    assert "diagnostics" not in operations.query(db, _orders_where(cells, "closed"), baseline=True)


def test_a_comparison_that_can_never_match_is_refused_with_its_code(erp_db):
    """The refusal names its code, the field and a hint that points at the declared values (D113)."""
    with pytest.raises(ProtoValidationError) as refused:
        operations.query(erp_db, _erp_orders_where("Z"))
    shape = operations.refusal(refused.value)
    assert shape["code"] == "query.undeclared_value" and shape["field"] == "state"
    assert "describe lists" in shape["hint"] and shape["retry"] == "after_change"


def test_check_query_says_the_same(db, cells, erp_db):
    described = operations.check_query(db, _orders_where(cells, "closed"))
    assert described["ok"] is True and [d["severity"] for d in described["diagnostics"]] == ["warning"]
    enforced = operations.check_query(erp_db, _erp_orders_where("Z"))
    assert enforced["ok"] is False and [d["code"] for d in enforced["diagnostics"]] == ["undeclared_value"]


# -- an enforced list refuses only a comparison that cannot hold (Task 22k, round 1, I1) ---------------------------

def _erp_where(where):
    return {"from": ["extent", "erp.SalesOrder"], "where": where, "aggregate": ["count"]}


_STATE = ["attr", "state"]


@pytest.mark.parametrize("where", [
    ["!=", _STATE, ["const", "Z"]],
    ["<", _STATE, ["const", "Z"]],
    [">=", ["const", "Z"], _STATE],
    ["in", _STATE, ["const", ["A", "Z"]]],
    ["not", ["in", _STATE, ["const", ["Z"]]]],
    ["not", ["==", _STATE, ["const", "Z"]]],
    ["not", ["!=", _STATE, ["const", "Z"]]],
    ["or", ["==", _STATE, ["const", "A"]], ["==", _STATE, ["const", "Z"]]],
    ["or", ["in", _STATE, ["const", ["Z"]]], ["and", ["==", _STATE, ["const", "A"]], ["==", _STATE, ["const", "Y"]]]],
], ids=["!=", "<", "const >=", "in mixed", "not in", "not ==", "not !=", "or", "and under or"])
def test_an_enforced_list_answers_a_comparison_that_depends_on_the_data_with_a_warning(erp_db, where):
    """Over enforced values, a comparison with an undeclared constant that can still hold for a stored value runs:
    the answer is the data's, and the warning says the constant matches no stored value."""
    tree = _erp_where(where)
    answer = semantic(erp_db.new_transaction()).query(tree)
    found = answer["diagnostics"]
    assert {(d["code"], d["severity"]) for d in found} == {("undeclared_value", "warning")}
    [d] = [d for d in found if "'Z'" in d["repair"]]
    assert "enforced" in d["repair"] and "can never hold" not in d["repair"]
    assert "no stored value equals" in d["repair"]
    agent = operations.query(erp_db, tree)
    assert agent["rows"] == answer["rows"] and {x["severity"] for x in agent["diagnostics"]} == {"warning"}
    checked = operations.query(erp_db, tree, checked=True)
    assert checked["rows"] == answer["rows"] and checked["trust"] == {"basis": "checked"}
    assert operations.check_query(erp_db, tree)["ok"] is True


def test_the_answers_over_enforced_values_are_the_datas(erp_db):
    count = lambda where: semantic(erp_db.new_transaction()).query(_erp_where(where))["rows"][0]["count"]
    # an impossible branch of an 'or' takes nothing away: the rows are the other branch's
    assert count(["or", ["==", _STATE, ["const", "A"]], ["==", _STATE, ["const", "Z"]]]) == \
        count(["==", _STATE, ["const", "A"]]) > 0
    assert count(["in", _STATE, ["const", ["A", "Z"]]]) == count(["==", _STATE, ["const", "A"]]) > 0
    assert count(["!=", _STATE, ["const", "Z"]]) == count(["!=", _STATE, ["const", None]]) > 0


@pytest.mark.parametrize("where", [
    ["==", _STATE, ["const", "Z"]],
    ["==", ["const", "Z"], _STATE],
    ["in", _STATE, ["const", ["Y", "Z"]]],
    ["and", ["==", _STATE, ["const", "A"]], ["in", _STATE, ["const", ["Z"]]]],
    ["and", ["!=", _STATE, ["const", "H"]], ["and", ["<", _STATE, ["const", "X"]], ["==", _STATE, ["const", "Z"]]]],
], ids=["==", "const ==", "in all outside", "and", "nested and"])
def test_an_enforced_list_refuses_a_comparison_that_can_never_hold(erp_db, where):
    tree = _erp_where(where)
    with pytest.raises(ProtoValidationError, match="erp.SalesOrder.state takes only") as refused:
        semantic(erp_db.new_transaction()).query(tree)
    message = str(refused.value)
    assert "can never hold" in message and "never depends on the data" not in message
    with pytest.raises(ProtoValidationError, match="can never hold"):
        operations.query(erp_db, tree)
    assert operations.check_query(erp_db, tree)["ok"] is False


# -- a verified query is checked by the same rule when it is written (Task 22k, round 1, controller ruling) -----

def _verified(where) -> dict:
    return {"question": "How many sales orders?", "tree": _erp_where(where)}


@pytest.mark.parametrize("status", ["proposed", "accepted"])
def test_a_verified_query_that_can_never_hold_is_refused_when_written_with_the_query_message(erp_db, status):
    tree = _erp_where(["==", _STATE, ["const", "Z"]])
    with pytest.raises(ProtoValidationError) as at_query:
        semantic(erp_db.new_transaction()).query(tree)
    if status == "proposed":
        write = lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", _verified(tree["where"]))
    else:
        from unittest import mock
        from proto_db.semantic import statements
        with mock.patch.object(statements, "check_verified_reads", lambda session, value: None):
            proposal = erp_db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder",
                                                                  _verified(tree["where"])), attribution=ann)
        write = lambda tr: semantic(tr).accept(proposal)
    with pytest.raises(ProtoValidationError) as at_install:
        erp_db.run(write, attribution=ann)
    assert str(at_query.value) in str(at_install.value) and "verified_query" in str(at_install.value)


def test_a_verified_query_that_depends_on_the_data_is_written(erp_db):
    proposal = erp_db.run(lambda tr: semantic(tr).propose(
        "verified_query", "erp.SalesOrder", _verified(["!=", _STATE, ["const", "Z"]])), attribution=ann)
    erp_db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def test_a_comparison_outside_the_filter_is_never_refused(erp_db):
    """Only a filter can fail to match; the same comparison as a grouped term is a warning."""
    tree = {"from": ["extent", "erp.SalesOrder"], "aggregate": ["count"],
            "group_by": [["==", _STATE, ["const", "Z"]]]}
    [d] = semantic(erp_db.new_transaction()).query(tree)["diagnostics"]
    assert (d["code"], d["severity"]) == ("undeclared_value", "warning")


def test_a_parameter_is_not_judged_when_written(erp_db):
    value = {"question": "How many sales orders in a state?", "parameters": {"state": "str"},
             "tree": _erp_where(["==", _STATE, ["param", "state"]])}
    erp_db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", value), attribution=ann)


# -- a plain query carries the unit findings (Task 22m, D102) -----------------------------------------------

def _payments(erp_cells, **extra):
    return {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]],
            **extra}


def test_a_plain_program_query_carries_the_unit_findings_diagnose_gives(erp_db, erp_cells):
    """A sum across currencies still answers (nothing that answered is refused), and the answer carries the very
    finding diagnose gives, so the number is never silent; grouped by the currency it carries none."""
    s = semantic(erp_db.new_transaction())
    answer = s.query(_payments(erp_cells))
    assert answer["rows"] and answer["diagnostics"] == diagnose(s, _payments(erp_cells))
    assert [(d["code"], d["severity"]) for d in answer["diagnostics"]] == [("mixed_units", "error")]
    assert "diagnostics" not in s.query(_payments(erp_cells, group_by=[["attr", "currency"]]))


def test_a_unit_not_checked_is_carried_too(erp_db):
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
    [d] = semantic(erp_db.new_transaction()).query(tree)["diagnostics"]
    assert (d["code"], d["severity"]) == ("mixed_units", "warning") and d["repair"].startswith("unit not checked: ")


def test_a_query_without_a_unit_aggregate_runs_no_probe(erp_db, erp_cells, monkeypatch):
    from proto_db.semantic import diagnostics
    monkeypatch.setattr(diagnostics._Diagnosis, "_distinct_per_group", lambda *a: pytest.fail("probed"))
    s = semantic(erp_db.new_transaction())
    for tree in (_payments(erp_cells, aggregate=["count"]),
                 {"from": ["via", ["cell", erp_cells["company"]], "payments"], "select": ["amount"]}):
        assert "diagnostics" not in s.query(tree)


def test_the_agent_plain_query_carries_them_as_check_query_gives_them(erp_db, erp_cells):
    plain = operations.query(erp_db, _payments(erp_cells))
    assert plain["rows"] and plain["trust"] == {"basis": "unchecked"}
    assert plain["diagnostics"] == operations.check_query(erp_db, _payments(erp_cells))["diagnostics"]
    assert operations.query(erp_db, _payments(erp_cells), checked=True)["ok"] is False


def test_the_baseline_and_raw_answers_are_unchanged(erp_db, erp_cells):
    """The experiment's baseline answers as the 2026-11-18 interface did; raw mode reads no catalog."""
    baseline = operations.query(erp_db, _payments(erp_cells), baseline=True)
    assert "diagnostics" not in baseline and "trust" not in baseline
    raw = {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]]}
    assert "diagnostics" not in operations.query(erp_db, raw, raw=True)


def test_the_unit_findings_judge_the_transaction_s_own_writes_as_its_rows_do(erp_db):
    """Round 1 (I1): within a transaction, the finding describes the data the rows read, its own pending writes
    included: two currencies written in it are reported, never a silent number."""
    import datetime
    from decimal import Decimal
    tr = erp_db.new_transaction()
    s = semantic(tr)
    company = s.create("erp.Company", name="Probe Co")
    for day, amount, currency in ((1, "100", "USD"), (2, "200", "EUR")):
        s.create("erp.Payment", date=datetime.date(2026, 1, day), amount=Decimal(amount), currency=currency,
                 company=company)
    tree = {"from": ["extent", "erp.Payment"], "where": ["==", ["attr", "company", "name"], ["const", "Probe Co"]],
            "aggregate": ["sum", ["attr", "amount"]]}
    answer = s.query(tree)
    assert answer["rows"] == [{"sum": Decimal("300")}]
    assert [(d["code"], d["severity"]) for d in answer["diagnostics"]] == [("mixed_units", "error")]
    tr.abort()


def test_a_pending_fix_to_one_currency_carries_no_unit_error(erp_db, erp_cells):
    """Round 1 (I1), the other direction: every payment moved to USD in the transaction sums with no finding, though
    the committed data still mixes currencies."""
    tr = erp_db.new_transaction()
    s = semantic(tr)
    payments = {"from": ["via", ["cell", erp_cells["company"]], "payments"]}
    listed = s.query({**payments, "select": ["currency"]}, members=True)
    for row, member in zip(listed["rows"], listed["members"]):
        if row["currency"] != "USD":
            s.update(member, currency="USD")
    answer = s.query({**payments, "aggregate": ["sum", ["attr", "amount"]]})
    assert answer["rows"] and "diagnostics" not in answer
    assert semantic(erp_db.new_transaction()).query({**payments, "aggregate": ["sum", ["attr", "amount"]]})[
        "diagnostics"][0]["severity"] == "error"                   # the committed data still mixes them
    tr.abort()


def test_checked_mode_and_the_baseline_probe_the_units_once(erp_db, erp_cells, monkeypatch):
    """Round 1 (minor 3): the checked query's diagnostics already hold the unit findings and the baseline drops them,
    so neither pays the session's probe again; a plain query pays it once."""
    from proto_db.semantic import diagnostics
    calls = []
    original = diagnostics._Diagnosis._distinct_per_group
    monkeypatch.setattr(diagnostics._Diagnosis, "_distinct_per_group",
                        lambda self, *a: calls.append(1) or original(self, *a))
    for kwargs, probes in (({"checked": True}, 1), ({"baseline": True}, 0), ({}, 1)):
        calls.clear()
        operations.query(erp_db, _payments(erp_cells), **kwargs)
        assert len(calls) == probes, kwargs
