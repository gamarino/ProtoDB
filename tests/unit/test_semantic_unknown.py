"""The opt-in value kinds ``UNKNOWN`` and ``NO_VALUE`` (phase 4; evolving semantic model spec section 12; Task 14;
D83).

Catches: an absent attribute that no longer reads ``None`` (E5, R150: the opt-in changes nothing for code that does
not use it); an ``UNKNOWN`` or ``NO_VALUE`` read back as ``None`` or as the other; a write of either to an attribute
that does not declare ``unknown_allowed``; a record without them written at another version than master's (byte
identity), or one holding them below format 8 (a reader of format 7 would misread it instead of refusing it); either
value accepted inside a container; an aggregate that sums an unknown member, or skips one without saying so; a
comparison, a logic operand, an ``order_by`` or a ``group_by`` that treats them unlike the documented rules; a rule
that presents an unknown value as conforming; an agent answer that cannot carry them as JSON.
"""
from __future__ import annotations

import copy
import pickle
from decimal import Decimal
from unittest import mock

import pytest

import proto_db
from proto_db import NO_VALUE, UNKNOWN
from proto_db.agent import operations
from proto_db.core.dbobject import DBObject
from proto_db.errors import ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.expressions import evaluate
from proto_db.storage import format as fmt
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MISSING, canonical
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"


def stored_version(atom) -> int:
    """The format version the stored record of ``atom`` needs, from its bytes alone."""
    payload = atom.context.storage.get_atom(atom.atom_pointer)
    return fmt.atom_version(payload, fmt.payload_features(payload))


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
    database.run(lambda tr: tr.install_module("acme_unknown"))
    return database


@pytest.fixture
def cells(db):
    loaded = _load(db)
    cyd = db.run(lambda tr: semantic(tr).create(CUSTOMER, name="Cyd", credit_limit=Decimal("10"),
                                                 company=loaded["company"]))
    return {"company": loaded["company"].name, "bob": loaded["bob"], "ann": loaded["ann"], "cyd": cyd}


@pytest.fixture
def db_with_unknown_limits(db, cells):
    def scores(tr):
        s = semantic(tr)
        s.update(cells["bob"], score=3)
        s.update(cells["ann"], score=4)
        s.update(cells["cyd"], score=UNKNOWN)
    db.run(scores)
    return db


def customers(cells) -> list:
    return ["via", ["cell", cells["company"]], "customers"]


# -- the brief's tests -------------------------------------------------------------------------------------------

def test_absent_still_reads_none_without_the_opt_in(db, cells):
    assert semantic(db.new_transaction()).get(cells["bob"]).credit_limit is not None
    assert semantic(db.new_transaction()).get(cells["bob"]).record.undeclared_name is None


def test_unknown_and_no_value_read_as_themselves(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], tax_id=UNKNOWN))
    db.run(lambda tr: semantic(tr).update(cells["ann"], tax_id=NO_VALUE))
    s = semantic(db.new_transaction())
    assert s.get(cells["bob"]).tax_id is UNKNOWN and s.get(cells["ann"]).tax_id is NO_VALUE


def test_unknown_without_the_opt_in_is_refused(db, cells):
    with pytest.raises(ProtoValidationError, match="unknown_allowed"):
        db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=UNKNOWN))


def test_a_record_without_unknown_stays_format_4(db, cells):
    assert stored_version(semantic(db.new_transaction()).get(cells["ann"]).record) == 4


def test_a_record_holding_unknown_is_version_8(db, cells):
    """Controller ruling (Task 8 carried to Task 14): the value kinds are under the feature ``semantic_evolution``
    (format 8), not ``catalog`` (version 6), so a reader of format 6 or 7 refuses the record cleanly."""
    db.run(lambda tr: semantic(tr).update(cells["bob"], tax_id=UNKNOWN))
    assert stored_version(semantic(db.new_transaction()).get(cells["bob"]).record) == 8


def test_unknown_inside_a_container_is_refused():
    with pytest.raises(ProtoValidationError):
        canonical([UNKNOWN])


def test_a_sum_skips_unknown_and_says_how_many(db_with_unknown_limits, cells):
    answer = semantic(db_with_unknown_limits.new_transaction()).query(
        {"from": ["via", ["cell", cells["company"]], "customers"], "aggregate": ["sum", ["attr", "score"]]})
    assert answer["rows"] == [{"sum": 7}]
    assert answer["caveats"] == [{"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}]


def test_is_unknown_and_has_no_value():
    assert evaluate(["is_unknown", ["const", UNKNOWN]], {}) is True
    assert evaluate(["has_no_value", ["const", UNKNOWN]], {}) is False


# -- the values themselves --------------------------------------------------------------------------------------

def test_the_singletons_are_distinct_named_and_exported():
    assert proto_db.UNKNOWN is UNKNOWN and proto_db.NO_VALUE is NO_VALUE
    assert len({id(UNKNOWN), id(NO_VALUE), id(MISSING), id(None)}) == 4
    assert UNKNOWN != NO_VALUE and UNKNOWN != None and NO_VALUE != MISSING     # noqa: E711
    assert repr(UNKNOWN) == "UNKNOWN" and repr(NO_VALUE) == "NO_VALUE"
    assert pickle.loads(pickle.dumps(UNKNOWN)) is UNKNOWN and pickle.loads(pickle.dumps(NO_VALUE)) is NO_VALUE
    assert copy.deepcopy(UNKNOWN) is UNKNOWN and copy.copy(NO_VALUE) is NO_VALUE
    assert type(UNKNOWN)() is UNKNOWN


@pytest.mark.parametrize("container", [lambda v: [v], lambda v: (1, v), lambda v: {"k": v}, lambda v: {v: 1}])
@pytest.mark.parametrize("value", [UNKNOWN, NO_VALUE], ids=["unknown", "novalue"])
def test_neither_value_is_accepted_nested(container, value):
    with pytest.raises(ProtoValidationError, match="direct value of a record attribute"):
        canonical(container(value))


@pytest.mark.parametrize("value", [UNKNOWN, NO_VALUE], ids=["unknown", "novalue"])
def test_a_root_a_cell_and_a_collection_refuse_them(space, value):
    db = space.new_database("plain")
    tr = db.new_transaction()
    with pytest.raises(ProtoValidationError, match="direct value of a record attribute"):
        tr.set_root_object("x", value)
    with pytest.raises(ProtoValidationError, match="direct value of a record attribute"):
        tr.new_list().append_last(value)
    tr.abort()


# -- the format ---------------------------------------------------------------------------------------------------

def _segment_versions(directory) -> list:
    return sorted(int.from_bytes(f.read_bytes()[8:10], "little") for f in directory.glob("*.seg"))


@pytest.mark.parametrize("value", [UNKNOWN, NO_VALUE], ids=["unknown", "novalue"])
def test_a_version_7_reader_refuses_each_kind_cleanly(tmp_path, value):
    """A record holding either value opens a format-8 segment and the roots after it are version 8: a reader of
    format 7 refuses the space with ProtoNotSupportedError, never ProtoCorruptionError and never a None."""
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory)))
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.set_root_object("plain", DBObject(n=1)))
        db.run(lambda tr: tr.set_root_object("held", DBObject(n=2, v=value)))
    finally:
        space.close()
    assert _segment_versions(directory) == [4, 8]
    data = (directory / "space.root").read_bytes()
    assert fmt.decode_root(data).version == 8
    segment = next(f for f in directory.glob("*.seg") if int.from_bytes(f.read_bytes()[8:10], "little") == 8)
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        for read in (lambda: fmt.decode_root(data), lambda: FileStorage(str(directory)).read_root(),
                     lambda: fmt.decode_segment_header(segment.read_bytes())):
            with pytest.raises(ProtoNotSupportedError) as raised:
                read()
            assert not isinstance(raised.value, ProtoCorruptionError)
    space = ObjectSpace(FileStorage(str(directory)))
    try:
        assert space.open_database("db").new_transaction().get_root_object("held").v is value
    finally:
        space.close()


def test_a_space_without_them_stays_below_version_8(tmp_path):
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory)))
    try:
        space.new_database("db").run(lambda tr: tr.set_root_object("plain", DBObject(n=1, v=None)))
    finally:
        space.close()
    assert _segment_versions(directory) == [4]


def test_the_catalog_record_of_an_opted_in_attribute_is_version_8(db):
    """``Attribute.unknown_allowed`` is a field a reader of format 6 or 7 does not know: the Attribute record
    that carries it uses the feature ``semantic_evolution`` beside ``catalog``; one without it is unchanged."""
    from proto_db.catalog import atoms
    catalog = db.new_transaction().get_root_object(atoms.SEMANTIC_CATALOG_ROOT)
    customer = catalog.entities.get_at(CUSTOMER)
    found = {a.name: a for a in customer.attributes if isinstance(a, atoms.Attribute)}
    assert found["tax_id"].unknown_allowed is True and stored_version(found["tax_id"]) == 8
    assert not hasattr(found["credit_limit"], "unknown_allowed") or found["credit_limit"].unknown_allowed is None
    assert stored_version(found["credit_limit"]) == 8       # its enforced value type is version 8 too (Task 22e)
    unmarked = [a for a in found.values() if not getattr(a, "value_type_enforced", None)]
    assert unmarked and all(stored_version(a) == 6 for a in unmarked)      # e.g. a computed attribute: unchanged


def test_describe_shows_the_opt_in(db):
    attributes = {a["name"]: a for a in semantic(db.new_transaction()).describe(CUSTOMER)["attributes"]}
    assert attributes["tax_id"]["unknown_allowed"] is True and "unknown_allowed" not in attributes["credit_limit"]


# -- the expression language ----------------------------------------------------------------------------------------

def _c(value):
    return ["const", value]


@pytest.mark.parametrize("value", [UNKNOWN, NO_VALUE], ids=["unknown", "novalue"])
@pytest.mark.parametrize("op", ["==", "!=", "<", "<=", ">", ">="])
def test_every_comparison_with_either_is_false(value, op):
    assert evaluate([op, _c(value), _c(1)], {}) is False
    assert evaluate([op, _c(1), _c(value)], {}) is False
    assert evaluate([op, _c(value), _c(value)], {}) is False


@pytest.mark.parametrize("value", [UNKNOWN, NO_VALUE], ids=["unknown", "novalue"])
def test_logic_counts_either_as_false_like_missing(value):
    assert evaluate(["and", _c(True), _c(value)], {}) is False
    assert evaluate(["or", _c(value), _c(False)], {}) is False
    assert evaluate(["not", _c(value)], {}) is True
    assert evaluate(["not", [">", _c(value), _c(3)]], {}) is True          # two-valued: see D83
    assert evaluate(["in", _c(value), _c([1, 2])], {}) is False


def test_arithmetic_propagates_unknown_then_no_value():
    assert evaluate(["+", _c(UNKNOWN), _c(1)], {}) is UNKNOWN
    assert evaluate(["*", _c(NO_VALUE), _c(Decimal("2"))], {}) is NO_VALUE
    assert evaluate(["-", _c(NO_VALUE), _c(UNKNOWN)], {}) is UNKNOWN
    assert evaluate(["/", _c(UNKNOWN), _c(0)], {}) is UNKNOWN              # no division is done
    assert evaluate(["+", _c(NO_VALUE), ["attr", "absent"]], {}) is NO_VALUE
    assert evaluate(["+", _c(UNKNOWN), ["attr", "absent"]], {}) is UNKNOWN
    with pytest.raises(ProtoValidationError):
        evaluate(["+", _c(UNKNOWN), _c("x")], {})                          # a wrong kind is never masked


def test_the_predicates_tell_the_three_absences_apart():
    record = {"u": UNKNOWN, "n": NO_VALUE, "z": None}
    table = {name: [evaluate([op, ["attr", name]], record) for op in ("is_missing", "is_unknown", "has_no_value")]
             for name in ("u", "n", "z", "absent")}
    assert table == {"u": [False, True, False], "n": [False, False, True], "z": [False, False, False],
                     "absent": [True, False, False]}


def test_aggregates_skip_both_and_count_counts_members(db, cells):
    def scores(tr):
        s = semantic(tr)
        s.update(cells["bob"], score=3)
        s.update(cells["ann"], score=NO_VALUE)
        s.update(cells["cyd"], score=UNKNOWN)
    db.run(scores)
    s = semantic(db.new_transaction())
    for op, expected in (("sum", 3), ("min", 3), ("max", 3), ("avg", Decimal("3"))):
        answer = s.query({"from": customers(cells), "aggregate": [op, ["attr", "score"]]})
        assert answer["rows"] == [{op: expected}]
        assert answer["caveats"] == [{"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}]
    assert s.query({"from": customers(cells), "aggregate": ["count"]})["rows"] == [{"count": 3}]
    assert "caveats" not in s.query({"from": customers(cells), "aggregate": ["count"]})


def test_no_caveat_when_nothing_unknown_was_skipped(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["ann"], score=NO_VALUE))
    answer = semantic(db.new_transaction()).query({"from": customers(cells), "aggregate": ["sum", ["attr", "score"]]})
    assert answer["rows"] == [{"sum": 0}] and "caveats" not in answer


def test_a_nested_aggregate_reports_the_path_of_its_term(db, cells):
    """An aggregate inside a ``where`` skips an unknown term once per member it is evaluated on; the caveat names
    the path of that term in the tree and sums the skips."""
    def scores(tr):
        semantic(tr).update(cells["bob"], score=3)
        semantic(tr).update(cells["ann"], score=UNKNOWN)          # ann has two orders
    db.run(scores)
    customer_score = ["sum", ["via", ["self"], "customer"], ["attr", "score"]]
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "where": [">", customer_score, _c(0)],
            "aggregate": ["count"]}
    answer = semantic(db.new_transaction()).query(tree)
    assert answer["rows"] == [{"count": 2}]                      # bob's two orders
    assert answer["caveats"] == [{"kind": "skipped_unknown", "skipped": 2, "path": "/where/1/2"}]


def test_group_by_keeps_each_kind_apart_and_order_by_puts_them_last(db, cells):
    def scores(tr):
        s = semantic(tr)
        s.update(cells["bob"], score=3)
        s.update(cells["ann"], score=NO_VALUE)
        s.update(cells["cyd"], score=UNKNOWN)
    db.run(scores)
    s = semantic(db.new_transaction())
    for direction in ("asc", "desc"):
        rows = s.query({"from": customers(cells), "group_by": [["attr", "score"]], "aggregate": ["count"],
                        "order_by": [[["attr", "score"], direction]]})["rows"]
        assert rows == [{"group": [3], "count": 1}, {"group": [UNKNOWN], "count": 1},
                        {"group": [NO_VALUE], "count": 1}]
        names = [row["name"] for row in s.query({"from": customers(cells), "select": ["name"],
                                                 "order_by": [[["attr", "score"], direction]]})["rows"]]
        assert names == ["Bob", "Cyd", "Ann"]
    rows = s.query({"from": customers(cells), "group_by": [["attr", "tax_id"]], "aggregate": ["count"]})["rows"]
    assert rows == [{"group": [None], "count": 3}]                           # absent: one group, as before


def test_a_where_on_unknown_selects_with_is_unknown(db_with_unknown_limits, cells):
    s = semantic(db_with_unknown_limits.new_transaction())
    rows = s.query({"from": customers(cells), "where": ["is_unknown", ["attr", "score"]], "select": ["name"]})["rows"]
    assert rows == [{"name": "Cyd"}]
    rows = s.query({"from": customers(cells), "where": ["!=", ["attr", "score"], _c(3)], "select": ["name"]})["rows"]
    assert rows == [{"name": "Ann"}]


# -- rules ------------------------------------------------------------------------------------------------------------

def test_a_rule_never_presents_an_unknown_value_as_conforming(db, cells):
    """D83: a rule is an expression; a comparison with UNKNOWN is false, so a rule that reads an unknown score
    plainly reports a violation, and a rule that admits it says so with ``is_unknown``."""
    db.run(lambda tr: tr.install_module("acme_unknown_rules"))
    db.run(lambda tr: semantic(tr).update(cells["cyd"], score=UNKNOWN))
    reports = {r["rule"]: r for r in semantic(db.snapshot_at(db.history()[0])).commit_report()}
    assert reports["acme.sales.Customer.score_known_positive"]["violators"] == [cells["cyd"].name]
    assert "acme.sales.Customer.score_positive_or_unknown" not in reports


# -- the agent interface -----------------------------------------------------------------------------------------------

def test_the_agent_reads_them_as_json_and_receives_the_skipped_caveat(db_with_unknown_limits, cells):
    db = db_with_unknown_limits
    db.run(lambda tr: semantic(tr).update(cells["ann"], tax_id=NO_VALUE))
    answer = operations.query(db, {"from": customers(cells), "select": ["score", "tax_id"],
                                   "order_by": [[["attr", "score"], "asc"]]})
    assert [row["values"] for row in answer["rows"]] == [{"score": 3}, {"score": 4, "tax_id": {"no_value": True}},
                                                         {"score": {"unknown": True}}]
    answer = operations.query(db, {"from": customers(cells), "aggregate": ["sum", ["attr", "score"]]})
    assert answer["rows"] == [{"sum": 7}]
    assert answer["caveats"] == [{"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}]
    assert operations.to_json(UNKNOWN) == {"unknown": True} and operations.to_json(NO_VALUE) == {"no_value": True}


def test_the_query_help_names_them_and_the_baseline_help_does_not():
    """The experiment's baseline serves the interface as it was before D83 (spec section 9, D81)."""
    from proto_db.agent import mcp_server
    for word in ("is_unknown", "has_no_value", "skipped_unknown"):
        assert word in mcp_server._QUERY_HELP and word not in mcp_server._BASELINE_QUERY_HELP


def test_the_format_layer_and_the_catalog_name_the_same_attribute_fields():
    """The format decides an Attribute's feature from its bytes; the catalog decides it from its fields: one list."""
    from proto_db.catalog.atoms import MIGRATED_FIELDS, UNKNOWN_ATTRIBUTE_FIELDS, evolved_fields
    from proto_db.storage import format as fmt
    fields = UNKNOWN_ATTRIBUTE_FIELDS + MIGRATED_FIELDS["proto_db.catalog.Attribute"] + ("enumeration", "transitions",
                                                                                          "value_type_enforced")
    # D83, D78, D84 (an enumeration; a lifecycle, Task 21; an enforced value type, Task 22e)
    assert evolved_fields("proto_db.catalog.Attribute") == fields
    assert fmt._EVOLVED_FIELDS["proto_db.catalog.Attribute"] == fields
    assert fmt._EVOLVED_FIELDS[29] == fields


def test_the_agent_keeps_only_the_caveats_it_knows_and_may_read(db_with_unknown_limits):
    """Fail closed (D83, fix round 1): a caveat naming a rule is screened by the rule; a caveat without one passes
    only when its kind is ``skipped_unknown``; any other kind is dropped."""
    policy = operations._Strictest(operations._Withholding(semantic(db_with_unknown_limits.new_transaction()).catalog()))
    skipped = {"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}
    found = [skipped, {"kind": "some_future_kind", "skipped": 2}, {"path": "/where"},
             {"kind": "skipped_unknown", "rule": "acme.sales.Customer.no_such_rule"}]
    assert operations._caveats(found, policy) == [skipped]


def test_no_skipped_count_over_a_withheld_attribute_reaches_the_agent(db_with_unknown_limits, cells):
    """A term that reads a withheld attribute is refused before the query runs, so a ``skipped_unknown`` count is
    never over values the agent may not read."""
    db = db_with_unknown_limits
    db.run(lambda tr: semantic(tr).update(cells["bob"], rating=UNKNOWN))
    for tree in ({"from": customers(cells), "aggregate": ["sum", ["attr", "rating"]]},
                 {"from": customers(cells), "aggregate": ["count"], "where": ["is_unknown", ["attr", "rating"]]}):
        with pytest.raises(ProtoValidationError, match="rating"):
            operations.query(db, tree)
    assert semantic(db.new_transaction()).query(
        {"from": customers(cells), "aggregate": ["sum", ["attr", "rating"]]})["caveats"] == [
        {"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}]
