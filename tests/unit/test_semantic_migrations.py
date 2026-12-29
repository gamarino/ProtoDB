"""Declared migrations (phase 5; evolving semantic model spec section 7; Task 15; D78).

Catches: a migration chosen by a writing version the stored record does not carry (spec section 7.3 assumed the
writing version is known from an entity version; it is not, so a migration applies by the shape of the stored
record); a rename that loses the old name (an alias reads the new one, and is written until the migration is
complete, then refused); a name reused after a rename or a retirement (E3), by a statement, a migration or a later
module; a retyping that is not converted on read; a retired element still seen by current reads, or no longer seen
by a read of an earlier version; a conversion that depends on anything but the stored record and the migration
records, that is not idempotent, or that runs with the space root held (P-C); a write after a migration that keeps
the old shape; a migration of an element the catalog's own declarations read (their meaning would change
silently); a migration racing a data write that loses or half-applies either (P5); a retracted migration (it would
free a name); an alias that lets an agent read a secret attribute; a Migration record, or an Attribute that carries
``aliases``, that a reader of format 7 would read without refusing.
"""
from __future__ import annotations

import dataclasses
from decimal import Decimal
from unittest import mock

import pytest

from proto_db.agent import operations
from proto_db.catalog.atoms import STATEMENTS_ROOT, Attribute, Migration, statements_value
from proto_db.core.atom import AtomPointer, type_tag
from proto_db.errors import (ProtoConflictError, ProtoNotSupportedError, ProtoUnexpectedError,
                             ProtoValidationError)
from proto_db.purity import HOLDING_ROOT
from proto_db.semantic import migrations, semantic
from proto_db.semantic.statements import in_force, statement_items
from proto_db.storage import format as fmt
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, ann, renamed
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ITEM = "acme.inv.Item"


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
    return _load(db)


@pytest.fixture
def items(db):
    """Two items (qty 3, label ``first``; qty 5, label ``second``) held by one bin, written before any migration."""
    db.run(lambda tr: tr.install_module("acme_qty"))

    def build(tr):
        s = semantic(tr)
        made = [s.create(ITEM, qty=3, label="first", code="X-1", weight=10),
                s.create(ITEM, qty=5, label="second", code="X-2", weight=2000)]
        bin_ = s.create("acme.inv.Bin", name="A1")
        for item in made:
            s.link(bin_, "items", item)
        return made + [bin_]
    return db.run(build)


# -- helpers --------------------------------------------------------------------------------------------------------

def _declared(db, op: str, subject: str, **kwargs) -> str:
    """Declare the migration in one commit and accept it in a second; return the accepted statement's id."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration(op, subject, **kwargs), attribution=ann)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def changed_type(db, subject: str, value_type: str, *, conversion) -> str:
    return _declared(db, "change_type", subject, to={"value_type": value_type}, conversion=conversion)


def retired(db, subject: str) -> str:
    return _declared(db, "retire", subject)


def complete(db, statement_id: str) -> dict:
    """Move the migration ``statement_id`` (in force) to ``complete``: a backfill rewrites what is left, then a
    replacement changes its state (a migration is complete only when nothing is left to convert; Task 16)."""
    return migrations.backfill(db, statement_id, attribution=ann)


def names(described: dict) -> list:
    return [element["name"] for element in described.get("attributes", []) + described.get("roles", [])]


def raw(db, handle):
    """The record ``handle``'s cell stores, with no conversion."""
    tr = db.new_transaction()
    try:
        return tr.get_mutable(handle.name)
    finally:
        tr.abort()


def stored_migrations(db, type_name: str) -> list:
    """The values of the migrations in force about ``type_name`` or its elements, read straight from
    ``__semanticStatements`` (not through a session), in commit order."""
    tr = db.new_transaction()
    try:
        items = statement_items(statements_value(tr.get_root_object(STATEMENTS_ROOT)))
    finally:
        tr.abort()
    return [item["value"] for item in in_force(items) if item["kind"] == "migration"
            and (item["subject"] == type_name or item["subject"].rpartition(".")[0] == type_name)]


def reader(s):
    return s._conversion_reader()


# -- the verification of spec section 7.3 (before phase 5) -------------------------------------------------------

def test_the_writing_version_is_not_reachable_from_an_entity_version(db, cells):
    """An entity version's stored envelope holds its type, oid, state and parents only, and its pointer a segment and
    an offset: nothing names the version (or the catalog) that wrote it, so a conversion cannot be chosen by the
    writing catalog without scanning history.  This records what the code is (spec 7.3, verified 2026-11-30)."""
    record = semantic(db.new_transaction()).get(cells["bob"]).record
    payload = record.context.storage.get_atom(record.atom_pointer)
    assert set(payload) <= {"t", "oid", "s", "p"}
    assert [f.name for f in dataclasses.fields(AtomPointer)] == ["segment", "offset"]


# -- rename, aliases and perennial names -----------------------------------------------------------------------------

def test_rename_reads_old_records_under_the_new_name(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    v = semantic(db.new_transaction()).get(items[0])
    assert v.title == "first" and v.label == "first"             # the alias reads the new name


def test_an_alias_is_written_until_complete_then_refused(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    db.run(lambda tr: semantic(tr).update(items[0], label="again"))
    assert semantic(db.new_transaction()).get(items[0]).title == "again"
    complete(db, sid)
    with pytest.raises(ProtoValidationError, match="alias"):
        db.run(lambda tr: semantic(tr).update(items[0], label="refused"))
    assert semantic(db.new_transaction()).get(items[0]).label == "again"         # still read


def test_a_renamed_name_is_never_reused(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="perennial"):
        accepted(db, "defined_concept", "acme.inv.Item.label", ["const", True])
    with pytest.raises(ProtoValidationError, match="perennial"):
        renamed(db, "acme.inv.Item.qty", "label")
    with pytest.raises(ProtoValidationError, match="taken"):
        renamed(db, "acme.inv.Item.qty", "title")


def test_a_later_module_cannot_declare_a_renamed_or_retired_name(space, db, items):
    other = space.new_database("other")
    other.run(lambda tr: tr.install_module("acme_qty"))
    other.run(lambda tr: tr.install_module("acme_qty_reuse"))           # before any migration: a restatement
    renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="perennial"):
        db.run(lambda tr: tr.install_module("acme_qty_reuse"))


def test_an_element_the_catalog_reads_is_renamed_and_its_old_name_keeps_resolving(db, items):
    """The computed attribute ``heavy`` reads ``weight``: after the rename its expression reads the alias, which
    resolves to ``grams`` on old and new records alike (C2)."""
    renamed(db, "acme.inv.Item.weight", "grams")
    db.run(lambda tr: semantic(tr).update(items[0], grams=1500))
    s = semantic(db.new_transaction())
    assert [s.get(item).heavy for item in items[:2]] == [True, True]
    assert raw(db, items[0]).grams == 1500 and not raw(db, items[0]).has_defined_attr("weight")


def test_retiring_an_element_the_catalog_reads_is_refused(db, items):
    with pytest.raises(ProtoValidationError, match="read by"):
        db.run(lambda tr: semantic(tr).declare_migration("retire", "acme.inv.Item.weight"), attribution=ann)


def test_python_code_reads_a_renamed_attribute_by_its_old_name(db, items):
    """A Python computed attribute reads ``self.label``; after the rename it reads the value stored under
    ``title``, on a converted old record and on a record written after (C2)."""
    renamed(db, "acme.inv.Item.label", "title")
    db.run(lambda tr: semantic(tr).update(items[1], title="abc"))
    s = semantic(db.new_transaction())
    assert [s.get(item).shout for item in items[:2]] == ["FIRST", "ABC"]


def test_python_code_reading_a_retired_attribute_is_refused_naming_the_migration(db, items):
    retired(db, "acme.inv.Item.label")
    s = semantic(db.new_transaction())
    with pytest.raises(ProtoValidationError, match="'retire' migration of acme.inv.Item.label"):
        s.get(items[0]).shout
    assert raw(db, items[0]).label == "first"           # nothing is rewritten until a write converts the record


def test_a_new_subtype_or_a_supertype_extension_cannot_reuse_a_perennial_name(db, items):
    renamed(db, "acme.kind.Sub.note", "remark")
    with pytest.raises(ProtoValidationError, match="perennial"):
        db.run(lambda tr: tr.install_module("acme_qty_leaf"))          # a new subtype of Sub declares note
    with pytest.raises(ProtoValidationError, match="perennial"):
        db.run(lambda tr: tr.install_module("acme_qty_base"))          # an extension of Sub's supertype


def test_a_reclassification_is_not_a_migration_statement(db, items):
    with pytest.raises(ProtoNotSupportedError, match="reclassify"):       # a data write, not a statement (D78)
        db.run(lambda tr: semantic(tr).declare_migration("reclassify", "acme.inv.Item"), attribution=ann)


def test_a_migration_is_never_retracted(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="never retracted"):
        db.run(lambda tr: semantic(tr).retract(sid, reason="changed my mind"), attribution=ann)


def test_a_replacement_changes_the_state_only(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    def run(tr):
        s = semantic(tr)
        value = next(item for item in s.statements() if item["id"] == sid)["value"]
        return s.replace(sid, {**value, "to": {**value["to"], "name": "caption"}}, reason="another name")
    with pytest.raises(ProtoValidationError, match="state"):
        db.run(run, attribution=ann)


# -- change of type and conversion -----------------------------------------------------------------------------------

def test_change_type_converts_on_read(db, items):
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("1.000")]])
    assert semantic(db.new_transaction()).get(items[0]).qty == Decimal("3.000")


def test_a_conversion_reads_the_stored_record_only(db, items):
    with pytest.raises(ProtoValidationError, match="attribute it converts"):
        db.run(lambda tr: semantic(tr).declare_migration(
            "change_type", "acme.inv.Item.qty", to={"value_type": "decimal"},
            conversion=["*", ["attr", "qty"], ["sum", "items", ["attr", "qty"]]]), attribution=ann)


def test_conversion_is_pure(db, items):
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("1.000")]])
    s = semantic(db.new_transaction())
    by_hand = migrations.convert(raw(db, items[0]), stored_migrations(db, "acme.inv.Item"), reader(s))
    assert s.get(items[0]).qty == by_hand._own_probe("qty~1") == Decimal("3.000")


def test_a_change_of_type_back_to_an_earlier_kind_is_not_ambiguous(db, items):
    """int -> decimal (doubled) -> int: each change stores the attribute under a fresh key, so a value written
    after the second change is never converted again (C1).  The language has no decimal-to-int cast, so the second
    conversion is a constant (-1, "count it again"); a value of the old kind it would return is refused (I3)."""
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("2")]])
    db.run(lambda tr: semantic(tr).update(items[0], label="doubled"))              # converted and stored: 6
    changed_type(db, "acme.inv.Item.qty", "int", conversion=["const", -1])
    db.run(lambda tr: semantic(tr).update(items[1], qty=7))
    s = semantic(db.new_transaction())
    assert [s.get(item).qty for item in items[:2]] == [-1, 7]
    record = raw(db, items[1])
    assert record._own_probe("qty~2") == 7 and not record.has_defined_attr("qty")
    found = s._migrations(ITEM)
    assert migrations.convert(record, found, reader(s)) is record                  # idempotent: nothing applies
    stored = raw(db, items[0])
    assert stored._own_probe("qty~1") == Decimal("6")                              # the first change's key
    once = migrations.convert(stored, found, reader(s))
    assert once._own_probe("qty~2") == -1 and migrations.convert(once, found, reader(s)) is once


def test_a_conversion_whose_result_no_write_would_accept_is_refused(db, items):
    """The conversion's result is judged by the one acceptance predicate of a value type (I3; Task 22e,
    ``accepts_value``): a value no write would accept is never stored or returned."""
    with pytest.raises(ProtoValidationError, match="cannot be accepted.*new kind"):
        changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["const", "many"])     # every stored item fails
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["attr", "qty"])           # an int is widened
    db.run(lambda tr: tr.set_mutable(items[0].name, tr.get_mutable(items[0].name).with_(qty=1.5)))  # raw, old key
    s = semantic(db.new_transaction())
    with pytest.raises(ProtoValidationError, match="new kind"):
        s.get(items[0]).qty
    with pytest.raises(ProtoValidationError, match="new kind"):
        db.run(lambda tr: semantic(tr).update(items[0], qty=Decimal("1")))
    assert raw(db, items[0]).qty == 1.5


def test_a_conversion_whose_result_is_an_int_for_a_decimal_is_widened_like_a_write(db, items):
    """An int result for a decimal field is what a write would accept and widen (Task 22e): it is read and stored as
    the Decimal."""
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["+", ["attr", "qty"], ["const", 1]])
    value = semantic(db.new_transaction()).get(items[0]).qty
    assert type(value) is Decimal and value == Decimal("4")
    db.run(lambda tr: semantic(tr).update(items[0], label="converted"))            # converted and stored
    stored = raw(db, items[0])._own_probe("qty~1")
    assert type(stored) is Decimal and stored == Decimal("4")


def test_a_snapshot_before_a_migration_reads_the_old_values(db, items):
    before = db.history()[0]
    renamed(db, "acme.inv.Item.label", "title")
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("2")]])
    old = semantic(db.snapshot_at(before)).get(items[0])
    assert (old.label, old.qty) == ("first", 3)
    new = semantic(db.new_transaction()).get(items[0])
    assert (new.title, new.label, new.qty) == ("first", "first", Decimal("6"))


def test_an_update_after_a_migration_writes_the_converted_shape(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    db.run(lambda tr: semantic(tr).update(items[0], qty=4))
    record = semantic(db.new_transaction()).get(items[0]).record
    assert record.has_defined_attr("title") and not record.has_defined_attr("label")


def test_conversion_is_idempotent(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    s = semantic(db.new_transaction())
    once = migrations.convert(raw(db, items[0]), s._migrations("acme.inv.Item"), reader(s))
    assert migrations.convert(once, s._migrations("acme.inv.Item"), reader(s)) is once


def test_migrations_compose_in_the_order_they_were_accepted(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    changed_type(db, "acme.inv.Item.title", "bytes", conversion=["const", b"tag"])
    complete(db, sid)                       # a later state change keeps the rename's place before the retyping
    s = semantic(db.new_transaction())
    assert s.get(items[0]).title == b"tag"
    assert [m["op"] for m in s.describe(ITEM)["migrations"]] == ["rename", "change_type"]


def test_a_conversion_never_runs_with_the_space_root_held(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    s = semantic(db.new_transaction())
    with HOLDING_ROOT:
        with pytest.raises(ProtoUnexpectedError, match="space root held"):
            migrations.convert(raw(db, items[0]), s._migrations(ITEM), reader(s))


def test_a_query_reads_converted_records_by_the_new_name_and_the_alias(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    bin_ = items[2].name
    s = semantic(db.new_transaction())
    for name in ("title", "label"):
        answer = s.query({"from": ["via", ["cell", bin_], "items"], "where": ["==", ["attr", name], ["const", "first"]],
                          "select": [name]})
        assert answer["rows"] == [{name: "first"}]


# -- retirement ------------------------------------------------------------------------------------------------------

def test_retire_hides_from_current_reads_and_history_still_sees(db, items):
    before = db.history()[0]
    retired(db, "acme.inv.Item.label")
    assert "label" not in names(semantic(db.new_transaction()).describe("acme.inv.Item"))
    assert "label" in names(semantic(db.snapshot_at(before)).describe("acme.inv.Item"))


def test_a_retired_element_is_refused_like_an_undeclared_name(db, items):
    retired(db, "acme.inv.Item.label")
    s = semantic(db.new_transaction())
    with pytest.raises(ProtoValidationError, match="retired"):
        s.get(items[0]).label
    with pytest.raises(ProtoValidationError):
        s.query({"from": ["via", ["cell", items[2].name], "items"], "select": ["label"]})
    with pytest.raises(ProtoValidationError, match="label"):
        db.run(lambda tr: semantic(tr).update(items[0], label="refused"))
    with pytest.raises(ProtoValidationError, match="perennial"):
        renamed(db, "acme.inv.Item.qty", "label")


def test_a_retired_type_leaves_the_current_listing(db, items):
    retired(db, "acme.inv.Bin")
    s = semantic(db.new_transaction())
    assert "acme.inv.Bin" not in [entry["type_name"] for entry in s.list_entities()]
    with pytest.raises(ProtoValidationError):
        s.describe("acme.inv.Bin")


# -- describe and the agent interface ------------------------------------------------------------------------------

def test_describe_lists_the_migrations_of_the_type(db, items):
    assert "migrations" not in semantic(db.new_transaction()).describe(ITEM)       # none: described as before
    sid = renamed(db, "acme.inv.Item.label", "title")
    [found] = semantic(db.new_transaction()).describe(ITEM)["migrations"]
    assert found["id"] == sid and found["op"] == "rename" and found["state"] == "declared"
    assert found["from"]["name"] == "label" and found["to"]["name"] == "title"
    title = next(a for a in semantic(db.new_transaction()).describe(ITEM)["attributes"] if a["name"] == "title")
    assert title["aliases"] == ["label"]


def test_an_alias_never_lets_an_agent_read_a_secret_attribute(db, items):
    renamed(db, "acme.inv.Item.code", "supplier_code")
    for name in ("code", "supplier_code"):             # by the alias as by the new name: withheld (fail closed)
        answer = operations.query(db, {"from": ["via", ["cell", items[2].name], "items"], "select": [name]})
        assert [row["values"] for row in answer["rows"]] == [{}, {}]
        assert any(term.get("withheld") for term in answer["terms"])
        assert "X-1" not in repr(answer) and "X-2" not in repr(answer)


# -- concurrency (P5) ------------------------------------------------------------------------------------------------

def test_a_write_racing_the_acceptance_conflicts_and_its_retry_writes_the_new_shape(db, items):
    """Open A (a data write), commit B (the rename's acceptance), commit A: A read the catalog B changed, so it
    conflicts; its retry converts first and writes the new shape.  Nothing is lost or half applied."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("rename", "acme.inv.Item.label",
                                                                to={"name": "title"}), attribution=ann)
    a = db.new_transaction()
    semantic(a).update(items[0], qty=7)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    with pytest.raises(ProtoConflictError):
        a.commit()
    db.run(lambda tr: semantic(tr).update(items[0], qty=7))
    record = raw(db, items[0])
    assert record.qty == 7 and record.title == "first" and not record.has_defined_attr("label")


def test_a_record_written_in_the_old_shape_after_the_migration_converts_on_read(db, items):
    """A record that holds the old name, whenever it was written (a raw write bypassing the session included), is in
    the migration's from shape and converts on read: the shape decides, never the time of the write."""
    renamed(db, "acme.inv.Item.label", "title")
    old = raw(db, items[1])
    db.run(lambda tr: tr.set_mutable(items[0].name, old.with_(label="written late")))
    assert semantic(db.new_transaction()).get(items[0]).title == "written late"



# -- indexes over a renamed element (Task 15 follow-up, Task 24) ---------------------------------------------------

def _rows(s, cell: str, end: str, name: str, value) -> list:
    return s.query({"from": ["via", ["cell", cell], end], "where": ["==", ["attr", name], ["const", value]],
                    "select": [name]})["rows"]


def test_an_index_declared_after_a_rename_reads_every_record(space):
    """A rename moves the storage key of ``slot`` to ``pos``; relationship atoms written before it keep ``slot`` (an
    atom is never rewritten).  A later module declares ends indexed by the new name and by the alias.  A ``where``
    on either name over the old end and over the new ends finds every record, converted or not: the planner, which
    reads stored records by the query's name, never answers for a migrated element (it found the new atom only)."""
    db = space.new_database("idx")
    db.run(lambda tr: tr.install_module("acme_idx"))

    def build(tr):
        s = semantic(tr)
        board, pin = s.create("acme.idx.Board", name="b"), s.create("acme.idx.Pin", colour="old")
        for slot in range(4):
            s.relate("acme.idx.Mark", board=board, pin=pin, slot=slot)
        return board, pin
    board, pin = db.run(build)
    renamed(db, "acme.idx.Mark.slot", "pos")
    db.run(lambda tr: tr.install_module("acme_idx_late"))
    db.run(lambda tr: semantic(tr).relate("acme.idx.Mark", board=board, pin=pin, ranked_on=board, listed_on=board,
                                          pos=1))
    s = semantic(db.new_transaction())
    assert s.get(board).ranked.collection.index_names() == ["by_pos"]
    assert s.get(board).listed.collection.index_names() == ["by_slot"]       # filed by the storage key ``pos``
    for name in ("pos", "slot"):
        assert _rows(s, board.name, "marks", name, 1) == [{name: 1}, {name: 1}]
        assert _rows(s, board.name, "ranked", name, 1) == [{name: 1}]
        assert _rows(s, board.name, "listed", name, 1) == [{name: 1}]
        assert _rows(s, board.name, "marks", name, 3) == [{name: 3}]


def test_a_renamed_indexed_field_is_read_by_its_new_name(space):
    """A rename of a field a persisted index files records by keeps its storage key (``slot``); a ``where`` on the
    new name reads every record, before and after the backfill (it read none: the planner looked for ``pos``)."""
    db = space.new_database("keyed")
    db.run(lambda tr: tr.install_module("acme_keyed"))

    def build(tr):
        s = semantic(tr)
        shelf, maker = s.create("acme.keyed.Shelf"), s.create("acme.keyed.Maker", name="m")
        items = [s.create("acme.keyed.Item", weight=w, shelf=shelf, maker=maker) for w in range(4)]
        for slot, item in enumerate(items):
            s.relate("acme.keyed.Placement", shelf=shelf, item=item, slot=slot)
        return shelf, items
    shelf, items = db.run(build)
    sid = renamed(db, "acme.keyed.Placement.slot", "pos")
    db.run(lambda tr: semantic(tr).relate("acme.keyed.Placement", shelf=shelf, item=items[0], pos=3))
    for backfilled in (False, True):
        if backfilled:
            assert complete(db, sid)["state"] == "complete"
        s = semantic(db.new_transaction())
        for name in ("pos", "slot"):
            assert _rows(s, shelf.name, "placements", name, 3) == [{name: 3}, {name: 3}]


# -- the format ------------------------------------------------------------------------------------------------------

def test_a_migration_and_an_aliased_attribute_use_the_feature_semantic_evolution():
    from proto_db.catalog.atoms import Expression
    attribute = Attribute(name="title", kind="field", value_type="str", aliases=("label",))
    plain = Attribute(name="label", kind="field", value_type="str")
    migration = Migration(op="rename", state="declared", **{"from": plain, "to": attribute},
                          conversion=Expression(ast=["attr", "label"]))
    assert migration._record_features() == frozenset({"semantic_evolution"})
    assert attribute._record_features() == frozenset({"catalog", "semantic_evolution"})
    assert plain._record_features() == frozenset({"catalog"})
    for record, features in ((migration, {"semantic_evolution"}), (attribute, {"catalog", "semantic_evolution"}),
                             (plain, {"catalog"})):
        payload = {"t": type_tag(type(record).__type_name__), "oid": b"0" * 16,
                   "s": {name: 0 for name in record._state()}}
        assert fmt.payload_features(payload) == features
        assert fmt.atom_version(payload, features) == (8 if "semantic_evolution" in features else 6)
    with pytest.raises(ProtoValidationError):
        Migration(op="merge", state="declared")
    with pytest.raises(ProtoValidationError):
        Migration(op="rename", state="done")


def test_a_version_7_reader_refuses_a_space_with_a_migration(tmp_path):
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory), create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_qty"))
        renamed(db, "acme.inv.Item.label", "title")
        tr = db.new_transaction()
        statement, *_ = [record for _, record in tr.get_root_object(STATEMENTS_ROOT).items()
                       if isinstance(record._state().get("value"), Migration)]
        value = statement._state()["value"]
        payload = value.context.storage.get_atom(value.atom_pointer)
        assert fmt.payload_features(payload) == {"semantic_evolution"}
        tr.abort()
    finally:
        space.close()
    data = (directory / "space.root").read_bytes()
    assert fmt.decode_root(data).version == 8
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        with pytest.raises(ProtoNotSupportedError):
            FileStorage(str(directory), create=True).read_root()
