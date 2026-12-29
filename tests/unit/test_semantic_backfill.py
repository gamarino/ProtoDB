"""Backfill, dry run and the structural migrations (phase 5; evolving semantic model spec sections 7.1, 7.3-7.6;
Task 16; D78).

Catches: a backfill that loses its place when interrupted, rewrites an entity twice or skips one; a batch that
overwrites a concurrent change instead of conflicting and retrying (P5); a batch half applied; a backfill whose state
changes bypass the acceptance policy; a migration moved to ``complete`` while a record of the current version still
holds its ``from`` shape; a dry run that writes anything or records a precondition; an ``attribute_to_role`` that
does not link the target, or links one of another type; a ``relation_to_relationship`` whose old members are not read
as relationship atoms, or whose atoms are stored before a write or a backfill; a ``relax`` that tightens; a
reclassification that changes the entity's identity or links, or moves it above the type of its cell (R260).
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError, ProtoValidationError
from proto_db.semantic import migrations, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import ann, renamed
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ITEM = "acme.inv.Item"


class Interrupted(Exception):
    """Raised by :func:`interrupt_after`: a backfill stopped from outside after a committed batch."""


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
    for name in ("acme_sales", "acme_qty", "acme_migrate"):
        database.run(lambda tr, name=name: tr.install_module(name))
    return database


@pytest.fixture
def cells(db):
    return _load(db)


@pytest.fixture
def items(db):
    """Two items (label ``first`` and ``second``), written before any migration."""
    return db.run(lambda tr: [semantic(tr).create(ITEM, qty=3, label="first"),
                              semantic(tr).create(ITEM, qty=5, label="second")])


@pytest.fixture
def many_items(db):
    """Twenty items, written before any migration."""
    return db.run(lambda tr: [semantic(tr).create(ITEM, qty=i, label=f"item {i}") for i in range(20)])


@pytest.fixture
def items_with_owner_names(db, cells):
    """Two items whose ``owner_name`` holds the cell name of a customer: ``(item, customer cell name)`` pairs."""
    owners = [cells["bob"].name, cells["ann"].name]
    made = db.run(lambda tr: [semantic(tr).create(ITEM, qty=1, owner_name=owner) for owner in owners])
    return list(zip(made, owners))


# -- helpers --------------------------------------------------------------------------------------------------------

def interrupt_after(n: int):
    """An ``on_batch`` callback that raises :class:`Interrupted` after the ``n``-th committed batch."""
    seen = []

    def on_batch(converted: int) -> None:
        seen.append(converted)
        if len(seen) >= n:
            raise Interrupted(f"stopped after {len(seen)} batches")
    return on_batch


def concurrent_update(db, handle):
    """A ``_before_commit`` callback that, the first time it is called, commits a change of ``handle``'s ``title``
    in another transaction: the batch read ``handle`` before, so its commit conflicts and it retries."""
    done = []

    def before_commit() -> None:
        if not done:
            done.append(True)
            db.run(lambda tr: semantic(tr).update(handle, title="concurrent"))
    return before_commit


def declared_and_accepted(db, op: str, subject: str, **kwargs) -> str:
    proposal = db.run(lambda tr: semantic(tr).declare_migration(op, subject, **kwargs), attribution=ann)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def role_migrated(db, subject: str, *, to, conversion) -> str:
    return declared_and_accepted(db, "attribute_to_role", subject, to=to, conversion=conversion)


def relationship_migrated(db) -> str:
    """``acme.sales.Customer.liked`` becomes the relationship ``acme.sales.Liking`` (the role ``customer`` holds
    the customer, ``target`` the product), each atom with ``since`` ``"2026-11-30"``."""
    return declared_and_accepted(db, "relation_to_relationship", "acme.sales.Customer.liked",
                                 to={"relationship": "acme.sales.Liking", "role": "customer", "member": "target"},
                                 conversion={"since": ["const", "2026-11-30"]})


def liked(db, cells) -> None:
    """Bob likes the widget and the gadget (before any migration)."""
    def run(tr):
        s = semantic(tr)
        s.link(cells["bob"], "liked", cells["widget"])
        s.link(cells["bob"], "liked", cells["gadget"])
    db.run(run)


def old_end_targets(db, handle) -> list:
    return [member.entity.name for member in semantic(db.new_transaction()).navigate(handle, "liked")]


def relationship_atoms(db, handle) -> list:
    """The members of ``handle``'s ``liked`` end read through the new role, as dicts of their roles (by cell name)
    and fields."""
    return [{"customer": atom.customer.entity.name, "target": atom.target.entity.name, "since": atom.since}
            for atom in semantic(db.new_transaction()).navigate(handle, "liked")]


def stored_relationship_atoms(db, handle) -> int:
    """How many relationship atoms ``handle``'s stored record holds in ``liked`` (no conversion)."""
    record = raw(db, handle)
    collection = record._own_probe("liked") if record.has_defined_attr("liked") else None
    return 0 if collection is None else sum(1 for e in collection.elements() if not isinstance(e, MutableObject))


def raw(db, handle):
    tr = db.new_transaction()
    try:
        return tr.get_mutable(handle.name if isinstance(handle, MutableObject) else handle)
    finally:
        tr.abort()


def linked_cells(db, cell: str) -> dict:
    """The cells linked to ``cell`` through each of its stored ends, by end name."""
    record = raw(db, cell)
    out = {}
    for name, value in record._state().items():
        if isinstance(value, MutableObject):
            out[name] = [value.name]
        elif hasattr(value, "elements"):
            out[name] = sorted(e.name for e in value.elements() if isinstance(e, MutableObject))
    return out


def type_name_of(record) -> str:
    return type(record).__type_name__


def in_force(db, statement_id: str) -> dict:
    """The value of the migration in force whose chain starts at ``statement_id``."""
    return migrations.in_force_migration(semantic(db.new_transaction())._statement_items()[0], statement_id)["value"]


# -- backfill -------------------------------------------------------------------------------------------------------

def test_an_interrupted_backfill_resumes_and_converges(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(Interrupted):
        migrations.backfill(db, sid, attribution=ann, batch=5, on_batch=interrupt_after(1))
    assert in_force(db, sid)["state"] == "backfilling"
    assert sum(raw(db, h).has_defined_attr("label") for h in many_items) == 15
    assert migrations.backfill(db, sid, attribution=ann, batch=5) == {"converted": 15, "remaining": 0,
                                                                      "state": "complete"}
    assert not any(raw(db, h).has_defined_attr("label") for h in many_items)


def test_a_backfill_is_idempotent(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    assert migrations.backfill(db, sid, attribution=ann) == {"converted": 2, "remaining": 0, "state": "complete"}
    version = db.history()[0].version
    assert migrations.backfill(db, sid, attribution=ann) == {"converted": 0, "remaining": 0, "state": "complete"}
    assert db.history()[0].version == version                       # a complete migration writes nothing again


def test_a_backfill_on_behalf_of_someone_is_refused(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        migrations.backfill(db, sid, attribution={"agent": "bot", "on_behalf_of": "ann"}, batch=5)
    assert all(raw(db, h).has_defined_attr("label") for h in many_items)          # the batch was not half applied


def test_a_backfill_batch_conflicts_with_a_concurrent_change_and_retries(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    result = migrations.backfill(db, sid, attribution=ann, batch=20,
                                 _before_commit=concurrent_update(db, many_items[0]))
    assert result["remaining"] == 0 and semantic(db.new_transaction()).get(many_items[0]).title == "concurrent"


def test_a_backfill_batch_records_its_reads(db, items):
    """A batch transaction left open while another commits a change of an entity it rewrote conflicts (D73)."""
    sid = renamed(db, "acme.inv.Item.label", "title")
    tr = db.new_transaction(attribution=ann)
    migrations.backfill_batch(tr, sid, batch=10)
    db.run(lambda other: semantic(other).update(items[0], title="changed"))
    with pytest.raises(ProtoConflictError):
        tr.commit()
    assert semantic(db.new_transaction()).get(items[0]).title == "changed"


def test_a_migration_is_complete_only_when_nothing_is_left_to_convert(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")

    def complete(tr):
        s = semantic(tr)
        value = next(item for item in s.statements() if item["id"] == sid)["value"]
        return s.replace(sid, {**value, "state": "complete"}, reason="claimed complete")
    with pytest.raises(ProtoValidationError, match="still hold"):
        db.run(complete, attribution=ann)
    db.run(lambda tr: [semantic(tr).update(h, qty=1) for h in items])            # every record converted by a write
    db.run(complete, attribution=ann)
    assert in_force(db, sid)["state"] == "complete"


def test_a_snapshot_before_the_backfill_still_reads_the_old_shape(db, items):
    """History is never rewritten: a version before the backfill holds the old records, which convert on read."""
    sid = renamed(db, "acme.inv.Item.label", "title")
    before = db.history()[0]
    migrations.backfill(db, sid, attribution=ann)
    old = db.snapshot_at(before).get_mutable(items[0].name)
    assert old.has_defined_attr("label")
    assert semantic(db.snapshot_at(before)).get(items[0]).title == "first"


# -- dry run --------------------------------------------------------------------------------------------------------

def test_a_dry_run_writes_nothing(db, items):
    sid = db.run(lambda tr: semantic(tr).declare_migration("rename", "acme.inv.Item.label", to={"name": "title"}))
    version = db.history()[0].version
    report = migrations.dry_run(db, sid)
    assert report["converted"] == 2 and report["failures"] == [] and db.history()[0].version == version
    assert report["version"] == version
    assert {"cell": items[0].name, "before": {"label": "first"}, "after": {"title": "first"}} in report["sample"]


def test_a_dry_run_reports_the_failures(db, items):
    """A conversion whose result no write of the new kind would accept (a text for a decimal; an int would be
    widened, Task 22e) fails on every record; the dry run says so per cell."""
    sid = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.inv.Item.qty", to={"value_type": "decimal"}, conversion=["const", "many"]))
    report = migrations.dry_run(db, sid, sample=1)
    assert report["converted"] == 0 and sorted(f["cell"] for f in report["failures"]) == sorted(
        h.name for h in items)
    assert all("new kind" in f["error"] for f in report["failures"]) and report["sample"] == []


def _retyped_to_text(db, conversion) -> str:
    return db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.inv.Item.qty", to={"value_type": "str"}, conversion=conversion))


def test_a_migration_whose_conversion_fails_is_not_accepted(db, items):
    """A migration is never retracted and a record whose conversion fails is refused on every read, so the acceptance
    audits the conversion over the stored records and refuses it while one fails, naming how many and the way out.
    Nothing is written: every item still reads, by the old kind."""
    sid = _retyped_to_text(db, ["attr", "qty"])                 # gives an int for a text field
    assert len(migrations.dry_run(db, sid)["failures"]) == 2
    version = db.history()[0].version
    with pytest.raises(ProtoValidationError, match=r"cannot be accepted: its conversion fails on 2 of the 2 stored") \
            as refused:
        db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    assert "dry_run" in str(refused.value) and "not a 'str'" in str(refused.value)
    assert db.history()[0].version == version
    tr = db.new_transaction()
    assert sorted(semantic(tr).get(h).qty for h in items) == [3, 5]


def test_a_failing_conversion_is_refused_with_a_code_the_failing_records_and_a_hint(db, items):
    """The refusal an agent (or a person's tool) acts on (D113): a stable code, the migration, the failing records
    and the hint that names migrations.dry_run."""
    from proto_db.agent.operations import refusal
    sid = _retyped_to_text(db, ["attr", "qty"])
    with pytest.raises(ProtoValidationError) as refused:
        db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    shape = refusal(refused.value)
    assert shape["code"] == "migration.conversion_failed" and shape["rule"] == sid
    assert shape["field"] == "acme.inv.Item.qty" and shape["retry"] == "after_change"
    assert sorted(shape["values"]["failing"]) == sorted(h.name for h in items)
    assert shape["values"]["failed"] == 2 and shape["values"]["records"] == 2
    assert "migrations.dry_run" in shape["hint"]
    assert "cannot be accepted" in shape["message"]                 # the prose stays beside the structure


def test_a_migration_whose_conversion_converts_every_record_is_accepted(db, items):
    """The same change of type with a conversion that gives text for every record is accepted and reads converted."""
    sid = _retyped_to_text(db, ["const", "many"])
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    assert semantic(db.new_transaction()).get(items[0]).qty == "many"


def test_a_record_written_before_the_acceptance_conflicts_it(db, items):
    """The audit reads the type's cells through the transaction: a record committed meanwhile in the old shape
    conflicts the acceptance, whose retry audits it too."""
    sid = _retyped_to_text(db, ["const", "many"])
    tr = db.new_transaction(attribution=ann)
    semantic(tr).accept(sid)
    db.run(lambda other: semantic(other).create(ITEM, qty=7, label="late"))
    with pytest.raises(ProtoConflictError):
        tr.commit()


def test_an_earlier_failing_migration_does_not_block_a_later_one(db, items):
    """A record that an earlier migration already fails to convert is not counted against a later one: the later
    migration does not cause the failure, and refusing it would not repair the record."""
    sid = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.inv.Item.qty", to={"value_type": "decimal"}, conversion=["+", ["attr", "qty"], ["const", 0]]))
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    broken = items[0]
    db.run(lambda tr: tr.set_mutable(broken.name, tr.get_mutable(broken.name).with_(qty="abc")))  # raw, old key
    with pytest.raises(ProtoValidationError):
        semantic(db.new_transaction()).get(broken).qty
    later = _retyped_to_text(db, ["const", "many"])
    db.run(lambda tr: semantic(tr).accept(later), attribution=ann)
    assert semantic(db.new_transaction()).get(items[1]).qty == "many"


def test_a_dry_run_as_of_an_earlier_version(db, items):
    before = db.history()[0]
    db.run(lambda tr: semantic(tr).create(ITEM, qty=9, label="later"))
    sid = db.run(lambda tr: semantic(tr).declare_migration("rename", "acme.inv.Item.label", to={"name": "title"}))
    assert migrations.dry_run(db, sid)["converted"] == 3
    assert migrations.dry_run(db, sid, as_of=before)["converted"] == 2


# -- attribute_to_role ------------------------------------------------------------------------------------------------

def test_attribute_to_role_links_the_target(db, items_with_owner_names):
    item, owner_cell = items_with_owner_names[0]
    role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                  conversion=["attr", "owner_name"])
    v = semantic(db.new_transaction()).get(item)
    assert v.owner.entity.name == owner_cell and v.owner.name == "Bob"
    assert raw(db, item).owner_name == owner_cell                     # converted on read; stored unchanged
    with pytest.raises(ProtoValidationError, match="retired"):
        v.owner_name


def test_attribute_to_role_refuses_a_target_of_another_type(db, cells):
    """A stored record naming a cell of another type refuses the acceptance; one written in the old shape after it
    (a raw write) refuses its read."""
    item = db.run(lambda tr: semantic(tr).create(ITEM, qty=1, owner_name=cells["widget"].name))
    with pytest.raises(ProtoValidationError, match="cannot be accepted.*acme.sales.Customer"):
        role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                      conversion=["attr", "owner_name"])
    db.run(lambda tr: tr.set_mutable(item.name, tr.get_mutable(item.name).with_(owner_name=None)))
    role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                  conversion=["attr", "owner_name"])
    db.run(lambda tr: tr.set_mutable(item.name, tr.get_mutable(item.name).with_(owner_name=cells["widget"].name)))
    with pytest.raises(ProtoValidationError, match="acme.sales.Customer"):
        semantic(db.new_transaction()).get(item).owner


def test_attribute_to_role_backfills_and_links_after(db, cells, items_with_owner_names):
    sid = role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                        conversion=["attr", "owner_name"])
    assert migrations.backfill(db, sid, attribution=ann)["remaining"] == 0
    item, owner_cell = items_with_owner_names[0]
    stored = raw(db, item)
    assert stored.owner == MutableObject(owner_cell) and not stored.has_defined_attr("owner_name")
    fresh = db.run(lambda tr: semantic(tr).create(ITEM, qty=2))
    db.run(lambda tr: semantic(tr).link(fresh, "owner", cells["ann"]))
    assert semantic(db.new_transaction()).get(fresh).owner.name == "Ann"


# -- relation_to_relationship -----------------------------------------------------------------------------------------

def test_relation_to_relationship_reads_transient_atoms(db, cells):
    liked(db, cells)
    before = old_end_targets(db, cells["bob"])
    relationship_migrated(db)                       # the old end becomes a Relationship with field `since`
    atoms = relationship_atoms(db, cells["bob"])
    assert sorted(a["target"] for a in atoms) == sorted(before) and {a["since"] for a in atoms} == {"2026-11-30"}
    assert {a["customer"] for a in atoms} == {cells["bob"].name}
    assert stored_relationship_atoms(db, cells["bob"]) == 0         # transient until backfill


def test_relation_to_relationship_backfills_atoms_and_relates_after(db, cells):
    liked(db, cells)
    sid = relationship_migrated(db)
    migrations.backfill(db, sid, attribution=ann)
    assert stored_relationship_atoms(db, cells["bob"]) == 2
    db.run(lambda tr: semantic(tr).relate("acme.sales.Liking", customer=cells["ann"], target=cells["widget"],
                                          since="2026-12-01"))
    assert relationship_atoms(db, cells["ann"]) == [{"customer": cells["ann"].name, "target": cells["widget"].name,
                                                     "since": "2026-12-01"}]


def test_relation_to_relationship_conversion_reads_constants_only(db, cells):
    with pytest.raises(ProtoValidationError, match="constants"):
        db.run(lambda tr: semantic(tr).declare_migration(
            "relation_to_relationship", "acme.sales.Customer.liked",
            to={"relationship": "acme.sales.Liking", "role": "customer", "member": "target"},
            conversion={"since": ["attr", "name"]}), attribution=ann)


# -- relax --------------------------------------------------------------------------------------------------------

def test_relax_makes_a_required_field_optional(db, cells):
    with pytest.raises(ProtoValidationError, match="name"):
        db.run(lambda tr: semantic(tr).create("acme.catalog.Product", list_price=Decimal("1"),
                                              company=cells["company"]))
    declared_and_accepted(db, "relax", "acme.catalog.Product.name", to={"required": False})
    db.run(lambda tr: semantic(tr).create("acme.catalog.Product", list_price=Decimal("1"), company=cells["company"]))


def test_relax_never_tightens(db, cells):
    with pytest.raises(ProtoValidationError, match="looser"):
        db.run(lambda tr: semantic(tr).declare_migration("relax", "acme.inv.Item.label", to={"required": True}),
               attribution=ann)


# -- reclassification -----------------------------------------------------------------------------------------------

def test_reclassify_keeps_identity_and_links(erp_db, erp_cells):
    links = linked_cells(erp_db, erp_cells["company"])
    erp_db.run(lambda tr: semantic(tr).reclassify(MutableObject(erp_cells["company"]), "erp.KeyAccount"))
    v = semantic(erp_db.new_transaction()).get(MutableObject(erp_cells["company"]))
    assert type_name_of(v.record) == "erp.KeyAccount" and linked_cells(erp_db, erp_cells["company"]) == links
    assert v.entity.name == erp_cells["company"] and v.account_manager is None


def test_reclassify_above_the_cell_type_is_refused(erp_db, erp_cells):
    with pytest.raises(ProtoValidationError, match="the cell is named for .*, and holds an entity of that type or one of its subtypes;"):
        erp_db.run(lambda tr: semantic(tr).reclassify(MutableObject(erp_cells["key_account"]), "erp.Party"))


def test_reclassify_back_to_the_cell_type_drops_nothing_held(erp_db, erp_cells):
    """The key account's cell is an ``erp.Company`` cell; its record holds ``account_manager``, which a Company does
    not declare: moving it back would lose that value, so it is refused."""
    with pytest.raises(ProtoValidationError, match="account_manager"):
        erp_db.run(lambda tr: semantic(tr).reclassify(MutableObject(erp_cells["key_account"]), "erp.Company"))


# -- review fixes (fix round 1) ---------------------------------------------------------------------------------------

@pytest.fixture
def rc(space):
    database = space.new_database("rc")
    database.run(lambda tr: tr.install_module("acme_reclass"))
    return database


def still_to_convert(db, statement_id: str) -> list:
    """The cells of the current version the migration still converts, found by reading every cell (no family
    computation): what ``complete`` must never be set over."""
    from proto_db.semantic import migrations as m
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        item = m.in_force_migration(s._statement_items()[0], statement_id)
        names = [n for n in tr.mutable_names() if "#" in n]
        out = []
        for name in names:
            record = tr.get_mutable(name)
            type_name = getattr(type(record), "__type_name__", None)
            if type_name is None or type_name not in s._verified()["entities"]:
                continue
            found = s._migrations(type_name)
            if any(m._same_migration(x, item["value"]) for x in found) and m.pending(
                    record, found, item["value"], s._conversion_reader(MutableObject(name))):
                out.append(name)
        return out
    finally:
        tr.abort()


def test_complete_is_never_set_over_a_record_in_a_cell_of_another_supertype(rc):
    """A ``U`` reclassified as ``S(T, U)`` lives in a ``U`` cell: a migration of ``T.label`` reaches it (Critical 1)."""
    u = rc.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    rc.run(lambda tr: semantic(tr).reclassify(u, "acme.rc.S"))
    rc.run(lambda tr: semantic(tr).update(u, label="hi"))
    t = rc.run(lambda tr: semantic(tr).create("acme.rc.T", label="t1"))
    sid = renamed(rc, "acme.rc.T.label", "title")
    assert sorted(still_to_convert(rc, sid)) == sorted([u.name, t.name])
    assert migrations.dry_run(rc, sid)["converted"] == 2
    assert migrations.backfill(rc, sid, attribution=ann) == {"converted": 2, "remaining": 0, "state": "complete"}
    assert still_to_convert(rc, sid) == []
    assert raw(rc, u).title == "hi" and not raw(rc, u).has_defined_attr("label")


def test_complete_is_never_set_while_a_record_still_needs_conversion(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    migrations.backfill(db, sid, attribution=ann, batch=1, on_batch=lambda n: None)
    assert in_force(db, sid)["state"] == "complete" and still_to_convert(db, sid) == []


def test_a_record_written_in_the_old_shape_during_the_completing_batch_conflicts_it(db, items):
    """The completing batch read the cell names: a cell created before its commit conflicts it, and the retry
    converts the new record too."""
    sid = renamed(db, "acme.inv.Item.label", "title")
    template = raw(db, items[1])

    def before_commit(done=[]):
        if not done:
            done.append(True)
            db.run(lambda tr: tr.new_mutable(f"{ITEM}#{'f' * 32}", template.with_(label="late")))
    assert migrations.backfill(db, sid, attribution=ann, batch=20, _before_commit=before_commit)["converted"] == 3
    assert still_to_convert(db, sid) == [] and raw(db, f"{ITEM}#{'f' * 32}").title == "late"


def test_batches_visit_each_cell_once(db, many_items, monkeypatch):
    """A backfill is linear: each batch resumes after the last cell it processed (Important 2)."""
    seen: dict = {}
    original = migrations.pending

    def counted(record, found, target, reader):
        name = getattr(reader, "entity", None)
        seen[name.name] = seen.get(name.name, 0) + 1
        return original(record, found, target, reader)
    monkeypatch.setattr(migrations, "pending", counted)
    sid = renamed(db, "acme.inv.Item.label", "title")
    migrations.backfill(db, sid, attribution=ann, batch=1)
    # selection at most twice (the look-ahead of the batch before), then the completing transaction's checks
    assert max(seen.values()) <= 4 and sum(seen.values()) <= 4 * len(many_items)


def test_reclassify_refuses_when_a_link_into_the_entity_would_break_its_target(rc):
    co = rc.run(lambda tr: semantic(tr).create("acme.rc.Co", nm="c"))
    rc.run(lambda tr: semantic(tr).reclassify(co, "acme.rc.Key"))
    holder = rc.run(lambda tr: semantic(tr).create("acme.rc.Holder"))
    rc.run(lambda tr: semantic(tr).link(holder, "acct", co))
    with pytest.raises(ProtoValidationError, match="acct"):
        rc.run(lambda tr: semantic(tr).reclassify(co, "acme.rc.Co"))
    rc.run(lambda tr: semantic(tr).unlink(holder, "acct", co))
    rc.run(lambda tr: semantic(tr).reclassify(co, "acme.rc.Co"))
    assert type_name_of(raw(rc, co)) == "acme.rc.Co"


def test_a_link_racing_a_reclassification_conflicts_it(rc):
    """The reclassification read every holder cell (and their names): a link committed before it conflicts it."""
    co = rc.run(lambda tr: semantic(tr).create("acme.rc.Co", nm="c"))
    rc.run(lambda tr: semantic(tr).reclassify(co, "acme.rc.Key"))
    holder = rc.run(lambda tr: semantic(tr).create("acme.rc.Holder"))
    up = rc.new_transaction()
    semantic(up).reclassify(co, "acme.rc.Co")
    rc.run(lambda tr: semantic(tr).link(holder, "acct", co))
    with pytest.raises(ProtoConflictError):
        up.commit()
    assert type_name_of(raw(rc, co)) == "acme.rc.Key"


def test_a_field_turned_into_a_role_is_refused_naming_its_migration(db, items_with_owner_names):
    item, _ = items_with_owner_names[0]
    role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                  conversion=["attr", "owner_name"])
    with pytest.raises(ProtoValidationError, match="'attribute_to_role' migration of acme.inv.Item.owner_name"):
        semantic(db.new_transaction()).get(item).owner_name


def test_a_conversion_never_creates_a_dangling_link(db, cells):
    """A converted cell name that does not exist fails the record's conversion: the acceptance is refused while a
    stored record names one; a record written in the old shape after it (a raw write) makes the backfill refused, and
    nothing of its batch is written (fix round 2)."""
    missing = "acme.sales.Customer#" + "0" * 32
    good = db.run(lambda tr: semantic(tr).create(ITEM, qty=1, owner_name=cells["bob"].name))
    bad = db.run(lambda tr: semantic(tr).create(ITEM, qty=1, owner_name=missing))
    with pytest.raises(ProtoValidationError, match="cannot be accepted: its conversion fails on 1 of the 2"):
        role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                      conversion=["attr", "owner_name"])
    db.run(lambda tr: tr.set_mutable(bad.name, tr.get_mutable(bad.name).with_(owner_name=None)))
    sid = role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                        conversion=["attr", "owner_name"])
    db.run(lambda tr: tr.set_mutable(bad.name, tr.get_mutable(bad.name).with_(owner_name=missing)))
    with pytest.raises(ProtoValidationError, match="does not exist"):
        migrations.backfill(db, sid, attribution=ann)
    assert raw(db, good).owner_name == cells["bob"].name and raw(db, bad).owner_name == missing
    with pytest.raises(ProtoValidationError, match="does not exist"):
        semantic(db.new_transaction()).get(bad).owner
    assert [f["cell"] for f in migrations.dry_run(db, sid)["failures"]] == [bad.name]



def test_a_target_removed_before_the_backfill_blocks_completion_until_the_record_is_repaired(db, cells):
    """An ``attribute_to_role`` whose target cell is removed before the backfill converts its record: the record's
    conversion fails, so every backfill (and the completion it would commit) is refused while it stays; a raw write
    that repairs the stored field (here to nil) lets the backfill complete (D78; Task 24, from Task 16's review)."""
    victim = db.run(lambda tr: semantic(tr).create("acme.sales.Customer", name="Gone",
                                                           credit_limit=Decimal("100"), company=cells["company"]))
    item = db.run(lambda tr: semantic(tr).create(ITEM, qty=1, owner_name=victim.name))
    sid = role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                        conversion=["attr", "owner_name"])
    db.run(lambda tr: tr.remove_mutable(victim.name))
    for _ in range(2):
        with pytest.raises(ProtoValidationError, match="does not exist"):
            migrations.backfill(db, sid, attribution=ann)
    db.run(lambda tr: tr.set_mutable(item.name, tr.get_mutable(item.name).with_(owner_name=None)))
    assert migrations.backfill(db, sid, attribution=ann)["state"] == "complete"
    assert semantic(db.new_transaction()).get(item).owner is None

def test_a_removal_racing_a_converting_batch_conflicts_it(db, cells, items_with_owner_names):
    """The existence of the linked cell is read as a precondition: removing it before the batch commits conflicts
    the batch, so the link is never written dangling."""
    sid = role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                        conversion=["attr", "owner_name"])
    tr = db.new_transaction(attribution=ann)
    migrations.backfill_batch(tr, sid, batch=1)          # one record converted, the migration stays backfilling
    [linked] = [owner for item, owner in items_with_owner_names if tr.get_mutable(item.name).has_defined_attr("owner")]
    db.run(lambda other: other.remove_mutable(linked))
    with pytest.raises(ProtoConflictError):
        tr.commit()
