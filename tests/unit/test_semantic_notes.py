"""Notes: values under names a type does not declare, in a separate namespace (phase 6; spec sections 10.2, 7.1, 7.3
as amended; D82).

Catches: a plain write that starts storing an undeclared name (a typo would become a stored fact); a note that reads
as an attribute (E5: reading an undeclared name keeps returning ``None``); a note stored in the entity's record or in
the catalog's ``ext`` (never interpreted); a note under a name the type, a supertype or a subtype declares, keeps as
an alias or holds retired (a note never shadows a field, and E3 keeps a perennial name out of every namespace a
promotion reads); a note holding a link (a role in disguise); a usage report that counts by anything but type and
name; notes of two entities that conflict, or notes of one entity written concurrently that do not; a note written
against a catalog that declares its name meanwhile (the note write holds the catalog as a precondition); a history
read that sees today's notes; a ``promote_note`` migration that does not convert on read, that converts a record
that already holds the field, that removes the note, whose conversion's result is not of the field's kind, that a
backfill cannot complete, or that a dry run does not report; a promotion of something other than a stored field; an
agent shown a description note of a kind the agent boundary does not know (fail closed).
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.catalog.atoms import NOTES_ROOT, notes_root
from proto_db.errors import ProtoConflictError, ProtoValidationError
from proto_db.semantic import migrations, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, accepted_extension, ann, renamed
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"
SEGMENT = {"name": "segment", "kind": "field", "value_type": "str"}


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


def promoted_note(db, type_name: str, name: str, *, conversion=None) -> str:
    """Declare the migration that promotes the note ``name`` of the entities of ``type_name`` to the field of that
    name, in one commit, and accept it in a second; return the id of the accepted statement."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("promote_note", f"{type_name}.{name}",
                                                                conversion=conversion), attribution=ann)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def read(db):
    return semantic(db.new_transaction())


# -- the brief's cases ------------------------------------------------------------------------------------------

def test_a_plain_write_of_an_undeclared_name_is_still_refused(db, cells):
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).update(cells["bob"], favourite_colour="blue"))


def test_a_note_is_read_through_notes_and_its_name_reads_none(db, cells):
    db.run(lambda tr: semantic(tr).get(cells["bob"]).note("favourite_colour", "blue"))
    v = semantic(db.new_transaction()).get(cells["bob"])
    assert v.notes() == {"favourite_colour": "blue"} and v.favourite_colour is None


def test_notes_never_touch_the_record_or_ext(db, cells):
    before = semantic(db.new_transaction()).get(cells["bob"]).record.atom_pointer
    db.run(lambda tr: semantic(tr).note(cells["bob"], "favourite_colour", "blue"))
    assert semantic(db.new_transaction()).get(cells["bob"]).record.atom_pointer == before


def test_notes_never_touch_the_catalog(db, cells):
    before = read(db).catalog()
    db.run(lambda tr: semantic(tr).note(cells["bob"], "favourite_colour", "blue"))
    after = read(db).catalog()
    assert after == before and "favourite_colour" not in repr(after)       # no element, no ext


def test_removing_a_note_that_does_not_exist_creates_no_root(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", None))
    tr = db.new_transaction()
    try:
        assert notes_root(tr._objects) is None
    finally:
        tr.abort()


def test_notes_usage_counts_by_type_and_name(db, cells):
    for who in ("bob", "ann"):
        db.run(lambda tr, h=cells[who]: semantic(tr).note(h, "favourite_colour", "blue"))
    assert semantic(db.new_transaction()).notes_usage() == {"acme.sales.Customer": {"favourite_colour": 2}}


def test_notes_on_two_entities_do_not_conflict(db, cells):
    # The root exists (a note of another entity): the unit is then each entity's key.  While it does not exist, two
    # first notes conflict (test_two_first_notes_conflict_while_the_root_does_not_exist).
    db.run(lambda tr: semantic(tr).note(cells["company"], "seeded", True))
    a = db.new_transaction()
    semantic(a).note(cells["bob"], "x", 1)
    db.run(lambda tr: semantic(tr).note(cells["ann"], "x", 2))
    a.commit()


def test_a_note_is_promoted_to_a_field_by_a_migration(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "segment", "retail"))
    accepted_extension(db, "acme.sales.Customer", elements=[{"name": "segment", "kind": "field", "value_type": "str"}])
    promoted_note(db, "acme.sales.Customer", "segment")
    assert semantic(db.new_transaction()).get(cells["bob"]).segment == "retail"


# -- the namespace ------------------------------------------------------------------------------------------------

def test_a_declared_name_is_written_as_the_field(db, cells):
    with pytest.raises(ProtoValidationError, match="write the field"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "credit_limit", Decimal("5")))
    with pytest.raises(ProtoValidationError, match="write the field"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "company", "ACME"))      # a role
    with pytest.raises(ProtoValidationError, match="write the field"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "committed", 1))         # a maintained aggregate


def test_a_name_a_migration_made_perennial_is_no_note(db, cells):
    renamed(db, "acme.sales.Customer.credit_limit", "limit")
    with pytest.raises(ProtoValidationError, match="perennial"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "credit_limit", 5))


def test_a_note_name_is_an_identifier(db, cells):
    for name in ("", "_hidden", "two words", 5):
        with pytest.raises(ProtoValidationError, match="identifier"):
            db.run(lambda tr, n=name: semantic(tr).note(cells["bob"], n, 1))


def test_a_note_holds_a_value_not_a_link(db, cells):
    for value in (cells["ann"], [1, cells["ann"]], {"who": cells["ann"]}):
        with pytest.raises(ProtoValidationError, match="role"):
            db.run(lambda tr, v=value: semantic(tr).note(cells["bob"], "buddy", v))
    with pytest.raises(ProtoValidationError, match="role"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "buddy", semantic(tr).get(cells["ann"])))


def test_a_note_set_to_none_is_removed(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", 1))
    db.run(lambda tr: semantic(tr).note(cells["bob"], "y", [1, "two"]))
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", None))
    assert read(db).notes(cells["bob"]) == {"y": [1, "two"]}
    db.run(lambda tr: semantic(tr).note(cells["bob"], "y", None))
    assert read(db).notes(cells["bob"]) == {}
    assert read(db).notes_usage() == {}


def test_a_transaction_reads_its_own_notes_and_a_snapshot_reads_its_version(db, cells):
    def write(tr):
        s = semantic(tr)
        s.note(cells["bob"], "x", 1)
        return s.notes(cells["bob"])
    assert db.run(write) == {"x": 1}
    tr = db.new_transaction()
    first = tr.snapshot_ref
    tr.abort()
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", 2))
    assert semantic(db.snapshot_at(first)).notes(cells["bob"]) == {"x": 1}
    assert semantic(db.snapshot_at(first)).get(cells["bob"]).notes() == {"x": 1}
    assert read(db).notes(cells["bob"]) == {"x": 2}


def test_a_note_through_a_snapshot_is_refused(db, cells):
    tr = db.new_transaction()
    ref = tr.snapshot_ref
    tr.abort()
    from proto_db.errors import ProtoUserError
    with pytest.raises(ProtoUserError):
        semantic(db.snapshot_at(ref)).note(cells["bob"], "x", 1)


def test_version_note_is_a_method_and_an_attribute_named_note_reads_by_item(db, cells):
    v = read(db).get(cells["bob"])
    assert callable(v.note) and callable(v.notes) and v["note"] is None


def test_notes_live_in_their_own_root(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", 1))
    tr = db.new_transaction()
    try:
        table = notes_root(tr._objects)
        assert table.get_at(cells["bob"].name).get_at("x") == 1
        assert tr.get_root_object(NOTES_ROOT) is not None
    finally:
        tr.abort()


def test_notes_usage_filters_by_type(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", 1))
    db.run(lambda tr: semantic(tr).note(cells["company"], "y", 1))
    s = read(db)
    assert s.notes_usage() == {"acme.core.Company": {"y": 1}, CUSTOMER: {"x": 1}}
    assert s.notes_usage(CUSTOMER) == {CUSTOMER: {"x": 1}}
    with pytest.raises(ProtoValidationError):
        s.notes_usage("acme.sales.Nothing")


# -- concurrency (P5: explicit open/commit sequences) -----------------------------------------------------------

def test_notes_of_one_entity_written_concurrently_conflict(db, cells):
    a = db.new_transaction()
    semantic(a).note(cells["bob"], "x", 1)
    db.run(lambda tr: semantic(tr).note(cells["bob"], "y", 2))
    with pytest.raises(ProtoConflictError):
        a.commit()
    assert read(db).notes(cells["bob"]) == {"y": 2}


def test_two_first_notes_conflict_while_the_root_does_not_exist(db, cells):
    # A collection unit cannot be validated on an absent root (R12): the first notes take the root (P-A, as the first
    # audit reports do), and the retry of the loser succeeds.
    a = db.new_transaction()
    semantic(a).note(cells["bob"], "x", 1)
    db.run(lambda tr: semantic(tr).note(cells["ann"], "x", 2))
    with pytest.raises(ProtoConflictError):
        a.commit()
    db.run(lambda tr: semantic(tr).note(cells["bob"], "x", 1))
    assert read(db).notes_usage() == {CUSTOMER: {"x": 2}}


def test_a_note_conflicts_with_the_declaration_of_its_name(db, cells):
    a = db.new_transaction()
    semantic(a).note(cells["bob"], "segment", "retail")       # checked against a catalog without the field
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    with pytest.raises(ProtoConflictError):
        a.commit()
    with pytest.raises(ProtoValidationError, match="write the field"):
        db.run(lambda tr: semantic(tr).note(cells["bob"], "segment", "retail"))


def test_a_read_converted_by_a_note_conflicts_with_a_change_of_the_notes(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "segment", "retail"))
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    promoted_note(db, CUSTOMER, "segment")
    a = db.new_transaction()
    assert semantic(a).get(cells["bob"]).segment == "retail"   # the conversion read the notes: a precondition
    semantic(a).update(cells["bob"], credit_limit=Decimal("900"))
    db.run(lambda tr: semantic(tr).note(cells["bob"], "other", 1))
    with pytest.raises(ProtoConflictError):
        a.commit()


# -- promotion (spec sections 7.1, 7.3 as amended; D82) --------------------------------------------------------------

@pytest.fixture
def noted(db, cells):
    """Bob notes the segment ``retail`` and Ann ``wholesale``; then the field ``segment`` is declared by data."""
    db.run(lambda tr: semantic(tr).note(cells["bob"], "segment", "retail"))
    db.run(lambda tr: semantic(tr).note(cells["ann"], "segment", "wholesale"))
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    return cells


def test_before_the_promotion_the_declared_field_reads_none(db, noted):
    assert read(db).get(noted["bob"]).segment is None


def test_a_record_that_holds_the_field_is_not_converted(db, noted):
    db.run(lambda tr: semantic(tr).update(noted["ann"], segment="online"))
    promoted_note(db, CUSTOMER, "segment")
    s = read(db)
    assert s.get(noted["ann"]).segment == "online" and s.get(noted["bob"]).segment == "retail"


def test_a_field_written_none_after_the_promotion_stays_none(db, noted):
    promoted_note(db, CUSTOMER, "segment")
    db.run(lambda tr: semantic(tr).update(noted["bob"], segment=None))
    assert read(db).get(noted["bob"]).segment is None


def test_a_write_after_the_promotion_stores_the_field_and_keeps_the_note(db, noted):
    promoted_note(db, CUSTOMER, "segment")
    db.run(lambda tr: semantic(tr).update(noted["bob"], credit_limit=Decimal("900")))
    tr = db.new_transaction()
    try:
        assert tr.get_mutable(noted["bob"].name).segment == "retail"         # stored, not converted on read
    finally:
        tr.abort()
    assert read(db).notes(noted["bob"]) == {"segment": "retail"}            # notes are history too


def test_a_backfill_writes_the_field_leaves_the_note_and_completes(db, noted):
    sid = promoted_note(db, CUSTOMER, "segment")
    report = migrations.dry_run(db, sid)
    assert report["converted"] == 2 and not report["failures"]
    assert migrations.backfill(db, sid, attribution=ann)["state"] == "complete"
    tr = db.new_transaction()
    try:
        assert tr.get_mutable(noted["ann"].name).segment == "wholesale"
    finally:
        tr.abort()
    assert read(db).get(noted["ann"]).notes() == {"segment": "wholesale"}
    assert migrations.dry_run(db, sid)["converted"] == 0


def test_a_conversion_reads_the_note_under_its_name(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "visits", 3))
    accepted_extension(db, CUSTOMER, elements=[{"name": "visits", "kind": "field", "value_type": "int"}])
    promoted_note(db, CUSTOMER, "visits", conversion=["*", ["attr", "visits"], ["const", 2]])
    assert read(db).get(cells["bob"]).visits == 6


def test_a_note_of_another_kind_is_refused_on_read_and_reported_by_a_dry_run(db, cells):
    """A stored note of another kind refuses the acceptance (D106), and a dry run of the proposal names it; once the
    entity holds the field, the note no longer converts and the acceptance goes through.  (No note of the field can be
    written after the extension declares it, so the acceptance sees every note the promotion will convert.)"""
    db.run(lambda tr: semantic(tr).note(cells["bob"], "visits", "many"))
    accepted_extension(db, CUSTOMER, elements=[{"name": "visits", "kind": "field", "value_type": "int"}])
    with pytest.raises(ProtoValidationError, match="cannot be accepted.*new kind"):
        promoted_note(db, CUSTOMER, "visits")
    proposal = db.run(lambda tr: semantic(tr).declare_migration("promote_note", f"{CUSTOMER}.visits"),
                      attribution=ann)
    assert [f["cell"] for f in migrations.dry_run(db, proposal)["failures"]] == [cells["bob"].name]
    db.run(lambda tr: semantic(tr).update(cells["bob"], visits=2))
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    assert read(db).get(cells["bob"]).visits == 2


def test_a_promotion_takes_a_stored_field(db, cells):
    for subject in ("acme.sales.Customer.company", "acme.sales.Customer.committed", "acme.sales.Customer",
                    "acme.sales.Customer.nothing"):
        with pytest.raises(ProtoValidationError):
            db.run(lambda tr, s=subject: semantic(tr).declare_migration("promote_note", s), attribution=ann)
    with pytest.raises(ProtoValidationError, match="to"):
        db.run(lambda tr: semantic(tr).declare_migration("promote_note", "acme.sales.Customer.credit_limit",
                                                         to={"name": "x"}), attribution=ann)


def test_a_promotion_conversion_reads_the_note_and_constants_only(db, noted):
    with pytest.raises(ProtoValidationError, match="constants only"):
        db.run(lambda tr: semantic(tr).declare_migration("promote_note", "acme.sales.Customer.segment",
                                                         conversion=["attr", "name"]), attribution=ann)


def test_a_promoted_field_renamed_later_keeps_reading_the_note(db, noted):
    promoted_note(db, CUSTOMER, "segment")
    renamed(db, "acme.sales.Customer.segment", "channel")
    assert read(db).get(noted["bob"]).channel == "retail"


# -- the agent boundary -----------------------------------------------------------------------------------------

def test_an_exemption_from_a_withheld_rule_is_not_shown_to_agents(space):
    database = space.new_database("secret")
    for module in ("acme_sales", "acme_rules", "acme_tighten"):         # credit_limit secret: limit_cap withheld
        database.run(lambda tr, module=module: tr.install_module(module))
    world = _load(database)
    rule = "acme.sales.Customer.limit_cap"
    accepted(database, "rule_exception", rule, (world["bob"].name, "board-approved executive limit"))
    for answer in (operations.describe(database, CUSTOMER), operations.describe(database, CUSTOMER, baseline=True)):
        shown = repr(answer)
        assert world["bob"].name not in shown and "board-approved" not in shown
        assert rule not in answer.get("notes", {})


class _Policy:
    def __init__(self, withheld):
        self.withheld = withheld

    def rule_withheld(self, rule):
        return rule in self.withheld


def test_an_exemption_is_shown_only_when_its_rule_is_not_withheld():
    def notes(policy):
        answer = {"notes": {"T.open": {"rule_exception": [["T#1", "why"]]},
                            "T.secret": {"rule_exception": [["T#2", "why"]]}}}
        return operations._without_query_notes(answer, policy).get("notes", {})
    assert notes(_Policy({"T.secret"})) == {"T.open": {"rule_exception": [["T#1", "why"]]}}
    assert notes(None) == {}                                            # no policy: fail closed


def test_an_unknown_description_note_kind_is_not_shown_to_agents():
    answer = {"type_name": CUSTOMER, "notes": {CUSTOMER: {"scope_note": {"en": "x"}, "verified_query": [{}],
                                                          "a_future_kind": "data"}}}
    assert operations._without_query_notes(answer)["notes"] == {CUSTOMER: {"scope_note": {"en": "x"}}}


# -- a version a role binds (as-of consistency; D82) -------------------------------------------------------------

@pytest.fixture
def erp():
    import sys
    from pathlib import Path
    shared = str(Path(__file__).resolve().parents[2] / "examples" / "tutorial")
    if shared not in sys.path:
        sys.path.insert(0, shared)
    space = ObjectSpace(MemoryStorage())
    try:
        db = space.new_database("erp")
        db.run(lambda tr: tr.install_module("erp_model"))

        def load(tr):
            s = semantic(tr)
            ann_ = s.create("erp.User", login="ann", name="Ann Lee")
            pat = s.create("erp.Person", name="Pat Doe", company="Globex")
            opp = s.create("erp.Opportunity", number=1, title="t", amount=Decimal("1"), owner=ann_, contact=pat)
            return opp, pat
        opp, pat = db.run(load)
        yield db, opp, pat
    finally:
        space.close()


def _declare_and_promote_region(db):
    accepted_extension(db, "erp.Person", elements=[{"name": "region", "kind": "field", "value_type": "str"}])
    promoted_note(db, "erp.Person", "region")


def _bound_region(db, opp):
    """The region of the quote's version-bound recipient, read in Python and by a query: the two must agree."""
    s = read(db)
    quote = next(iter(s.get(opp).quotes))
    rows = s.query({"from": ["via", ["cell", opp.name], "quotes"], "select": ["recipient.region"]})["rows"]
    return quote.recipient.region, rows[0].get("recipient.region")


def test_a_version_bound_before_the_promotion_reads_no_note_on_both_paths(erp):
    db, opp, pat = erp
    db.run(lambda tr: semantic(tr).note(pat, "region", "EMEA"))
    db.run(lambda tr: semantic(tr).relate("erp.Quote", opportunity=opp, recipient=pat, amount=Decimal("1")))
    db.run(lambda tr: semantic(tr).note(pat, "region", "APAC"))
    _declare_and_promote_region(db)
    assert read(db).get(pat).region == "APAC"
    assert _bound_region(db, opp) == (None, None)        # never a later value presented as the bound version's


def test_a_version_bound_after_the_promotion_keeps_the_promoted_value_on_both_paths(erp):
    db, opp, pat = erp
    db.run(lambda tr: semantic(tr).note(pat, "region", "EMEA"))
    _declare_and_promote_region(db)
    db.run(lambda tr: semantic(tr).relate("erp.Quote", opportunity=opp, recipient=pat, amount=Decimal("1")))
    assert _bound_region(db, opp) == ("EMEA", "EMEA")    # the binding stored the converted record
