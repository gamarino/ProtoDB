"""Invariants of relationships (Task 22c fix round 2; decision D84): a rule the model calls structural is enforced on
relationship atoms exactly as on entities.

Catches: a structural invariant on a relationship that ``relate`` lets a violating atom past; an atom related before
an install in the same transaction that the commit does not check against the invariant the install adds; an install
that adds a structural invariant to a relationship with stored atoms without auditing them, or that a concurrent
violating ``relate`` slips past (P5); an invariant through a role into another entity accepted on a relationship; a
``warned`` or ``audited`` relationship rule presented as checked when no commit checks it, or refused so that an
upgraded writer cannot install; ``unrelate`` of a version read through a migration of its relationship (fix round 4);
a structural relationship invariant of a catalog stored before this enforcement that an upgrade enforces without an
audit, or that no promotion can audit (fix round 4).
"""
from __future__ import annotations

from unittest import mock

import pytest

from proto_db.errors import (ProtoConflictError, ProtoConstraintError, ProtoNotSupportedError, ProtoUserError,
                             ProtoValidationError)
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def rel(space):
    database = space.new_database("rel")
    database.run(lambda tr: tr.install_module("acme_rel"))
    return database


@pytest.fixture
def base(space):
    database = space.new_database("base")
    database.run(lambda tr: tr.install_module("acme_rel_base"))
    return database


def pair(db, item_type="acme.rel.Item", place_type="acme.rel.Place"):
    def make(tr):
        s = semantic(tr)
        return s.create(item_type, name="i"), s.create(place_type, name="p")
    return db.run(make)


def lot(db, good, depot, qty):
    db.run(lambda tr: semantic(tr).relate("acme.rel.Lot", good=good, depot=depot, qty=qty))


def test_relate_refuses_an_atom_that_violates_a_structural_invariant(rel):
    item, place = pair(rel)
    with pytest.raises(ProtoConstraintError, match="The quantity 0 is not positive") as refused:
        rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=0))
    assert refused.value.constraint == "positive_qty"
    rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))


def test_an_atom_cannot_be_updated_so_a_valid_atom_stays_valid(rel):
    item, place = pair(rel)
    atom = rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))
    with pytest.raises(ProtoValidationError, match="no identity"):
        rel.run(lambda tr: semantic(tr).update(atom, qty=0))


def test_describe_and_the_verbalization_call_an_enforced_relationship_rule_structural(rel):
    tr = rel.new_transaction()
    s = semantic(tr)
    [rule] = s.describe("acme.rel.Stock")["constraints"]
    assert "not_enforced" not in rule and "not_checked" not in rule
    assert any("positive_qty (structural)" in line for line in s.verbalization("acme.rel.Stock"))
    tr.abort()


def test_an_install_adding_a_structural_invariant_audits_the_stored_atoms(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 0)
    lot(base, good, depot, 3)
    with pytest.raises(ProtoValidationError, match="1 stored atom does not satisfy") as refused:
        base.run(lambda tr: tr.install_module("acme_rel_positive"))
    assert "the structural invariant 'positive_lot'" in str(refused.value)
    assert "acme_rel_positive" not in base.new_transaction().installed_modules()


def test_an_install_adding_a_structural_invariant_over_conforming_atoms_is_accepted(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 3)
    base.run(lambda tr: tr.install_module("acme_rel_positive"))
    with pytest.raises(ProtoConstraintError):
        lot(base, good, depot, 0)


def test_a_concurrent_violating_relate_conflicts_the_install(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 3)
    installing = base.new_transaction()
    installing.install_module("acme_rel_positive")
    lot(base, good, depot, 0)
    with pytest.raises(ProtoConflictError):
        installing.commit()
    with pytest.raises(ProtoValidationError, match="1 stored atom"):
        base.run(lambda tr: tr.install_module("acme_rel_positive"))


def test_an_atom_related_before_the_install_in_its_transaction_meets_the_added_invariant(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")

    def relate_then_install(tr):
        semantic(tr).relate("acme.rel.Lot", good=good, depot=depot, qty=0)
        tr.install_module("acme_rel_positive")
    with pytest.raises(ProtoConstraintError) as refused:
        base.run(relate_then_install)
    assert refused.value.constraint == "positive_lot"
    assert "acme_rel_positive" not in base.new_transaction().installed_modules()

    def install_then_relate(tr):
        tr.install_module("acme_rel_positive")
        semantic(tr).relate("acme.rel.Lot", good=good, depot=depot, qty=0)
    with pytest.raises(ProtoConstraintError):
        base.run(install_then_relate)


def test_a_relationship_invariant_through_a_role_into_another_entity_is_refused_at_composition(base):
    with pytest.raises(ProtoNotSupportedError, match="through a role, into another entity"):
        base.run(lambda tr: tr.install_module("acme_rel_far"))


# -- unrelate: the semantic way to remove an atom (Task 22c fix round 3) ---------------------------------------------

def stocks(db, item):
    tr = db.new_transaction()
    try:
        found = semantic(tr).get(item).stocks
        return [] if found is None else [atom.qty for atom in found]
    finally:
        tr.abort()


def test_unrelate_removes_an_atom_from_every_end_by_its_version(rel):
    item, place = pair(rel)
    atom = rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))
    rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=5))
    rel.run(lambda tr: semantic(tr).unrelate(atom))
    assert stocks(rel, item) == [5] and stocks(rel, place) == [5]
    with pytest.raises(ProtoValidationError, match="does not hold the atom"):
        rel.run(lambda tr: semantic(tr).unrelate(atom))


def test_unrelate_names_an_atom_by_its_roles_and_fields(rel):
    item, place = pair(rel)
    for qty in (2, 5):
        rel.run(lambda tr, qty=qty: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=qty))
    with pytest.raises(ProtoValidationError, match="2 atoms of 'acme.rel.Stock' match"):
        rel.run(lambda tr: semantic(tr).unrelate("acme.rel.Stock", item=item, place=place))
    rel.run(lambda tr: semantic(tr).unrelate("acme.rel.Stock", item=item, place=place, qty=5))
    assert stocks(rel, item) == [2] and stocks(rel, place) == [2]


def test_unrelate_is_refused_under_a_lower_bound(space):
    """An end ``1..*`` keeps its last atom: the commit refuses the removal, as it refuses an unlink."""
    db = space.new_database("bounded")
    db.run(lambda tr: tr.install_module("acme_rel_bounded"))

    def make(tr):
        s = semantic(tr)
        crate, good = s.create("acme.rel.Crate", name="c"), s.create("acme.rel.Item", name="i")
        s.relate("acme.rel.Packed", crate=crate, item=good)
        return crate, good
    crate, good = db.run(make)
    with pytest.raises(ProtoConstraintError, match="contents"):
        db.run(lambda tr: semantic(tr).unrelate("acme.rel.Packed", crate=crate, item=good))


def test_concurrent_relate_and_unrelate_of_one_owner_conflict(rel):
    item, place = pair(rel)
    atom = rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))
    removing = rel.new_transaction()
    semantic(removing).unrelate(atom)
    rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=7))
    with pytest.raises(ProtoConflictError):
        removing.commit()
    rel.run(lambda tr: semantic(tr).unrelate(atom))                     # the retry reads the new atom too
    assert stocks(rel, item) == [7]


def test_the_refused_install_is_repaired_with_unrelate(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 0)
    lot(base, good, depot, 3)
    with pytest.raises(ProtoValidationError, match="1 stored atom does not satisfy"):
        base.run(lambda tr: tr.install_module("acme_rel_positive"))
    base.run(lambda tr: semantic(tr).unrelate("acme.rel.Lot", good=good, depot=depot, qty=0))
    base.run(lambda tr: tr.install_module("acme_rel_positive"))
    assert "acme_rel_positive" in base.new_transaction().installed_modules()


def test_an_intent_unrelates_through_its_context(rel):
    item, place = pair(rel)
    rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))
    rel.run(lambda tr: semantic(tr).invoke(item, "clear_stock"))
    assert stocks(rel, item) == [] and stocks(rel, place) == []


def test_agents_cannot_unrelate(rel):
    """Agents write only proposals (D81): every mode of the MCP server serves reads, ``check_query`` and ``propose``,
    and the agent operations read through a snapshot, on which ``unrelate`` (and every semantic write) is refused."""
    import asyncio

    from proto_db.agent import operations
    from proto_db.agent.mcp_server import build_server
    item, place = pair(rel)
    atom = rel.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=2))
    served = set()
    for mode in ({}, {"checked": True}, {"raw": True}, {"baseline": True}):
        served |= {tool.name for tool in asyncio.run(build_server(rel, **mode).list_tools())}
    assert served == {"list_entities", "describe", "check_answerable", "query", "check_query", "propose",
                      "impact", "verified_queries", "history"}
    with pytest.raises(ProtoUserError, match="read-only"):
        semantic(operations._snapshot(rel)).unrelate(atom)
    assert stocks(rel, item) == [2]


# -- fix round 4: stable atom identity, and no upgrade makes stored atoms stricter ------------------------------------

def renamed(db):
    """Rename ``acme.rel.Lot.qty`` to ``amount``: every read converts the atoms of ``acme.rel.Lot`` (a new record)."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("rename", "acme.rel.Lot.qty", to={"name": "amount"}),
                      attribution=ann)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def amounts(db, owner):
    tr = db.new_transaction()
    try:
        return sorted(atom.amount for atom in semantic(tr).get(owner).lots or ())
    finally:
        tr.abort()


def test_unrelate_by_version_after_a_rename_of_the_relationship(base):
    """A read converts the atom (a new record): ``unrelate`` names the stored atom the version reads, not the copy."""
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 1)
    lot(base, good, depot, 2)
    renamed(base)

    def drop(tr):
        s = semantic(tr)
        s.unrelate(next(atom for atom in s.get(good).lots if atom.amount == 2))
    base.run(drop)
    assert amounts(base, good) == [1] and amounts(base, depot) == [1]


def test_an_intent_unrelates_atoms_read_through_a_migration(base):
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 1)
    lot(base, good, depot, 2)
    renamed(base)
    base.run(lambda tr: semantic(tr).invoke(good, "clear_lots"))
    assert amounts(base, good) == [] and amounts(base, depot) == []


def installed_before_atom_rules(db, module: str) -> None:
    """Install ``module`` as a writer of the revision before relationship invariants were enforced did: its Module
    item without the enforcement marker, so the structural invariants it states on a relationship are described."""
    from proto_db.semantic import store
    with mock.patch.object(store, "mark_enforcing", lambda item, *args, **kwargs: item):
        db.run(lambda tr: tr.install_module(module))


def promote(db, subject):
    return db.run(lambda tr: semantic(tr).promote(subject, reason="audited"), attribution=ann)


def stock_rule(db):
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        [rule] = s.describe("acme.rel.Stock")["constraints"]
        return rule, s.verbalization("acme.rel.Stock")
    finally:
        tr.abort()


@pytest.fixture
def old(space):
    database = space.new_database("old")
    installed_before_atom_rules(database, "acme_rel")
    return database


def test_an_upgrade_never_enforces_a_stored_relationship_invariant(old):
    item, place = pair(old)
    for qty in (0, -1, 3):          # accepted: the stored rule is described
        old.run(lambda tr, qty=qty: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=qty))
    old.run(lambda tr: tr.install_module("acme_rel_bounded"))       # an unrelated install keeps it described
    old.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=0))
    rule, sentences = stock_rule(old)
    assert "promot" in rule["not_enforced"]
    assert not any("positive_qty (structural)" in line for line in sentences)
    assert sorted(stocks(old, item)) == [-1, 0, 0, 3]


def test_a_stored_relationship_invariant_is_enforced_by_an_audited_promotion(old):
    item, place = pair(old)
    for qty in (0, 3):
        old.run(lambda tr, qty=qty: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=qty))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(old, "acme.rel.Stock.positive_qty")
    old.run(lambda tr: semantic(tr).unrelate("acme.rel.Stock", item=item, place=place, qty=0))
    promote(old, "acme.rel.Stock.positive_qty")
    rule, sentences = stock_rule(old)
    assert "not_enforced" not in rule and any("positive_qty (structural)" in line for line in sentences)
    with pytest.raises(ProtoConstraintError, match="not positive"):
        old.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=0))


def test_a_promotion_binds_the_atoms_its_own_transaction_relates(old):
    item, place = pair(old)

    def promote_then_relate(tr):
        s = semantic(tr)
        s.relate("acme.rel.Stock", item=item, place=place, qty=0)
        s.promote("acme.rel.Stock.positive_qty", reason="audited")
    with pytest.raises(ProtoConstraintError, match="not positive"):
        old.run(promote_then_relate, attribution=ann)


def test_a_concurrent_violating_relate_conflicts_the_promotion(old):
    item, place = pair(old)
    promoting = old.new_transaction(attribution=ann)
    semantic(promoting).promote("acme.rel.Stock.positive_qty", reason="audited")
    old.run(lambda tr: semantic(tr).relate("acme.rel.Stock", item=item, place=place, qty=0))
    with pytest.raises(ProtoConflictError):
        promoting.commit()


def test_a_warned_relationship_rule_reads_as_described_and_a_promotion_audits_it(base):
    """An upgraded writer whose code declares a ``warned`` rule on a relationship opens its database and installs:
    no commit checks the rule, so it reads as described (``not_checked``), until a promotion audits the atoms."""
    base.run(lambda tr: tr.install_module("acme_rel_warned"))
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 0)
    lot(base, good, depot, 2)
    base.run(lambda tr: tr.install_module("acme_rel"))              # an unrelated install is accepted
    tr = base.new_transaction()
    s = semantic(tr)
    [rule] = s.describe("acme.rel.Lot")["constraints"]
    assert "not_checked" in rule and any("warned_lot (described)" in line for line in s.verbalization("acme.rel.Lot"))
    tr.abort()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(base, "acme.rel.Lot.warned_lot")
    base.run(lambda tr: semantic(tr).unrelate("acme.rel.Lot", good=good, depot=depot, qty=0))
    promote(base, "acme.rel.Lot.warned_lot")
    with pytest.raises(ProtoConstraintError, match="warned_lot"):
        lot(base, good, depot, 0)


# -- fix round 5: a restating install is audited -----------------------------------------------------------------------

def test_an_install_restating_a_stored_unmarked_invariant_audits_the_atoms(base):
    """``acme_rel_positive``, stored by an earlier release, holds ``positive_lot`` described; a module that states it
    again is installed by this release, which enforces it: the stored atoms are audited first."""
    installed_before_atom_rules(base, "acme_rel_positive")
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 0)
    lot(base, good, depot, 2)
    with pytest.raises(ProtoValidationError, match="1 stored atom does not satisfy"):
        base.run(lambda tr: tr.install_module("acme_rel_restate"))
    lot(base, good, depot, 0)                                       # still described: the install was refused
    for _ in range(2):
        base.run(lambda tr: semantic(tr).unrelate(
            next(atom for atom in semantic(tr).get(good).lots if atom.qty == 0)))
    base.run(lambda tr: tr.install_module("acme_rel_restate"))
    with pytest.raises(ProtoConstraintError):
        lot(base, good, depot, 0)


def test_a_restating_install_binds_the_atoms_its_transaction_relates(base):
    installed_before_atom_rules(base, "acme_rel_positive")
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")

    def relate_then_install(tr):
        semantic(tr).relate("acme.rel.Lot", good=good, depot=depot, qty=0)
        tr.install_module("acme_rel_restate")
    with pytest.raises(ProtoConstraintError):
        base.run(relate_then_install)


def test_a_concurrent_violating_relate_conflicts_the_restating_install(base):
    installed_before_atom_rules(base, "acme_rel_positive")
    good, depot = pair(base, "acme.rel.Good", "acme.rel.Depot")
    lot(base, good, depot, 2)
    installing = base.new_transaction()
    installing.install_module("acme_rel_restate")
    lot(base, good, depot, 0)
    with pytest.raises(ProtoConflictError):
        installing.commit()


def test_describe_shows_the_level_not_the_enforcement_markers(rel):
    tr = rel.new_transaction()
    try:
        [rule] = semantic(tr).describe("acme.rel.Stock")["constraints"]
        assert "atoms_enforced" not in rule and "invariants_enforced" not in rule
    finally:
        tr.abort()


def test_a_field_named_stored_reads_on_an_atom_version(rel):
    """``Version`` adds no public attribute an atom's field could be named (a field ``stored`` reads its value)."""
    from proto_db.semantic.entities import Version
    assert not hasattr(Version, "stored")
