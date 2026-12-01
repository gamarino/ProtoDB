"""Invariants of relationships (Task 22c fix round 2; decision D84): a rule the model calls structural is enforced on
relationship atoms exactly as on entities.

Catches: a structural invariant on a relationship that ``relate`` lets a violating atom past; an atom related before
an install in the same transaction that the commit does not check against the invariant the install adds; an install
that adds a structural invariant to a relationship with stored atoms without auditing them, or that a concurrent
violating ``relate`` slips past (P5); an invariant through a role into another entity accepted on a relationship; a
``warned`` or ``audited`` relationship rule presented as checked when no commit checks it.
"""
from __future__ import annotations

import pytest

from proto_db.errors import ProtoConflictError, ProtoConstraintError, ProtoNotSupportedError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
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


def test_a_checked_level_on_a_relationship_is_refused_at_composition(base):
    """A ``warned`` or ``audited`` rule is checked at commit on entities only: on a relationship no commit would check
    it, so a writer refuses to compose it rather than present it as checked."""
    with pytest.raises(ProtoNotSupportedError, match="relationship"):
        base.run(lambda tr: tr.install_module("acme_rel_warned"))


def test_a_relationship_invariant_through_a_role_into_another_entity_is_refused_at_composition(base):
    with pytest.raises(ProtoNotSupportedError, match="through a role, into another entity"):
        base.run(lambda tr: tr.install_module("acme_rel_far"))
