"""A module or a data extension never takes the name of a defined concept in force (final review C1; D103).

Catches: an install whose module declares an element named like an accepted defined concept of the type (or of a type
in its hierarchy), which the composition silently let win over the accepted definition, so every consumer of the
name switched from the definition to an empty stored field and a structural rule reading it became stricter over
stored data with no audit; the same through a data extension, which composes before the statements; the race
between an install and the acceptance of the concept (the install composes over the statements current at commit);
a refusal that does not name both sides and the ways out; and a database that already holds such a clash (only a
development build of this branch could write one) refused on open or on a later unrelated install: an upgrade never
makes an old catalog stricter.
"""
from __future__ import annotations

from unittest import mock

import pytest

from proto_db.errors import ProtoValidationError
from proto_db.semantic import migrations, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, accepted_extension, ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ORDER = "acme.sales.Order"
BIG = ["const", True]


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


def _foo(db, type_name: str = ORDER) -> dict | None:
    tr = db.new_transaction()
    try:
        return next((a for a in semantic(tr).describe(type_name)["attributes"] if a["name"] == "foo"), None)
    finally:
        tr.abort()


def _installed(db) -> tuple:
    tr = db.new_transaction()
    try:
        return tuple(tr.installed_modules())
    finally:
        tr.abort()


def test_an_install_that_takes_a_defined_concepts_name_is_refused_naming_both_and_the_ways_out(db):
    concept = accepted(db, "defined_concept", f"{ORDER}.foo", BIG)
    with pytest.raises(ProtoValidationError) as refused:
        db.run(lambda tr: tr.install_module("acme_x_foo"), attribution=ann)
    message = str(refused.value)
    assert "acme_x_foo" in message and f"{ORDER}.foo" in message and concept in message
    assert "retract" in message and "another name" in message
    assert _foo(db)["kind"] == "computed"                  # the accepted definition stays what every consumer reads
    assert "acme_x_foo" not in _installed(db)


def test_a_subtype_a_module_adds_cannot_take_the_name_of_its_supertypes_concept(db):
    accepted(db, "defined_concept", f"{ORDER}.foo", BIG)
    with pytest.raises(ProtoValidationError, match="defined concept"):
        db.run(lambda tr: tr.install_module("acme_a_sub"), attribution=ann)     # FooOrder(Order) declares foo


def test_an_install_racing_the_acceptance_of_the_concept_is_refused_at_commit(db):
    proposal = db.run(lambda tr: semantic(tr).propose("defined_concept", f"{ORDER}.foo", BIG), attribution=ann)
    installing = db.new_transaction(attribution=ann)
    accepting = db.new_transaction(attribution=ann)
    installing.install_module("acme_x_foo")
    semantic(accepting).accept(proposal)
    accepting.commit()
    with pytest.raises(ProtoValidationError, match="defined concept"):
        installing.commit()
    assert _foo(db)["kind"] == "computed" and "acme_x_foo" not in _installed(db)


def _concept(tr) -> str:
    s = semantic(tr)
    return s.accept(s.propose("defined_concept", f"{ORDER}.foo", BIG))


def test_one_transaction_that_accepts_the_concept_then_installs_the_module_is_refused(db):
    """Final re-review residual: the check reads the concepts among the statements the commit composes, this
    transaction's own included, not only the stored catalog's."""
    def both(tr):
        _concept(tr)
        tr.install_module("acme_x_foo")
    with pytest.raises(ProtoValidationError, match="defined concept"):
        db.run(both, attribution=ann)
    assert _foo(db) is None and "acme_x_foo" not in _installed(db)


def test_one_transaction_that_installs_the_module_then_accepts_the_concept_is_refused(db):
    def both(tr):
        tr.install_module("acme_x_foo")
        _concept(tr)
    with pytest.raises(ProtoValidationError, match="not free"):
        db.run(both, attribution=ann)
    assert _foo(db) is None and "acme_x_foo" not in _installed(db)


@pytest.mark.parametrize("concept_first", [True, False])
def test_one_transaction_with_the_concept_and_a_data_extension_of_its_name_is_refused(space, concept_first):
    db = space.new_database("kinds")
    db.run(lambda tr: tr.install_module("acme_qty"))
    elements = [{"name": "foo", "kind": "field", "value_type": "str"}]

    def both(tr):
        s = semantic(tr)
        steps = [lambda: s.accept(s.propose("defined_concept", "acme.kind.Sub.foo", BIG)),
                 lambda: s.accept(s.extend("acme.kind.Base", elements=elements))]
        for step in steps if concept_first else reversed(steps):
            step()
    with pytest.raises(ProtoValidationError, match="defined concept" if concept_first else "not free"):
        db.run(both, attribution=ann)
    assert _foo(db, "acme.kind.Sub") is None


def test_after_the_concept_is_retracted_the_install_goes_through(db):
    concept = accepted(db, "defined_concept", f"{ORDER}.foo", BIG)
    db.run(lambda tr: semantic(tr).retract(concept, reason="the code declares foo now"), attribution=ann)
    db.run(lambda tr: tr.install_module("acme_x_foo"), attribution=ann)
    assert _foo(db)["kind"] == "field"


def test_a_data_extension_of_a_supertype_cannot_take_the_name_of_a_subtypes_concept(space):
    db = space.new_database("kinds")
    db.run(lambda tr: tr.install_module("acme_qty"))
    concept = accepted(db, "defined_concept", "acme.kind.Sub.foo", BIG)
    with pytest.raises(ProtoValidationError) as refused:
        accepted_extension(db, "acme.kind.Base", elements=[{"name": "foo", "kind": "field", "value_type": "str"}])
    message = str(refused.value)
    assert "acme.kind.Sub.foo" in message and concept in message and "retract" in message
    assert _foo(db, "acme.kind.Sub")["kind"] == "computed"


def test_a_database_that_already_holds_the_clash_still_opens_and_installs(db):
    """Only a development build of this branch wrote such a catalog: it keeps composing as it did (the module's
    element wins), and an unrelated install over it is not refused."""
    accepted(db, "defined_concept", f"{ORDER}.foo", BIG)
    with mock.patch.object(migrations, "concept_names", lambda *args: None):
        db.run(lambda tr: tr.install_module("acme_x_foo"), attribution=ann)
    assert _foo(db)["kind"] == "field"
    db.run(lambda tr: tr.install_module("acme_rush"), attribution=ann)
    tr = db.new_transaction()
    try:
        assert semantic(tr).query({"from": ["extent", ORDER], "select": ["foo"]})["rows"] == []
    finally:
        tr.abort()
