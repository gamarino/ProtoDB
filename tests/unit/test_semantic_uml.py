"""The ER and UML additions of phase 7 (spec section 11; Task 20; D84): multiplicity bounds, named enumerations
(the ``Enumeration`` record, alias 39), abstract and complete types and disjoint generalization.

Catches: a bound that a commit does not check, or that the verbalization does not say; an enforced enumeration that
lets an undeclared value in, or an operational one that refuses it; an abstract or complete type with a direct
instance, created or reclassified; a reclassification between disjoint types; a type under two disjoint types; an
enumeration that two modules declare differently, or named like a type (E3); a record that carries the additions
without the format-8 feature (a reader of format 7 would misread it instead of refusing it); a later install, a data
module or a migration that makes the model stricter on stored data without the audit of a ``tighten`` (spec section
6.4), including one that a concurrent write would slip past (P5).
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
from unittest import mock

import pytest

from proto_db import FileStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.catalog.atoms import SEMANTIC_CATALOG_ROOT
from proto_db.collections.lists import List
from proto_db.errors import (ProtoConflictError, ProtoConstraintError, ProtoNotSupportedError,
                             ProtoValidationError)
from proto_db.semantic import Enum, Field, Relation, semantic
from proto_db.semantic.verbalize import verbalize
from proto_db.storage import format as fmt
from proto_db.storage.memory import MemoryStorage
from proto_db.values import MutableObject
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(180)]


def delivery_with_packages(tr, cells, count: int):
    """A delivery of the ERP's first order, from its first warehouse, with ``count`` packages, in the transaction
    ``tr``."""
    s = semantic(tr)
    warehouse = MutableObject(next(name for name in tr.mutable_names() if name.startswith("erp.Warehouse#")))
    delivery = s.create("erp.Delivery", date=date(2026, 6, 1), order=MutableObject(cells["order"]),
                        warehouse=warehouse)
    for number in range(1, count + 1):
        s.create("erp.Package", number=number, weight=Decimal("1.5"), delivery=delivery)
    return delivery


@pytest.fixture
def acme_db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        database = space.new_database("acme")
        database.run(lambda tr: tr.install_module("acme_sales"))
        yield database
    finally:
        space.close()


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def uml(space):
    database = space.new_database("uml")
    database.run(lambda tr: tr.install_module("acme_uml"))
    return database


def catalog(db) -> dict:
    return semantic(db.new_transaction()).catalog()


def element(db, type_name: str, name: str) -> dict:
    entity = catalog(db)["entities"][type_name]
    return next(e for e in entity.get("attributes", []) + entity.get("roles", []) if e["name"] == name)


# -- the brief's tests ---------------------------------------------------------------------------------------------

def test_bounds_are_checked_at_commit(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError, match="1..20"):
        erp_db.run(lambda tr: delivery_with_packages(tr, erp_cells, 21))


def test_the_four_cardinalities_stay_valid(acme_db):
    assert {e.get("cardinality") for e in semantic(acme_db.new_transaction()).describe("acme.sales.Order")["attributes"]} >= {"one", "many"}


def test_an_enforced_enumeration_refuses_an_undeclared_value(erp_db, erp_cells):
    with pytest.raises(ProtoValidationError, match="erp.OrderState"):
        erp_db.run(lambda tr: semantic(tr).update(MutableObject(erp_cells["order"]), state="Z"))


def test_an_abstract_type_has_no_direct_instances(erp_db):
    with pytest.raises(ProtoValidationError, match="abstract"):
        erp_db.run(lambda tr: semantic(tr).create("erp.Party", name="x"))


def test_disjoint_types_refuse_reclassification_between_them(erp_db, erp_cells):
    # two disjoint subtypes of the cell's own type, so Task 16's R260 rule allows the move and disjointness refuses it
    with pytest.raises(ProtoValidationError, match="disjoint"):
        erp_db.run(lambda tr: semantic(tr).reclassify(MutableObject(erp_cells["key_account"]), "erp.Distributor"))


def test_bounds_are_verbalized(erp_db):
    assert "Each Delivery has from 1 to 20 packages: a Package." in \
        operations.describe(erp_db, "erp.Delivery")["verbalization"]


# -- multiplicity bounds ---------------------------------------------------------------------------------------------

def test_a_count_within_the_bounds_commits(erp_db, erp_cells):
    delivery = erp_db.run(lambda tr: delivery_with_packages(tr, erp_cells, 20))
    assert len(list(semantic(erp_db.new_transaction()).get(delivery).packages)) == 20


def test_a_lower_bound_refuses_an_end_with_too_few(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError, match="1..20") as caught:
        erp_db.run(lambda tr: delivery_with_packages(tr, erp_cells, 0))
    assert caught.value.constraint == "erp.Delivery.packages.cardinality"


def test_an_order_without_lines_is_refused(erp_db, erp_cells):
    def order(tr):
        s = semantic(tr)
        first = s.get(MutableObject(erp_cells["order"]))
        s.create("erp.SalesOrder", number=900, **{end: getattr(first, end).entity for end in (
            "customer", "contact", "opportunity", "business_unit")})
    with pytest.raises(ProtoConstraintError, match="lines"):
        erp_db.run(order)


def test_a_bound_is_stored_as_both_ends(uml):
    members, team = element(uml, "acme.uml.Team", "members"), element(uml, "acme.uml.Player", "team")
    assert (members["cardinality"], members["inverse_cardinality"]) == ("2..5", "0..1")
    assert (team["cardinality"], team["inverse_cardinality"]) == ("0..1", "2..5")


def test_a_bound_counts_the_members_after_an_unlink(uml):
    def team_of(tr, n):
        s = semantic(tr)
        team = s.create("acme.uml.Team", name="t")
        for i in range(n):
            s.create("acme.uml.Player", name=f"p{i}", team=team)
        return team
    team = uml.run(lambda tr: team_of(tr, 2))
    player = list(semantic(uml.new_transaction()).get(team).members)[0].entity
    with pytest.raises(ProtoConstraintError, match="2..5"):
        uml.run(lambda tr: semantic(tr).unlink(team, "members", player))


@pytest.mark.parametrize("cardinality", ["5..2", "1..1", "0..0", "1..x", "-1..3", "one-to-many-to-one", "2..5-to",
                                         "02..5", "1..* "])
def test_a_malformed_bound_is_refused(cardinality):
    with pytest.raises(ProtoValidationError, match="cardinality"):
        Relation("acme.uml.Wheel", cardinality=cardinality)


@pytest.mark.parametrize("cardinality, ends", [("many-to-2..5", ("2..5", "many")), ("one-to-1..20", ("1..20", "one")),
                                               ("3..*", ("3..*", None)), ("0..4", ("0..4", None)),
                                               ("1..*-to-0..1", ("0..1", "1..*"))])
def test_the_bound_spellings(cardinality, ends):
    relation = Relation("acme.uml.Wheel", cardinality=cardinality, **({"inverse": "x"} if "-to-" in cardinality else {}))
    assert (relation.cardinality, relation.inverse_cardinality) == ends


def test_an_open_bound_is_verbalized(uml):
    sentences = verbalize(catalog(uml), "acme.uml.Team") + verbalize(catalog(uml), "acme.uml.Player")
    assert "Each Team has from 2 to 5 members: a Player." in sentences
    assert "Each Player has at most one team: a Team." in sentences


# -- named enumerations -------------------------------------------------------------------------------------------------

def test_an_enumeration_is_a_named_record_the_fields_name(uml):
    model = catalog(uml)
    assert model["enumerations"]["acme.uml.Priority"] == {
        "name": "acme.uml.Priority", "values": ["low", "high"], "enforced": True,
        "meaning": "How soon a ticket is handled", "provenance": ["acme_uml"]}
    for name in ("priority", "escalation"):
        field = element(uml, "acme.uml.Ticket", name)
        assert field["enumeration"] == "acme.uml.Priority" and field["values"] == ["low", "high"]


def test_describe_enumeration(uml):
    s = semantic(uml.new_transaction())
    assert s.describe_enumeration("acme.uml.Priority") == {
        "name": "acme.uml.Priority", "values": ["low", "high"], "enforced": True,
        "meaning": "How soon a ticket is handled", "level": "structural",
        "fields": ["acme.uml.Ticket.escalation", "acme.uml.Ticket.priority"]}
    assert s.describe_enumeration("acme.uml.Tag")["level"] == "described"
    with pytest.raises(ProtoValidationError, match="no enumeration"):
        s.describe_enumeration("acme.uml.Nope")


def test_an_enforced_enumeration_refuses_at_creation_and_accepts_its_values(uml):
    with pytest.raises(ProtoConstraintError, match="acme.uml.Priority") as caught:
        uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", escalation="urgent"))
    assert caught.value.constraint == "acme.uml.Ticket.escalation.enumeration"
    ticket = uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", priority="high", escalation=None))
    assert semantic(uml.new_transaction()).get(ticket).priority == "high"


def test_an_operational_enumeration_never_refuses(uml):
    ticket = uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="green"))
    assert semantic(uml.new_transaction()).get(ticket).tag == "green"


def test_an_unnamed_enum_is_written_as_before(erp_db):
    unit = element(erp_db, "erp.BusinessUnit", "sales_basis")
    assert "enumeration" not in unit and unit["values"] == ["orders", "invoices"]


def test_an_enforced_enumeration_is_named():
    with pytest.raises(ProtoValidationError, match="named"):
        Enum("a", "b", enforced=True)
    with pytest.raises(ProtoValidationError, match="name"):
        Enum("a", "b", name="Priority")


def test_an_enforced_enumeration_refuses_a_default_outside_it():
    with pytest.raises(ProtoValidationError, match="default"):
        Field(Enum("a", "b", name="x.E", enforced=True), default="c")


def test_two_modules_declare_one_enumeration_alike(uml):
    uml.run(lambda tr: tr.install_module("acme_uml_same_enum"))
    assert catalog(uml)["enumerations"]["acme.uml.Priority"]["provenance"] == ["acme_uml", "acme_uml_same_enum"]
    assert element(uml, "acme.uml.Ticket", "urgency")["enumeration"] == "acme.uml.Priority"


def test_an_enumeration_declared_with_other_values_is_refused(uml):
    with pytest.raises(ProtoValidationError, match="acme.uml.Priority"):
        uml.run(lambda tr: tr.install_module("acme_uml_enum"))


def test_an_enumeration_named_like_a_type_is_refused(uml):
    with pytest.raises(ProtoValidationError, match="acme.uml.Vehicle"):
        uml.run(lambda tr: tr.install_module("acme_uml_clash"))


def test_a_value_meaning_states_what_an_enumeration_value_means(erp_db):
    notes = semantic(erp_db.new_transaction()).describe("erp.SalesOrder")["notes"]
    assert "erp.SalesOrder.state=H" in notes


# -- abstract, complete and disjoint types --------------------------------------------------------------------------

def test_disjointness_is_symmetric_after_composition(erp_db):
    entities = catalog(erp_db)["entities"]
    assert entities["erp.Company"]["disjoint_with"] == ["erp.Individual"]
    assert entities["erp.Individual"]["disjoint_with"] == ["erp.Company"]
    assert entities["erp.KeyAccount"]["disjoint_with"] == ["erp.Distributor"]
    assert entities["erp.Distributor"]["disjoint_with"] == ["erp.KeyAccount"]
    assert entities["erp.Party"]["abstract"] is True and entities["erp.Party"]["complete"] is True


def test_a_complete_type_has_no_direct_instances(uml):
    with pytest.raises(ProtoValidationError, match="complete"):
        uml.run(lambda tr: semantic(tr).create("acme.uml.Shape", label="blob"))
    uml.run(lambda tr: semantic(tr).create("acme.uml.Circle", label="sun"))


def test_reclassification_into_an_abstract_type_is_refused(uml):
    vehicle = uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="v"))
    with pytest.raises(ProtoValidationError, match="abstract"):
        uml.run(lambda tr: semantic(tr).reclassify(vehicle, "acme.uml.Concept"))
    uml.run(lambda tr: semantic(tr).reclassify(vehicle, "acme.uml.Truck"))


def test_a_subtype_of_a_disjoint_type_is_disjoint_too(uml):
    car = uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="c"))
    uml.run(lambda tr: semantic(tr).reclassify(car, "acme.uml.Car"))
    with pytest.raises(ProtoValidationError, match="disjoint"):
        uml.run(lambda tr: semantic(tr).reclassify(car, "acme.uml.Truck"))


def test_a_type_under_two_disjoint_types_is_refused(uml):
    with pytest.raises(ProtoValidationError, match="disjoint"):
        uml.run(lambda tr: tr.install_module("acme_uml_both"))


def test_reclassification_from_company_to_key_account_still_works(erp_db, erp_cells):
    erp_db.run(lambda tr: semantic(tr).reclassify(MutableObject(erp_cells["company"]), "erp.KeyAccount"))


# -- the format ------------------------------------------------------------------------------------------------------

def test_the_enumeration_record_is_alias_39_under_semantic_evolution():
    from proto_db.catalog import Enumeration
    from proto_db.core.atom import BUILTIN_TYPE_ALIASES
    assert BUILTIN_TYPE_ALIASES[39] == "proto_db.catalog.Enumeration"
    assert fmt.SEMANTIC_EVOLUTION_TYPES["proto_db.catalog.Enumeration"] == 39
    assert Enumeration(name="x.E", values=("a",))._record_features() == {"semantic_evolution"}


@pytest.mark.parametrize("tag, state", [
    (24, {"enumerations": 1}), (24, {"code_enumerations": 1}), (25, {"enumerations": ()}), (27, {"abstract": True}), (28, {"complete": True}),
    (27, {"disjoint_with": ("x.Y",)}), (29, {"enumeration": "x.E"}), (30, {"cardinality": "2..5"}),
    (30, {"inverse_cardinality": "1..20"}), (26, {"entity": {"@map": [["abstract", True]]}})])
def test_a_record_that_carries_an_addition_is_version_8(tag, state):
    assert "semantic_evolution" in fmt.payload_features({"t": tag, "s": state})


@pytest.mark.parametrize("tag, state", [(30, {"cardinality": "1..*", "inverse_cardinality": "many"}),
                                        (26, {"entity": {"@map": [["meaning", "m"]]}}), (27, {"type_name": "x.Y"})])
def test_a_record_without_the_additions_keeps_its_feature(tag, state):
    assert fmt.payload_features({"t": tag, "s": state}) == {"catalog"}


def test_the_record_features_agree_with_the_format(uml):
    tr = uml.new_transaction()
    stored = tr.get_root_object(SEMANTIC_CATALOG_ROOT)
    assert stored._record_features() == {"catalog", "semantic_evolution"}
    payload = stored.context.storage.get_atom(stored.atom_pointer)
    assert fmt.payload_features(payload) == {"catalog", "semantic_evolution"}
    tr.abort()


def test_a_version_7_reader_refuses_a_space_with_an_enumeration(tmp_path):
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory)), modules_mapping=MAPPING)
    try:
        space.new_database("db").run(lambda tr: tr.install_module("acme_uml"))
    finally:
        space.close()
    assert fmt.decode_root((directory / "space.root").read_bytes()).version == 8
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        with pytest.raises(ProtoNotSupportedError):
            FileStorage(str(directory)).read_root()


# -- stricter on stored data: only through an audited tighten --------------------------------------------------------

def test_a_later_module_cannot_make_a_stored_type_abstract(uml):
    with pytest.raises(ProtoValidationError, match="tighten"):
        uml.run(lambda tr: tr.install_module("acme_uml_abstract"))


def test_a_later_module_cannot_close_a_stored_field(uml):
    with pytest.raises(ProtoValidationError, match="tighten"):
        uml.run(lambda tr: tr.install_module("acme_uml_closed"))


# -- an install that adds a requirement to a stored type audits the stored entities (fix round 2) -------------------

def test_an_install_adding_a_lower_bound_is_refused_over_a_stored_entity_that_violates_it(uml):
    uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="v"))
    with pytest.raises(ProtoValidationError, match="1 stored entity does not satisfy") as refused:
        uml.run(lambda tr: tr.install_module("acme_uml_bound"))
    assert "promote" in str(refused.value) and "optional" in str(refused.value)
    assert "acme_uml_bound" not in uml.new_transaction().installed_modules()


def test_an_install_adding_a_lower_bound_counts_the_subtypes_entities(uml):
    uml.run(lambda tr: semantic(tr).create("acme.uml.Truck"))
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        uml.run(lambda tr: tr.install_module("acme_uml_bound"))


def test_an_install_adding_a_lower_bound_to_a_type_without_entities_is_accepted(uml):
    uml.run(lambda tr: tr.install_module("acme_uml_bound"))
    assert element(uml, "acme.uml.Vehicle", "wheels")["cardinality"] == "2..*"


def test_an_install_adding_a_lower_bound_is_accepted_over_conforming_entities(uml):
    def vehicle(tr):
        s = semantic(tr)
        v = s.create("acme.uml.Vehicle", name="v")
        tr.set_mutable(v.name, tr.get_mutable(v.name).with_(wheels=List(context=tr).append_last(
            s.create("acme.uml.Wheel", size=1)).append_last(s.create("acme.uml.Wheel", size=2))))
    uml.run(vehicle)
    uml.run(lambda tr: tr.install_module("acme_uml_bound"))
    assert element(uml, "acme.uml.Vehicle", "wheels")["cardinality"] == "2..*"


def test_a_concurrent_violating_write_conflicts_the_auditing_install(uml):
    installing = uml.new_transaction()
    installing.install_module("acme_uml_bound")
    uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="late"))
    with pytest.raises(ProtoConflictError):
        installing.commit()
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        uml.run(lambda tr: tr.install_module("acme_uml_bound"))


def test_an_install_adding_a_required_field_is_audited(uml):
    wheel = uml.run(lambda tr: semantic(tr).create("acme.uml.Wheel", size=1))
    with pytest.raises(ProtoValidationError, match="the required field 'maker'"):
        uml.run(lambda tr: tr.install_module("acme_uml_required"))
    # The stored wheel is given its maker first (an engine write: the field is not declared yet), then it installs.
    uml.run(lambda tr: tr.set_mutable(wheel.name, tr.get_mutable(wheel.name).with_(maker="Acme")))
    uml.run(lambda tr: tr.install_module("acme_uml_required"))
    assert element(uml, "acme.uml.Wheel", "maker")["required"] is True


def test_an_entity_written_in_the_installing_transaction_meets_the_added_required_field(uml):
    def create_then_install(tr):
        semantic(tr).create("acme.uml.Wheel", size=1)
        tr.install_module("acme_uml_required")
    with pytest.raises(ProtoConstraintError) as refused:
        uml.run(create_then_install)
    assert refused.value.constraint == "acme.uml.Wheel.maker.required"
    assert "acme_uml_required" not in uml.new_transaction().installed_modules()

    def install_then_create(tr):
        tr.install_module("acme_uml_required")
        semantic(tr).create("acme.uml.Wheel", size=1, maker="Acme")
    uml.run(install_then_create)


@pytest.mark.parametrize("module, create, constraint", [
    ("acme_uml_bound", ("acme.uml.Vehicle", {"name": "v"}), "acme.uml.Vehicle.wheels.cardinality"),
    ("acme_uml_one", ("acme.uml.Player", {"name": "p"}), "acme.uml.Player.spare.cardinality")])
def test_an_entity_written_in_the_installing_transaction_meets_an_added_end(uml, module, create, constraint):
    def create_then_install(tr):
        semantic(tr).create(create[0], **create[1])
        tr.install_module(module)
    with pytest.raises(ProtoConstraintError) as refused:
        uml.run(create_then_install)
    assert refused.value.constraint == constraint


def test_an_install_adding_a_one_end_is_audited_only_over_stored_entities(uml, space):
    uml.run(lambda tr: semantic(tr).create("acme.uml.Player", name="p"))
    with pytest.raises(ProtoValidationError, match="the end 'spare' of cardinality 'one'"):
        uml.run(lambda tr: tr.install_module("acme_uml_one"))
    fresh = space.new_database("fresh")
    fresh.run(lambda tr: tr.install_module("acme_uml"))
    fresh.run(lambda tr: tr.install_module("acme_uml_one"))      # no stored player: unaffected


def promote(db, subject, to):
    return db.run(lambda tr: semantic(tr).promote(subject, reason="audited", to=to), attribution=ann)


def test_a_type_becomes_abstract_only_without_direct_instances(uml):
    vehicle = uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="v"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Vehicle", {"abstract": True})
    uml.run(lambda tr: semantic(tr).reclassify(vehicle, "acme.uml.Car"))
    promote(uml, "acme.uml.Vehicle", {"abstract": True})
    assert catalog(uml)["entities"]["acme.uml.Vehicle"]["abstract"] is True
    with pytest.raises(ProtoValidationError, match="abstract"):
        uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="w"))


def test_a_type_becomes_complete_through_a_tighten(uml):
    promote(uml, "acme.uml.Player", {"complete": True})
    assert catalog(uml)["entities"]["acme.uml.Player"]["complete"] is True


def test_a_direct_instance_created_in_the_promoting_transaction_is_refused_at_commit(uml):
    def both(tr):
        s = semantic(tr)
        s.create("acme.uml.Vehicle", name="mine")
        s.promote("acme.uml.Vehicle", reason="audited", to={"abstract": True})
    with pytest.raises(ProtoConstraintError, match="abstract"):
        uml.run(both, attribution=ann)


def test_a_concurrent_direct_instance_conflicts_the_promotion(uml):
    promoting = uml.new_transaction(attribution=ann)
    semantic(promoting).promote("acme.uml.Vehicle", reason="audited", to={"abstract": True})
    uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="late"))
    with pytest.raises(ProtoConflictError):
        promoting.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Vehicle", {"abstract": True})


def test_a_write_that_read_the_catalog_before_the_promotion_conflicts(uml):
    writing = uml.new_transaction()
    semantic(writing).create("acme.uml.Vehicle", name="slow")
    promote(uml, "acme.uml.Vehicle", {"abstract": True})
    with pytest.raises(ProtoConflictError):
        writing.commit()
    with pytest.raises(ProtoValidationError, match="abstract"):
        uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="slow"))


def test_a_bound_is_tightened_only_to_a_narrower_one(uml):
    with pytest.raises(ProtoValidationError, match="tighter"):
        promote(uml, "acme.uml.Team.members", {"cardinality": "1..6"})
    promote(uml, "acme.uml.Team.members", {"cardinality": "3..5"})
    members, team = element(uml, "acme.uml.Team", "members"), element(uml, "acme.uml.Player", "team")
    assert members["cardinality"] == "3..5" and team["inverse_cardinality"] == "3..5"


def test_a_bound_tighten_is_refused_while_a_stored_entity_violates_it(uml):
    def team(tr):
        s = semantic(tr)
        t = s.create("acme.uml.Team", name="t")
        for i in range(2):
            s.create("acme.uml.Player", name=f"p{i}", team=t)
    uml.run(team)
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Team.members", {"cardinality": "3..5"})


# -- the acceptance of a declared tighten runs the audit promote runs (fix round 1, C1) -------------------------------

def declare_and_accept(db, subject, to):
    """A ``tighten`` declared in one commit and accepted in a later one: the path that does not go through promote."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("tighten", subject, to=to), attribution=ann)
    return db.run(lambda tr: semantic(tr).accept(proposal, reason="audited"), attribution=ann)


def two_players(db):
    def team(tr):
        s = semantic(tr)
        t = s.create("acme.uml.Team", name="t")
        for i in range(2):
            s.create("acme.uml.Player", name=f"p{i}", team=t)
        return t
    return db.run(team)


def test_accepting_a_declared_bound_tighten_audits_the_bound(uml):
    team = two_players(uml)
    with pytest.raises(ProtoValidationError, match="1 violator"):
        declare_and_accept(uml, "acme.uml.Team.members", {"cardinality": "3..5"})
    assert element(uml, "acme.uml.Team", "members")["cardinality"] == "2..5"
    uml.run(lambda tr: semantic(tr).create("acme.uml.Player", name="p2", team=team))
    declare_and_accept(uml, "acme.uml.Team.members", {"cardinality": "3..5"})
    assert element(uml, "acme.uml.Team", "members")["cardinality"] == "3..5"


def test_accepting_a_declared_required_tighten_audits_the_field(uml):
    ticket = uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        declare_and_accept(uml, "acme.uml.Ticket.note", {"required": True})
    uml.run(lambda tr: semantic(tr).update(ticket, note="seen"))
    declare_and_accept(uml, "acme.uml.Ticket.note", {"required": True})
    assert element(uml, "acme.uml.Ticket", "note")["required"] is True


@pytest.mark.parametrize("key", ["abstract", "complete"])
def test_accepting_a_declared_type_tighten_audits_the_direct_instances(uml, key):
    vehicle = uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="v"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        declare_and_accept(uml, "acme.uml.Vehicle", {key: True})
    uml.run(lambda tr: semantic(tr).reclassify(vehicle, "acme.uml.Truck"))
    declare_and_accept(uml, "acme.uml.Vehicle", {key: True})
    assert catalog(uml)["entities"]["acme.uml.Vehicle"][key] is True


def test_accepting_a_declared_enumeration_tighten_audits_the_values(uml):
    ticket = uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="green"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        declare_and_accept(uml, "acme.uml.Ticket.tag", {"enforced": True})
    uml.run(lambda tr: semantic(tr).update(ticket, tag="blue"))
    declare_and_accept(uml, "acme.uml.Ticket.tag", {"enforced": True})
    assert catalog(uml)["enumerations"]["acme.uml.Tag"]["enforced"] is True


# -- a described enumeration becomes structural through an audited tighten (fix round 1, I1; spec section 6.4) -----

def test_a_described_enumeration_is_promoted_over_conforming_data(uml):
    uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="red"))
    uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag=None))
    assert semantic(uml.new_transaction()).describe_enumeration("acme.uml.Tag")["level"] == "described"
    promote(uml, "acme.uml.Ticket.tag", {"enforced": True})
    found = semantic(uml.new_transaction()).describe_enumeration("acme.uml.Tag")
    assert found["enforced"] is True and found["level"] == "structural"
    model = catalog(uml)
    assert model["code_enumerations"]["acme.uml.Tag"].get("enforced", False) is False   # the code layer is kept
    with pytest.raises(ProtoConstraintError) as refused:
        uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="green"))
    assert refused.value.constraint == "acme.uml.Ticket.tag.enumeration"


def test_a_described_enumeration_is_not_promoted_over_a_violating_value(uml):
    uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="green"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Ticket.tag", {"enforced": True})
    assert catalog(uml)["enumerations"]["acme.uml.Tag"].get("enforced", False) is False


def test_an_enforced_enumeration_is_not_tightened_again(uml):
    with pytest.raises(ProtoValidationError, match="enforced already"):
        promote(uml, "acme.uml.Ticket.priority", {"enforced": True})


def test_a_concurrent_violating_value_conflicts_the_enumeration_promotion(uml):
    promoting = uml.new_transaction(attribution=ann)
    semantic(promoting).promote("acme.uml.Ticket.tag", reason="audited", to={"enforced": True})
    uml.run(lambda tr: semantic(tr).create("acme.uml.Ticket", tag="green"))
    with pytest.raises(ProtoConflictError):
        promoting.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Ticket.tag", {"enforced": True})


def test_a_violating_value_written_in_the_promoting_transaction_is_refused_at_commit(uml):
    def both(tr):
        s = semantic(tr)
        s.create("acme.uml.Ticket", tag="green")
        s.promote("acme.uml.Ticket.tag", reason="audited", to={"enforced": True})
    with pytest.raises(ProtoConstraintError, match="acme.uml.Tag"):
        uml.run(both, attribution=ann)


def test_a_write_that_read_the_catalog_before_the_enumeration_promotion_conflicts(uml):
    writing = uml.new_transaction()
    semantic(writing).create("acme.uml.Ticket", tag="green")
    promote(uml, "acme.uml.Ticket.tag", {"enforced": True})
    with pytest.raises(ProtoConflictError):
        writing.commit()


def test_a_data_module_cannot_add_the_additions(uml):
    for entity in ({"abstract": True}, {"complete": True}, {"disjoint_with": ["acme.uml.Car"]}):
        with pytest.raises(ProtoValidationError, match="descriptive"):
            uml.run(lambda tr: semantic(tr).extend("acme.uml.Vehicle", elements=[], entity=entity), attribution=ann)
    closed = {"name": "colour", "kind": "field", "value_type": "str", "values": ["red"],
              "enumeration": "acme.uml.Tag"}
    with pytest.raises(ProtoValidationError, match="enumeration"):
        uml.run(lambda tr: semantic(tr).extend("acme.uml.Vehicle", elements=[closed]), attribution=ann)
    bounded = {"name": "spare", "target": "acme.uml.Wheel", "cardinality": "0..4"}
    with pytest.raises(ProtoValidationError, match="bound"):
        uml.run(lambda tr: semantic(tr).extend("acme.uml.Vehicle", elements=[bounded]), attribution=ann)


def test_the_baseline_describe_shows_none_of_the_additions(erp_db):
    party = operations.describe(erp_db, "erp.Party", baseline=True)
    assert not {"abstract", "complete", "disjoint_with"} & set(party)
    order = operations.describe(erp_db, "erp.SalesOrder", baseline=True)
    assert all("enumeration" not in a for a in order["attributes"])
    assert operations.describe(erp_db, "erp.Party")["abstract"] is True
