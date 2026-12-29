"""The ER and UML additions of phase 7 (spec section 11; Task 20; D84): multiplicity bounds, named enumerations
(the ``Enumeration`` record, alias 39), abstract and complete types and disjoint generalization.

Catches: a bound that a commit does not check, or that the verbalization does not say; an enforced enumeration that
lets an undeclared value in, or an operational one that refuses it; an abstract or complete type with a direct
instance, created or reclassified; a reclassification between disjoint types; a type under two disjoint types; an
enumeration that two modules declare differently, or named like a type (E3); a record that carries the additions
without the format-8 feature (a reader of format 7 would misread it instead of refusing it); a later install, a data
module or a migration that makes the model stricter on stored data without the audit of a ``tighten`` (spec section
6.4), including one that a concurrent write would slip past (P5); a structural invariant a later install adds while a
stored entity violates it (Task 22c).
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
from proto_db.refusals import coded
from proto_db.semantic import Enum, Field, Relation, semantic
from proto_db.semantic.verbalize import verbalize
from proto_db.storage import format as fmt
from proto_db.storage.memory import MemoryStorage
from proto_db.values import MutableObject
from tests.support.semantic_statements import ann, installed_by_an_earlier_writer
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
    space = ObjectSpace(FileStorage(str(directory), create=True), modules_mapping=MAPPING)
    try:
        space.new_database("db").run(lambda tr: tr.install_module("acme_uml"))
    finally:
        space.close()
    assert fmt.decode_root((directory / "space.root").read_bytes()).version == 8
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7})):
        with pytest.raises(ProtoNotSupportedError):
            FileStorage(str(directory), create=True).read_root()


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


# -- an install that adds a structural invariant to a stored type audits the stored entities (Task 22c) -------------
# The model would call the rule structural while a stored entity violates it: the invariant is evaluated over the
# stored entities at install_module call time (outside every lock), and the install is refused while one violates it.

def wheel(db, size):
    return db.run(lambda tr: semantic(tr).create("acme.uml.Wheel", size=size))


def constraint_of(db, type_name: str, name: str) -> dict:
    return next(c for c in catalog(db)["entities"][type_name].get("constraints", ()) if c["name"] == name)


def test_an_install_adding_a_structural_invariant_is_refused_over_a_stored_violator(uml):
    wheel(uml, 2)
    flat = wheel(uml, 0)
    with pytest.raises(ProtoValidationError, match="1 stored entity does not satisfy") as refused:
        uml.run(lambda tr: tr.install_module("acme_uml_positive"))
    message = str(refused.value)
    assert "the structural invariant 'size_positive'" in message and flat.name in message
    assert "level 'warned' or 'audited'" in message and "promote('acme.uml.Wheel.size_positive'" in message
    assert "acme_uml_positive" not in uml.new_transaction().installed_modules()


def test_the_refusal_counts_every_violator(uml):
    for size in (0, -1, 3):
        wheel(uml, size)
    with pytest.raises(ProtoValidationError, match="2 stored entities do not satisfy"):
        uml.run(lambda tr: tr.install_module("acme_uml_positive"))


def test_an_install_adding_a_structural_invariant_is_accepted_over_conforming_entities(uml):
    wheel(uml, 1)
    wheel(uml, 2)
    uml.run(lambda tr: tr.install_module("acme_uml_positive"))
    assert constraint_of(uml, "acme.uml.Wheel", "size_positive").get("enforced", True) is not False
    with pytest.raises(ProtoConstraintError):
        wheel(uml, 0)


def test_the_audit_reads_a_default_the_same_install_adds(uml):
    wheel(uml, 1)                                    # no rating stored: the default 3 the install adds holds
    uml.run(lambda tr: tr.install_module("acme_uml_rated"))
    assert "acme_uml_rated" in uml.new_transaction().installed_modules()


def test_a_concurrent_violating_write_conflicts_the_install_of_an_invariant(uml):
    wheel(uml, 1)
    installing = uml.new_transaction()
    installing.install_module("acme_uml_positive")
    wheel(uml, 0)
    with pytest.raises(ProtoConflictError):
        installing.commit()
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        uml.run(lambda tr: tr.install_module("acme_uml_positive"))


def test_a_concurrent_write_that_breaks_a_stored_entity_conflicts_the_install(uml):
    stored = wheel(uml, 1)
    installing = uml.new_transaction()
    installing.install_module("acme_uml_positive")
    uml.run(lambda tr: semantic(tr).update(stored, size=0))
    with pytest.raises(ProtoConflictError):
        installing.commit()


def test_an_entity_written_before_the_install_in_its_transaction_meets_the_added_invariant(uml):
    def create_then_install(tr):
        semantic(tr).create("acme.uml.Wheel", size=0)
        tr.install_module("acme_uml_positive")
    with pytest.raises(ProtoConstraintError) as refused:
        uml.run(create_then_install)
    assert refused.value.constraint == "size_positive"          # an invariant is named by its name
    assert "acme_uml_positive" not in uml.new_transaction().installed_modules()

    def install_then_create(tr):
        tr.install_module("acme_uml_positive")
        semantic(tr).create("acme.uml.Wheel", size=0)
    with pytest.raises(ProtoConstraintError):
        uml.run(install_then_create)

    def create_conforming_then_install(tr):
        semantic(tr).create("acme.uml.Wheel", size=4)
        tr.install_module("acme_uml_positive")
    uml.run(create_conforming_then_install)


def test_the_audited_way_installs_the_rule_operational_fixes_the_data_and_promotes_it(uml):
    flat = wheel(uml, 0)
    uml.run(lambda tr: tr.install_module("acme_uml_positive_audited"))     # operational: no install audit
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(uml, "acme.uml.Wheel.size_positive", None)
    uml.run(lambda tr: semantic(tr).update(flat, size=5))
    promote(uml, "acme.uml.Wheel.size_positive", None)
    assert constraint_of(uml, "acme.uml.Wheel", "size_positive").get("enforced", True) is not False
    with pytest.raises(ProtoConstraintError):
        wheel(uml, 0)


def test_an_invariant_over_an_aggregate_the_same_install_adds_is_refused_without_claiming_violators(uml):
    """The stored teams hold no value of the maintained aggregate the install adds, so the audit cannot evaluate the
    invariant over them: the refusal says so, never that they violate it, and gives the two-step path."""
    two_players(uml)
    with pytest.raises(ProtoValidationError) as refused:
        uml.run(lambda tr: tr.install_module("acme_uml_counted"))
    message = str(refused.value)
    assert "reads the maintained aggregate 'roster' that the same install adds" in message
    assert "1 stored entity holds no value of it yet" in message and "not satisfy" not in message
    assert "promote('acme.uml.Team.staffed'" in message
    uml.run(lambda tr: tr.install_module("acme_uml_counted_audited"))        # the two-step path
    promote(uml, "acme.uml.Team.staffed", None)
    assert constraint_of(uml, "acme.uml.Team", "staffed").get("enforced", True) is not False


def test_an_invariant_over_an_aggregate_the_same_install_adds_installs_over_a_type_without_entities(uml):
    uml.run(lambda tr: tr.install_module("acme_uml_counted"))


def test_a_stored_violator_of_a_subtype_refuses_the_install(uml):
    """The audit covers the type family: an invariant added to a supertype is evaluated on its subtypes' entities."""
    uml.run(lambda tr: semantic(tr).create("acme.uml.Truck", name=""))
    with pytest.raises(ProtoValidationError, match="1 stored entity does not satisfy"):
        uml.run(lambda tr: tr.install_module("acme_uml_named"))
    uml.run(lambda tr: semantic(tr).create("acme.uml.Car", name="ok"))


def test_an_invariant_whose_evaluation_is_refused_counts_the_entity_as_a_violator(space):
    """A wheel whose size is a text (stored under a catalog an earlier writer installed, whose value types are
    described only, Task 22e): comparing it with a number is refused by the expression language, so the entity is not
    shown to satisfy the rule and the install is refused; so is a wheel without a size (a missing operand is not
    true)."""
    uml = space.new_database("uml")
    installed_by_an_earlier_writer(uml, "acme_uml")
    uml.run(lambda tr: semantic(tr).create("acme.uml.Wheel", size="big"))
    with pytest.raises(ProtoValidationError, match="1 stored entity does not satisfy"):
        uml.run(lambda tr: tr.install_module("acme_uml_positive"))
    uml.run(lambda tr: semantic(tr).create("acme.uml.Wheel"))
    with pytest.raises(ProtoValidationError, match="2 stored entities do not satisfy"):
        uml.run(lambda tr: tr.install_module("acme_uml_positive"))


def promote(db, subject, to):
    return db.run(lambda tr: semantic(tr).promote(subject, reason="audited", to=to), attribution=ann)


def test_a_type_becomes_abstract_only_without_direct_instances(uml):
    vehicle = uml.run(lambda tr: semantic(tr).create("acme.uml.Vehicle", name="v"))
    with pytest.raises(ProtoValidationError, match="1 violator") as caught:
        promote(uml, "acme.uml.Vehicle", {"abstract": True})
    assert coded(caught.value) == "rule.promotion_refused"         # a tighten has the promotion's code (D142)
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


# == relationship keys and lifecycles (Task 21) =====================================================================

def line(tr, cells, product: str):
    """A line of the ERP's first order for the product ``cells[product]``, in the transaction ``tr``."""
    return semantic(tr).relate("erp.OrderLine", order=MutableObject(cells["order"]),
                               product=MutableObject(cells[product]), quantity=Decimal(1),
                               agreed_price=Decimal("9.50"))


def two_lines_same_product(tr, cells):
    line(tr, cells, "widget")
    line(tr, cells, "widget")


# -- the brief's tests ---------------------------------------------------------------------------------------------

def test_a_relationship_key_refuses_a_second_line_for_one_product(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError, match="order, product"):
        erp_db.run(lambda tr: two_lines_same_product(tr, erp_cells))


def test_a_lifecycle_refuses_an_undeclared_transition(erp_db, erp_cells):
    order = MutableObject(erp_cells["order"])
    erp_db.run(lambda tr: semantic(tr).update(order, state="X"))
    with pytest.raises(ProtoConstraintError, match="X -> A"):
        erp_db.run(lambda tr: semantic(tr).update(order, state="A"))


def test_a_lifecycle_allows_a_declared_transition(erp_db, erp_cells):
    order = MutableObject(erp_cells["order"])
    erp_db.run(lambda tr: semantic(tr).update(order, state="H"))
    assert semantic(erp_db.new_transaction()).get(order).state == "H"


# -- relationship keys -----------------------------------------------------------------------------------------------

def test_a_relationship_key_refuses_a_line_for_a_product_the_order_holds(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError) as caught:
        erp_db.run(lambda tr: line(tr, erp_cells, "gadget"))         # order 1 holds a gadget line already
    error = caught.value
    assert (error.constraint, error.entity) == ("erp.OrderLine.key", erp_cells["order"])
    assert "sales order 1" in str(error) and "gadget" not in str(error)


def test_a_relationship_key_is_unique_per_owner_only(erp_db, erp_cells):
    erp_db.run(lambda tr: line(tr, erp_cells, "widget"))
    lines = semantic(erp_db.new_transaction()).get(MutableObject(erp_cells["order"])).lines
    assert sorted(line.product.name for line in lines) == ["gadget", "gizmo", "widget"]


def test_a_new_order_with_two_lines_for_one_product_is_refused(erp_db, erp_cells):
    def order(tr):
        s = semantic(tr)
        first = s.get(MutableObject(erp_cells["order"]))
        new = s.create("erp.SalesOrder", number=901, **{end: getattr(first, end).entity for end in (
            "customer", "contact", "opportunity", "business_unit")})
        for _ in range(2):
            s.relate("erp.OrderLine", order=new, product=MutableObject(erp_cells["widget"]), quantity=Decimal(1),
                     agreed_price=Decimal(1))
    with pytest.raises(ProtoConstraintError, match="order, product"):
        erp_db.run(order)


@pytest.fixture
def lc(space):
    database = space.new_database("lc")
    database.run(lambda tr: tr.install_module("acme_lc"))
    return database


def basket_with(db, kind: str, fruits: list, **fields):
    """A basket with one ``kind`` atom (``acme.lc.Item`` or ``acme.lc.Slot``) per fruit name of ``fruits``; each Slot
    at the position its index gives unless ``fields`` names one."""
    def build(tr):
        s = semantic(tr)
        basket = s.create("acme.lc.Basket", label="b")
        for i, name in enumerate(fruits):
            fruit = s.create("acme.lc.Fruit", name=name)
            extra = {"position": fields.get("position", i)} if kind == "acme.lc.Slot" else {}
            s.relate(kind, basket=basket, fruit=fruit, **extra)
        return basket
    return db.run(build)


def test_a_key_with_a_field_refuses_one_position_twice(lc):
    basket_with(lc, "acme.lc.Slot", ["apple", "pear"])
    with pytest.raises(ProtoConstraintError, match="basket, position") as caught:
        basket_with(lc, "acme.lc.Slot", ["apple", "pear"], position=3)
    assert caught.value.constraint == "acme.lc.Slot.key"


def test_a_relationship_without_a_key_takes_duplicates(lc):
    basket = basket_with(lc, "acme.lc.Item", ["apple"])
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    assert len(list(semantic(lc.new_transaction()).get(basket).items)) == 2


def module_items(**slot) -> dict:
    """The Module items of a relationship ``x.Slot`` (roles ``basket``, with the inverse ``slots`` on ``x.Basket``,
    and ``fruit``; fields ``position`` and the computed ``twice``) with the entity-level fields ``slot``."""
    basket = {"module": "m", "extends": "x.Basket",
              "elements": [{"name": "label", "kind": "field", "value_type": "str"}]}
    fruit = {"module": "m", "extends": "x.Fruit", "elements": [{"name": "name", "kind": "field", "value_type": "str"}]}
    relationship = {"module": "m", "extends": "x.Slot", "entity": {"kind": "relationship", **slot}, "elements": [
        {"name": "basket", "target": "x.Basket", "inverse": "slots", "cardinality": "one",
         "inverse_cardinality": "many", "participant": True},
        {"name": "fruit", "target": "x.Fruit", "cardinality": "one", "participant": True},
        {"name": "position", "kind": "field", "value_type": "int"},
        {"name": "twice", "kind": "computed", "expression": {"ast": ["*", ["attr", "position"], ["const", 2]]}}]}
    return {"base": {"name": "base", "version": "1"},
            "m": {"name": "m", "version": "1", "extensions": [basket, fruit, relationship]}}


@pytest.mark.parametrize("key, problem", [
    (["position", "basket"], "first"), (["fruit", "basket"], "inverse"), (["basket", "colour"], "colour"),
    (["basket", "twice"], "twice"), (["basket", "basket"], "twice in")])
def test_a_malformed_relationship_key_is_refused_by_the_composition(key, problem):
    from proto_db.semantic.compose import compose_modules
    with pytest.raises(ProtoValidationError, match=problem):
        compose_modules(module_items(key=key))


def test_a_relationship_key_composes():
    from proto_db.semantic.compose import compose_modules
    assert compose_modules(module_items(key=["basket", "position"]))["entities"]["x.Slot"]["key"] == [
        "basket", "position"]


def test_an_install_adding_a_key_is_refused_over_stored_duplicates(lc):
    basket = basket_with(lc, "acme.lc.Item", ["apple"])
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        lc.run(lambda tr: tr.install_module("acme_lc_key"))


def test_an_install_adding_a_key_is_accepted_over_unique_atoms_and_then_enforced(lc):
    basket = basket_with(lc, "acme.lc.Item", ["apple", "pear"])
    lc.run(lambda tr: tr.install_module("acme_lc_key"))
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity
    with pytest.raises(ProtoConstraintError, match="basket, fruit"):
        lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))


def test_a_concurrent_duplicate_conflicts_the_install_adding_the_key(lc):
    basket = basket_with(lc, "acme.lc.Item", ["apple"])
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity
    installing = lc.new_transaction()
    installing.install_module("acme_lc_key")
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    with pytest.raises(ProtoConflictError):
        installing.commit()
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        lc.run(lambda tr: tr.install_module("acme_lc_key"))


def test_a_duplicate_written_in_the_installing_transaction_is_refused_at_commit(lc):
    basket = basket_with(lc, "acme.lc.Item", ["apple"])
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity

    def install_and_duplicate(tr):
        tr.install_module("acme_lc_key")
        semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit)
    with pytest.raises(ProtoConstraintError, match="basket, fruit"):
        lc.run(install_and_duplicate)


def test_a_change_of_type_of_a_key_field_is_refused(lc):
    with pytest.raises(ProtoValidationError, match="key"):
        lc.run(lambda tr: semantic(tr).declare_migration("change_type", "acme.lc.Slot.position",
                                                         to={"value_type": "decimal"},
                                                         conversion=["attr", "position"]), attribution=ann)


def test_a_renamed_key_field_keeps_the_key(lc):
    basket = basket_with(lc, "acme.lc.Slot", ["apple"])
    proposal = lc.run(lambda tr: semantic(tr).declare_migration("rename", "acme.lc.Slot.position",
                                                                to={"name": "place"}), attribution=ann)
    lc.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).slots)).fruit.entity
    with pytest.raises(ProtoConstraintError, match=r"\(basket, place\)") as caught:
        lc.run(lambda tr: semantic(tr).relate("acme.lc.Slot", basket=basket, fruit=fruit, place=0))
    assert caught.value.constraint == "acme.lc.Slot.key" and caught.value.values["place"] == 0
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Slot", basket=basket, fruit=fruit, place=1))


# -- a key a catalog stored before keys were enforced --------------------------------------------------------------

def stored_duplicate(lc):
    """A basket whose ``items`` end holds two atoms of one fruit, written while the key of acme.lc.Item is described
    only, and that fruit."""
    installed_by_an_earlier_writer(lc, "acme_lc_key")
    basket = basket_with(lc, "acme.lc.Item", ["apple"])
    fruit = next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    return basket, fruit


def drop_one_item(tr, basket) -> None:
    """Remove the basket's first atom of ``items`` with ``unrelate`` (from every end that holds it): the clean-up of a
    duplicate, a semantic write."""
    s = semantic(tr)
    s.unrelate(next(iter(s.get(basket).items)))


def test_an_upgrade_never_enforces_a_stored_key(lc):
    basket, fruit = stored_duplicate(lc)
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))      # still accepted
    lc.run(lambda tr: tr.install_module("acme_lc_flow"))     # an unrelated install keeps the key described
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    s = semantic(lc.new_transaction())
    item = s.describe("acme.lc.Item")
    assert item["key"] == ["basket", "fruit"] and item["key_level"] == "not_enforced" and "key_enforced" not in item
    assert len(list(s.get(basket).items)) == 4


def test_a_stored_key_is_audited_as_not_enforced(lc):
    basket, _ = stored_duplicate(lc)
    report = lc.run(lambda tr: semantic(tr).audit("acme.lc.Item.key"))
    assert (report["rule"], report["checked"], report["conforming"], report["violators"]) == (
        "acme.lc.Item.key", 1, 0, [basket.name])
    assert semantic(lc.new_transaction()).reports()["acme.lc.Item.key"]["violators"] == [basket.name]


def test_a_stored_key_is_promoted_only_once_its_duplicates_are_resolved(lc):
    basket, fruit = stored_duplicate(lc)

    def promote(tr):
        semantic(tr).promote("acme.lc.Item", reason="one item per fruit", to={"key_enforced": True})
    with pytest.raises(ProtoValidationError, match="1 violator"):
        lc.run(promote, attribution=ann)
    lc.run(lambda tr: drop_one_item(tr, basket))
    lc.run(promote, attribution=ann)
    s = semantic(lc.new_transaction())
    assert s.describe("acme.lc.Item")["key_level"] == "structural"
    with pytest.raises(ProtoValidationError, match="enforced key"):
        lc.run(lambda tr: semantic(tr).audit("acme.lc.Item.key"))
    with pytest.raises(ProtoConstraintError, match="basket, fruit"):
        lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))


def test_a_concurrent_duplicate_conflicts_the_promotion_of_a_key(lc):
    basket, fruit = stored_duplicate(lc)
    lc.run(lambda tr: drop_one_item(tr, basket))
    promoting = lc.new_transaction(attribution=ann)
    semantic(promoting).promote("acme.lc.Item", reason="one item per fruit", to={"key_enforced": True})
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit))
    with pytest.raises(ProtoConflictError):
        promoting.commit()


def test_a_later_module_that_restates_a_stored_key_is_audited(lc):
    basket, _ = stored_duplicate(lc)
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        lc.run(lambda tr: tr.install_module("acme_lc_key_again"))
    lc.run(lambda tr: drop_one_item(tr, basket))
    lc.run(lambda tr: tr.install_module("acme_lc_key_again"))
    assert semantic(lc.new_transaction()).describe("acme.lc.Item")["key_level"] == "structural"


def test_an_install_of_this_revision_marks_its_module_and_enforces_its_keys(lc):
    lc.run(lambda tr: tr.install_module("acme_lc_key"))
    tr = lc.new_transaction()
    stored = tr.get_root_object(SEMANTIC_CATALOG_ROOT)
    module = stored.modules.get_at("acme_lc_key")
    assert module.keys_enforced is True and module._record_features() == {"catalog", "semantic_evolution"}
    assert stored.modules.get_at("acme_lc").keys_enforced is True            # it states the key of acme.lc.Slot
    assert semantic(tr).describe("acme.lc.Item")["key_level"] == "structural"
    tr.abort()


# -- what the key check counts ---------------------------------------------------------------------------------------

def raw_duplicate(lc):
    """A basket whose ``items`` end holds two atoms of one fruit although the key of acme.lc.Item is enforced: the
    second was added by a raw write (``set_mutable``), which the semantic layer does not check."""
    lc.run(lambda tr: tr.install_module("acme_lc_key"))
    basket = basket_with(lc, "acme.lc.Item", ["apple"])

    def duplicate(tr):
        record = tr.get_mutable(basket.name)
        atom = next(iter(record.items.elements()))
        tr.set_mutable(basket.name, record.with_(items=record.items.add(atom.with_(grade="b"))))
    lc.run(duplicate)
    return basket, next(iter(semantic(lc.new_transaction()).get(basket).items)).fruit.entity


def test_a_stored_duplicate_refuses_no_unrelated_commit(lc):
    basket, _ = raw_duplicate(lc)
    pear = lc.run(lambda tr: semantic(tr).create("acme.lc.Fruit", name="pear"))
    lc.run(lambda tr: semantic(tr).relate("acme.lc.Item", basket=basket, fruit=pear))
    lc.run(lambda tr: semantic(tr).update(basket, label="c"))


def test_an_atom_added_beside_a_stored_duplicate_is_refused_even_when_one_is_removed(lc):
    basket, fruit = raw_duplicate(lc)

    def swap(tr):
        drop_one_item(tr, basket)               # the count of the value is back to one...
        semantic(tr).relate("acme.lc.Item", basket=basket, fruit=fruit)    # ...and two again, with a new atom
    with pytest.raises(ProtoConstraintError, match="basket, fruit"):
        lc.run(swap)


def test_an_end_the_commit_did_not_change_is_not_recounted(lc):
    from proto_db.semantic import constraints
    basket, _ = raw_duplicate(lc)
    with mock.patch.object(constraints, "key_token", side_effect=AssertionError("recounted")):
        lc.run(lambda tr: semantic(tr).update(basket, label="c"))


# -- lifecycles ------------------------------------------------------------------------------------------------------

def test_a_final_state_is_left_by_no_write(erp_db, erp_cells):
    order = MutableObject(erp_cells["order"])
    erp_db.run(lambda tr: semantic(tr).update(order, state="C"))
    for state in ("A", "X", None):
        with pytest.raises(ProtoConstraintError) as caught:
            erp_db.run(lambda tr: semantic(tr).update(order, state=state))
        assert caught.value.constraint == "erp.SalesOrder.state.transitions"


def test_writing_the_same_state_is_no_transition(erp_db, erp_cells):
    order = MutableObject(erp_cells["order"])
    erp_db.run(lambda tr: semantic(tr).update(order, state="X"))
    erp_db.run(lambda tr: semantic(tr).update(order, state="X"))


def test_creation_may_set_any_declared_state(lc):
    door = lc.run(lambda tr: semantic(tr).create("acme.lc.Door", state="locked"))
    with pytest.raises(ProtoConstraintError, match="locked -> open"):
        lc.run(lambda tr: semantic(tr).update(door, state="open"))
    lc.run(lambda tr: semantic(tr).update(door, state="closed"))


def test_an_intent_meets_the_lifecycle(lc):
    door = lc.run(lambda tr: semantic(tr).create("acme.lc.Door", state="locked"))
    with pytest.raises(ProtoConstraintError, match="locked -> open"):
        lc.run(lambda tr: semantic(tr).invoke(door, "force_open"))


def test_a_lifecycle_is_stored_with_the_field_and_described(lc):
    state = element(lc, "acme.lc.Door", "state")
    assert state["transitions"] == {"open": ["closed"], "closed": ["open", "locked"], "locked": ["closed"]}


def test_a_lifecycle_is_verbalized(erp_db):
    assert "Each Sales order's state changes from A to H, X or C, and from H to A or X; X and C are final." in \
        operations.describe(erp_db, "erp.SalesOrder")["verbalization"]


@pytest.mark.parametrize("transitions, problem", [
    ({"A": ["Z"]}, "'Z'"), ({"Z": ["A"]}, "'Z'"), ({"A": []}, "final"), ({"A": ["H", "H"]}, "twice"),
    ({"A": "H"}, "list")])
def test_a_malformed_lifecycle_is_refused(transitions, problem):
    with pytest.raises(ProtoValidationError, match=problem):
        Field(Enum("A", "H"), transitions=transitions)


def test_a_lifecycle_needs_declared_values():
    with pytest.raises(ProtoValidationError, match="Enum"):
        Field(str, transitions={"a": ["b"]})


def test_a_lifecycle_lists_its_states_in_the_order_of_the_values():
    found = Field(Enum("A", "H", "X"), transitions={"H": ["X", "A"], "A": ["H"]}).element("state")["transitions"]
    assert list(found.items()) == [("A", ["H"]), ("H", ["A", "X"])]


def test_an_install_adding_a_lifecycle_over_stored_states_is_accepted_and_enforced(lc):
    gate = lc.run(lambda tr: semantic(tr).create("acme.lc.Gate", state="shut"))
    lc.run(lambda tr: tr.install_module("acme_lc_flow"))
    with pytest.raises(ProtoConstraintError, match="shut -> open"):
        lc.run(lambda tr: semantic(tr).update(gate, state="open"))


def test_a_data_module_cannot_declare_a_lifecycle(lc):
    flow = {"name": "mood", "kind": "field", "value_type": "str", "values": ["a", "b"], "transitions": {"a": ["b"]}}
    with pytest.raises(ProtoValidationError, match="lifecycle"):
        lc.run(lambda tr: semantic(tr).extend("acme.lc.Gate", elements=[flow]), attribution=ann)


def test_the_baseline_describe_shows_no_lifecycle_and_no_relationship_key(erp_db):
    order = operations.describe(erp_db, "erp.SalesOrder", baseline=True)
    assert all("transitions" not in a for a in order["attributes"])
    assert "key" not in operations.describe(erp_db, "erp.OrderLine", baseline=True)
    assert operations.describe(erp_db, "erp.OrderLine")["key"] == ["order", "product"]


# -- the format of keys and lifecycles -------------------------------------------------------------------------------

@pytest.mark.parametrize("tag, state", [
    (29, {"transitions": {"@map": [["A", {"@tup": ["H"]}]]}}),
    (28, {"key": ("order", "product"), "key_enforced": True}),
    (25, {"name": "m", "version": "1", "keys_enforced": True})])
def test_a_record_that_carries_an_enforced_key_or_a_lifecycle_is_version_8(tag, state):
    assert "semantic_evolution" in fmt.payload_features({"t": tag, "s": state})


@pytest.mark.parametrize("tag, state", [(27, {"key": ("name",)}), (28, {"key": ("order", "product")}),
                                        (26, {"entity": {"@map": [["kind", "relationship"],
                                                                  ["key", {"@tup": ["n"]}]]}})])
def test_a_described_key_keeps_its_feature(tag, state):
    assert fmt.payload_features({"t": tag, "s": state}) == {"catalog"}


def test_the_key_and_lifecycle_records_agree_with_the_format(lc):
    from proto_db.catalog import atoms
    tr = lc.new_transaction()
    stored = tr.get_root_object(SEMANTIC_CATALOG_ROOT)
    for type_name, record in stored.entities.items():
        records = [record, *getattr(record, "attributes", ()), *getattr(record, "roles", ())]
        for one in records:
            payload = one.context.storage.get_atom(one.atom_pointer)
            assert fmt.payload_features(payload) == one._record_features(), (type_name, type(one).__name__)
    slot, item = stored.entities.get_at("acme.lc.Slot"), stored.entities.get_at("acme.lc.Item")
    assert slot._record_features() == {"catalog", "semantic_evolution"} and item._record_features() == {"catalog"}
    assert isinstance(slot, atoms.Relationship)
    tr.abort()


def test_describe_states_whether_each_value_list_is_enforced(uml, erp_db):
    """Task 22h, ruling 3: a field with ``values`` states ``values_enforced``, as every stored field states
    ``value_type_enforced``; the baseline's describe never shows it."""
    described = {a["name"]: a for a in semantic(uml.new_transaction()).describe("acme.uml.Ticket")["attributes"]}
    assert described["priority"]["values_enforced"] is True        # the enforced enumeration acme.uml.Priority
    assert described["tag"]["values_enforced"] is False            # a named enumeration that is not enforced
    assert "values_enforced" not in described["note"]               # no values list
    unit = {a["name"]: a for a in semantic(erp_db.new_transaction()).describe("erp.BusinessUnit")["attributes"]}
    assert unit["sales_basis"]["values_enforced"] is False         # an unnamed Enum: described, never checked
    agent = {a["name"]: a for a in operations.describe(uml, "acme.uml.Ticket")["attributes"]}
    assert agent["tag"]["values_enforced"] is False
    baseline = operations.describe(uml, "acme.uml.Ticket", baseline=True)
    assert all("values_enforced" not in a for a in baseline["attributes"])
