"""The registry modules of the ER and UML additions (phase 7; spec section 11; Task 20; D84): ``acme_uml`` (no
dependencies) and, each depending on it, the later modules whose installs the tests refuse or accept:

- ``acme_uml``: ``acme.uml.Vehicle`` (concrete) with the disjoint subtypes ``acme.uml.Car`` and ``acme.uml.Truck``
  and the abstract subtype ``acme.uml.Concept``; ``acme.uml.Shape``, complete over ``acme.uml.Circle`` and
  ``acme.uml.Square``; ``acme.uml.Team``, whose ``members`` end holds from 2 to 5 ``acme.uml.Player`` (the inverse
  end ``team`` at most one); ``acme.uml.Wheel``; ``acme.uml.Ticket``, whose ``priority`` and ``escalation`` share the
  enforced enumeration ``acme.uml.Priority``, whose ``tag`` names the operational enumeration ``acme.uml.Tag``, and
  whose ``note`` is free text;
- ``acme_uml_abstract``: makes the stored type ``acme.uml.Vehicle`` abstract (stricter on existing data);
- ``acme_uml_enum``: declares ``acme.uml.Priority`` again with other values (a structural disagreement);
- ``acme_uml_same_enum``: declares ``acme.uml.Priority`` again, identically, on a new field (agreement);
- ``acme_uml_closed``: restates the stored field ``note`` with an enforced enumeration (stricter on existing data);
- ``acme_uml_bound``: adds to the stored type ``acme.uml.Vehicle`` an end with a lower bound (audited at install);
- ``acme_uml_required``: adds a required field ``maker`` to the stored type ``acme.uml.Wheel`` (audited at install);
- ``acme_uml_one``: adds an end ``spare`` of cardinality ``one`` to the stored type ``acme.uml.Player`` (audited);
- ``acme_uml_positive``: adds the structural invariant ``size_positive`` (``size > 0``) to the stored type
  ``acme.uml.Wheel`` (its stored entities are audited at install, Task 22c);
- ``acme_uml_positive_audited``: the same rule at the level ``audited`` (operational: installed over any data, then
  promoted);
- ``acme_uml_rated``: adds to ``acme.uml.Wheel`` a field ``rating`` with a default and the structural invariant
  ``rating >= 1`` over it (the audit reads the default the install adds);
- ``acme_uml_counted``: adds to ``acme.uml.Team`` a maintained aggregate ``roster`` (the count of its members) and the
  structural invariant ``roster >= 2`` over it (the stored teams hold no value of the new aggregate yet);
- ``acme_uml_named``: adds the structural invariant ``name != ''`` to the stored supertype ``acme.uml.Vehicle`` (its
  subtypes' entities are audited too);
- ``acme_uml_counted_audited``: the same aggregate with the invariant at the level ``audited`` (then promoted);
- ``acme_uml_both``: a type under two disjoint types (refused by the composition);
- ``acme_uml_clash``: an enumeration named like a type (one namespace of perennial names, E3).
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Enum, Extension, Field, Invariant, Relation

uml = module("acme_uml")
later_abstract = module("acme_uml_abstract", depends=("acme_uml",))
later_enum = module("acme_uml_enum", depends=("acme_uml",))
same_enum = module("acme_uml_same_enum", depends=("acme_uml",))
later_closed = module("acme_uml_closed", depends=("acme_uml",))
later_bound = module("acme_uml_bound", depends=("acme_uml",))
both = module("acme_uml_both", depends=("acme_uml",))
clash = module("acme_uml_clash", depends=("acme_uml",))
required = module("acme_uml_required", depends=("acme_uml",))
one = module("acme_uml_one", depends=("acme_uml",))
positive = module("acme_uml_positive", depends=("acme_uml",))
positive_audited = module("acme_uml_positive_audited", depends=("acme_uml",))
rated = module("acme_uml_rated", depends=("acme_uml",))
counted = module("acme_uml_counted", depends=("acme_uml",))
counted_audited = module("acme_uml_counted_audited", depends=("acme_uml",))
named = module("acme_uml_named", depends=("acme_uml",))

PRIORITY = Enum("low", "high", name="acme.uml.Priority", enforced=True, meaning="How soon a ticket is handled")


class Vehicle(DBObject):
    __type_name__ = "acme.uml.Vehicle"
    __registry_module__ = "acme_uml"
    name = Field(str)


class Car(Vehicle):
    __type_name__ = "acme.uml.Car"
    __registry_module__ = "acme_uml"
    __disjoint_with__ = ("acme.uml.Truck",)
    seats = Field(int)


class Truck(Vehicle):
    __type_name__ = "acme.uml.Truck"
    __registry_module__ = "acme_uml"


class Concept(Vehicle):
    __type_name__ = "acme.uml.Concept"
    __registry_module__ = "acme_uml"
    __abstract__ = True


class Shape(DBObject):
    __type_name__ = "acme.uml.Shape"
    __registry_module__ = "acme_uml"
    __complete__ = True
    label = Field(str)


class Circle(Shape):
    __type_name__ = "acme.uml.Circle"
    __registry_module__ = "acme_uml"


class Square(Shape):
    __type_name__ = "acme.uml.Square"
    __registry_module__ = "acme_uml"


class Team(DBObject):
    __type_name__ = "acme.uml.Team"
    __registry_module__ = "acme_uml"
    name = Field(str)
    members = Relation("acme.uml.Player", cardinality="0..1-to-2..5", inverse="team")


class Player(DBObject):
    __type_name__ = "acme.uml.Player"
    __registry_module__ = "acme_uml"
    name = Field(str)


class Wheel(DBObject):
    __type_name__ = "acme.uml.Wheel"
    __registry_module__ = "acme_uml"
    size = Field(int)


class Ticket(DBObject):
    __type_name__ = "acme.uml.Ticket"
    __registry_module__ = "acme_uml"
    priority = Field(PRIORITY, default="low")
    escalation = Field(PRIORITY)
    tag = Field(Enum("red", "blue", name="acme.uml.Tag"))
    note = Field(str)


class VehicleAbstract(Extension):
    __extends__ = "acme.uml.Vehicle"
    __registry_module__ = "acme_uml_abstract"
    __abstract__ = True


class TicketSeverity(Extension):
    __extends__ = "acme.uml.Ticket"
    __registry_module__ = "acme_uml_enum"
    severity = Field(Enum("low", "mid", "high", name="acme.uml.Priority", enforced=True))


class TicketUrgency(Extension):
    __extends__ = "acme.uml.Ticket"
    __registry_module__ = "acme_uml_same_enum"
    urgency = Field(Enum("low", "high", name="acme.uml.Priority", enforced=True))


class TicketNote(Extension):
    __extends__ = "acme.uml.Ticket"
    __registry_module__ = "acme_uml_closed"
    note = Field(Enum("todo", "done", name="acme.uml.NoteState", enforced=True))


class VehicleWheels(Extension):
    __extends__ = "acme.uml.Vehicle"
    __registry_module__ = "acme_uml_bound"
    wheels = Relation("acme.uml.Wheel", cardinality="2..*")


class Amphibian(Car, Truck):
    __type_name__ = "acme.uml.Amphibian"
    __registry_module__ = "acme_uml_both"


class TicketKind(Extension):
    __extends__ = "acme.uml.Ticket"
    __registry_module__ = "acme_uml_clash"
    kind = Field(Enum("x", "y", name="acme.uml.Vehicle"))


class WheelMaker(Extension):
    __extends__ = "acme.uml.Wheel"
    __registry_module__ = "acme_uml_required"
    maker = Field(str, required=True)


class PlayerSpare(Extension):
    __extends__ = "acme.uml.Player"
    __registry_module__ = "acme_uml_one"
    spare = Relation("acme.uml.Wheel", cardinality="one")


class WheelPositive(Extension):
    __extends__ = "acme.uml.Wheel"
    __registry_module__ = "acme_uml_positive"
    __constraints__ = (Invariant("size > 0", name="size_positive", meaning="A wheel has a positive size"),)


class WheelPositiveAudited(Extension):
    __extends__ = "acme.uml.Wheel"
    __registry_module__ = "acme_uml_positive_audited"
    __constraints__ = (Invariant("size > 0", name="size_positive", meaning="A wheel has a positive size",
                                 enforced=False, level="audited"),)


class WheelRated(Extension):
    __extends__ = "acme.uml.Wheel"
    __registry_module__ = "acme_uml_rated"
    rating = Field(int, default=3)
    __constraints__ = (Invariant("rating >= 1", name="rated", meaning="A wheel is rated at least 1"),)


class TeamCounted(Extension):
    __extends__ = "acme.uml.Team"
    __registry_module__ = "acme_uml_counted"
    roster = Aggregate(over="members", count=True, maintained=True)
    __constraints__ = (Invariant("roster >= 2", name="staffed", meaning="A team has at least two players"),)


class TeamCountedAudited(Extension):
    __extends__ = "acme.uml.Team"
    __registry_module__ = "acme_uml_counted_audited"
    roster = Aggregate(over="members", count=True, maintained=True)
    __constraints__ = (Invariant("roster >= 2", name="staffed", meaning="A team has at least two players",
                                 enforced=False, level="audited"),)


class VehicleNamed(Extension):
    __extends__ = "acme.uml.Vehicle"
    __registry_module__ = "acme_uml_named"
    __constraints__ = (Invariant("name != ''", name="named", meaning="A vehicle has a name"),)
