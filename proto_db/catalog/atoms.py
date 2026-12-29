"""The semantic catalog's built-in atom types (format 6, feature ``catalog``).

The eleven types of ``docs/source/format-spec.rst``, "Semantic catalog (format 6)", aliases 24 to 34 in
this order: :class:`SemanticCatalog`, :class:`Module`, :class:`Extension`, :class:`Entity`,
:class:`Relationship`, :class:`Attribute`, :class:`Role`, :class:`Intent`, :class:`Constraint`,
:class:`Expression` and :class:`IntentRecord`.  Every record of them uses the format feature
``catalog`` and is version 6; none carries parents.

The evolving semantic model's types follow from alias 35 (format 8, feature ``semantic_evolution``):
:class:`Attribution` (alias 35), the attribution of a commit (``DatabaseRoot.attribution``, decision D75),
:class:`Statement` (alias 36), an attributed statement about an element of the model (decision D74), and
:class:`ValidationReport` (alias 37), what a rule check found on one version (decision D77).  Their records are
version 8 and carry no parents.  A :class:`Constraint` that carries ``level`` (an operational rule's level, D77)
also uses the feature ``semantic_evolution`` beside ``catalog``, so it is version 8 too: a reader of format 6 or
7 refuses it instead of reading the rule without its level.  An :class:`Attribute` that carries ``unknown_allowed``
(the opt-in to the value kinds ``UNKNOWN`` and ``NO_VALUE``, decision D83) does the same.  :class:`Migration`
(alias 38) is the value of a ``migration`` statement (decision D78); an :class:`Attribute` or a :class:`Role` that
carries ``aliases``, ``retired`` or ``storage``, and an :class:`Entity` or a :class:`Relationship` that carries ``retired``
(what a migration composes, spec section 7.2), use ``semantic_evolution`` beside ``catalog`` as well, and so does a
:class:`Relationship` that carries ``identified`` (its atoms live in cells of their own, D108), an :class:`Entity` or
a :class:`Relationship` that carries ``validity`` (its record period, D109), or an :class:`Extension` whose
``entity`` states one of them, and a :class:`Role` whose ``binding`` is ``lineage`` (it follows the lineage of its
target, D111).

The ER and UML additions (spec section 11, decision D84) follow the same rule: :class:`Enumeration` (alias 39) is a
named enumeration, a ``semantic_evolution`` type; a :class:`SemanticCatalog` or a :class:`Module` that carries
``enumerations``, an :class:`Attribute` that carries ``enumeration``, an :class:`Entity` or a :class:`Relationship`
that carries ``abstract``, ``disjoint_with`` or ``complete``, an :class:`Extension` whose ``entity`` states one of them,
and a :class:`Role` whose ``cardinality`` or ``inverse_cardinality`` is a bound (``n..m``, ``n..*``; any value but the
four of format 6, :data:`LEGACY_CARDINALITIES`) use ``semantic_evolution`` beside ``catalog``.  So do the relationship
keys and lifecycles of Task 21: a :class:`Relationship` that carries ``key_enforced`` (its ``key`` is unique per owner,
enforced at commit; a key without it, as a catalog stored before keys were enforced holds, is described and keeps the
record's feature, as an :class:`Entity`'s key does), a :class:`Module` that carries ``keys_enforced`` (the install of
this revision wrote it, so the relationship keys it states are enforced), and an :class:`Attribute` that carries
``transitions`` (a lifecycle); and the relationship invariants of Task 22c: a :class:`Constraint` that carries
``atoms_enforced`` (a structural invariant of a relationship enforced on its atoms) and a :class:`Module` that carries
``invariants_enforced`` (the install of this revision wrote it, so the relationship invariants it states are
enforced); and the declared value types of Task 22e: an :class:`Attribute` that carries ``value_type_enforced`` (a
stored field whose value type is a structural rule) and a :class:`Module` that carries ``value_types_enforced`` (the
install of this revision wrote it, so the value type of every stored field whose provenance names the module is
enforced), and a data extension's :class:`Extension` that carries ``value_types_enforced`` (an acceptance of this
revision wrote it).  A record without them is written as before, byte for byte.

The agent-ready work (format 9, feature ``agent_ready``) follows the same rule: a catalog record that carries one of
its fields (:data:`AGENT_READY_FIELDS`: a :class:`Constraint`'s ``hint``, how a caller recovers when the rule refuses)
uses ``agent_ready`` beside ``catalog`` (and beside ``semantic_evolution`` when it also carries one of those), so it
is version 9 and a reader of format 8 refuses it instead of reading the rule without its hint.  A record without them
is written as before, byte for byte.

A record holds the fields its type lists (``_fields``, in the order they are written), each with the
value kind the chapter's "Field encodings" give it; a field that is not required is absent when it is
not declared or at its default ("Omission").  The records are plain data: building them from the
neutral model, reading them back and the canonical form are :mod:`proto_db.catalog.model`.

Roots of a database's ``objects`` hold them, each identified by its name **and** by the type of
its value, as the registry roots are: :data:`SEMANTIC_CATALOG_ROOT` holds a :class:`SemanticCatalog`,
:data:`INTENT_LOG_ROOT` a ``List`` of :class:`IntentRecord` records, :data:`STATEMENTS_ROOT` a
``Dictionary`` from statement id to :class:`Statement` and :data:`COMMIT_REPORT_ROOT` a ``List`` of
:class:`ValidationReport` records.  :data:`NOTES_ROOT` holds no catalog record: the notes of entities
(decision D82), a ``Dictionary`` from entity cell name to a ``Dictionary`` from note name to canonical value.  A
value of another type is ``ProtoCorruptionError`` when it is read (:func:`semantic_catalog_root`,
:func:`intent_log_root`, :func:`intent_records`, :func:`statements_root`, :func:`commit_report_root`,
:func:`commit_reports`, :func:`notes_root`, :func:`entity_notes`).  Applications never write a ``__`` root; the
semantic layer writes its own at commit.
"""
from __future__ import annotations

import re
from collections.abc import Mapping

from ..collections.base import _Immutable
from ..collections.dictionaries import Dictionary
from ..collections.lists import List
from ..core.atom import Atom, PersistenceContext
from ..errors import ProtoCorruptionError, ProtoValidationError

__all__ = ["SEMANTIC_CATALOG_ROOT", "INTENT_LOG_ROOT", "SemanticCatalog", "Module", "Extension", "Entity",
           "Relationship", "Attribute", "Role", "Intent", "Constraint", "Expression", "IntentRecord",
           "Attribution", "ATTRIBUTION_FIELDS", "AUTHENTICATED_FIELDS", "attribution_problem", "Statement", "STATEMENTS_ROOT",
           "Migration", "MIGRATION_OPS", "MIGRATION_STATES", "migration_problem", "MIGRATED_FIELDS", "RECORD_TYPES",
           "STATEMENT_STATUSES", "STATEMENT_ID", "statement_problem", "statements_root", "statements_value",
           "ValidationReport", "REPORT_KINDS", "COMMIT_REPORT_ROOT", "REPORTS_ROOT", "reports_root", "audit_reports",
           "WRITE_REPORTS_ROOT", "write_reports_root", "write_reports_value", "write_reports", "LEVELLED_CONSTRAINT_FIELDS", "UNKNOWN_ATTRIBUTE_FIELDS", "MAPS",
           "AGENT_READY_FIELDS", "AGENT_READY_ENTITY_FIELDS", "agent_ready_fields",
           "validation_report_problem", "commit_report_root", "commit_reports", "CATALOG_RECORD_TYPES",
           "semantic_catalog_root", "semantic_catalog_value", "intent_log_root", "intent_records",
           "RESERVED_INTENT_NAMES", "NOTES_ROOT", "notes_root", "notes_value", "entity_notes", "Enumeration",
           "GENERALIZATION_FIELDS", "LEGACY_CARDINALITIES", "LINEAGE_BINDING", "evolved_fields", "field_default"]

#: The root holding the semantic catalog (a :class:`SemanticCatalog`).
SEMANTIC_CATALOG_ROOT = "__semanticCatalog"
#: The root holding the intent log of the commit that wrote the version (a ``List`` of :class:`IntentRecord`).
INTENT_LOG_ROOT = "__intentLog"
#: The root holding the statements about the model (a ``Dictionary`` from statement id to :class:`Statement`;
#: decision D74).  Distinct from :data:`SEMANTIC_CATALOG_ROOT`: a proposal writes this root only.
STATEMENTS_ROOT = "__semanticStatements"
#: The root holding the commit report of the commit that wrote the version (a ``List`` of :class:`ValidationReport`
#: of kind ``commit``; decision D77): the warned rules that commit's semantic writes violated.  Absent when there
#: are none; the next commit that has none removes it.
COMMIT_REPORT_ROOT = "__commitReport"
#: The root holding the latest audit report of each operational rule (a ``Dictionary`` from the rule name,
#: ``Type.constraint``, to its :class:`ValidationReport` of kind ``audit``; D77).  Each report is about the one version
#: it names, so it never becomes stale; the next audit of the rule replaces it.
REPORTS_ROOT = "__semanticReports"
#: The root holding, for each operational rule, the report of the latest commit that found a violation of it since its
#: latest audit (a ``Dictionary`` from the rule name to its :class:`ValidationReport` of kind ``commit``; D99): what a
#: write found stays known after the next commit replaces :data:`COMMIT_REPORT_ROOT`.  The next commit that violates
#: the rule replaces the entry, an audit of the rule removes it (the audit checked every entity at a later version), and
#: a commit that violates no rule leaves it as it is.  Each report is about the version its commit produced.
WRITE_REPORTS_ROOT = "__semanticWriteReports"
#: The root holding the notes of entities (decision D82; spec section 10.2): a ``Dictionary`` from an entity's cell
#: name to a ``Dictionary`` from note name to canonical value.  Absent until the first note; the unit of a note write
#: is the entity's key.  Never in a catalog record's ``ext``.
NOTES_ROOT = "__semanticNotes"
#: The operations an :class:`IntentRecord` names beside the intents: no intent is named like one (an
#: ``IntentRecord.intent`` pair would read alike).
RESERVED_INTENT_NAMES = frozenset({"create", "update", "link", "unlink", "relate"})
_CATALOG_FEATURE = frozenset({"catalog"})
_LEVELLED_FEATURES = frozenset({"catalog", "semantic_evolution"})
_AGENT_READY_FEATURE = frozenset({"agent_ready"})
#: The fields of the agent-ready work (format 9), by catalog record type: a record that carries one uses the feature
#: ``agent_ready`` beside ``catalog`` (the same map as ``proto_db.storage.format._AGENT_READY_FIELDS``; a test keeps
#: them in step).  A later field of that work joins its type's tuple here and there; a type that gains its first one
#: must take its features from :func:`_catalog_features` (as the :class:`_Migrated` mixin and :class:`Attribute`
#: do).  ``hint`` of a Constraint: one sentence telling a caller how to recover when the rule refuses.
AGENT_READY_FIELDS = {"proto_db.catalog.Constraint": ("hint",), "proto_db.catalog.Entity": ("scope",),
                      "proto_db.catalog.Relationship": ("scope",),
                      "proto_db.catalog.Attribution": ("principal", "answerable", "credential"),
                      "proto_db.catalog.Statement": ("authenticated",),
                      "proto_db.catalog.Intent": ("agent", "runs_as")}
#: The entity-level fields of the agent-ready work an :class:`Extension`'s ``entity`` map may state: one that states
#: one uses the feature ``agent_ready`` beside ``catalog`` (``scope``, who may read the type's records, D115).
AGENT_READY_ENTITY_FIELDS = ("scope",)
#: The fields of a Constraint that put its record in the feature ``semantic_evolution`` (D77).
LEVELLED_CONSTRAINT_FIELDS = ("level", "examples_conforming", "examples_violating")
#: The fields of an Attribute that put its record in the feature ``semantic_evolution`` (D83).
UNKNOWN_ATTRIBUTE_FIELDS = ("unknown_allowed",)
#: The fields a migration composes into an element (spec section 7.2; D78), by record type: they put the record in
#: the feature ``semantic_evolution`` beside ``catalog``.
MIGRATED_FIELDS = {"proto_db.catalog.Attribute": ("aliases", "retired", "storage"),
                   "proto_db.catalog.Role": ("aliases", "retired", "storage"),
                   "proto_db.catalog.Entity": ("retired", "validity"),
                   "proto_db.catalog.Relationship": ("retired", "identified", "validity")}
#: The entity-level fields of the generalization (spec section 11, D84): an Entity or a Relationship that carries one,
#: or an Extension whose ``entity`` states one, uses the feature ``semantic_evolution`` beside ``catalog``.
GENERALIZATION_FIELDS = ("abstract", "disjoint_with", "complete")
#: The marker of an enforced relationship key (Task 21, D84): written by the installs and promotions of this revision
#: only, so a key a catalog stored before keys were enforced stays described until an audit enforces it.
KEY_ENFORCED = "key_enforced"
#: The marker of a structural relationship invariant enforced on the atoms (Task 22c, D84): composed on a Constraint of
#: a relationship from a Module item that carries ``invariants_enforced`` (the installs of this revision write it) or
#: by a promotion, so an invariant a catalog stored before relationship invariants were enforced stays described
#: until an audit enforces it.
ATOMS_ENFORCED = "atoms_enforced"
#: The marker of a field whose declared value type a promotion enforced (Task 22e).  An install of this revision marks
#: its Module record instead (``value_types_enforced``: every field a module of the field's provenance states is
#: enforced), so only a field of a catalog stored before value types were enforced, promoted after an audit, carries it.
VALUE_TYPE_ENFORCED = "value_type_enforced"
#: The cardinalities of format 6: a Role whose ``cardinality`` or ``inverse_cardinality`` is another value (a bound,
#: D84) uses the feature ``semantic_evolution`` beside ``catalog``.
LEGACY_CARDINALITIES = frozenset({"one", "many", "0..1", "1..*"})
#: The ``binding`` of a Role that follows the lineage of its target (D111): a Role that carries it uses the feature
#: ``semantic_evolution`` beside ``catalog``, so a reader that knows only ``identity`` and ``version`` refuses it.
LINEAGE_BINDING = "lineage"

# -- value kinds of the fields (format-spec, "Field encodings") ------------------------------------
#: A ``str``.
TEXT = "text"
#: A ``@tup`` of ``str`` (the model holds a list).
NAMES = "names"
#: A ``@tup`` of refs to records (the model holds a list of items).
ELEMENTS = "elements"
#: A ``@map`` from a language tag to ``str``.
LANGUAGE_MAP = "language_map"
#: A ``bool``.
BOOL = "bool"
#: An ``int``.
INT = "int"
#: A canonical value.
VALUE = "value"
#: A ``@tup`` of canonical values (the model holds a list).
VALUES = "values"
#: A ref to an :class:`Expression` record (the model holds its item).
EXPRESSION = "expression"
#: The tree of the expression language: a ``list`` whose first item, the operator, is a ``str``.
AST = "ast"
#: A ``@tup`` of ``(name, value_type)`` pairs, each a ``@tup`` (the model holds a list of lists).
PARAMETERS = "parameters"
#: ``Extension.entity``: a ``@map`` of entity-level fields, each with the encoding of the Entity field.
ENTITY_MAP = "entity_map"
#: ``ext``: a ``@map`` from ``str`` to a canonical value, kept as written and never interpreted.
EXT = "ext"
#: A ``@map`` from ``str`` to a canonical value.
MAP = "map"
#: A ``@tup`` of ``@map`` from ``str`` to a canonical value (the model holds a list of dicts).
MAPS = "maps"
#: A ref to a ``Dictionary`` from ``str`` to a ref to a record (the model holds a dict of items).
DICTIONARY = "dictionary"
#: A ``@tup`` of two ``str``.
NAME_PAIR = "name_pair"
#: ``Attribute.transitions`` (a lifecycle, D84): a ``@map`` from a state (``str``) to the ``@tup`` of the states
#: (``str``) an update may move it to (the model holds a dict of lists).
TRANSITIONS = "transitions"
#: A canonical value, or a ref to a catalog record (``Statement.value``: a ``migration`` or ``data_extension``
#: statement states a record; spec section 4.1 as amended).  Which one is decided by the stored form.
VALUE_OR_RECORD = "value_or_record"
#: A ref to a catalog record (``Migration.from``, ``to`` and ``conversion``; spec section 7.2): the model holds its
#: item.  Which record types a field takes is the field's (:data:`RECORD_TYPES`).
RECORD = "record"

#: The kinds whose empty value is the default (omitted unless the field is required).
COLLECTION_KINDS = frozenset({NAMES, ELEMENTS, LANGUAGE_MAP, VALUES, PARAMETERS, ENTITY_MAP, EXT, MAP, MAPS,
                              TRANSITIONS})
#: The fields that have a default other than "absent" or "empty" ("Omission").
FIELD_DEFAULTS = {"required": False, "indexed": False, "unknown_allowed": False, "ordered": False,
                  "deprecated": False, "enforced": True, "retired": False, "abstract": False, "complete": False,
                  "key_enforced": False, "keys_enforced": False, "atoms_enforced": False, "invariants_enforced": False,
                  "value_type_enforced": False, "value_types_enforced": False,
                  "participant": False, "identified": False, "sensitivity": "internal", "binding": "identity", "on_delete": "restrict"}
#: The defaults of a record type that differ from :data:`FIELD_DEFAULTS` for a field of the same name: an
#: :class:`Enumeration` is operational unless declared ``enforced`` (D84), where a Constraint is enforced unless
#: declared otherwise; an :class:`Intent` is closed to agents unless it declares ``agent`` (D138), and runs in its
#: caller's slice unless it declares ``runs_as`` (D149).
_TYPE_DEFAULTS = {"proto_db.catalog.Enumeration": {"enforced": False},
                  "proto_db.catalog.Intent": {"agent": "never", "runs_as": "caller"}}


def field_default(type_name: str, name: str, absent=None):
    """The default of the field ``name`` of the record type ``type_name`` ("Omission"), ``absent`` when it has none."""
    found = _TYPE_DEFAULTS.get(type_name, {})
    if name in found:
        return found[name]
    return FIELD_DEFAULTS.get(name, absent)


#: The kind of the type an Extension contributes to, ``Extension.entity["kind"]``, and its default.
ENTITY_KINDS = frozenset({"entity", "relationship"})
ENTITY_KIND_DEFAULT = "entity"

_ENTITY_FIELDS = (("type_name", TEXT), ("supertypes", NAMES), ("meaning", TEXT), ("label", LANGUAGE_MAP),
                  ("help", LANGUAGE_MAP), ("synonyms", NAMES), ("key", NAMES), ("attributes", ELEMENTS))
_ENTITY_TAIL = (("intents", ELEMENTS), ("constraints", ELEMENTS), ("certification", TEXT),
                ("provenance", NAMES), ("retired", BOOL), ("abstract", BOOL), ("disjoint_with", NAMES),
                ("complete", BOOL), ("key_enforced", BOOL), ("ext", EXT))
#: The Attribute fields a Role does not carry: a role is stored and holds entities, not a value of a kind.
_NOT_ROLE_FIELDS = frozenset({"kind", "value_type", "values", "default", "unit", "expression", "unknown_allowed",
                              "value_type_enforced",
                              "enumeration", "transitions"})
_ATTRIBUTE_FIELDS = (("name", TEXT), ("inherited_from", TEXT), ("kind", TEXT), ("value_type", TEXT),
                     ("values", NAMES), ("enumeration", TEXT), ("transitions", TRANSITIONS), ("required", BOOL),
                     ("default", VALUE), ("unit", TEXT),
                     ("indexed", BOOL), ("unknown_allowed", BOOL), ("expression", EXPRESSION), ("languages", NAMES), ("meaning", TEXT),
                     ("label", LANGUAGE_MAP), ("help", LANGUAGE_MAP), ("group", TEXT), ("order", INT),
                     ("synonyms", NAMES), ("examples", VALUES), ("caveats", TEXT), ("sensitivity", TEXT),
                     ("certification", TEXT), ("deprecated", BOOL), ("provenance", NAMES), ("aliases", NAMES),
                     ("retired", BOOL), ("storage", TEXT), ("value_type_enforced", BOOL), ("ext", EXT))
_ROLE_OWN = (("target", TEXT), ("inverse", TEXT), ("cardinality", TEXT), ("inverse_cardinality", TEXT),
             ("participant", BOOL), ("ordered", BOOL), ("index_by", NAMES), ("binding", TEXT), ("on_delete", TEXT))


class _CatalogRecord:
    """The construction of a catalog record (a mixin of every catalog type, not an atom type itself).

    The keyword arguments are the record's fields: a name the type does not list, or a missing required
    field, is ``ProtoValidationError``.  The fields are kept in the order of ``_fields`` (the order they
    are written); their values are taken as given (:func:`proto_db.catalog.model.to_atoms` builds them
    from a checked model)."""

    #: Field name -> value kind, in the order the fields are written.
    _fields: dict = {}
    _format_features = _CATALOG_FEATURE

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        super().__init__(context=context)
        cls = type(self)
        unknown = sorted(name for name in fields if name not in cls._fields)
        if unknown:
            raise ProtoValidationError(f"{cls.__type_name__} has no fields {unknown}; its fields are "
                                       f"{list(cls._fields)}")
        missing = [name for name in cls._required_fields if name not in fields]
        if missing:
            raise ProtoValidationError(f"{cls.__type_name__} lacks the required fields {missing}")
        for name in cls._fields:
            if name in fields:
                object.__setattr__(self, name, fields[name])


def evolved_fields(type_name: str) -> tuple:
    """The fields of the catalog record type ``type_name`` that put a record of it in the feature
    ``semantic_evolution`` beside ``catalog`` (D77, D78, D83, D84); ``()`` for a type that has none."""
    out = MIGRATED_FIELDS.get(type_name, ())
    if type_name == "proto_db.catalog.Attribute":
        out = UNKNOWN_ATTRIBUTE_FIELDS + out + ("enumeration", "transitions", VALUE_TYPE_ENFORCED)
    elif type_name == "proto_db.catalog.Constraint":
        out = LEVELLED_CONSTRAINT_FIELDS + (ATOMS_ENFORCED,)   # a relationship invariant enforced on atoms (22c)
    elif type_name in ("proto_db.catalog.Entity", "proto_db.catalog.Relationship"):
        out = out + GENERALIZATION_FIELDS + (KEY_ENFORCED,)     # an enforced relationship key (Task 21)
    elif type_name == "proto_db.catalog.SemanticCatalog":
        out = ("enumerations", "code_enumerations")
    elif type_name == "proto_db.catalog.Module":
        out = ("enumerations", "keys_enforced", "invariants_enforced", "value_types_enforced")
    elif type_name == "proto_db.catalog.Extension":
        out = ("value_types_enforced",)          # a data extension accepted by this revision (Task 22e)
    return out


def _evolved(type_name: str, state: Mapping) -> bool:
    """Whether the record state ``state`` of the catalog type ``type_name`` uses ``semantic_evolution`` (see the module
    docstring): it carries a field of :func:`evolved_fields`, or, for an Extension, its ``entity`` states a
    generalization field, or, for a Role, a cardinality is a bound or the binding follows a lineage (D111)."""
    if any(name in state for name in evolved_fields(type_name)):
        return True
    if type_name == "proto_db.catalog.Extension":
        entity = state.get("entity")
        return isinstance(entity, Mapping) and any(name in entity for name in GENERALIZATION_FIELDS
                                                   + ("identified", "validity"))
    if type_name == "proto_db.catalog.Role":
        return state.get("binding") == LINEAGE_BINDING or any(
            name in state and state[name] not in LEGACY_CARDINALITIES
            for name in ("cardinality", "inverse_cardinality"))
    return False


def agent_ready_fields(type_name: str) -> tuple:
    """The fields of the catalog record type ``type_name`` that put a record of it in the feature ``agent_ready``
    beside ``catalog`` (format 9; :data:`AGENT_READY_FIELDS`); ``()`` for a type that has none."""
    return AGENT_READY_FIELDS.get(type_name, ())


def _catalog_features(type_name: str, state: Mapping) -> frozenset:
    """The record features of the record state ``state`` of the catalog type ``type_name``: ``catalog``, plus
    ``semantic_evolution`` when :func:`_evolved`, plus ``agent_ready`` when it carries a field of
    :func:`agent_ready_fields`.  The same decision as ``proto_db.storage.format.payload_features`` makes from the bytes."""
    features = _LEVELLED_FEATURES if _evolved(type_name, state) else _CATALOG_FEATURE
    if any(name in state for name in agent_ready_fields(type_name)):
        features = features | _AGENT_READY_FEATURE
    elif type_name == "proto_db.catalog.Extension" and isinstance(state.get("entity"), Mapping) \
            and any(name in state["entity"] for name in AGENT_READY_ENTITY_FIELDS):
        features = features | _AGENT_READY_FEATURE
    return features


class _Migrated:
    """The record features of a catalog type that may carry a field of a later revision (a mixin): ``catalog``, plus
    ``semantic_evolution`` when the record carries one (:func:`_evolved`: what a migration composes, spec section 7.2,
    D78; the ER and UML additions, D84), plus ``agent_ready`` when it carries a field of the agent-ready work
    (:func:`agent_ready_fields`, format 9).  A record without them is written as before, byte for byte."""

    def _record_features(self, state: dict | None = None) -> frozenset:
        state = self._state() if state is None else state
        return _catalog_features(type(self).__type_name__, state)


class SemanticCatalog(_Migrated, _CatalogRecord, _Immutable, Atom):
    """The value of :data:`SEMANTIC_CATALOG_ROOT`: ``modules`` (a Dictionary from module name to
    :class:`Module`), ``module_set`` (the module names in code-point order) and ``entities`` (a
    Dictionary from type name to :class:`Entity` or :class:`Relationship`, the full composition: the
    modules of ``module_set``, then the statements in force, decision D76).  ``code_entities``, of the
    same encoding, is the composition of the modules alone (the code layer the loading rule verifies,
    spec section 4.4); it is written only when it differs from ``entities``, so a catalog without
    statements in force is written as before them.  ``enumerations`` (D84), a Dictionary from name to
    :class:`Enumeration`, is the full composition of the enumerations: the modules' then the ``tighten``
    migrations in force that enforce a described one; ``code_enumerations``, of the same encoding, is the modules'
    alone, written only when it differs from ``enumerations`` (as ``code_entities``)."""

    __type_name__ = "proto_db.catalog.SemanticCatalog"
    _fields = dict((("modules", DICTIONARY), ("module_set", NAMES), ("entities", DICTIONARY),
                    ("code_entities", DICTIONARY), ("enumerations", DICTIONARY),
                    ("code_enumerations", DICTIONARY), ("ext", EXT)))
    _required_fields = ("modules", "module_set", "entities")


class Module(_Migrated, _CatalogRecord, _Immutable, Atom):
    """A module's contributions: ``name``, ``version``, ``depends``, its ``extensions`` in declaration
    order and the ``enumerations`` it declares (:class:`Enumeration` records in name order, D84; omitted when
    none).  ``keys_enforced`` (Task 21; omitted when false) marks a module the install of a revision that enforces
    relationship keys wrote: the relationship keys it states are enforced.  ``invariants_enforced`` (Task 22c; omitted
    when false) marks one the install of a revision that enforces relationship invariants wrote: the structural
    invariants it states on a relationship are enforced on the atoms (``atoms_enforced`` of the composed
    Constraint).  ``value_types_enforced`` (Task 22e; omitted when false) marks one the install of a revision that
    enforces declared value types wrote: the value type of every stored field whose ``provenance`` names the module
    is enforced, one it declares or one it restates (with or without its value type; an install that makes a stored
    field enforced audits it), see :func:`~proto_db.semantic.compose.value_type_enforced`."""

    __type_name__ = "proto_db.catalog.Module"
    _fields = dict((("name", TEXT), ("version", TEXT), ("depends", NAMES), ("extensions", ELEMENTS),
                    ("enumerations", ELEMENTS), ("keys_enforced", BOOL), ("invariants_enforced", BOOL),
                    ("value_types_enforced", BOOL),
                    ("ext", EXT)))
    _required_fields = ("name", "version")


class Extension(_Migrated, _CatalogRecord, _Immutable, Atom):
    """One contribution of a module to a type: ``module``, ``extends`` (the type name), ``entity`` (the
    entity-level fields it states, and ``kind``: ``relationship`` for a relationship type, omitted for an
    entity) and ``elements`` (the Attribute, Role, Intent and Constraint records it declares, with the
    fields it states).  ``value_types_enforced`` (Task 22e; omitted when false) marks the data extension an
    acceptance of this revision wrote (the value of its accepting statement): the value types of the stored fields it
    states are enforced; it puts the record in ``semantic_evolution``.  A code module's Extension never carries it
    (its Module record does)."""

    __type_name__ = "proto_db.catalog.Extension"
    _fields = dict((("module", TEXT), ("extends", TEXT), ("entity", ENTITY_MAP), ("elements", ELEMENTS),
                    ("value_types_enforced", BOOL), ("ext", EXT)))
    _required_fields = ("module", "extends")


class Entity(_Migrated, _CatalogRecord, _Immutable, Atom):
    """A composed entity type.  ``retired`` (decision D78; omitted when false) hides the type from current reads: a
    ``retire`` migration composed it.  ``abstract`` (no entity is of the type itself), ``disjoint_with`` (the types no
    entity of this one may become: symmetric after composition) and ``complete`` (every entity is of one of its
    subtypes) are the generalization of spec section 11 (D84; omitted when false or empty).  ``validity`` (D109;
    omitted when the type has no period) is its record period, ``{"start", "end", "kind"}``: the names of its two
    stored fields and their kind (``date`` or ``datetime``); a migrated field, so it puts the record in
    ``semantic_evolution``, and a record without it is written as before.  ``scope`` (D115; omitted when the type
    declares none) says who may read its records: ``{"keys": {dimension: name}}``, ``{"through": role}`` or
    ``{"shared": true}``, with ``absent`` and ``unique_across_slices`` when declared; a field of the agent-ready work,
    so it puts the record in ``agent_ready`` (format 9), and a record without it is written as before."""

    __type_name__ = "proto_db.catalog.Entity"
    _fields = dict(_ENTITY_FIELDS + _ENTITY_TAIL[:-1] + (("validity", MAP), ("scope", MAP)) + _ENTITY_TAIL[-1:])
    _required_fields = ("type_name",)


class Relationship(_Migrated, _CatalogRecord, _Immutable, Atom):
    """A composed relationship type (an entity whose instances link others): the Entity fields plus
    ``roles``, its Role records (two or more).  Its ``key`` (Task 21, D84; its first name a role with an inverse) is
    unique among the atoms of the type that the owner's end holds, enforced at commit when ``key_enforced`` is true
    (omitted when false), which puts the record in ``semantic_evolution``; a key without it is described only.
    ``identified`` (D108; omitted when false) says that each atom lives in a cell of its own and the ends hold its
    handle; it is a migrated field, so it puts the record in ``semantic_evolution`` too, and a record without it is
    written as before.  ``validity`` (D109; omitted when absent) is the record period of an identified relationship,
    as an Entity's, and ``scope`` (D115) who may read its atoms, as an Entity's."""

    __type_name__ = "proto_db.catalog.Relationship"
    _fields = dict(_ENTITY_FIELDS + (("roles", ELEMENTS),) + _ENTITY_TAIL[:-1] + (("identified", BOOL),
                                                                                 ("validity", MAP), ("scope", MAP))
                   + _ENTITY_TAIL[-1:])
    _required_fields = ("type_name", "roles")


class Attribute(_CatalogRecord, _Immutable, Atom):
    """An attribute: a stored field, a computed value or a maintained (stored) computed value.  ``unknown_allowed``
    (decision D83; a field only, omitted when false) lets the field hold ``UNKNOWN`` and ``NO_VALUE``; a record that
    carries it uses the feature ``semantic_evolution`` beside ``catalog`` (version 8); one without it is written as
    before.  ``aliases`` (the names a ``rename`` migration left, oldest first) and ``retired`` (a ``retire`` migration
    hid it from current reads; omitted when false) and ``storage`` (the key the record stores the attribute under,
    when a migration moved it off the name: ``name~k`` after the k-th change of type, ``name~retired`` after a
    retirement; never an identifier, so never a declared name) are composed by migrations (decision D78) and put the
    record in ``semantic_evolution`` too.  ``enumeration`` (D84) names the :class:`Enumeration` whose values ``values``
    copies (so a reader of the MVP's fields keeps reading them); it puts the record in ``semantic_evolution``.
    ``transitions`` (Task 21, D84) is the field's lifecycle: each state, a value of ``values``, to the states an update
    may move it to; a value that is not a key is a final state.  It puts the record in ``semantic_evolution``.
    ``value_type_enforced`` (Task 22e; a stored field only, omitted when false) makes the field's ``value_type`` a
    structural rule: a semantic write of a value of another kind is refused.  Only a ``tighten`` promotion writes it
    (an install marks its Module record instead); it puts the record in ``semantic_evolution``."""

    __type_name__ = "proto_db.catalog.Attribute"
    _fields = dict(_ATTRIBUTE_FIELDS)
    _required_fields = ("name", "kind")

    def _record_features(self, state: dict | None = None) -> frozenset:
        state = self._state() if state is None else state
        return _catalog_features(self.__type_name__, state)


class Role(_Migrated, _CatalogRecord, _Immutable, Atom):
    """One end of a relation, or a role of a relationship: the Attribute fields except ``kind``,
    ``value_type``, ``values``, ``default``, ``unit`` and ``expression``, plus the role's own.
    ``participant`` is true for a role of a relationship (listed in its ``roles``), false (omitted) for
    the end of a plain relation.  ``aliases``, ``retired`` and ``storage`` are composed by migrations, as for an
    :class:`Attribute` (decision D78).  A ``cardinality`` or ``inverse_cardinality`` that is a bound (``n..m``,
    ``n..*``; D84) puts the record in ``semantic_evolution``."""

    __type_name__ = "proto_db.catalog.Role"
    _fields = dict(_ATTRIBUTE_FIELDS[:2] + _ROLE_OWN
                   + tuple(f for f in _ATTRIBUTE_FIELDS[2:] if f[0] not in _NOT_ROLE_FIELDS))
    _required_fields = ("name", "target", "cardinality")


class Intent(_Migrated, _CatalogRecord, _Immutable, Atom):
    """An operation with a meaning.  ``agent`` (agent-ready work, step 2, W4; D138; omitted at its default,
    ``never``) says what an agent may do with it: ``propose`` (record a request a person accepts) or ``allowed``
    (apply it, when its roles open it).  It puts the record in the feature ``agent_ready`` beside ``catalog``
    (version 9); an intent closed to agents is written as before, byte for byte.  ``runs_as`` (step 2, M7b; D149;
    omitted at its default, ``caller``) is ``definer`` for an intent whose body reads every record when a principal
    applies it; it too puts the record in ``agent_ready``."""

    __type_name__ = "proto_db.catalog.Intent"
    _fields = dict((("name", TEXT), ("inherited_from", TEXT), ("meaning", TEXT), ("parameters", PARAMETERS),
                    ("requires", EXPRESSION),
                    ("commutes_with", NAMES), ("agent", TEXT), ("runs_as", TEXT), ("effects", NAMES),
                    ("languages", NAMES), ("provenance", NAMES), ("ext", EXT)))
    _required_fields = ("name",)


class Constraint(_Migrated, _CatalogRecord, _Immutable, Atom):
    """A rule the data must keep.  ``level`` (decision D77) is the level of an operational rule (``enforced``
    false): ``described``, ``warned`` or ``audited``.  ``examples_conforming`` and ``examples_violating`` (D77) are
    records (attribute name -> canonical value) the rule must accept and must refuse (``verify_model``).  A record
    that carries any of the three uses the feature ``semantic_evolution`` beside ``catalog`` (version 8); one without
    them is written as before.  ``atoms_enforced`` (Task 22c, D84; omitted when false), on a structural invariant of a
    relationship, states that it is enforced on the atoms (its module's install marked it, or a promotion audited
    it); one without it, as a catalog stored before relationship invariants were enforced holds, is described.  It puts
    the record in ``semantic_evolution`` too.  ``hint`` (agent-ready work; omitted when not declared) is one sentence
    telling a caller how to recover when the rule refuses: the refusal shape returns it in place of the generic hint
    of its code.  It puts the record in the feature ``agent_ready`` beside ``catalog`` (version 9)."""

    __type_name__ = "proto_db.catalog.Constraint"
    _fields = dict((("name", TEXT), ("inherited_from", TEXT), ("scope", TEXT), ("expression", EXPRESSION),
                    ("enforced", BOOL), ("level", TEXT),
                    ("meaning", TEXT), ("message", TEXT), ("hint", TEXT), ("examples_conforming", MAPS),
                    ("examples_violating", MAPS),
                    ("atoms_enforced", BOOL), ("provenance", NAMES), ("ext", EXT)))
    _required_fields = ("name", "scope", "expression")


class Expression(_CatalogRecord, _Immutable, Atom):
    """An expression of the expression language, stored as its tree ``ast``."""

    __type_name__ = "proto_db.catalog.Expression"
    _fields = dict((("ast", AST), ("ext", EXT)))
    _required_fields = ("ast",)


class IntentRecord(_CatalogRecord, _Immutable, Atom):
    """One operation of the intent log: ``intent`` (the pair of type name and intent name), ``target``
    (the target's cell name), ``arguments`` (parameter name to canonical value) and ``transaction`` (the
    version of the DatabaseRoot the commit produced).  Its fields are checked when it is built
    (``ProtoValidationError``) and when it is read from the log (``ProtoCorruptionError``,
    :func:`intent_records`)."""

    __type_name__ = "proto_db.catalog.IntentRecord"
    _fields = dict((("intent", NAME_PAIR), ("target", TEXT), ("arguments", MAP), ("transaction", INT),
                    ("ext", EXT)))
    _required_fields = ("intent", "target", "arguments", "transaction")

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        super().__init__(context=context, **fields)
        problem = _intent_record_problem(self)
        if problem is not None:
            raise ProtoValidationError(f"Invalid intent record: {problem}")


#: The fields of an attribution, after the W3C PROV vocabulary, in the order they are written.
ATTRIBUTION_FIELDS = ("agent", "on_behalf_of", "activity", "source")
#: The authenticated fields of an :class:`Attribution` (W5, D117): set by the engine from the principal of the
#: session or transaction that made the commit, never by the caller.
AUTHENTICATED_FIELDS = ("principal", "answerable", "credential")


class Attribution(_CatalogRecord, _Immutable, Atom):
    """Who made a commit, as its writer declares it (not authenticated): ``agent`` (who did it: a user, a
    service or an AI agent), ``on_behalf_of`` (the agent responsible, when ``agent`` acts for someone else),
    ``activity`` (what produced the commit: an intent, a load, a migration) and ``source`` (where the data
    came from: a source system and its reference), each a ``str``.  The value of the optional
    ``DatabaseRoot.attribution`` (decision D75); a commit made without one carries none.

    Beside them, the **authenticated** fields of a commit made through a principal (W5, D117), each a ``str`` the
    engine sets and no caller can: ``principal`` (the cell of the ``proto.Principal`` the commit was made as),
    ``answerable`` (the cell of the principal of the person who answered for it as of the commit, when it had one) and
    ``credential`` (the identifier of the credential that authenticated it, when one did).  A record that carries them
    is format 9 (feature ``agent_ready``); it holds the declared fields only when the writer declared some."""

    __type_name__ = "proto_db.catalog.Attribution"
    _format_features = frozenset({"semantic_evolution"})
    _fields = dict(tuple((name, TEXT) for name in ATTRIBUTION_FIELDS + AUTHENTICATED_FIELDS) + (("ext", EXT),))
    _required_fields = ()

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        if "agent" not in fields and "principal" not in fields:
            raise ProtoValidationError("Invalid attribution: an attribution names its agent, or the engine its "
                                       "authenticated principal")
        super().__init__(context=context, **fields)

    def _record_features(self, state: dict | None = None) -> frozenset:
        state = self._state() if state is None else state
        if any(name in state for name in AUTHENTICATED_FIELDS):
            return frozenset({"semantic_evolution", "agent_ready"})
        return type(self)._format_features

    def as_dict(self) -> dict | None:
        """The fields of :data:`ATTRIBUTION_FIELDS` this record holds, by name (``ext`` is kept, never
        returned), or ``None`` when it holds only authenticated fields (the writer declared none).  A stored record
        without ``agent`` and without ``principal``, or with a field that is not a non-empty ``str``, is
        ``ProtoCorruptionError``."""
        state = self._state()
        out = {name: state[name] for name in ATTRIBUTION_FIELDS if name in state}
        if not out and self.authenticated() is not None:
            return None
        problem = attribution_problem(out)
        if problem is not None:
            raise ProtoCorruptionError(f"{self.__type_name__} at {self.atom_pointer}: {problem}")
        return out

    def authenticated(self) -> dict | None:
        """The authenticated fields this record holds (:data:`AUTHENTICATED_FIELDS`), each ``None`` when absent, or
        ``None`` when it holds no ``principal`` (the commit was made through no principal)."""
        state = self._state()
        if "principal" not in state:
            if any(name in state for name in AUTHENTICATED_FIELDS):
                raise ProtoCorruptionError(f"{self.__type_name__} at {self.atom_pointer}: authenticated fields "
                                           f"without a principal")
            return None
        out = {name: state.get(name) for name in AUTHENTICATED_FIELDS}
        bad = [name for name, value in out.items() if value is not None and (type(value) is not str or not value)]
        if bad:
            raise ProtoCorruptionError(f"{self.__type_name__} at {self.atom_pointer}: the authenticated fields {bad} "
                                       f"are not non-empty text")
        return out


def attribution_problem(fields) -> str | None:
    """What is wrong with ``fields`` as the fields of an :class:`Attribution`, or ``None``: it must be a
    mapping from names of :data:`ATTRIBUTION_FIELDS`, ``agent`` among them, to non-empty ``str``."""
    if not isinstance(fields, Mapping):
        return f"an attribution is a mapping of {list(ATTRIBUTION_FIELDS)}, not a {type(fields).__name__}"
    unauthenticated = [name for name in AUTHENTICATED_FIELDS if name in fields]
    if unauthenticated:
        return (f"the fields {unauthenticated} are authenticated: the engine sets them from the principal of the "
                f"session, and a caller never declares them")
    unknown = sorted(repr(name) for name in fields if name not in ATTRIBUTION_FIELDS)
    if unknown:
        return f"an attribution has no fields {', '.join(unknown)}; its fields are {list(ATTRIBUTION_FIELDS)}"
    if "agent" not in fields:
        return "an attribution names its agent"
    bad = [name for name in ATTRIBUTION_FIELDS if name in fields and (type(fields[name]) is not str
                                                                       or not fields[name])]
    if bad:
        return f"the attribution fields {bad} are not non-empty text"
    return None


#: The statuses of a :class:`Statement` (spec section 4.1).
STATEMENT_STATUSES = ("proposed", "accepted", "superseded", "retracted")
#: The form of a statement id: ``stmt#`` and 32 lowercase hexadecimal digits.
STATEMENT_ID = re.compile(r"stmt#[0-9a-f]{32}")


class Statement(_CatalogRecord, _Immutable, Atom):
    """An attributed statement about an element of the model (spec section 4.1, decision D74): ``id``
    (``stmt#`` and 32 hexadecimal digits), ``kind``, ``subject`` (an element path), ``value`` (a canonical
    value, or a ref to a catalog record), ``qualifiers`` (its scope), ``status`` (one of
    :data:`STATEMENT_STATUSES`), ``supersedes`` (the id of the statement it accepts, replaces, retracts or
    withdraws), ``reason``, ``evidence`` (references, each a ``str``), ``transaction`` and ``sequence``:
    the version of the DatabaseRoot its commit produced and its position in that commit, written by the
    engine (together they are the commit order every reader composes in), and ``attribution``: a copy of that
    commit's attribution, the fields of :data:`ATTRIBUTION_FIELDS` it declared (an empty map when it declared
    none), written by the engine so that who wrote a statement is read from the statement itself (Task 22i,
    D95).  A record written before ``attribution`` existed has none: its author is the attribution of the
    commit that wrote the version ``transaction``.  A statement is written once; a change is a new statement
    that supersedes it.  Its fields are checked when it is built (``ProtoValidationError``) and when it is read
    (:func:`statement_problem`, ``ProtoCorruptionError``).

    ``authenticated`` (W5, D117; omitted for a commit made through no principal) is a copy of that commit's
    authenticated attribution, ``{"principal", "answerable", "credential"}`` (cell names and the credential's
    identifier; each only when present), written by the engine;
    it puts the record in ``agent_ready`` (format 9)."""

    __type_name__ = "proto_db.catalog.Statement"
    _format_features = frozenset({"semantic_evolution"})
    _fields = dict((("id", TEXT), ("kind", TEXT), ("subject", TEXT), ("value", VALUE_OR_RECORD),
                    ("qualifiers", MAP), ("status", TEXT), ("supersedes", TEXT), ("reason", TEXT),
                    ("evidence", NAMES), ("transaction", INT), ("sequence", INT), ("attribution", MAP),
                    ("authenticated", MAP), ("ext", EXT)))

    def _record_features(self, state: dict | None = None) -> frozenset:
        state = self._state() if state is None else state
        if "authenticated" in state:
            return frozenset({"semantic_evolution", "agent_ready"})
        return type(self)._format_features
    _required_fields = ("id", "kind", "subject", "status", "transaction", "sequence")

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        super().__init__(context=context, **fields)
        problem = statement_problem(fields)
        if problem is not None:
            raise ProtoValidationError(f"Invalid statement: {problem}")


def _is_count(value) -> bool:
    return type(value) is int and value >= 0


def statement_problem(fields) -> str | None:
    """What is wrong with ``fields`` (a mapping of a :class:`Statement`'s fields) as a stored statement, or
    ``None``: the structure only (the kind and the subject are checked against the model by
    :func:`proto_db.semantic.statements.check_statement`)."""
    missing = [name for name in Statement._required_fields if name not in fields]
    if missing:
        return f"it lacks the required fields {missing}"
    if type(fields["id"]) is not str or not STATEMENT_ID.fullmatch(fields["id"]):
        return f"id is {fields['id']!r}, not 'stmt#' and 32 hexadecimal digits"
    for name in ("kind", "subject"):
        if type(fields[name]) is not str or not fields[name]:
            return f"{name} is {fields[name]!r}, not a non-empty str"
    if fields["status"] not in STATEMENT_STATUSES:
        return f"status is {fields['status']!r}, not one of {list(STATEMENT_STATUSES)}"
    supersedes = fields.get("supersedes")
    if supersedes is not None and (type(supersedes) is not str or not STATEMENT_ID.fullmatch(supersedes)):
        return f"supersedes is {supersedes!r}, not a statement id"
    reason = fields.get("reason")
    if reason is not None and type(reason) is not str:
        return f"reason is a {type(reason).__name__}, not a str"
    evidence = fields.get("evidence", ())
    if type(evidence) is not tuple or any(type(ref) is not str for ref in evidence):
        return "evidence is not a tuple of str"
    for name in ("qualifiers", "ext"):
        value = fields.get(name, {})
        if not isinstance(value, Mapping) or any(type(key) is not str for key in value):
            return f"{name} is not a map from str to a value"
    for name in ("transaction", "sequence"):
        if not _is_count(fields[name]):
            return f"{name} is {fields[name]!r}, not a non-negative int"
    attribution = fields.get("attribution")
    if attribution is not None and (not isinstance(attribution, Mapping)
                                    or (attribution and attribution_problem(attribution) is not None)):
        problem = "not a map" if not isinstance(attribution, Mapping) else attribution_problem(attribution)
        return f"attribution is malformed: {problem}"
    authenticated = fields.get("authenticated")
    if authenticated is not None and (not isinstance(authenticated, Mapping) or "principal" not in authenticated
                                      or any(name not in AUTHENTICATED_FIELDS or type(value) is not str or not value
                                             for name, value in authenticated.items())):
        return f"authenticated is malformed: a map of {list(AUTHENTICATED_FIELDS)} to non-empty text, principal among them"
    return None


#: The kinds of a :class:`ValidationReport`: an audit run over every stored entity, or the check of the entities
#: one commit touched.
REPORT_KINDS = ("audit", "commit")


class ValidationReport(_CatalogRecord, _Immutable, Atom):
    """What a check of one operational rule found on one database version (spec section 6.3, decision D77):
    ``rule`` (``Type.constraint``), ``kind`` (one of :data:`REPORT_KINDS`), ``version`` (the database version it
    describes), ``checked`` (the entities evaluated), ``conforming`` (those the rule holds on), ``exempted`` (the
    entities a ``rule_exception`` exempted, not evaluated), ``violators`` (a bounded sample of the cell names of
    the entities it does not hold on, in code-point order) and ``ext``.  A report is about one version and never
    becomes stale.  Its fields are checked when it is built (``ProtoValidationError``) and when it is read
    (:func:`validation_report_problem`, ``ProtoCorruptionError``)."""

    __type_name__ = "proto_db.catalog.ValidationReport"
    _format_features = frozenset({"semantic_evolution"})
    _fields = dict((("rule", TEXT), ("kind", TEXT), ("version", INT), ("checked", INT), ("conforming", INT),
                    ("exempted", INT), ("violators", NAMES), ("ext", EXT)))
    _required_fields = ("rule", "kind", "version", "checked", "conforming", "exempted")

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        super().__init__(context=context, **fields)
        problem = validation_report_problem(fields)
        if problem is not None:
            raise ProtoValidationError(f"Invalid validation report: {problem}")


def validation_report_problem(fields) -> str | None:
    """What is wrong with ``fields`` (a mapping of a :class:`ValidationReport`'s fields), or ``None``."""
    missing = [name for name in ValidationReport._required_fields if name not in fields]
    if missing:
        return f"it lacks the required fields {missing}"
    if type(fields["rule"]) is not str or not fields["rule"]:
        return f"rule is {fields['rule']!r}, not a non-empty str"
    if fields["kind"] not in REPORT_KINDS:
        return f"kind is {fields['kind']!r}, not one of {list(REPORT_KINDS)}"
    for name in ("version", "checked", "conforming", "exempted"):
        if not _is_count(fields[name]):
            return f"{name} is {fields[name]!r}, not a non-negative int"
    if fields["conforming"] > fields["checked"]:
        return f"conforming ({fields['conforming']}) exceeds checked ({fields['checked']})"
    violators = fields.get("violators", ())
    if type(violators) is not tuple or any(type(name) is not str or not name for name in violators):
        return "violators is not a tuple of cell names"
    ext = fields.get("ext", {})
    if not isinstance(ext, Mapping) or any(type(key) is not str for key in ext):
        return "ext is not a map from str to a value"
    return None


#: The operations of a :class:`Migration` (spec section 7.1).
MIGRATION_OPS = ("rename", "change_type", "relax", "tighten", "attribute_to_role", "relation_to_relationship",
                 "reclassify", "retire", "promote_note")
#: The states of a :class:`Migration`, in the only order a migration moves through them.
MIGRATION_STATES = ("declared", "backfilling", "complete")


class Migration(_CatalogRecord, _Immutable, Atom):
    """A declared change of the model (spec section 7.1, decision D78), the value of a ``migration`` statement:
    ``op`` (one of :data:`MIGRATION_OPS`), ``from`` and ``to`` (the element before and after: refs to an
    :class:`Attribute`, :class:`Role`, :class:`Entity`, :class:`Relationship` or :class:`Constraint` record),
    ``conversion`` (a ref to an :class:`Expression` whose current element is the stored record: how an old value
    becomes a new one), ``state`` (one of :data:`MIGRATION_STATES`) and ``ext``.  ``from``, ``to`` and ``conversion``
    have the field kind :data:`RECORD`.  Its ``op`` and ``state`` are checked when it is built
    (``ProtoValidationError``) and when it is read (:func:`migration_problem`, ``ProtoCorruptionError``); the records
    it refers to are checked by :mod:`proto_db.catalog.model`."""

    __type_name__ = "proto_db.catalog.Migration"
    _format_features = frozenset({"semantic_evolution"})
    _fields = dict((("op", TEXT), ("from", RECORD), ("to", RECORD), ("conversion", RECORD), ("state", TEXT),
                    ("ext", EXT)))
    _required_fields = ("op", "state")

    def __init__(self, *, context: PersistenceContext | None = None, **fields):
        super().__init__(context=context, **fields)
        problem = migration_problem(fields)
        if problem is not None:
            raise ProtoValidationError(f"Invalid migration: {problem}")


def migration_problem(fields) -> str | None:
    """What is wrong with ``fields`` (a mapping of a :class:`Migration`'s fields) as a stored migration, or ``None``:
    its required fields, its ``op`` and its ``state``."""
    missing = [name for name in Migration._required_fields if name not in fields]
    if missing:
        return f"it lacks the required fields {missing}"
    if fields["op"] not in MIGRATION_OPS:
        return f"op is {fields['op']!r}, not one of {list(MIGRATION_OPS)}"
    if fields["state"] not in MIGRATION_STATES:
        return f"state is {fields['state']!r}, not one of {list(MIGRATION_STATES)}"
    ext = fields.get("ext", {})
    if not isinstance(ext, Mapping) or any(type(key) is not str for key in ext):
        return "ext is not a map from str to a value"
    return None


class Enumeration(_CatalogRecord, _Immutable, Atom):
    """A named enumeration (spec section 11, decision D84): ``name`` (a dotted name, in the namespace of the type
    names: perennial, E3), ``values`` (its values, each a ``str``, in declaration order), ``enforced`` (``True``: a
    write of another value is refused, a structural rule; omitted when false: an operational rule of level
    ``described``), ``meaning``, ``provenance`` (the modules that declare it, in load order; composed) and ``ext``.  A
    field names it with ``Attribute.enumeration``; what each value means is a ``value_meaning`` statement about the
    field's value (``Type.field=value``).  Feature ``semantic_evolution``."""

    __type_name__ = "proto_db.catalog.Enumeration"
    _format_features = frozenset({"semantic_evolution"})
    _fields = dict((("name", TEXT), ("values", NAMES), ("enforced", BOOL), ("meaning", TEXT), ("provenance", NAMES),
                    ("ext", EXT)))
    _required_fields = ("name", "values")


#: The record types each field of kind :data:`RECORD` refers to.
RECORD_TYPES = {"from": (Attribute, Role, Entity, Relationship, Constraint),
                "to": (Attribute, Role, Entity, Relationship, Constraint), "conversion": (Expression,)}

#: The catalog's built-in record types, in alias order: 24 to 34 (feature ``catalog``), then 35 to 39
#: (feature ``semantic_evolution``).
CATALOG_RECORD_TYPES = (SemanticCatalog, Module, Extension, Entity, Relationship, Attribute, Role, Intent,
                        Constraint, Expression, IntentRecord, Attribution, Statement, ValidationReport, Migration,
                        Enumeration)


def _intent_record_problem(record: IntentRecord) -> str | None:
    """What is wrong with the fields of ``record``, or ``None``."""
    intent = record.intent
    if type(intent) is not tuple or len(intent) != 2 or any(type(part) is not str or not part for part in intent):
        return f"intent is {intent!r}, not a pair of a type name and an intent name"
    if type(record.target) is not str or not record.target:
        return f"target is {record.target!r}, not a cell name"
    arguments = record.arguments
    if not isinstance(arguments, Mapping) or any(type(name) is not str for name in arguments):
        return f"arguments is {type(arguments).__name__}, not a map from parameter name to value"
    transaction = record.transaction
    if type(transaction) is not int or transaction < 0:
        return f"transaction is {transaction!r}, not a database version number"
    return None


def _corrupt(root: str, detail: str) -> ProtoCorruptionError:
    return ProtoCorruptionError(f"Semantic root {root!r}: {detail}")


def semantic_catalog_root(objects) -> SemanticCatalog | None:
    """The value of :data:`SEMANTIC_CATALOG_ROOT` in the roots dictionary ``objects`` (a version's roots),
    or ``None`` when it is absent; a value that is not a :class:`SemanticCatalog` is
    ``ProtoCorruptionError``."""
    return semantic_catalog_value(objects.get_at(SEMANTIC_CATALOG_ROOT, None))


def semantic_catalog_value(value) -> SemanticCatalog | None:
    """``value``, the value of :data:`SEMANTIC_CATALOG_ROOT` read from a version (``None``: absent), checked:
    a value that is not a :class:`SemanticCatalog` is ``ProtoCorruptionError``."""
    if value is not None and not isinstance(value, SemanticCatalog):
        raise _corrupt(SEMANTIC_CATALOG_ROOT, f"its value is a {type(value).__name__}, not a "
                                              f"{SemanticCatalog.__type_name__}")
    return value


def intent_log_root(objects) -> List | None:
    """The value of :data:`INTENT_LOG_ROOT` in the roots dictionary ``objects``, or ``None`` when it is
    absent; a value that is not a ``List`` is ``ProtoCorruptionError``.  Its elements are checked when
    they are read (:func:`intent_records`)."""
    value = objects.get_at(INTENT_LOG_ROOT, None)
    if value is not None and not isinstance(value, List):
        raise _corrupt(INTENT_LOG_ROOT, f"its value is a {type(value).__name__}, not a List")
    return value


def intent_records(log: List) -> tuple:
    """The :class:`IntentRecord` records of the intent log ``log``, in order.  An element that is not an
    IntentRecord, or one whose fields are malformed, is ``ProtoCorruptionError`` naming its position."""
    out = []
    for position, record in enumerate(log.elements()):
        if not isinstance(record, IntentRecord):
            raise _corrupt(INTENT_LOG_ROOT, f"element {position} is a {type(record).__name__}, not an "
                                            f"{IntentRecord.__type_name__}")
        problem = _intent_record_problem(record)
        if problem is not None:
            raise _corrupt(INTENT_LOG_ROOT, f"element {position}: {problem}")
        out.append(record)
    return tuple(out)


def statements_root(objects) -> Dictionary | None:
    """The value of :data:`STATEMENTS_ROOT` in the roots dictionary ``objects``, or ``None`` when it is
    absent; a value that is not a ``Dictionary`` is ``ProtoCorruptionError``.  Its entries are checked when
    they are read (:func:`proto_db.semantic.statements.statement_items`)."""
    return statements_value(objects.get_at(STATEMENTS_ROOT, None))


def statements_value(value) -> Dictionary | None:
    """``value``, the value of :data:`STATEMENTS_ROOT` read from a version (``None``: absent), checked: a value
    that is not a ``Dictionary`` is ``ProtoCorruptionError``."""
    if value is not None and type(value) is not Dictionary:
        raise _corrupt(STATEMENTS_ROOT, f"its value is a {type(value).__name__}, not a Dictionary")
    return value


def reports_root(objects) -> Dictionary | None:
    """The value of :data:`REPORTS_ROOT` in the roots dictionary ``objects``, or ``None`` when absent; a value that
    is not a ``Dictionary`` is ``ProtoCorruptionError``.  Its entries are checked when they are read
    (:func:`audit_reports`)."""
    return reports_value(objects.get_at(REPORTS_ROOT, None))


def reports_value(value) -> Dictionary | None:
    """``value``, the value of :data:`REPORTS_ROOT` read from a version (``None``: absent), checked."""
    return _report_table_value(REPORTS_ROOT, value)


def audit_reports(table: Dictionary | None) -> dict:
    """The audit reports of ``table`` (``None``: none) as ``{rule: report}``, each report a dict of its fields
    (``violators`` a list, ``ext`` left out).  An entry that is not a :class:`ValidationReport` of kind ``audit``
    stored under its own rule name, or a malformed one, is ``ProtoCorruptionError`` naming the rule."""
    return _report_table(REPORTS_ROOT, "audit", table)


def write_reports_root(objects) -> Dictionary | None:
    """The value of :data:`WRITE_REPORTS_ROOT` in the roots dictionary ``objects``, or ``None`` when absent; a value
    that is not a ``Dictionary`` is ``ProtoCorruptionError``.  Its entries are checked when they are read
    (:func:`write_reports`)."""
    return write_reports_value(objects.get_at(WRITE_REPORTS_ROOT, None))


def write_reports_value(value) -> Dictionary | None:
    """``value``, the value of :data:`WRITE_REPORTS_ROOT` read from a version (``None``: absent), checked."""
    return _report_table_value(WRITE_REPORTS_ROOT, value)


def write_reports(table: Dictionary | None) -> dict:
    """The write reports of ``table`` (``None``: none) as ``{rule: report}``, each the report of the latest commit
    that found a violation of the rule since its latest audit, a dict of its fields (``violators`` a list, ``ext``
    left out).  An entry that is not a :class:`ValidationReport` of kind ``commit`` stored under its own rule name, or
    a malformed one, is ``ProtoCorruptionError`` naming the rule."""
    return _report_table(WRITE_REPORTS_ROOT, "commit", table)


def _report_table_value(root: str, value) -> Dictionary | None:
    """``value``, the value of the report root ``root`` (:data:`REPORTS_ROOT`, :data:`WRITE_REPORTS_ROOT`) read from
    a version (``None``: absent): a value that is not a ``Dictionary`` is ``ProtoCorruptionError`` naming ``root``."""
    if value is not None and type(value) is not Dictionary:
        raise _corrupt(root, f"its value is a {type(value).__name__}, not a Dictionary")
    return value


def _report_table(root: str, kind: str, table: Dictionary | None) -> dict:
    """The reports of ``table``, the value of the report root ``root`` (``None``: none), as ``{rule: report}``, each
    a dict of its fields (``violators`` a list, ``ext`` left out).  The one reader of both report roots: an entry
    that is not a :class:`ValidationReport` of kind ``kind`` stored under its own rule name, or a malformed one, is
    ``ProtoCorruptionError`` naming ``root`` and the rule."""
    if table is None:
        return {}
    out = {}
    for rule, record in table.items():
        if not isinstance(record, ValidationReport):
            raise _corrupt(root, f"entry {rule!r} is a {type(record).__name__}, not a "
                                 f"{ValidationReport.__type_name__}")
        state = record._state()
        problem = validation_report_problem(state)
        if problem is None and state["kind"] != kind:
            problem = f"kind is {state['kind']!r}, not {kind!r}"
        if problem is None and state["rule"] != rule:
            problem = f"it is stored under {rule!r} but reports {state['rule']!r}"
        if problem is not None:
            raise _corrupt(root, f"entry {rule!r}: {problem}")
        report = {name: state[name] for name in ValidationReport._required_fields}
        report["violators"] = list(state.get("violators", ()))
        out[rule] = report
    return out


def commit_report_root(objects) -> List | None:
    """The value of :data:`COMMIT_REPORT_ROOT` in the roots dictionary ``objects``, or ``None`` when it is absent;
    a value that is not a ``List`` is ``ProtoCorruptionError``.  Its elements are checked when they are read
    (:func:`commit_reports`)."""
    return commit_report_value(objects.get_at(COMMIT_REPORT_ROOT, None))


def commit_report_value(value) -> List | None:
    """``value``, the value of :data:`COMMIT_REPORT_ROOT` read from a version (``None``: absent), checked: a value
    that is not a ``List`` is ``ProtoCorruptionError``."""
    if value is not None and not isinstance(value, List):
        raise _corrupt(COMMIT_REPORT_ROOT, f"its value is a {type(value).__name__}, not a List")
    return value


def commit_reports(log: List | None) -> list:
    """The reports of the commit report ``log`` (``None``: none) as dicts of their fields (``violators`` a list,
    ``ext`` left out), in order.  An element that is not a :class:`ValidationReport` of kind ``commit``, or a
    malformed one, is ``ProtoCorruptionError`` naming its position."""
    if log is None:
        return []
    out = []
    for position, record in enumerate(log.elements()):
        if not isinstance(record, ValidationReport):
            raise _corrupt(COMMIT_REPORT_ROOT, f"element {position} is a {type(record).__name__}, not a "
                                               f"{ValidationReport.__type_name__}")
        state = record._state()
        problem = validation_report_problem(state)
        if problem is None and state["kind"] != "commit":
            problem = f"kind is {state['kind']!r}, not 'commit'"
        if problem is not None:
            raise _corrupt(COMMIT_REPORT_ROOT, f"element {position}: {problem}")
        report = {name: state[name] for name in ValidationReport._required_fields}
        report["violators"] = list(state.get("violators", ()))
        out.append(report)
    return out


def notes_root(objects) -> Dictionary | None:
    """The value of :data:`NOTES_ROOT` in the roots dictionary ``objects``, or ``None`` when it is absent; a value that
    is not a ``Dictionary`` is ``ProtoCorruptionError``.  Its entries are checked when they are read
    (:func:`entity_notes`)."""
    return notes_value(objects.get_at(NOTES_ROOT, None))


def notes_value(value) -> Dictionary | None:
    """``value``, the value of :data:`NOTES_ROOT` read from a version (``None``: absent), checked: a value that is not a
    ``Dictionary`` is ``ProtoCorruptionError``."""
    if value is not None and type(value) is not Dictionary:
        raise _corrupt(NOTES_ROOT, f"its value is a {type(value).__name__}, not a Dictionary")
    return value


def entity_notes(table: Dictionary | None, cell: str) -> dict:
    """The notes of the entity whose cell is ``cell`` in ``table`` (the value of :data:`NOTES_ROOT`; ``None``: none) as
    ``{note name: value}``; ``{}`` when it has none.  An entry that is not a ``Dictionary`` from a non-empty ``str``
    to a value is ``ProtoCorruptionError`` naming the cell."""
    if table is None:
        return {}
    entry = table.get_at(cell, None)
    if entry is None:
        return {}
    if type(entry) is not Dictionary:
        raise _corrupt(NOTES_ROOT, f"entry {cell!r} is a {type(entry).__name__}, not a Dictionary")
    out = {}
    for name, value in entry.items():
        if type(name) is not str or not name or value is None:
            raise _corrupt(NOTES_ROOT, f"entry {cell!r} holds {name!r}: {value!r}, not a note name and a value")
        out[name] = value
    return out
