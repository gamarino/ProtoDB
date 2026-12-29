"""Statements about the model: the single primitive of model evolution (spec section 4; decisions D74, D76).

A statement is an attributed record about an element of the model (:class:`~proto_db.catalog.atoms.Statement`,
alias 36), kept in the root ``__semanticStatements`` (a Dictionary from statement id to Statement).  It is
written once and never edited: a change is a new statement that ``supersedes`` it.

Lifecycle
    ``propose`` writes a statement ``proposed``.  ``accept`` writes one ``accepted`` with the proposal's
    content, superseding it; ``replace`` writes one ``accepted`` with a new value, superseding a statement in
    force; ``retract`` writes one ``retracted`` superseding a statement in force; ``withdraw`` writes one
    ``superseded`` that closes a proposal without accepting it.  A statement is **in force** when its status is
    ``accepted`` and no statement supersedes it (:func:`in_force`); a proposal is **open** while its status is
    ``proposed`` and none supersedes it.  ``accept``, ``replace`` and ``retract`` change the in-force set, so
    the acceptance policy is evaluated for them (:func:`run_accept_policy`, spec section 4.8); ``propose`` and
    ``withdraw`` change nothing anyone reads, and the policy never sees them.

Commit order (spec section 4.3)
    Each stored statement carries ``transaction`` (the version of the DatabaseRoot its commit produced) and
    ``sequence`` (its position in that commit), written by the engine under the root lock.  The composition
    folds the statements in force sorted by ``(transaction, sequence)``: a total order stored in the data, so
    every process and every language composes the same catalog from the same version.  Never the key order:
    ids are random.

Kinds (spec section 4.2; D74's kinds table)
    :data:`STATEMENT_KINDS`.  A kind composes into the catalog (:data:`COMPOSED_KINDS`), is a **note** that
    ``describe`` returns under ``notes`` (:data:`NOTE_KINDS`), or is a ``hidden_label``, which only
    ``check_answerable`` reads.  The subject grammar (:func:`check_statement`): ``Type`` or ``Type.name`` (an
    attribute, a role, an intent or a constraint), ``Type.attr=value`` for a ``value_meaning`` only, ``Type.name``
    with a free name for a ``defined_concept``, ``Type`` or ``module:name`` for a ``verified_query``,
    ``Type.constraint`` naming an operational rule for a ``rule_level`` and, where the rule is declared, for a
    ``rule_exception`` (phase 4, D77; :mod:`proto_db.semantic.rules`), and ``Type`` or ``Type.name`` by its current
    name for a ``migration`` (phase 5, D78; :mod:`proto_db.semantic.migrations`), whose value is a
    :class:`~proto_db.catalog.atoms.Migration` record, a type of the model for a ``data_extension`` (phase 6,
    D76), whose value is an :class:`~proto_db.catalog.atoms.Extension` record of a data module (``data:<module>``;
    :func:`_check_data_statement`), and a free type name for a ``data_type`` (D110), whose value is the Extension
    record of a data module that declares that entity type (its supertypes, elements and descriptive fields;
    :func:`data_type_item`).  A subject that names an element by an alias (a name a rename left) resolves to
    the element; a statement that states a value about a retired element is refused.

Composition (:func:`compose_statements`)
    The composed catalog is the fold of the code modules (layer 1, :func:`~proto_db.semantic.compose.compose_modules`),
    then the ``data_extension`` and ``data_type`` statements in force (layer 2, data modules: :func:`_data_layer`,
    phase 6 and D110), then the other statements in force (layer 3), each layer in commit order.  A ``definition`` composes into the ``meaning`` of its subject (the ``und`` text, else the
    text of the smallest language tag), and into the copies of an element its subtypes inherit unless a more
    specific type redefines that element's meaning, in the code or by a definition in force (the most specific
    element wins, whatever the commit order); a ``pref_label`` into its ``label``, per language, by the same rule;
    an ``alt_label`` adds its texts to the ``synonyms`` of the element and of every copy; a ``defined_concept`` adds
    a computed attribute to its type and subtypes, evaluated from its expression on read
    (:func:`is_defined_concept`).  A statement composes only into free fields, and its id joins the composed
    element's ``provenance`` after the modules.  A ``rule_level`` composes into the ``level`` of an operational
    rule, by the precedence of a ``definition`` (D77).  A ``migration`` composes what it changes (D78): a ``rename``
    renames its element (and the copies its subtypes inherit) and appends the old name to its ``aliases``, a
    ``change_type`` sets its ``value_type``, a ``retire`` sets ``retired`` on the element or the type.  Migrations
    compose at the place of their first acceptance: a replacement that moves one to another state keeps its place,
    so a rename stays before a later migration of the new name.  The stored ``SemanticCatalog`` keeps the code layer as
    ``code_entities`` when it differs from the full composition, so a reader verifies the code layer against its
    own code and layer 3 against the stored statements (spec section 4.4).

Qualified views (:func:`applicable`, :func:`view`; spec section 4.6)
    The stored catalog is the unqualified view: a qualified statement composes into no unqualified view.  A read
    that passes qualifiers composes, after the unqualified statements, those whose qualifiers are a subset of the
    given ones, by ascending specificity, then commit order.  Two statements in force of one subject and kind and
    equal specificity that disagree (in one scope, unqualified included, or in different scopes) are a conflict,
    reported and never applied: a new value is stated with ``replace`` (E1).

Coverage (:func:`coverage`)
    Per attribute of a type: its declared ``origin``, how many entities hold a value, and the source of each
    entity's current version, from the history.

The composition is engine code over catalog records: it runs at commit under the root lock and evaluates no
expression and no user code (P-C).  The acceptance policy is user code: it runs when the status-changing call
is made, outside every lock.
"""
from __future__ import annotations

import copy
import threading
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping

from ..catalog.atoms import (LEGACY_CARDINALITIES, STATEMENT_ID, STATEMENT_STATUSES, STATEMENTS_ROOT, Statement,
                             statement_problem)
from ..catalog.model import check_extension_item, record_item
from ..core.atom import Atom
from ..errors import ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from ..purity import check_not_holding_root

__all__ = ["ACTS", "act", "attributions", "STATUSES", "STATEMENT_KINDS", "LANGUAGE_KINDS", "MAPPING_RELATIONS", "ORIGINS", "COMPOSED_KINDS",
           "NOTE_KINDS", "MULTI_VALUED_KINDS", "STATEMENT_FIELDS", "new_statement_id", "check_statement", "in_force",
           "applicable", "view", "same_value", "is_defined_concept", "plain", "coverage",
           "compose_statements", "default_accept_policy", "run_accept_policy", "statement_items", "stored_migrations",
           "statement_record", "statement_view", "is_statement_id", "POLICY_REFUSAL", "DATA_MODULE_PREFIX",
           "is_data_declared", "is_catalog_computed", "extension_item", "DataLayerRefusal", "query_parameters",
           "without_parameters", "bind_parameters", "check_verified_reads", "resolve_subject", "QUALIFIED_CONCEPT_REFUSAL",
           "qualified_concepts", "DATA_KINDS", "data_type_item", "data_type_value", "is_data_type"]

#: Why a ``defined_concept`` that states qualifiers is refused when it is proposed, accepted or replaced (D101): every
#: query reads the model without qualifiers, so no query would ever compute it.  A stored one (written before the
#: refusal) still reads, is described as not computed, and is retracted as any other statement.
QUALIFIED_CONCEPT_REFUSAL = (
    "a defined concept takes no qualifiers: queries read the model without qualifiers, so no query would ever compute "
    "a definition scoped by them, while describe would show it as if it were in force. State the concept without "
    "qualifiers; when the computation differs by case, state one concept per case, each under its own name (for "
    "example amount_ar and amount_us); to scope what a concept means rather than how it is computed, write a "
    "definition or a scope note about it, which take qualifiers. A qualified defined concept already stored is "
    "retracted, then stated again without qualifiers.")
#: The statuses of a statement, in lifecycle order.
STATUSES = STATEMENT_STATUSES
#: The kinds this revision reads (spec section 4.2): a kind is added with its reader, never before (S2).
STATEMENT_KINDS = frozenset({"definition", "scope_note", "example", "history_note", "editorial_note", "pref_label",
                             "alt_label", "hidden_label", "value_meaning", "not_to_confuse_with", "mapping",
                             "defined_concept", "origin", "verified_query", "rule_level", "rule_exception",
                             "migration", "data_extension", "data_type"})
#: The kinds whose value is a map from language tag to text.
LANGUAGE_KINDS = frozenset({"definition", "scope_note", "example", "history_note", "editorial_note", "pref_label",
                            "alt_label", "hidden_label", "value_meaning"})
#: The relations of a ``mapping`` (SKOS mapping properties).
MAPPING_RELATIONS = ("exact", "close", "broader", "narrower")
#: The values of an ``origin``: how the values of its subject come to be.
ORIGINS = ("entered", "derived", "imported", "inferred")
#: The kinds that compose into the catalog: ``definition`` into ``meaning``, ``pref_label`` into ``label``,
#: ``alt_label`` into ``synonyms``, ``defined_concept`` into a computed attribute, ``rule_level`` into the ``level``
#: of an operational rule (D77), ``migration`` into the element it changes (D78), ``data_extension`` into the
#: elements it declares (layer 2, D76), ``data_type`` into the type it declares (layer 2, D110).
COMPOSED_KINDS = frozenset({"definition", "pref_label", "alt_label", "defined_concept", "rule_level", "migration",
                            "data_extension", "data_type"})
#: The kinds of layer 2 (data modules): composed in commit order among themselves, after the code and before every
#: other statement (D76, D110).  Neither is ever retracted nor replaced: the names it declared are perennial.
DATA_KINDS = frozenset({"data_extension", "data_type"})
#: The kinds ``describe`` shows as notes of their subject: every kind that does not compose, but ``hidden_label``,
#: which matches terms (``check_answerable``) and is never shown.
NOTE_KINDS = STATEMENT_KINDS - COMPOSED_KINDS - {"hidden_label"}
#: The kinds of which a subject holds several values at once (they accumulate, so they never conflict); a subject
#: holds one value of every other kind.
MULTI_VALUED_KINDS = frozenset({"alt_label", "hidden_label", "example", "not_to_confuse_with", "mapping",
                                "verified_query", "rule_exception", "migration", "data_extension"})
_LABEL_KINDS = frozenset({"pref_label", "alt_label", "hidden_label"})
#: The fields of a statement, in the order of the record (``ext`` is kept, never returned).
STATEMENT_FIELDS = tuple(name for name in Statement._fields if name != "ext")
#: The message of a status change the acceptance policy refuses.
POLICY_REFUSAL = "the acceptance policy refuses this statement"
#: The element collections of a composed entity, in the order a subject's element name is looked up.
_ELEMENT_FIELDS = ("attributes", "roles", "intents", "constraints")
#: The prefix of the module of a data extension (``data:<module>``): what its elements' ``provenance`` names.
DATA_MODULE_PREFIX = "data:"


def new_statement_id() -> str:
    """A new statement id: ``stmt#`` and the 32 hexadecimal digits of a random UUID."""
    return "stmt#" + uuid.uuid4().hex


# -- subjects -------------------------------------------------------------------------------------------

def resolve_subject(entities: Mapping, subject: str):
    """``(type name, element field, element name)`` of ``subject`` in the composed ``entities``: a type
    (``(type, None, None)``) or an element of one (``Type.name``, looked up in its attributes, roles, intents
    and constraints, in that order, then by the aliases a rename left: the element's current name is returned);
    ``None`` when the model has no such element.  A subject that names a type is the type, even when it could also
    be read as ``Type.name`` of another type (a type ``a.B`` and an element ``B`` of a type ``a``)."""
    if subject in entities:
        return subject, None, None
    type_name, dot, name = subject.rpartition(".")
    entity = entities.get(type_name) if dot else None
    if entity is None or not name:
        return None
    for field in _ELEMENT_FIELDS:
        if any(element["name"] == name for element in entity.get(field, ())):
            return type_name, field, name
    for field in _ELEMENT_FIELDS:
        for element in entity.get(field, ()):
            if name in element.get("aliases", ()):
                return type_name, field, element["name"]
    return None


def _element_of(entities: Mapping, resolved: tuple):
    """The composed item ``resolved`` (:func:`resolve_subject`) names: the entity, or the element."""
    type_name, field, name = resolved
    if field is None:
        return entities[type_name]
    return next(element for element in entities[type_name][field] if element["name"] == name)


def is_defined_concept(element: Mapping) -> bool:
    """Whether the composed element ``element`` is a defined concept: a computed attribute that no module
    declares, only statements (its ``provenance`` holds statement ids only).  It is evaluated from its
    expression when read, since no code declares it."""
    provenance = element.get("provenance")
    return (element.get("kind") == "computed" and bool(provenance)
            and all(is_statement_id(origin) for origin in provenance))


def is_data_declared(element: Mapping) -> bool:
    """Whether the composed element ``element`` was declared by a data module (layer 2): its ``provenance`` starts
    with ``data:<module>``, so no code declares it."""
    provenance = element.get("provenance")
    return bool(provenance) and type(provenance[0]) is str and provenance[0].startswith(DATA_MODULE_PREFIX)


def is_catalog_computed(element: Mapping) -> bool:
    """Whether the composed element ``element`` is a computed attribute only the catalog declares: a defined concept
    (:func:`is_defined_concept`) or a computed attribute a data module declared (:func:`is_data_declared`).  No code
    resolves it, so it is evaluated from its expression when read (D76)."""
    return element.get("kind") == "computed" and (is_defined_concept(element) or is_data_declared(element))


# -- checking -------------------------------------------------------------------------------------------

def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid statement: {detail}")


def _check_subject(model: Mapping, kind: str, subject, stating: bool) -> None:
    """Check the subject grammar of spec section 4.1 for a statement of ``kind``: ``Type`` or ``Type.name`` (an
    attribute, a role, an intent or a constraint); ``Type.attr=value`` for a ``value_meaning`` only, ``value`` one
    the attribute declares; ``Type.name`` with a name free on the type and its subtypes for a ``defined_concept``
    that states a value (``stating``: a retraction or a withdrawal of one needs its type only, so a name a module
    declared since never blocks it); ``Type`` or ``module:name`` (an installed module) for a ``verified_query``."""
    entities = model["entities"]
    if type(subject) is not str or not subject:
        raise _invalid(f"the subject is an element path (a non-empty str), not {subject!r}")
    if kind == "value_meaning":
        path, equals, value = subject.partition("=")
        resolved = resolve_subject(entities, path) if equals else None
        if resolved is None or resolved[1] != "attributes":
            raise _invalid(f"the subject of a 'value_meaning' statement is 'Type.attr=value', a value of an attribute "
                           f"of the model, not {subject!r}")
        element = next(e for e in entities[resolved[0]]["attributes"] if e["name"] == resolved[2])
        if value not in element.get("values", ()):
            raise _invalid(f"{path!r} declares no value {value!r}; its values are {list(element.get('values', ()))}")
        return
    if "=" in subject:
        raise _invalid(f"a subject 'Type.attr=value' ({subject!r}) is the subject of a 'value_meaning' statement only")
    if ":" in subject:
        module, _, name = subject.partition(":")
        if kind != "verified_query":
            raise _invalid(f"a subject 'module:name' ({subject!r}) is the subject of a 'verified_query' statement only")
        if module not in model.get("modules", {}) or not name:
            raise _invalid(f"the subject {subject!r} is not 'module:name' of an installed module")
        return
    if kind == "defined_concept":
        _check_free(model, subject, stating)
        return
    if kind == "data_type":
        _check_new_type_name(model, subject, stating)
        return
    resolved = resolve_subject(entities, subject)
    if resolved is None and kind == "data_extension":
        raise _invalid(f"a data module extends a type of the model, and {subject!r} is none; a new type is declared "
                       f"with declare_type (a statement of kind 'data_type')")
    if resolved is None:
        raise _invalid(f"the subject {subject!r} is not an element of the model (a type, or a type's attribute, "
                       f"role, intent or constraint: 'Type.name')")
    if stating and kind != "migration":
        from .migrations import is_retired
        if is_retired(entities[resolved[0]]) or is_retired(_element_of(entities, resolved)):
            raise _invalid(f"{subject!r} is retired: a statement about it states nothing current (its name is "
                           f"perennial)")
    if kind == "data_extension" and resolved[1] is not None:
        raise _invalid(f"the subject of a 'data_extension' statement is the type it extends, not {subject!r}")
    if kind == "verified_query" and resolved[1] is not None:
        raise _invalid(f"the subject of a 'verified_query' statement is a type or 'module:name', not {subject!r}")
    if kind in _LABEL_KINDS and resolved[1] in ("intents", "constraints"):
        raise _invalid(f"an intent or a constraint has no label: the subject of a {kind!r} statement is a type, an "
                       f"attribute or a role, not {subject!r}")
    if kind in _RULE_KINDS:
        _check_rule_subject(entities, kind, subject, resolved, stating)


#: The kinds about a rule (spec section 6; D77): their subject is an operational rule, ``Type.constraint``.
_RULE_KINDS = frozenset({"rule_level", "rule_exception"})


def _check_rule_subject(entities: Mapping, kind: str, subject: str, resolved: tuple, stating: bool) -> None:
    """The subject of a ``rule_level`` or ``rule_exception`` is a constraint of the model (``Type.constraint``), and,
    for a statement that states a value (``stating``), an operational one: a structural rule changes level only
    through a migration and admits no exception (spec sections 6.1 and 6.2); a retraction or a withdrawal needs the
    rule only.  An exception names the rule where it is declared (the name its reports carry), not an inherited copy
    of it."""
    from .rules import effective_level, rule_name
    type_name, field, name = resolved
    if field != "constraints":
        raise _invalid(f"the subject of a {kind!r} statement is a rule, 'Type.constraint', not {subject!r}")
    constraint = next(c for c in entities[type_name]["constraints"] if c["name"] == name)
    if stating and effective_level(constraint) == "structural":
        what = ("admits no exception: a structural rule with legitimate exceptions is an operational rule"
                if kind == "rule_exception" else "changes level only through a migration (tighten or relax)")
        raise _invalid(f"{subject!r} is a structural rule (enforced), which {what}")
    if kind == "rule_exception" and rule_name(type_name, constraint) != subject:
        raise _invalid(f"an exception names the rule where it is declared, {rule_name(type_name, constraint)!r}, "
                       f"not {subject!r}")


def _check_rule_level_checkable(entities: Mapping, subject: str, level: str) -> None:
    """A ``rule_level`` that a commit checks (``warned`` or ``audited``) is refused on a rule the commit cannot check,
    one that reads beyond its entity's own attributes (:func:`proto_db.semantic.rules.unchecked_reason`): a rule
    would be presented as checked while every commit skips it.  The refusal a module meets for the same level
    (:func:`proto_db.semantic.constraints.check_enforceable`), here attributed to the statement (D77)."""
    from .rules import unchecked_reason
    type_name, _, name = resolve_subject(entities, subject)
    constraint = next(c for c in entities[type_name]["constraints"] if c["name"] == name)
    reason = unchecked_reason(entities[type_name], {**constraint, "level": level})
    if reason is not None:
        raise _invalid(f"{subject!r} cannot be raised to the level {level!r}: {reason}; it stays 'described'")


def _check_free(model: Mapping, subject: str, stating: bool) -> None:
    """A ``defined_concept`` names ``Type.name``: a type of the model and, when it states a value, a name that no
    element of the type or of its subtypes holds, but a defined concept (one of the same name is replaced)."""
    from .compose import subtypes
    entities = model["entities"]
    type_name, dot, name = subject.rpartition(".")
    if not dot or type_name not in entities or not name.isidentifier():
        raise _invalid(f"the subject of a 'defined_concept' statement is 'Type.name', a type of the model and a new "
                       f"name, not {subject!r}")
    if not stating:
        return
    from .compose import linearization
    for owner in sorted(set(subtypes(model, type_name)) | set(linearization(model, type_name))):
        for field in _ELEMENT_FIELDS:
            for element in entities[owner].get(field, ()):
                if name in element.get("aliases", ()) or (element["name"] == name and element.get("retired")):
                    raise _invalid(f"the name {name!r} is perennial on {owner!r} (an alias a rename left, or a "
                                   f"retired element): a name in the model is never reused")
    for owner in sorted(subtypes(model, type_name)):
        for field in _ELEMENT_FIELDS:
            if any(e["name"] == name and not is_defined_concept(e) for e in entities[owner].get(field, ())):
                raise _invalid(f"the name {name!r} is not free on {owner!r}: a defined concept takes a name that no "
                               f"element of the type or of its subtypes holds")


def _check_new_type_name(model: Mapping, subject: str, stating: bool) -> None:
    """The subject of a ``data_type`` is the name of the type it declares: a persisted type name (a dotted name of two
    or more ASCII identifiers, such as ``acme.service.Visit``) and, when it states a value, a free one: no type of the
    model holds it (a code type, a type declared as data, or a retired type, whose name is perennial) and no named
    enumeration (one namespace of names)."""
    from ..core.atom import TYPE_NAME_PATTERN
    if not TYPE_NAME_PATTERN.fullmatch(subject):
        raise _invalid(f"the subject of a 'data_type' statement is the name of the new type, a type name of two or "
                       f"more dotted identifiers such as 'acme.service.Visit', not {subject!r}")
    if not stating:
        return
    found = model["entities"].get(subject)
    if found is not None:
        from .migrations import is_retired
        if is_retired(found):
            raise _invalid(f"{subject!r} is the name of a retired type: its name is perennial and never names another "
                           f"type; choose another name")
        raise _invalid(f"the model already declares the type {subject!r}; to add elements to it, extend it (extend, a "
                       f"'data_extension' statement), or choose another name for a new type")
    if subject in model.get("enumerations", {}):
        raise _invalid(f"{subject!r} is the name of an enumeration of the model; a type takes a name no type and no "
                       f"enumeration holds")


def _check_language_map(model: Mapping, kind: str, value) -> None:
    if not isinstance(value, Mapping) or not value:
        raise _invalid(f"the value of a {kind!r} statement is a non-empty map from language tag to text, not "
                       f"{value!r}")
    for tag, text in value.items():
        if type(tag) is not str or not tag or type(text) is not str or not text:
            raise _invalid(f"the value of a {kind!r} statement maps a language tag to its text; {tag!r}: "
                           f"{text!r} is not one")


def _check_element_path(model: Mapping, kind: str, value) -> None:
    if type(value) is not str or resolve_subject(model["entities"], value) is None:
        raise _invalid(f"the value of a {kind!r} statement is the path of an element of the model ('Type' or "
                       f"'Type.name'), not {value!r}")


def _check_mapping(model: Mapping, kind: str, value) -> None:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)) or len(value) != 2 \
            or value[0] not in MAPPING_RELATIONS or type(value[1]) is not str or not value[1]:
        raise _invalid(f"the value of a 'mapping' statement is a pair (relation, external term), the relation one of "
                       f"{list(MAPPING_RELATIONS)} and the term a non-empty str, not {value!r}")


def _check_expression(model: Mapping, kind: str, value) -> None:
    from .expressions import check_ast
    if not isinstance(value, (list, tuple)) or not value:
        raise _invalid(f"the value of a 'defined_concept' statement is an expression tree, not {value!r}")
    try:
        check_ast(plain(value))
    except (ProtoValidationError, ProtoNotSupportedError) as error:
        raise _invalid(f"the value of a 'defined_concept' statement is an expression of the model's language: "
                       f"{error}") from None


def _check_origin(model: Mapping, kind: str, value) -> None:
    if value not in ORIGINS:
        raise _invalid(f"the value of an 'origin' statement is one of {list(ORIGINS)}, not {value!r}")


def _check_rule_level(model: Mapping, kind: str, value) -> None:
    from .rules import LEVELS
    if type(value) is not str or value not in LEVELS:
        raise _invalid(f"the value of a 'rule_level' statement is one of {list(LEVELS)}, not {value!r}")


def _check_rule_exception(model: Mapping, kind: str, value) -> None:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)) or len(value) != 2 \
            or any(type(part) is not str or not part for part in value):
        raise _invalid(f"the value of a 'rule_exception' statement is a pair (cell name of the exempted entity, "
                       f"reason), both non-empty str, not {value!r}")


def query_parameters(tree) -> list:
    """The names of the parameters the query ``tree`` reads, each node ``["param", name]`` (a verified query's,
    Task 22f), in tree order with repeats; a ``const`` operand is a value, never searched."""
    found, stack = [], [tree]
    while stack:
        node = stack.pop()
        if isinstance(node, Mapping):
            stack.extend(reversed(list(node.values())))
        elif isinstance(node, (list, tuple)) and node:
            if node[0] == "const":
                continue
            if node[0] == "param" and len(node) == 2 and type(node[1]) is str:
                found.append(node[1])
                continue
            stack.extend(reversed(list(node)))
    return found


def _substituted(tree, values: Mapping):
    """``tree`` with each parameter node ``["param", name]`` replaced by ``["const", values[name]]``."""
    if isinstance(tree, Mapping):
        return {key: _substituted(child, values) for key, child in tree.items()}
    if isinstance(tree, (list, tuple)) and tree:
        if tree[0] == "const":
            return ["const", *tree[1:]]
        if tree[0] == "param" and len(tree) == 2 and type(tree[1]) is str and tree[1] in values:
            return ["const", values[tree[1]]]
        return [_substituted(child, values) for child in tree]
    return tree


def without_parameters(tree):
    """``tree`` with every parameter node a ``["const", None]`` placeholder: the shape a verified query's tree is
    checked and screened in before its parameters are bound (a placeholder reads no attribute)."""
    return _substituted(tree, {name: None for name in query_parameters(tree)})


def _check_parameters(value: Mapping) -> dict:
    """The parameters a ``verified_query`` statement's value declares, ``{name: value kind}`` (none: ``{}``), after
    checking the declaration against its tree: a map of non-empty names to value kinds of the catalog
    (:data:`~proto_db.catalog.model.VALUE_KINDS`), each read by the tree, and every parameter the tree reads
    declared."""
    from ..catalog.model import VALUE_KINDS
    declared = value.get("parameters", {})
    if not isinstance(declared, Mapping) or not all(type(name) is str and name for name in declared):
        raise _invalid(f"the parameters of a 'verified_query' statement are a map of non-empty names to value "
                       f"kinds, not {declared!r}")
    for name, kind in declared.items():
        if kind not in VALUE_KINDS:
            raise _invalid(f"the kind of the parameter {name!r} is one of {sorted(VALUE_KINDS)}, not {kind!r}")
    read = query_parameters(value["tree"])
    for name in read:
        if name not in declared:
            raise _invalid(f"the tree of a 'verified_query' statement reads the parameter {name!r}, which it does "
                           f"not declare")
    for name in declared:
        if name not in read:
            raise _invalid(f"a 'verified_query' statement declares the parameter {name!r}, which its tree never "
                           f"reads")
    return dict(declared)


def _check_verified_query(model: Mapping, kind: str, value) -> None:
    from .entities import check_query
    if not isinstance(value, Mapping) or set(value) - {"parameters"} != {"question", "tree"}:
        raise _invalid(f"the value of a 'verified_query' statement is a map {{'question': str, 'tree': query tree, "
                       f"'parameters'?: {{name: value kind}}}}, not {value!r}")
    if type(value["question"]) is not str or not value["question"].strip():
        raise _invalid("the question of a 'verified_query' statement is a non-empty str")
    _check_parameters(value)
    if isinstance(value["tree"], Mapping) and "since" in value["tree"]:
        raise _invalid("the tree of a 'verified_query' statement does not fix 'since': where a series starts belongs "
                       "to whoever runs it, so pass 'since' with the reference ({'verified': id, 'since': version})")
    try:
        check_query(without_parameters(plain(value["tree"])))
    except (ProtoValidationError, ProtoNotSupportedError) as error:
        raise _invalid(f"the tree of a 'verified_query' statement is a query: {error}") from None


def check_verified_reads(session, value: Mapping) -> None:
    """Refuse a ``verified_query`` statement's value whose tree every query over the catalog of ``session``'s version
    refuses before reading (:func:`~proto_db.semantic.diagnostics.refuse_before_reading`: an operator over kinds it
    cannot take, a filter that can never match over enforced values): the same rule, at the write, with the query's
    own message, so a verified query in force never states a question whose run is refused at that version.  A
    parameter is judged when it is bound, at the run (its placeholder is nil, never outside the values).  The value
    is assumed well formed (:func:`_check_verified_query`).  Task 22k (round 1)."""
    from .diagnostics import refuse_before_reading
    try:
        refuse_before_reading(session, without_parameters(plain(value["tree"])))
    except ProtoValidationError as error:
        raise _invalid(f"the tree of a 'verified_query' statement is refused as every query over the catalog "
                       f"refuses it: {error}") from None


def bind_parameters(query: Mapping, values) -> dict:
    """The tree of the verified query ``query`` (``{"id", "question", "tree", "parameters"?}``, as
    :meth:`~proto_db.semantic.session.SemanticSession.verified_query` gives it) with its parameters bound to
    ``values`` (a map of parameter names to values; ``None`` when the reference binds none).  Every declared
    parameter needs a value and no other name is bound; each value is judged by
    :func:`~proto_db.semantic.migrations.accepts_value` against its declared kind and bound in the form a write of
    that kind stores (an ``int`` widens into a ``decimal``), and a refusal names the parameter and the kinds, never
    the value.  ``ProtoValidationError`` otherwise.  Engine code: nothing is evaluated."""
    from ..values import canonical
    from .migrations import _absent, accepts_value, stored_form
    declared = _check_parameters({"tree": query["tree"], "parameters": query.get("parameters", {})})
    if values is None:
        values = {}
    if not isinstance(values, Mapping):
        raise ProtoValidationError(f"The parameters of a reference to a verified query are a map of parameter names "
                                   f"to values, not a {type(values).__name__}")
    missing = sorted(set(declared) - set(values))
    if missing:
        raise ProtoValidationError(f"The verified query {query['id']} needs the parameters {missing}; it declares "
                                   f"{dict(sorted(declared.items()))}")
    extra = sorted(set(values) - set(declared))
    if extra:
        plural = "s" if len(extra) > 1 else ""
        raise ProtoValidationError(f"The verified query {query['id']} declares no parameter{plural} {extra}; it "
                                   f"declares {dict(sorted(declared.items())) or 'none'}")
    bound = {}
    for name, kind in declared.items():
        value, element = values[name], {"value_type": kind}
        if _absent(value) or not accepts_value(element, value):
            raise ProtoValidationError(f"The parameter {name!r} takes a value of the kind {kind!r}; the value given "
                                       f"is not one")
        bound[name] = canonical(stored_form(element, value))
    return _substituted(query["tree"], bound)


#: The check of the value of each kind's statements that state one (``proposed`` and ``accepted``).
_VALUE_CHECKS: dict = {**{kind: _check_language_map for kind in LANGUAGE_KINDS},
                       "not_to_confuse_with": _check_element_path, "mapping": _check_mapping,
                       "defined_concept": _check_expression, "origin": _check_origin,
                       "verified_query": _check_verified_query, "rule_level": _check_rule_level,
                       "rule_exception": _check_rule_exception}


def _check_migration(model: Mapping, kind: str, value) -> None:
    """The value of a ``migration`` statement is the item of a Migration record
    (:func:`~proto_db.catalog.model.check_migration_item`)."""
    from ..catalog.model import check_migration_item
    if type(value) is not dict:
        raise _invalid(f"the value of a 'migration' statement is a migration (declare it with declare_migration), "
                       f"not {value!r}")
    check_migration_item(value)


_VALUE_CHECKS["migration"] = _check_migration


# -- data extensions (phase 6, D76; spec section 10.1) ---------------------------------------------------------

class DataLayerRefusal(ProtoValidationError):
    """The data extensions in force do not compose over the code layer (layer 2 of spec section 4.3): an element a
    data module declares disagrees with the code, or declares what a data module may not.  An install of code that
    disagrees with a data extension in force is refused with it, never reported as a corrupt database."""


#: The allowlist of a data module (decision D76, fix round 1 of Task 18; fail closed).  Of an element that already
#: exists when a data extension composes (the code declares it, or an earlier data extension did), the data module
#: changes only these **descriptive** fields: text and presentation for people and agents, read by ``describe``,
#: ``verbalization`` and the diagnostics, and never by a commit check, a read, a query, a conversion or the agent
#: interface's screening.  ``label``, ``help``, ``meaning`` and ``synonyms`` name and explain the element;
#: ``examples`` and ``caveats`` illustrate and qualify it in prose and sample values; ``group`` and ``order`` place it
#: in a presentation.  Every other field it states must equal the composed value, so it changes nothing: the
#: structure (``kind``, ``value_type``, ``values``, ``unit``, ``cardinality``, ``target``, ``expression``, ...),
#: ``sensitivity`` (lowering it would turn off the screening of a withheld attribute; raising it is a change of the
#: code's contract too), ``certification`` (an attestation, not a description), ``deprecated`` (a lifecycle claim),
#: ``ext`` (another writer's uninterpreted data) and any field a later revision adds.
_DESCRIPTIVE_FIELDS = frozenset({"label", "help", "meaning", "synonyms", "examples", "caveats", "group", "order"})
#: The descriptive fields of a rule: its explanation, the message a violation shows and the hint a refusal gives (its
#: level changes through a ``rule_level`` statement, its examples are what ``verify_model`` checks it against).
_DESCRIPTIVE_CONSTRAINT_FIELDS = frozenset({"meaning", "message", "hint"})
#: The entity-level fields a data module may state, of a type the code declares: the descriptive ones (a ``key``,
#: ``supertypes`` or ``kind`` is the structure of the type; ``certification`` an attestation).
_DATA_ENTITY_FIELDS = frozenset({"meaning", "label", "help", "synonyms"})
#: The element fields only the composition writes (a migration's, D78, and the provenance): never declared.
_COMPOSED_ONLY = frozenset({"aliases", "retired", "storage", "provenance", "inherited_from"})
#: The cardinalities that require a link: a role a data module declares never has one at either end.
_MANDATORY = frozenset({"one", "1..*"})
#: The fields of an element whose values are canonical values: an item keeps them as given.
_VALUE_FIELDS = frozenset({"default", "examples", "examples_conforming", "examples_violating", "ext"})


def _check_data_extension(model: Mapping, kind: str, value) -> None:
    """The value of a ``data_extension`` statement is the item of an Extension record whose module is
    ``data:<module>`` (:func:`~proto_db.catalog.model.check_extension_item`)."""
    if type(value) is not dict:
        raise _invalid(f"the value of a 'data_extension' statement is an extension (write it with extend), not "
                       f"{value!r}")
    check_extension_item(value)
    module = value["module"]
    if not module.startswith(DATA_MODULE_PREFIX) or len(module) == len(DATA_MODULE_PREFIX):
        raise _invalid(f"the module of a data extension is 'data:<module>', not {module!r}")


_VALUE_CHECKS["data_extension"] = _check_data_extension


def _check_data_type(model: Mapping, kind: str, value) -> None:
    """The value of a ``data_type`` statement is the item of an Extension record whose module is ``data:<module>`` and
    whose entity-level fields state the kind ``entity`` (D110): the declaration of the new type, as a code module
    declares one (:func:`~proto_db.catalog.model.check_extension_item`)."""
    if type(value) is not dict:
        raise _invalid(f"the value of a 'data_type' statement declares the type: {{\"supertypes\", \"elements\", "
                       f"\"entity\"}} (write it with declare_type, or propose it with that value), not {value!r}")
    _check_data_extension(model, "data_type", value)
    kind = value.get("entity", {}).get("kind", "entity")       # a stored record omits the default kind
    if kind != "entity":
        raise _invalid(f"a 'data_type' statement declares an entity type (its entity-level kind is 'entity'), not "
                       f"{kind!r}; relationship types are declared by code")


_VALUE_CHECKS["data_type"] = _check_data_type


def mark_data_extension(value: Mapping) -> dict:
    """The value of a ``data_extension`` statement as an acceptance of this revision writes it (Task 22e): with
    ``value_types_enforced`` true when it states a stored field with a value type, so the value types of the fields
    it states are enforced (the acceptance's commit audits them over the stored entities,
    :func:`~proto_db.semantic.migrations.audit_transaction`); unchanged otherwise.  A data extension an earlier
    revision accepted carries no marker: its fields stay described until a promotion audits them."""
    from .compose import states_typed_field
    value = dict(value)
    if states_typed_field({"extensions": [value]}):
        value["value_types_enforced"] = True
    return value


def _plain_item(value, field: str | None = None):
    """``value`` as an item of the neutral model: every mapping a dict and every sequence a list, but under a field
    that holds canonical values (:data:`_VALUE_FIELDS`), kept as given."""
    if field in _VALUE_FIELDS:
        return copy.deepcopy(value)
    if isinstance(value, Mapping):
        return {key: _plain_item(child, key) for key, child in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_item(child) for child in value]
    return value


def extension_item(type_name: str, elements, *, entity: Mapping | None = None, module: str = "data") -> dict:
    """The Extension item of a data module ``module`` that extends ``type_name`` with ``elements`` (items of the
    neutral model) and the entity-level fields ``entity``: ``{"module": "data:" + module, "extends": type_name,
    "entity"?, "elements"?}``.  An ``expression`` given as text is parsed into its tree (``{"ast": tree}``).  The
    structure is checked (:func:`_check_data_extension`); what the model allows is checked when the statement is
    written (:func:`check_statement`)."""
    from .expressions import parse
    if type(module) is not str or not module or ":" in module:
        raise _invalid(f"the name of a data module is a non-empty str without ':', not {module!r}")
    if type(type_name) is not str or not type_name:
        raise _invalid(f"a data extension extends a type name (a non-empty str), not {type_name!r}")
    if isinstance(elements, (str, bytes, Mapping)) or not isinstance(elements, Iterable):
        raise _invalid(f"the elements of a data extension are a sequence of items, not {elements!r}")
    items = []
    for element in elements:
        if not isinstance(element, Mapping):
            raise _invalid(f"an element of a data extension is a mapping of its fields, not {element!r}")
        item = _plain_item(element)
        if type(item.get("expression")) is str:
            item["expression"] = {"ast": parse(item["expression"])}
        items.append(item)
    value = {"module": DATA_MODULE_PREFIX + module, "extends": type_name}
    if entity:
        if not isinstance(entity, Mapping):
            raise _invalid(f"the entity-level fields of a data extension are a mapping, not {entity!r}")
        value["entity"] = _plain_item(entity)
    if items:
        value["elements"] = items
    _check_data_extension(None, "data_extension", value)
    return value


#: The keys of the value a proposal of a ``data_type`` states (the agent interface's and ``propose``'s spelling).
DATA_TYPE_KEYS = frozenset({"supertypes", "elements", "entity", "module"})


def data_type_item(type_name: str, *, supertypes=(), elements=(), entity: Mapping | None = None,
                   module: str = "data") -> dict:
    """The Extension item of a data module ``module`` that declares the new entity type ``type_name`` (D110):
    ``{"module": "data:" + module, "extends": type_name, "entity": {"kind": "entity", "supertypes"?, ...entity},
    "elements"?}``, with ``supertypes`` (type names of the model), ``elements`` (items of the neutral model; an
    ``expression`` may be given as text) and the entity-level fields ``entity`` (descriptive ones).  The structure is
    checked here; what the model allows when the statement is written (:func:`check_statement`)."""
    if isinstance(supertypes, (str, bytes, Mapping)) or not isinstance(supertypes, Iterable):
        raise _invalid(f"the supertypes of a data type are a sequence of type names, not {supertypes!r}")
    supertypes = list(supertypes)
    if any(type(name) is not str or not name for name in supertypes) or len(set(supertypes)) != len(supertypes):
        raise _invalid(f"the supertypes of a data type are distinct type names (non-empty str), not {supertypes!r}")
    if entity is not None and not isinstance(entity, Mapping):
        raise _invalid(f"the entity-level fields of a data type are a mapping, not {entity!r}")
    stated = sorted({"kind", "supertypes"} & set(entity or {}))
    if stated:
        raise _invalid(f"a data type states its supertypes as 'supertypes' and is an entity type; its entity-level "
                       f"fields do not state {stated}")
    value = extension_item(type_name, elements, entity={"kind": "entity", **({"supertypes": supertypes}
                                                                             if supertypes else {}),
                                                        **dict(entity or {})}, module=module)
    _check_data_type(None, "data_type", value)
    return value


def data_type_value(type_name: str, value) -> dict:
    """The Extension item of a ``data_type`` proposal whose ``value`` is given as ``{"supertypes"?, "elements"?,
    "entity"?, "module"?}`` (:func:`data_type_item`); a value already in that form is returned as it is.  Any other key
    is ``ProtoValidationError`` naming the keys it takes."""
    if not isinstance(value, Mapping):
        raise _invalid(f"the value of a 'data_type' statement is {{\"supertypes\", \"elements\", \"entity\"}}, not "
                       f"{value!r}")
    if "extends" in value:
        return _plain_item(value)
    unexpected = sorted(set(value) - DATA_TYPE_KEYS, key=str)
    if unexpected:
        raise _invalid(f"the value of a 'data_type' statement takes only the keys {sorted(DATA_TYPE_KEYS)}; "
                       f"{', '.join(map(repr, unexpected))} {'is' if len(unexpected) == 1 else 'are'} not one of them")
    return data_type_item(type_name, supertypes=value.get("supertypes", ()), elements=value.get("elements", ()),
                          entity=value.get("entity"), module=value.get("module", "data"))


def is_data_type(entity: Mapping) -> bool:
    """Whether the composed entity ``entity`` is a type declared by a ``data_type`` statement (D110): its
    ``provenance`` starts with ``data:<module>``, so no code declares it."""
    return is_data_declared(entity)


def _data_refusal(statement_id, value: Mapping, detail: str, *, new_type: bool = False) -> DataLayerRefusal:
    what = (f"the data type {statement_id} ({value['module']!r}) {value['extends']!r}" if new_type else
            f"the data extension {statement_id} ({value['module']!r}) of {value['extends']!r}")
    return DataLayerRefusal(f"Invalid statement: {what}: {detail}")


def _declared_by_code(code_entity: Mapping, element: Mapping):
    """The element of the code layer's ``code_entity`` that ``element`` (an item) redefines, or ``None``."""
    from .compose import _element_type
    fields = ("constraints",) if _element_type(element) == "constraint" else ("attributes", "roles", "intents")
    return next((e for field in fields for e in code_entity.get(field, ()) if e["name"] == element["name"]), None)


def _existing(code_entities: Mapping, known: Mapping, earlier: Mapping, type_name: str, element: Mapping):
    """``(element, owner)`` that the data item ``element`` of ``type_name`` redefines, when the code layer
    ``code_entities`` or an earlier data extension or data type (``earlier``: ``(type, namespace, name)`` -> the
    fields the data statements stated) holds it on the type or one of its supertypes (``known``: the types of layers
    1 and 2 so far, by name, each with its ``supertypes``); ``(None, None)`` when it is new."""
    from .compose import linearization
    lin = linearization({"entities": known}, type_name)
    for node in lin:
        if node in code_entities:
            code = _declared_by_code(code_entities[node], element)
            if code is not None:
                return code, "the code"
    namespace = "constraint" if "scope" in element else "element"
    for node in lin:
        found = earlier.get((node, namespace, element["name"]))
        if found is not None:
            return found, "an earlier data extension"
    return None, None


#: The entity-level fields a data type states beside the descriptive ones (D110): its kind (``entity``) and its
#: supertypes.  The other structural fields of a type (a key, abstraction, completeness, disjointness, identity, a
#: period) are not declared as data in this revision.
_DATA_TYPE_STRUCTURE = frozenset({"kind", "supertypes"})


def _check_new_type(code_entities: Mapping, known: Mapping, statement_id, value: Mapping) -> None:
    """What a data type may declare at the type level (D110), against the types of layers 1 and 2 composed before it
    (``known``): its supertypes are entity types of the model (not relationships), and its entity-level fields are
    descriptive, but its kind and supertypes.  When the code layer declares a type of its name (code installed after
    the data type was accepted), the code must state the same type: the same supertypes and the elements the data
    type declares, no other (the stored catalog wins).  :class:`DataLayerRefusal` otherwise."""
    type_name, entity = value["extends"], value.get("entity", {})
    if "validity" in entity:
        raise _data_refusal(statement_id, value, "a data type declares no record period (validity) in this revision: "
                                                 "a period is declared by code (Validity), or the type is declared "
                                                 "without one", new_type=True)
    for field in entity:
        if field not in _DATA_ENTITY_FIELDS | _DATA_TYPE_STRUCTURE:
            raise _data_refusal(statement_id, value, f"the entity-level field {field!r} is not declared as data; a "
                                                     f"data type states its supertypes and the descriptive fields "
                                                     f"{sorted(_DATA_ENTITY_FIELDS)}", new_type=True)
    for supertype in entity.get("supertypes", ()):
        found = known.get(supertype)
        if found is None:
            raise _data_refusal(statement_id, value, f"its supertype {supertype!r} is no such type of the model; a "
                                                     f"supertype is a type the code declares or a data type accepted "
                                                     f"before it", new_type=True)
        if found.get("kind") == "relationship" or "roles" in found:
            raise _data_refusal(statement_id, value, f"its supertype {supertype!r} is a relationship; a data type is "
                                                     f"an entity type and specializes entity types only",
                                new_type=True)
    code = code_entities.get(type_name)
    if code is None:
        return
    where = (f"the code declares the type {type_name!r}, which the stored catalog declares as data; code that "
             f"declares a type of a data type's name states the same type, and ")
    if list(code.get("supertypes", ())) != list(entity.get("supertypes", ())):
        raise _data_refusal(statement_id, value, f"{where}the code states the supertypes "
                                                 f"{list(code.get('supertypes', ()))}, the data type "
                                                 f"{list(entity.get('supertypes', ()))}", new_type=True)
    own = {e["name"] for field in _ELEMENT_FIELDS for e in code.get(field, ()) if "inherited_from" not in e}
    declared = {e["name"] for e in value.get("elements", ())}
    if own != declared:
        raise _data_refusal(statement_id, value, f"{where}the code declares the elements {sorted(own)}, the data "
                                                 f"type {sorted(declared)}", new_type=True)


def _check_data_value(code_entities: Mapping, statement_id, value: Mapping, earlier: dict, *,
                      known: Mapping | None = None, new_type: bool = False) -> None:
    """What a data module may declare, by the item ``value`` of a data extension (or, ``new_type``, of a data type:
    :func:`_check_new_type`), the code layer ``code_entities``, the types of layers 1 and 2 composed before it
    (``known``; ``None``: the code layer's) and the elements the earlier data statements declared (``earlier``,
    updated with this one's): it extends a type of the model and states descriptive entity-level fields only; it
    declares no intent (behaviour is code), no maintained aggregate (code maintains it at every write), no default
    (code resolves it), no field only the composition writes; a new computed attribute by its expression only; and of
    an element that exists already (the code's or an earlier data statement's, on the type or a supertype) it changes
    the descriptive fields only (:data:`_DESCRIPTIVE_FIELDS`): every other field it states equals the composed one.
    :class:`DataLayerRefusal` otherwise.  A function of its arguments: the composition calls it as the check does."""
    from ..catalog.atoms import FIELD_DEFAULTS
    from .compose import _element_type
    known = code_entities if known is None else known
    type_name = value["extends"]

    def refused(detail: str) -> DataLayerRefusal:
        if new_type and type_name in code_entities:     # code installed after the data type, stating it otherwise
            detail = (f"the code declares the type {type_name!r}, which the stored catalog declares as data, and "
                      f"states it otherwise (the stored catalog wins: install code that states the same type, or "
                      f"code that does not declare it): {detail}")
        return _data_refusal(statement_id, value, detail, new_type=new_type)
    if new_type:
        _check_new_type(code_entities, known, statement_id, value)
    elif type_name not in known:
        raise refused("a data module extends a type of the model (a type the code declares, or a data type accepted "
                      "before it); a new type is declared with declare_type")
    else:
        for field in value.get("entity", {}):
            if field not in _DATA_ENTITY_FIELDS:
                raise refused(f"the entity-level field {field!r} is not descriptive; a data module states "
                              f"{sorted(_DATA_ENTITY_FIELDS)} of a type")
    for element in value.get("elements", ()):
        name, what = element["name"], _element_type(element)
        composed = sorted(_COMPOSED_ONLY & set(element))
        if composed:
            raise refused(f"{name!r} states {composed}, which only the composition writes (a migration's aliases, "
                          f"retirement and storage key; the provenance)")
        if what == "intent":
            raise refused(f"{name!r} is an intent: a data module declares no behaviour (an intent's implementation is "
                          f"code)")
        if element.get("kind") == "computed_stored":
            raise refused(f"{name!r} is a maintained aggregate, which code maintains at every write; a data module "
                          f"declares fields, computed attributes, roles and rules")
        if "default" in element:
            raise refused(f"{name!r} states a default, which code resolves; a data-declared field reads None when "
                          f"absent")
        if "enumeration" in element:
            raise refused(f"{name!r} names an enumeration: a named enumeration is declared by code, and one that is "
                          f"enforced makes the model stricter on stored data, which only an audited tighten does")
        if "transitions" in element:
            raise refused(f"{name!r} states a lifecycle (transitions): a lifecycle is a structural rule on writes, "
                          f"declared by code")
        bounded = [key for key in ("cardinality", "inverse_cardinality")
                   if key in element and element[key] not in LEGACY_CARDINALITIES]
        if bounded:
            raise refused(f"{name!r} states a bound as its {bounded[0]} ({element[bounded[0]]!r}): a bound is declared "
                          f"by code, and a data-declared role is optional ('0..1' or 'many', at both ends)")
        existing, owner = _existing(code_entities, known, earlier, type_name, element)
        if existing is None:
            if element.get("kind") == "computed" and ("languages" in element or "expression" not in element):
                raise refused(f"the computed attribute {name!r} states its expression, in the model's language and "
                              f"nothing else (no code computes it)")
        else:
            allowed = _DESCRIPTIVE_CONSTRAINT_FIELDS if what == "constraint" else _DESCRIPTIVE_FIELDS
            for field, stated in element.items():
                if field == "name" or field in allowed:
                    continue
                current = existing.get(field, FIELD_DEFAULTS.get(field, _ABSENT))
                if current is _ABSENT or type(current) is not type(stated) or plain(current) != plain(stated):
                    shown = "not stated" if current is _ABSENT else f"{current!r}"
                    raise refused(f"{name!r} is declared by {owner}, and a data module changes only its descriptive "
                                  f"fields {sorted(allowed)}: its field {field!r} is {shown}, and the "
                                  f"{'data type' if new_type else 'extension'} states {stated!r}")
        key = (type_name, "constraint" if what == "constraint" else "element", name)
        if owner != "the code":
            earlier[key] = {**earlier.get(key, {}), **element}


#: A field the composed element does not state and that has no default.
_ABSENT = object()


def _checked_extensions(code_entities: Mapping, extensions: list) -> None:
    """:func:`_check_data_value` over the data statements ``extensions`` (``data_extension`` and ``data_type``), in
    commit order: a data type joins the types the later ones may extend or specialize."""
    earlier: dict = {}
    known = dict(code_entities)
    for statement in extensions:
        value = statement["value"]
        new_type = statement["kind"] == "data_type"
        if new_type and value["extends"] not in code_entities:
            entity = value.get("entity", {})
            known[value["extends"]] = {"kind": "entity", **({"supertypes": list(entity["supertypes"])}
                                                             if entity.get("supertypes") else {})}
        _check_data_value(code_entities, statement["id"], value, earlier, known=known, new_type=new_type)


def _data_layer(model: Mapping, extensions: list) -> dict:
    """The entities of layers 1 and 2 (spec section 4.3): the code modules of ``model`` (its ``modules``; its
    ``entities`` the code layer) and the data statements ``extensions`` (the ``data_extension`` and ``data_type``
    statements in force, in commit order) folded after them by the normative fold of the modules
    (:func:`~proto_db.semantic.compose.compose_modules`), each as a module of its own that depends on every code
    module and on the previous one.  So a data element merges as a module's does: its free fields take the newer
    value, a structural field that differs is refused, a subtype inherits it, an inverse is created on its target;
    and a data type composes as a type a module declares (D110).  An element's ``provenance`` names
    ``data:<module>`` and then the statement id of each data statement that declared or changed it.  A data-declared
    field is never ``required`` and a data-declared rule never enforced: either is a promotion, a ``tighten``
    migration audited over the stored data (spec section 6.4), and a data-declared role is optional at both ends (a
    cardinality ``one`` or ``1..*`` would break every stored entity), but for the elements a data type declares on
    itself in its own statement: a new type has no stored records to audit (D110).  :class:`DataLayerRefusal`
    otherwise.  A stored field that a data statement carrying ``value_types_enforced`` states (one an acceptance of
    this revision wrote, :func:`mark_data_extension`) has its value type enforced: the composed field gains
    ``value_type_enforced`` (Task 22e).  Engine code over catalog records: it evaluates no expression (P-C)."""
    from .compose import MODULE_VERSION, compose_modules
    code_entities = model["entities"]
    modules = dict(model["modules"])
    code_names = sorted(modules)
    owners, previous = {}, None
    _checked_extensions(code_entities, extensions)
    enforcing = set()
    declaring = {}                  # a data type's statement id -> the type it declares
    for statement in extensions:
        value, key = statement["value"], statement["id"]
        extension = {k: v for k, v in copy.deepcopy(dict(value)).items() if k != "value_types_enforced"}
        modules[key] = {"name": key, "version": MODULE_VERSION, "depends": code_names + ([previous] if previous else []),
                        "extensions": [extension]}
        owners[key], previous = value["module"], key
        if value.get("value_types_enforced"):
            enforcing.add(key)
        if statement["kind"] == "data_type":
            declaring[key] = value["extends"]
    try:
        entities = compose_modules(modules)["entities"]
    except ProtoValidationError as e:
        raise DataLayerRefusal(f"The data extensions in force do not compose over the code layer: {e}") from None

    def named(provenance: list) -> list:
        out = []
        for origin in provenance:
            if origin in owners and owners[origin] not in out:
                out.append(owners[origin])
            out.append(origin)
        return out
    for type_name, entity in entities.items():
        entity["provenance"] = named(entity.get("provenance", []))
        for field in _ELEMENT_FIELDS:
            for element in entity.get(field, ()):
                if enforcing.intersection(element["provenance"]) and field == "attributes" \
                        and element.get("kind", "field") == "field" and "value_type" in element:
                    element["value_type_enforced"] = True   # a data extension this revision accepted states it (22e)
                declared_by = element["provenance"][0]
                element["provenance"] = named(element["provenance"])
                if not is_data_declared(element) or "inherited_from" in element:
                    continue
                if declaring.get(declared_by) == type_name:
                    continue            # declared on the new type by its own statement: nothing stored to audit
                if "target" in element and element.get("cardinality") in _MANDATORY:
                    raise DataLayerRefusal(f"Invalid statement: the role {type_name}.{element['name']} is declared by "
                                           f"a data module with the cardinality {element['cardinality']!r}, which "
                                           f"every stored entity of the type would break: a data-declared role is "
                                           f"optional ('0..1' or 'many', at both ends)")
                if field == "attributes" and element.get("required"):
                    raise DataLayerRefusal(f"Invalid statement: {type_name}.{element['name']} is declared by a data "
                                           f"module and required: a new field is required only through a tighten "
                                           f"migration, audited over the stored data")
                if field == "constraints" and element.get("enforced", True) is not False:
                    raise DataLayerRefusal(f"Invalid statement: the rule {type_name}.{element['name']} is declared by a "
                                           f"data module and enforced: a rule a data module declares is operational "
                                           f"(enforced false); it becomes structural through a tighten migration, "
                                           f"audited over the stored data")
    return entities


def _check_data_statement(model: Mapping, item: Mapping, statements) -> None:
    """The checks of a ``data_extension`` or ``data_type`` statement that states a value, against the composed catalog
    ``model`` and the statements ``statements`` (items; the stored ones and the transaction's own): it names its
    subject (the type it extends or declares), takes no qualifiers, declares what a data module may
    (:func:`_check_data_value`), reuses no name a migration made perennial (E3,
    :func:`~proto_db.semantic.migrations.reused_names`) nor the name of a defined concept in force on a type of its
    subject's hierarchy (D103, :func:`~proto_db.semantic.migrations.concept_names`), names no element that layer 3
    gives the name (a migration's rename or role, a defined concept: the data layer composes before them, so it would
    declare another element), changes no structural field of the current element, and composes with the statements
    in force (the catalog with it accepted is checked as an install's,
    :func:`~proto_db.semantic.constraints.check_enforceable`).  A data type's supertypes are current types (none
    retired), and its name is not the type name of a class the code of this process registers (D110)."""
    from .compose import _merge
    from .constraints import check_enforceable
    from . import migrations
    from .store import code_model
    value, subject, kind = item["value"], item["subject"], item["kind"]
    new_type = kind == "data_type"
    what = "data type" if new_type else "data extension"
    if value["extends"] != subject:
        raise _invalid(f"a {what}'s subject is the type it {'declares' if new_type else 'extends'}, "
                       f"{value['extends']!r}, not {subject!r}")
    if item.get("qualifiers"):
        raise _invalid(f"a {what} changes the model for every view; it takes no qualifiers")
    if new_type:
        _check_new_type_supertypes(model, value)
        _check_class_name_free(subject)
    code = code_model(model)
    statements = list(statements or ())
    data = [s for s in applicable(statements)[0] if s["kind"] in DATA_KINDS]
    added = {value["module"]: {"extensions": [value]}}
    if not new_type:
        migrations.reused_names(model["entities"], added, model)
        migrations.concept_names(model["entities"], added, model)      # D103
    _checked_extensions(code["entities"], data + [dict(item)])
    trial = dict(item, status="accepted", transaction=None, sequence=1 << 62)
    try:
        composed = compose_statements(code, statements + [trial])
    except DataLayerRefusal:
        raise
    except ProtoValidationError as e:
        raise _invalid(f"the {what} does not compose with the statements in force: {e}") from None
    if new_type:        # the names its supertypes made perennial, judged in the model with the new type in it
        migrations.reused_names(model["entities"], added, composed)
        migrations.concept_names(model["entities"], added, composed)   # D103
    else:
        layer2 = _data_layer(code, data)
        current, before = model["entities"][subject], layer2[subject]
        for element in value.get("elements", ()):
            new = {**element}
            found = _declared_by_code(current, new)
            if found is None:
                continue
            if _declared_by_code(before, new) is None:
                raise _invalid(f"{subject}.{element['name']} is the name a statement in force gives another element "
                               f"(a migration's rename or role, or a defined concept), which composes after the data "
                               f"extensions: a data module would declare another element; state its meaning with a "
                               f"definition statement")
            _merge(copy.deepcopy(found), new, module=value["module"], type_name=subject, subtype=False)
    check_enforceable(composed["entities"])
    from .kinds import check_expressions
    check_expressions(composed["entities"], {value["module"]})       # D90: what it declares can be evaluated


def _check_new_type_supertypes(model: Mapping, value: Mapping) -> None:
    """The supertypes of the data type ``value`` (an Extension item) are current entity types of the composed
    ``model``: known (an unknown name may be a type that is not installed), not relationships, not retired."""
    from .migrations import is_retired
    for supertype in value.get("entity", {}).get("supertypes", ()):
        found = model["entities"].get(supertype)
        if found is None:
            raise _invalid(f"the supertype {supertype!r} of {value['extends']!r} is no such type of the model; a "
                           f"supertype is a type the code declares or a data type accepted before")
        if found.get("kind") == "relationship" or "roles" in found:
            raise _invalid(f"the supertype {supertype!r} of {value['extends']!r} is a relationship; a data type is an "
                           f"entity type and specializes entity types only")
        if is_retired(found):
            raise _invalid(f"the supertype {supertype!r} of {value['extends']!r} is retired: a retired type takes no "
                           f"new subtypes")


def _check_class_name_free(type_name: str) -> None:
    """Refuse a data type named like the type name of a class the code of this process registers (D110): its records
    would be built with that class, whose shape the catalog does not describe.  A class built for a data type is not
    the code's (:func:`~proto_db.semantic.classes.is_data_class`)."""
    from .classes import is_data_class
    try:
        cls = Atom._class_for(type_name)
    except ProtoCorruptionError:
        return
    if not is_data_class(cls):
        raise _invalid(f"{type_name!r} is the type name of the Python class {cls.__module__}.{cls.__qualname__}, "
                       f"which the code of this process registers; a type declared as data takes a name no code "
                       f"uses (install that code's module instead, or choose another name)")


def check_statement(model: Mapping, item: Mapping, *, statements=None) -> None:
    """Check the statement ``item`` (a mapping of its fields; ``transaction`` and ``sequence`` are not needed)
    against the composed catalog ``model``: its kind is one of :data:`STATEMENT_KINDS`, its subject one the kind
    takes (:func:`_check_subject`), its value of the kind's shape (for a ``proposed`` or ``accepted`` statement),
    its ``qualifiers`` a map from ``str``, its ``evidence`` a sequence of ``str``, and a ``retracted`` or
    ``superseded`` statement has a non-empty ``reason``.  ``ProtoValidationError`` otherwise.  A replacement's
    reason is required by :meth:`~proto_db.semantic.session.SemanticSession.replace`, which knows it replaces.
    A ``data_extension`` that states a value is checked with the statements ``statements`` (the items the writer
    sees: stored and its own) too (:func:`_check_data_statement`)."""
    if not isinstance(item, Mapping):
        raise _invalid(f"a statement is a mapping of its fields, not a {type(item).__name__}")
    kind = item.get("kind")
    if kind not in STATEMENT_KINDS:
        raise _invalid(f"unknown kind {kind!r}; this revision reads the kinds {sorted(STATEMENT_KINDS)}")
    status = item.get("status")
    if status not in STATUSES:
        raise _invalid(f"status {status!r} is not one of {list(STATUSES)}")
    _check_subject(model, kind, item.get("subject"), status in ("proposed", "accepted"))
    if status in ("proposed", "accepted"):
        _VALUE_CHECKS[kind](model, kind, item.get("value"))
        if kind == "migration" and item["value"]["state"] == "declared":
            from .migrations import check_declarable
            if item.get("qualifiers"):
                raise _invalid("a migration changes the model for every view; it takes no qualifiers")
            check_declarable(model, item["subject"], item["value"])
        if kind == "rule_level":
            _check_rule_level_checkable(model["entities"], item["subject"], item["value"])
        if kind in DATA_KINDS:
            _check_data_statement(model, item, statements)
        if kind == "defined_concept" and item.get("qualifiers"):
            raise _invalid(QUALIFIED_CONCEPT_REFUSAL)                                               # D101
        if kind == "defined_concept" and item.get("value") is not None:
            from .kinds import check_expression
            type_name, _, name = item["subject"].rpartition(".")
            check_expression(model["entities"], type_name, name, plain(item["value"]))     # D90
    qualifiers = item.get("qualifiers")
    if qualifiers is not None and (not isinstance(qualifiers, Mapping)
                                   or any(type(key) is not str or not key for key in qualifiers)):
        raise _invalid(f"qualifiers is a map from a non-empty str to a value, not {qualifiers!r}")
    evidence = item.get("evidence", ())
    if isinstance(evidence, (str, bytes)) or not isinstance(evidence, Iterable) or any(
            type(ref) is not str or not ref for ref in evidence):
        raise _invalid("evidence is a sequence of references, each a non-empty str")
    reason = item.get("reason")
    if reason is not None and type(reason) is not str:
        raise _invalid(f"reason is a str, not a {type(reason).__name__}")
    if status in ("retracted", "superseded") and not reason:
        raise _invalid(f"a {status} statement states its reason")


def plain(value):
    """``value`` with every tuple a list, recursively (a map's values too), but the operand of a ``const`` node,
    which is kept as it is: the form an expression or a query tree is checked and evaluated in, whether it was
    given or read back from a stored statement."""
    if isinstance(value, (list, tuple)):
        if value and value[0] == "const":
            return ["const", *value[1:]]
        return [plain(child) for child in value]
    if isinstance(value, Mapping):
        return {key: plain(child) for key, child in value.items()}
    return value


# -- commit order and the in-force set ----------------------------------------------------------------

def _order(item: Mapping) -> tuple:
    """The commit order of ``item``: ``(transaction, sequence)``; a statement still pending in a transaction
    (``transaction`` ``None``) orders after every stored one, by its position."""
    transaction = item.get("transaction")
    return (transaction is None, transaction or 0, item["sequence"])


_CLOSING = ("retracted", "superseded")


def _retires(closer: Mapping, closers: Mapping) -> bool:
    """Whether ``closer`` retires the statement it supersedes: a retraction or a withdrawal always does; an
    acceptance or a replacement unless it was itself retracted (a retraction or a withdrawal supersedes it;
    ``closers`` maps an id to the statements that supersede it; spec section 4.7).  A replacement that a later
    replacement superseded still retires its own target: the chain one -> two -> three keeps one and two retired,
    and retracting three restores two, not one."""
    if closer["status"] in _CLOSING:
        return True
    return closer["status"] == "accepted" and not any(
        later["status"] in _CLOSING for later in closers.get(closer["id"], ()))


def in_force(items: Iterable[Mapping]) -> list:
    """The statements of ``items`` in force, as copies, in commit order (``(transaction, sequence)``): a statement
    is in force when its status is ``accepted`` and no statement of ``items`` that retires it supersedes it.  A
    retraction retires its target; a replacement retires its target unless the replacement is retracted, so
    retracting a replacement restores the statement it replaced, recursively along the chain (spec section 4.7).
    A pure function of the set."""
    ordered = sorted(items, key=_order)
    closers: dict = {}
    for item in ordered:
        if item.get("supersedes") is not None:
            closers.setdefault(item["supersedes"], []).append(item)
    return [dict(item) for item in ordered if item["status"] == "accepted" and not any(
        _retires(closer, closers) for closer in closers.get(item["id"], ()))]


def qualified_concepts(items: Iterable[Mapping]) -> dict:
    """The ``defined_concept`` statements of ``items`` in force that state qualifiers, ``{id: subject}``: none can be
    written any more (:data:`QUALIFIED_CONCEPT_REFUSAL`, D101), but one stored before still composes in the views its
    qualifiers select, and no query computes it, since queries read the model without qualifiers."""
    return {item["id"]: item["subject"] for item in in_force(items)
            if item["kind"] == "defined_concept" and item.get("qualifiers")}


# -- qualified views (spec section 4.6) -----------------------------------------------------------------

def _scope_applies(scope: Mapping, given: Mapping) -> bool:
    """Whether a statement qualified by ``scope`` holds in a view qualified by ``given``: every qualifier of
    ``scope`` is given, with an equal value."""
    return all(key in given and plain(given[key]) == plain(value) for key, value in scope.items())


#: The kinds whose replacement composes at the place of the first acceptance of its chain: a ``migration`` (a replacement
#: moves it to another state, D78) and a ``defined_concept`` (a replacement changes the expression of the element the
#: chain introduced; the statements that describe that element are about the element, so they keep composing onto it,
#: Task 22d).
_COMPOSED_IN_PLACE = ("migration", "defined_concept")


def _first_acceptances(items: list) -> dict:
    """For each accepted statement of ``items`` of a kind of :data:`_COMPOSED_IN_PLACE`, the commit order of the first
    acceptance of its chain: the earliest accepted statement reached by following ``supersedes`` back through accepted
    statements.  A replacement of a migration (to another state, D78) or of a defined concept (a new expression)
    composes at the place the chain was first accepted, so an element a defined concept introduced exists, with its
    current expression, for every statement committed after it that describes it (a ``definition``, a label, a rule
    reading it), however often it is replaced since."""
    by_id = {item["id"]: item for item in items}
    out = {}
    for item in items:
        if item["kind"] not in _COMPOSED_IN_PLACE or item["status"] != "accepted":
            continue
        first = item
        while True:
            previous = by_id.get(first.get("supersedes"))
            if previous is None or previous["status"] != "accepted":
                break
            first = previous
        out[item["id"]] = _order(first)
    return out


def applicable(items: Iterable[Mapping], qualifiers: Mapping | None = None) -> tuple:
    """``(statements, conflicts)`` of the view ``qualifiers`` (``None``: the unqualified view) over the statements
    of ``items``: the statements in force that apply, in the order they compose, and the conflicts reported.

    The unqualified statements apply first.  With ``qualifiers``, those whose qualifiers are a subset of the given
    ones apply after them, by ascending number of qualifier keys (specificity), then commit order (spec section
    4.6).  For a kind of which a subject holds one value, two statements in force (neither supersedes the other,
    since a superseded one is not in force) of one subject, one kind and one specificity that state different
    values are a **conflict**, whether they share a scope (both unqualified, say) or are different scopes of equal
    specificity: none of the statements of that subject, kind and specificity applies, and the conflict is
    reported as ``{"subject", "kind", "statements": [ids]}`` (in commit order) unless a higher specificity for the
    same subject and kind settles it (its statements agree, so a value applies); a conflict at every level is
    reported at every level, from the most specific.  Values are compared by :func:`same_value`.  Commit order decides only among statements that do not
    conflict: the values of a multi-valued kind accumulate in it, and a replacement composes after what it
    supersedes because it retires it, except a replacement of a migration or of a defined concept, which composes at
    the place its chain was first accepted (:func:`_first_acceptances`).  A new value is stated with ``replace``, never by a second statement
    (E1)."""
    items = list(items)
    forced = in_force(items)
    given = qualifiers or {}
    origins = _first_acceptances(items)
    scoped = sorted((item for item in forced if not item.get("qualifiers")
                     or (given and _scope_applies(item["qualifiers"], given))),
                    key=lambda item: (len(item.get("qualifiers") or ()), origins.get(item["id"], _order(item))))
    groups: dict = {}
    for item in scoped:
        if item["kind"] not in MULTI_VALUED_KINDS:
            level = len(item.get("qualifiers") or ())
            groups.setdefault((item["subject"], item["kind"]), {}).setdefault(level, []).append(item)
    dropped, conflicts = set(), []
    for (subject, kind), levels in groups.items():
        settled = False                         # a higher specificity applies a value: lower conflicts are moot
        for level in sorted(levels, reverse=True):
            members = levels[level]
            if not any(not same_value(members[0]["value"], item["value"]) for item in members[1:]):
                settled = True
                continue
            dropped.update(item["id"] for item in members)
            if not settled:
                conflicts.append({"subject": subject, "kind": kind, "statements": [item["id"] for item in members]})
    return [item for item in scoped if item["id"] not in dropped], conflicts


def same_value(one, other) -> bool:
    """Whether two statement values are the same value: maps by their keys and the values under them, whatever the
    key order; sequences element by element (a tuple and a list alike, as stored and given values differ in that
    only); a bool only equals a bool; other scalars by the engine's value equality (D28,
    :func:`~proto_db.values.values_equal`), so ``1`` and ``Decimal("1")`` are the same value."""
    from ..values import values_equal
    if isinstance(one, Mapping) or isinstance(other, Mapping):
        return (isinstance(one, Mapping) and isinstance(other, Mapping) and one.keys() == other.keys()
                and all(same_value(one[key], other[key]) for key in one))
    if isinstance(one, (list, tuple)) or isinstance(other, (list, tuple)):
        return (isinstance(one, (list, tuple)) and isinstance(other, (list, tuple)) and len(one) == len(other)
                and all(same_value(a, b) for a, b in zip(one, other)))
    if isinstance(one, bool) or isinstance(other, bool):
        return type(one) is type(other) and one == other
    try:
        return values_equal(one, other)
    except ProtoValidationError:
        return one == other


def view(items: Iterable[Mapping], qualifiers: Mapping | None = None, *, code_model: Mapping | None = None) -> dict:
    """What the statements of ``items`` say in the view ``qualifiers`` (:func:`applicable`): ``{"notes",
    "conflicts", "hidden_labels"}`` and, with ``code_model``, ``"model"``, the catalog composed for that view
    (:func:`compose_statements`).  ``notes`` maps a subject to ``{kind: value}`` for the kinds of
    :data:`NOTE_KINDS` (a list of the values, in composition order, for a kind of :data:`MULTI_VALUED_KINDS`);
    ``hidden_labels`` maps a subject to its hidden labels' texts."""
    statements, conflicts = applicable(items, qualifiers)
    notes: dict = {}
    hidden: dict = {}
    for statement in statements:
        kind, value = statement["kind"], plain(copy.deepcopy(statement["value"]))
        if kind == "hidden_label":
            texts = hidden.setdefault(statement["subject"], [])
            texts.extend(text for text in value.values() if text not in texts)
        elif kind in NOTE_KINDS:
            kinds = notes.setdefault(statement["subject"], {})
            if kind in MULTI_VALUED_KINDS:
                values = kinds.setdefault(kind, [])
                if not any(same_value(value, kept) for kept in values):
                    values.append(value)
            else:
                kinds[kind] = value
    out = {"notes": notes, "conflicts": conflicts, "hidden_labels": hidden}
    if code_model is not None:
        out["model"] = _composed(code_model, statements)
    return out


# -- composition ----------------------------------------------------------------------------------------

def _text(value: Mapping) -> str:
    """The text a ``definition`` composes: its ``und`` text, else the text of the smallest language tag."""
    return value["und"] if "und" in value else value[min(value)]


def _joined(item: dict, statement_id: str) -> None:
    provenance = item.setdefault("provenance", [])
    if statement_id not in provenance:
        provenance.append(statement_id)


def _namespace(field: str) -> str:
    """The namespace of the element collection ``field``: constraints have their own (spec section 5)."""
    return "constraint" if field == "constraints" else "element"


#: The catalog field each kind that sets one composes into, for the precedence of inherited elements.
_SET_FIELDS = {"definition": "meaning", "pref_label": "label", "rule_level": "level"}


class _Precedence:
    """What decides which statement of an inherited element reaches a type (MVP precedence: the most specific
    element wins).  A ``definition`` (``pref_label``) of ``T.n`` reaches the copy of ``n`` in a type ``E`` whose
    linearization holds ``T`` only when no type before ``T`` in it (``E`` included) redefines the ``meaning``
    (``label``) of ``n`` in the code or a data module (an Extension of it states that field for ``n``) or is the subject of a
    statement of the same kind about ``n`` that composes: a more specific declaration or statement is never
    overwritten by a less specific one, whatever the commit order.  An ``alt_label`` adds synonyms, so it
    reaches every copy."""

    def __init__(self, model: Mapping, entities: Mapping, statements: list):
        self._entities = entities
        self._linearizations: dict = {}
        self.specific = {field: set() for field in _SET_FIELDS.values()}   # (type, namespace, element name)
        extensions = [extension for module in model.get("modules", {}).values()
                      for extension in module.get("extensions", ())]
        extensions += [statement["value"] for statement in statements if statement["kind"] in DATA_KINDS]
        for extension in extensions:
            for element in extension.get("elements", ()):
                namespace = "constraint" if "scope" in element else "element"
                for field, found in self.specific.items():
                    if field in element:
                        found.add((extension["extends"], namespace, element["name"]))
        for statement in statements:
            field = _SET_FIELDS.get(statement["kind"])
            if field is not None:
                resolved = resolve_subject(entities, statement["subject"])
                if resolved is not None and resolved[1] is not None:
                    self.specific[field].add((resolved[0], _namespace(resolved[1]), resolved[2]))

    def linearization(self, type_name: str) -> list:
        found = self._linearizations.get(type_name)
        if found is None:
            from .compose import linearization
            found = self._linearizations[type_name] = linearization({"entities": self._entities}, type_name)
        return found

    def reaches(self, field, type_name: str, namespace: str, name: str, owner: str) -> bool:
        """Whether a statement setting ``field`` (``None``: one that adds) of ``type_name``'s element ``name``
        reaches the copy of it in ``owner``."""
        if owner == type_name:
            return True
        lin = self.linearization(owner)
        if type_name not in lin:
            return False
        if field is None:
            return True
        return not any((node, namespace, name) in self.specific[field] for node in lin[:lin.index(type_name)])


def _targets(entities: dict, statement: Mapping, precedence: _Precedence, field) -> list:
    """The composed items a statement about a type or an element composes into: the type's entity (entity-level
    fields are never inherited), or the element and the copies of it in the subject type's subtypes that it
    reaches (:class:`_Precedence`)."""
    resolved = resolve_subject(entities, statement["subject"])
    if resolved is None:
        raise ProtoValidationError(f"The statement {statement['id']} is about {statement['subject']!r}, which is "
                                   f"not an element of the model")
    type_name, collection, name = resolved
    if collection is None:
        return [entities[type_name]]
    namespace = _namespace(collection)
    return [element for owner, entity in entities.items() for element in entity.get(collection, ())
            if element["name"] == name and precedence.reaches(field, type_name, namespace, name, owner)]


def _compose_definition(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``definition`` sets the ``meaning`` of its subject (and of the copies it reaches)."""
    targets = _targets(entities, statement, precedence, "meaning")
    _check_language_map(None, "definition", statement.get("value"))
    text = _text(statement["value"])
    for target in targets:
        target["meaning"] = text
        _joined(target, statement["id"])


def _labelled(entities: dict, statement: Mapping, precedence: _Precedence, field) -> list:
    """The targets (:func:`_targets`) of a label statement; an intent or a constraint has no label
    (``ProtoValidationError``)."""
    resolved = resolve_subject(entities, statement["subject"])
    if resolved is not None and resolved[1] in ("intents", "constraints"):
        raise ProtoValidationError(f"The statement {statement['id']} labels {statement['subject']!r}, which has "
                                   f"no label")
    return _targets(entities, statement, precedence, field)


def _compose_pref_label(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``pref_label`` sets the ``label`` of its subject in each language it states (the other languages keep
    theirs)."""
    _check_language_map(None, "pref_label", statement.get("value"))
    for target in _labelled(entities, statement, precedence, "label"):
        target["label"] = {**target.get("label", {}), **statement["value"]}
        _joined(target, statement["id"])


def _compose_alt_label(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """An ``alt_label`` adds its texts to the ``synonyms`` of its subject (and of every copy of it), once each, in
    the order of their language tags."""
    _check_language_map(None, "alt_label", statement.get("value"))
    value = statement["value"]
    for target in _labelled(entities, statement, precedence, None):
        synonyms = target.setdefault("synonyms", [])
        synonyms.extend(text for text in (value[tag] for tag in sorted(value)) if text not in synonyms)
        _joined(target, statement["id"])


def _compose_defined_concept(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``defined_concept`` of ``Type.name`` adds the computed attribute ``name``, its expression the statement's
    value, to ``Type`` and its subtypes (``inherited_from`` ``Type`` on a subtype), replacing a defined concept of
    that name.  A type where a module has since declared the name keeps the module's element: the code layer is
    never overwritten.  A writer refuses such an install or data extension (D103,
    :func:`~proto_db.semantic.migrations.concept_names`), so only a catalog a development build wrote composes that
    case.  Evaluated on read, never here (P-C)."""
    from .compose import subtypes
    type_name, _, name = statement["subject"].rpartition(".")
    if type_name not in entities:
        raise ProtoValidationError(f"The statement {statement['id']} is about {statement['subject']!r}, whose type is "
                                   f"not in the model")
    ast = plain(statement["value"])
    for owner in sorted(subtypes({"entities": entities}, type_name)):
        entity = entities[owner]
        held = [e for field in _ELEMENT_FIELDS for e in entity.get(field, ()) if e["name"] == name]
        if any(not is_defined_concept(e) for e in held):
            continue
        attributes = [e for e in entity.get("attributes", ()) if e["name"] != name]
        element = {"name": name, "kind": "computed", "expression": {"ast": copy.deepcopy(ast)},
                   "provenance": [statement["id"]]}
        if owner != type_name:
            element["inherited_from"] = type_name
        entity["attributes"] = attributes + [element]


def _compose_rule_level(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``rule_level`` sets the ``level`` of its subject rule and of the copies of it it reaches (the most specific
    element wins, as for a ``definition``).  A level is the level of an operational rule: a copy that is structural
    (``enforced``; a rule a migration made structural since) keeps no level, since a structural rule's level is
    ``structural`` whatever a statement says (D77)."""
    _check_rule_level(None, "rule_level", statement.get("value"))
    for target in _targets(entities, statement, precedence, "level"):
        if "scope" not in target:
            raise ProtoValidationError(f"The statement {statement['id']} sets the level of {statement['subject']!r}, "
                                       f"which is not a rule")
        if target.get("enforced", True) is not False:
            continue
        target["level"] = statement["value"]
        _joined(target, statement["id"])


def _compose_migration(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``migration`` composes the change it states (D78) into its subject and the copies of it its subtypes inherit:
    a ``rename`` renames the element, appends the old name to its ``aliases`` and renames the inverses that name it, a
    ``change_type`` sets its ``value_type``, a ``retire`` sets ``retired`` (on the type, or on the element), and the
    element takes the storage key the migration's ``to`` states (``storage``).  A ``relax`` makes the element the
    looser ``to``; a ``tighten`` (a promotion, spec section 6.4) makes a rule enforced (``enforced`` absent, its
    canonical form) with no ``level`` (a ``rule_level`` composed before it no longer applies: a structural rule has
    no level), a field ``required``, an end's bound narrower (and its inverse end's ``inverse_cardinality``), a type
    ``abstract`` or ``complete`` (D84) or a relationship's key enforced (``key_enforced``, on it and the subtypes that
    inherit the key; Task 21); an ``attribute_to_role`` retires the attribute and adds the role ``to`` to the
    type (and an inherited copy to each subtype); a ``relation_to_relationship`` makes the end the relationship's
    (its ``target`` and ``inverse``) and the relationship's holder role the end's inverse; a ``promote_note`` changes
    no field of the element (D82).  The statement id joins the element's ``provenance``."""
    value = statement.get("value")
    composed = ("rename", "change_type", "retire", "relax", "tighten", "attribute_to_role",
                "relation_to_relationship", "promote_note")
    if type(value) is not dict or value.get("op") not in composed:
        raise ProtoValidationError(f"The statement {statement['id']} states a migration this revision does not "
                                   f"compose: {value!r}")
    resolved = resolve_subject(entities, statement["subject"])
    if resolved is None:
        raise ProtoValidationError(f"The statement {statement['id']} is about {statement['subject']!r}, which is "
                                   f"not an element of the model")
    type_name, collection, name = resolved
    op = value["op"]
    if collection is None:
        if op == "tighten":
            for key in ("abstract", "complete"):        # the type's own fields (D84): never inherited
                if value["to"].get(key) is True:
                    entities[type_name][key] = True
            if value["to"].get("key_enforced") is True:  # the key is enforced, as its subtypes inherit it (Task 21)
                from .compose import subtypes
                for name in subtypes({"entities": entities}, type_name):
                    if entities[name].get("key"):
                        entities[name]["key_enforced"] = True
            return
        if op != "retire":
            raise ProtoValidationError(f"The statement {statement['id']} states a {op!r} of the type {type_name!r}")
        entities[type_name]["retired"] = True
        return
    to = value["to"]
    for target in _targets(entities, {**statement, "subject": f"{type_name}.{name}"}, precedence, None):
        if op == "rename":
            new = to["name"]
            if target["name"] != new:
                target["aliases"] = [*target.get("aliases", ()), target["name"]]
                target["name"] = new
                _renamed_inverses(entities, type_name, name, new)
        elif op == "change_type":
            target["value_type"] = to["value_type"]
        elif op == "relax":
            for key in ("required", "cardinality", "enforced", "level"):
                if key in to:
                    target[key] = copy.deepcopy(to[key])
                else:
                    target.pop(key, None)
        elif op == "tighten":
            if "target" in to:
                target["cardinality"] = to["cardinality"]   # a narrower bound of the end (D84)
            elif to.get("value_type_enforced") and not value["from"].get("value_type_enforced"):
                target["value_type_enforced"] = True        # a described value type becomes structural (Task 22e)
            elif to.get("required") and not value["from"].get("required"):
                target["required"] = True
            elif collection == "attributes" and "enumeration" in target:
                found = precedence.enumerations.get(target["enumeration"])
                if found is None:
                    raise ProtoValidationError(f"The statement {statement['id']} enforces the enumeration "
                                               f"{target['enumeration']!r}, which the model does not declare")
                found["enforced"] = True                    # a described enumeration becomes structural (D84)
            else:
                target.pop("enforced", None)        # absent: enforced (the canonical form of a structural rule)
                target.pop("level", None)
                if to.get("atoms_enforced"):        # a relationship's rule, enforced on its atoms (Task 22c)
                    target["atoms_enforced"] = True
        elif op == "relation_to_relationship":
            for key in ("target", "inverse", "inverse_cardinality"):
                target[key] = to[key]
        elif op == "promote_note":
            pass                                    # the field is unchanged; records convert on read (D82)
        else:
            target["retired"] = True
        if isinstance(to, dict) and "storage" in to and op != "attribute_to_role":
            target["storage"] = to["storage"]
        _joined(target, statement["id"])
    if op == "tighten" and "target" in to and to.get("inverse"):
        for entity in entities.values():                # the inverse end and its copies state the bound too
            for end in [*entity.get("attributes", ()), *entity.get("roles", ())]:
                if end["name"] == to["inverse"] and end.get("target") == type_name and end.get("inverse") == name:
                    end["inverse_cardinality"] = to["cardinality"]
    if op == "attribute_to_role":
        _added_role(entities, type_name, to, statement["id"])
    elif op == "relation_to_relationship":
        for role in entities[to["target"]]["roles"]:
            if role["name"] == to["inverse"]:
                role["inverse"], role["inverse_cardinality"] = name, "many"
                _joined(role, statement["id"])


def _added_role(entities: dict, type_name: str, role: Mapping, statement_id: str) -> None:
    """Add the role ``role`` (an ``attribute_to_role``'s ``to``) to ``type_name``'s ends and an inherited copy of it
    to each of its subtypes."""
    from .compose import subtypes
    for owner in sorted(subtypes({"entities": entities}, type_name)):
        element = {**copy.deepcopy(dict(role)), "provenance": [statement_id]}
        if owner != type_name:
            element["inherited_from"] = type_name
        entities[owner].setdefault("attributes", []).append(element)


def _renamed_inverses(entities: dict, type_name: str, old: str, new: str) -> None:
    """After a rename of the element ``old`` of ``type_name`` to ``new``: a role whose target is the type, a
    supertype or a subtype of it and whose ``inverse`` names ``old`` names ``new`` (an alias keeps resolving, D78)."""
    from .compose import linearization, subtypes
    model = {"entities": entities}
    related = set(linearization(model, type_name)) | set(subtypes(model, type_name))
    for entity in entities.values():
        for role in entity.get("roles", ()):
            if role.get("inverse") == old and role.get("target") in related:
                role["inverse"] = new


#: How each kind composes into the composed entities (the other kinds are notes, read from the statements).
_COMPOSERS: dict = {"definition": _compose_definition, "pref_label": _compose_pref_label,
                    "alt_label": _compose_alt_label, "defined_concept": _compose_defined_concept,
                    "rule_level": _compose_rule_level, "migration": _compose_migration}


def _composed(code_model: Mapping, statements: list) -> dict:
    """The catalog model of ``code_model`` with ``statements`` (applicable, in composition order) folded in."""
    model = {key: copy.deepcopy(value) for key, value in code_model.items()
             if key not in ("code_entities", "code_enumerations")}
    code_entities = model["entities"]
    code_enumerations = model.get("enumerations")
    extensions = [statement for statement in statements if statement["kind"] in DATA_KINDS]
    entities = _data_layer(model, extensions) if extensions else copy.deepcopy(code_entities)
    precedence = _Precedence(model, entities, statements)
    precedence.enumerations = copy.deepcopy(code_enumerations) if code_enumerations else {}
    for statement in statements:
        composer = _COMPOSERS.get(statement["kind"])
        if composer is not None:
            composer(entities, statement, precedence)
    if entities != code_entities:
        model["entities"] = entities
        model["code_entities"] = code_entities
    if code_enumerations and precedence.enumerations != code_enumerations:
        model["enumerations"] = precedence.enumerations     # a described enumeration a tighten enforces (D84)
        model["code_enumerations"] = code_enumerations
    return model


def compose_statements(code_model: Mapping, items: Iterable[Mapping], *, qualifiers: Mapping | None = None) -> dict:
    """The catalog model of ``code_model`` (its ``entities`` the composition of its modules, the code layer)
    with the statements of ``items`` in force folded into ``entities`` (see the module docstring): the
    unqualified view, or with ``qualifiers`` the view of spec section 4.6 (:func:`applicable`).  ``code_entities``
    holds the code layer when the result differs from it, and is absent otherwise.  A statement in force whose
    subject is not in the model, or whose value is malformed, is ``ProtoValidationError``.  ``code_model`` is not
    changed."""
    return _composed(code_model, applicable(items, qualifiers)[0])


# -- the acceptance policy -------------------------------------------------------------------------------

def default_accept_policy(statement: Mapping, attribution: Mapping | None) -> bool:
    """The default acceptance policy (spec section 4.8): a status change is accepted when its commit is
    attributed and its attribution has no ``on_behalf_of`` (a person acting for themselves); acceptance by an
    agent acting for someone, or by an unknown writer, is refused.  Attribution is declared, not authenticated:
    the policy guards against mistakes, not against an adversary."""
    return attribution is not None and "on_behalf_of" not in attribution


def run_accept_policy(policy: Callable, statement: Mapping, attribution: Mapping | None) -> None:
    """Evaluate the acceptance policy ``policy`` (user code) on copies of ``statement`` and ``attribution``;
    anything but ``True`` is ``ProtoValidationError`` (:data:`POLICY_REFUSAL`).  Refused with
    ``ProtoUnexpectedError`` when the thread holds the space root: no user code runs there (P-C)."""
    check_not_holding_root("The acceptance policy")
    if policy(dict(statement), None if attribution is None else dict(attribution)) is not True:
        raise ProtoValidationError(POLICY_REFUSAL)


# -- the records -------------------------------------------------------------------------------------------

def _corrupt(detail: str) -> ProtoCorruptionError:
    return ProtoCorruptionError(f"Semantic root {STATEMENTS_ROOT!r}: {detail}")


#: The capacity of the decoded-statements cache (:func:`statement_items`): statements roots, the oldest used goes
#: first.  A reader needs the root of the version it reads; a few recent versions cover concurrent readers.
STATEMENTS_CACHE_SIZE = 16
_DECODED: OrderedDict = OrderedDict()
_DECODED_LOCK = threading.Lock()


def statement_items(root) -> list:
    """The statements of the ``__semanticStatements`` value ``root`` (``None``: none) as items: dicts of the
    fields each record holds (``evidence`` a list, ``qualifiers`` a dict, a record ``value`` its model item;
    ``ext`` is kept in the record, never returned), unordered.  An entry that is not a Statement, a key that is
    not its id, or a malformed record is ``ProtoCorruptionError``.

    A saved root is decoded once (final review I1, D104): its items are kept by its ``atom_pointer``, which names
    immutable stored content, so a cached entry is never stale, in a bounded cache (:data:`STATEMENTS_CACHE_SIZE`
    roots, least recently used first out).  Each call returns a new list of new item dicts, so a caller may change
    what it gets; the values inside an item (a statement's ``value``, ``evidence``, ``qualifiers``,
    ``attribution``) are shared with the cache and are never changed in place.  A root not yet saved (a
    transaction's own) is decoded on every call."""
    if root is None:
        return []
    if root.atom_pointer is None:
        return _decoded_items(root)
    return [dict(item) for item in _cached(root)[0]]


def stored_migrations(root) -> list:
    """The ``migration`` statements in force among the stored statements of the ``__semanticStatements`` value
    ``root`` (``None``: none), in composition order (:func:`applicable`), as new item dicts (see
    :func:`statement_items`).  Computed once per saved root, as its items are decoded once (D104)."""
    if root is None:
        return []
    if root.atom_pointer is None:
        return _migrations_of(_decoded_items(root))
    entry = _cached(root)
    if entry[1] is None:
        migrations = tuple(_migrations_of(list(entry[0])))
        with _DECODED_LOCK:
            entry[1] = migrations
    return [dict(item) for item in entry[1]]


def _migrations_of(items: list) -> list:
    return [item for item in applicable(items)[0] if item["kind"] == "migration"]


def _cached(root) -> list:
    """The cache entry of the saved root ``root``: ``[items (a tuple), migrations in force (a tuple, or None until
    first asked)]``, decoding the root on a miss."""
    pointer = root.atom_pointer
    with _DECODED_LOCK:
        found = _DECODED.get(pointer)
        if found is not None:
            _DECODED.move_to_end(pointer)
            return found
    found = [tuple(_decoded_items(root)), None]
    with _DECODED_LOCK:
        found = _DECODED.setdefault(pointer, found)
        while len(_DECODED) > STATEMENTS_CACHE_SIZE:
            _DECODED.popitem(last=False)
    return found


def _decoded_items(root) -> list:
    """The items of the ``__semanticStatements`` value ``root``, decoded and checked (see :func:`statement_items`)."""
    out = []
    for key, record in root.items():
        if not isinstance(record, Statement):
            raise _corrupt(f"the entry {key!r} is a {type(record).__name__}, not a {Statement.__type_name__}")
        state = record._state()
        problem = statement_problem(state)
        if problem is not None:
            raise _corrupt(f"the entry {key!r}: {problem}")
        if key != state["id"]:
            raise _corrupt(f"the entry {key!r} holds the statement {state['id']!r}")
        item = {}
        for name in STATEMENT_FIELDS:
            if name not in state:
                continue
            value = state[name]
            if name == "evidence":
                value = list(value)
            elif name in ("qualifiers", "attribution", "authenticated"):
                value = dict(value)
            elif name == "value" and isinstance(value, Atom):
                value = record_item(value, f"{STATEMENTS_ROOT}[{key!r}].value")
            item[name] = value
        out.append(item)
    check_supersessions(out)
    return out


def check_supersessions(items: Iterable[Mapping]) -> None:
    """Refuse (``ProtoCorruptionError``) a stored statement of ``items`` that supersedes a statement which is not
    among ``items`` or was not written before it: the supersession graph the engine writes points only back
    in commit order, which is what lets :func:`in_force` decide it from the last statement back."""
    items = list(items)
    order = {item["id"]: _order(item) for item in items}
    for item in items:
        target = item.get("supersedes")
        if target is not None and (target not in order or order[target] >= order[item["id"]]):
            raise _corrupt(f"the statement {item['id']!r} supersedes {target!r}, which is not a statement written "
                           f"before it")


def statement_record(item: Mapping, context) -> Statement:
    """The :class:`~proto_db.catalog.atoms.Statement` of the item ``item`` (with its ``transaction`` and
    ``sequence``), not yet saved, through ``context``.  No field is written empty: absent ``qualifiers``,
    ``evidence``, ``supersedes`` and ``reason`` are omitted.  The value of a ``migration`` is its
    :class:`~proto_db.catalog.atoms.Migration` record, the value of a ``data_extension`` or a ``data_type`` its
    :class:`~proto_db.catalog.atoms.Extension` record."""
    fields = {}
    for name in STATEMENT_FIELDS:
        if name not in item or (item[name] is None and name != "value"):
            continue
        value = item[name]
        if name == "attribution":
            value = dict(value)         # an empty map is written: the commit declared none (D95)
        elif name == "authenticated":
            value = dict(value)         # only for a commit made through a principal (W5, D117)
        elif name == "evidence":
            value = tuple(value)
            if not value:
                continue
        elif name == "qualifiers":
            value = dict(value)
            if not value:
                continue
        elif name == "value" and item.get("kind") == "migration" and type(value) is dict:
            from ..catalog.model import migration_record
            value = migration_record(value, context)
        elif name == "value" and item.get("kind") in DATA_KINDS and type(value) is dict:
            from ..catalog.model import extension_record
            value = extension_record(value, context)
        fields[name] = value
    return Statement(context=context, **fields)


def statement_view(item: Mapping) -> dict:
    """``item`` with every field of :data:`STATEMENT_FIELDS`: an absent one is ``None`` (``qualifiers`` an empty
    dict and ``evidence`` an empty list; ``attribution`` ``None`` for a pending statement and for a record written
    before the field existed, an empty dict when its commit declared none)."""
    out = {}
    for name in STATEMENT_FIELDS:
        default = {} if name == "qualifiers" else [] if name == "evidence" else None
        value = item.get(name, default)
        out[name] = dict(value) if name == "qualifiers" or (name == "attribution" and value is not None) else \
            list(value) if name == "evidence" else value
    return out


def is_statement_id(value) -> bool:
    """Whether ``value`` has the form of a statement id."""
    return type(value) is str and STATEMENT_ID.fullmatch(value) is not None


# -- what a record did and who did it (D95; shared by the agent's history and the definition caveats, D105) ----

#: What a stored status says a statement did: an ``accepted`` statement that supersedes one in force replaced it
#: (``replaced``); one that supersedes a proposal, or nothing, accepted (``accepted``) (:func:`act`).
ACTS = {"proposed": "proposed", "superseded": "withdrawn", "retracted": "retracted"}


def act(item: Mapping, by_id: Mapping) -> str:
    """What the statement record ``item`` did: ``proposed``, ``accepted``, ``replaced`` (an acceptance that supersedes
    a statement in force), ``retracted`` or ``withdrawn`` (a proposal closed without accepting it).  ``by_id`` maps the
    ids of the statements of the version read to their items (the target of a supersession is looked up there)."""
    status = ACTS.get(item["status"])
    if status is None:
        target = by_id.get(item["supersedes"])
        status = "replaced" if target is not None and target["status"] == "accepted" else "accepted"
    return status


def attributions(db, snapshot, items: list) -> dict:
    """``{statement id: attribution}`` of the stored statements ``items`` of ``snapshot`` (a version of ``db``): who
    wrote each, as its commit declared it (``None``: none declared).  Read from each record's own copy (D95).  A record
    written before it held one sends the reader back through the commits, lazily from the version ``snapshot`` reads,
    stopping at the oldest version such a record names: never further, and never at all when every record holds its
    own."""
    found: dict = {}
    missing: dict = {}
    for item in items:
        if item["attribution"] is not None:
            found[item["id"]] = dict(item["attribution"]) or None
        else:
            missing.setdefault(item["transaction"], []).append(item["id"])
    for entry in db._versions_from(snapshot) if missing else ():
        for statement_id in missing.pop(entry.version, ()):
            found[statement_id] = entry.attribution
        if not missing:
            break
    for ids in missing.values():        # a version the walk did not reach (none should be): unknown
        found.update(dict.fromkeys(ids))
    return found


# -- coverage ------------------------------------------------------------------------------------------------

def _same_value(one, other) -> bool:
    """Whether two versions of a cell hold the same value: the same object, or the same stored atom."""
    if one is other:
        return True
    pointer = getattr(one, "atom_pointer", None)
    return pointer is not None and pointer == getattr(other, "atom_pointer", None)


def _source_of(entries: list, cell: str):
    """The source of the value of ``cell`` in ``entries[0]`` (history entries, newest first): the ``source``, else
    the ``agent``, of the attribution of the newest version whose value of the cell differs from the previous
    version's; ``None`` when that version has no attribution (unknown)."""
    for position, entry in enumerate(entries):
        previous = entries[position + 1].get_mutable(cell) if position + 1 < len(entries) else None
        if not _same_value(entry.get_mutable(cell), previous):
            attribution = entry.attribution
            return None if attribution is None else attribution.get("source", attribution["agent"])
    return None


def coverage(db, type_name: str, *, at=None) -> dict:
    """How much of ``type_name``'s data has values, and where they came from, in the current version of the
    database ``db`` (or the version ``at`` names: a reference or a ``Snapshot``, as ``Database.snapshot_at`` takes):
    ``{"type_name", "entities", "attributes": {name: {"declared_origin", "with_value", "sources"}}}``.

    ``entities`` counts the cells holding an entity of the type or of a subtype.  For each attribute the type
    describes (fields, computed attributes, aggregates, defined concepts), ``declared_origin`` is the value of the
    unqualified ``origin`` statement in force about ``Type.attribute`` (``None`` when none), ``with_value`` the
    number of entities whose value of it is not ``None``, and ``sources`` counts those entities by the source of
    their current version: the attribution (its ``source``, else its ``agent``; ``None`` when unknown) of the newest
    version whose value of the entity's cell differs from the previous version's.  That is a walk of the history
    per entity: O(versions x entities x log n), n the number of cells, so this is a report to run on demand, never
    on a hot path.  A computed attribute, an aggregate or a defined concept is evaluated through the session (outside
    every lock) to decide whether it has a value.  The ``None`` key of ``sources`` makes the answer a Python value,
    not a JSON object: an agent-facing form would name the unknown source otherwise."""
    from ..values import MutableObject
    from .compose import subtypes
    from .session import semantic
    if at is None:
        tr = db.new_transaction()
        try:
            at = tr.snapshot_ref
        finally:
            tr.abort()
    snapshot = db.snapshot_at(at)
    session = semantic(snapshot)
    described = session.describe(type_name)
    types = subtypes(session.catalog(), type_name)
    entries = [entry for entry in db.history() if entry.version <= snapshot.version]
    stored, _ = session._statement_items()
    notes = view(stored)["notes"]
    attributes = {element["name"]: {"declared_origin": notes.get(f"{type_name}.{element['name']}", {}).get("origin"),
                                    "with_value": 0, "sources": {}}
                  for element in described.get("attributes", ())}
    count = 0
    for cell in snapshot.iter_mutable_names():
        if getattr(type(snapshot.get_mutable(cell)), "__type_name__", None) not in types:
            continue
        count += 1
        version = session.get(MutableObject(cell))
        source = _MISSING_SOURCE
        for name, report in attributes.items():
            if getattr(version, name) is None:
                continue
            if source is _MISSING_SOURCE:
                source = _source_of(entries, cell)
            report["with_value"] += 1
            report["sources"][source] = report["sources"].get(source, 0) + 1
    return {"type_name": type_name, "entities": count, "attributes": attributes}


#: The source of an entity not looked up yet (``None`` is a source: unknown).
_MISSING_SOURCE = object()
