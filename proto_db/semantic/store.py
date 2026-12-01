"""The semantic catalog in the database: what an install writes, and the verification of what a reader
reads (spec sections 5 and 8; ``docs/source/format-spec.rst``, "Semantic catalog (format 6)").

Writing
    ``install_module`` adds, add-if-absent at commit, the Module items the stored catalog lacks and the
    entities recomposed for the merged module set (:func:`merged_semantic_catalog`), under the root lock
    and from the registry of the module list committed then, never through the read set: concurrent
    installs never conflict over the catalog, and the stored composition is the composition of the union
    (never the last writer's).  The catalog's ``module_set`` is the full ``__currentModules`` list:
    ``base`` and the modules without contributions are Module items with no ``extensions`` (preflight
    F24).  A database none of whose modules contributes anything has no catalog at all, so its data
    stays format 4 or 5, byte for byte.  A stored Module item is kept as it is stored: an install never
    replaces another writer's contributions.

    Statements (decisions D74, D76): the stored ``entities`` are the composition of the modules (layer 1),
    then of the data extensions in force (layer 2, data modules) and then of the other statements in force
    (layer 3, :func:`proto_db.semantic.statements.compose_statements`), and ``code_entities`` keeps layer 1, the
    code layer alone (never layer 2: no code declares it), when the two differ.  An install whose code
    disagrees with a data extension in force is refused (``ProtoValidationError``) and writes nothing.  An install recomposes over the statements in
    force current at commit; a status change recomposes the stored code layer with the new in-force set
    (:func:`recomposed_semantic_catalog`); a proposal leaves the catalog as it is.

Reading (:func:`verified_model`; the loading rule of spec section 4.4)
    A stored catalog is checked before anything uses it: the model (:func:`~proto_db.catalog.model.from_atoms`),
    every expression tree (:func:`~proto_db.semantic.expressions.check_ast`), the composition of its
    stored contributions, which must compose (maintained-aggregate neutrality included) and equal its code
    layer (``code_entities``, or ``entities`` when absent), and the composition of that layer with the
    stored statements in force, which must equal ``entities``, the cache.  A failure is
    ``ProtoCorruptionError``; an operator this revision does not implement ``ProtoNotSupportedError``.  Then the catalog must cover the installed list
    (``ProtoNotSupportedError`` until the next install, F24), and each stored Module item must equal the
    contributions of the code this process loaded (but ``keys_enforced``, ``invariants_enforced`` and
    ``value_types_enforced``, which the install writes and no code states: Task 21, Task 22c, Task 22e, D84): a
    difference is ``ProtoValidationError`` naming the
    module, the type, the element and the field (R263), never corrected silently.  Only the code layer is
    compared with the code: the statements, data extensions included, are read from the database and need no
    local code, so a database extended by data modules opens in a process with the code modules alone.

    :func:`checked_stored_model` is the part of that verification that needs no code (the model, its
    expression trees and the composition of its contributions): what a reader without the modules' code (the
    agent interface's raw mode) can still trust, for instance to withhold what the catalog marks personal.
"""
from __future__ import annotations

import copy
import threading
from collections import OrderedDict

from ..catalog.atoms import semantic_catalog_root, statements_root
from ..catalog.model import canonical_form, from_atoms, to_atoms
from ..errors import ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from ..registry import Registry
from .compose import _semantic_extension, compose_modules, mark_enforcing, module_contributions
from .constraints import check_enforceable
from .expressions import check_ast
from .statements import DataLayerRefusal, compose_statements, statement_items

__all__ = ["has_contributions", "read_stored", "read_catalog", "read_statements", "code_model",
           "merged_model", "merged_semantic_catalog", "recomposed_semantic_catalog", "verified_model",
           "checked_stored_model", "NO_CATALOG"]

#: The message of a database whose modules are installed and that has no semantic catalog (spec 5).
NO_CATALOG = "no semantic catalog; install a module to add it"


def has_contributions(registry: Registry) -> bool:
    """Whether some module of ``registry`` makes a semantic declaration."""
    return any(_semantic_extension(extension) for extension in registry.extensions)


def read_stored(objects) -> tuple:
    """``(model, record pointer)`` of the ``__semanticCatalog`` of the roots dictionary ``objects`` (a
    version's roots), ``(None, None)`` when the root is absent.  Read from the version itself, never
    through a read set.  A value of another type, or malformed records, are ``ProtoCorruptionError``."""
    return read_catalog(semantic_catalog_root(objects))


def read_catalog(catalog) -> tuple:
    """``(model, record pointer)`` of the checked ``__semanticCatalog`` value ``catalog`` (``None``: absent,
    ``(None, None)``)."""
    return (None, None) if catalog is None else (from_atoms(catalog), catalog.atom_pointer)


def read_statements(root) -> tuple:
    """``(items, root pointer)`` of the ``__semanticStatements`` value ``root`` (``([], None)`` when absent):
    the stored statements (:func:`~proto_db.semantic.statements.statement_items`, ``ProtoCorruptionError``
    for a malformed one)."""
    return (statement_items(root), None if root is None else root.atom_pointer)


def code_model(model: dict) -> dict:
    """The code layer of the catalog model ``model``: its modules with the entities they compose
    (``code_entities``, or ``entities`` when it has none).  Shares the items of ``model``."""
    out = {key: value for key, value in model.items() if key not in ("code_entities", "code_enumerations")}
    out["entities"] = model.get("code_entities", model["entities"])
    if "enumerations" in model:
        out["enumerations"] = model.get("code_enumerations", model["enumerations"])
    return out


def merged_model(stored: dict | None, registry: Registry, statements=None) -> dict | None:
    """The catalog model to store for the module list of ``registry`` over the ``stored`` model (or
    ``None``): the stored Module items, kept as stored, plus the contributions of the modules they lack,
    with the entities composed from the merged items and then from the statements in force of
    ``statements`` (items; none when ``None``); ``None`` when nothing changes, and when there is no
    stored catalog and no module contributes anything.  A composition that fails raises as
    :func:`~proto_db.semantic.compose.compose_modules` does (``ProtoValidationError``).  This is the writer's
    composition, so an enforced invariant this revision cannot enforce is refused
    (:func:`~proto_db.semantic.constraints.check_enforceable`, ``ProtoNotSupportedError``); verifying a stored
    catalog for use never refuses it (the invariant is published, not enforced).  A module it adds that declares a
    name a migration made perennial (an alias, a retired element or type of the stored composition) is
    ``ProtoValidationError`` (E3; :func:`~proto_db.semantic.migrations.reused_names`), and so is one that makes the
    model stricter on the data a stored type may hold (an abstract or complete type, an enforced enumeration on a
    stored field, a lower bound on a stored type: an audited ``tighten``, D84;
    :func:`~proto_db.semantic.migrations.stricter_on_stored`)."""
    names = registry.key
    if stored is None:
        if not has_contributions(registry):
            return None
        items = {}
    else:
        items = dict(stored["modules"])
        if all(name in items for name in names):
            return None
    added = {name: module_contributions(registry, name) for name in names if name not in items}
    relationships = frozenset(() if stored is None else (t for t, e in stored["entities"].items() if "roles" in e)) \
        | {extension["extends"] for item in added.values() for extension in item.get("extensions", ())
           if extension.get("entity", {}).get("kind") == "relationship"}
    for name, item in added.items():
        items[name] = mark_enforcing(item, relationships)
    model = compose_modules(items)
    if stored is not None:
        from .migrations import reused_enumeration_names, reused_names, stricter_on_stored
        reused_names(stored["entities"], added, model)      # E3: a module never reuses a renamed or retired name
        reused_enumeration_names(stored["entities"], model)
        stricter_on_stored(stored, model)                   # D84: stricter on stored data is an audited tighten
    check_enforceable(model["entities"])
    if stored is not None and "ext" in stored:
        model["ext"] = copy.deepcopy(stored["ext"])        # kept as written, never interpreted
    try:
        return compose_statements(model, statements or ())
    except DataLayerRefusal:
        raise                   # the install disagrees with a data extension in force: refused, never corruption
    except ProtoValidationError as e:
        # Not the install's refusal (the stored statements' subjects stay in the model, E3): a stored
        # statement that does not compose is a malformed database, never a retryable conflict.
        raise ProtoCorruptionError(f"The stored statements in force do not compose over the semantic catalog: "
                                   f"{e}") from e


def merged_semantic_catalog(current, registry: Registry, context, statements=None):
    """The :class:`~proto_db.catalog.atoms.SemanticCatalog` to write for the module list of ``registry``
    (the list committed) over ``current``, the catalog current at commit (or ``None``), with the statements
    of ``statements`` (items, the ones current at commit): see :func:`merged_model`.  ``None`` when nothing
    changes.  Called under the root lock: it imports nothing (``registry`` is built), and reads ``current``
    from the root, not through a read set."""
    model = merged_model(None if current is None else from_atoms(current), registry, statements)
    return None if model is None else to_atoms(model, context)


def recomposed_semantic_catalog(current, statements, context):
    """The :class:`~proto_db.catalog.atoms.SemanticCatalog` of ``current`` (the catalog current at commit) with
    its code layer recomposed with the statements in force of ``statements`` (items): what a commit that
    changes the in-force set writes.  Called under the root lock; engine code only (it evaluates no
    expression)."""
    return to_atoms(compose_statements(code_model(from_atoms(current)), statements), context)


# -- verification on use ------------------------------------------------------------------------------------

def _trees(value):
    """Every expression tree (the ``ast`` of an Expression item) in the model ``value``."""
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            for key, child in item.items():
                if key == "ast":
                    yield child
                elif key not in ("default", "examples", "ext"):     # canonical values, never expressions
                    stack.append(child)
        elif isinstance(item, list):
            stack.extend(item)


def _checked_stored(model: dict, statements) -> None:
    """The checks of a stored catalog that do not depend on the code (see the module docstring), with the
    stored statements ``statements`` (items)."""
    for tree in _trees(model):
        try:
            check_ast(tree)
        except ProtoValidationError as e:
            raise ProtoCorruptionError(f"The stored semantic catalog holds an invalid expression: {e}") from e
    try:
        recomposed = compose_modules(model["modules"])
    except ProtoValidationError as e:
        raise ProtoCorruptionError(f"The stored semantic catalog's contributions do not compose: {e}") from e
    code = code_model(model)
    recomposed_code = {**code, "entities": recomposed["entities"]}
    recomposed_code.pop("enumerations", None)
    if "enumerations" in recomposed:
        recomposed_code["enumerations"] = recomposed["enumerations"]
    if canonical_form(recomposed_code) != canonical_form(code):
        different = sorted(name for name in set(code["entities"]) | set(recomposed["entities"])
                           if code["entities"].get(name) != recomposed["entities"].get(name))
        raise ProtoCorruptionError(f"The stored semantic catalog's entities or enumerations are not the composition "
                                   f"of its modules (the entities differ for {different})")
    try:
        composed = compose_statements(code, statements)
    except ProtoValidationError as e:
        raise ProtoCorruptionError(f"The stored statements in force do not compose over the semantic catalog: "
                                   f"{e}") from e
    if canonical_form(composed) != canonical_form(model):
        raise ProtoCorruptionError("The stored semantic catalog's entities are not the composition of its code "
                                   "layer and the stored statements in force")


def _plain(value):
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def _field_difference(stored: dict, code: dict):
    for field in sorted(set(stored) | set(code)):
        if field != "elements" and stored.get(field) != code.get(field):
            return field, stored.get(field), code.get(field)
    return None


def _code_difference(module: str, stored: dict, code: dict) -> str:
    """Where the stored Module item ``stored`` of ``module`` first differs from the code's ``code``."""
    found = _field_difference({k: v for k, v in stored.items() if k != "extensions"},
                              {k: v for k, v in code.items() if k != "extensions"})
    if found is not None:
        return f"module {module!r}, field {found[0]!r}: stored {found[1]!r}, code {found[2]!r}"
    stored_ext, code_ext = stored.get("extensions", []), code.get("extensions", [])
    for i in range(max(len(stored_ext), len(code_ext))):
        if i >= len(stored_ext) or i >= len(code_ext):
            extra = (code_ext if i >= len(stored_ext) else stored_ext)[i]
            side = "the code declares" if i >= len(stored_ext) else "the stored catalog holds"
            return f"module {module!r}, type {extra['extends']!r}: {side} an extension the other lacks"
        s, c = stored_ext[i], code_ext[i]
        where = f"module {module!r}, type {c['extends']!r}"
        found = _field_difference(s, c)
        if found is not None:
            return f"{where}, field {found[0]!r}: stored {found[1]!r}, code {found[2]!r}"
        s_elements = {e["name"]: e for e in s.get("elements", [])}
        c_elements = {e["name"]: e for e in c.get("elements", [])}
        for name in list(s_elements) + [n for n in c_elements if n not in s_elements]:
            if name not in c_elements or name not in s_elements:
                side = "only the stored catalog" if name not in c_elements else "only the code"
                return f"{where}, element {name!r}: declared by {side}"
            found = _field_difference(s_elements[name], c_elements[name])
            if found is not None:
                return f"{where}, element {name!r}, field {found[0]!r}: stored {found[1]!r}, code {found[2]!r}"
        if [e["name"] for e in s.get("elements", [])] != [e["name"] for e in c.get("elements", [])]:
            return f"{where}: the elements are declared in another order"
    return f"module {module!r}"


#: Verified models of stored catalogs, by (catalog record pointer, registry): a stored catalog and the
#: code a registry holds never change, so a verification holds for both.  Bounded; the oldest goes first.
_VERIFIED: OrderedDict = OrderedDict()
_VERIFIED_LOCK = threading.Lock()
_VERIFIED_SIZE = 64


#: Models of stored catalogs that passed the checks that need no code (:func:`checked_stored_model`), by
#: catalog record pointer.  Bounded; the oldest goes first.
_CHECKED: OrderedDict = OrderedDict()


def checked_stored_model(catalog, statements=None) -> dict | None:
    """The model of the stored ``__semanticCatalog`` value ``catalog`` (``None``: absent, so ``None``), after the
    checks that do not depend on the code (see the module docstring), with ``statements``, the
    ``__semanticStatements`` value of the same version (``None``: absent): a malformed or inconsistent catalog
    is ``ProtoCorruptionError``, an operator this revision does not implement ``ProtoNotSupportedError``.  The
    model is shared: the caller must not change it."""
    if catalog is None:
        return None
    items, statements_pointer = read_statements(statements)
    key = None if catalog.atom_pointer is None else (catalog.atom_pointer, statements_pointer)
    if key is not None:
        with _VERIFIED_LOCK:
            found = _CHECKED.get(key)
        if found is not None:
            return found
    model = from_atoms(catalog)
    _checked_stored(model, items)
    if key is not None:
        with _VERIFIED_LOCK:
            _CHECKED[key] = model
            while len(_CHECKED) > _VERIFIED_SIZE:
                _CHECKED.popitem(last=False)
    return model


def verified_model(stored: dict | None, registry: Registry | None, listed: tuple, *, key=None,
                   statements=None) -> dict:
    """``stored`` (the model a version stores, or the one a transaction would commit) verified against the
    installed list ``listed``, the code of ``registry`` (its registry) and ``statements`` (the items of the
    statements of that version, or of the transaction with its own; ``None``: none): see the module docstring.
    ``key`` (the identity of the stored catalog and statements records) memoizes a successful verification per
    registry.  Returns the model, which the caller must not change."""
    if stored is None:
        if not listed:
            raise ProtoNotSupportedError("The database lists no modules, so it has no semantic catalog")
        raise ProtoNotSupportedError(f"The database lists the modules {list(listed)} and has {NO_CATALOG}")
    if key is not None:
        with _VERIFIED_LOCK:
            found = _VERIFIED.get((key, registry))
        if found is not None:
            return found
    _checked_stored(stored, statements or ())
    lacking = sorted(set(listed) - set(stored["module_set"]))
    if lacking:
        raise ProtoNotSupportedError(
            f"The semantic catalog does not hold the contributions of the installed module(s) {lacking} (installed "
            f"by a writer without the semantic layer); install a module to add them")
    extra = sorted(set(stored["module_set"]) - set(listed))
    if extra:
        raise ProtoNotSupportedError(
            f"The semantic catalog holds the contributions of module(s) the database does not list {extra}; its "
            f"semantic model is not supported until those modules are installed")
    for name in stored["module_set"]:
        stored_item = {k: v for k, v in _plain(stored["modules"][name]).items()
                       if k not in ("keys_enforced", "invariants_enforced", "value_types_enforced")}
        code_item = _plain(module_contributions(registry, name))
        if stored_item != code_item:
            raise ProtoValidationError(
                f"The code of the installed modules differs from the stored semantic catalog: "
                f"{_code_difference(name, stored_item, code_item)}.  The code is never applied over a stored "
                f"catalog silently; module evolution is designed, not built (R263)")
    if key is not None:
        with _VERIFIED_LOCK:
            _VERIFIED[(key, registry)] = stored
            while len(_VERIFIED) > _VERIFIED_SIZE:
                _VERIFIED.popitem(last=False)
    return stored
