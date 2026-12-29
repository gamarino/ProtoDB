"""Semantic classes, ``Extension`` and ``Relationship``: the brief's declarations mapped onto the rc4
registry (spec section 4, rulings R259, R280).

Semantic classes
    A ``DBObject`` subclass with a declared ``__type_name__`` whose body holds a semantic element (a
    descriptor of :mod:`proto_db.semantic.descriptors`, an intent, ``__constraints__`` or another
    semantic dunder, :data:`~proto_db.core.dbobject.SEMANTIC_DUNDERS`), or one of whose bases is a
    semantic class (R280), is a **semantic class**.  ``DBObject`` checks it whole with
    :func:`prepare_semantic_class` before its type name is registered (a refused declaration registers
    and changes nothing), then applies it with :func:`apply_semantic_class`:

    - its semantic elements leave the Python class and become an implicit D62 extension of the
      registry name ``__type_name__``, declared by the registry module its Python module declared
      with :func:`proto_db.registry.module` (``__registry_module__ = "name"`` chooses when that Python
      module declares several; none is an error).  Its other members stay, so D62's rule R240 (a
      registry definition may not shadow a Python member) never forbids a later module from
      redefining a field or an intent;
    - the extension's ``parents`` are the type names of its semantic bases, in Python base order, so a
      subtype's chain comes before its supertypes' in the C3 linearization;
    - its instances resolve ``__type_name__`` as an implicit last parent (``_implicit_parent``, never
      persisted; :mod:`proto_db.resolution`);
    - it gains the class method ``describe(snapshot)``.

    Refused at class creation: a semantic element without a declared ``__type_name__`` (no silent
    legacy name, preflight F2), no registry module or an ambiguous one, a ``Role`` outside a
    ``Relationship``, ``__identified__`` on an entity class, ``__validity__`` on a relationship class that is not
    identified (its atoms could never end a period), and malformed declarations.  A refused class leaves no trace:
    its type name stays free.

Valid time (D109)
    ``__validity__ = Validity(start, end, kind)`` declares a record period: the semantic declaration is
    ``{"start", "end", "kind"}`` and the extension gains the two stored fields (:meth:`Validity.fields`) unless its
    body declares them, each a ``Field`` of the period's kind (a different declaration is refused).  It is accepted in
    every spelling (a semantic class, an ``Extension`` subclass, the decorator), as the other semantic dunders are.

Record classes of data types (D110)
    A type a ``data_type`` statement declares has no code, so its record class is built from the composed catalog
    (:func:`data_class`): a subclass of its supertypes' classes (code or data; ``DBObject`` when it has none) whose
    ``__type_name__`` is the type's name, registered under it, with the type as its implicit parent and its supertypes
    after it (``_implicit_parents``), so ``create``, reads, queries, notes and reclassification find it as they find a
    semantic class.  It declares nothing in the registry: every element of the type is the catalog's.  It is built
    once per name and shape (its bases), when a session composes a catalog that holds the type and when a transaction
    or a snapshot starts on a version whose stored catalog holds it (:func:`catalog_data_classes`), so the records of
    the type decode in a process with no code for it.  A class the code registers under that name wins: a data class
    never replaces it, and code imported later replaces a data class (the install then checks that the code states
    the same type, ``statements._check_new_type``).

``Extension``
    ``class OrderDelivery(Extension): __extends__ = "acme.sales.Order"`` declares the D62 extension
    ``module.extends("acme.sales.Order")`` with the class body as definitions (descriptors, intents,
    plain methods and data defaults, the semantic dunders), optionally with ``__parents__`` (registry
    names) and ``__registry_module__``.  The decorator spelling stays valid and equivalent.  This is
    ``proto_db.semantic.Extension``; ``proto_db.registry.Extension`` is the built record and
    ``proto_db.catalog.Extension`` the catalog atom (preflight F40).

Intents (spec sections 4 and 9, R278)
    An intent method found by resolution is bound to an :class:`IntentInvoker`.  Every call is routed
    through :func:`_invoke`, which runs the implementation with :func:`intent_context` bound; a call on
    a version that no ``SemanticSession`` gave raises ``ProtoUserError``.  A version the session gave
    invokes through the session (``proto_db.semantic.entities.BoundIntent``), which supplies the
    context.  Inside a running
    intent, an intent called on any version (also through ``_super()``) runs as part of it.  An intent
    that returns a new version of its receiver updates the target through ``context.update``.  An
    intent may not be named like a session operation (:data:`PRIMITIVES`): the catalog's IntentRecord
    names would read as that operation's.
"""
from __future__ import annotations

import contextvars
import threading
import types
from collections import OrderedDict
from collections.abc import Mapping

from .. import registry as _registry
from .. import resolution
from ..catalog.atoms import RESERVED_INTENT_NAMES
from ..core.atom import TYPE_NAME_PATTERN
from ..core.dbobject import SEMANTIC_DUNDERS, DBObject
from ..errors import ProtoUserError, ProtoValidationError
from ..values import values_equal
from ..purity import check_not_holding_root
from .descriptors import PERIOD_KINDS, Field, Invariant, Role, Scope, Validity, _names, _text, language_map

__all__ = ["Extension", "Relationship", "IntentContext", "IntentInvoker", "intent_context",
           "prepare_semantic_class", "apply_semantic_class", "bind_intent", "data_class", "data_classes",
           "is_data_class", "catalog_data_classes"]

#: Class-body names that configure a declaration and are not elements.
_CONFIG = frozenset({"__type_name__", "__type_aliases__", "__registry_module__"})
_EXTENSION_CONFIG = frozenset({"__extends__", "__parents__", "__registry_module__"})
#: The session operations an IntentRecord names beside the intents (spec section 9).
PRIMITIVES = RESERVED_INTENT_NAMES


class Relationship(DBObject):
    """The base class of a relationship with data (Chen; spec section 6): ``class OrderLine(Relationship)``.
    Its instances are atoms with their own fields; its :class:`~proto_db.semantic.descriptors.Role`
    descriptors are its roles.  It has no type name of its own."""


# -- checking a contribution ------------------------------------------------------------------------

def _check_semantic(where: str, semantic: Mapping) -> dict:
    """The semantic dunders ``semantic``, checked and normalized: text, language maps (R267), lists of
    names, and a list of :class:`~proto_db.semantic.descriptors.Invariant`."""
    out = {}
    for name, value in semantic.items():
        here = f"{where}: {name}"
        if name in ("__meaning__", "__certification__"):
            out[name] = _text(here, value)
        elif name in ("__label__", "__help__"):
            out[name] = language_map(here, value)
        elif name in ("__synonyms__", "__key__"):
            out[name] = tuple(_names(here, value))
        elif name in ("__abstract__", "__complete__", "__identified__"):
            if type(value) is not bool:
                raise ProtoValidationError(f"{here}: a bool, not {value!r}")
            out[name] = value
        elif name == "__scope__":
            if not isinstance(value, Scope):
                raise ProtoValidationError(f"{here}: a Scope(company=..., owner=...), Scope(through=...) or "
                                           f"Scope(shared=True), not {value!r}")
            out[name] = value.item()
        elif name == "__validity__":
            if not isinstance(value, Validity):
                raise ProtoValidationError(f"{here}: a Validity(start=..., end=..., kind=...), not {value!r}")
            out[name] = value.item()
        elif name == "__disjoint_with__":
            names = tuple(_names(here, value))
            for type_name in names:
                if not TYPE_NAME_PATTERN.match(type_name):
                    raise ProtoValidationError(f"{here}: {type_name!r} is not a type name")
            out[name] = names
        elif name == "__constraints__":
            if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
                raise ProtoValidationError(f"{here}: a list of Invariant, not {value!r}")
            for item in value:
                if not isinstance(item, Invariant):
                    raise ProtoValidationError(f"{here}: a list of Invariant, not one holding {item!r}")
            names = [item.name for item in value]
            if len(set(names)) != len(names):
                raise ProtoValidationError(f"{here}: two constraints are named alike ({names})")
            out[name] = tuple(value)
        else:                               # the semantic layer's own entries (kind, supertypes)
            out[name] = value
    return out


def _period_fields(where: str, semantic: Mapping, definitions: dict) -> None:
    """Give ``definitions`` the two stored fields of the period ``semantic`` declares (``__validity__``, checked by
    :func:`_check_semantic`), unless it declares them, each a ``Field`` of the period's kind (D109)."""
    period = semantic.get("__validity__")
    if period is None:
        return
    value_type = period["kind"]             # the catalog's value type of a date or a datetime field is its kind
    created = Validity(period["start"], period["end"], period["kind"]).fields()
    for name in (period["start"], period["end"]):
        found = definitions.get(name)
        if found is None:
            here = _registry._check_definition_name(where, name, _registry._api_names())
            definitions[name] = _registry._definition(here, created[name])
            continue
        kind, value = found
        if kind != _registry.DESCRIPTOR or not isinstance(value, Field) or value.value_type != value_type:
            raise ProtoValidationError(
                f"{where}: __validity__ names {name!r} as a bound of its period, a field of kind {value_type!r} "
                f"(a {PERIOD_KINDS[value_type].__name__}), and the class declares {name!r} otherwise ({value!r}); "
                f"declare it as Field({PERIOD_KINDS[value_type].__module__}.{PERIOD_KINDS[value_type].__name__}), or "
                f"leave it out and Validity declares it")


def _check_elements(where: str, definitions: Mapping) -> bool:
    """Check that each descriptor and intent of ``definitions`` is named by its definition name; return
    whether a participant role is among them.  It changes nothing: :func:`_name_intents` records the
    intents' names once the declaration is accepted."""
    participant = False
    seen: dict = {}                         # intent function -> the first name it is declared under
    for name, (kind, value) in definitions.items():
        if kind == _registry.DESCRIPTOR:
            if value.name != name:
                raise ProtoValidationError(f"{where}: the descriptor {value!r} is declared as {name!r}; one "
                                           f"descriptor object declares one attribute")
            participant = participant or isinstance(value, Role)
        elif kind == _registry.METHOD and _registry._is_intent(value):
            if name in PRIMITIVES:
                raise ProtoValidationError(f"{where}: an intent may not be named {name!r}: the intent log records the "
                                           f"session operation of that name, and the two would read alike")
            spec = value.__proto_intent__
            named = getattr(spec, "name", None)
            if named is None:
                named = seen.setdefault(id(spec), name)     # an intent's name is its identity in the log
            if named != name:
                raise ProtoValidationError(f"{where}: the intent function {value.__qualname__!r} is declared as "
                                           f"{named!r} and as {name!r}")
    return participant


def _name_intents(definitions: Mapping) -> None:
    """Record on each intent of the accepted declaration ``definitions`` its definition name."""
    for name, (kind, value) in definitions.items():
        if kind == _registry.METHOD and _registry._is_intent(value):
            value.__proto_intent__.name = name


def _check_decorated(where: str, registry_name: str, definitions: Mapping, semantic: Mapping) -> dict:
    """The decorator spelling's semantic declarations, checked (``ModuleHandle._definitions``, preflight
    F34): the normalized semantic dunders, with ``kind`` ``relationship`` when a participant role is
    declared."""
    out = _check_semantic(where, semantic)
    _period_fields(where, out, definitions)
    if _check_elements(where, definitions):
        out["kind"] = "relationship"
    return out


def _accepted(definitions: Mapping) -> None:
    """The decorator spelling's declaration was accepted (``ModuleHandle.extends``)."""
    _name_intents(definitions)


# -- semantic classes --------------------------------------------------------------------------------

def _registry_module(cls, where: str) -> "_registry.ModuleHandle":
    """The registry module declared by ``cls``'s Python module, chosen by ``__registry_module__`` when
    the class states one."""
    source = cls.__module__
    with _registry._LOCK:
        handles = [h for h in _registry._DECLARATIONS.values() if h.source == source and not h._superseded]
    wanted = cls.__dict__.get("__registry_module__")
    if wanted is not None:
        found = next((h for h in handles if h.name == wanted), None)
        if found is None:
            raise ProtoValidationError(
                f"{where}: __registry_module__ is {wanted!r}, but the Python module {source!r} declares no registry "
                f"module of that name (declared: {sorted(h.name for h in handles)})")
        return found
    if not handles:
        raise ProtoValidationError(
            f"{where}: the Python module {source!r} declares no registry module; call "
            f"proto_db.registry.module(...) before the class")
    if len(handles) > 1:
        raise ProtoValidationError(
            f"{where}: the Python module {source!r} declares the registry modules "
            f"{sorted(h.name for h in handles)}; state __registry_module__ = <name>")
    return handles[0]


def _is_element(value) -> bool:
    return getattr(type(value), "__proto_descriptor__", False) or (
        type(value) is types.FunctionType and _registry._is_intent(value))


def prepare_semantic_class(cls) -> tuple:
    """Check the new ``DBObject`` subclass ``cls`` as a semantic class (see the module docstring) and
    return the plan :func:`apply_semantic_class` carries out.  Called by ``DBObject`` before the class's
    type name is registered; it changes nothing, so a refusal leaves nothing behind."""
    where = f"Semantic class {cls.__qualname__} (Python module {cls.__module__!r})"
    if not cls._type_name_declared:
        raise ProtoValidationError(
            f"{where}: a semantic class declares its __type_name__ (such as 'acme.sales.Order'); a legacy name is "
            f"never given to one")
    type_name = cls.__dict__["__type_name__"]
    handle = _registry_module(cls, where)
    definitions, semantic, moved = {}, {}, []
    for name, value in cls.__dict__.items():
        if name in SEMANTIC_DUNDERS:
            semantic[name] = value
            moved.append(name)
        elif _is_element(value):
            here = _registry._check_definition_name(f"{where}, extension of {type_name!r}", name,
                                                    _registry._api_names())
            definitions[name] = _registry._definition(here, value)
            moved.append(name)
    semantic = _check_semantic(where, semantic)
    _period_fields(where, semantic, definitions)
    participant = _check_elements(where, definitions)
    relationship = issubclass(cls, Relationship)
    if participant and not relationship:
        raise ProtoValidationError(
            f"{where}: a Role is a role of a relationship; declare the class as a Relationship, or use Relation")
    if "__identified__" in semantic and not relationship:
        raise ProtoValidationError(
            f"{where}: __identified__ gives the atoms of a relationship a cell of their own, and an entity has one "
            f"already; declare the class as a Relationship, or remove __identified__")
    if "__validity__" in semantic and relationship and semantic.get("__identified__") is not True \
            and not any(issubclass(base, Relationship) and base is not Relationship for base in cls.__bases__):
        raise ProtoValidationError(
            f"{where}: __validity__ gives the records of the type a period, and an atom of a relationship without "
            f"identity never changes, so its period could never end; declare __identified__ = True, so that each atom "
            f"lives in a cell of its own, or remove __validity__")
    semantic["kind"] = "relationship" if relationship else "entity"
    supertypes = tuple(base.__dict__["__type_name__"] for base in cls.__bases__
                       if getattr(base, "_implicit_parent", None) is not None)
    if supertypes:
        semantic["supertypes"] = supertypes
    handle._check_extension(type_name, definitions, supertypes, source=cls.__module__)
    return handle, type_name, definitions, semantic, supertypes, tuple(moved)


def apply_semantic_class(cls, plan: tuple) -> None:
    """Carry out the checked plan of :func:`prepare_semantic_class`: declare the extension, move the
    elements out of the class, and give it its implicit parent and ``describe``."""
    handle, type_name, definitions, semantic, supertypes, moved = plan
    handle._extend_with(type_name, definitions, semantic, cls.__qualname__, supertypes, source=cls.__module__)
    _name_intents(definitions)
    for name in moved:
        delattr(cls, name)
    cls._implicit_parent = type_name
    cls.describe = classmethod(_describe)


def _describe(cls, snapshot=None) -> dict:
    """``<SemanticClass>.describe(snapshot)``: the composed entity of this class's type in the read
    snapshot ``snapshot`` (a ``Snapshot`` or a ``Transaction``; "describe as a photograph", R259), as
    neutral data: ``semantic(snapshot).describe(type_name)``, so an as-of ``Snapshot`` describes that
    version's catalog.  Without a snapshot, ``ProtoUserError``."""
    from ..transactions import Snapshot, Transaction
    if not isinstance(snapshot, (Snapshot, Transaction)):
        raise ProtoUserError(
            f"{cls.__qualname__}.describe() takes a read snapshot (a Snapshot or a Transaction): the composition of "
            f"a type is per database and per version, so there is no description without one")
    from .session import semantic
    return semantic(snapshot).describe(cls.__type_name__)


# -- Extension ---------------------------------------------------------------------------------------

class Extension:
    """The base class of a module's extension of a type (spec section 4), the equivalent of
    ``@module.extends(...)``: ``class OrderDelivery(Extension): __extends__ = "acme.sales.Order"``.
    The class is a container: it is never instantiated, and its Python MRO is not used."""

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        _extension_class(cls)

    def __init__(self, *args, **kwargs):
        raise ProtoUserError(f"{type(self).__qualname__} declares an extension; it is never instantiated")


def _extension_class(cls) -> None:
    where = f"Extension {cls.__qualname__} (Python module {cls.__module__!r})"
    if cls.__bases__ != (Extension,):
        raise ProtoValidationError(f"{where}: an Extension subclass has Extension as its only base")
    extends = cls.__dict__.get("__extends__")
    if not isinstance(extends, str) or not extends:
        raise ProtoValidationError(f"{where}: __extends__ names the extended type (a non-empty str), not {extends!r}")
    parents = cls.__dict__.get("__parents__", ())
    handle = _registry_module(cls, where)
    where = f"Module {handle.name!r}, extension of {extends!r}"
    api = _registry._api_names()
    definitions, semantic = {}, {}
    for name, value in cls.__dict__.items():
        if name in _registry._CLASS_MACHINERY or name in _EXTENSION_CONFIG:
            continue
        if name in SEMANTIC_DUNDERS:
            semantic[name] = value
            continue
        here = _registry._check_definition_name(where, name, api)
        definitions[name] = _registry._definition(here, value)
    semantic = _check_decorated(where, extends, definitions, semantic)
    handle._extend_with(extends, definitions, semantic, cls.__qualname__, parents, source=cls.__module__)
    _name_intents(definitions)


# -- intents -----------------------------------------------------------------------------------------

#: The context of the intent running in this context (thread, asyncio task), or ``None``.
_RUNNING: contextvars.ContextVar = contextvars.ContextVar("proto_db_intent_context", default=None)


class IntentContext:
    """What :func:`intent_context` returns while an intent runs (R278): ``target`` (the handle of the
    entity the intent was invoked on) and the operations ``create``, ``get``, ``update``, ``link``,
    ``unlink``, ``relate`` and ``unrelate``.  This base class defines the protocol, and every operation here raises
    ``NotImplementedError``; the semantic session implements it
    (:class:`proto_db.semantic.entities.SessionContext`)."""

    def __init__(self, target):
        self.target = target

    def create(self, type_name: str, **fields):
        raise NotImplementedError

    def get(self, handle):
        raise NotImplementedError

    def update(self, handle, **changes):
        raise NotImplementedError

    def link(self, source, role: str, target):
        raise NotImplementedError

    def unlink(self, source, role: str, target):
        raise NotImplementedError

    def relate(self, type_name: str, **roles_and_fields):
        raise NotImplementedError

    def unrelate(self, atom, /, **roles_and_fields):
        raise NotImplementedError


def intent_context() -> IntentContext:
    """The context of the running intent (R278); outside a running intent, ``ProtoUserError``."""
    found = _RUNNING.get()
    if found is None:
        raise ProtoUserError("intent_context() is valid only while an intent runs: invoke the intent on a version "
                             "obtained from a SemanticSession")
    return found


class IntentInvoker:
    """An intent bound to its receiver, as resolution returns it (``order.add_line``): calling it binds
    the arguments to the intent's signature and invokes it through :func:`_invoke`.  Inside a running
    intent it runs the implementation directly, as part of that intent."""

    __slots__ = ("_function", "_receiver")

    def __init__(self, function, receiver):
        self._function = function
        self._receiver = receiver

    @property
    def name(self) -> str:
        """The intent's name (its definition name)."""
        return self._function.__proto_intent__.name

    def __call__(self, *args, **kwargs):
        check_not_holding_root(f"The intent {self.name!r}")
        arguments = _arguments(self._function, self._receiver, args, kwargs)
        if _RUNNING.get() is not None:
            return self._function(self._receiver, **arguments)
        return _invoke(self._receiver, self.name, arguments, None)

    def __repr__(self) -> str:
        return f"<intent {self.name!r} of {self._receiver!r}>"


def bind_intent(function, receiver) -> IntentInvoker:
    """The intent ``function`` bound to ``receiver`` (what resolution returns for an intent)."""
    return IntentInvoker(function, receiver)


def _arguments(function, receiver, args, kwargs) -> dict:
    """The arguments of a call of the intent ``function``, by parameter name, defaults applied."""
    spec = function.__proto_intent__
    try:
        bound = spec.signature.bind(receiver, *args, **kwargs)
    except TypeError as e:
        raise ProtoValidationError(f"Intent {spec.name!r}: {e}") from e
    bound.apply_defaults()
    arguments = dict(bound.arguments)
    arguments.pop(next(iter(spec.signature.parameters)))
    return arguments


def _invoke(version, name: str, arguments: Mapping, context):
    """Invoke the intent ``name`` on ``version`` with ``arguments`` (by parameter name) under
    ``context`` (an :class:`IntentContext`): the one entry point of every intent call (preflight F21).

    The implementation is found by D62 resolution (so ``_super()`` works inside it) and runs with
    :func:`intent_context` bound to ``context``.  A result that is a new version of the receiver (a
    ``DBObject`` of its class, ``self.with_(...)``) updates the target: its changed attributes go to
    ``context.update(context.target, ...)``.  Returns the implementation's result.  Without a context
    (a version no ``SemanticSession`` gave), ``ProtoUserError``."""
    where = f"The intent {name!r} of {type(version).__type_name__!r}"
    check_not_holding_root(where)
    if context is None:
        raise ProtoUserError(f"{where} is invoked on a version obtained from a SemanticSession; "
                             f"this version was not")
    if not isinstance(context, IntentContext):
        raise ProtoUserError(f"{where}: the context is an IntentContext, not {type(context).__name__}")
    found = resolution.resolve(version, name)[0]
    if not isinstance(found, IntentInvoker):
        raise ProtoValidationError(f"{where}: {type(version).__type_name__!r} has no intent named {name!r}")
    function = found._function
    arguments = _arguments(function, version, (), dict(arguments))
    token = _RUNNING.set(context)
    try:
        result = function(version, **arguments)
    finally:
        _RUNNING.reset(token)
    if isinstance(result, DBObject) and type(result) is type(version) and result is not version:
        changes = {key: value for key, value in result._own.items()
                   if not version.has_defined_attr(key) or not values_equal(version._own_probe(key), value)}
        if changes:
            context.update(context.target, **changes)
    return result


# -- record classes of data types (D110) -------------------------------------------------------------------------

#: Serializes the building of data classes (a recursive lock: a type's supertypes are built first).
_DATA_LOCK = threading.RLock()


def is_data_class(cls) -> bool:
    """Whether ``cls`` is a record class built from the catalog for a data type (:func:`data_class`), not code's."""
    return isinstance(cls, type) and bool(cls.__dict__.get("_data_type_class"))


def _registered(type_name: str):
    from ..core.atom import Atom
    from ..errors import ProtoCorruptionError
    try:
        return Atom._class_for(type_name)
    except ProtoCorruptionError:
        return None


def data_class(type_name: str, model: Mapping):
    """The record class of the data type ``type_name`` of the composed catalog ``model`` (see "Record classes of
    data types" in the module docstring), built and registered when this process has none of its shape; ``None``
    when it cannot be built here: a supertype's class is missing (its code is not imported yet), or the name is a
    class's the code registers for another type.  A class the code registers for the type itself is returned as it
    is (code that states the type wins in the process; the catalog checks that it agrees)."""
    from ..core.dbobject import DBObject
    from .statements import is_data_type
    entities = model["entities"]
    with _DATA_LOCK:
        current = _registered(type_name)
        if current is not None and not is_data_class(current):
            return current if getattr(current, "_implicit_parent", None) == type_name else None
        supertypes = tuple(entities[type_name].get("supertypes", ()))
        bases = []
        for supertype in supertypes:
            entity = entities.get(supertype)
            base = data_class(supertype, model) if entity is not None and is_data_type(entity) \
                else _registered(supertype)
            if base is None or getattr(base, "_implicit_parent", None) != supertype:
                return None
            bases.append(base)
        bases = tuple(bases) or (DBObject,)
        if current is not None and current.__bases__ == bases and current._implicit_parents == (type_name, *supertypes):
            return current
        namespace = {"__type_name__": type_name, "_data_type_class": True, "__module__": __name__,
                     "__qualname__": type_name.rpartition(".")[2],
                     "__doc__": f"The record class of the data type {type_name!r}, built from the catalog."}
        try:
            cls = type(namespace["__qualname__"], bases, namespace)
        except TypeError:           # no consistent Python MRO of the supertypes' classes: resolve by the catalog
            cls = type(namespace["__qualname__"], (DBObject,), namespace)
        cls._implicit_parent = type_name
        cls._implicit_parents = (type_name, *supertypes)
        cls.describe = classmethod(_describe)
        return cls


def data_classes(model: Mapping) -> None:
    """Build the record class of every data type of the composed catalog ``model`` that this process lacks
    (:func:`data_class`).  A type whose class cannot be built here is left for a later call."""
    from .statements import is_data_type
    for type_name, entity in model["entities"].items():
        if is_data_type(entity):
            data_class(type_name, model)


#: The stored catalogs whose data classes are built (:func:`catalog_data_classes`), by the identity of the decoded
#: catalog record, which the entry holds (so the identity is not reused while it is held): decoded records are
#: shared across the transactions of a space (D53), and a pointer alone names a record of one storage only.
#: Bounded; the oldest goes first.
_BUILT: OrderedDict = OrderedDict()
_BUILT_SIZE = 64


def catalog_data_classes(objects) -> bool:
    """Build the record classes of the data types of the stored ``__semanticCatalog`` of the roots dictionary
    ``objects`` (a version's roots), once per stored catalog: what a transaction or a snapshot does when it starts, so
    that a record of a data type decodes as its class even when it is read before any semantic session (D110).  A
    catalog without data types (one with no ``code_entities``) is not decoded.  Best effort: a stored catalog that
    cannot be read here is left to the semantic session, which reads it and reports what is wrong.  Return whether
    every data type's class is built (``False`` while a supertype's code is not imported yet: a later call retries)."""
    from ..catalog.atoms import semantic_catalog_root
    from ..catalog.model import from_atoms
    catalog = semantic_catalog_root(objects)
    if catalog is None:
        return True
    with _DATA_LOCK:
        if _BUILT.get(id(catalog)) is catalog:
            return True
    complete = True
    if "code_entities" in catalog._state():
        model = from_atoms(catalog)
        data_classes(model)
        from .statements import is_data_type
        complete = all(_registered(name) is not None for name, entity in model["entities"].items()
                       if is_data_type(entity))
    if complete:
        with _DATA_LOCK:
            _BUILT[id(catalog)] = catalog
            while len(_BUILT) > _BUILT_SIZE:
                _BUILT.popitem(last=False)
    return complete
