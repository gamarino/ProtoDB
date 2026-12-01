"""Shared helpers of the statement tests (phase 3 of the evolving semantic model; spec section 4).

``ann`` is the attribution of a person acting for herself, which the default acceptance policy accepts;
``MEANING`` a definition of ``acme.sales.Customer`` that differs from the demo's; :func:`accepted` proposes a
statement and accepts it in a second commit; :func:`spy_on_evaluation` records, for each evaluation of an
operational rule, whether the space root was held (phase 4, Task 12); :func:`zero_priced` stores products that break
``acme.catalog.Product.positive_price`` (Task 13); :func:`renamed` declares and accepts a ``rename`` migration
(Task 15); :func:`accepted_extension` proposes a data extension and accepts it (Task 18).  Later tasks add their own
helpers to this module.
"""
from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal

from proto_db.semantic import semantic
from proto_db.values import MutableObject

__all__ = ["ann", "MEANING", "accepted", "spy_on_evaluation", "zero_priced", "renamed",
           "accepted_extension"]

#: The attribution of a person acting for herself: the default acceptance policy accepts her statements.
ann = {"agent": "ann"}
#: A definition of ``acme.sales.Customer`` that differs from the one its module declares.
MEANING = "A customer: a company or a person that has placed at least one order"


def accepted(db, kind: str, subject: str, value, *, qualifiers: Mapping | None = None,
             attribution: Mapping | None = ann) -> str:
    """Propose the statement (``kind``, ``subject``, ``value``, ``qualifiers``) in one commit and accept it in a
    second, both attributed with ``attribution``; return the id of the accepting statement."""
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value, qualifiers=qualifiers),
                      attribution=attribution)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=attribution)


def spy_on_evaluation(monkeypatch) -> list:
    """Wrap :func:`proto_db.semantic.rules.evaluate_rule`, the one entry point that evaluates an operational rule,
    for the test that uses ``monkeypatch``; return the list that gains, at each evaluation, whether the evaluating
    thread held the space root (``Transaction._holding_root_lock()``; P-C requires ``False`` every time)."""
    from proto_db.semantic import rules
    from proto_db.transactions import Transaction
    seen: list = []
    original = rules.evaluate_rule

    def spied(*args, **kwargs):
        seen.append(Transaction._holding_root_lock())
        return original(*args, **kwargs)

    monkeypatch.setattr(rules, "evaluate_rule", spied)
    return seen


def zero_priced(db, n: int) -> list:
    """Create ``n`` products with a ``list_price`` of 0 in one commit (they break ``acme.catalog.Product.positive_price``)
    and return their cell names.  They belong to the first company the database holds (one is created when it holds none)."""
    def build(tr):
        s = semantic(tr)
        names = [name for name in tr.mutable_names() if name.startswith("acme.core.Company#")]
        company = MutableObject(names[0]) if names else s.create("acme.core.Company", name="ACME")
        return [s.create("acme.catalog.Product", name=f"free {i}", list_price=Decimal("0"), company=company).name
                for i in range(n)]
    return db.run(build)


def renamed(db, subject: str, new_name: str, *, attribution: Mapping | None = ann) -> str:
    """Declare the migration that renames the element ``subject`` (``Type.name``) to ``new_name`` in one commit and
    accept it in a second, both attributed with ``attribution``; return the id of the accepted statement (spec
    section 7; Task 15)."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("rename", subject, to={"name": new_name}),
                      attribution=attribution)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=attribution)


def accepted_extension(db, type_name: str, *, elements, attribution: Mapping | None = ann) -> str:
    """Propose the data extension of ``type_name`` declaring ``elements`` (items of the neutral model, module
    ``data``) in one commit and accept it in a second, both attributed with ``attribution``; return the id of the
    accepting statement (spec section 10.1; Task 18)."""
    proposal = db.run(lambda tr: semantic(tr).extend(type_name, elements=elements), attribution=attribution)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=attribution)


def installed_composition(registry) -> dict:
    """The catalog an install of ``registry``'s modules into an empty database stores: the code's composition
    (:func:`~proto_db.semantic.compose.compose`) of the Module items as an install of this revision marks them
    (:func:`~proto_db.semantic.compose.mark_enforcing`: keys, relationship invariants and value types enforced)."""
    from proto_db.semantic.compose import check_enforceable, compose_modules, mark_enforcing, module_contributions
    items = {name: module_contributions(registry, name) for name in registry.key}
    relationships = frozenset(extension["extends"] for item in items.values() for extension in item.get("extensions", ())
                              if extension.get("entity", {}).get("kind") == "relationship")
    model = compose_modules({name: mark_enforcing(item, relationships) for name, item in items.items()})
    check_enforceable(model["entities"])
    return model


def installed_by_an_earlier_writer(db, module: str) -> None:
    """Install ``module`` as a writer of a revision before the install markers did: its Module item without
    ``keys_enforced``, ``invariants_enforced`` or ``value_types_enforced``, so the relationship keys, relationship
    invariants and value types it states are described only (Tasks 21, 22c, 22e)."""
    from unittest import mock
    from proto_db.semantic import store
    with mock.patch.object(store, "mark_enforcing", lambda item, *args, **kwargs: item):
        db.run(lambda tr: tr.install_module(module))


def written_by_an_earlier_writer(db, body, **kwargs):
    """Run ``body`` (a function of a transaction) as a writer of a revision before value types were enforced or
    widened (Task 22e): every semantic write stores its value as given."""
    from unittest import mock
    from proto_db.semantic import entities
    with mock.patch.object(entities, "check_value_type", lambda model, type_name, element, value, *args: value):
        return db.run(body, **kwargs)


def accepted_by_an_earlier_writer(db, type_name: str, *, elements, attribution: Mapping | None = ann) -> str:
    """:func:`accepted_extension` as a writer of a revision before value types were enforced: the accepted data
    extension carries no ``value_types_enforced``, so the value types it states are described only (Task 22e)."""
    from unittest import mock
    from proto_db.semantic import session
    with mock.patch.object(session._statements, "mark_data_extension", lambda value: value):
        return accepted_extension(db, type_name, elements=elements, attribution=attribution)
