"""Verbalization of relations and rules (spec section 8.4; Task 11; D81).

Each role of an entity type, with its cardinality, and each rule (constraint) is rendered as a sentence from fixed
templates, per language: ``Each Order has exactly one customer: a Customer.``, ``Each Delivery has from 1 to 20
packages: a Package.`` (a bound, D84) and ``Rule invariant_9d9f212a
(structural): A customer cannot have open orders above its credit limit.``  The verbalization is **derived on every
call from the model it is given and never stored**, so it cannot disagree with the catalog: a label a statement
adds, or a cardinality a module changes, shows in the next sentence.

A field with a lifecycle (``transitions``, Task 21) gets a sentence too: ``Each Sales order's state changes from A to H,
X or C, and from H to A or X; X and C are final.``

The sentences come in element order: the roles in the order of the type's attributes, then of its roles, then the
lifecycles in the order of the attributes, then the rules.  A type is named by its label (``und``, else ``en``) when
it has one, else by the last component of its name.

The level of a rule is :func:`proto_db.semantic.rules.effective_level` (spec section 6, D77): ``structural`` for an
enforced rule, else its level (``described``, ``warned`` or ``audited``), as a ``rule_level`` statement in force may
have set it.
"""
from __future__ import annotations

from collections.abc import Mapping

from ..catalog.model import cardinality_bounds
from ..errors import ProtoValidationError
from .compose import describe as _describe
from .rules import effective_level

__all__ = ["TEMPLATES", "verbalize"]

#: The templates of each language: the sentence of a role (``{article}`` is the language's indefinite article for
#: the target) and of a rule, the quantity of each role cardinality, the indefinite articles (before a consonant, before
#: a vowel) and the text of a rule that states no meaning.
TEMPLATES: dict = {
    "en": {
        "role": "Each {owner} has {quantity} {role}: {article} {target}.",
        "rule": "Rule {name} ({level}): {meaning}.",
        "quantity": {"one": "exactly one", "0..1": "at most one", "many": "any number of", "1..*": "one or more"},
        # A bound (D84): ``n..m`` and ``n..*``.  A quantity that may be more than one reads with the plural name of a
        # collection end ("one or more lines", never "at least one lines").
        "bounded": "from {lower} to {upper}",
        "open": "at least {lower}",
        "articles": ("a", "an"),
        # The article follows the letter, except where English is regular: "an" before A, E, I, O (not U: User,
        # Unit), and "a" before Eu and One, whose vowel letter sounds as a consonant.
        "vowels": "AEIOaeio",
        "consonant_sounds": ("Eu", "eu", "One", "one"),
        "no_meaning": "no meaning is declared",
        # A lifecycle (Task 21): its steps in the order of the field's values, each state with the states it moves to,
        # then the final states (declared values that move nowhere).
        "lifecycle": "Each {owner}'s {field} changes from {steps}{finals}.",
        "step": "{state} to {targets}",
        "steps_join": ", and from ",
        "final_one": "; {states} is final",
        "final_many": "; {states} are final",
        "or": "or",
        "and": "and",
    },
}


def _templates(language: str) -> Mapping:
    found = TEMPLATES.get(language)
    if found is None:
        raise ProtoValidationError(f"There are no verbalization templates for the language {language!r}; "
                                   f"they exist for {sorted(TEMPLATES)}")
    return found


def _name(model: Mapping, type_name: str) -> str:
    """The label of the type (``und``, else ``en``), else the last component of its name."""
    label = (model["entities"].get(type_name) or {}).get("label") or {}
    return label.get("und") or label.get("en") or type_name.rpartition(".")[2]


def _quantity(templates: Mapping, cardinality: str):
    """The quantity of ``cardinality`` in ``templates``: one of the four of format 6, or a bound (D84)."""
    found = templates["quantity"].get(cardinality)
    if found is not None:
        return found
    bounds = cardinality_bounds(cardinality)
    if bounds is None or "bounded" not in templates:
        return None
    lower, upper = bounds
    return templates["open"].format(lower=lower) if upper is None else \
        templates["bounded"].format(lower=lower, upper=upper)


def _listed(items: list, word: str) -> str:
    """``items`` joined as a list in prose: ``A``, ``A or B``, ``A, B or C`` (``word`` the last connective)."""
    return items[0] if len(items) == 1 else f"{', '.join(items[:-1])} {word} {items[-1]}"


def _lifecycle(templates: Mapping, owner: str, field: Mapping) -> str:
    """The sentence of the lifecycle of ``field`` (an attribute with ``transitions``) of the type named ``owner``."""
    transitions = field["transitions"]
    values = list(field.get("values", ()))
    steps = templates["steps_join"].join(
        templates["step"].format(state=state, targets=_listed(list(transitions[state]), templates["or"]))
        for state in values if state in transitions)
    finals = [state for state in values if state not in transitions]
    final = "" if not finals else templates["final_one" if len(finals) == 1 else "final_many"].format(
        states=_listed(finals, templates["and"]))
    return templates["lifecycle"].format(owner=owner, field=field["name"], steps=steps, finals=final)


def verbalize(model: Mapping, type_name: str, *, language: str = "en") -> list:
    """The sentences that say, in ``language``, what the roles and rules of ``type_name`` in the catalog ``model``
    state, in element order.  ``ProtoValidationError`` for a language without templates, a type the model does not
    describe or a role of a cardinality the language has no quantity for."""
    templates = _templates(language)
    entity = _describe(model, type_name)
    owner = _name(model, type_name)
    sentences = []
    for role in [*(a for a in entity.get("attributes", ()) if "target" in a), *entity.get("roles", ())]:
        quantity = _quantity(templates, role["cardinality"])
        if quantity is None:
            raise ProtoValidationError(f"The role {role['name']!r} of {type_name} has a cardinality "
                                       f"({role['cardinality']!r}) that {language!r} has no quantity for")
        target = _name(model, role["target"])
        an = bool(target) and target[0] in templates["vowels"] and not target.startswith(templates["consonant_sounds"])
        article = templates["articles"][an]
        sentences.append(templates["role"].format(owner=owner, quantity=quantity, role=role["name"],
                                                  article=article, target=target))
    for field in entity.get("attributes", ()):
        if field.get("transitions"):
            sentences.append(_lifecycle(templates, owner, field))
    for constraint in entity.get("constraints", ()):
        sentences.append(templates["rule"].format(name=constraint["name"], level=effective_level(constraint),
                                                  meaning=constraint.get("meaning") or templates["no_meaning"]))
    return sentences
