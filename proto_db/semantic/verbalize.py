"""Verbalization of relations and rules (spec section 8.4; Task 11; D81).

Each role of an entity type, with its cardinality, and each rule (constraint) is rendered as a sentence from fixed
templates, per language: ``Each Order has exactly one customer: a Customer.`` and ``Rule invariant_9d9f212a
(structural): A customer cannot have open orders above its credit limit.``  The verbalization is **derived on every
call from the model it is given and never stored**, so it cannot disagree with the catalog: a label a statement
adds, or a cardinality a module changes, shows in the next sentence.

The sentences come in element order: the roles in the order of the type's attributes, then of its roles, then the
rules.  A type is named by its label (``und``, else ``en``) when it has one, else by the last component of its name.

The level of a rule is looked up in one place, :func:`_level`, so that the rule levels of spec section 6 (Task 12)
change that function only.
"""
from __future__ import annotations

from collections.abc import Mapping

from ..errors import ProtoValidationError
from .compose import describe as _describe

__all__ = ["TEMPLATES", "verbalize"]

#: The templates of each language: the sentence of a role (``{article}`` is the language's indefinite article for
#: the target) and of a rule, the quantity of each role cardinality, the indefinite articles (before a consonant, before
#: a vowel) and the text of a rule that states no meaning.
TEMPLATES: dict = {
    "en": {
        "role": "Each {owner} has {quantity} {role}: {article} {target}.",
        "rule": "Rule {name} ({level}): {meaning}.",
        "quantity": {"one": "exactly one", "0..1": "at most one", "many": "any number of", "1..*": "at least one"},
        "articles": ("a", "an"),
        # The article follows the letter, except where English is regular: "an" before A, E, I, O (not U: User,
        # Unit), and "a" before Eu and One, whose vowel letter sounds as a consonant.
        "vowels": "AEIOaeio",
        "consonant_sounds": ("Eu", "eu", "One", "one"),
        "no_meaning": "no meaning is declared",
    },
}


def _templates(language: str) -> Mapping:
    found = TEMPLATES.get(language)
    if found is None:
        raise ProtoValidationError(f"There are no verbalization templates for the language {language!r}; "
                                   f"they exist for {sorted(TEMPLATES)}")
    return found


def _level(constraint: Mapping) -> str:
    """The level of a rule.  Today a rule is ``structural`` when it is enforced, else ``described``; Task 12 reads
    the rule's effective level here (spec section 6)."""
    enforced = constraint.get("enforced", True) is not False and "not_enforced" not in constraint
    return "structural" if enforced else "described"


def _name(model: Mapping, type_name: str) -> str:
    """The label of the type (``und``, else ``en``), else the last component of its name."""
    label = (model["entities"].get(type_name) or {}).get("label") or {}
    return label.get("und") or label.get("en") or type_name.rpartition(".")[2]


def verbalize(model: Mapping, type_name: str, *, language: str = "en") -> list:
    """The sentences that say, in ``language``, what the roles and rules of ``type_name`` in the catalog ``model``
    state, in element order.  ``ProtoValidationError`` for a language without templates, a type the model does not
    describe or a role of a cardinality the language has no quantity for."""
    templates = _templates(language)
    entity = _describe(model, type_name)
    owner = _name(model, type_name)
    sentences = []
    for role in [*(a for a in entity.get("attributes", ()) if "target" in a), *entity.get("roles", ())]:
        quantity = templates["quantity"].get(role["cardinality"])
        if quantity is None:
            raise ProtoValidationError(f"The role {role['name']!r} of {type_name} has a cardinality "
                                       f"({role['cardinality']!r}) that {language!r} has no quantity for")
        target = _name(model, role["target"])
        an = bool(target) and target[0] in templates["vowels"] and not target.startswith(templates["consonant_sounds"])
        article = templates["articles"][an]
        sentences.append(templates["role"].format(owner=owner, quantity=quantity, role=role["name"],
                                                  article=article, target=target))
    for constraint in entity.get("constraints", ()):
        sentences.append(templates["rule"].format(name=constraint["name"], level=_level(constraint),
                                                  meaning=constraint.get("meaning") or templates["no_meaning"]))
    return sentences
