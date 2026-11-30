"""The registry modules ``acme_unknown`` (depends on ``acme_sales``) and ``acme_unknown_rules`` (depends on
``acme_unknown``), for the tests of the opt-in ``UNKNOWN`` and ``NO_VALUE`` value kinds (spec section 12; Task 14;
D83):

- ``acme_unknown``: ``acme.sales.Customer`` gains two fields that declare ``unknown_allowed=True``, ``tax_id`` (a
  text) and ``score`` (an int), and the secret ``rating`` (an int) that declares it too;
- ``acme_unknown_rules``: two warned rules on ``score``, one that reads it plainly and one that admits an unknown
  score explicitly with ``is_unknown``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Invariant

module("acme_unknown", depends=("acme_sales",))
module("acme_unknown_rules", depends=("acme_unknown",))


class CustomerUnknown(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_unknown"

    tax_id = Field(str, unknown_allowed=True, meaning="The tax identifier, when the customer has one")
    score = Field(int, unknown_allowed=True, meaning="The credit score, from 0 to 10")
    rating = Field(int, unknown_allowed=True, sensitivity="secret", meaning="The internal risk rating")


class CustomerUnknownRules(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_unknown_rules"
    __constraints__ = [
        Invariant("score >= 0", name="score_known_positive", meaning="A score is known and not negative",
                  enforced=False, level="warned"),
        Invariant(["or", ["is_unknown", ["attr", "score"]], [">=", ["attr", "score"], ["const", 0]]],
                  name="score_positive_or_unknown", meaning="A score is unknown or not negative",
                  enforced=False, level="warned"),
    ]
