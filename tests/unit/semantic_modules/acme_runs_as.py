"""The registry module ``acme_runs_as`` (depends on ``acme_acting``), for the tests of whose rights an intent runs with
(agent-ready work, step 2, M7b; ``runs_as``, D149).  It adds to ``acme.sales.Order`` a text ``memo`` and intents that read
beyond their target and copy what they read into it, each once in the caller's slice (the default) and once with the
definer's rights:

- ``peek(cell)`` / ``peek_as_definer(cell)``: ``get`` of the order in the cell ``cell``, its number copied to ``memo``;
- ``note_customer()`` / ``note_customer_as_definer()``: the order's customer reached by navigation, its name copied;
- ``note_committed()`` / ``note_committed_as_definer()``: the customer's ``committed`` (a maintained aggregate, which a
  read in a slice computes over the slice's orders), copied;
- ``bump_through_version()``: applies ``bump`` through the version ``get`` gives, as part of this intent;
- ``note_credit()``, which ``requires`` that the order's customer has a credit limit, and
  ``note_credit_through_version()``, which applies it through the version ``get`` gives: the ``requires`` of an intent
  the body applies is a check of a write, read over every slice;
- ``ask_peek(cell)`` / ``ask_peek_as_definer(cell)``: ``peek``, declared ``propose`` (an agent requests it);

and to ``acme.sales.Customer`` a text ``memo`` and ``note_own_committed()`` / ``note_own_committed_as_definer()``, which
declare no agent mode (a person applies them): the customer's own ``committed`` read on the receiver
(``self.committed``), copied.  The first is catalogued as before format 9; the second carries ``runs_as``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, intent, intent_context
from proto_db.values import MutableObject

module("acme_runs_as", depends=("acme_acting",))


def _peek(order, cell):
    found = intent_context().get(MutableObject(cell))
    return order.with_(memo=f"order {found.number}")


def _customer(order):
    customer = intent_context().get(order).customer
    return order.with_(memo="no customer" if customer is None else customer.name)


def _committed(order):
    customer = intent_context().get(order).customer
    return order.with_(memo="no customer" if customer is None else str(customer.committed))


class RunsAsOrder(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_runs_as"
    memo = Field(str, meaning="What the last intent noted")

    @intent(meaning="Note the number of another order", agent="allowed", parameters={"cell": "str"})
    def peek(self, cell):
        return _peek(self, cell)

    @intent(meaning="Note the number of another order, with the definer's rights", agent="allowed",
            parameters={"cell": "str"}, runs_as="definer")
    def peek_as_definer(self, cell):
        return _peek(self, cell)

    @intent(meaning="Note the name of the order's customer", agent="allowed")
    def note_customer(self):
        return _customer(self)

    @intent(meaning="Note the name of the order's customer, with the definer's rights", agent="allowed",
            runs_as="definer")
    def note_customer_as_definer(self):
        return _customer(self)

    @intent(meaning="Note what the order's customer has committed", agent="allowed")
    def note_committed(self):
        return _committed(self)

    @intent(meaning="Note what the order's customer has committed, with the definer's rights", agent="allowed",
            runs_as="definer")
    def note_committed_as_definer(self):
        return _committed(self)


    @intent(meaning="Bump the order through the version the body reads", agent="allowed")
    def bump_through_version(self):
        intent_context().get(self).bump()

    @intent(meaning="Note that the order's customer has a credit limit", agent="allowed",
            requires="customer.credit_limit > 0")
    def note_credit(self):
        return self.with_(memo="credit known")

    @intent(meaning="Apply note_credit through the version the body reads", agent="allowed")
    def note_credit_through_version(self):
        intent_context().get(self).note_credit()

    @intent(meaning="Note the number of another order, asked of a person", agent="propose", parameters={"cell": "str"})
    def ask_peek(self, cell):
        return _peek(self, cell)

    @intent(meaning="Note the number of another order, asked of a person, with the definer's rights", agent="propose",
            parameters={"cell": "str"}, runs_as="definer")
    def ask_peek_as_definer(self, cell):
        return _peek(self, cell)


class RunsAsCustomer(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_runs_as"
    memo = Field(str, meaning="What the last intent noted")

    @intent(meaning="Note what the customer has committed")
    def note_own_committed(self):
        return self.with_(memo=str(self.committed))

    @intent(meaning="Note what the customer has committed, with the definer's rights", runs_as="definer")
    def note_own_committed_as_definer(self):
        return self.with_(memo=str(self.committed))
