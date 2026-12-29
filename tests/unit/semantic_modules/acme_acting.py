"""The registry module ``acme_acting`` (depends on ``acme_scoped``), for the tests of intents applied as a principal
(agent-ready work, step 2, W4; decisions D138 to D141).  It adds to ``acme.sales.Order``:

- ``touches`` (an int, default 0) and ``bump()``, ``agent="allowed"``: adds one to ``touches`` while the order is open,
  so two applications show as 2 (the idempotency tests count them);
- ``cancel(reason)``, ``agent="propose"``: an agent requests it and a person decides, while the order is open;
- ``reassign(customer)``, ``agent="allowed"``: names an entity in its arguments (the argument scope tests).  It runs in
  its caller's slice (D149) and unlinks the current customer through the order's stored reference, which names it
  without reading it, so it also moves an order whose customer is in a slice the caller does not read.

- ``look()``, ``agent="never"`` stated: composed as an intent that states no mode.

``confirm`` and ``add_line`` (declared by ``acme_sales``) state no mode: ``never``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, intent, intent_context

module("acme_acting", depends=("acme_scoped",))


class ActingOrder(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_acting"
    touches = Field(int, default=0, meaning="How many times bump was applied")
    cancel_reason = Field(str, meaning="Why the order was cancelled")

    @intent(meaning="Count one more touch of the order", agent="allowed", requires="state == 'open'")
    def bump(self):
        return self.with_(touches=(self.touches or 0) + 1)

    @intent(meaning="Cancel the order", agent="propose", requires="state == 'open'", parameters={"reason": "str"})
    def cancel(self, reason):
        return self.with_(state="cancelled", cancel_reason=reason)

    @intent(meaning="Move the order to another customer", agent="allowed",
            parameters={"customer": "acme.sales.Customer"})
    def reassign(self, customer):
        context = intent_context()
        current = self.customer         # the stored reference: the customer may be one the caller does not read
        if current is not None:
            context.unlink(self, "customer", current)
        context.link(self, "customer", customer)
        return context.get(self)

    @intent(meaning="Look at the order", agent="never")
    def look(self):
        return None
