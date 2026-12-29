"""The registry module ``erp_actions``: what an agent may do in the ERP (decisions D138 to D141).

Chapter 17 of the semantic model tutorial (``docs/tutorial/semantic-model/17-an-agent-that-acts.md``) installs it.  It
adds two intents to ``erp.Opportunity``, each declaring what an agent may do with it:

* ``reassess(probability)`` is ``agent="allowed"``: an agent whose roles open it changes a deal's chance of winning
  itself, while the deal is open;
* ``win()`` is ``agent="propose"``: an agent asks, and a person accepts or refuses, since a won deal is closed for
  good.

``move_to`` (declared by ``erp_model``) declares no mode, so it stays ``never``: only a person, or a trusted application,
moves a deal from one stage to another.  Which principal may apply which intent is data: a role lists the intents it
opens (``proto.Role``'s ``intents``).
"""
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Extension, intent

import erp_scopes  # noqa: F401  (registers the modules this one depends on)

module("erp_actions", depends=("erp_scopes",))


class OpportunityActions(Extension):
    __extends__ = "erp.Opportunity"
    __registry_module__ = "erp_actions"

    @intent(meaning="Change the deal's chance of winning while it is open", agent="allowed",
            requires="stage != 'won' and stage != 'lost'", parameters={"probability": "decimal"})
    def reassess(self, probability: Decimal):
        return self.with_(probability=probability)

    @intent(meaning="Mark the deal won: it is closed for good", agent="propose", requires="stage == 'proposal'")
    def win(self):
        return self.with_(stage="won")
