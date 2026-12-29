"""The registry module ``erp_rights``: whose rights an intent runs with (decision D149).

Chapter 17 of the semantic model tutorial (``docs/tutorial/semantic-model/17-an-agent-that-acts.md``) installs it
after ``erp_actions``.  It adds to ``erp.Opportunity`` a flag, ``contested``, and two intents an agent may apply:

* ``match_contact()`` runs as its caller, the default: it raises the deal's chance of winning to the best chance among
  the open deals of the same contact.  Applied by a principal, it reads only the deals that principal reads, so it
  never copies the figure of another salesperson's deal into a deal the agent reads.
* ``check_contested()`` is declared ``runs_as="definer"``: it must read every salesperson's deals to say whether
  another one is chasing the same contact, and it writes one bit, ``contested``.  That bit says that such a deal
  exists, and nothing else about it: a disclosure the module makes on purpose, which the declaration puts where a
  reviewer sees it.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, intent, intent_context

import erp_actions  # noqa: F401  (registers the modules this one depends on)

module("erp_rights", depends=("erp_actions",))

_CLOSED = ("won", "lost")


class OpportunityRights(Extension):
    __extends__ = "erp.Opportunity"
    __registry_module__ = "erp_rights"
    contested = Field(bool, default=False,
                      meaning="Whether another salesperson has an open deal with the same contact")

    @intent(meaning="Raise the deal's chance of winning to the best one among the contact's open deals",
            agent="allowed", requires="stage != 'won' and stage != 'lost'")
    def match_contact(self):
        deal = intent_context().get(self)
        chances = [other.probability for other in deal.contact.opportunities if other.stage not in _CLOSED]
        return self.with_(probability=max(chances, default=deal.probability))

    @intent(meaning="Flag the deal when another salesperson has an open deal with the same contact",
            agent="allowed", requires="stage != 'won' and stage != 'lost'", runs_as="definer")
    def check_contested(self):
        deal = intent_context().get(self)
        rivals = [other for other in deal.contact.opportunities
                  if other.stage not in _CLOSED and other.owner is not None and deal.owner is not None
                  and other.owner.entity != deal.owner.entity]
        return self.with_(contested=bool(rivals))
