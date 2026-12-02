"""The registry module ``erp_regions``: a schema change installed into a database that already has entities.

Chapter 6 of the semantic model tutorial (``docs/tutorial/semantic-model/06-schema-evolution.md``) installs it.
It adds an optional field to the opportunity and a maintained aggregate to the user: what a later module may add,
and what it means for the entities that existed before it.  The region is optional on purpose: the opportunities
stored before the module have none, so an install that declared it required would be refused by its audit (decision
D84; ``erp_regions_required`` is that module).  The chapter fills the regions in, then makes the field required
with an audited promotion.
"""
from proto_db.registry import module
from proto_db.semantic import Aggregate, Extension, Field

regions = module("erp_regions", depends=("erp_model",))


class OpportunityRegion(Extension):
    __extends__ = "erp.Opportunity"
    region = Field(str, label="Region", meaning="The sales region the opportunity belongs to")


class UserWon(Extension):
    __extends__ = "erp.User"
    won = Aggregate(over="opportunities", where="stage == 'won'", sum="amount", maintained=True,
                    meaning="The total amount of the user's won opportunities")
