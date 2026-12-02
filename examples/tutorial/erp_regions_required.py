"""The registry module ``erp_regions_required``: the region of ``erp_regions`` declared required from the start.

Chapter 6 of the semantic model tutorial (``docs/tutorial/semantic-model/06-schema-evolution.md``) tries to install
it into a database whose opportunities have no region: the install audits the stored opportunities against the new
requirement and refuses it (decision D84), since nothing stricter takes effect over stored data without an audit.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field

regions_required = module("erp_regions_required", depends=("erp_model",))


class OpportunityRegionRequired(Extension):
    __extends__ = "erp.Opportunity"
    region = Field(str, required=True, label="Region", meaning="The sales region the opportunity belongs to")
