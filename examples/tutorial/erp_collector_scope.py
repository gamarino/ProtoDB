"""The registry module ``erp_collector_scope``: invoices sliced by who collects them (decision D119).

Chapter 16 of the semantic model tutorial (``docs/tutorial/semantic-model/16-who-may-see-what.md``) installs it into a
database whose invoices are already stored.  It declares ``erp.Invoice``'s scope: the dimension ``owner`` is the
invoice's ``collector`` field (``erp_collectors``), served by the scope index.  The install builds that index over
the stored invoices and reports the ones that have no collector.  An invoice's ``number`` is unique across every
collector, which the scope declares (``unique_across_slices``).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Scope

import erp_collectors  # noqa: F401  (registers the modules this one depends on)
import erp_scopes  # noqa: F401

module("erp_collector_scope", depends=("erp_collectors", "erp_scopes"))


class InvoiceScope(Extension):
    __extends__ = "erp.Invoice"
    __registry_module__ = "erp_collector_scope"
    __scope__ = Scope(owner="collector", unique_across_slices=("number",))
