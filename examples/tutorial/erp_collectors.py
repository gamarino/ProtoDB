"""The registry module ``erp_collectors``: who collects an invoice (decision D119).

Chapter 16 of the semantic model tutorial (``docs/tutorial/semantic-model/16-who-may-see-what.md``) installs it, before
any scope on invoices exists.  It adds one field, ``erp.Invoice.collector``, the login of the person who collects the
invoice, declared ``indexed=True`` so that a later module can make it a scope key (``erp_collector_scope``).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field

import erp_sales  # noqa: F401  (registers the modules this one depends on)

module("erp_collectors", depends=("erp_sales",))


class InvoiceCollector(Extension):
    __extends__ = "erp.Invoice"
    __registry_module__ = "erp_collectors"
    collector = Field(str, indexed=True, label="Collector", meaning="The login of the person who collects the invoice")
