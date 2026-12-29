"""The registry module ``erp_customer_pipeline``: a maintained aggregate that reads through a relation, refused.

Chapter 3 of the semantic model tutorial (``docs/tutorial/semantic-model/03-computed-and-aggregates.md``) installs it
to show the refusal. ``globex_pipeline`` would sum a user's deals whose contact works at Globex, read through the
deal's ``contact``. A change of the contact's company is not a change of any deal, so nothing would move the stored
total: composition refuses it (decision D150), and the module never installs. Declared ``maintained=False``, the
same aggregate is computed at each read and is accepted.
"""
from proto_db.registry import module
from proto_db.semantic import Aggregate, Extension

customer_pipeline = module("erp_customer_pipeline", depends=("erp_model",))


class UserCustomerPipeline(Extension):
    __extends__ = "erp.User"
    globex_pipeline = Aggregate(over="opportunities", where="contact.company == 'Globex'", sum="amount",
                                maintained=True, meaning="The total amount of the user's deals with Globex")
