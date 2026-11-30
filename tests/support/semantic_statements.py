"""Shared helpers of the statement tests (phase 3 of the evolving semantic model; spec section 4).

``ann`` is the attribution of a person acting for herself, which the default acceptance policy accepts;
``MEANING`` a definition of ``acme.sales.Customer`` that differs from the demo's; :func:`accepted` proposes a
statement and accepts it in a second commit.  Later tasks add their own helpers to this module.
"""
from __future__ import annotations

from collections.abc import Mapping

from proto_db.semantic import semantic

__all__ = ["ann", "MEANING", "accepted"]

#: The attribution of a person acting for herself: the default acceptance policy accepts her statements.
ann = {"agent": "ann"}
#: A definition of ``acme.sales.Customer`` that differs from the one its module declares.
MEANING = "A customer: a company or a person that has placed at least one order"


def accepted(db, kind: str, subject: str, value, *, qualifiers: Mapping | None = None,
             attribution: Mapping | None = ann) -> str:
    """Propose the statement (``kind``, ``subject``, ``value``, ``qualifiers``) in one commit and accept it in a
    second, both attributed with ``attribution``; return the id of the accepting statement."""
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value, qualifiers=qualifiers),
                      attribution=attribution)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=attribution)
