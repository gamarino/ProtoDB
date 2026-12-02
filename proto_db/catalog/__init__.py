"""The semantic catalog (format 6, feature ``catalog``; ``docs/source/format-spec.rst``, "Semantic catalog
(format 6)").

:mod:`proto_db.catalog.atoms` holds the catalog's built-in atom types, the records every implementation
reads and writes; :mod:`proto_db.catalog.model` converts between those records and the neutral model, plain
data whose items use the field names of the format, and gives a catalog's canonical form (ruling R258).
:class:`Attribution` (alias 35, decision D75) is the record of who made a commit, ``DatabaseRoot.attribution``;
:class:`Statement` (alias 36, decision D74) an attributed statement about the model, ``__semanticStatements``.
:class:`Enumeration` (alias 39, decision D84) a named enumeration that fields name, ``SemanticCatalog.enumerations``.
"""
from .atoms import Attribution, Enumeration, Statement

__all__ = ["Attribution", "Enumeration", "Statement"]
