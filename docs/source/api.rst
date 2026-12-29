API reference
=============

The public API is the set of names re-exported by the top-level package ``proto_db`` (decision D47): every
name in ``proto_db.__all__`` is resolved lazily, on first access, from the subpackage that defines it, so
``import proto_db`` imports no submodule, no optional dependency and starts no thread. The sections below
document each defining module; the narrative is in :doc:`concepts`.

.. automodule:: proto_db

proto_db.transactions
---------------------

.. automodule:: proto_db.transactions
   :members:

proto_db.preconditions
----------------------

The units, ranges and read log of the precondition concurrency model (:doc:`concurrency-model`, D73).
``ProtoConflictError.unit`` is a :class:`~proto_db.preconditions.Unit`.

.. automodule:: proto_db.preconditions
   :members: UnitKind, Unit, KeyRange, ReadLog, PRECONDITION_ESCALATION_LIMIT

proto_db.dryrun
---------------

A dry run of any write (W3, D134 to D137): :meth:`proto_db.transactions.Database.dry_run` runs a function and
everything its commit would check, on the transaction's snapshot, and answers a :class:`~proto_db.dryrun.DryRun`
without publishing or writing anything. The agent's ``propose`` takes ``dry_run=True``
(:func:`proto_db.agent.operations.propose`). Tutorial: semantic model chapter 17.

.. automodule:: proto_db.dryrun
   :members: DryRun

proto_db.core.atom
------------------

.. automodule:: proto_db.core.atom
   :members:

proto_db.core.dbobject
----------------------

Parents are passed in two forms, side by side:

.. list-table::
   :header-rows: 1

   * - Call
     - Form of the parents
     - Example
   * - ``DBObject(parents=...)``, ``tr.new_object(parents=...)``
     - one tuple (or list) of ``DBObject``\ s and registry names
     - ``DBObject(parents=(catalog, "crm.Lead"), name="Ada")``
   * - ``o.with_parents(...)``
     - the parents as separate arguments (none: no parents)
     - ``o.with_parents(catalog, "crm.Lead")``, or ``o.with_parents(*parents)`` for a tuple

``o.with_parents((a, b))`` passes one tuple as a single parent and is refused (``ProtoValidationError``,
"A parent must be ... not tuple"), so the two forms are never confused silently.

.. automodule:: proto_db.core.dbobject
   :members:
   :exclude-members: MutableObject

``proto_db.core.dbobject`` re-exports :class:`~proto_db.values.MutableObject`, documented with
:mod:`proto_db.values`.

proto_db.registry
-----------------

The runtime registry: modules, extensions and the registry roots (tutorial:
:doc:`tutorials/extensible-models`; design: :doc:`design-guide/registry`).

.. automodule:: proto_db.registry
   :members:

proto_db.resolution
-------------------

.. automodule:: proto_db.resolution
   :members:

proto_db.modules.base
---------------------

.. automodule:: proto_db.modules.base
   :members:

proto_db.modules.proto
----------------------

The system module ``proto`` (D116): principals, their roles and their credentials, as ordinary entity types.

.. automodule:: proto_db.modules.proto
   :members:

proto_db.collections.base
-------------------------

.. automodule:: proto_db.collections.base
   :members:

proto_db.collections.lists
--------------------------

.. automodule:: proto_db.collections.lists
   :members:

proto_db.collections.dictionaries
---------------------------------

.. automodule:: proto_db.collections.dictionaries
   :members:

proto_db.collections.hash_dictionaries
--------------------------------------

.. automodule:: proto_db.collections.hash_dictionaries
   :members:

proto_db.collections.sets
-------------------------

.. automodule:: proto_db.collections.sets
   :members:

proto_db.indexing.keyspec
-------------------------

.. automodule:: proto_db.indexing.keyspec
   :members:

proto_db.indexing.base
----------------------

.. automodule:: proto_db.indexing.base
   :members:

proto_db.indexing.equality
--------------------------

.. automodule:: proto_db.indexing.equality
   :members:

proto_db.indexing.range
-----------------------

.. automodule:: proto_db.indexing.range
   :members:

proto_db.indexing.vector
------------------------

.. automodule:: proto_db.indexing.vector
   :members:

proto_db.query.expressions
--------------------------

.. automodule:: proto_db.query.expressions
   :members:
   :exclude-members: Term

proto_db.query.terms
--------------------

.. automodule:: proto_db.query.terms
   :members:

proto_db.query.plans
--------------------

.. automodule:: proto_db.query.plans
   :members:

proto_db.query.planner
----------------------

.. automodule:: proto_db.query.planner
   :members:

proto_db.query.linq
-------------------

.. automodule:: proto_db.query.linq
   :members:

proto_db.query.cache
--------------------

.. automodule:: proto_db.query.cache
   :members:

proto_db.query.pager
--------------------

.. automodule:: proto_db.query.pager
   :members:

proto_db.storage.base
---------------------

.. automodule:: proto_db.storage.base
   :members:

proto_db.storage.memory
-----------------------

.. automodule:: proto_db.storage.memory
   :members:

proto_db.storage.file
---------------------

.. automodule:: proto_db.storage.file
   :members:

proto_db.storage.cloud
----------------------

.. automodule:: proto_db.storage.cloud
   :members:

proto_db.storage.tiered
-----------------------

.. automodule:: proto_db.storage.tiered
   :members:

proto_db.cluster.coordinator
----------------------------

.. automodule:: proto_db.cluster.coordinator
   :members:

proto_db.cluster.transport
--------------------------

.. automodule:: proto_db.cluster.transport
   :members:

proto_db.runtime.parallel
-------------------------

.. automodule:: proto_db.runtime.parallel
   :members:

proto_db.runtime.fsm
--------------------

.. automodule:: proto_db.runtime.fsm
   :members:

proto_db.interop.arrow
----------------------

.. automodule:: proto_db.interop.arrow
   :members:

proto_db.semantic
-----------------

The semantic model (decisions D63 to D72; format spec, "Semantic catalog (format 6)"; demo
``docs/kit/semantic/README.md``). The package re-exports the declarations and the session; the modules below
document them. A semantic object resolves an attribute it does not hold through the registry of the database it
was read from: with no registry current (an object built in plain Python, for one), ``getattr(o, "x", None)``
raises :class:`~proto_db.errors.ProtoNotSupportedError` instead of returning ``None``, while its own fields read
normally. :meth:`SemanticSession.query <proto_db.semantic.session.SemanticSession.query>` takes
``members=True`` to also answer ``"members"``, the :class:`~proto_db.semantic.entities.Version` each row reads
(a query without an aggregate).

.. automodule:: proto_db.semantic

proto_db.semantic.session
~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.session
   :members:

proto_db.semantic.statements
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.statements
   :members:

proto_db.semantic.descriptors
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.descriptors
   :members:

proto_db.semantic.classes
~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.classes
   :members:

proto_db.semantic.entities
~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.entities
   :members: Version, Members

proto_db.semantic.diagnostics
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.diagnostics
   :members: diagnose, DIAGNOSTIC_CODES

proto_db.semantic.rules
~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.rules
   :members: LEVELS, CHECKED_LEVELS, REPORT_SAMPLE, effective_level, rule_name, exempted, unchecked_reason,
             evaluate_rule, commit_reports, audit, audit_at, verify_model, query_caveats

proto_db.semantic.migrations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.migrations
   :members: MIGRATION_OPS, MIGRATION_STATES, BUILT_OPS, ConversionReader, applies, convert, aliases_of,
             type_migrations, value_kind, storage_key, declared, check_declarable, check_free_name, names_read,
             filed_names, reused_names

proto_db.semantic.notes
~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.notes
   :members: check_name, checked_value, usage

proto_db.semantic.verbalize
~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.semantic.verbalize
   :members: verbalize, TEMPLATES

proto_db.semantic.scopes
~~~~~~~~~~~~~~~~~~~~~~~~

Who may see what (D115 to D121, D150, D151): the scope rule, the principal a session reads for, credentials, the scope
index, which keeps itself (D119), and the per-end scope index, which serves a ``via`` over a ``many`` end from the
caller's bucket (D150). A type declares its scope with :class:`~proto_db.semantic.descriptors.Scope`; a session reads for a principal
with ``semantic(tr, principal=...)``; the agent tool ``whoami`` is :func:`proto_db.agent.operations.whoami`. The
rule holds in a session opened with a principal and in the agent interface that opens one; code that opens the
storage, or an unscoped session, is trusted and sees everything.

.. automodule:: proto_db.semantic.scopes
   :members: Principal, Authenticated, ScopeView, ScopedMembers, resolve_principal, create_role, create_principal,
             issue_credential, authenticate, rebuild_scope_index, keep_index, heal_index, reading_scope, in_scope,
             scope_active, markers, marker_name, end_bucket_name, rebuild_end_index, keep_end_index,
             heal_end_index, END_PREFIX

proto_db.semantic.intents
~~~~~~~~~~~~~~~~~~~~~~~~~

Intents applied as a principal (W4, D138 to D141, D149): what a role opens and the checks made before an intent runs,
whose rights its body runs with (``@intent(..., runs_as="caller" | "definer")``, :func:`~proto_db.semantic.intents.runs_as`:
by default the body reads in the caller's slice, while its writes and every check of the commit read every record),
the requests a person accepts or refuses, and the idempotency keys. A session opened with a principal applies an intent
with ``invoke``; the agent tools are :func:`proto_db.agent.operations.intents`,
:func:`proto_db.agent.operations.apply_intent` and :func:`proto_db.agent.operations.intent_requests`. Tutorial:
semantic model chapter 17.

.. automodule:: proto_db.semantic.intents
   :members: mode, runs_as, check_grant, check_arguments, unavailable, invoke_as, act, applicability, requests, request_of,
             accept_request, refuse_request, record_request, key_cell, decision_cell, call_digest, read_key,
             check_key, record_key

proto_db.semantic.impact
~~~~~~~~~~~~~~~~~~~~~~~~

The impact report of a proposed change (W10, decisions D143 to D148): what accepting a proposal, or any change of the
model or of who may read and act, would move on the current data, computed by one dry run within the evaluation
budget. The agent tool is :func:`proto_db.agent.operations.impact`, and :func:`proto_db.agent.operations.propose`
takes ``impact=True``. Tutorial: semantic model page 17a.

.. automodule:: proto_db.semantic.impact
   :members: impact_report, SECTIONS, WITHHELD_FROM_SCOPED, REASONS

proto_db.agent
--------------

The agent interface (spec section 11). The operations need nothing beyond the core; the MCP server needs the
optional extra ``agent`` (``pip install proto_db[agent]``, the MCP SDK pinned ``mcp>=1.30.0,<2``), imported only
when the server starts. In raw mode (``--raw``, the agent experiment's control group) an agent still sees the
stored type names and attribute names, but none of their meaning.

.. automodule:: proto_db.agent

proto_db.agent.operations
~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.agent.operations
   :members:

proto_db.agent.surface
~~~~~~~~~~~~~~~~~~~~~~

The agent surface (D112): every tool argument and answer field, classified, and consulted on every call.

.. automodule:: proto_db.agent.surface
   :members:

proto_db.refusals
~~~~~~~~~~~~~~~~~

Refusals an agent can act on (D113): the table of codes, hints and retries, and the one shape of a refusal.

.. automodule:: proto_db.refusals
   :members:

proto_db.agent.mcp_server
~~~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.agent.mcp_server
   :members:

proto_db.agent.http
~~~~~~~~~~~~~~~~~~~

The agent server over Streamable HTTP (D122): one database per process, opened read-only unless proposals are
allowed (D124), every call read as the principal of the key it presents, an anonymous principal only when the
operator names one, and the costs of D123 by default. It needs the optional extra ``agent-http``
(``pip install proto_db[agent-http]``).

.. automodule:: proto_db.agent.http
   :members: serve_http, build_http_app, key_from, DEFAULT_BUDGET_RECORDS, DEFAULT_BUDGET_SECONDS,
             DEFAULT_MAX_REQUEST_BYTES, DEFAULT_RATE, ENDPOINT

proto_db.semantic.budget
~~~~~~~~~~~~~~~~~~~~~~~~

What one evaluation may cost (D123): records visited and wall time, counted inside the evaluation and inside the
caller's slice, refused with ``budget.exceeded``.

.. automodule:: proto_db.semantic.budget
   :members: evaluation_budget, current_budget, check_limits, Budget

proto_db.agent.evaluate
~~~~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.agent.evaluate
   :members: score, answer_of, read_usage, load_cases, load_answers, evaluate, evaluate_files, verify, summarize,
             EvaluationError, AGENT_TREES, TRUST_BASES

proto_db.agent.step6
~~~~~~~~~~~~~~~~~~~~

.. automodule:: proto_db.agent.step6
   :members: expected, write_expected, canonical_bytes, differences, canonical_differences

proto_db.values
---------------

.. automodule:: proto_db.values
   :members:

proto_db.errors
---------------

.. automodule:: proto_db.errors
   :members:

