The evolving semantic model
===========================

This page is the concept of how the semantic model of ``proto_db`` changes over time: its structure, its
meaning and its rules. The normative text is the specification
``docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md``; the tutorial is chapters 8 to 13 of
the semantic model tutorial (``docs/tutorial/semantic-model/``), and its chapter 14 changes one business
definition once and follows every consumer. Every sample of those chapters runs in the test suite. Each section
below says where its part stands.

.. contents::
   :local:
   :depth: 1

Principles E1-E6
----------------

Six principles, added to P1-P7 and S1-S7 in ``docs/design-principles.md``, govern every part.

E1. One primitive
   Every change to the model or its meaning is an attributed statement, written by an ordinary commit. A
   statement is never edited or deleted; it is superseded or retracted by a later statement.

E2. The commit trusts structure only
   A commit is accepted or refused by structural rules alone. Operational rules describe, warn and report;
   they never refuse a commit.

E3. Names are perennial
   A name in the model is never removed and never reused. Renaming leaves an alias; retiring hides the element
   and keeps the name taken.

E4. Model changes are safe under any schedule
   Every change holds under arbitrary delay, loss, duplication and reordering. It is bound by preconditions,
   and every read-time conversion is a pure function of stored data and catalog versions.

E5. Absent stays the evolution signal
   Reading an absent attribute keeps returning ``None``. Any finer distinction is opt-in per attribute.

E6. Evidence before mechanism
   A phase that claims to help agents is gated by a measurement that can fail.

The statement primitive
-----------------------

Status: implemented (decisions D74, D76, D77, D78, D81, D82): the ``Statement`` record (alias 36) in the root
``__semanticStatements``, the lifecycle (``propose``, ``accept``, ``replace``, ``retract``, ``withdraw``,
``statements`` on the semantic session), composition in commit order, the loading rule that verifies only the
code layer (``code_entities``), and the ``accept_policy`` hook of ``ObjectSpace``. The kinds ``definition``,
``scope_note``, ``example``, ``history_note``, ``editorial_note``, ``pref_label``, ``alt_label``,
``hidden_label``, ``value_meaning``, ``not_to_confuse_with``, ``mapping``, ``defined_concept``, ``origin`` and
``verified_query`` (the ones that do not compose are ``describe``'s ``notes``), qualified views with their
``conflicts`` (``describe(type, qualifiers=...)``) and ``coverage`` are implemented. The agent's ``propose``
(the interface's only write, always under the server's own attribution, so an agent never accepts; decision D81) is
implemented, and so are the rule kinds ``rule_level`` and ``rule_exception`` (decision D77), the kind
``migration`` (decision D78, `Migrations`_) and the kind ``data_extension`` (decision D76, `Data modules and
notes`_). A statement that describes a ``defined_concept`` (a ``definition``, a label) is about the element, so
the concept is replaced with one ``replace`` and the description stays in force on it; retracting the concept is
refused while such a statement is in force, and names it (decision D74). A ``defined_concept`` takes no qualifiers:
queries read the model without qualifiers, so no query would compute a qualified one, and it is refused when it is
proposed, accepted or replaced, with a message that names the alternatives (one concept per case, or a qualified
``definition`` about it); one a development build stored still reads, is described in its scope as
``not_computed``, is the ``not_computed`` error finding of ``diagnose`` and ``check_query`` for a tree that reads it,
and is retracted as any statement (decision D101). An install or a data extension that declares an element named
like a defined concept in force on the type or a type of its hierarchy is refused, naming both and the ways out
(decision D103). The stored statements are decoded once per statements root, in a bounded cache keyed by the root's
stored identity, so a reader never sees another version's statements and a version read again costs no decoding
(decision D104). Every write of a statement (``propose`` included) holds the whole ``__semanticStatements`` root as
a precondition, so two concurrent writers of statements conflict and one retries: safe, and the reason one
attribution's count of open proposals is exact.

Six mechanisms look separate: a refined definition, an exception to a rule, a migration, a data-defined module,
an agent's suggestion and a saved query. Each is a statement somebody made about the model at some time, which
others may accept, correct or withdraw. The design stores them as one record: a kind, a subject, a value,
qualifiers that scope where it holds, a status (proposed, accepted, superseded, retracted) and what it
supersedes. Statements are composed in commit order, which every process reads alike, never in key order or
clock order. Agents may only propose; who may accept is a policy hook.

Attribution
-----------

Status: implemented (decision D75).

Every commit may carry a small record of who acted, on whose behalf, in which activity and from which source,
after the W3C PROV vocabulary. Attribution is on the commit, not on the data, so no field can disagree with its
commit, and databases written before it read as unknown. It is declared, not authenticated: an audit trail for
mistakes, not evidence against an adversary. ``db.run(fn, attribution={"agent": ..., ...})`` and
``db.new_transaction(attribution=...)`` declare it; ``HistoryEntry.attribution`` and ``Snapshot.attribution`` read
it back (``None`` when unknown). It is stored as an ``Attribution`` record (alias 35, format 8, feature
``semantic_evolution``) referenced by the optional ``DatabaseRoot.attribution``; a commit without it writes the
database root exactly as before.

Rules
-----

Status: implemented (decisions D77, D78): rule levels (``Invariant(..., enforced=False, level=...)``,
``rules.effective_level``), the statements ``rule_level`` and ``rule_exception``, ``enforced`` as a structural
field, commit reports (``ValidationReport``, alias 37, in the root ``__commitReport``;
``SemanticSession.commit_report``), audit runs (``SemanticSession.audit``, ``rules.audit_at``, the root
``__semanticReports``; ``describe`` shows the latest report of each rule in ``reports``), what writes found since
each rule's latest audit (the root ``__semanticWriteReports``, ``SemanticSession.write_reports``, ``describe``'s
``write_reports`` and a caveat's ``write_report``; D99), query ``caveats``, and the
model examples of a rule (``examples_conforming``, ``examples_violating``, ``SemanticSession.verify_model``), and
promotion (``SemanticSession.promote``: a ``tighten`` migration proposed and accepted in one commit after an audit
in the accepting transaction).

Structural rules refuse a commit; operational rules are described, warned or audited and never refuse. An
exception exempts one entity from one operational rule. A commit evaluates its warned and audited rules on the
entities it writes, outside the root lock, and stores what they violated as that version's commit report, which
the next commit replaces. An audit run writes a report about one version, which never becomes stale: the same audit
over the snapshot of that version gives the same report. A query that reads an attribute an operational rule reads
carries the rule, its level and its latest report as a caveat of its answer. Promoting an
operational rule to structural (or a field to required) is a ``tighten`` migration, accepted only when an audit
in the accepting transaction finds no violation and no exception in force; a write that lands before the commit
conflicts it, a write that lands after it conflicts on the catalog and meets the structural rule on its retry, and
the promoting transaction's own writes are checked by its commit. Agents can propose a promotion, never accept one.
A structural invariant that an install adds to a type with stored entities is a requirement too: the install
evaluates it over the stored entities and is refused while one violates it, so the way there is an operational
declaration, a correction of the data and a promotion. A structural invariant of a relationship is enforced on its
atoms (``relate``, the commit, the install audit); one that a catalog written by an earlier release states reads as
described (``not_enforced``) until a promotion audits the stored atoms. A statement change that makes a
structural rule evaluate differently (accepting, replacing or retracting a ``defined_concept`` the rule reads) is
audited the same way: refused while a stored entity would violate the rule under the new composition, and the
changing transaction's own writes are checked by its commit (decision D77).

A series that crosses a change of definition (issue #8, decision D105): a query tree takes ``since``, the version a
series started at (a ``ref`` an answer gave, or a version number), no later than the version it reads and in its
history. The answer carries, after the rule caveats and before the ``skipped_unknown`` ones, the query caveat
``definition_changed`` (``{"kind": "definition_changed", "element", "since", "version", "changed", "paths",
"statements"}``) for each element the query reads, through the expressions of the computed elements it reads (the
walk of the rule caveats, over the catalogs of both versions), whose definition differs between the two catalogs:
any field of the composed element but its presentation, governance and names (``rules.definition_of``), or its qualified
definitions in force (``added`` or ``removed`` when one catalog lacks it), on every type a member may have and for
the roles of a ``via`` origin too; ``statements`` are the defining statements that took effect in between (accepted,
replaced, retracted), with status, attribution and reason. ``SemanticSession.query``, the agent's ``query`` and
``check_query`` take it; the agent screens a withheld element out and redacts a statement as ``history`` does; raw
mode refuses it.

Unknown and no value
--------------------

Status: implemented (decision D83): ``proto_db.UNKNOWN`` and ``proto_db.NO_VALUE``, opt-in per field with
``Field(..., unknown_allowed=True)``, stored as ``@unknown`` and ``@novalue`` under the format-8 feature
``semantic_evolution``; the expression operators ``is_unknown`` and ``has_no_value``; the query caveat
``skipped_unknown``.

An absent attribute still reads ``None`` (R150). A field that opts in may also hold ``UNKNOWN`` (the value exists
and is not known) or ``NO_VALUE`` (it is known not to exist). Every comparison with either is false, as with a
missing value; aggregates skip both and report the unknown values they skipped; ``order_by`` sorts them last and
``group_by`` keeps each in its own group. A rule compared against an unknown value does not hold unless it admits
one with ``is_unknown``. A record holding either is format 8, so an older reader refuses it instead of misreading
it.

Migrations
----------

Status: implemented (decisions D78, D82): the ``Migration`` record (alias 38), the statement kind ``migration``
(``SemanticSession.declare_migration``), the operations ``rename``, ``change_type`` and ``retire``, aliases and
retired elements in the catalog, storage keys, read-time conversion by the storage key the stored record holds
(:mod:`proto_db.semantic.migrations`), aliases that resolve in expressions, index paths, inverses and Python
attribute access, and ``describe``'s ``migrations``; the structural operations ``relax``, ``attribute_to_role``
and ``relation_to_relationship`` (whose old members read as transient relationship atoms), resumable batched
backfill (``migrations.backfill``), the check that a migration is ``complete`` only when no record of the current
version still needs converting, dry runs (``migrations.dry_run``) and reclassification
(``SemanticSession.reclassify``), and ``tighten``, the promotion of a rule or a field (``SemanticSession.promote``).
``promote_note``, the promotion of a note to a field (decision D82), is described under `Data modules and notes`_.

A migration is declared, not performed. Old entity versions are converted when read, by a pure function of the
stored record, the entity's stored notes and the migration records, so every process computes the same result. A backfill
rewrites converted entities in resumable, idempotent batches that record their reads as preconditions. A dry run
evaluates a proposed migration over a snapshot and writes nothing. Reclassification changes an entity's type and
keeps its identity.

Agents
------

Status: implemented (decisions D79, D80, D81), with the experiment's measurement still to make: expressions with exact division, ``in``,
``is_missing`` and the aggregates ``min``, ``max`` and ``avg`` (Task 5), and the query keys ``group_by``,
``order_by`` and ``limit``, so that every question of the kit is one tree (Task 6, decision D79). Query validation
is ``check_query`` (Task 7, decision D80): ``python -m proto_db.agent --checked`` serves it, ``query`` then answers the
diagnostics instead of rows when one is an error, and the agent experiment has it as mode C (``checked``; not
measured yet). A ``from`` step, or an attribute a term reads, that the catalog does not declare is refused by
``query`` and ``check_query`` alike, never answered as an empty set; so is an ``attr`` step, not the last, through a
``many`` end (``query`` refuses it, ``check_query`` answers it as the ``many_step`` error), and a unit the catalog
cannot check is a ``mixed_units`` warning, "unit not checked" (Task 22f). Terms of two declared kinds compared (a
date with a text), and arithmetic, ``sum`` or ``avg`` over a kind they do not take, are the ``wrong_kind`` error, and
every query over the catalog (a program's ``SemanticSession.query`` and the agent's) refuses such a tree before
anything is read, whatever is stored (Task 22h, decision D93); D28's "false" stays where no kind is declared. A
query that is not checked (a program's ``SemanticSession.query``, the agent's ``query`` without ``checked``) carries
the ``mixed_units`` findings of its aggregate in ``diagnostics`` beside its rows, as ``check_query`` gives them, and
never refuses on them; their probe reads through the query's own session, so in a transaction they judge its own
writes as the rows do; the experiment's baseline and raw mode carry none (decision D102). A live server follows a
module another process installs, without a restart,
once the module's code is where it imports from (decision D94). ``describe(..., baseline=True)`` (the server's
``--baseline``) serves the 2026-11-18 interface, which the experiment's ``catalog`` mode keeps as its baseline. The agent's only write is ``propose`` (a statement ``proposed``, attributed by the server; no tool
accepts; at most ``--max-open-proposals`` open proposals per attribution, default 100, decision D104), ``verified_queries`` lists the questions a person verified and ``query`` runs one by reference
(``{"verified": id, "parameters": {name: value}}``: a verified query may declare named parameters, each with a value
kind, which a reference binds; Task 22f, decision D86), and ``describe`` adds a ``verbalization`` of each role and rule, derived from the catalog on
every call (Task 11, decision D81). In an ``order_by`` a
member whose term is missing sorts last, ascending or descending; in a ``group_by`` the members that lack the term
form one group whose value is ``None`` (``null`` in the agent's JSON).

An operator measures whether an agent answers settled questions the way the model's owners do with
``python -m proto_db.agent.evaluate`` (Task 22j, decision D98): an evaluation set (a file of questions, each tied to a
verified query or marked not answerable), the agent's recorded answers and the server's usage logs
(``--usage-log FILE --log-trees``), scored exactly at the version each run read, with the agent's own trees run again
there (the same result on that version's data, not proof of the same definition) and a self-checking report. It is no agent tool, and the agent
experiment scores with the same functions.

Queries gain grouping, ordering, limits and more aggregates so that a question is one tree; a query can be
checked before it runs, with diagnostics that explain what the catalog says. The only agent write is a proposal;
accepted verified queries are offered for reuse; relations and rules are verbalized from fixed templates.

Data modules and notes
----------------------

Status: implemented (decisions D76, D82).

A data module is a statement carrying declarations without code: fields, roles, computed attributes (evaluated from
their expressions) and operational rules of a type the code declares. It composes after the code modules and before
every other statement, and loading verifies only the code layer, so a database extended by data opens with the
code modules alone. A data module declares no behaviour, changes no structural field without a migration, makes
nothing stricter than a promotion would (no new required field, mandatory role or enforced rule), and reuses no
perennial name; a data extension is never retracted. A note is a value under a name the type does not declare, kept
in a separate namespace (the root ``__semanticNotes``, never the entity's record nor a catalog record's ``ext``),
written and read only through its own operations (``SemanticSession.note``, ``notes`` and ``notes_usage``, or
``version.note(name, value)`` and ``version.notes()``; :mod:`proto_db.semantic.notes`); plain writes keep refusing
undeclared names, and reading a note's name as an attribute returns ``None``. A name the model declares, or keeps
perennial, is never a note. Promoting a note to a field is a ``promote_note`` migration: once the field is
declared, a record that lacks it reads the note's value, converted on read like any migration, and the note stays.

ER and UML additions
--------------------

Status: implemented (decision D84): multiplicity bounds, named enumerations, generalization, relationship keys and
lifecycles, ``unrelate`` (the removal of one relationship atom, an ordinary semantic write), and structural
invariants of relationships enforced on their atoms.

Multiplicity bounds, named enumerations, abstract types with disjoint and complete generalization, relationship
keys and lifecycles, each added because the example model uses it. A bound (``n..m``, ``n..*``; a relation states
its ends as ``<inverse end>-to-<this end>``) is checked at commit for every entity the commit touched. A named
enumeration (``Enum(*values, name=..., enforced=..., meaning=...)``) is an ``Enumeration`` record (alias 39) that
every field naming it shares; an enforced one refuses another value on every write
(``SemanticSession.describe_enumeration``). ``__abstract__``, ``__complete__`` and ``__disjoint_with__`` refuse a
direct instance, and a reclassification into such a type or between disjoint types. An install that adds a requirement (a required
field, a ``one`` or ``1..*`` end, a bound) to a type with stored entities audits them and is refused while one would
violate it; an abstract or complete type, a narrower bound and the enforcement of a described enumeration are
``tighten`` promotions
(``SemanticSession.promote(subject, to=..., reason=...)``), audited over the stored data; a data module declares
none of them. A relationship key (``__key__`` of a relationship, its first name a role with an inverse) is unique among
the atoms one owner's end holds, checked at commit by reading the owner the commit writes, so two concurrent atoms of
one key conflict; a key given to a stored relationship is audited at install, a rename of a key field keeps the key and
a change of type of one is refused. An upgrade never makes stored data stricter: a key a catalog stored before keys
were enforced is described (``key_level`` ``not_enforced``, audited as ``Relationship.key``) until a ``tighten``
promotion (``to={"key_enforced": True}``) audits and enforces it. A lifecycle (``Field(Enum(...), transitions={state: [states]})``) refuses an
update from a state to a value outside its transitions, on every write path; a state that is not a key is final, a
creation may set any declared value, and a lifecycle given later needs no audit (it constrains changes, not stored
states). All of it uses the format-8 feature ``semantic_evolution`` (a key alone, an entity's or a described
relationship's, keeps its feature).

What is out of scope
--------------------

Inference beyond classification by predicate, export to OWL or SHACL, excision of personal data, access control
per agent, relationship identity, valid time and translations of labels. Relationships that play roles in other
relationships and weak entities are deferred.
