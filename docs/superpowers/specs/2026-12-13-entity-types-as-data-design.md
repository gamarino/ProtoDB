# New entity types as data: design

Date: 2026-12-13. Source: the external review of 2026-12-13 ("new types require a Python class; data modules only
extend existing types, so an agent cannot propose a new entity"). The maintainer asked for it, complete,
unattended; the calls below are the implementer's, recorded for review.

## Intent

The model's thesis is that the people (and agents) who run a business extend its model where they work, and that
every extension is an attributed statement a person accepts. Today a data module (D76, Task 18) may add fields,
computed attributes, roles and operational rules to a type the code declares, but not a type: "a type needs its
class to create records" (D57, D76). So the one extension a business needs most often (a thing it tracks that the
software did not foresee: a warranty claim, a site visit, a supplier certificate) is the one that needs a developer.

## Goals

- A statement declares a new entity type, with its supertypes (code or data types), fields, computed attributes (by
  expression), roles and rules; accepted, the type composes into the catalog like a code type and its records are
  created, read, queried, updated, noted and reclassified through the semantic session like any entity's.
- An agent may propose such a type (`propose`, kind `data_type`); a person accepts it, as for every other statement.
- A database that holds records of a data type opens and reads them in a fresh process without any code for the
  type: the record class is built from the catalog.
- Every guarantee of the catalog holds: names are perennial (E3), a data type is retired or renamed by a migration,
  never retracted; code that later declares the same type name is refused unless it agrees.

## Non-goals

- Relationship types as data (entity types only in this step; a data type's role to another type is allowed).
- Behaviour: intents, maintained aggregates and Python-computed attributes stay code.
- Changing a data type after acceptance other than as a data extension of it (the existing `extend`) or a
  migration.

## Approaches

1. **A statement kind `data_type` whose value is a data module that declares the type (chosen).** The value is a
   Module-like item (`module: data:<name>`, `entities: [the entity item]`), folded into layer 2 with the data
   extensions by the module fold (`compose_modules`), which already composes code modules that declare entities.
   The record class is synthesized from the composed catalog: a subclass of the supertype's semantic class (the
   semantic entity base when none), whose `__type_name__` is the type's name, registered under that name. Cost: a
   class registry that is fed by the catalog as well as by code.
2. **A generic record class for every data type.** One class `proto_db.semantic.DataRecord` with the type name in a
   field. Refused: it changes what a stored record's type is (every reader and the format resolve a record's type
   from its persisted type name, D57), and reclassification and supertype checks walk classes.
3. **Code generation (write a Python module for the type).** Refused: a database would depend on files beside it,
   which the thesis (the database describes itself) and protoBaseST (another language) both exclude.

## Design

- API: `SemanticSession.declare_type(type_name, *, supertypes=(), elements=(), entity=None, module="data") -> id`
  proposes a statement of kind `data_type` (subject `type_name`); `accept` makes it compose. The agent interface's
  `propose` accepts kind `data_type` with the same value shape (`{"supertypes", "elements", "entity"}`), screened as
  other proposals; an agent never accepts.
- Checks (proposal and acceptance, against the catalog then current): the name is a valid type name (D57 grammar),
  free (not a code type, not a data type, not perennial: E3 via `reused_names`), the supertypes exist and are entity
  types (not relationships, not retired); elements are what a data module may declare (fields, computed by
  expression, roles, operational or structural rules). Because a new type has no stored records, its own fields may
  be required and its own rules enforced (nothing to audit); a role it declares with an inverse adds that inverse to
  an existing type, which must be optional there (the data-extension rule for existing types).
- Composition: layer 2, in commit order with the data extensions (a data extension may extend a data type accepted
  before it); provenance `data:<module>` and the statement id.
- Record class: `proto_db.semantic.classes.data_class(type_name, model)` builds (once per name and shape) the class
  from the composed catalog and registers it as a semantic class (`_implicit_parent`), so `create` and the decoder
  find it. Built when a catalog that holds a data type is composed or loaded (a database open reads the catalog), so
  records decode in a fresh process. A name already registered by code with another shape is refused at acceptance.
- Retirement and rename: the existing `retire` and `rename` migrations take a data type.
- Code agreement: an install whose code declares a type a data statement declared is refused unless it states the
  same composed type (the authority rule: the stored catalog wins).
- Format: no new record type and no format version: the statement value is an encoded Module record
  (`VALUE_OR_RECORD`), and records of the type are written under its name as every record is. The format
  specification states that a type may be declared by the catalog alone, so another implementation must build its
  record type from the catalog (protoBaseST handoff note).

## Tests

Declare and accept a type; create, read, update, query (extent, via roles), notes, reclassify between a data type
and its data subtype; a data type with a code supertype; required field and enforced rule of the new type;
a role to a code type with an inverse; agent proposes, person accepts, agent cannot accept; refusals (name taken,
perennial name, relationship supertype, unknown supertype, intent); reopen the space in a fresh subprocess and read
the records with no code for the type; a later code install that disagrees is refused; retire migration of a data
type.

## Docs

D110 in docs/decisions.md (amends D76's "a new type" refusal); CHANGELOG; tutorial chapter 12 (data modules) gains a
section declaring a type as data; the MCP `propose` description; format-spec.rst; protoBaseST handoff note.
