# Conformance vectors of the proto_db storage format

These files are the contract between ProtoBase and any other implementation of its storage
format, protoBaseST first (rulings R83, R83a; decision D57). The specification is
`docs/source/format-spec.rst`; the vectors show its bytes. Every byte here was produced by
ProtoBase's own encoders (`generate.py`) and is checked byte for byte against the code by
`test_conformance.py`, so a vector never disagrees with what ProtoBase reads and writes.

## Files

| Path | Content |
| --- | --- |
| `manifest.json` | What every vector file means, in a language-neutral JSON notation (below) |
| `vectors/values/*.msgpack` | One canonical value each, as an attribute value is encoded |
| `vectors/values/depth-*.msgpack` | Values exactly `MAX_VALUE_DEPTH` (1022) MessagePack containers deep (`values_depth`) |
| `vectors/invalid/*.bin` | Inputs a reader must refuse, at every layer (value, map key, atom envelope and state, record, segment, root, log, acceptor log, cluster message) |
| `vectors/framing/` | Segment headers (formats 4, 3 and 2), an ATOM and a BLOB record, root records (file, formats 3 and 2, cloud, tiered) |
| `vectors/database/` | A complete format-4 file-storage space: `space.root` and one segment, written through the public API (trained ivf_flat and hnsw vector indexes included) |
| `vectors/legacy/` | A format-3 space: a DatabaseRoot without `origin`, a key-group index (tokens of every kind) and a vector index written with format-3 member tokens and plain KeyNode trees, zone datetimes in the wall-clock form, maps with format-3 key forms (zone datetimes, NaNs twice), collections that format 3 misfiled by writing a `(str, Enum)` member through `str()`, an application record and reference spelled by an alias |
| `vectors/polyglot/` | A format-4 space holding a record of `polyglot.st.Order`, a type no Python class implements (an opaque atom, D59), which references a ProtoBase record and is referenced from a root, plus an older record of that type written as `polyglot.st.SalesOrder` (its previous name) and referenced under the declared name |
| `vectors/parents/` | A space using the format-5 feature `parents`: a format-4 segment, then the format-5 segment opened by the first record with parents (the envelope key `p`), with records whose parents are records and a registry name (`registry_name`) |
| `vectors/registry/` | A space using the format-5 feature `registry`: a format-4 segment, then the format-5 segment opened by an install of the module `conformance.sales` and its dependency `conformance.base`, after the module `base` that every first install adds (`installed`): the catalog objects of `catalog_names` (records whose only parent is their registry name), the `proto_db.registry.ModuleList` of `__currentModules` and the `proto_db.registry.Catalog` of `__catalog` |
| `vectors/catalog/space/` | A space using the format-6 feature `catalog`: a format-4 segment, then the format-6 segment opened by the first record of the semantic catalog (`catalog_model.json` stored as `__semanticCatalog`), which also holds a later commit's `__intentLog` |
| `vectors/catalog/canonical.msgpack` | The canonical form of that catalog (ruling R258): what two implementations compare |
| `vectors/catalog/statements-canonical.msgpack` | The canonical form of `catalog_model.json` composed with the statements of `statements_model.json` in commit order (D74, D76): what two implementations compare after composing statements |
| `vectors/catalog/statement-record-value.msgpack` | The atom envelope of a `proto_db.catalog.Statement` (alias 36) whose `value` is a ref to a `proto_db.catalog.Extension` record (`VALUE_OR_RECORD`) |
| `statements_model.json` | The statements of the statements vector over `catalog_model.json` (`catalog`): a definition of `conformance.sales.Customer` accepted and then replaced, a definition of `conformance.sales.Order.total` accepted, replaced, and restored by the retraction of its replacement, a definition of `conformance.sales.RushOrder.total` committed before it (the subtype's own statement wins), and a definition of `conformance.sales.Product` accepted and then retracted; their ids do not sort in commit order |
| `vectors/catalog/migrations-canonical.msgpack` | The canonical form of `catalog_model.json` composed with the migration statements of `migrations_model.json` (D78): a rename, a change of type and a retirement composed into the catalog |
| `vectors/catalog/identified-relationship-record.msgpack`, `validity-entity-record.msgpack` | The atom envelopes of a `proto_db.catalog.Relationship` that carries `identified` (D108) and of a `proto_db.catalog.Entity` that carries `validity` (D109) |
| `vectors/catalog/lineage-role-record.msgpack` | The atom envelope of a `proto_db.catalog.Role` whose `binding` is `lineage` (D111) |
| `vectors/catalog/constraint-hint-record.msgpack` | The atom envelope of a `proto_db.catalog.Constraint` that carries `hint` (agent-ready work, format 9) |
| `vectors/catalog/intent-agent-record.msgpack` | The atom envelope of a `proto_db.catalog.Intent` that carries `agent` (agent-ready work, format 9; D138) |
| `vectors/catalog/intent-runs-as-record.msgpack` | The atom envelope of a `proto_db.catalog.Intent` that carries `runs_as` (agent-ready work, format 9; D149) |
| `vectors/catalog/scope-entity-record.msgpack`, `authenticated-attribution-record.msgpack`, `authenticated-statement-record.msgpack` | The atom envelopes of a `proto_db.catalog.Entity` that carries `scope` (D115), of a `proto_db.catalog.Attribution` that carries the authenticated fields and of a `proto_db.catalog.Statement` that carries `authenticated` (D117; agent-ready work, format 9) |
| `vectors/catalog/migration-record.msgpack` | The atom envelope of a `proto_db.catalog.Migration` (alias 38) whose `from`, `to` and `conversion` are refs to catalog records (field kind `RECORD`) |
| `migrations_model.json` | The migration statements of the migrations vector over `catalog_model.json` (`catalog`): a rename of `conformance.sales.Order.date` to `placed_on` accepted and later replaced to move it to `complete`, a change of type of `conformance.sales.RushOrder.priority` from `int` to `bool` with its conversion, and a retirement of `conformance.sales.Product.list_price`; and `conversions`, stored record states with the state they convert to |
| `vectors/catalog/promote-note-canonical.msgpack` | The canonical form of `catalog_model.json` composed with the `promote_note` statements of `promote_note_model.json` (D82): a promotion leaves its field as it is, its statement joining the field's provenance |
| `promote_note_model.json` | The `promote_note` statements of the promote_note vector over `catalog_model.json` (`catalog`): the promotion of the note `name` of `conformance.sales.Product` and of the note `number` of `conformance.sales.Order` (inherited by `RushOrder`) with a conversion; and `conversions`, stored record states with their entity's notes and the state they convert to |
| `vectors/catalog/data-extensions-canonical.msgpack` | The canonical form of `catalog_model.json` composed with the statements of `data_extensions_model.json` (D76): data extensions folded as layer 2, before every other statement |
| `data_extensions_model.json` | The statements of the data extensions vector over `catalog_model.json` (`catalog`): a data extension of `conformance.sales.Customer` (module `data:crm`: a field, a computed attribute, an optional role with its inverse, an operational rule, the type's meaning), a definition of the new field committed after it, a data extension of `conformance.sales.Order` (module `data:sales`: a field its subtype inherits, a new label of a code field) and a later `data:crm` extension restating the field's meaning; their ids do not sort in commit order |
| `catalog_model.json` | The neutral model of the catalog vector (`proto_db.catalog.model`): types `conformance.sales.Customer`, `Order`, `OrderLine` and the subtype `RushOrder`, modules `base`, `conformance.catalog_base` and `conformance.catalog_sales` |
| `vectors.sha256` | The SHA-256 of every vector file and of `manifest.json`, sorted by path; `format-spec.rst` states this file's own digest |
| `vectors/cluster/<uuid>.seg` | The segment of one cluster commit: a `SpaceRoot` with its lease term, epoch and predecessor |
| `vectors/cluster/roots.log` | An acceptor log holding every entry kind (1 to 6), each listed field by field |
| `vectors/cluster/roots-torn.log` | The same log with a torn tail (its last frame cut) |
| `vectors/cluster/ranges.log`, `segments.log` | The other two framed logs of a cluster node |
| `vectors/cluster/messages/*.frame` | One wire frame (4-byte big-endian length, then msgpack) of every message type |
| `generate.py` | The script that wrote all of the above |
| `typed.py` | The notation, in Python (build a value from its description); describing values and databases is `proto_db/tools/notation.py`, which `python -m proto_db.tools.verify` prints |
| `model.py` | The application type of the vectors, `conformance.Invoice` |

## The notation

Every description is a JSON object with one key.

**Values** (canonical values, what the codec decodes):
`{"nil": null}`, `{"bool": true}`, `{"int": "-5"}` (decimal text: JSON numbers lose precision),
`{"float": "0x1.8000000000000p+0"}` (C99 hexadecimal; `"nan"`, `"inf"`, `"-inf"`),
`{"str": "..."}`, `{"bytes": "00ff"}` (hexadecimal), `{"decimal": "1.20"}`,
`{"date": [y, m, d]}`, `{"time": [h, mi, s, us, fold, tz]}`,
`{"datetime": [y, m, d, h, mi, s, us, fold, tz]}` with `tz` = `null`,
`["fixed", offset_us, name]`, `["instant", key]` (the fields are the UTC instant, fold 0) or
`["zone", key]` (a time's zone; in a datetime only the format-3 wall-clock form), `{"timedelta": [days, seconds, us]}`, `{"uuid": "<32 hex>"}`,
`{"list": [...]}`, `{"tuple": [...]}`, `{"map": [[key, value], ...]}` (in order),
`{"missing": true}`, `{"unknown": true}` (`UNKNOWN`, format 8), `{"no_value": true}` (`NO_VALUE`, format 8; the agent interface spells both the same way),
`{"mutable": "name"}`,
`{"ref": {"segment": "<32 hex>", "offset": n, "type": "type name"}}`.

**Stored objects** (database contents): `{"object": type, "attrs": [[name, ...], ...]}` (a
record, attributes sorted by name), `{"opaque": type, "attrs": [...]}` (a record of a type the
reader has no class for), `{"registry": type, "attrs": [...]}` (a record of one of the runtime
registry's types: `proto_db.registry.ModuleList`, `proto_db.registry.Catalog`), `{"catalog": type, "attrs": [...]}` (a
record of one of the semantic catalog's types, `proto_db.catalog.SemanticCatalog` to `proto_db.catalog.Statement`,
attributes sorted by name), `{"collection": type, "elements": [...]}` (List, Set) or
`{"collection": type, "items": [[key or element, value or count], ...]}` (the dictionaries,
CountedSet), in the collection's iteration order. A record with parents also has `"parents": [...]`, its parents in
order: records described as stored objects, registry names as `{"str": name}`.

**Raw msgpack data** (atom record envelopes, root records, cluster messages):
the same scalars, plus `{"array": [...]}` and `{"mpmap": [[key, value], ...]}` for msgpack
arrays and maps.

## Using the vectors in another implementation

A reader passes when, for every entry of `manifest.json`:

1. `values`: decoding the file gives the described value; encoding that value gives the
   file's bytes again (a writer's check).
2. `values_decode_only`: legacy forms (format 2 references, a built-in type spelled by name,
   an alias, a format-3 zone datetime, msgpack's wider encodings).
   Decoding gives the described value; re-encoding gives the bytes of the `canonical` file,
   never the legacy form. `values_read_not_rewritten`: format-3 maps whose keys the map-key
   rule forbids (a zone datetime, NaNs with one encoding); decoding gives the described value,
   and encoding it again is refused (ProtoValidationError).
3. `invalid`: reading the file at its `layer` is refused with the listed `error`:
   `corruption` (ProtoCorruptionError), `not_supported` (ProtoNotSupportedError) or `protocol`
   (a cluster receiver drops the connection). Layers: `value` (one canonical value), `atom`
   (an atom record payload, loaded as a reference to `type`), `record`, `segment` (a segment
   header), `root` (a root record), `log` (a framed log of `kind`), `roots_log` (an acceptor log,
   decoded entry by entry), `message` (bytes received on a cluster connection).
   The `value-depth-over-*` inputs are one MessagePack container deeper than `MAX_VALUE_DEPTH`
   (their bytes come from a raw msgpack packer: no conforming writer produces them); a reader
   refuses them as `corruption`, whatever the depth its own stack would allow.
4. `order`: the values of `ascending` are in strictly ascending key order; each group of
   `equal` is one key; the `unorderable` values cannot be keys.
5. `hashes`, `atom_hashes`, `exact_tokens` and `atom_tokens`: your hash function and exact
   tokens give these results (a token is given as hexadecimal bytes: it is the value's canonical
   encoding, with every atom written as `{"@ref": nil}`). They matter to any writer of a set, hash
   map or index.
6. `framing`: each header, record and root decodes to the listed fields and re-encodes to the
   same bytes.
7. `database`: walk the segment from offset 26; each record is at the listed `offset`, has the
   listed `kind`, `size`, `tag`, `type`, `oid` and decoded `state` (attributes in the written
   order), and re-encodes to the same bytes. Then open the space as a database: following
   `space.root` -> `SpaceRoot` -> `databases["db"]` -> `DatabaseRoot`, the content you read must
   be `contents` (`roots` lists each root object with collections expanded in their iteration
   order, `object` entries list a record's attributes sorted by name; `indexes` gives each
   index's type and whether it has format-4 member tokens; `ivf` gives the trained centroids
   and the list number of every stored vector, which your list assignment must reproduce).
   Records whose `canonical` is true re-encode byte for byte; the others are legacy forms
   (`legacy`: an alias, a format-3 zone datetime) that re-encode canonically.
   Do the same for `legacy_database`, a format-3 space: its indexes validate before any change
   (stale, not corrupt), and after a change of a collection its index must have been rebuilt
   with format-4 tokens. Records whose `rewritable` is false hold a format-3 map key form:
   they decode to the listed state, and encoding that state again is refused.
   `misfiled` lists the roots format 3 misfiled (a `(str, Enum)` member written as
   `"LegacyColor.RED"` but filed as `"red"`): your integrity check must report them, and a
   rebuild of each must hold every key listed.
8. `cluster`: the segment as in step 7; each log decodes to the listed entries (`roots_log`
   gives every entry's size and `fields`, from which your encoder must rebuild the entry's
   bytes -- `records` items are `[segment, offset, size]` of records in the cluster segment --,
   the commit's root and base, and what a reader of the log concludes in `loaded`);
   `roots_log_torn` is read with its torn tail dropped (`valid_end`, `entries`); each message
   frame decodes to the described message and re-encodes to the same bytes.

9. `polyglot_database`: as `database`; the record of `opaque_type` must be read without a class
   for it, its fields readable, and kept byte for byte when the record that references it is
   changed and committed again.

10. `parents_database`: as `database`, for each of its `segments` (format 4, then format 5).
    A record whose envelope has the key `p` lists its decoded parents in `parents`, in order
    (references as `ref`, registry names as `str`), and re-encodes to the same bytes with `p`
    after `s`. The root record is version 5, and the contents list each record's `parents`.

11. `registry_database`: as `parents_database`. The records of `proto_db.registry.ModuleList`
    (alias 22) and `proto_db.registry.Catalog` (alias 23) use the feature `registry` and so are
    in the format-5 segment. The root `__currentModules` lists `installed` (each with the
    dependencies its module declared) in installation order; the root `__catalog` maps each of
    `catalog_names` to a record whose parents are exactly that name. The contents describe both
    roots as `registry`, with their fields as `attrs`.

12. `values_depth`: `max_value_depth` is `MAX_VALUE_DEPTH` (1022), the deepest nesting of
    MessagePack containers a value may have (format spec, "Value nesting depth": a list adds 1, a
    `@tup` 2, a `@map` 3, a tag 1, 2 or 3 by the arrays in its body). Each entry describes its
    value as `levels`, `[kind, count]` pairs from the outside in (`list`, `tuple`, `map`: a map
    of one pair whose key is the string `"k"`, or `keymap`: a map of one pair whose key is the
    inner value and whose value is the string `"v"`), around `leaf` (a value description, an
    empty container included: it counts like any other); `containers` is the file's depth. Decoding the file and encoding the value give each other, and one more
    list around the value is refused by a writer (ProtoValidationError). Readers and writers
    accept these depths and refuse one container more; the vectors nest deeper than recursion in
    many languages allows by default.

13. `catalog_database`: as `registry_database`, for its `segments` (format 4, then format 6). The
    records of the semantic catalog's types (aliases 24 to 34, `proto_db.catalog.SemanticCatalog`
    to `proto_db.catalog.IntentRecord`) use the feature `catalog` and so are in the format-6 segment,
    whose first record is one of them; none has parents. The root record is version 6. The contents
    describe them as `catalog`, with their fields as `attrs`: the root `__semanticCatalog` holds the
    catalog of `model` (`catalog_model.json`, the neutral model: reading the records back into it must
    give that file's content, with no field at its default), and the root `__intentLog` a List of two
    IntentRecords whose `transaction` is `intent_log_version`, the version of the database that holds
    them. The file `canonical` is the catalog's canonical form (format spec, "Composition and the
    canonical form"): computing it from the model, and from the stored records, must give its bytes.

14. `expressions`: the evaluation vectors of the expression language (format spec, "The expression
    language"); they are manifest entries, with no file. Each entry has an `id`, an `ast` (the tree as
    JSON arrays, its operators and names as JSON strings, the operand of every `const` node as a value
    description), an `element` (a stored-object description of an unsaved record: `object` records of
    `proto_db.core.dbobject.DBObject`, `collection` Lists, values) and `expected`. It may have `cells`,
    `[cell name, record]` pairs: what the identity handles (`mutable`) it holds designate, read through
    the reader; and `defaults`, `[attribute, value]` pairs: the catalogued defaults of the element's
    own type (the other records of the entry have none). A record built from a description is a new
    record with its own oid, so the vectors repeat members as handles (identified by their cell name),
    never as records. Check the tree as outside a query, then
    evaluate it on the element: the result must be `expected` exactly (a value description, a decimal
    with its exponent; a `via` gives a `tuple` of the members reached, in first-reached order), or the
    refusal `{"error": "validation"}` (ProtoValidationError) or `{"error": "not_supported"}`
    (ProtoNotSupportedError, a reserved operator), whether the check or the evaluation raises it.

15. `attribution_database`: as `registry_database`, for its `segments` (format 4, then format 8). Its
    first commit declares no attribution: that version's DatabaseRoot has no `attribution` key (unknown).
    Its second commit is attributed: the record of `proto_db.catalog.Attribution` (alias 35, the feature
    `semantic_evolution`) opens the format-8 segment, whose first record it is, with no parents; the
    DatabaseRoot of that version (`attribution.version`) carries `attribution`, a ref to it, whose fields
    are `attribution.fields`. The root record is version 8: a reader of format 7 refuses it.

16. `statements`: the statements of the evolving semantic model (format spec, "Statements"). `model`
    (`statements_model.json`) lists statements as items: their fields by name, with `transaction` and
    `sequence`, the commit order. Compose the catalog of `catalog` (`catalog_model.json`) with the
    statements in force in `(transaction, sequence)` order, never in id order (the ids do not sort in it).
    A statement is in force when its status is `accepted` and no statement that retires it supersedes it:
    a retraction or a withdrawal retires its target, a replacement retires its target only while the
    replacement is itself in force (retracting `stmt#5…` restores `stmt#b…`). A definition of an element
    reaches the copies its subtypes inherit unless a more specific type redefines that element's meaning,
    in the code or by a definition in force, whatever the commit order (`stmt#6…` on
    `conformance.sales.RushOrder.total` keeps its text although `stmt#b…` folds after it). Its canonical
    form must be the bytes of
    `canonical`, a map of `code_entities` (the catalog's own entities), `entities`, `module_set` and
    `modules`. `record_value` is a file holding the atom envelope of a `proto_db.catalog.Statement`
    (alias 36, the feature `semantic_evolution`, no parents) whose `value` is a ref to a
    `proto_db.catalog.Extension` record: decoding it gives `state`, and encoding that state gives its bytes.

17. `rules_database`: as `attribution_database`, for its `segments` (format 4, then format 8). The format-8
    segment is opened by the first of the two `proto_db.catalog.ValidationReport` records (alias 37, the feature
    `semantic_evolution`, no parents) of the commit report of version `commit_report.version`: the root
    `__commitReport` of that version is a List of them, whose fields are `commit_report.reports` (a report's
    `violators` is a tuple of cell names; read as a list here). The version `commit_report.dropped_at`, written by a
    commit without a report, has no `__commitReport`. Each of those records is also the entry of its rule in the root
    `__semanticWriteReports` (a Dictionary from a rule name to the report of the latest commit that violated it since
    its latest audit), whose fields are `write_reports.reports`, at the version `write_reports.version` and, unchanged,
    at `write_reports.kept_at` (decision D99). The root record is version 8. `constraint_level` is a file
    holding the atom envelope of a `proto_db.catalog.Constraint` (alias 32) that carries `level`: its features are
    `features` (`catalog` and `semantic_evolution`, decided from the key `level` in its state), so its record is
    version `version` (8); decoding it gives `state`, and encoding that state gives its bytes.

18. `reports_database`: as `rules_database`, for its `segments` (format 4, then format 8), whose format-8 segment
    is opened by the first of the `proto_db.catalog.ValidationReport` records (kind `audit`) the root
    `__semanticReports` of version `audit_reports.version` holds: a Dictionary from a rule name to its latest audit
    report, whose fields are `audit_reports.reports` (a report's `violators` is a tuple of cell names, absent when
    none; read as a list here). The version `audit_reports.replaced_at` holds `audit_reports.replaced`: the next audit
    of one rule replaced its report and the other stayed. `constraint_examples` is a file holding the atom envelope
    of a `proto_db.catalog.Constraint` (alias 32) that carries `examples_conforming` and `examples_violating`
    (each a tuple of maps from an attribute name to a value): its features are `features` (`catalog` and
    `semantic_evolution`, decided from the presence of any of the keys `level`, `examples_conforming` and
    `examples_violating` in its state), so its record is version `version` (8); decoding it gives `state`, and
    encoding that state gives its bytes.

19. `unknown_database`: as `attribution_database`, for its `segments` (format 4, then format 8). The value kinds
    `@unknown` (`UNKNOWN`: the value exists and is not known) and `@novalue` (`NO_VALUE`: it is known not to
    exist), body the integer 0, are valid only as the direct value of a record attribute (D83). The first
    commit's records hold neither and are format 4, byte for byte; the second commit's record `held` holds both
    (`tax_id` UNKNOWN, `score` NO_VALUE), so its features are `semantic_evolution` (decided from the top-level
    values of its state) and it opens the format-8 segment. The root record is version 8: a reader of format 7
    refuses it (ProtoNotSupportedError), never reading either value as nil or as absent. The `values` vectors
    `unknown` and `novalue` give the two wire forms; the `invalid` vectors `value-unknown-*` and `value-novalue-*`
    a body other than 0 and each form inside a list, a tuple or a map key (`corruption`).

20. `migrations`: declared migrations (format spec, "Migrations"; D78). `model` (`migrations_model.json`) lists
    statements of kind `migration` as items, as in step 16; a migration statement's `value` is the item of a
    `proto_db.catalog.Migration` (`op`, `from` and `to`, the element before and after, `conversion`, `state`).
    Compose them over `catalog` as in step 16, a migration at the place of its first acceptance (the replacement
    `stmt#1…` that moves the rename to `complete` keeps the rename's place): a `rename` renames the element and
    every copy its subtypes inherit and appends the old name to their `aliases`, a `change_type` sets
    `value_type`, a `retire` sets `retired`, and each element takes the `storage` its `to` states (when it states
    one). Its canonical form must be the bytes of `canonical`. Then convert each record of `conversions`: the
    migrations of its `type` and its supertypes, in that order, each applied when the record holds the migration's
    `from` storage key and the `to` key differs (an element's storage key is its `storage`, else its `name`; a
    `change_type` moves the value to a fresh key `name~k`, a `retire` to `name~retired`), the value moved to the `to`
    key, through the conversion for a `change_type` (evaluated with the stored record as the current element, the
    converted attribute read under its `from` key); a result not of the new kind (nor nil) is refused. The result
    must be `converted`; `null` means no migration applies and the record converts to itself. `record` is a file holding the atom envelope of a `proto_db.catalog.Migration` (alias 38, the feature
    `semantic_evolution`, no parents) whose `from`, `to` and `conversion` are refs: decoding it gives `state`, and
    encoding that state gives its bytes. A reader of format 7 refuses it.

21. `data_extensions`: data modules (format spec, "Statements", "Data extensions"; D76). `model`
    (`data_extensions_model.json`) lists statements as items, as in step 16; a `data_extension` statement's `value`
    is the item of an Extension (`module` `data:<module>`, `extends`, `entity`, `elements`). Compose as in step 16,
    with layer 2 first: fold `catalog`'s Module items plus one Module item per `data_extension` in force, named by
    its statement id, depending on every catalog module and on the previous data extension in commit order, with the
    normative module fold; put each data extension's `module` before its statement id in every element's and
    entity's `provenance`; then compose the other statements in commit order. Its canonical form must be the bytes
    of `canonical`, whatever order the statements are listed in.
22. `uml`: the ER and UML additions (format spec, "Generalization and enumerations"; D84). `model`
    (`uml_model.json`) holds Module items; compose them in `module_set` order with the normative module fold, plus
    the additions: `abstract` and `complete` are a type's own, `disjoint_with` is stated at both types in code-point
    order, a bounded end (`2..5`) and its inverse keep their spellings, and an `Enumeration` composes by name with the
    declaring modules in `provenance`. Its canonical form must be the bytes of `canonical`. `record` is an
    `Enumeration` atom (alias 39, feature `semantic_evolution`): decode it to the listed `state` and re-encode it
    byte for byte; a reader of format 7 refuses its version.
23. `keys_lifecycles`: the relationship keys and lifecycles (format spec, "Generalization and enumerations",
    "Constraints"; D84, Task 21). `model` (`keys_lifecycles_model.json`) holds Module items; compose them as in step
    22: the relationship's `key`, added by the later module, and the field's `transitions`, restated identically,
    are structural; the module that states the key carries `keys_enforced`, so the composed relationship states
    `key_enforced` true (a key no such module states is described only, and the relationship omits it);
    `transitions` is a map sorted by state in the canonical form. Its canonical form must be the
    bytes of `canonical`. `record` is an `Attribute` atom (alias 29) that carries `transitions`, so it uses
    `semantic_evolution` beside `catalog`: decode it to the listed `state` and re-encode it byte for byte; a reader of
    format 7 refuses its version.
24. `promote_note`: the promotion of a note to a stored field (format spec, "Migrations"; D82). `model`
    (`promote_note_model.json`) lists two `promote_note` migration statements as items, as in step 20, over
    `catalog`; composed as in step 20, a `promote_note` leaves its field as it is (its statement id joins the field's
    `provenance`), and the canonical form must be the
    bytes of `canonical`. Then convert each record of `conversions`, given `notes`, the notes its entity carries at
    the record's version (`null`: the record is read with no identity, so no note is read): a `promote_note`
    applies when the record does not hold the field's storage key and `notes` holds the field's name; the field then
    holds the note's value, through the conversion when the migration states one (evaluated with the record, the
    note's value in the field, as the current element). The result must be `converted` (`null`: the record converts
    to itself).
25. `identity_validity`: relationship identity and valid time (format spec, "Relationship identity", "Valid time";
    D108, D109). `identified_relationship` is a `Relationship` atom (alias 28) that carries `identified` and
    `validity_entity` an `Entity` atom (alias 27) that carries `validity` (`{start, end, kind}`): each uses
    `semantic_evolution` beside `catalog`, so its record is version 8. Decode each to the listed `state` and re-encode
    it byte for byte; a reader of format 7 refuses its version.
26. `lineage`: a role bound by lineage (format spec, "Lineage"; D111). `lineage_role` is a `Role` atom (alias 30)
    whose `binding` is `lineage`: it uses `semantic_evolution` beside `catalog`, so its record is version 8. Decode it
    to the listed `state` and re-encode it byte for byte; a reader of format 7 refuses its version. The lineage links
    of a data record (`~predecessors`, `~successors`) are tuples of handles, existing value kinds, and need no vector
    of their own.
27. `constraint_hint`: the hint of a rule (format spec, "Agent-ready catalog fields (format 9)", "Rule hints").
    `constraint_hint` is a `Constraint` atom (alias 32) that carries `hint`, one sentence telling a caller how to
    recover when the rule refuses: it uses the format-9 feature `agent_ready` beside `catalog`, so its record is
    version 9. Decode it to the listed `state` and re-encode it byte for byte; a reader of format 8 refuses its
    version. The same state without the key `hint` is a `catalog` record of version 6, as before format 9.
    Format 9 renamed two existing vectors and changed nothing else in them: the invalid vectors of the first
    version this revision does not read, `invalid/root-version-9.bin` and `invalid/segment-version-9.bin`, are now
    `invalid/root-version-10.bin` and `invalid/segment-version-10.bin` (version 9 became readable, so the first
    unread version is 10; each still holds a root record or a segment header of that version), and
    `manifest.json`'s `versions` lists format 9 and readable formats 2 to 9.
28. `scopes`: who may see what, and who answers for it (format spec, "Agent-ready catalog fields (format 9)", "Scopes"
    and "Authenticated attribution"; D115, D117). `scope_entity` is an `Entity` atom (alias 27) that carries `scope`
    (`{"keys": {dimension: element name}, "unique_across_slices": [names]}`; or `{"through": role}`, or
    `{"shared": true}`, and optionally `"absent": "shared"`); `authenticated_attribution` an `Attribution` atom (alias
    35) that carries `principal`, `answerable` and `credential` (text: two cell names and a credential identifier)
    beside the declared `agent` and `activity`; `authenticated_statement` a `Statement` atom (alias 36) that carries
    `authenticated` (a map with `principal` and optionally `answerable` and `credential`). Each uses the format-9
    feature `agent_ready` beside its own (`catalog`, or `semantic_evolution`), so each record is version 9. Decode
    each to the listed `state` and re-encode it byte for byte; a reader of format 8 refuses its version. Without those
    fields each is the record of its earlier version (6, or 8). The scope index (marker cells named
    `~scope#<dimension>#<digest>#<cell name>`) and the `proto` module's records (`proto.Principal`, `proto.Role`,
    `proto.Credential`) are ordinary cells and data records, existing value kinds, and need no vector of their own.
29. `intent_agent`: what an agent may do with an intent (format spec, "Agent-ready catalog fields (format 9)", "Agent
    modes of intents"; D138). `intent_agent` is an `Intent` atom (alias 31) that carries `agent` (text: `propose`, or
    `allowed`; the default `never` is omitted): it uses the format-9 feature `agent_ready` beside `catalog`, so its
    record is version 9. Decode it to the listed `state` and re-encode it byte for byte; a reader of format 8 refuses
    its version. The same state without the key `agent` is a `catalog` record of version 6, as before format 9. The
    records of the `proto` module that intents applied as a principal write (`proto.Role`'s `intents`,
    `proto.IntentRequest`, `proto.IntentDecision`, `proto.IdempotencyKey`, whose cell names are digests: format spec,
    "Intent requests and idempotency keys") are ordinary cells and data records, existing value kinds, and need no
    vector of their own.
30. `intent_runs_as`: whose rights an intent runs with (format spec, "Agent-ready catalog fields (format 9)", "Whose
    rights an intent runs with"; D149). `intent_runs_as` is an `Intent` atom (alias 31) that carries `runs_as` (text:
    `definer`; the default `caller` is omitted) and no `agent`: it uses the format-9 feature `agent_ready` beside
    `catalog`, so its record is version 9. Decode it to the listed `state` and re-encode it byte for byte; a reader of
    format 8 refuses its version. The same state without the key `runs_as` is a `catalog` record of version 6, as
    before format 9.
31. `scope_ends`: the names of the per-end scope index's buckets (format spec, "Scopes", "The per-end scope index";
    D150). Each entry of `buckets` gives a holder cell name, an end (the qualified name of a `many` end), a dimension
    and a key value (a string, nil, or `{"cell": name}` for a cell handle), with `packed`, the hex of the MessagePack
    bytes of the value's wire form (a handle as `{"@mut": name}`), and `name`, the bucket's cell name:
    `~scope-end#<holder>#<end>#<dimension>#` followed by the first 32 hexadecimal digits of the SHA-256 of `packed`.
    Encode each value and compute each name; both must match. There is no vector file: a bucket is an ordinary cell
    holding a `Set` or a `List` of the end's members, existing value kinds, and is written only by a database whose
    catalog declares scopes (so it uses `agent_ready` already).

For the cross-implementation round trip (R83a), also run the reverse: write a database with
your implementation, open it with ProtoBase (`ObjectSpace(FileStorage(path))`), and compare; `python -m proto_db.tools.verify <path>`
does the ProtoBase side in one command (exit 0, and the content dumped in this notation).

Beyond the vectors, `test_catalog_cross_language.py` compares an implementation's step-6 output and
catalog canonical form with ProtoBase's for one database of the semantic-model demo (environment
`PROTODB_ST_STEP6_DB`, `PROTODB_ST_STEP6_OUTPUT`, `PROTODB_ST_CANONICAL`; skipped when unset). The
procedure is `docs/kit/semantic/protoBaseST-handoff.md`.

## Regenerating

```
python -m tests.conformance.generate
```

Only when the format changes on purpose: the test checks the committed files and never
regenerates them. The generator makes oids, segment UUIDs, the database origin and commit
times deterministic, so a regeneration with an unchanged format rewrites identical bytes and
`git diff` shows exactly what a format change changed. Update `format-spec.rst` in the same
commit, including the pinned digest of `vectors.sha256` in its "Format stability" section
(`sha256sum tests/conformance/vectors.sha256`).
