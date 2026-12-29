# Ten questions for the demonstration database

The demonstration database (`examples/demo/build_demo.py`, decision D125) holds two companies, the business units
**North** and **South**, each with its price list and its orders. Connect an MCP client to the server (see the
README's "Try it") and ask these questions. Each one has a single expected answer, and the test
`tests/unit/test_demo_questions.py` asks all ten through the MCP tools, in process and over HTTP, and compares the
answers.

Who asks:

- **anonymous**: a request with no key. The server reads it as `public-reader`, which is bound to North.
- **north**: the key of `north-analyst`, bound to North.
- **south**: the key of `south-analyst`, bound to South.

The keys are written to `keys.json` by the build (in the container, `/srv/demo/keys.json`). They are demonstration
keys and open nothing but this database.

The build is deterministic, so the answers never change. Cell names and keys are random, but no answer depends on
them. The one version number a question names is **version 8**, the last version before the pricing desk's
correction (`demo.json`, `before_correction`).

## What each question shows

| | Asked by | Question | Expected answer | What it shows |
|---|---|---|---|---|
| **q01** | anonymous | What is North's price for a widget valid on 15 March 2026, as the database knows it now? | **24.67**, from the agreement valid from 2026-01-01 | Valid time: `query` with `valid_at` reads the agreement in force on that date (D109) |
| **q02** | anonymous | And as the database knew it at version 8, before the pricing desk's correction? | **26.47**, the same agreement as first typed | A correction is not a change in the world: `describe(as_of=8)` gives the version's `ref`, and `query` with `as_of` reads it (D109) |
| **q03** | anonymous | What is North's price for a widget valid on 1 September 2026? | **27.50**, from the agreement valid from 2026-07-01 | A change in the world: `supersede` ended the January agreement and started its successor |
| **q04** | anonymous | North quoted widgets to Northgate: at what agreement was the quote made, and what agreement is in force for it now? | Quoted: 10 at **24.67** (the agreement from 2026-01-01). In force now: **27.50** (the agreement from 2026-07-01) | Lineage: the quote keeps its `agreement` (identity) and follows `current` to the successor in force (D111) |
| **q05** | north | What are North's booked sales? | **1219.10** | The defined concept `booked_sales`, computed inside the caller's slice |
| **q06** | north | What were North's booked sales under the definition in force before the current one, over today's orders? | **725.70** (orders on hold left out, as the CFO's definition said) | `history` gives every definition. The agent runs the previous one's expression over today's data |
| **q07** | north | Who changed the definition of booked sales, most recent first, and why? | **sales-director**: "an order on hold is booked: the credit hold is reported apart, not taken out of the sales". Before that, **cfo**: "an order on hold for credit is not booked until credit releases it" | Attributed statements with their reasons (D95, D107) |
| **q08** | north | What were North's booked sales as the database stood when the CFO's definition took effect? | **632.70** | Bitemporal reading: the CFO's statement's version from `history`, then `query` with `as_of` reads the data and the definition of that version |
| **q09** | anonymous | What are South's booked sales? | **not answerable for this caller**: it is bound to `NORTH` (`whoami`), and no South unit is in its slice | Scopes: another company's records read as absent. Their existence is not disclosed, and the agent says so instead of answering 0 (D116, D118) |
| **q10** | south | What are South's booked sales? | **740.00** | The same question in the other slice: q09's empty answer comes from the scope, not from missing data |

## How the answers are computed

The orders, with the state of each:

| Order | Company | State | Total |
|---|---|---|---|
| 101 | North | A (active) | 446.70 |
| 102 | North | H (on hold for credit) | 493.40 |
| 103 | North | X (cancelled) | 120.00 |
| 104 | North | C (closed) | 186.00 |
| 105 | North | A, booked between the two redefinitions | 93.00 |
| 201 | South | A | 248.00 |
| 202 | South | H | 72.00 |
| 203 | South | C | 420.00 |

- `booked_sales` today (the sales director's definition: every order but a cancelled one): North 446.70 + 493.40 +
  186.00 + 93.00 = 1219.10; South 248.00 + 72.00 + 420.00 = 740.00.
- Under the CFO's definition (neither cancelled nor on hold), over today's orders: 446.70 + 186.00 + 93.00 = 725.70.
- As the database stood when the CFO's definition took effect (order 105 not yet booked): 446.70 + 186.00 = 632.70.

The tool calls behind each answer are in `examples/demo/questions.py`. They are the calls an agent makes: cells and
version references are found through the tools, never known in advance.

## What a question here does not show

- Who entered an order. No tool says who wrote data, only who stated what the data means (D107, h06).
- Writes. The public server is read-only: it offers no `propose`, and its storage is opened read-only (D124).
