# Rule Semantics

## Evaluation Pipeline

1. Parse Locy program.
2. Build dependency graph.
3. Validate types/schema compatibility.
4. Stratify rules.
5. Evaluate each stratum to fixpoint.
6. Execute the commands (`QUERY`, `DERIVE`, `EXPLAIN`, `ABDUCE`, `ASSUME`, Cypher) in program order. A command reads the state every earlier command left: after a `DERIVE` or a Cypher write, later commands read the facts derived again in the new state (see [Commands run in sequence](#commands-run-in-sequence)).

## Two-Phase Execution

Locy execution is split into two distinct phases with different execution engines:

**Phase 1 — Strata Evaluation (DataFusion)**

Rules compile to DataFusion `LogicalPlan` nodes. The query engine runs them through a fixpoint loop per stratum. Expression functions (`similar_to()`, etc.) have full access to storage, schema, and the Xervo embedding runtime.

**Phase 2 — Command Dispatch (Row-Level)**

After strata converge, commands (`QUERY`, `DERIVE`, `ABDUCE`, `ASSUME`) execute in program order on materialized `Vec<Row>` facts. WHERE filters use a lightweight row-level evaluator. This path supports vector cosine similarity but not auto-embedding, FTS, or multi-source fusion.

| Context | Execution | Vector | Auto-Embed | FTS |
|---------|-----------|--------|------------|-----|
| Rule `MATCH ... WHERE/YIELD` | DataFusion | ✓ | ✓ | ✓ |
| Rule `ALONG / FOLD / REQUIRE / post-FOLD WHERE` | DataFusion | ✓ | ✓ | ✓ |
| `DERIVE ... WHERE` | In-memory | ✓ | ✗ | ✗ |
| `ABDUCE ... WHERE` | In-memory | ✓ | ✗ | ✗ |
| `QUERY ... WHERE` | In-memory | ✓ | ✗ | ✗ |

## Commands run in sequence

A program's commands behave exactly like the same commands run one after
another, each as its own `tx.locy(...)` call, in one transaction. A `DERIVE`
that derived something, or a Cypher write (`CREATE`, `MERGE`, `SET`,
`DELETE`, ...), changes the graph, and every later command reads the changed
graph and the rule facts derived from it:

```locy
CREATE RULE link AS MATCH (a:Person)-[:KNOWS]->(b:Person) DERIVE (a)-[:LINK]->(b)
CREATE RULE linked AS MATCH (a:Person)-[:LINK]->(b:Person) YIELD KEY a, KEY b

QUERY linked RETURN a.name AS a, b.name AS b   // no LINK edges yet: no rows
DERIVE link                                    // {affected: 3}
QUERY linked RETURN a.name AS a, b.name AS b   // the three derived edges
```

- After a write, only the strata the write can affect are derived again, when
  the next command that reads facts runs; the rest keep their facts.
  Consecutive writes are folded into one re-derivation, and nothing is derived
  after the last write. `stats.sequenced_strata_evaluated` and
  `stats.sequenced_strata_reused` show the split. A program with no write
  command derives nothing again.
- `ASSUME` and `ABDUCE` write only to a hypothetical state they discard, so a
  later command does not see their changes. `EXPLAIN RULE`, `QUERY` and
  Cypher reads change nothing.
- `tx.locy(...)` writes into the transaction; it commits or rolls back with
  it. `session.locy(...)` writes nothing to the database: its writes land in an
  overlay the program's later commands read, and come back as one
  `derived_fact_set`, which `tx.apply(...)` replays in one transaction, so the
  whole program's writes take effect together. A session-level `DERIVE` that
  connects a node an earlier command of the same program created is refused
  (the replay gives that node a new id); use `tx.locy(...)` for such programs.
- A program's `$params` reach every command: the `WHERE` of `QUERY`, `DERIVE`,
  `EXPLAIN RULE` and `ABDUCE`, a `DERIVE` head's property maps, and a Cypher
  command, one after a write included. `tx.apply(...)` replays the writes with
  the values they ran with.
- `$x` and `x` are two names: `QUERY r WHERE x = $x` compares the column `x`
  with the parameter `x`. A `$name` that was not supplied is an error
  (`ParameterMissing`) wherever it is read.
- `result.derived` holds every rule's facts as they stood before the first
  command. Read a later state with a `QUERY` after the write.

### In a session, a transaction and a scratch transaction

| | `session.locy` | `tx.locy` | `session.scratch()`, then `locy` |
|---|---|---|---|
| Reads | the last committed state | the transaction's state, its own writes included | as `tx.locy` |
| Writes | come back as `derived_fact_set` | go into the transaction | are discarded at the end |
| Rules it knows | the session's | the session's and the transaction's | the same |
| `$session.<key>` | from `session.params()` | the same | the same |

Because a session-level program takes effect only when its writes are applied, `session.locy`
refuses what cannot be deferred: a schema statement (`CREATE LABEL`, `CREATE VECTOR INDEX`, ...),
an administrative statement, a procedure of either kind, and a procedure that declares external
side effects. Run those with `session.run()`, or the program with `tx.locy()`. An `ASSUME` body
refuses them everywhere, because its state is discarded.

A program that fails after one of its commands wrote leaves half its writes in the transaction.
The transaction is then **rollback-only**: every later statement and `commit()` fail with
`TransactionRollbackOnly` (Python: `UniTransactionRollbackOnlyError`), and only `rollback()`
remains. A program that fails before its first write, a compile error for example, leaves the
transaction as it was. To try a program whose failure must not cost the transaction its other
work, run it in a transaction of its own.

The row-level evaluator (also used for `QUERY ... WHERE / RETURN / ORDER BY` and
`EXPLAIN RULE ... WHERE`) answers operators as a Cypher `RETURN` does: `+`
concatenates strings and lists, appends to a list, concatenates a string with a
number, boolean or temporal (`'a' + 1` is `'a1'`), and adds a duration to a
temporal; integer overflow and integer division by zero are errors; `^` is
always a float; `=` over lists or maps holding `NULL` is `NULL`; durations do
not order (`duration('P1D') < duration('PT25H')` is `NULL`); `=~` matches a
regular expression; `STARTS WITH` / `ENDS WITH` / `CONTAINS` over a non-string
is `NULL`; any operator over `NULL` is `NULL` except Kleene `AND` / `OR`; and
`AND` / `OR` with a non-boolean operand is a type error.

## Incremental Re-evaluation

A write command, an `ASSUME` and every `ABDUCE` candidate change the graph the rules are read from.
Locy then derives again only the strata the change can reach. A stratum is derived again when one of
its rules

- reads what was written: a node pattern whose labels fit a node that was created, deleted or
  relabeled, a relationship pattern whose types fit a created or deleted relationship, or a
  property that was set;
- refers with `IS` or `IS NOT` to a rule that is derived again; or
- calls something whose inputs cannot be read off its text: a subquery or pattern comprehension, a
  generator, a model, a function of a plugin, a retrieval function such as `similar_to`, or a
  non-deterministic function such as `rand()`.

Everything else keeps its facts, so the answers are those of a full evaluation. To profit, name
labels and relationship types in patterns: `MATCH (a)-[r]->(b)` fits every write.
Deleting a node counts as a change of every label and type, because its other labels and its
detached relationships are not in the statement; `SET n = {...}` and `SET n += ...` count as a
change of every property.

`LocyStats` counts the split: `sequenced_strata_evaluated` and `sequenced_strata_reused` after a
write command, `hypothetical_strata_evaluated` and `hypothetical_strata_reused` in `ASSUME` and
`ABDUCE`.

## Which Rows Are One Fact

A fact is a row of its rule, so a row derived twice is one fact. Two rows are the
same when their values are equivalent as in Cypher's `DISTINCT`:

- `1` and `1.0` are one value, and so are `0.0` and `-0.0`, two spellings of one
  instant, and lists or maps of such values;
- all `NaN`s are one value, and so are all nulls;
- integers compare with floats exactly: `9007199254740993` and
  `9007199254740992.0` are two values;
- a node is never its id: `KEY n` and `KEY 7` do not meet.

The same rule holds for a `KEY`, a `FOLD` group, `BEST BY`, `PRIORITY`, the
grouping and `DISTINCT` of `QUERY`, and the facts `EXPLAIN RULE` names.

`IS` and `IS NOT` compare with `=` instead. They differ from the above for null and
`NaN`, which equal nothing: such a value matches no fact, so `IS NOT` keeps its row.

A merged fact shows one of its spellings, whatever the order the rows are stored or
read in:

- within a round of evaluation, and for the `KEY` of a `FOLD`, the integer before the
  equal float, `0.0` before `-0.0`, and otherwise a fixed order of the encodings;
- in a recursive rule, a fact keeps the spelling of the round that first derived it.

A recursive rule treats floats less than about 1e-12 apart as one while it looks for
its fixpoint: a sum that only differs by the order of its terms must not go round for
ever. The facts keep their exact values. A rule without recursion compares exactly.
[Exact probabilities](advanced/probabilistic-logic.md) follow the same rule: every
derivation merged into a fact counts in the fact's probability.

## Semi-Naive Evaluation

Within a recursive stratum, Locy only re-evaluates rules using *newly derived* facts (the delta) rather than all known facts each iteration. For a transitive closure an iteration then costs its new facts, not all facts so far:

```
Iteration 0: delta₀ = base facts from MATCH
Iteration 1: delta₁ = evaluate(rules, delta₀) − known_facts
Iteration 2: delta₂ = evaluate(rules, delta₁) − known_facts
...
Iteration n: deltaₙ = ∅ → fixpoint reached
```

One exception: a rule whose folded value is read by a self-reference in the same
stratum publishes a full per-KEY snapshot rather than a delta, because an
aggregate is a whole-relation quantity — see *What a self-reference reads* below.


## Overloaded Rules

Multiple `CREATE RULE` clauses sharing one name define one logical relation: its facts are the
union of what the clauses derive. Clauses can be prioritized where supported.

The clauses must agree on what the relation is:

- They yield the same column **names**, each with the same `KEY` and `PROB` marking; the order
  may differ. Name a column with `AS` where a clause's expression would name it differently
  (`YIELD KEY a, KEY c AS b`).
- Every clause that folds states the same `FOLD` names and aggregates (each over its own
  argument), post-FOLD `WHERE`, `REQUIRE` and `BEST BY`, and yields the same expression under
  each non-KEY column, because these apply to the union. A clause without `FOLD` seeds the fold
  and states none of them. In a rule without `FOLD`, every clause states the same `BEST BY` or
  none does.

A disagreement is a compile error (`YieldSchemaMismatch` or `ClauseMismatch`).

## Negation Rules

`IS NOT` requires stratification-safe dependencies. Cyclic negation is rejected at compile time.

If the referenced rule exposes a `PROB` column, `IS NOT` becomes probabilistic complement (`1 - p`) rather than Boolean anti-join. Rules without a `PROB` column keep standard Boolean negation.

Symmetrically, a positive `IS` reference to a `PROB` rule from a rule with a `PROB` column multiplies the referenced probability `p` into the row's `PROB` value, unless the row's `PROB` expression already reads `p` as a product factor (the count-once rule). See [Probabilistic Logic](advanced/probabilistic-logic.md#positive-is-references-to-a-prob-rule).

## Monotonic Recursion

Recursive aggregation requires monotonic operators. Non-monotonic recursive shapes are rejected at compile time with `NonMonotonicInRecursion`.

Monotonicity is decided by the aggregate registry: the compiler reads the aggregate's `monotone_join` semilattice flag, falling back to the six built-in `M*` names (`MSUM`, `MMAX`, `MMIN`, `MCOUNT`, `MNOR`, `MPROD`) only when the registry has no entry for the name. So `MIN`, `MAX`, `COUNT`, `COUNT(*)` and `COLLECT` are legal inside recursive strata too; `SUM` and `AVG` are non-monotone and rejected.

Monotone does not imply convergent. `COUNT`, `COLLECT`, `MSUM` and `MCOUNT` are monotone but unbounded — they have no top element. For the ones the fixpoint loop tracks row by row (`COUNT`, `MSUM`, `MCOUNT`) that means a recursive fold can run to `max_iterations` instead of reaching a fixed point; the iteration cap is the backstop. `COLLECT` is the exception: it has no row-level accumulator and is assembled after the fixpoint, so it does not itself keep the loop iterating.

### What a self-reference reads

A rule inside a recursive stratum can reference itself. What that reference
binds depends on whether the rule aggregates:

- **The rule carries `FOLD`** — the reference sees **one row per KEY, carrying
  that KEY's folded value** as of the previous iteration. A rollup therefore
  composes one level at a time: a parent folds its children's values, and each
  child has already folded its own.
- **The referencing clause carries `ALONG`** — it sees the pre-fold rows, one
  per derivation. `prev.x` accumulates a value along a single *path*, and a
  per-KEY aggregate is not defined per path. This is decided per clause, so a
  sibling clause of the same rule that folds an inherited value still reads the
  folded view.
- **The rule carries `REQUIRE`** — the folded value the reference sees is
  filtered by it, every iteration. That is what makes `REQUIRE` constrain the
  recursion: a group below the threshold is not visible to the self-reference,
  so nothing downstream of it is derived. A post-FOLD `WHERE` does *not* do
  this — it is applied once, after convergence, so the reference still reads
  the unfiltered value. See
  [ALONG, FOLD, BEST BY](advanced/along-fold-bestby.md#require-when-the-threshold-is-part-of-the-definition).
- **A reference to a lower stratum** always reads that rule's published, folded
  facts. It always has.

```
// Parts that contain other parts; the rest are leaves
CREATE RULE assembly AS
  MATCH (p:Part)-[:CONTAINS]->(:Part)
  YIELD KEY p

CREATE RULE build AS
  MATCH (p:Part) WHERE p IS NOT assembly
  YIELD KEY p, 0.5 AS b

CREATE RULE build AS
  MATCH (p:Part)-[:CONTAINS]->(c:Part)
  WHERE c IS build
  FOLD b = MPROD(b)
  YIELD KEY p, b
```

For `TOP → MID → {L1, L2}` with both leaves at 0.5: `MID = 0.5 × 0.5 = 0.25`,
and `TOP` folds `MID`'s single value, so `TOP = 0.25` too.

The distinction is invisible for an associative aggregate over a bare inherited
column — folding a child's rows and folding its folded value agree for `MPROD`
and `MSUM`. It is visible for `MCOUNT`, which counts a node's **children**, not
its leaves, and for any fold whose argument is a computed expression.

Convergence follows the value, not just the row count: for these rules the
fixpoint has settled when no KEY has been added *and* no value has moved.

`MNOR` and `MPROD` are monotonic and bounded, therefore legal inside recursive strata. They assume independent derivations unless `exact_probability` is enabled.

**Plugin-registered aggregates.** Because the verdict comes from the registry, an aggregate registered by a plugin participates in the check on the same terms as a built-in: declaring `monotone_join: true` makes it usable inside a recursive stratum. Load the plugin first and this holds for rules compiled through `session.locy(...)` and for rules registered with `db.rules().register(...)`.

It does *not* extend to reopening a database. Persisted rules are recompiled during open, before any plugin can be added, so a stored rule folding over a plugin aggregate no longer compiles and the open fails naming that rule — unless you open with `skip_invalid_locy_rules(true)`, which drops it with a warning. Rules folding over built-in aggregates (`MIN`, `MAX`, `COUNT`, `COLLECT`, the `M*` names) reload normally.

## Determinism

The facts of a program do not depend on the order its rows are stored or read in, nor
does the spelling a merged fact shows (see [Which Rows Are One Fact](#which-rows-are-one-fact)).

`BEST BY` can use deterministic tie-breaking through config (`deterministic_best_by = true`).

## EXPLAIN RULE

`EXPLAIN RULE name [WHERE ...]` returns one tree. The root stands for the goal; each child is one
derivation of a matching fact, and the children of a derivation are the facts of other rules (or
of the same rule) it referenced. A derivation without children rests on the graph alone.

| Field | Content |
|---|---|
| `rule`, `clause_index` | The rule, and which of its clauses (from 0) derived the fact |
| `priority` | The clause's `PRIORITY`, if it has one |
| `bindings` | The fact's columns |
| `along_values` | The `ALONG` values carried to this step |
| `graph_fact` | A short text of the fact, with the iteration that derived it |
| `proof_probability` | The derivation's own `PROB` value: its local weight times every probability it referenced (1.0 in a rule without probabilities) |
| `neural_calls` | One record for each model call; see [EXPLAIN with NeuralProvenance](advanced/neural-predicates.md#explain-with-neuralprovenance) |
| `children` | The derivations of the facts this one used |

For `A -> B -> C` and the recursive `reachable`, the tree of `reachable(A, C)` is

```text
reachable                             the goal
  clause 1  {a: A, b: C}  [iter=1]    A -> B, and
    clause 0  {a: B, b: C}  [iter=0]  B -> C
```

A fact with a `FOLD` has one child for each derivation it folds, not one for the fact. All of them
show the folded value in `bindings`; what each contributed is in its `graph_fact` (`from {..}`) and
`proof_probability`. In a rule with `BEST BY` or `PRIORITY` and no `FOLD`, the derivations of rows
that were not kept are listed too.

A fact used several times is expanded where it first appears. Elsewhere it is a leaf marked
`(derived above)`, `(cycle)` when it lies on its own path, or `(depth limit)` where
`max_explain_depth` cuts the tree. An evaluation that will be explained records every derivation
as it goes, so an `EXPLAIN RULE` anywhere in a program makes the whole program slower.

## Limits and Guardrails

Key guardrails come from `LocyConfig`:

- `max_iterations`
- `timeout`
- `max_derived_bytes`
- `max_explain_depth`
- `max_slg_depth` (deprecated, no effect; setting it warns)
- `strict_probability_domain`
- `probability_epsilon`
- `exact_probability`
- `max_bdd_variables`
- `top_k_proofs`
- `deterministic_best_by`

See [Errors & Limits](reference/errors-limits.md) for operational guidance.
