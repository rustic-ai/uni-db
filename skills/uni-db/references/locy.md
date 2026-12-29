# Locy Reference

Locy (Logic + Cypher) is a Datalog-inspired logic programming language extending OpenCypher with recursive rules, path accumulation, aggregation, probabilistic inference, hypothetical reasoning, abductive inference, and graph materialization. Every valid Cypher query is a valid Locy program. Locy compiles rules into execution plans that run inside Uni's DataFusion-based query engine.

## 1. When to Use Locy vs Cypher

| Task | Cypher | Locy |
|------|--------|------|
| Simple CRUD, one-shot pattern matching, schema DDL | Yes | Overkill / not supported |
| Transitive closure / reachability | Awkward (`[*]` paths) | Natural (recursive rules) |
| Weighted shortest path | Not expressible | ALONG + BEST BY |
| Risk/score propagation | Not expressible | Recursive FOLD |
| Probabilistic inference | Not expressible | MNOR/MPROD + PROB |
| What-if / root-cause / proof traces | Not expressible | ASSUME / ABDUCE / EXPLAIN RULE |
| Graph materialization from reasoning | Manual CREATE | DERIVE |
| Permission resolution with priorities | Complex workarounds | PRIORITY rules |

---

## 2. Program Structure

```
MODULE namespace.path              // Optional module namespace (at most one)
USE other.module { rule1, rule2 }  // Import a registered module's rules (see §13)

// Statements: rules and commands (any order, any count)
CREATE RULE ... AS ...
QUERY rule_name WHERE ... RETURN ...
DERIVE rule_name
ASSUME { ... } THEN { ... }
MATCH (n) RETURN n                 // Plain Cypher passthrough
```

Rules are compiled first (grouped, stratified, typechecked). Commands execute second, in order. Cypher statements return `CommandResult::Cypher(Vec<FactRow>)`.

Plain Cypher queries in a program can be combined with `UNION` (dedup) or `UNION ALL` (keep duplicates); `UNION` does not combine Locy commands such as `QUERY`.

---

## 3. Rule Syntax -- CREATE RULE

### Full Syntax Template

```
CREATE RULE name [PRIORITY n] AS
    MATCH pattern
    [WHERE conditions]              // pre-aggregation filter (+ IS / IS NOT refs)
    [ALONG accumulations]
    [FOLD aggregations]
    [REQUIRE conditions]            // definitional threshold (constrains recursion)
    [WHERE conditions]              // post-FOLD filter (HAVING semantics)
    [BEST BY selections]
    (YIELD items | DERIVE patterns)
```

Every clause is optional except MATCH and the terminal (YIELD or DERIVE). The
second `WHERE` (after `FOLD`) is the post-aggregation filter: it runs once the
FOLD aggregates are computed and may reference FOLD output columns and KEY
columns (SQL `HAVING` semantics). There is **no `HAVING` keyword** — it is
spelled `WHERE`, positioned after `FOLD`.

`REQUIRE` takes the same kind of condition but is part of the rule's
*definition*: in a recursive rule it is applied to every iteration, so it
constrains what the rule can derive, where the post-FOLD `WHERE` only filters
the converged answer. See §7.

### Rule Names

```
CREATE RULE reachable AS ...           // Simple name
CREATE RULE acme.risk_score AS ...     // Qualified name
CREATE RULE `my-rule` AS ...           // Backtick-quoted for reserved words
```

Identifiers: `[a-zA-Z_][a-zA-Z0-9_]*`. As a rule name these reserved words need backticks, in any case:

- Locy: `ABDUCE`, `ALONG`, `ASSUME`, `BEST`, `DERIVE`, `EXPLAIN`, `FOLD`, `IS`, `MODEL`, `PREV`, `QUERY`, `RULE`, `THEN`, `TO`, `YIELD`
- Cypher: `ALTER`, `AND`, `AS`, `ASC`, `ASCENDING`, `BY`, `CALL`, `CASE`, `CONTAINS`, `CREATE`, `DELETE`, `DESC`, `DESCENDING`, `DETACH`, `DISTINCT`, `DROP`, `EACH`, `ELSE`, `ENDS`, `FALSE`, `FOREACH`, `FROM`, `IF`, `IN`, `LIMIT`, `MATCH`, `MERGE`, `NOT`, `NULL`, `ON`, `OPTIONAL`, `OR`, `ORDER`, `OVER`, `PARTITION`, `RECURSIVE`, `REMOVE`, `RETURN`, `SET`, `SHOW`, `SKIP`, `STARTS`, `TRUE`, `UNION`, `UNWIND`, `VALID_AT`, `WHEN`, `WHERE`, `WITH`, `XOR`

Variables of a pattern need them for the Cypher words and for `EXPLAIN`, `IS`, `THEN`, `TO` and `YIELD`. A column after `AS` needs none.

### Multi-Clause Union Semantics

Multiple `CREATE RULE` statements with the same name define different clauses of one rule. Results are the union of all clause evaluations. All clauses must have the same YIELD schema (same column count, KEY positions, PROB annotations). Violations produce `YieldSchemaMismatch`.

```
CREATE RULE reachable AS                          // Clause 1: base case
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

CREATE RULE reachable AS                          // Clause 2: recursive case
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

### WHERE Clause

Comma-separated conditions (comma = AND). Four condition types can be mixed:

```
WHERE a IS reachable,                   // IS reference (positive)
      b IS NOT blocked,                 // IS NOT reference (negation)
      a.score > 0.5,                    // Cypher expression
      x IN [1, 2, 3],                   // Cypher expression
      split_words(a.text) -> (word)     // generator predicate (binds `word`)
```

A **generator predicate** `name(args) -> (out1, out2)` is table-valued: for each row the
generator (registered by a plugin, `uni_plugin::traits::locy::LocyGenerator`) emits zero or
more tuples and binds the listed output variables. `split_words` above stands for whatever
generator your plugin registers. A call without `-> (...)` is an ordinary 1:1 predicate.

Full Cypher expression support: comparisons, arithmetic, function calls, `$param` references, `IS NULL`, `CONTAINS`, `STARTS WITH`, `ENDS WITH`, regex, `CASE`, list comprehensions, etc.

---

## 4. IS References

IS references compose rules -- one rule references another rule's derived relation.

### Positive IS References

| Form | Syntax | Binding |
|------|--------|---------|
| Unary | `WHERE x IS flagged` | `x` bound to first KEY column |
| Binary (TO) | `WHERE x IS reachable TO y` | `x`, `y` bound to first two columns |
| Tuple | `WHERE (x, y, cost) IS weighted_path` | All variables bound positionally |

Semantics: a semi-join -- for each MATCH row, check if subject(s) exist in the target rule's derived relation. Additional yield columns beyond bound subjects become available as `__prev_*` variables for ALONG.

Binding count must not exceed target rule's yield schema width (error: `IsArityMismatch`).

**Forwarding value columns.** A non-KEY value column brought in by an IS reference
(e.g. `WHERE (p, c) IS pc_mapped` exposing `pc_mapped`'s `infringement` column) can be
re-yielded and then consumed by a downstream rule. This works for FOLD outputs and
plain value columns alike.

**All-elements idiom.** A FOLD product/count runs over *matched* rows only, so it does
not by itself require that an entire expected set is present. To express "every element
must match," carry a total count and a matched count and keep only equal-count groups:

```
CREATE RULE claim_size AS
    MATCH (c:Claim) WHERE c IS claim_elements TO ce
    FOLD n_total = COUNT(ce) YIELD KEY c, n_total

CREATE RULE pc_mapped AS
    MATCH (p:Product), (c:Claim)
    WHERE c IS claim_elements TO ce, p IS element_mapped TO ce
    FOLD n_mapped = COUNT(ce), infringement = MPROD(mapping_conf)
    YIELD KEY p, KEY c, n_mapped, infringement

CREATE RULE claim_infringed AS                 // all-elements guard
    MATCH (p:Product), (c:Claim)
    WHERE (p, c) IS pc_mapped, c IS claim_size TO n_total, n_mapped = n_total
    YIELD KEY p, KEY c, infringement
```

### IS NOT References (Negation)

```
WHERE x IS NOT blocked            // Postfix form
WHERE NOT x IS blocked            // Prefix form
WHERE x IS NOT rule TO y          // Binary with negation
WHERE (x, y) IS NOT rule          // Tuple with negation
```

| Target rule has PROB? | Semantics |
|-----------------------|-----------|
| No | **Boolean anti-join**: keep rows where subject NOT in target |
| Yes | **Probabilistic complement**: matched rows contribute `1 - p`; unmatched rows contribute `1.0` |

### Stratification

The negated rule must be in a completed lower stratum -- no recursive negation allowed. Violations detected as `CyclicNegation`.

---

## 5. YIELD Clause

### Basic YIELD

```
YIELD a, b.name AS neighbor, cost + 1 AS adjusted
```

Each item is a Cypher expression with optional alias. Without alias, column name is inferred from the expression.

### KEY Columns

```
YIELD KEY a, KEY b, cost
```

KEY marks a column as a grouping key:
- Defines fact identity
- Determines fixpoint convergence in recursive evaluation
- Used as join keys for IS references from other rules
- Implicit GROUP BY for FOLD aggregation

Deduplication is on the **whole row**, not on KEY alone, so a rule may produce
several rows per KEY group -- which is what ALONG and BEST BY rely on. Declaring
no KEY columns removes the grouping, not the deduplication; usually an
anti-pattern in recursive rules.

A FOLD aggregates the **bag of rows its clause emits**, not the set of distinct
row values: N derivations with equal values contribute N times (issue #159).
Deduplication still suppresses re-derivations of the same fact by the same
bindings, which is what makes the fixpoint terminate.

Inside a recursive stratum, what a **self-reference** contributes is the
target's *folded value per KEY*, not the rows behind it (issue #162). A rollup
therefore composes one level at a time: a parent folds its children's values,
and each child has already folded its own. A clause carrying `ALONG` is the
exception — it reads the pre-fold rows, because `prev.x` accumulates along a
single path. The distinction is invisible for an associative fold over a bare
inherited column (`MPROD(b)`, `MSUM(cost)`) and visible for `MCOUNT`, which
counts a node's children rather than its leaves.

### PROB Annotation

```
YIELD KEY a, risk PROB
YIELD KEY a, risk AS risk_score PROB
```

- At most one PROB column per rule (error: `MultipleProbColumns`)
- MNOR/MPROD fold outputs are implicitly PROB (auto-annotated)
- PROB changes IS NOT semantics from Boolean anti-join to probabilistic complement

### Schema Consistency

All clauses of a multi-clause rule must produce the same YIELD schema: same column count, same KEY positions, same PROB annotations.

---

## 6. ALONG (Path-Carried Values)

Accumulates values along recursive traversal paths.

### Syntax

```
ALONG cost = expr
ALONG cost = expr, hops = expr          // Multiple accumulators
```

### prev.field References

```
ALONG cost = prev.cost + e.weight
```

`prev.field` accesses the value from the previous recursive hop. Rules:
- Only valid in recursive clauses (error: `PrevInBaseCase`)
- Must reference an existing column in the target rule's yield schema (error: `PrevFieldNotInSchema`)

### Base Case vs Recursive Case

```
CREATE RULE path_cost AS                              // Base: no prev
    MATCH (a:Node)-[e:EDGE]->(b:Node)
    ALONG cost = e.weight
    YIELD KEY a, KEY b, cost

CREATE RULE path_cost AS                              // Recursive: with prev
    MATCH (a:Node)-[e:EDGE]->(mid:Node)
    WHERE mid IS path_cost TO b
    ALONG cost = prev.cost + e.weight
    YIELD KEY a, KEY b, cost
```

Multiple accumulators are independently computed per hop:

```
ALONG distance = prev.distance + e.length,
      hops = prev.hops + 1,
      max_weight = prev.max_weight
```

---

## 7. FOLD (Aggregation)

Aggregates values across rows sharing the same KEY group.

### Standard Aggregates

| Aggregate | Description | Output Type | In recursion |
|-----------|-------------|-------------|--------------|
| `SUM(expr)` | Sum of values | An exact integer over integers (a float only past the 64-bit range); Float64 over floats | Rejected |
| `AVG(expr)` | Arithmetic mean | Float64 | Rejected |
| `COUNT(expr)` | Count of non-null values | Int64 | Allowed (unbounded) |
| `COUNT(*)` | Count of all rows | Int64 | Allowed (unbounded) |
| `MIN(expr)` | Minimum value | Same as input | Allowed |
| `MAX(expr)` | Maximum value | Same as input | Allowed |
| `COLLECT(expr)` | Collect into a list | List | Allowed (unbounded) |

Recursive use is decided by the monotonicity oracle, which reads each aggregate's
`Semilattice.monotone_join` flag from the plugin registry (falling back to the six
`M*` names below on a registry miss). `SUM` and `AVG` declare `monotone_join: false`
and are rejected in a recursive stratum with `NonMonotonicInRecursion`; the others
are monotone and compile.

`COUNT`, `COUNT(*)` and `COLLECT` are monotone but **unbounded**;
`MIN` and `MAX` are bounded. Unboundedness only bites for the
aggregates the fixpoint loop actually tracks: `COUNT` / `COUNT(*)` carry a row-level
accumulator, so a recursive rule folding over them may never reach a fixpoint and
instead runs out at `max_iterations` -- which surfaces as `UniError::LocyIncomplete`
with reason `IterationLimit` unless `allow_partial` is set. `COLLECT` (like `AVG`)
has no row-level accumulator; the fixpoint loop skips it and it is evaluated after
convergence, so it does not itself keep the loop iterating. The iteration cap is the
backstop, not a convergence guarantee.

Because the oracle is registry-backed, a plugin-registered aggregate declaring
`monotone_join: true` is likewise accepted in a recursive stratum -- via
`session.locy()` and via `db.rules().register(...)`. This does **not** survive a
reopen: persisted rules in `catalog/locy_rules.json` are recompiled during open,
before any plugin can be added (`add_plugin` only exists on an already-open `Uni`),
so a stored rule folding over a plugin aggregate fails the open naming that rule --
unless you open with `skip_invalid_locy_rules(true)`, which drops it with a warning
so you can re-register it after `add_plugin`. Rules folding over built-in
aggregates reload normally.

### Monotonic Aggregates (Declared Lattice Folds)

| Aggregate | Formula | Direction | Identity | Domain |
|-----------|---------|-----------|----------|--------|
| `MSUM(expr)` | `acc + val` (exact over integers, as `SUM`) | Non-decreasing | 0 | Non-negative |
| `MMAX(expr)` | `max(acc, val)` | Non-decreasing | -infinity | None |
| `MMIN(expr)` | `min(acc, val)` | Non-increasing | +infinity | None |
| `MCOUNT(expr)` | `acc + 1` | Non-decreasing | 0 | None |
| `MCOUNT(*)` / `MCOUNT()` | `acc + 1` per row | Non-decreasing | 0 | None |
| `MNOR(expr)` | `1 - (1-acc)(1-val)` | Non-decreasing | 0.0 | [0, 1] |
| `MPROD(expr)` | `acc * val` | Non-increasing | 1.0 | [0, 1] |

Fixpoint converges when: (1) no new KEY tuples produced, AND (2) all monotonic accumulators stable (change < `f64::EPSILON`). An unbounded monotone fold that the loop tracks (`COUNT`, `MSUM`, `MCOUNT`) can fail condition (2) indefinitely; such a rule terminates at `max_iterations` instead. `COLLECT` and `AVG` have no row-level accumulator and are not part of condition (2) at all -- they are computed after the fixpoint.

### Post-FOLD WHERE (HAVING semantics)

A second `WHERE`, placed **after `FOLD`**, filters the aggregated groups (SQL
`HAVING`). There is no `HAVING` keyword — use `WHERE` in the post-FOLD position.
It may reference FOLD output columns, KEY columns and a property of a KEY node (`c.name`); so may `REQUIRE`. Multiple conditions combine
with `AND` (or commas).

```
CREATE RULE heavy_spender AS
    MATCH (c:Customer)-[o:ORDERED]->(:Product)
    FOLD total = SUM(o.amount)
    WHERE total >= 1000        // post-FOLD filter (HAVING)
    YIELD KEY c, total
```

**`total_iterations` note:** non-recursive programs report `total_iterations >= 1`
(one evaluation pass); recursive programs report the fixpoint iteration count.

#### In a recursive rule, the post-FOLD WHERE does NOT constrain the recursion

This is the one place the SQL `HAVING` analogy breaks, and it fails quietly.

In a rule that references **itself**, the post-FOLD `WHERE` is applied **once, to
the converged answer** — not per iteration. The self-reference therefore reads
the rule's *unfiltered* folded value, so rows the threshold excludes can still
derive further rows. Those rows are correctly absent from the output *while
having contributed to it*, which is exactly why the result looks plausible.

A sanctioned `S` owns 60% of `A` and 11% of `B`; `B` owns all of `C`:

```cypher
CREATE (s:Entity {name: 'S', sanctioned: true}),
       (a:Entity {name: 'A'}), (b:Entity {name: 'B'}), (c:Entity {name: 'C'}),
       (s)-[:OWNS {pct: 60.0}]->(a), (s)-[:OWNS {pct: 11.0}]->(b),
       (b)-[:OWNS {pct: 100.0}]->(c)
```

```locy
// Seed: a sanctioned entity is blocked outright.
CREATE RULE blocked AS
    MATCH (e:Entity) WHERE e.sanctioned = true
    YIELD KEY e, 100.0 AS agg

// WRONG if you meant "an owner only counts once it reaches 50%".
CREATE RULE blocked AS
    MATCH (o:Entity)-[s:OWNS]->(e:Entity)
    WHERE o IS blocked            // self-reference: stratum is recursive
    FOLD agg = MSUM(s.pct)
    WHERE agg >= 50.0             // filters the ANSWER, not the recursion
    YIELD KEY e, agg
```

This answers `{S, A, C}`: `B`, at 11%, is filtered out of the result, yet still
satisfies `o IS blocked` for the next hop, so everything it owns is derived anyway.
Splitting the aggregate into its own rule and filtering at the consumer does not
help either — the filter still sits outside the recursion.

The compiler emits a `HavingInRecursivePath` warning for this shape. It is a
compile warning: read `result.compile_warnings` (Rust: `result.compile_warnings()`),
not `result.warnings`.

**When post-FOLD `WHERE` is right:** when the filter is meant to select *what
you see*. A child that the threshold removes from the answer must still have
been visible to its parent while the fixpoint ran — that is the intended
reading for probabilistic rules (issue #162).

#### `REQUIRE` — when the threshold is part of the definition

Use `REQUIRE` when the threshold *defines* the rule: an ownership or
voting-control cutoff, a quorum, a cumulative-risk ceiling, reachability under a
cost budget. It is applied to every iteration's folded snapshot, which is what a
self-reference reads, so it constrains what the recursion can derive.

```locy
CREATE RULE blocked AS
    MATCH (e:Entity) WHERE e.sanctioned = true
    YIELD KEY e, 100.0 AS agg

CREATE RULE blocked AS
    MATCH (o:Entity)-[s:OWNS]->(e:Entity)
    WHERE o IS blocked
    FOLD agg = MSUM(s.pct)
    REQUIRE agg >= 50.0           // constrains the RECURSION
    YIELD KEY e, agg
```

On the graph above this answers `{S, A}` — `B`, at 11%, is excluded, so
nothing downstream of it is derived. The same rule with `WHERE` answers
`{S, A, C}`.

Both may appear on one rule; `REQUIRE` is written first, and reads as
"constrain the derivation, then filter what is shown".

**`REQUIRE` must be one-way.** It is rejected at compile time
(`NonMonotonicFilterInRecursion`) unless the comparison can only ever turn from
false to true as the fixpoint grows: a **lower** bound (`>=`, `>`) over a
non-decreasing fold (`MSUM` over non-negative values, `MAX`/`MMAX`,
`COUNT`/`MCOUNT`, `MNOR`), or an **upper** bound (`<=`, `<`) over a
non-increasing one (`MIN`/`MMIN`, `MPROD`). The direction is the one the
aggregate declares in the plugin registry (`LocyAggregate::direction`), so a
plugin aggregate is checked the same way. Equality is never admissible. The reverse pairings would let a fact be
derived and then withdrawn, which the fixpoint reads as progress rather than
oscillation, so it would run to the iteration limit instead of converging.

In a **non-recursive** rule the direction is not policed and `REQUIRE` means
exactly what the post-FOLD `WHERE` means — one pass, nothing to flip. Writing
`REQUIRE` for a threshold you consider definitional is therefore safe from the
start: the rule keeps that meaning if a self-reference is added later.

### FOLD + BEST BY Restriction

BEST BY cannot be combined with a *declared lattice fold* in the same clause -- semantically contradictory (BEST BY keeps one witness row; a lattice fold aggregates across all of them). Error: `BestByWithMonotonicFold`.

The check is syntactic over the six `M`-prefixed spellings -- `MSUM`, `MMAX`, `MMIN`, `MCOUNT`, `MNOR`, `MPROD` -- and is deliberately decoupled from the monotonicity oracle. So `BEST BY ... FOLD MAX(x)` / `MIN` / `COUNT` / `COLLECT` are legal even though those are monotone in the registry. The guard runs on every rule, not only recursive ones.

---

## 8. BEST BY (Witness Selection)

Retains the single best derivation per KEY group, preserving the full witness row.

```
BEST BY cost ASC                           // Minimum cost (ASC is default)
BEST BY reliability DESC                   // Maximum reliability
BEST BY cost ASC, priority DESC            // Multiple criteria (tie-breakers)
BEST BY e.cost * e.risk ASC                // Any expression, yielded or not
```

When `deterministic_best_by = true` (default), ties are broken by secondary sort on all remaining columns. Enables early pruning during semi-naive evaluation.

```
CREATE RULE shortest AS
    MATCH (a:City)-[r:ROAD]->(b:City)
    ALONG cost = r.distance
    BEST BY cost ASC
    YIELD KEY a, KEY b, cost

CREATE RULE shortest AS
    MATCH (a:City)-[r:ROAD]->(mid:City)
    WHERE mid IS shortest TO b
    ALONG cost = prev.cost + r.distance
    BEST BY cost ASC
    YIELD KEY a, KEY b, cost
```

---

## 9. PRIORITY

Enables defeasible reasoning: higher-priority rules override lower-priority rules for the same KEY group.

```
CREATE RULE access PRIORITY 0 AS        // Default
    MATCH (u:User)-[:MEMBER_OF]->(g:Group {name: 'public'})
    YIELD KEY u, 'allow' AS decision

CREATE RULE access PRIORITY 100 AS      // Exception: admin override
    MATCH (u:User)-[:HAS_ROLE]->(r:Role {name: 'admin'})
    YIELD KEY u, 'allow' AS decision
```

- Higher number = higher priority. Default (when omitted) is 0.
- Applied post-fixpoint: per KEY group, only derivations from highest-priority clause survive.
- Equal-priority clauses contribute all their derivations (union).
- All clauses must either all have PRIORITY or none have it (error: `MixedPriority`).
- A recursive rule cannot have a PRIORITY (error: `PriorityInRecursion`); put it on a rule that reads the recursive one.

---

## 10. Probabilistic Reasoning

### MNOR (Noisy-OR)

Formula: `P = 1 - prod(1 - p_i)`

"Probability that at least one cause produces the effect." Inputs clamped to [0,1] unless `strict_probability_domain = true`.

```
CREATE RULE delivery_risk AS
    MATCH (warehouse:WH)-[route:ROUTE]->(customer:Customer)
    FOLD any_arrives = MNOR(route.reliability)
    YIELD KEY customer, any_arrives PROB
```

### MPROD (Product)

Formula: `P = prod(p_i)`

"Probability that all conditions hold simultaneously." Uses log-space computation when product drops below `probability_epsilon` (default `1e-15`).

```
CREATE RULE system_reliability AS
    MATCH (sys:System)-[:REQUIRES]->(comp:Component)
    FOLD all_work = MPROD(comp.reliability)
    YIELD KEY sys, all_work PROB
```

### PROB and IS NOT Complement

When a rule has PROB and another rule uses IS NOT against it:

```
CREATE RULE risky AS
    MATCH (a:Account)-[s:SIGNAL]->(f:Flag)
    FOLD risk = MNOR(s.probability)
    YIELD KEY a, risk PROB

CREATE RULE safe AS
    MATCH (a:Account)
    WHERE a IS NOT risky
    YIELD KEY a, 1.0 AS confidence PROB
```

- If `a` has risk 0.8 in `risky`: `confidence = 1 - 0.8 = 0.2`
- If `a` is not in `risky` at all: `confidence = 1.0`

A positive `IS` reference to a PROB rule multiplies the referenced probability `p` into the calling rule's PROB value (the mirror of `IS NOT`'s `1 - p`), unless the clause's PROB expression already reads `p` as one product factor (`FOLD p = MNOR(p)`, `MNOR(e.w * p)`): count once. Any other read (`1 - p`) is not multiplied and raises `ProbabilityReadNotFactor`. Over `s -0.7-> t`, `s -0.3-> m -0.5-> t`, a reachability `MNOR(e.p)` gives `reach(s,t) = 1 - 0.3 * (1 - 0.15) = 0.745`.

### Shared Proof Detection

When two proofs of one fact rest on the same evidence (the same edge, the same referenced fact, or the fact itself through a cycle), or a row's positive part and an `IS NOT` rest on the same edge, the independence assumption fails and Uni emits `SharedProbabilisticDependency`. Shared nodes alone are not shared evidence: the diamond above warns about nothing. The warning is also given for a rule without `FOLD` that derives one `PROB` fact twice. Without a warning, default and exact mode agree.

### Exact Probability (BDD-Based)

When `exact_probability = true`, or with the semiring `bdd_exact` (Python: `with_config({"semiring": "bdd_exact"})`), each shared fact is recomputed under possible-worlds semantics:
1. Each derivation row = its own event AND the formula of every positively referenced fact AND NOT the formula of every fact its `IS NOT` matched (rows over the same expression and the same nodes/relationships share one event); default mode keeps `1 - p` for `IS NOT`
2. A fact = OR (MNOR) or AND (MPROD) of its rows, as a least fixpoint
3. Build a BDD over the events and evaluate via Shannon expansion

Example: `A -0.5-> B -0.4-> C -0.6-> D` plus `A -0.3-> C`: both proofs of `reach(A,D)` need `C -> D`; exact 0.264, independence 0.2784. With negation, over `s -0.7-> t`, `s -0.3-> m -0.5-> t`: `reach(s,t) AND NOT link(m,t)` is exact 0.35 (`s->t` without `m->t`), default 0.3725 with the warning.

Fallback: when a fact's formula needs more than `max_bdd_variables` (default 1000) events, falls back to independence mode with `BddLimitExceeded` warning.

### Top-K Proofs

`semiring = SemiringKind::TopKProofs { k }` (Rust: `uni_locy::SemiringKind`, not re-exported from `uni_db::locy`, so add `uni-locy` as a dependency; Python: `with_config({"semiring": {"top_k_proofs": k}})`): each MNOR fact is evaluated exactly over its `k` most probable rows (proofs), each row its own event AND the facts it references; with `k` at least a fact's row count it equals exact mode. A fact with at most `k` rows and no shared event keeps its default value.

`top_k_proofs` bounds the provenance annotations retained per derivation for EXPLAIN (0 = unlimited).

EXPLAIN RULE (recorded provenance) lists under each derivation the facts it references through a probabilistic `IS`, the same references exact mode and `TopKProofs` evaluate.

---

## 11. Commands

Commands execute after all strata converge. They operate on converged derived relations.

> **Expression limitation:** WHERE filters in commands use `eval_expr()` (lightweight row-level evaluator), not DataFusion. Functions like `similar_to()` are limited to pure vector cosine. Rule WHERE clauses (Phase 1) have full DataFusion support.

### QUERY (Goal-Directed)

```
QUERY rule_name [WHERE expr] [RETURN items [ORDER BY ...] [SKIP n] [LIMIT n]]
```

Returns `CommandResult::Query(Vec<FactRow>)` by filtering/projecting converged rule facts. Default `GoalDirected::Auto` can restrict eligible goals that bind a node KEY; omitted full relations are materialized on first `derived_rules().await?` access (Python: `.derived` or `await .derived_async()`). `Off` evaluates all rules eagerly; `On` leaves pruned rules out; `Shadow` compares goal-directed answers with full evaluation.

```
QUERY reachable WHERE a.name = 'Alice' RETURN b.name AS destination
```

### DERIVE (Materialization)

```
DERIVE rule_name [WHERE expr]
```

Triggers bottom-up evaluation and applies graph mutations. Returns `CommandResult::Derive { affected: usize }`.

Rules can use DERIVE as an alternative terminal to YIELD:

```
DERIVE (a)-[:INFERRED_FRIEND]->(b)                          // Edge derivation
DERIVE (a)-[:RISK_LINK {score: risk}]->(b)                   // With properties
DERIVE (NEW cat:Category {name: a.type})<-[:BELONGS_TO]-(a)  // NEW node (Skolem)
DERIVE MERGE a, b                                             // MERGED_WITH edge a->b
```

`DERIVE MERGE a, b` creates a `MERGED_WITH` edge from `a` to `b`; it does not combine the two nodes. Properties on a `NEW` node are evaluated against the matched row and stored (with an internal `_skolem_id`), and one `NEW` node is created per matched row; edge properties are stored too.

Each clause derives through its own head. The DERIVE command refuses a rule whose DERIVE clause has FOLD, REQUIRE, post-FOLD WHERE or BEST BY, or whose clauses have different PRIORITY values, and an endpoint the body does not bind to a node: put the FOLD or BEST BY in a `YIELD KEY` rule and derive from it with `IS`.

NEW node wardedness constraint: companion node must be bound by MATCH, not solely by IS references (error: `WardednessViolation`).

Session-level DERIVE collects mutations into `DerivedFactSet` (apply via `tx.apply()`). Transaction-level DERIVE applies immediately.

### ASSUME (Hypothetical Reasoning)

```
ASSUME {
    CREATE (x:Account {name: 'Suspicious'})-[:TRANSFER]->(existing:Account)
}
THEN {
    QUERY risk_propagation RETURN affected_nodes
}
```

Execution: fork L0 buffer -> apply mutations -> re-evaluate strata -> execute body -> rollback. Database is never permanently modified. Can be nested. Returns `CommandResult::Assume { results, derived }`: one result per body command in order (`Query`, `Derive { affected }`, `Cypher`, nested `Assume`), plus every rule's facts in the hypothetical state the first body command reads.

`CommandResult::rows()` / `LocyResult::rows()` take the first row-producing body result, depth first; Python's `AssumeCommandResult` has `.results`, `.derived` and `.rows`. `ABDUCE`, `EXPLAIN RULE`, `DERIVE` and nested `ASSUME` run inside an ASSUME body, at any nesting depth, against the hypothetical state; `ABDUCE` validates its candidates against the body's own rules too. `CALIBRATE` and `VALIDATE` are refused there.

### ABDUCE (Abductive Reasoning)

```
ABDUCE [NOT] rule_name [WHERE expr]
```

ABDUCE takes no `RETURN` (refused at parse time): the result is the list of candidate modifications, not rows. Narrow with `WHERE`, cap with `max_abduce_results`. When `max_abduce_candidates` or `max_abduce_results` cut the list, `result.notices` names the option.

"What modifications would make this rule hold (or stop holding)?" Three-phase: generate candidates -> validate (ASSUME-style: fork L0, apply, re-evaluate) -> return sorted by cost. Returns `CommandResult::Abduce(AbductionResult)`.
For negative goals, candidate collection includes the current rule's MATCH
evidence as well as its IS-dependency children; non-leaf and aggregate-support
edges are eligible. Each candidate remains one independently validated edit;
ABDUCE does not combine edits, and validation is not a business-policy check.


Modification types: `RemoveEdge`, `AddEdge`, `ChangeProperty`.

**Candidates follow the derivation's concrete MATCH evidence.** This includes
the target rule and rules reached through `IS` references. A target such as
`MATCH (sys:System) WHERE sys IS exposure ...` can therefore propose edits to
edges in the supporting `exposure` derivation without repeating its pattern.
Each candidate is validated independently. If clearing the target requires
several independent edits, no single candidate will validate. Numeric-property
edits can affect several paths at once; a validated edit still needs a separate
check that it represents an allowed business action.

```
ABDUCE NOT reachable WHERE a.name = 'A' AND b.name = 'C'
```

### EXPLAIN RULE (Proof Traces)

```
EXPLAIN RULE rule_name [WHERE expr]
```

EXPLAIN RULE takes no `RETURN` (refused at parse time): the result is a derivation tree, not rows. Narrow with `WHERE` and `top_k_proofs`.

Returns the derivation tree showing which clauses and base facts produced a result. Returns `CommandResult::Explain(DerivationNode)`.

---

## 12. API Reference

### Python

<!-- doc-run: setup
from uni_db import Uni

db = Uni.temporary()
session = db.session()
with session.tx() as tx:
    tx.execute(
        "CREATE (:Person {name: 'Alice', tenant: 'acme'})-[:KNOWS]->"
        "(:Person {name: 'Bob', tenant: 'acme'})-[:KNOWS]->(:Person {name: 'Carol', tenant: 'other'})")
    tx.commit()
-->
```python
program = """
    CREATE RULE reach AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        YIELD KEY a, KEY b
    CREATE RULE reach AS
        MATCH (a:Person)-[:KNOWS]->(m:Person)
        WHERE m IS reach TO b
        YIELD KEY a, KEY b
"""
derive = program + """
    CREATE RULE infer_edges AS
        MATCH (a:Person) WHERE a IS reach TO b
        DERIVE (a)-[:REACHES]->(b)
    DERIVE infer_edges
"""

# Session-level
result = session.locy(program + "QUERY reach WHERE a.name = $name", params={"name": "Alice"})

# Builder pattern
result = session.locy_with(program + "QUERY reach WHERE a.name = $name") \
    .param("name", "Alice") \
    .params({"x": 1, "y": 2}) \
    .timeout(60.0) \
    .max_iterations(500) \
    .max_memory(512 * 1024 * 1024) \
    .with_config({"exact_probability": True, "allow_partial": True}) \
    .run()

# Per-rule / per-iteration profile: returns (LocyResult, LocyProfileOutput)
result, profile = session.locy_with(program).profile()

# Session parameters are visible as $session.<key>, as in Cypher (tx.locy and prepared programs too)
session.params().set("tenant", "acme")
result = session.locy(
    "CREATE RULE t AS MATCH (n:Person) WHERE n.tenant = $session.tenant YIELD KEY n")

# Compilation-only introspection
explain = session.locy_with(program).explain()
explain.plan_text, explain.strata_count, explain.has_recursive_strata

# Transaction-level: `tx.locy` writes what DERIVE derives into the transaction
with session.tx() as tx:
    result = tx.locy(derive)
    result = tx.locy_with(program + "QUERY reach WHERE a.name = $name").param("name", "Alice").run()
    tx.commit()

# From a session, DERIVE only collects the facts; a transaction applies them
session_result = session.locy(derive)
with session.tx() as tx:
    tx.apply(session_result.derived_fact_set)
    tx.commit()

# Rule registry
session.rules().register(program)
session.rules().list()       # -> ["reach"]
session.rules().get("reach") # -> RuleInfo { name, clause_count, is_recursive }
session.rules().remove("reach")
session.rules().count()
session.rules().clear()
```

The async methods are the same, awaited: `await session.locy(...)`, `async with await session.tx() as tx`.

### Rust

```rust
use uni_db::locy::LocyConfig;

// Session-level
let result = session.locy("CREATE RULE r AS ... YIELD ...").await?;

// Builder pattern
// `.timeout`, `.max_iterations` and `.allow_partial` win over `with_config`,
// whichever is called first; bound params are kept.
let result = session.locy_with("QUERY r WHERE x = $val")
    .with_config(LocyConfig::default())
    .param("val", "Alice")
    .params([("a", Value::from(1)), ("b", Value::from(2))])
    .params_map(hashmap)
    .timeout(Duration::from_secs(60))
    .max_iterations(500)
    .allow_partial(true)                 // partial result instead of LocyIncomplete
    .max_memory(512 * 1024 * 1024)       // per-program memory cap, bytes
    .cancellation_token(token)
    .run()
    .await?;

// Profile (session and transaction builders): (LocyResult, LocyProfileOutput)
let (result, profile) = session.locy_with("QUERY r").profile().await?;

// Compilation-only introspection
let explain = session.locy_with("CREATE RULE r AS ...").explain()?;
// explain.plan_text, explain.strata_count, explain.has_recursive_strata

// Transaction-level
let tx = session.tx().await?;
let result = tx.locy("DERIVE infer_edges").await?;
let result = tx.locy_with("QUERY r WHERE x = $val")
    .param("val", "Alice").run().await?;

// Apply session-level derived facts
let derived = session.locy("DERIVE infer_edges").await?.derived().unwrap().clone();
tx.apply(derived).await?;
tx.commit().await?;

// Rule registry (same API at db / session / tx level)
session.rules().register("CREATE RULE reach AS ...").await?;
session.rules().list();      // Vec<String>
session.rules().get("reach"); // Option<RuleInfo>
session.rules().remove("reach").await?; // bool: whether it existed
session.rules().count();
session.rules().clear().await?;
```

### Cancellation

`.cancellation_token(token)` on `LocyBuilder` / `TxLocyBuilder` / `SessionLocyBuilder` races the token against the **whole** evaluation, so a long-running fixpoint is cancellable -- not merely at statement boundaries. Cancelling returns `UniError::Cancelled` (`UniCancelledError` in Python). The enclosing session's or transaction's own scope applies too: `Transaction::cancel()` reaches `tx.locy()` / `tx.locy_with()` and `tx.apply()` as well as its Cypher statements.

### LocyResult Fields

| Field | Type | Description |
|-------|------|-------------|
| `derived_rules().await?` | `&HashMap<String, Vec<FactRow>>` | Full rule facts; async and fallible in Rust. Python exposes `.derived` and `await .derived_async()` |
| `stats` | `LocyStats` | Execution statistics |
| `command_results` | `Vec<CommandResult>` | Ordered command outputs |
| `warnings` | `Vec<RuntimeWarning>` | Runtime warnings |
| `notices()` | `Vec<String>` | Texts beside `warnings`: a bound that cut an `ABDUCE`, the warnings a Cypher statement gives (Python: `result.notices`, `list[str]`) |
| `compile_warnings` | `Vec<CompilerWarning>` | Compile-time warnings carried onto the result (Python: list of dicts) |
| `approximate_groups` | `HashMap<String, Vec<String>>` | Approximate BDD groups |
| `derived_fact_set` | `Option<DerivedFactSet>` | Collected session-level writes, including DERIVE and Cypher, in program order |
| `incomplete` | `Option<LocyIncomplete>` | Set only on the `allow_partial` path: `reason`, `incomplete_rules`, `skipped_rules`, ... (Python: `result.incomplete` is the same diagnostics as a `dict`, or `None` for a complete evaluation) |

Convenience: `result.warnings()`, `result.has_warning(code)`.

### CommandResult Variants

| Variant | Payload |
|---------|---------|
| `Query` | `Vec<FactRow>` |
| `Assume` | `{ results: Vec<CommandResult>, derived: HashMap<String, Vec<FactRow>> }`: one result per body command; `rows()` returns the first row-producing body result, depth first |
| `Explain` | `DerivationNode` |
| `Abduce` | `AbductionResult` (contains `Vec<ValidatedModification>`) |
| `Derive` | `{ affected: usize }` |
| `Cypher` | `Vec<FactRow>` |
| `Calibrate` | `CalibrationResult` (`model_name`, `method`, `n_samples`, `holdout_size`, raw/calibrated Brier and ECE, ...) |
| `Validate` | `ValidationResult` (`rule_name`, `prob_column`, `n_samples`, `metrics`) |

### LocyStats Fields

| Field | Type |
|-------|------|
| `strata_evaluated` | `usize` |
| `total_iterations` | `usize` |
| `derived_nodes` | `usize` |
| `derived_edges` | `usize` |
| `evaluation_time` | `Duration` (Python: `evaluation_time_secs`, a float) |
| `queries_executed` | `usize` |
| `mutations_executed` | `usize` |
| `peak_memory_bytes` | `usize` |
| `hypothetical_strata_evaluated` / `hypothetical_strata_reused` / `hypothetical_facts_derived` | `usize` (ASSUME / ABDUCE re-evaluations) |
| `sequenced_strata_evaluated` / `sequenced_strata_reused` | `usize` (re-derivation after a command wrote) |

- `total_iterations`: fixpoint iterations across strata. **Non-recursive programs report `>= 1`** (one evaluation pass); recursive programs report the count to convergence.
- `queries_executed`: counts executed Cypher statements and EXPLAIN graph-pattern queries. `QUERY` reads converged facts and does not increment this counter.

---

## 13. Module System

### MODULE Declaration

```
MODULE acme.compliance
```

Declares namespace for all rules in this program. Optional, at most one per program. Must appear before USE declarations. Inside the program, rules can be referenced by simple or fully qualified name (`QUERY acme.compliance.control ...`).

### USE Imports

```
USE acme.common                       // Glob import
USE acme.common { control, reachable } // Selective import
```

`USE` imports rules from a module registered with `rules().register` (a `MODULE a.b` program's rules are registered as `a.b.<rule>`): the glob form imports all of them under their short names, the selective form only the listed ones. An unregistered module fails with `ModuleNotFound`, a listed rule the module lacks with `ImportNotFound`. A program sees the rules its session has: the database's as they were when the session was opened, plus those registered on the session. Call `db.rules().register(...)` before `db.session()`.

```
// registered once: db.rules().register("MODULE acme.common CREATE RULE control AS MATCH (a)-[:OWNS]->(b) YIELD KEY a, KEY b")
USE acme.common { control }
QUERY control RETURN a, b
```

### Qualified Names

```
reachable                    // Simple name
acme.compliance.control      // Qualified name
a.b.c.my_rule                // Deep nesting
```

---

## 14. Configuration Reference

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_iterations` | `usize` | `1000` | Max fixpoint iterations per recursive stratum |
| `timeout` | `Option<Duration>` | `None` | No explicit override: 300s runtime fallback between strata, database query timeout within operators; the builder timeout overrides the evaluation budget |
| `allow_partial` | `bool` | `false` | Return the partial `LocyResult` (with `incomplete` populated) instead of `UniError::LocyIncomplete` when `timeout` or `max_iterations` is exhausted |
| `max_explain_depth` | `usize` | `100` | Max recursion depth for EXPLAIN trees |
| `max_slg_depth` | `usize` | `1000` | Deprecated compatibility field; no effect |
| `max_abduce_candidates` | `usize` | `20` | Max candidates generated during ABDUCE |
| `max_abduce_results` | `usize` | `10` | Max validated ABDUCE results |
| `max_derived_bytes` | `usize` | `256 MiB` | Max bytes of derived facts per relation |
| `deterministic_best_by` | `bool` | `true` | BEST BY uses secondary sort for deterministic ties |
| `strict_probability_domain` | `bool` | `false` | Reject MNOR/MPROD inputs outside [0,1] (else clamp) |
| `probability_epsilon` | `f64` | `1e-15` | MPROD switches to log-space below this threshold |
| `exact_probability` | `bool` | `false` | BDD-based exact inference for shared-proof groups |
| `max_bdd_variables` | `usize` | `1000` | Per-group BDD variable cap before fallback |
| `top_k_proofs` | `usize` | `0` | Retain at most k proofs per fact (0 = unlimited) |
| `params` | `HashMap<String, Value>` | `{}` | Parameter bindings for `$name` references |
| `goal_directed` | `GoalDirected` | `Auto` | Eligible bound goals use restricted evaluation with deferred full facts |
| `returned_rules` | `ReturnedRules` | `All` | Which rules' facts the result carries: `All`, `Nothing`, `Only(vec![names])` (Python: `"all"`, `"none"` or a list of names). It holds for rules derived on the first read of `.derived` too. Commands answer the same either way |
| `semiring` | `SemiringKind` | `AddMultProb` | Probability algebra; exact mode requires a coherent semiring |
| `neural_predicates_preview` | `bool` | `true` | Enables neural syntax during configured compilation/evaluation |
| `classifier_cache_max` | `usize` | `100_000` | Maximum classifier cache entries |
| `classifier_registry` | registry | empty | Rust classifier objects; Python uses `.register_classifier(...)` |
| `classifier_cache` | internal shared handle | `None` | Runtime-managed cache, not a Python config key |
| `classifier_provenance_store` | internal shared handle | `None` | Runtime-managed provenance, not a Python config key |

Setting configuration:

```python
# Python -- individual overrides
session.locy_with(program).timeout(60.0).max_iterations(500).run()

# Python -- full config override
session.locy_with(program).with_config({
    "exact_probability": True,
    "strict_probability_domain": True,
    "max_bdd_variables": 2000,
}).run()
```

```rust
// Rust -- full config override
use uni_db::locy::LocyConfig;

let config = LocyConfig {
    exact_probability: true,
    strict_probability_domain: true,
    max_bdd_variables: 2000,
    ..Default::default()
};
session.locy_with(program).with_config(config).run().await?;
```

---

## 15. Complete Examples

### Transitive Closure

```
CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

### Risk Propagation with MNOR

```
CREATE RULE supplier_risk AS
    MATCH (s:Supplier)-[:HAS_SIGNAL]->(sig:Signal)
    FOLD risk = MNOR(sig.risk)
    YIELD KEY s, risk PROB

CREATE RULE product_exposure AS
    MATCH (s:Supplier)-[:SUPPLIES]->(p:Product)
    WHERE s IS supplier_risk
    FOLD exposure = MNOR(risk)
    YIELD KEY p, exposure PROB

CREATE RULE safe_product AS
    MATCH (p:Product)
    WHERE p IS NOT product_exposure
    YIELD KEY p, 1.0 AS safety PROB
```

Result: `supplier_risk(S1) = 1-(1-0.3)(1-0.5) = 0.65`, `product_exposure(Widget) = 1-(1-0.65)(1-0.2) = 0.72`, `safe_product(Widget) = 1-0.72 = 0.28`.

### RBAC with Priorities

```
CREATE RULE access PRIORITY 0 AS
    MATCH (u:User)-[:MEMBER_OF]->(g:Group {name: 'public'})
    YIELD KEY u, 'allow' AS decision

CREATE RULE access PRIORITY 50 AS
    MATCH (u:User)-[:MEMBER_OF]->(g:Group)
    WHERE g IS restricted_group
    YIELD KEY u, 'deny' AS decision

CREATE RULE access PRIORITY 100 AS
    MATCH (u:User)-[:HAS_ROLE]->(r:Role {name: 'admin'})
    YIELD KEY u, 'allow' AS decision

CREATE RULE restricted_group AS
    MATCH (g:Group) WHERE g.classification = 'restricted'
    YIELD KEY g
```

### Supply Chain Provenance (DERIVE + NEW Nodes)

```
CREATE RULE infer_categories AS
    MATCH (p:Product) WHERE p.price > 100
    DERIVE (NEW cat:Category {name: 'Premium'})<-[:BELONGS_TO]-(p)

DERIVE infer_categories
```

This creates one `Category` node (with `name: 'Premium'`) and `BELONGS_TO` edge per matching product.

### What-If Analysis with ASSUME

```
CREATE RULE reachable AS
    MATCH (a:Server)-[:CONNECTS_TO]->(b:Server)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Server)-[:CONNECTS_TO]->(mid:Server)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b

ASSUME {
    MATCH (a:Server {name: 'Gateway'})-[r:CONNECTS_TO]->(b:Server {name: 'DB'})
    DELETE r
}
THEN {
    QUERY reachable WHERE a.name = 'WebApp' AND b.name = 'DB'
    RETURN b.name
}

ABDUCE NOT reachable WHERE a.name = 'WebApp' AND b.name = 'DB'
```

---

## Anti-Patterns and Gotchas

| Anti-Pattern | Symptom | Fix |
|-------------|---------|-----|
| Missing KEY columns in recursive rules | Exponential growth, then `LocyIncomplete` (reason `IterationLimit`) | Add KEY columns for fact identity |
| SUM/AVG in recursion | `NonMonotonicInRecursion` | Use MSUM or restructure |
| COUNT in recursion over a cyclic/unbounded fact set | Monotone but unbounded and loop-tracked: can run to `max_iterations`, then `LocyIncomplete` | Bound the recursion, or accept the cap via `allow_partial` |
| `prev.field` in base case | `PrevInBaseCase` | Use literal values in base case ALONG |
| Cyclic negation (A IS NOT B, B IS NOT A) | `CyclicNegation` | Ensure negation flows in one direction |
| BEST BY + `M*` lattice fold (MSUM/MMAX/MMIN/MCOUNT/MNOR/MPROD) | `BestByWithMonotonicFold` | Use BEST BY with ALONG, or FOLD without BEST BY |
| Recursive rollup disagrees with its own children | Pre-#162 releases: a node with ≥2 equal-valued children lost all but one, optimistically, and the error propagated to every ancestor | Upgrade. Invariant to check: an assembly's value must equal the fold of its children's values |
| Ignoring `SharedProbabilisticDependency` warning | Silently wrong probabilities | Enable `exact_probability` or review rule logic |
| ALONG without BEST BY in recursive rules | All path variants retained (exponential) | Add BEST BY to prune dominated paths |
| Command WHERE using a function the in-memory evaluator cannot run (e.g. storage-dependent `similar_to` forms) | `LocyError::EvaluationError` | Move complex filters into rule MATCH/WHERE |
