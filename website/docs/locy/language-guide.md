# Locy Language Guide

## Program Structure

A program is an optional `MODULE` line, any `USE` lines, and then rules, models, commands and
Cypher statements, one after another with no separator (a `;` is a parse error):

```locy
CREATE RULE knows AS
MATCH (a:Person)-[:KNOWS]->(b:Person)
YIELD KEY a, KEY b

/* A command: it reads the facts the rule derived. */
QUERY knows WHERE a.name = 'Alice' RETURN b.name AS friend

MATCH (p:Person) RETURN count(p) AS people   // a Cypher statement is a command too
```

- Comments are `// to the end of the line` and `/* a block */`. `--` starts no comment.
- The place of a rule does not matter: every rule of the program is known to every other rule and
  to every command. The commands run in the order they are written.
- A Cypher statement ends where the next Locy statement starts. Two Cypher statements in a row are
  read as one; put a Locy command between them, or run them in two calls.
- `UNION` combines plain Cypher queries only. To combine rules, give several `CREATE RULE` clauses
  one name (see [Overloaded Rules](rule-semantics.md#overloaded-rules)).
- A name nobody knows is refused before anything runs: an unknown function is a parse error, an
  unknown rule a compile error.

### Names

A name is a letter or `_` followed by letters, digits and `_`; any other name goes in backticks.
Ten words are reserved for Locy and need backticks as the name of a rule, module, `ALONG` or
`FOLD` value, or generator output, and as the variable of an `IS` reference or a `DERIVE` pattern:

`RULE`, `ALONG`, `PREV`, `FOLD`, `BEST`, `DERIVE`, `ASSUME`, `ABDUCE`, `QUERY`, `MODEL`

```locy
CREATE RULE `model` AS
MATCH (a:Asset)
YIELD KEY a

QUERY `model` RETURN a.name AS name
```

They are free as a variable of `MATCH` and as an `AS` alias. The other keywords (`REQUIRE`,
`PRIORITY`, `MODULE`, `USE`, `NEW`, `PROB`, ...) are not reserved.

### Parameters

`$name` reads a parameter of the call, in a rule and in a command alike. `$session.<key>` reads a
value set once for the session with `session.params().set(key, value)`:

```locy
CREATE RULE mine AS
MATCH (d:Doc)
WHERE d.tenant = $session.tenant AND d.score >= $min_score
YIELD KEY d
```

Every program of the session sees its values as they are when it starts, in a transaction
(`tx.locy`) and as a prepared program too. A map given with the call,
`{"session": {"tenant": "acme"}}`, wins over them, key by key. A parameter that was not given is an
error (`ParameterMissing`), not a null.

## Rule Definition

<!-- doc-check: skip reason="rule grammar notation, not a rule" -->
```locy
CREATE RULE rule_name [PRIORITY n] AS
MATCH ...
[WHERE ...]              // pre-aggregation filter
[ALONG ...]
[FOLD ...]
[REQUIRE ...]            // definitional threshold (constrains recursion)
[WHERE ...]              // post-FOLD filter (HAVING semantics)
[BEST BY ...]
YIELD ...
```

The first `WHERE` filters rows before aggregation. The second `WHERE` (after `FOLD`) filters aggregated groups — e.g., `WHERE count >= 3`.

A rule has one `MATCH`; write several patterns with commas (`MATCH (a:Node), (b:Node)`). The
conditions of a `WHERE` are separated by `,` or `AND`, which mean the same. `OR` and `XOR` combine
ordinary expressions only: to say "`x IS r1` or `x IS r2`", write two clauses of one name.

## YIELD

`YIELD` names the columns of the rule's facts, and `KEY` marks those that identify a fact:

```locy
CREATE RULE large_transfer AS
MATCH (a:Account)-[t:TRANSFER]->(b:Account)
WHERE t.amount > 1000
YIELD KEY a, KEY b, t.amount AS amount
```

- `KEY` marks one item. `YIELD KEY a, b` has one `KEY`, `a`.
- A column takes its name from `AS`, or from the variable or property it reads (`t.amount` is
  column `amount`). Give a computed column a name with `AS`; other rules can read it only by name.
- A fact is a whole row, not a key. Two transfers of 2000 and 3000 between the same accounts are
  two facts here, and two of 2000 are one: a row derived twice is one fact
  (see [Which Rows Are One Fact](rule-semantics.md#which-rows-are-one-fact)).
- `KEY` is what `FOLD` groups by, what `BEST BY` and `PRIORITY` choose within, and what an `IS NOT`
  compares. A rule without these is not reduced to one row per `KEY`.
- `FOLD` aggregates the matched rows, before equal rows become one: two transfers of 2000 sum to
  4000.

## Rule References

A condition of a rule's `WHERE` can test or read another rule:

| Form | Negated | Meaning |
|---|---|---|
| `x IS r` | `x IS NOT r`, `NOT x IS r` | `x` is the first column of a fact of `r` |
| `x IS r TO y` | `x IS NOT r TO y`, `NOT x IS r TO y` | `x`, `y` are the first two columns |
| `(x, y, v) IS r` | `(x, y) IS NOT r`, `NOT (x, y) IS r` | the columns in order |
| `(x, y) IS r TO z` | `(x, y) IS NOT r TO z`, `NOT (x, y) IS r TO z` | as `(x, y, z) IS r` |

A positive reference is a join: the row goes on **once for each fact it matches**. With
`r(KEY a, KEY b)`, `x IS r` keeps one row for each `b` of `x`, which a `FOLD` then counts. If only
"has any" matters, fold with `COUNT(DISTINCT ...)`, or reference a rule whose only `KEY` is `x`.

### Unary

```locy
CREATE RULE flagged AS
MATCH (n:Account)
WHERE n IS suspicious
YIELD KEY n

CREATE RULE cleared AS
MATCH (n:Account)
WHERE n IS NOT suspicious
YIELD KEY n
```

### Binary/Tuple

```locy
CREATE RULE connected AS
MATCH (a:Node), (b:Node)
WHERE a IS reachable TO b
YIELD KEY a, KEY b

CREATE RULE controlled AS
MATCH (x:Company), (y:Company)
WHERE (x, y, c) IS control
YIELD KEY x, KEY y, c
```

Variables bind the referenced rule's columns in one order: its `KEY` columns, then its other
columns, each in `YIELD` order. Subjects take columns from the front and a `TO` target takes the
next one, so against `YIELD KEY o, KEY e, pct` both `(o, e, v) IS stake` and `(o, e) IS stake TO v`
bind `v` to each matching fact's `pct`.

**Binding does not depend on the order of the `WHERE` conditions.** Each variable has exactly one
binder in a clause body — the `MATCH` pattern, a position of a positive `IS` reference, or a
generator output — and every other occurrence of it is a test (an equality against the binder).
`WHERE o IS seed AND (o, e, pct) IS stake` and `WHERE (o, e, pct) IS stake AND o IS seed` mean the
same thing and return the same rows.

A position also has a *kind* — a node, a relationship, or a plain value — taken from the referenced
rule's `YIELD` expression, not from whether the column is a `KEY`. A `KEY` can hold a scalar
(`YIELD KEY n, KEY t.code AS code`), and then `n IS tag TO c` binds `c` to that value, not to a
node. Putting a variable of one kind on a column of another (a relationship variable on a node
column, a node on a scalar column) is a compile error, `IsRefKindMismatch`: a node id compared with
an integer column would match whichever integers happen to equal a node id.

**`IS NOT`** runs after every positive condition, wherever it is written, so `NOT b IS blocked` may
precede the reference that binds `b`:

```locy
CREATE RULE open_link AS
MATCH (a:Node), (b:Node)
WHERE NOT b IS blocked, a IS link TO b    // same as: a IS link TO b, NOT b IS blocked
YIELD KEY a, KEY b
```

Every variable on a `KEY` position of a negated reference must be bound somewhere in the body — by
`MATCH`, a positive `IS` reference or a generator; a node `KEY` needs a bound node. `IS NOT` cannot
test a value column: an unbound variable there is existential and ignored (`b IS NOT stake TO agg`
means `b IS NOT stake`), a bound one is a compile error.

### Reading Another Rule's Values

A positive reference also exposes the referenced rule's *value* columns — the ones none of its
subjects or target binds — by name, so a second rule can aggregate what a first one computed. `KEY`
columns are never exposed by name: read a `KEY` by binding it to a variable of your own.

```locy
CREATE RULE stake AS
MATCH (o:E)-[r:OWNS]->(e:E)
FOLD pct = MAX(r.pct)
YIELD KEY o, KEY e, pct

CREATE RULE exposure AS
MATCH (o:E), (e:E)
WHERE o IS stake TO e
FOLD total = MSUM(pct)
YIELD KEY e, total
```

If two references in one clause expose the same name, exposing it is fine, but *reading* it by its
bare name is a compile error, `AmbiguousRuleColumn` — nothing says which reference it means. Bind
each value positionally to a name of its own instead:

```locy
// AmbiguousRuleColumn: both r1 and r2 yield `score`
CREATE RULE both AS
MATCH (a:Node)
WHERE a IS r1, a IS r2, score > 5
YIELD KEY a

// explicit
CREATE RULE both AS
MATCH (a:Node)
WHERE (a, s1) IS r1, (a, s2) IS r2, s1 > 5
YIELD KEY a, s1, s2
```

(Before this rule the first reference in the `WHERE` silently won, so swapping two conditions
changed the answer.)

### Generators

A generator is a function of a plugin that returns any number of rows. In a `WHERE` it binds its
outputs, once per returned row:

```locy
CREATE RULE slot AS
MATCH (m:Machine)
WHERE myplugin.range(m.capacity) -> (i)
YIELD KEY m, KEY i
```

- The row is repeated for each tuple the generator returns, and dropped when it returns none. The
  outputs are plain values, to be used in any later clause of the rule.
- An argument may read what `MATCH`, a positive `IS` reference or another generator binds, in any
  order. Generators that need each other's outputs are the compile error `GeneratorCycle`.
- An output variable that something else binds is a test: the tuple stays when the values are equal.
- `->` makes the difference: `myplugin.check(m.capacity)` without it is an ordinary condition.

Uni has no built-in generator. A plugin written in Rust registers one with `locy_generator`; see
[Authoring Rust plugins](../plugins/authoring-rust.md). A name that no plugin provides is an error
when the rule runs (`generator 'x' is not registered`).

## Expression Functions in Rules

Cypher expression functions work inside `WHERE`, `ALONG`, `FOLD`, `BEST BY`, and `YIELD`. The `similar_to()` function is particularly useful for semantic scoring in rules:

```locy
// Filter by semantic similarity in WHERE
CREATE RULE relevant_docs AS
MATCH (q:Query)-[:ABOUT]->(topic:Topic)<-[:TAGGED]-(d:Document)
WHERE similar_to(d.embedding, q.text) > 0.7
YIELD KEY q, KEY d, similar_to(d.embedding, q.text) AS score

// Use as PROB value for probabilistic derivation
CREATE RULE related AS
MATCH (a:Paper)-[:CITES]->(b:Paper)
YIELD KEY a, KEY b, similar_to(b.embedding, a.embedding) AS PROB
```

`similar_to()` supports metric-aware vector scoring (Cosine, L2, Dot Product), FTS scoring, and multi-source hybrid fusion. See the [Vector Search guide](../guides/vector-search.md#similar_to-expression-function) for full documentation.

`PROB` can be written as `expr AS PROB`, `expr AS alias PROB`, or `expr PROB`. The compiler also marks the output of an `MNOR`/`MPROD` fold, and a `YIELD` call to a model declared `OUTPUT PROB`, as the `PROB` column automatically. A rule has at most one `PROB` column (more is `MultipleProbColumns`).

### Probabilistic Aggregation with MNOR and MPROD

```locy
// Noisy-OR: probability that at least one cause fires
CREATE RULE failure_risk AS
MATCH (c:Component)-[:HAS_SIGNAL]->(s:QualitySignal)
FOLD risk = MNOR(1.0 - s.pass_rate)
YIELD KEY c, risk

// Product: joint probability that all conditions hold
CREATE RULE vendor_reliability AS
MATCH (v:Vendor)-[:SUPPLIES]->(c:Component)
WHERE c IS failure_risk
FOLD reliability = MPROD(1.0 - risk)
YIELD KEY v, reliability
```

Both rules are `PROB` rules through their folds. Because `vendor_reliability` reads `failure_risk`'s probability as `1.0 - risk` rather than as one product factor, it raises the `ProbabilityReadNotFactor` runtime warning.

See [Probabilistic Logic](advanced/probabilistic-logic.md) for full documentation of MNOR and MPROD.

### Neural Predicates

Declare a learned scoring function and call it inside a rule:

```locy
CREATE MODEL failure_likelihood AS
  INPUT (a)
  FEATURES a.score
  OUTPUT PROB risk
  USING xervo('classify/failure-likelihood-v1')

CREATE RULE at_risk AS
  MATCH (a:Asset)
  YIELD KEY a, failure_likelihood(a.score) AS risk
```

Register a Python callable (or Rust `NeuralClassifier` impl) under the model name in `LocyConfig.classifier_registry` before running. Calibrate against held-out labels with `CALIBRATE failure_likelihood ON MATCH (a:Asset) TARGET a.actually_failed METHOD platt_scaling`; validate the rule's output with `VALIDATE at_risk ON MATCH (a:Asset) TARGET a.actually_failed METRICS brier_score, auc`. `EXPLAIN` traces every classifier invocation with its model name, raw and calibrated probabilities, and a confidence band.

See [Neural Predicates](advanced/neural-predicates.md) for the full reference (every FEATURES source, every calibration method, every warning).

!!! note "Rule vs command expressions"
    In rule bodies (`WHERE`, `YIELD`, `ALONG`, `FOLD`), `similar_to()` runs inside DataFusion with full capability — metric-aware vector scoring, auto-embedding, FTS, and multi-source fusion. In command WHERE clauses (`DERIVE ... WHERE`, `ABDUCE ... WHERE`), only basic vector similarity (cosine) is available because commands execute on materialized rows after strata converge without schema context. Commands run in program order, and a command reads what earlier commands wrote (see [Commands run in sequence](rule-semantics.md#commands-run-in-sequence)).

## Goal Query

```locy
QUERY reachable WHERE a.name = 'Alice' RETURN b
```

`RETURN` takes Cypher's projection forms. An aggregate groups the rows by the
returned items that are not aggregates, as Cypher's `RETURN` does, and with no
such item an empty result is still one row:

```locy
QUERY reachable RETURN a.name AS from, count(*) AS n, collect(b.name) AS to
  ORDER BY n DESC LIMIT $k
```

A `WHERE` that cannot be evaluated, or is not a boolean, is an error rather
than a filter that drops every row.

## DERIVE in Rules (Graph Mutation)

Rules can use `DERIVE` instead of `YIELD` to describe graph mutations. A `DERIVE` rule writes nothing by itself: its mutations are applied when a `DERIVE <rule> [WHERE ...]` command names it.

```locy
// A rule other rules can reference
CREATE RULE flagged AS
MATCH (a:Account)
WHERE a.fraud_score > 0.8
YIELD KEY a

// Infer a new edge from rule output
CREATE RULE infer_risk AS
MATCH (a:Account)-[:TRANSFER]->(b:Account)
WHERE a IS flagged
DERIVE (b)-[:RISK_FROM]->(a)

// Derive an edge to a marker node (DERIVE has no bare-node form)
CREATE RULE flag_accounts AS
MATCH (a:Account), (m:Marker)
WHERE a.fraud_score > 0.8
DERIVE (a)-[:FLAGGED_AS]->(m)

// The commands that write the edges
DERIVE infer_risk
DERIVE flag_accounts
```

`DERIVE` commands run in Phase 2 (command dispatch), in program order, on converged derived facts. Use `YIELD` when you want to produce queryable derived facts; use a `DERIVE` rule plus a `DERIVE` command when you want to write mutations back to the graph.

## Derivation Commands

```locy
DERIVE infer_risk WHERE a.name = 'Alice'
```

The command names a rule with a `DERIVE` clause. A `YIELD` rule describes no writes: `DERIVE` of
one writes nothing and reports `affected: 0`. `affected` counts the edges written.

`DERIVE` in `tx.locy(...)` writes into the transaction. `session.locy(...)` writes nothing to the
database: it returns the writes as a `derived_fact_set` for `tx.apply(...)`; see
[Applying derived facts](advanced/derive-assume-abduce.md#applying-the-writes-of-a-session-program).

## Hypothetical Reasoning

```locy
ASSUME {
  CREATE (:Node {name: 'Temp'})
} THEN {
  QUERY reachable RETURN b
}
```

The body may hold rules, `QUERY`, Cypher, `DERIVE`, `ABDUCE`, `EXPLAIN RULE`
and nested `ASSUME`; each command runs against the hypothetical state. See
[DERIVE, ASSUME, ABDUCE](advanced/derive-assume-abduce.md#assume).

## Abductive Reasoning

```locy
ABDUCE NOT reachable WHERE a.name = 'Alice'
```

`ABDUCE` and `EXPLAIN RULE` take no `RETURN` clause: ABDUCE returns the list of
candidate modifications and EXPLAIN RULE a derivation tree, not rows.

## Explainability

```locy
EXPLAIN RULE reachable WHERE a.name = 'Alice'
```

## Modules

`MODULE` names the program's namespace: its rules are qualified with it, and a
`QUERY` (or `IS` reference) may use the short or the fully qualified name.

```locy
MODULE acme.security
CREATE RULE link AS MATCH (a:Host)-[:CONNECTS]->(b:Host) YIELD KEY a, KEY b
QUERY acme.security.link RETURN b.name AS target
```

`USE` imports the rules of a module registered with `rules().register`, so a
program can name them by their short names. `USE acme.security` imports every
rule of the module; `USE acme.security { link }` only the listed ones:

```locy
USE acme.security { link }
CREATE RULE exposed AS MATCH (a:Host)-[:CONNECTS]->(b:Host) WHERE (a, b) IS link YIELD KEY b
QUERY exposed RETURN b.name AS name
```

A module or rule that is not registered is a compile error (`ModuleNotFound`,
`ImportNotFound`). A program sees the modules registered on the database, plus
those registered on its session.

For advanced semantics of `ALONG`, `FOLD`, `BEST BY`, and mutation reasoning, continue to the advanced pages.
