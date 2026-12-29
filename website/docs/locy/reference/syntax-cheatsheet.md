# Locy Syntax Cheatsheet

## Rule

<!-- doc-check: skip reason="rule grammar notation, not a rule" -->
```locy
CREATE RULE name [PRIORITY n] AS
MATCH ...
[WHERE ...]                         // pre-aggregation filter
[ALONG x = expr]
[FOLD agg = aggregate(expr)]
[REQUIRE agg_condition]             // definitional threshold (constrains recursion)
[WHERE agg_condition]               // post-FOLD filter (HAVING)
[BEST BY expr ASC|DESC]
YIELD KEY a, KEY b, value AS alias, prob_expr AS PROB
// KEY marks ONE item: a composite key is `KEY a, KEY b`, not `KEY a, b`.
// With FOLD, every non-KEY item must be a FOLD output (or an expression over one).
// OR, for graph mutation rules (edge props are inline maps, no SET):
DERIVE (src)-[:TYPE {prop: expr}]->(dst)
DERIVE (src)-[:TYPE]->(NEW n:Label)   // creates one node per matched row
DERIVE MERGE a, b                     // a MERGED_WITH edge from a to b; both nodes stay
```

A name that is a reserved word (`RULE`, `ALONG`, `PREV`, `FOLD`, `BEST`, `DERIVE`, `ASSUME`,
`ABDUCE`, `QUERY`, `MODEL`) goes in backticks. Comments are `//` and `/* */`; statements have no
separator.

A `NEW` node's properties (`NEW n:Label {k: v}`) are evaluated against the
matched row and stored with it, alongside an internal `_skolem_id`. One `NEW`
node is created per matched row.

A `DERIVE` clause takes no `FOLD`, `REQUIRE`, `BEST BY` or `PRIORITY` that differs
between clauses: put them in a `YIELD` rule and derive from it with `IS`.

The second `WHERE` (after `FOLD`) filters on aggregated values — equivalent to SQL's `HAVING`. It can reference FOLD output columns and KEY columns, a property of a node KEY included (`WHERE total > a.budget`).

`REQUIRE` takes the same kind of condition but belongs to the rule's *definition*: in a recursive rule it is applied to every iteration, so it constrains what the rule derives, where the post-FOLD `WHERE` only filters the converged answer. It must be one-way — a lower bound over a non-decreasing fold (`MSUM`, `MAX`/`MMAX`, `COUNT`/`MCOUNT`, `MNOR`) or an upper bound over a non-increasing one (`MIN`/`MMIN`, `MPROD`) — or the compiler rejects it. The direction comes from the aggregate registry, so a plugin aggregate that declares one can carry a `REQUIRE` too.

### Conditions of a WHERE

<!-- doc-check: skip reason="a list of forms, not a rule" -->
```locy
x IS r                    x IS NOT r                NOT x IS r
x IS r TO y               x IS NOT r TO y           NOT x IS r TO y
(x, y, v) IS r            (x, y) IS NOT r           NOT (x, y) IS r
(x, y) IS r TO z          (x, y) IS NOT r TO z      NOT (x, y) IS r TO z
ns.generator(a, 3) -> (i, j)        // a plugin's generator: one row per tuple
a.score > $min                      // any Cypher expression
a.tenant = $session.tenant          // a session value
```

Separate conditions with `,` or `AND`. `OR` cannot join `IS` references: write two clauses.
See [Rule References](../language-guide.md#rule-references) and
[Generators](../language-guide.md#generators).

### FOLD Aggregators

| Operator | Semantics | Use In Recursion? |
|----------|-----------|-------------------|
| `COUNT(*)` / `COUNT(expr)` | Row count | Safe (unbounded) |
| `SUM(expr)` | Sum of numbers or of durations (anything else is an error); integers sum to an exact integer | Non-recursive only |
| `AVG(expr)` | Mean of numbers or of durations | Non-recursive only |
| `MIN(expr)` | Minimum value, in Cypher's `ORDER BY` order | Safe in recursion |
| `MAX(expr)` | Maximum value, in Cypher's `ORDER BY` order | Safe in recursion |
| `COLLECT(expr)` | Collect into list | Safe (unbounded) |
| `MSUM(expr)` | Monotonic sum of non-negative numbers; integers sum to an exact integer | Safe (unbounded) |
| `MMAX(expr)` | Monotonic maximum | Safe in recursion |
| `MMIN(expr)` | Monotonic minimum | Safe in recursion |
| `MCOUNT(expr)` | Monotonic count of non-null values | Safe (unbounded) |
| `MCOUNT(*)` / `MCOUNT()` | Monotonic row count | Safe (unbounded) |
| `MNOR(expr)` | Noisy-OR probability: `1 − ∏(1 − pᵢ)` | Safe in recursion |
| `MPROD(expr)` | Product probability: `∏ pᵢ` | Safe in recursion |

`SUM` and `MSUM` over integers keep the total an exact integer, as Cypher's
`sum` does: two ledger amounts of `9007199254740992` and `1` fold to
`9007199254740993`. Should the total leave the 64-bit integer range it
continues as a float (sum overflow widens) rather than wrapping or failing, and a
float among the inputs makes the total a float. Over floats the result is a
float, as before. A group with no non-null input sums to `0` (an integer over
an integer column, `0.0` over a float column).

Recursion safety comes from the aggregate's registered semilattice (`monotone_join`), not from an `M` prefix; the compiler falls back to the six built-in `M*` names only when the aggregate registry has no entry. `SUM` and `AVG` are non-monotone and are rejected inside a recursive stratum.

The aggregates marked *unbounded* are monotone but have no top element, so a recursive fold over one can iterate until `max_iterations` rather than converging — the iteration cap is the backstop. The exception is `COLLECT`, which is assembled after the fixpoint rather than tracked inside it, so it does not itself keep the loop iterating.

## Goal Query

<!-- doc-check: skip reason="grammar notation, not a query" -->
```locy
QUERY name [WHERE ...] [RETURN [DISTINCT] items [ORDER BY ...] [SKIP n] [LIMIT n]]
```

`RETURN` items may aggregate (`count(*)`, `count`, `sum`, `avg`, `min`,
`max`, `collect`, with `DISTINCT`); the other items are the grouping key.

## Derive Command

<!-- doc-check: skip reason="grammar notation, not a query" -->
```locy
DERIVE name [WHERE ...]
```

A rule with a `DERIVE` clause writes only when this command names it; defining the rule alone changes nothing.

## Explain

<!-- doc-check: skip reason="grammar notation, not a query" -->
```locy
EXPLAIN RULE name [WHERE ...]
```

## Assume

<!-- doc-check: skip reason="grammar notation, not a query" -->
```locy
ASSUME { <cypher mutations> } THEN { <locy/cypher body> }
```

## Abduce

<!-- doc-check: skip reason="grammar notation, not a query" -->
```locy
ABDUCE [NOT] name [WHERE ...]
```

## Neural Predicates

<!-- doc-check: skip reason="grammar notation, not a model declaration" -->
```locy
[@independent]                      // the inputs are independent; no shared-input warnings
CREATE MODEL name AS
  INPUT (binding [: Label]) (, (binding [: Label]))*
  [FEATURES feature_expr (, feature_expr)*]
  [FEATURES (subject, column) FROM source_rule]
  OUTPUT (PROB | SCORE) result_name
  USING xervo('provider_alias' [, embedder = 'embed_alias'])
  [CALIBRATION (platt_scaling | isotonic_regression | temperature_scaling | beta_calibration | conformal | conformal(alpha) | none)]
  [VERSION 'string']

CALIBRATE model_name ON MATCH pattern [WHERE expr] TARGET expr METHOD calibration_method [HOLDOUT fraction]
VALIDATE  rule_name  ON MATCH pattern [WHERE expr] TARGET expr METRICS metric (, metric)*
```

`metric` ∈ `brier_score | ece | debiased_ece | accuracy | log_loss | auc`. The classifier-registry key is the `CREATE MODEL <name>`, not the `USING xervo('alias')` provider hint. The feature dict the callable receives is keyed by the `INPUT` binding name; values are the evaluated argument expressions at the call site (under `CALIBRATE`, the model's `FEATURES` expressions by position, or the `INPUT` variables themselves when it declares none; a node arrives as its vid in both places). `HOLDOUT` is a fraction strictly between 0 and 1 (default `0.2`). See [Neural Predicates](../advanced/neural-predicates.md).

## Modules

<!-- doc-check: skip reason="grammar notation, not a program" -->
```locy
MODULE my.module                    // qualifies this program's rules: my.module.<rule>
QUERY my.module.rule_name ...       // short or fully qualified name
USE shared.rules [{ a, b }]         // import a registered module's rules (all, or the listed ones)
```
