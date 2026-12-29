# Locy Foundations

## Mental Model

Locy evaluates rules over a property graph and produces **derived facts**. Those derived facts can then be queried, explained, or materialized back into the graph.

## Core Concepts

### Base Facts vs Derived Facts

- Base facts: persisted nodes/edges/properties.
- Derived facts: inferred rows produced by rule evaluation.

### Strata and Fixpoint

Locy groups rules into strata using dependency analysis:

- Positive recursion evaluates until no new facts appear.
- Negation is restricted via stratification to preserve correctness.

### Rule Anatomy

```locy
CREATE RULE reachable AS
MATCH (a:Node)-[:EDGE]->(b:Node)
YIELD KEY a, KEY b
```

A rule typically has:

- `MATCH` pattern
- Optional conditions (`WHERE`, `IS`, `IS NOT`)
- Optional path or aggregate clauses (`ALONG`, `FOLD`, `REQUIRE`, post-FOLD `WHERE`, `BEST BY`)
- Output (`YIELD` or `DERIVE`)

### How a Program Is Evaluated

Rules are evaluated bottom-up: Locy derives the facts of every rule, stratum by stratum, and only
then runs the commands. A rule therefore has no side effects and no order; whatever writes is a
command. A `QUERY` that pins a node `KEY` derives only the facts its goal needs
([Goal-directed QUERY](advanced/modules-priority-query.md#goal-directed-query)).

### Coming From Another Logic Language

| You know | In Locy |
|---|---|
| Datalog predicates and Horn clauses | Rules over graph patterns; several clauses of one name are one relation |
| Stratified negation | `IS NOT`; a cycle through it is refused |
| Aggregates, only outside recursion | `FOLD`, also in recursion with a monotone aggregate |
| Cut and clause order | None; `PRIORITY` and `BEST BY` choose among facts |
| Closed world | The graph as the evaluation sees it: its snapshot, or the transaction's state |
| Probabilistic facts | A `PROB` column, combined with `MNOR` and `MPROD` |

## Safety and Predictability

- Rule schemas are validated at compile time.
- Cyclic negation is rejected.
- An unknown function, rule or parameter is an error, never an empty result.
- `LocyConfig` lets you cap iterations, memory, and timeout.
- Probabilistic guardrails: `top_k_proofs` keeps at most k proofs per derived fact, `exact_probability` enables BDD-based exact evaluation for shared-proof groups (capped by `max_bdd_variables`).

## Next

Continue with [Quickstart](quickstart.md) for an end-to-end example.
