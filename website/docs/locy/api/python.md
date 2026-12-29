# Locy Python API Integration

## Setup

All Locy operations go through a **Session** (sync) or **AsyncSession** (async), created from a `Uni` instance:

```python
import uni_db

db = uni_db.Uni.open("./my-graph")   # or Uni.temporary() for a throwaway database
session = db.session()
```

The examples below use this graph and this program:

```python
with session.tx() as tx:
    tx.execute("""
    CREATE (a:Node {name: 'A'}), (b:Node {name: 'B'}), (c:Node {name: 'C'}),
           (a)-[:EDGE {weight: 0.9}]->(b), (b)-[:EDGE {weight: 0.6}]->(c),
           (a)-[:EDGE {weight: 0.1}]->(c)
    """)
    tx.commit()

program = """
CREATE RULE reachable AS
MATCH (a:Node)-[e:EDGE]->(b:Node)
WHERE e.weight >= $threshold
YIELD KEY a, KEY b

CREATE RULE reachable AS
MATCH (a:Node)-[e:EDGE]->(mid:Node)
WHERE e.weight >= $threshold AND mid IS reachable TO b
YIELD KEY a, KEY b

QUERY reachable RETURN a.name AS source, b.name AS target
"""
```

## Sync API

```python
out = session.locy(program, {"threshold": 0.5})
print(out.rows())                 # A-B, B-C and A-C
```

A program without parameters needs no second argument.

## Async API

```python
import asyncio

async def main() -> None:
    adb = await uni_db.AsyncUni.open("./my-async-graph")
    asession = adb.session()
    out = await asession.locy(program, {"threshold": 0.5})
    print(out.rows())
    facts = await out.derived_async()
    print(len(facts["reachable"]))

asyncio.run(main())
```

## Fluent Builder (`SessionLocyBuilder`)

For advanced configuration, use the builder API:

```python
out = (
    session.locy_with(program)
    .param("threshold", 0.5)
    .timeout(60.0)
    .max_iterations(500)
    .with_config({
        "max_explain_depth": 50,
        "max_abduce_candidates": 30,
        "max_abduce_results": 10,
        "max_derived_bytes": 64 * 1024 * 1024,
        "deterministic_best_by": True,
        # Probabilistic reasoning
        "strict_probability_domain": True,
        "probability_epsilon": 1e-15,
        "exact_probability": True,
        "max_bdd_variables": 1000,
        "top_k_proofs": 100,
        # Goal-directed QUERY evaluation: "auto" (default), "off", "on" or "shadow"
        "goal_directed": "on",
        # Rules whose facts result.derived carries: "all" (default), "none" or a list
        "returned_rules": ["reachable"],
        # True: return the partial result of a run that met a limit
        "allow_partial": False,
    })
    .run()
)
```

A setter of the builder wins over the same option of `with_config`, whichever is called first. An
unknown key is a `ValueError`. The options and their defaults are listed in
[Errors & Limits](../reference/errors-limits.md#operational-limits-via-locyconfig).

`uni_db.LocyConfig(...)` takes the same options as keywords, with the timeout as `timeout_secs`,
and reports them as attributes; `LocyConfig().timeout_secs` is `None` until it is set. `with_config`
takes either form.

`returned_rules` takes `"all"`, `"none"` or a list of rule names. Every
returned fact is converted to a row with its nodes and edges filled in, so a
program that derives many facts and only writes a few (`DERIVE`) is faster
with `"none"`. Commands are answered the same whatever is returned.

`goal_directed` takes `"auto"`, `"off"`, `"on"` or `"shadow"`
(case-insensitive; any other string raises `ValueError`). The same option is
the `goal_directed=` keyword of `uni_db.LocyConfig(...)`, which reports it
back as a lowercase string. Under the default `"auto"`, a `QUERY` whose
`WHERE` pins a node KEY column derives only what that goal reaches; its
answers are unchanged, and so is `result.derived`: a rule only such goals
needed is derived the first time `result.derived` is read, against the
snapshot the evaluation read, and the warnings that derivation raised are
appended to `result.warnings`. That first read blocks while it runs and raises
what the derivation raised; in async code use `await result.derived_async()`,
which derives on the runtime without blocking the event loop and returns the
same dict. `"off"` evaluates every rule in full; with `"on"` such
a rule is left out of `result.derived` rather than returned partial;
`"shadow"` answers from the rewrite while evaluating every rule. See
[Goal-directed QUERY](../advanced/modules-priority-query.md#goal-directed-query).

Builder methods:

| Method | Description |
|--------|-------------|
| `.param(name, value)` | Add a named parameter |
| `.params(dict)` | Add multiple parameters |
| `.timeout(seconds)` | Set evaluation timeout |
| `.max_iterations(n)` | Set recursion iteration cap |
| `.max_memory(bytes)` | Set the evaluation's memory limit |
| `.with_config(dict)` | Set full `LocyConfig` options |
| `.cancellation_token(token)` | Attach a cancellation token; cancelling it aborts the evaluation with `UniCancelledError` |
| `.run()` | Execute and return `LocyResult` |
| `.explain()` | Compile and return `LocyExplainOutput` without evaluating |
| `.profile()` | Execute and return `(LocyResult, LocyProfileOutput)` |

## Transactions

`tx.locy(...)` and `tx.locy_with(...)` read the state of the transaction and write into it:

```python
with session.tx() as tx:
    result = tx.locy("""
    CREATE RULE strong AS
    MATCH (a:Node)-[e:EDGE]->(b:Node)
    WHERE e.weight > 0.5
    DERIVE (a)-[:STRONG]->(b)

    DERIVE strong
    """)
    print(result.command_results[0].affected)      # 2
    tx.commit()
```

When a program fails after it has written, the transaction is rollback-only: `tx.commit()` raises
`UniTransactionRollbackOnlyError`, and only `tx.rollback()` remains. The differences between a
session and a transaction are listed in
[Rule Semantics](../rule-semantics.md#in-a-session-a-transaction-and-a-scratch-transaction).

## Session Values

A program reads `$session.<key>` from the values set on its session:

```python
session.params().set("root", "A")

out = session.locy("""
CREATE RULE from_root AS
MATCH (a:Node)-[:EDGE]->(b:Node)
WHERE a.name = $session.root
YIELD KEY b

QUERY from_root RETURN b.name AS name
""")
print(out.rows())                 # B and C
```

`tx.locy` and prepared programs see these values too, as they are when the program starts. A map
passed with the call, `{"session": {"root": "B"}}`, wins over them key by key.

## Prepared Programs

`prepare_locy` compiles a program once, to run it many times with other parameters:

```python
prepared = session.prepare_locy(program)

for threshold in (0.05, 0.5, 0.95):
    out = prepared.execute({"threshold": threshold})
    print(threshold, len(out.rows()))

out = prepared.bind().param("threshold", 0.5).execute()
```

- It is compiled again when the schema or the plugins have changed since, and it uses the rules
  registered at the time of the call.
- It runs with the default configuration. For a timeout or another option use `locy_with`.
- `tx.prepare_locy(...)` prepares a program for one transaction, whose state it reads and writes;
  after the transaction it raises `UniTransactionAlreadyCompletedError`.
- `session.cancel()` stops a running one.
- In async code, `await session.prepare_locy(program)`, and `await` each `execute`.

To share rules rather than whole programs, register them; see
[Registered Rules](../advanced/modules-priority-query.md#registered-rules).

## Compile-Only Check

Validate a program without evaluating it:

```python
compiled = session.compile_locy(program)
print(compiled.num_strata, compiled.num_rules, compiled.rule_names)
```

## Return Contract (`LocyResult`)

`LocyResult` is a class with the following attributes:

| Attribute | Type | Description |
|-----------|------|-------------|
| `derived` | `dict[str, list[dict]]` | Facts derived by each rule (keyed by rule name) |
| `stats` | `LocyStats` | Iteration counts, timing, stratum info |
| `command_results` | `list` | One result object per command: `QueryCommandResult`, `AssumeCommandResult`, `DeriveCommandResult`, `CypherCommandResult`, `ExplainCommandResult`, `AbduceCommandResult`. `CALIBRATE` and `VALIDATE` give a `dict` whose `type` is `'calibrate'` or `'validate'` |
| `warnings` | `list[dict]` | Runtime warnings (e.g., `shared_probabilistic_dependency`) |
| `compile_warnings` | `list[dict]` | What the compiler warns of, such as `having_in_recursive_path`; each has `code`, `message` and `rule_name` |
| `incomplete` | `dict \| None` | With `allow_partial`, what a limit cut: `reason`, the strata completed, `incomplete_rules`, `skipped_rules`, `complement_rules_affected`. `None` for a complete result |
| `timed_out` | `bool` | Whether a limit cut the run: `True` exactly when `incomplete` is set |
| `metrics` | `QueryMetrics` | Times and scan counters, as a Cypher result carries |
| `notices` | `list[str]` | Texts beside `warnings`: a bound that cut an `ABDUCE`, the warnings a Cypher statement gives |
| `approximate_groups` | `dict[str, list[str]]` | Rule/key groups that fell back to approximate probability mode |
| `derived_fact_set` | `DerivedFactSet \| None` | Opaque fact set for `tx.apply()` materialization: every write of a session-level program (DERIVE output and Cypher writes), in program order. `None` when there is nothing to apply, and always from `tx.locy(...)` |

Helper methods:

| Method | Description |
|--------|-------------|
| `.has_warning(code)` | Check if a specific warning code is present |
| `.warnings_list()` | Get all warnings |
| `.derived_facts(rule)` | Get derived facts for a specific rule |
| `.rows()` | Get result rows from the first `QUERY` or Cypher command, searching an `ASSUME`'s body results depth first |
| `.columns()` | Get query result column names |
| `.iterations` | Number of fixpoint iterations performed |

### ASSUME results

An `ASSUME ... THEN { ... }` returns an `AssumeCommandResult` with one result per
body command:

```python
with session.tx() as tx:
    tx.execute("CREATE (:Person {name: 'Ann'})-[:KNOWS]->(:Person {name: 'Bo'})")
    tx.commit()

result = session.locy("""
CREATE RULE link AS MATCH (a:Person)-[:KNOWS]->(b:Person) DERIVE (a)-[:LINK]->(b)
CREATE RULE linked AS MATCH (a:Person)-[:LINK]->(b:Person) YIELD KEY a, KEY b
ASSUME { CREATE (:Marker) } THEN {
  QUERY linked RETURN a.name AS a, b.name AS b
  DERIVE link
  QUERY linked RETURN a.name AS a, b.name AS b
}
""")
assume = result.command_results[0]
before, derive, after = assume.results   # QueryCommandResult, DeriveCommandResult, QueryCommandResult
derive.affected                          # edges the body's DERIVE wrote
assume.derived["linked"]                 # facts after the mutations, before the body's first command
assume.rows                              # the first row-producing result's rows: `before.rows`
```

| Attribute | Type | Description |
|-----------|------|-------------|
| `results` | `list` | One result per body command, in order; a nested ASSUME is an `AssumeCommandResult` |
| `derived` | `dict[str, list[dict]]` | Every rule's facts in the hypothetical state the body's first command reads |
| `rows` | `list[dict]` | The first row-producing body result's rows (depth first), or `[]` |

### Warnings

Each warning dict has:

```python
example = {
    "code": "shared_probabilistic_dependency",  # the snake_case code, see below
    "severity": "warning",    # "info" for a status report (shared_dependency_resolved)
    "message": "...",
    "rule_name": "supplier_risk",
    "variable_count": None,   # set for bdd_limit_exceeded, and after a fallback
    "key_group": None,        # set when a specific key group is affected
    "probability": {          # shared-dependency codes only, else None
        "inference_mode": "approximate",   # "exact", "top_k_proofs"
        "resolution": "not_attempted",     # "completed", "fallback"
        "reason": "exact_probability_disabled",  # or "bdd_variable_limit_exceeded"; None when completed
        "groups_detected": 1,              # KEY groups resting on shared evidence
        "groups_fallen_back": 1,           # of those, groups that kept the independence value
        "configured_bdd_variable_limit": None,  # max_bdd_variables, when resolution was attempted
        "effective_bdd_variable_limit": None,   # the limit applied (capped by the BDD library)
    },
}
```

Warning codes:

| Code | Meaning |
|------|---------|
| `shared_probabilistic_dependency` | MNOR/MPROD proof paths reuse the same evidence and the value was computed as if they did not: exact mode was off, or a group fell back. The result may overestimate; `probability` says which |
| `shared_dependency_resolved` | Informational (`severity == "info"`): proof paths share evidence, and exact (or top-k proof) inference evaluated every shared group without the independence assumption |
| `bdd_limit_exceeded` | `exact_probability` was enabled but group exceeded `max_bdd_variables`; fell back to independence mode |
| `cross_group_correlation_not_exact` | Shared evidence spans multiple aggregate groups; cross-group correlation is approximate |
| `fuzzy_not_probabilistic` | The `max_min_prob` semiring is applied to a rule with a `PROB` column |
| `top_k_pruning_crossed_dependency` | `top_k_proofs` dropped a proof that shared evidence with a kept one; a larger `k` is more exact |
| `probability_read_not_factor` | A `PROB` expression reads a referenced probability other than as one product factor |
| `entity_hydration_incomplete` | Some `KEY` columns hold node ids instead of nodes |

With two suppliers depending on one facility event of probability 0.2, an
MNOR over the suppliers is 0.36 in ordinary mode, with
`shared_probabilistic_dependency` (`inference_mode: "approximate"`,
`resolution: "not_attempted"`), and 0.2 with `exact_probability=True`, with
`shared_dependency_resolved` (`inference_mode: "exact"`,
`resolution: "completed"`) and no overestimation warning.

Rows from approximate groups are marked with `_approximate = True` in the derived facts.

### Checking Warnings

```python
out = session.locy(program, {"threshold": 0.5})

if out.warnings:
    for w in out.warnings:
        print(f"[{w['code']}] {w['message']}")

# Check for a specific warning code (the snake_case code string)
has_shared = out.has_warning("shared_probabilistic_dependency")

# Inspect which groups are approximate
for rule, groups in out.approximate_groups.items():
    print(f"Rule '{rule}' has approximate groups: {groups}")
```

## Errors

A mistake in the program raises `UniParseError` or `UniLocyCompileError`, a failure while it runs
`UniLocyRuntimeError`, and a limit `UniTimeoutError`, `UniLocyIncompleteError` or
`UniMemoryLimitExceededError`:

```python
try:
    session.locy("QUERY nobody RETURN a")
except uni_db.UniLocyCompileError as error:
    print("wrong program:", error)
except (uni_db.UniTimeoutError, uni_db.UniLocyIncompleteError) as error:
    print("too expensive:", error)
```

`UniLocyCompileError` and `UniLocyRuntimeError` extend `UniQueryError`. All cases are in
[Errors of a program](../reference/errors-limits.md#errors-of-a-program). `UniLocyIncompleteError`
has the attributes `reason`, `elapsed_ms`, `limit_ms`, `max_iterations`, `completed_strata`,
`total_strata`, `incomplete_rules`, `skipped_rules` and `complement_rules_affected`.

## Notes

- Python API currently materializes query result lists.
- Use focused `QUERY` clauses to keep payloads manageable.
- A registered `AuthzPolicy` authorizes every Locy evaluation before it runs,
  as it does Cypher; see [Authorization](rust.md#authorization) for the
  actions a program asks for.

## Full API References

- [Main Python API Reference](../../reference/python-api.md)
- [Generated Python API Docs](../../api/python/index.md)
