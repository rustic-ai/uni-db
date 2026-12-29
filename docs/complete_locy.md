# Locy: Internals and Design

How the Locy compiler and evaluator work, and why. It is written for people who change them.

How to *use* Locy is described on the website only, so that each fact has one place:

| Subject | Page |
|---|---|
| Language: programs, rules, `YIELD`, `IS`, generators, commands | [Language Guide](../website/docs/locy/language-guide.md), [Syntax Cheatsheet](../website/docs/locy/reference/syntax-cheatsheet.md) |
| What a program means: sequence of commands, equal rows, recursion, `EXPLAIN` | [Rule Semantics](../website/docs/locy/rule-semantics.md) |
| `ALONG`, `FOLD`, `REQUIRE`, `BEST BY` | [ALONG, FOLD, BEST BY](../website/docs/locy/advanced/along-fold-bestby.md) |
| `DERIVE`, `ASSUME`, `ABDUCE`, applying derived facts | [DERIVE, ASSUME, ABDUCE](../website/docs/locy/advanced/derive-assume-abduce.md) |
| Modules, registered rules, `PRIORITY`, goal-directed `QUERY` | [Modules, PRIORITY, QUERY](../website/docs/locy/advanced/modules-priority-query.md) |
| Probabilities, models | [Probabilistic Logic](../website/docs/locy/advanced/probabilistic-logic.md), [Neural Predicates](../website/docs/locy/advanced/neural-predicates.md) |
| API, options, errors, warnings | [Python](../website/docs/locy/api/python.md), [Rust](../website/docs/locy/api/rust.md), [Errors & Limits](../website/docs/locy/reference/errors-limits.md) |
| Worked examples | [Use Cases](../website/docs/locy/use-cases.md), [Quickstart](../website/docs/locy/quickstart.md) |

Shorter overviews of the internals are under
[website/docs/internals/locy](../website/docs/internals/locy/architecture.md). Invariants that hold
across the engine are in the [Black Book](UNI_BLACK_BOOK.md).

## 1. Design Decisions

- **One evaluator.** Every command reads facts the fixpoint derived. A second, top-down evaluator
  for goals and `EXPLAIN` existed once; it implemented neither `FOLD` nor `BEST BY`, so its answers
  could differ. Goals are now narrowed by rewriting the program (section 6.2), not by another
  engine. `max_slg_depth`, its limit, is accepted, does nothing and warns.
- **Rules are Cypher.** A clause body is planned as a Cypher `MATCH` with its filters, so rules get
  the scans, indexes and functions Cypher has.
- **A clause has one binder for each variable** ([`binding_plan`](../crates/uni-locy/src/binding_plan.rs)):
  the pattern, a position of a positive `IS`, or a generator output. Every other occurrence is a
  test. The order in which conditions are written therefore has no meaning.
- **A fact is a row.** Rows are the same when their values are equivalent as in `DISTINCT`. The one
  exception is an `ALONG` rule, which has a fact for each derivation path.
- **What a filter means is written, not guessed.** "Show only groups above 50" and "a group counts
  only above 50" differ in a recursive rule. They are two clauses, the `WHERE` after `FOLD` and
  `REQUIRE`.
- **Commands see what earlier commands wrote**, as separate calls in one transaction would.

## 2. Compilation

`parse_locy` (pest grammar `crates/uni-cypher/src/grammar/locy.pest`, on top of `cypher.pest`)
gives a `LocyProgram` ([`locy_ast.rs`](../crates/uni-cypher/src/locy_ast.rs)).
`compile_with_context` ([`compiler/mod.rs`](../crates/uni-locy/src/compiler/mod.rs)) turns it into a
`CompiledProgram`:

```mermaid
graph LR
    A[LocyProgram] --> B[Models]
    B --> C[Modules, rule groups]
    C --> D[Dependency graph]
    D --> E[Strata]
    E --> F[Wardedness]
    F --> G[Type check]
    G --> H[Assembly, commands]
```

| Stage | File in `crates/uni-locy/src/compiler` | What it does |
|---|---|---|
| Models | `models.rs` | Builds the model catalog; the body of an `ASSUME` inherits the program's |
| Modules, groups | `modules.rs` | Resolves `USE` and qualified names, groups the clauses by qualified rule name |
| Dependency graph | `dependency.rs` | A positive edge for each `IS`, a negative one for each `IS NOT`, and one for each rule a model takes a feature from. Registered rules count as known names |
| Strata | `stratify.rs` | Finds strongly connected components (Tarjan), refuses a negative edge inside one, and orders them (Kahn). A component with several rules or a self-edge is recursive |
| Wardedness | `warded.rs` | The other end of an edge to a `NEW` node must be bound by `MATCH` |
| Type check | `typecheck.rs`, `scope.rs` | Infers the columns with their `KEY` and `PROB` flags, compares the clauses of a rule, resolves names by slot, checks aggregates and `prev`, raises the warnings about correlation and domains |
| Assembly | `mod.rs` | Sorts the rules of each component by name, so that a stratum does not depend on hash order, then checks and collects the commands |

The host passes three oracles, all backed by the plugin registry: whether an aggregate is monotone,
in which direction it moves (for `REQUIRE`), and whether a function is an aggregate at all. A
plugin aggregate is thereby judged as a built-in one. Without an oracle only the names of the
built-in aggregates are known.

The result holds the strata in evaluation order, the rule catalog, the model catalog, the warnings
and the commands. A compiled program is cached by a prepared program and is valid for one schema
version and one revision of the plugin registry.

The error types and their causes are listed in
[Errors & Limits](../website/docs/locy/reference/errors-limits.md#compile-errors); the messages are in
[`compiler/errors.rs`](../crates/uni-locy/src/compiler/errors.rs).

## 3. Evaluation

A program runs in two phases:

1. **Strata.** `LocyPlanBuilder` ([`locy_planner.rs`](../crates/uni-query/src/query/locy_planner.rs))
   plans the clause bodies, and `LocyProgramExec`
   ([`locy_program.rs`](../crates/uni-query/src/query/df_graph/locy_program.rs)) evaluates one
   stratum after another in DataFusion. The facts go to the `DerivedStore`, a list of record batches
   for each rule, from which later strata read.
2. **Commands.** The facts are converted to rows, with node and relationship ids filled in, and the
   commands run in program order through a row-level evaluator.

### 3.1 One stratum

A stratum that is not recursive evaluates each clause once and removes duplicate rows. A recursive
one runs `run_fixpoint_loop`
([`locy_fixpoint.rs`](../crates/uni-query/src/query/df_graph/locy_fixpoint.rs)):

```mermaid
graph TD
    A[Evaluate every clause] --> B[Merge the candidates into the facts]
    B --> C{A new fact, or a changed value?}
    C -->|Yes| D{Iteration limit or deadline?}
    D -->|No| E[Feed the change to the clauses that read the stratum]
    E --> B
    D -->|Yes| F[LocyIncomplete, or a partial result]
    C -->|No| G[Post-fixpoint chain]
```

What is evaluated in an iteration (semi-naive evaluation):

- A clause that reads nothing of its stratum runs in the first iteration only.
- A clause with one reference into the stratum reads the referenced rule's *delta*, the facts the
  last merge added.
- A clause with `k` such references runs `k` passes. In pass `i` the i-th reference reads the delta
  and the others the old or the full facts, so each combination with a new fact is met once. A
  delta joined with a delta alone would miss a new fact joined with an old one.

### 3.2 Same facts, same keys

[`KeyColumns`](../crates/uni-query/src/query/df_graph/locy_keys.rs) decides for the whole evaluator
which rows are the same. It writes the key of each value with `uni_common::semantics`, so `1` and
`1.0` meet and the Arrow type of a column plays no part. A fixpoint compares *settled* keys: floats
rounded to 1e-12, without which a sum that differs only in the order of its terms would go round
for ever. The stored facts keep their exact values. A rule evaluated in one pass compares exactly.

A merge keeps the keys of all facts it has seen, so an iteration costs its candidates and not the
facts so far. Three merges exist:

| Rule | Merge |
|---|---|
| Plain, `ALONG` | Append the rows not seen before |
| `BEST BY` | Keep the best row of each `KEY`, found through an index of the held rows |
| `FOLD` read by its own stratum | Replace a contribution when it is derived again with another value |

Each candidate of a clause carries hidden `__deriv_*` columns that tell two derivations apart, such
as two parallel edges. They keep a `FOLD` over the bag of matches, and are removed after the
fixpoint.

### 3.3 What a reference within the stratum reads

FOLD aggregates across **paths**; ALONG accumulates along one. A rule with a `FOLD` therefore has
two views while the stratum runs (`DerivedScanView`):

- **Folded**: one row for each `KEY` with its folded value. A reference reads it when the target
  folds and the referring clause has no `ALONG`. Reading the contributions instead would make one
  child count as many.
- **Contributions**: one row for each derivation. `prev.x`, a negation within the stratum and the
  provenance read these.

The folded view is recomputed after each merge: `PRIORITY`, then `FOLD`, then `REQUIRE`. The
`WHERE` after `FOLD` and `BEST BY` are not part of it. They are not monotone: a fact that appears,
vanishes and appears again would look like progress. For the same reason a `REQUIRE` in a recursive
rule must be one-way, a lower bound over a fold that grows or an upper bound over one that shrinks.

### 3.4 Convergence

A stratum has converged when an iteration adds no row and moves no accumulator. For a rule whose
folded value the stratum reads this is not enough, because a value can move without a new row.
There the whole rows of the folded view are compared with those of the iteration before.

`MSUM`, `MCOUNT` and `COUNT` are monotone but have no greatest value, so a fold over a cycle may
never converge. `max_iterations` is the limit for that, not a sign of a mistake in the evaluator.

### 3.5 After the fixpoint

`PRIORITY`, `FOLD`, `REQUIRE`, the `WHERE` after `FOLD`, `BEST BY`, and expressions over folded
values in `YIELD` run in this order over the converged facts (`apply_post_fixpoint_chain`).
`PRIORITY` comes first because a fold drops the column it needs.

### 3.6 References and generators

- `IS` is a join on the columns its variables name. A value column is read by name through the same
  scan.
- `IS NOT` runs after all positive conditions, as an anti-join, or as a factor `1 - p` when the
  target has a `PROB` column (`locy_complement.rs`). Its target is in a lower stratum and does not
  change, so its index is built once.
- A generator runs as `LocyGenerateExec` (`locy_generate.rs`) inside the clause body, once the
  variables it reads are bound.

## 4. Probabilities

The user's view, with the formulas and the worked values, is in
[Probabilistic Logic](../website/docs/locy/advanced/probabilistic-logic.md). This is how it is computed
(`locy_lineage.rs`, `locy_bdd.rs`):

- A derivation is `own event AND every fact it refers to AND NOT every fact it negates`. A fact is
  the `OR` of its derivations (`MNOR`, or no fold) or their `AND` (`MPROD`).
- The probability of a row's own event is its `PROB` value divided by the referenced
  probabilities and complements in it. Rows over the same expression and the same nodes and
  relationships are one event.
- The references of a row are read in one place, `RefResolver`, from hidden columns the planner adds
  (`__deriv_isref_*`, `__deriv_isnot_*`). Exact inference, `TopKProofs` and `EXPLAIN` use the same
  ones, so they agree even on a subject the rule does not yield.
- If no formula reads an event twice, the default value is already exact. Only the facts for which
  one does are reported, and in exact mode computed again. A rule that is not recursive, or has no
  fold, is treated the same way.
- Exact mode builds a binary decision diagram over the events and evaluates it by Shannon
  expansion. `SemiringKind::BddExact` and `exact_probability` select the same computation.

```mermaid
graph TD
    A[A rule with a PROB column] --> B{Does a fact's formula read an event twice?}
    B -->|No| C[The default value is exact]
    B -->|Yes| D{Exact mode?}
    D -->|No| E[Default value, SharedProbabilisticDependency]
    D -->|Yes| F{More events than max_bdd_variables?}
    F -->|No| G[Exact value, SharedDependencyResolved]
    F -->|Yes| H[Default value, BddLimitExceeded]
```

A fact used by several `KEY` groups is exact in each, but the groups are not computed jointly
(`CrossGroupCorrelationNotExact`).

Provenance is recorded when a program has an `EXPLAIN RULE`, a fold that needs it, or top-k proofs,
and then in every evaluation of the program, hypothetical ones included. `top_k_proofs` bounds
the derivations kept for `EXPLAIN`; it is independent of the `k` of the `TopKProofs` semiring.

## 5. Expressions

Expressions of a rule are compiled for DataFusion (`CypherPhysicalExprCompiler`) and can reach
storage, the schema and models. Expressions of a command (`WHERE`, `RETURN`, `ORDER BY`) are
evaluated row by row over facts. They use the value functions Cypher uses, so an operator answers
as in a Cypher `RETURN`, but a function that needs an index or a model is not available there. The
test `locy::locy_operator_parity` compares the two for every operator and pair of operand types.

Facts carry a node as its id and a relationship as its own id, which overlap. Which column holds
which is known from the rules (`uni_locy::entity_columns`), never guessed from the values.

## 6. Commands

### 6.1 Sequence and re-evaluation

`CommandSequence` (`locy_sequence.rs`) serves the top level and the body of an `ASSUME`. A write
marks the facts stale; the next command that reads facts derives them again. A Cypher command reads
the graph and not the facts, so nothing is derived after the last write, and several writes in a row
cost one derivation.

Only affected strata are derived. [`incremental.rs`](../crates/uni-locy/src/incremental.rs) decides
from the text alone: it compares what a write touches with what each rule reads and closes the
result over references. The criterion is in
[Rule Semantics](../website/docs/locy/rule-semantics.md#incremental-re-evaluation). It is conservative:
where it cannot tell, a stratum is affected. An affected stratum is derived from scratch. A
fixpoint seeded with the change would need the change of every clause body, which no operator
computes, and would be wrong for deletions, negation and aggregates.

### 6.2 Goal-directed QUERY

[`magic.rs`](../crates/uni-locy/src/magic.rs) rewrites a program for a `QUERY` that pins a node `KEY`
(magic sets). For each rule the goal reaches it adds a copy that derives only for the nodes it is
asked about, and a *magic* rule that holds these nodes. The planner and the fixpoint run the
result as any other program.

| Construct in the rule | Treatment |
|---|---|
| Plain rule, recursive or not | Rewritten |
| `IS NOT` | The target is read in full |
| `FOLD`, `BEST BY`, `REQUIRE`, not recursive | Rewritten: a guard on `KEY` keeps or drops whole groups |
| The same in a recursive stratum | Full evaluation: the iterations would differ |
| `ALONG`, `PROB`, `PRIORITY`, generators, models, `DERIVE` rules | Full evaluation |

Bindings are passed through the `MATCH` pattern only, never from one `IS` into the next, so a magic
rule reads the graph and other magic rules and the program stays stratified. The query keeps its
whole `WHERE`: the rewrite may only derive too much, never too little. Copies (`__locy_gd…`) and
magic rules (`__locy_gdm…`) are hidden from the result; `profile()` shows them. The TCK runs in
`GoalDirected::Shadow`, which evaluates every rule and answers from the rewrite, when
`UNI_LOCY_TCK_GOAL_DIRECTED=shadow` is set.

### 6.3 ASSUME and ABDUCE

Both work under a savepoint: apply the change, derive the affected strata, answer, roll back.
`ABDUCE` builds a derivation tree, proposes one edit for each graph fact in it (or, for a positive
goal, each missing edge) and validates every candidate that way, one at a time.

### 6.4 EXPLAIN RULE

With recorded provenance (mode A) the tree is built from the derivations the fixpoint recorded. A
referenced fact is expanded where it first appears, up to `max_explain_depth`; elsewhere it is a
leaf marked `(cycle)`, `(derived above)` or `(depth limit)`. Without provenance (mode B, which
`ABDUCE` uses) the tree is rebuilt from the published facts by running each clause's `MATCH` again,
with one derivation for each fact.

## 7. Limits

`timeout` is one budget for the program and all its re-evaluations. Between strata and iterations
the loop checks it itself and reports `LocyIncomplete`, which names the rules cut short. Inside an
operator or a command the deadline of the statement applies, and the error is `Timeout`.
`max_iterations` is always met between iterations and gives `LocyIncomplete` with reason
`iteration_limit`. `max_derived_bytes` bounds the facts of one rule. With `allow_partial` the
result is returned with the same diagnostics, and no command is answered from facts that are not
complete.

## 8. Grammar

[`locy.pest`](../crates/uni-cypher/src/grammar/locy.pest) is the definition. Its outline:

```text
program    = [MODULE name] (USE name [{ name, ... }])* statement+
statement  = rule | model | CALIBRATE ... | VALIDATE ... | query | derive | assume
           | abduce | explain | Cypher statement
rule       = CREATE RULE name [PRIORITY integer] AS
             MATCH pattern
             [WHERE condition ((, | AND) condition)*]
             [ALONG name = expr, ...]
             [FOLD name = aggregate(expr), ...]
             [REQUIRE condition ...]
             [WHERE condition ...]
             [BEST BY expr [ASC | DESC], ...]
             (YIELD item, ... | DERIVE pattern, ... | DERIVE MERGE a, b)
condition  = subject IS [NOT] name [TO x] | NOT subject IS name [TO x]
           | name(args) -> (x, ...) | expr
subject    = x | (x, ...)
item       = KEY expr [AS name] | expr [AS name] [PROB] | expr AS PROB
query      = QUERY name [WHERE expr] [RETURN ...]
derive     = DERIVE name [WHERE expr]
assume     = ASSUME { writes } THEN { statements }
abduce     = ABDUCE [NOT] name [WHERE expr]
explain    = EXPLAIN RULE name [WHERE expr]
```

`UNION` joins plain Cypher queries only. Expressions inside Locy clauses are parsed again as Cypher
expressions, so the two languages cannot drift apart. The reserved words are the rule
`locy_keyword_reserved`; the others are keywords only where the grammar expects them.

## 9. Where the Code Is

| Crate | Part | Files |
|---|---|---|
| `uni-cypher` | Grammar, parser, syntax tree | `src/grammar/locy.pest`, `src/locy_ast.rs` |
| `uni-locy` | Compiler | `src/compiler/`, `src/binding_plan.rs`, `src/is_binding.rs`, `src/names.rs` |
| | Goal-directed rewrite, incremental criterion | `src/magic.rs`, `src/incremental.rs` |
| | Probabilities | `src/semiring.rs`, `src/top_k_proofs.rs`, `src/dependency_dnf.rs` |
| | Models | `src/neural.rs`, `src/calibration.rs` |
| | Configuration, results | `src/config.rs`, `src/result.rs`, `src/types.rs` |
| `uni-query` | Planning | `src/query/locy_planner.rs`, `src/query/planner_locy_types.rs` |
| | Strata | `src/query/df_graph/locy_program.rs`, `locy_fixpoint.rs`, `locy_keys.rs`, `locy_fold.rs`, `locy_best_by.rs`, `locy_priority.rs`, `locy_complement.rs`, `locy_generate.rs` |
| | Probabilities, provenance | `src/query/df_graph/locy_lineage.rs`, `locy_bdd.rs`, `locy_explain.rs` |
| | Commands | `src/query/df_graph/locy_sequence.rs`, `locy_query.rs`, `locy_derive.rs`, `locy_assume.rs`, `locy_abduce.rs`, `locy_calibrate.rs`, `locy_validate.rs` |
| `uni` | API, command dispatch, rule registry | `src/api/impl_locy.rs`, `src/api/locy_builder.rs`, `src/api/rule_registry.rs` |
| `uni-plugin` | Aggregates and generators of plugins | `src/traits/locy.rs` |

## 10. Tests

- `crates/uni-locy-tck` holds the conformance suite: 76 feature files, 586 scenarios. See
  [Locy TCK](../website/docs/internals/locy/tck.md) for how to run it.
- `crates/uni/tests/common/locy/` holds the integration tests, one module for each subject.
- `crates/uni-cypher/tests/docs_snippets.rs` parses the Locy and Cypher blocks of the documentation.
