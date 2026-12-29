# Locy: The Complete Reference

> **Datalog-Inspired Logic Programming for the Uni Graph Database**
>
> The definitive reference for Locy — recursive rules, path accumulation, aggregation, probabilistic reasoning, hypothetical analysis, abductive inference, and graph materialization over Uni's property graph.

---

## Table of Contents

- [Part I: Foundations](#part-i-foundations)
  - [1. Introduction](#1-introduction)
  - [2. Quick Start](#2-quick-start)
- [Part II: Language Reference](#part-ii-language-reference)
  - [3. Program Structure](#3-program-structure)
  - [4. Rule Definition (CREATE RULE)](#4-rule-definition-create-rule)
  - [5. IS References (Rule Composition)](#5-is-references-rule-composition)
  - [6. YIELD Clause (Output Schema)](#6-yield-clause-output-schema)
  - [7. ALONG (Path-Carried Values)](#7-along-path-carried-values)
  - [8. FOLD (Aggregation)](#8-fold-aggregation) (including post-FOLD WHERE / HAVING)
  - [9. BEST BY (Witness Selection)](#9-best-by-witness-selection)
  - [10. DERIVE (Graph Materialization)](#10-derive-graph-materialization)
  - [11. PRIORITY (Default/Exception Reasoning)](#11-priority-defaultexception-reasoning)
  - [12. Probabilistic Reasoning](#12-probabilistic-reasoning)
- [Part III: Commands](#part-iii-commands)
  - [13. Commands](#13-commands)
- [Part IV: Under the Hood](#part-iv-under-the-hood)
  - [14. Compilation Pipeline](#14-compilation-pipeline)
  - [15. Execution Model](#15-execution-model)
- [Part V: Using Locy](#part-v-using-locy)
  - [16. API Reference](#16-api-reference)
  - [17. Configuration Reference](#17-configuration-reference)
- [Part VI: Reference](#part-vi-reference)
  - [18. Error Reference](#18-error-reference)
  - [19. Best Practices & Anti-Patterns](#19-best-practices--anti-patterns)
  - [20. Complete Examples](#20-complete-examples)
- [Appendices](#appendices)
  - [Appendix A: Grammar Reference](#appendix-a-grammar-reference)
  - [Appendix B: AST Type Hierarchy](#appendix-b-ast-type-hierarchy)
  - [Appendix C: Crate Map](#appendix-c-crate-map)
  - [Appendix D: TCK Coverage Map](#appendix-d-tck-coverage-map)

---

# Part I: Foundations

# 1. Introduction

## 1.1 What Locy Is

**Locy** (Logic + Cypher) is a Datalog-inspired logic programming language that extends OpenCypher with **recursive rules**, **path-carried values**, **aggregation**, **probabilistic inference**, **hypothetical reasoning**, **abductive inference**, and **graph materialization**. Every valid Cypher query is a valid Locy program — Locy is a strict superset.

Locy compiles rules into execution plans that run inside Uni's DataFusion-based query engine. It is not a separate engine — it reuses the same physical operators, Arrow columnar format, and storage layer as regular Cypher queries.

**Positioning relative to other languages:**

| Language | Locy's Relationship |
|----------|-------------------|
| **Datalog** | Locy adopts Datalog's recursive rules, stratified negation, and semi-naive fixpoint evaluation. Unlike pure Datalog, Locy operates over a typed property graph (not flat relations) and supports path accumulation, witness selection, and graph mutation. |
| **ProbLog** | Locy's MNOR/MPROD with PROB annotations provide probabilistic reasoning similar to ProbLog's probabilistic facts, including BDD-based exact inference for shared proofs. |
| **SQL Recursive CTEs** | Locy rules are like named recursive CTEs with stratified negation, priority-based overriding, and probabilistic aggregation — features absent from SQL. |
| **Prolog** | Locy evaluates bottom-up only (generator rules included); ABDUCE provides abductive reasoning. |
| **OpenCypher** | Locy is a superset. All Cypher MATCH/CREATE/MERGE/RETURN queries work unchanged inside a Locy program. |

## 1.2 When to Use Locy vs Plain Cypher

| Task | Use Cypher | Use Locy |
|------|-----------|----------|
| Simple CRUD (create, read, update, delete) | Yes | Overkill |
| One-shot pattern matching | Yes | Overkill |
| Schema DDL | Yes | Not supported in rules |
| Transitive closure / reachability | Awkward (`[*]` paths) | Natural (recursive rules) |
| Weighted shortest path | Not expressible | ALONG + BEST BY |
| Risk/score propagation | Not expressible | Recursive FOLD |
| Probabilistic inference | Not expressible | MNOR/MPROD + PROB |
| What-if analysis | Not expressible | ASSUME |
| Root cause analysis | Not expressible | ABDUCE |
| Proof/explanation traces | Not expressible | EXPLAIN RULE |
| Graph materialization from reasoning | Manual CREATE | DERIVE |
| Permission resolution with priorities | Complex workarounds | PRIORITY rules |

## 1.3 Core Concepts in 60 Seconds

- **Rules** define named derived relations — like database views that can be recursive. `CREATE RULE reachable AS MATCH ... YIELD ...`
- **Multi-clause rules** (same name, different bodies) provide union semantics — the base case and recursive case.
- **IS references** compose rules: `WHERE x IS reachable` joins against the `reachable` relation. `IS NOT` provides stratified negation.
- **YIELD** defines the output schema. `KEY` marks grouping columns (identity of a fact). `PROB` marks probability columns.
- **FOLD** aggregates across rows per KEY group: `FOLD total = SUM(amount)`. Monotonic variants (MSUM, MNOR, MPROD) are safe in recursion.
- **ALONG** accumulates values along recursive paths: `ALONG cost = prev.cost + e.weight`.
- **BEST BY** selects the optimal derivation per KEY group: `BEST BY cost ASC`.
- **Commands** run after strata converge, in sequence: QUERY (goal lookup), DERIVE (materialize to graph), ASSUME (what-if), ABDUCE (why/why-not), EXPLAIN RULE (proof trace). A command reads the state every earlier command of the program left, so a QUERY after a DERIVE sees the derived edges (§13.1).

```mermaid
graph LR
    subgraph "Locy Mental Model"
        G["Graph Data<br/>Nodes & Edges"] --> R["Rules<br/>CREATE RULE ... AS ..."]
        R --> D["Derived Relations<br/>Computed Facts"]
        D --> C["Commands<br/>QUERY / DERIVE / ASSUME<br/>ABDUCE / EXPLAIN"]
        C --> O["Results<br/>Rows / Proof Trees<br/>Modifications / Facts"]
    end
```

---

# 2. Quick Start

## 2.1 Your First Rule — Transitive Closure

Set up a graph:

```cypher
CREATE (a:Node {name: 'A'}), (b:Node {name: 'B'}), (c:Node {name: 'C'})
CREATE (a)-[:EDGE]->(b), (b)-[:EDGE]->(c)
```

Define a `reachable` rule with two clauses (base case + recursive case):

```
CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

**Line by line:**
- **Clause 1 (base case):** Any direct edge from `a` to `b` makes `(a, b)` reachable.
- **Clause 2 (recursive case):** If `a` has a direct edge to `mid`, and `mid IS reachable TO b` (i.e., `mid` can reach `b` transitively), then `(a, b)` is also reachable.
- **YIELD KEY a, KEY b:** The rule outputs pairs `(a, b)`. KEY marks both as grouping columns — duplicate pairs are deduplicated.

**Result:** `{(A,B), (B,C), (A,C)}` — A reaches C transitively through B.

## 2.2 Your First Aggregation — FOLD SUM

```
CREATE RULE spending AS
    MATCH (p:Person)-[r:PAID]->(i:Invoice)
    FOLD total = SUM(r.amount)
    YIELD KEY p, total
```

- **FOLD total = SUM(r.amount):** Aggregates `r.amount` across all invoices per person.
- **KEY p:** Groups by person. Each person gets one output row with their total.

## 2.3 Your First Recursive Accumulation — Shortest Path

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

- **ALONG cost = r.distance (base):** Direct edge cost.
- **ALONG cost = prev.cost + r.distance (recursive):** `prev.cost` is the accumulated cost from the previous hop.
- **BEST BY cost ASC:** Per `(a, b)` pair, keep only the minimum-cost path.

## 2.4 Your First Probabilistic Rule — Risk Combination

```
CREATE RULE component_risk AS
    MATCH (c:Component)-[s:SIGNAL]->(f:Flag)
    FOLD risk = MNOR(s.probability)
    YIELD KEY c, risk PROB

CREATE RULE safe_component AS
    MATCH (c:Component)
    WHERE c IS NOT component_risk
    YIELD KEY c, 1.0 AS confidence PROB
```

- **FOLD risk = MNOR(s.probability):** Noisy-OR: "at least one signal fires." Formula: `1 − ∏(1 − pᵢ)`.
- **risk PROB:** Marks the `risk` column as carrying a probability value.
- **c IS NOT component_risk:** Because `component_risk` has a PROB column, `IS NOT` computes the probabilistic complement: `confidence = 1 − risk`.

## 2.5 Running Locy

### Rust

```rust
let session = db.session();

// Simple evaluation
let result = session.locy("
    CREATE RULE reachable AS
        MATCH (a:Node)-[:EDGE]->(b:Node)
        YIELD KEY a, KEY b
    CREATE RULE reachable AS
        MATCH (a:Node)-[:EDGE]->(mid:Node)
        WHERE mid IS reachable TO b
        YIELD KEY a, KEY b
").await?;

for (rule_name, facts) in result.derived_rules().await? {
    println!("{}: {} facts", rule_name, facts.len());
}

// Builder pattern with parameters
let result = session.locy_with("
    QUERY reachable WHERE a.name = $start RETURN b.name
")
    .param("start", "Alice")
    .timeout(Duration::from_secs(10))
    .run()
    .await?;
```

### Python

```python
session = db.session()

result = session.locy("""
    CREATE RULE reachable AS
        MATCH (a:Node)-[:EDGE]->(b:Node)
        YIELD KEY a, KEY b
    CREATE RULE reachable AS
        MATCH (a:Node)-[:EDGE]->(mid:Node)
        WHERE mid IS reachable TO b
        YIELD KEY a, KEY b
""")

for rule_name, facts in result.derived.items():
    print(f"{rule_name}: {len(facts)} facts")

# Builder pattern
result = session.locy_with("""
    QUERY reachable WHERE a.name = $start RETURN b.name
""").param("start", "Alice").timeout(10.0).run()
```

---

# Part II: Language Reference

# 3. Program Structure

## 3.1 Program Anatomy

A Locy program has three sections, all optional:

```
MODULE namespace.path              -- Optional: declare module namespace
USE other.module { rule1, rule2 }  -- Optional: import rules from modules
USE another.module                 -- Optional: glob import (all rules)

-- Statements: rules and commands (any order, any count)
CREATE RULE ... AS ...
CREATE RULE ... AS ...
QUERY rule_name WHERE ... RETURN ...
DERIVE rule_name
ASSUME { ... } THEN { ... }
MATCH (n) RETURN n                 -- Plain Cypher is valid too
```

Rules are compiled first (grouped, stratified, typechecked). Commands execute second, in order.

## 3.2 Module System

### MODULE Declaration

```
MODULE acme.compliance
```

Declares the namespace for all rules in this program. Optional — at most one per program. Must appear before USE declarations.

### USE Declarations

```
USE acme.common                       -- Glob import: all exported rules
USE acme.common { control, reachable } -- Selective import: named rules only
```

Imported rules are available for IS references in the current program's rules. Qualified names (e.g., `acme.common.control`) are resolved during compilation.

### Qualified Names

Rule names can be simple identifiers or dot-separated qualified paths:

```
reachable                    -- Simple name
acme.compliance.control      -- Qualified name
a.b.c.my_rule                -- Deep nesting
```

## 3.3 Cypher Passthrough

Any valid Cypher statement can appear in a Locy program as a statement:

```
CREATE RULE r AS ...

MATCH (n:Person) RETURN n.name   -- This is a plain Cypher query

QUERY r RETURN *
```

Cypher statements are executed as commands after strata converge, in program order with the other commands. They return `CommandResult::Cypher(Vec<FactRow>)`. A Cypher write (`CREATE`, `MERGE`, `SET`, `DELETE`, ...) is a command like `DERIVE`: every later command reads the graph it left (§13.1). At the transaction level it lands in the transaction; at the session level it is returned in the `DerivedFactSet` (§10.5).

## 3.4 Union Queries

Multiple Locy query blocks can be combined with UNION:

```
CREATE RULE r1 AS ... YIELD KEY a
UNION ALL
CREATE RULE r2 AS ... YIELD KEY b
```

`UNION` removes duplicates; `UNION ALL` keeps them.

---

# 4. Rule Definition (CREATE RULE)

## 4.1 Full Syntax

```
CREATE RULE name [PRIORITY n] AS
    MATCH pattern
    [WHERE conditions]              -- pre-aggregation filter
    [ALONG accumulations]
    [FOLD aggregations]
    [WHERE aggregate_conditions]    -- post-FOLD filter (HAVING semantics)
    [BEST BY selections]
    (YIELD items | DERIVE patterns)
```

Every clause is optional except MATCH and the terminal (YIELD or DERIVE). The second `WHERE` (after `FOLD`) filters aggregated groups — e.g., `WHERE count >= 3`.

## 4.2 Rule Names

```
CREATE RULE reachable AS ...           -- Simple name
CREATE RULE acme.risk_score AS ...     -- Qualified name
CREATE RULE `my-rule` AS ...           -- Backtick-quoted (reserved words, special chars)
```

Identifiers: `[a-zA-Z_][a-zA-Z0-9_]*`. Locy reserved keywords (RULE, ALONG, PREV, FOLD, BEST, DERIVE, ASSUME, ABDUCE, QUERY) must be backtick-quoted if used as identifiers.

## 4.3 Multi-Clause Rules (Union Semantics)

Multiple `CREATE RULE` statements with the same name define different **clauses** of one rule:

```
-- Clause 1: base case (direct edges)
CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

-- Clause 2: recursive case (transitive)
CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

Results are the **union** of all clause evaluations, so the clauses must agree on what the rule is:

- **The same YIELD columns.** Clauses are matched by column **name**, so every clause yields the
  same names, each with the same KEY flag and PROB annotation; the order may differ. A clause
  that names a column differently is `YieldSchemaMismatch`: alias it with `AS`
  (`YIELD KEY a, KEY c AS b`).
- **One FOLD tail.** FOLD, the post-FOLD WHERE, REQUIRE and BEST BY apply to the union of the
  clauses, so every clause that folds states the same ones: the same FOLD names and aggregates
  (each clause folds its own argument expression), the same post-FOLD WHERE, REQUIRE and BEST BY.
  A clause without FOLD seeds the fold and states none of them. In a rule without FOLD, BEST BY
  ranks the union, so every clause states the same BEST BY or none does. Violations are
  `ClauseMismatch`.

Before this check, a clause yielding `KEY a, KEY c` beside one yielding `KEY a, KEY b` filled
`b` from its own body variable `b`, and a REQUIRE or post-FOLD WHERE on any clause but the first
that folds was ignored.

## 4.4 MATCH Clause

Full OpenCypher pattern matching is available:

```
MATCH (a:Person)-[r:KNOWS]->(b:Person)
MATCH (a:Person {name: 'Alice'})-[:WORKS_AT]->(c:Company)
MATCH (a)-[:EDGE*1..5]->(b)           -- Variable-length paths
MATCH (a:Label1:Label2 {prop: $value})  -- Multi-label, parameters
```

Every variable bound by MATCH is available in WHERE, ALONG, FOLD, YIELD, and DERIVE.

## 4.5 WHERE Clause (Rule Conditions)

The WHERE clause contains comma-separated conditions (comma = AND). Three types of conditions can be mixed:

```
WHERE a IS reachable,                   -- IS reference (positive)
      b IS NOT blocked,                 -- IS NOT reference (negation)
      a.score > 0.5,                    -- Cypher expression
      x IN [1, 2, 3]                    -- Cypher expression
```

Full Cypher expression support: comparisons, arithmetic, function calls, `$param` references, `IS NULL`, `CONTAINS`, `STARTS WITH`, `ENDS WITH`, regex (`=~`), quantifiers (`ALL`, `ANY`, `SINGLE`, `NONE`), `CASE`, `EXISTS`, `REDUCE`, list comprehensions, etc.

---

# 5. IS References (Rule Composition)

IS references are how rules compose — one rule references another rule's derived relation.

## 5.1 Positive IS References

### Binding Order

Every form below binds variables to the referenced rule's columns in one order, its **binding
sequence**: the rule's KEY columns in YIELD order, then its other columns in YIELD order. Subjects
take columns from the front of the sequence, and a `TO` target takes the next one. For a rule whose
KEY columns are yielded first, the binding sequence is simply YIELD order. The same order is used
by `IS`, `IS NOT`, EXPLAIN and every evaluation path (`uni_locy::is_binding`).

**Binding is order-independent.** Each variable of a clause body has exactly one binder — the
MATCH pattern, a position of a positive IS reference, or a generator output — and every other
occurrence is a test (an equality against the binder), whatever the order of the WHERE conditions.
`WHERE o IS seed AND (o, e, pct) IS stake` and the reverse are the same clause. The compiler decides
this once per clause in its **binding plan** (`uni_locy::binding_plan`), which the compiler's
checks, the planner and EXPLAIN all read; before it, each decided on its own and conjunct order
changed answers (issue #300).

Each position has a **kind** — node, relationship or scalar — inferred from the referenced rule's
YIELD expression, not from whether the column is a KEY. A scalar KEY (`YIELD KEY n, KEY t.code AS
code`) binds a value: `n IS tag TO c` binds `c` to the code string. A variable of one kind on a
column of another is a compile error (`IsRefKindMismatch`), for positive and negated references
alike.

### Unary Form

```
WHERE x IS flagged
```

`x` is bound to the first KEY column of the `flagged` rule. Succeeds if `x` appears in the derived relation.

### Binary Form (TO)

```
WHERE x IS reachable TO y
```

`x` binds the first column of `reachable`'s binding sequence and `y` the second: the second KEY
column, or the first value column when `reachable` has one KEY. Succeeds if the pair `(x, y)`
exists in the derived relation.

### Tuple Form

```
WHERE (x, y, cost) IS weighted_path
```

All variables bind `weighted_path`'s binding sequence positionally, so with `YIELD KEY x, KEY y,
cost` the third variable reads the `cost` value of each matching fact. The number of bindings must
not exceed the rule's column count (compiler error: `IsArityMismatch`). `(x, y) IS weighted_path TO
cost` binds the same columns.

### Reading a Value Column by Name

A positive IS reference also makes each of the referenced rule's value columns that none of its
positions binds available under its own name. KEY columns are never exposed by name; bind them.

```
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

When two references in one clause expose the same name, exposing it is legal but *reading* it by
its bare name — in WHERE, a generator argument, ALONG, FOLD, YIELD or BEST BY — is a compile error,
`AmbiguousRuleColumn`. Bind each value positionally instead: `(a, s1) IS r1, (a, s2) IS r2`. (This
replaces an earlier "first reference wins" rule, under which swapping two conjuncts changed the
answer.)

### Semantics

A positive IS reference is a **semi-join**: for each row from the MATCH clause, check if the
subject(s) exist in the target rule's derived relation. If found, the row passes through, once per
matching fact; if not, it's filtered out. `prev.<column>` inside ALONG reads a column of the
referenced fact in a recursive clause (§6).

When both the target rule and the calling rule have a PROB column, the reference is also a
**probabilistic condition**: the row holds only when the referenced fact does, so the fact's
probability is multiplied into the row's PROB value — the mirror of `IS NOT`'s `1 − p` (§5.2), so
`P(r) + P(¬r) = 1`. A clause that already reads that probability is not charged twice; see §12.3.

## 5.2 IS NOT References (Negation)

Two syntax forms, same semantics:

```
WHERE x IS NOT blocked            -- Postfix form
WHERE NOT x IS blocked            -- Prefix form
WHERE x IS NOT rule TO y          -- Binary with negation
WHERE (x, y) IS NOT rule          -- Tuple with negation
```

Variables bind the same binding sequence as a positive reference (§5.1). A fact is identified by its
KEY, and negation asks whether a fact exists, so `IS NOT` cannot compare a value: a variable that is
already bound and lands on a value column is a compile error (`IsNotBindsValueColumn`); test the
value in WHERE after a positive reference instead. An unbound variable on a value column is
existentially quantified and ignored, so `b IS NOT stake TO agg` means `b IS NOT stake`.

Negations run after every positive condition, wherever they are written, so `NOT b IS blocked` may
precede the reference that binds `b`. **Safety:** every variable on a KEY position of a negated
reference must be bound somewhere in the body by MATCH, a positive IS reference or a generator
(`IsNotKeyUnbound`; for a node KEY, `IsNotSubjectNotANode`, whose message starts `IS NOT subject
'x'`). A YIELD alias of a bound node (`YIELD KEY a AS subj`) counts as that node.

### Boolean Semantics (Default)

When the target rule has **no PROB column**, `IS NOT` is a **Boolean anti-join**: keep rows where the subject does NOT appear in the target rule's derived relation.

### Probabilistic Complement Semantics

When the target rule has a **PROB column**, `IS NOT` computes the **probabilistic complement**:
- If the subject **matches** a row in the target rule: contribute `1 − p` (where `p` is the PROB column value)
- If the subject **does not match** any row: contribute `1.0` (full complement)

The complement value is multiplied into the calling rule's PROB column if it has one.

### Stratification Requirement

The negated rule must be in a **completed lower stratum** — no recursive negation is allowed. The compiler detects violations as `CyclicNegation`.

```mermaid
graph TB
    subgraph "IS Reference Semantics"
        direction TB
        A["Positive IS<br/>(Semi-Join)"] --> A1["Keep rows where<br/>subject EXISTS in target"]
        B["IS NOT Boolean<br/>(Anti-Join)"] --> B1["Keep rows where<br/>subject NOT IN target"]
        C["IS NOT Probabilistic<br/>(Complement)"] --> C1["Matched: yield 1 − p<br/>Unmatched: yield 1.0"]
    end
```

---

# 6. YIELD Clause (Output Schema)

YIELD defines what a rule produces — its output columns.

## 6.1 Basic YIELD

```
YIELD a, b.name AS neighbor, cost + 1 AS adjusted
```

Each item is a Cypher expression with an optional alias. Without an alias, the column name is inferred from the expression (variable name or first property access).

## 6.2 KEY Columns

```
YIELD KEY a, KEY b, cost
```

KEY marks a column as a **grouping key**:
- KEY columns define the **identity** of a derived fact.
- In recursive evaluation, KEY columns determine when new facts stop being generated (fixpoint).
- KEY columns are used as join keys for IS references from other rules.
- In FOLD aggregation, KEY columns are the implicit GROUP BY.

**Deduplication is on the whole row, not on KEY alone.** Two derived rows are
the same fact only when *every* column matches, so a rule may legitimately
produce several rows per KEY group — which is what ALONG and BEST BY rely on.
A rule with **ALONG** is the exception: its facts are one row per derivation
path, so two paths that reach the same KEY with equal values give two rows,
identical on every visible column (issue #159; merging them halved downstream
`SUM`s). On a DAG with many equal paths this grows with the number of paths —
exponential in the depth of a diamond lattice. Add `BEST BY` when you want one
row per KEY.
Declaring no KEY columns does not disable deduplication; it only removes the
grouping, and is usually an anti-pattern in recursive rules (see
[Section 19](#19-best-practices--anti-patterns)).

**A FOLD aggregates the bag of rows its clause emits, not the set of distinct
row values.** N derivations reaching the same KEY with numerically equal values
contribute N times, not once — consistent with `MCOUNT` being defined as
`acc + 1` per contributing row. Inside a recursive stratum the engine keeps such
derivations distinct by their bindings (issue #159). Deduplication still
suppresses *re-derivations* of the same fact by the same bindings, which is what
makes the fixpoint terminate.

**What a self-reference contributes is the target's folded value, not the rows
behind it.** Within a recursive stratum, `WHERE c IS r` where `r` carries FOLD
binds one row per KEY of `r`, carrying that KEY's aggregate as of the previous
iteration. A bill-of-materials rollup therefore composes one level at a time:
a parent folds its children's values, and each child has already folded its own.
See [Section 8.2](#82-monotonic-aggregates-safe-in-recursion). A clause carrying
ALONG is the exception — it reads the pre-fold rows, because `prev.x`
accumulates along a single path and a per-KEY aggregate is not defined per path.

The distinction is invisible for an associative aggregate over a bare inherited
column (`MPROD(b)`, `MSUM(cost)`), where folding a child's rows and folding its
folded value agree. It is visible for `MCOUNT` — which counts a node's children,
not its leaves — and for any fold whose argument is a computed expression.

## 6.3 PROB Annotation

```
YIELD KEY a, risk PROB                 -- Infer alias from expression
YIELD KEY a, risk AS risk_score PROB   -- Explicit alias
YIELD KEY a, risk AS PROB              -- Alias inferred from expression
```

PROB marks a column as carrying a **probability value** in [0, 1]:
- At most **one PROB column per rule** (compiler error: `MultipleProbColumns`).
- MNOR/MPROD fold outputs are **implicitly PROB** — the compiler auto-annotates them.
- PROB changes IS NOT semantics from Boolean anti-join to probabilistic complement.

## 6.4 Schema Consistency

All clauses of a multi-clause rule must produce the same YIELD schema, matched by column name:
- Same number of columns, with the same names (alias with `AS` where a clause's expression
  would name a column differently)
- The same KEY flag for each name
- The same PROB annotation for each name

The order of the columns may differ between clauses. Violations produce `YieldSchemaMismatch`.
See [Section 4.3](#43-multi-clause-rules-union-semantics) for the FOLD tail the clauses share.

---

# 7. ALONG (Path-Carried Values)

ALONG declares variables that accumulate values along recursive traversal paths.

## 7.1 Syntax

```
ALONG cost = expr
ALONG cost = expr, hops = expr          -- Multiple accumulators
```

Expressions can use full Cypher arithmetic (`+`, `-`, `*`, `/`, `%`, `^`), logical operators (`AND`, `OR`, `XOR`, `NOT`), comparisons, property access, literals, and the special `prev.field` reference.

## 7.2 prev.field References

```
ALONG cost = prev.cost + e.weight
```

`prev.field` accesses the value of `field` from the **previous recursive hop**. It references columns from the IS-referenced rule's yield schema or ALONG bindings.

### Rules

- `prev` is **only valid in recursive clauses** (clauses with a self-IS-reference). Using `prev` in a base case clause produces compiler error `PrevInBaseCase`.
- `prev.field` must reference an existing column in the target rule's yield schema. Invalid field names produce `PrevFieldNotInSchema`.

## 7.3 Base Case vs Recursive Case

The common pattern is two clauses — one without `prev` (base) and one with `prev` (recursive):

```
-- Base case: initial value (no prev)
CREATE RULE path_cost AS
    MATCH (a:Node)-[e:EDGE]->(b:Node)
    ALONG cost = e.weight
    YIELD KEY a, KEY b, cost

-- Recursive case: accumulate (with prev)
CREATE RULE path_cost AS
    MATCH (a:Node)-[e:EDGE]->(mid:Node)
    WHERE mid IS path_cost TO b
    ALONG cost = prev.cost + e.weight
    YIELD KEY a, KEY b, cost
```

## 7.4 Multiple Accumulators

```
ALONG distance = prev.distance + e.length,
      hops = prev.hops + 1,
      max_weight = prev.max_weight  -- Pass through unchanged
```

Each accumulator is independently computed per hop.

---

# 8. FOLD (Aggregation)

FOLD aggregates values across rows sharing the same KEY group.

## 8.1 Standard Aggregates (Non-Recursive Only)

These aggregates are **not monotonic** and cannot be used in recursive strata. The compiler rejects them with `NonMonotonicInRecursion`.

| Aggregate | Description | Output Type |
|-----------|-------------|-------------|
| `SUM(expr)` | Sum of values; 0 when there are none, as in Cypher | As Cypher's `sum`: an exact integer over integers, continuing as a float only past the 64-bit range; Float64 over floats |
| `COUNT(expr)` | Count of non-null values | Int64 |
| `COUNT(*)` | Count of all rows | Int64 |
| `AVG(expr)` | Arithmetic mean | Float64 |
| `MIN(expr)` | Minimum value | Same as input (an integer stays an integer) |
| `MAX(expr)` | Maximum value | Same as input |
| `COLLECT(expr)` | Collect into a list | List of the input's type |

```
CREATE RULE spending AS
    MATCH (p:Person)-[r:PAID]->(i:Invoice)
    FOLD total = SUM(r.amount), count = COUNT(*)
    YIELD KEY p, total, count
```

`AGG(DISTINCT expr)` folds each distinct value of `expr` once per KEY group, as Cypher's
`count(DISTINCT x)` does: `FOLD k = COUNT(DISTINCT y)` counts a group's distinct `y`, however
many rows reach each one. A recursive rule cannot use it (`DistinctFoldInRecursion`): its FOLD
folds each iteration's new rows and never sees a group's whole set of values. Fold the distinct
values in a non-recursive rule that reads the recursive one.

## 8.2 Monotonic Aggregates (Safe in Recursion)

These aggregates are **monotonic** — their value can only move in one direction as new facts arrive — which is what makes them sound inside a recursive stratum.

**Monotone does not imply convergent.** `MSUM`, `MCOUNT`, `COUNT` and `COLLECT` are monotone but *unbounded* — they have no top element — so a recursive fold over cyclic data can run to `max_iterations` instead of reaching a fixed point. The iteration cap is the backstop, not a proof of termination; over-budget evaluation surfaces as `LocyIncomplete`.

**The six `M*` names are not the whole set.** Monotonicity is decided by the aggregate registry: the compiler reads the aggregate's `monotone_join` semilattice flag and only falls back to these names when the registry has no entry. `MIN`, `MAX`, `COUNT`, `COUNT(*)` and `COLLECT` are therefore legal in recursion too, and a plugin-registered aggregate declaring `monotone_join: true` participates on the same terms. `SUM` and `AVG` are non-monotone and rejected with `NonMonotonicInRecursion`.

| Aggregate | Formula | Direction | Identity | Domain |
|-----------|---------|-----------|----------|--------|
| `MSUM(expr)` | `acc + val` (exact over integers, as `SUM`) | Non-decreasing | 0 | Non-negative for convergence |
| `MMAX(expr)` | `max(acc, val)` | Non-decreasing | -infinity | None |
| `MMIN(expr)` | `min(acc, val)` | Non-increasing | +infinity | None |
| `MCOUNT(expr)` | `acc + 1` | Non-decreasing | 0 | None |
| `MNOR(expr)` | `1 − (1 − acc)(1 − val)` | Non-decreasing | 0.0 | [0, 1] (probability) |
| `MPROD(expr)` | `acc × val` | Non-increasing | 1.0 | [0, 1] (probability) |

```
-- Monotonic sum (e.g., accumulating ownership stakes)
FOLD ownership = MSUM(stake.fraction)

-- Noisy-OR (e.g., combining independent risk signals)
FOLD risk = MNOR(signal.probability)

-- Product (e.g., joint reliability of all components)
FOLD reliability = MPROD(part.reliability)
```

### MNOR (Noisy-OR)

Formula: `P = 1 − ∏(1 − pᵢ)`

Semantics: "The probability that at least one cause produces the effect." Each input `pᵢ` is the independent probability of one cause. Inputs are clamped to [0, 1] unless `strict_probability_domain = true`.

### MPROD (Product)

Formula: `P = ∏ pᵢ`

Semantics: "The probability that all conditions hold simultaneously." Uses **log-space computation** when the accumulated product drops below `probability_epsilon` (default `1e-15`) to prevent floating-point underflow.

### Convergence

Fixpoint converges when:
1. No new KEY tuples are produced, **AND**
2. All monotonic accumulators are stable (change < `f64::EPSILON` since last iteration)

For a rule whose folded value is read by a self-reference, delta-emptiness is
not sufficient on its own: the consuming clause re-derives from a full snapshot
every iteration, and a value can move *in place* without any row being new.
There convergence is "no KEY added and no value moved", compared over whole rows
after the 12-decimal rounding the merge applies.

### Compiler Warnings

- **MsumNonNegativity**: MSUM argument is not a literal — may be negative, violating monotonicity.
- **ProbabilityDomainViolation**: MNOR/MPROD argument is not a literal — may be outside [0, 1].

## 8.3 Post-FOLD WHERE (HAVING)

A `WHERE` clause after `FOLD` filters aggregated groups — equivalent to SQL's `HAVING`. Only rows where the condition holds are kept.

```
CREATE RULE frequent_payer AS
    MATCH (p:Person)-[r:PAID]->(i:Invoice)
    FOLD n = COUNT(*), total = SUM(r.amount)
    WHERE n >= 3 AND total >= 100
    YIELD KEY p, n, total
```

**Available columns:** Post-FOLD `WHERE` can reference FOLD output columns (`n`, `total`) and KEY columns (`p`). It cannot reference pre-aggregation columns consumed by FOLD.

**Evaluation:** The filter runs after FOLD computation and before BEST BY, inside `apply_post_fixpoint_chain`. Expressions are compiled via `cypher_expr_to_df` → DataFusion `TypeCoercion` → `create_physical_expr`, then evaluated on the FOLD output batches.

**Type coercion:** DataFusion automatically coerces types in comparisons (e.g., `Float64 >= Int64`).

**Restriction:** Post-FOLD `WHERE` requires a FOLD clause. Using it without FOLD produces a compile error (`HavingWithoutFold`).

## 8.4 FOLD + BEST BY Restriction

BEST BY cannot be combined with monotonic FOLD in the same clause. They are semantically contradictory: BEST BY selects one witness row, while monotonic FOLD aggregates across all rows. The compiler rejects this with `BestByWithMonotonicFold`.

---

# 9. BEST BY (Witness Selection)

BEST BY retains the single best derivation per KEY group, preserving the full witness row.

## 9.1 Syntax

```
BEST BY cost ASC                           -- Minimum cost
BEST BY reliability DESC                   -- Maximum reliability
BEST BY cost ASC, priority DESC            -- Multiple criteria
```

Default direction is `ASC` (ascending = minimum). Multiple criteria apply as tie-breakers in order.

## 9.2 Deterministic Tie-Breaking

When `deterministic_best_by = true` (default), ties are broken by a secondary sort on all remaining columns, ensuring reproducible results. When `false`, ties are broken non-deterministically (faster).

## 9.3 Complete Example: Shortest Path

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

BEST BY enables **early pruning** during semi-naive evaluation — suboptimal paths are discarded before the next iteration, dramatically reducing the search space.

---

# 10. DERIVE (Graph Materialization)

DERIVE creates new graph structure (nodes and edges) as rule output — an alternative to YIELD.

## 10.1 Edge Derivation

```
-- Forward edge
DERIVE (a)-[:INFERRED_FRIEND]->(b)

-- Backward edge
DERIVE (b)<-[:DERIVED_FROM]-(a)

-- With properties
DERIVE (a)-[:RISK_LINK {score: risk, detected_at: datetime()}]->(b)

-- Multiple patterns
DERIVE (a)-[:A]->(b), (b)-[:B]->(c)
```

A property map is evaluated for each matched row and may read any variable of the rule body, its ALONG values and `$params`.

**Clauses.** Each clause of a rule derives through its own head, so a rule of two DERIVE clauses writes what two rules of one clause each write. A YIELD clause of the same rule writes nothing.

**Endpoints.** An endpoint without `NEW` names a node the body binds. Labels and properties written on it are ignored: `(a:Seen {at: 1})-[:X]->(b)` sets nothing on `a`. Set them with a Cypher command. An endpoint the body does not bind, or binds to something other than a node, is refused.

**No groups, no ranking.** A DERIVE head declares no KEY, so the DERIVE command refuses a rule whose DERIVE clause has FOLD, REQUIRE, a post-FOLD WHERE or BEST BY, or whose clauses have different PRIORITY values. It writes nothing then. State them in a YIELD rule and derive from it:

```
CREATE RULE big AS
    MATCH (a:Account)-[t:TRANSFER]->(b:Account)
    FOLD total = SUM(t.amount)
    REQUIRE total > 1000
    YIELD KEY a, KEY b, total

CREATE RULE link AS
    MATCH (a:Account) WHERE a IS big TO b
    DERIVE (a)-[:LARGE_FLOW]->(b)

DERIVE link
```

## 10.2 NEW Node Creation (Skolem Nodes)

```
DERIVE (NEW category:Category {name: a.type})<-[:BELONGS_TO]-(a)
```

`NEW` marks a node as newly created. One node is created per matched row and per pattern: a variable marked `NEW` in two patterns of one head makes two nodes, with the same `_skolem_id`, and a pattern that names it without `NEW` is refused, since a `NEW` node is known only in the pattern that creates it.

### Wardedness Constraint

Every NEW node's **companion** (the node at the other end of the derived edge) must be bound by the MATCH clause — not solely by IS references. This prevents unbounded node proliferation from derived relations. Violations produce `WardednessViolation`.

## 10.3 DERIVE MERGE (Entity Resolution)

```
DERIVE MERGE a, b
```

Declares that `a` and `b` represent the same entity. Used for deduplication and entity resolution.

## 10.4 DERIVE Command (Top-Level)

```
DERIVE rule_name
DERIVE rule_name WHERE expr
```

A top-level command that triggers bottom-up evaluation of the named rule and applies the resulting mutations to the graph. Returns `CommandResult::Derive { affected: usize }`.

## 10.5 DerivedFactSet and tx.apply()

When Locy runs at **session level**, nothing is written to the database. The program's writes — DERIVE mutations and Cypher write commands, in program order — land in an ephemeral overlay that later commands of the same program read (§13.1) and that is discarded on return. They are collected into one `DerivedFactSet` rather than applied:

```rust
// Session level: collect derived facts
let result = session.locy("DERIVE infer_edges").await?;
let derived = result.derived_fact_set.unwrap();

// Apply in a transaction
let tx = session.tx().await?;
tx.apply(derived).await?;
tx.commit().await?;
```

Applying it replays every write of the program in one transaction, so a session-level program's writes take effect together or not at all.

One program shape cannot be replayed: a DERIVE that connects a node an earlier command of the same session-level program created (a `DERIVE (NEW ...)`, a Cypher `CREATE`). The replay finds a DERIVE's endpoints by node id, and the created node gets a new id when the replay creates it again, so such a DERIVE fails with an evaluation error naming the node instead of losing its edge. Run the program with `tx.locy()` instead.

When Locy runs at **transaction level**, DERIVE mutations and Cypher writes are applied immediately to the transaction's private L0 buffer, and commit or roll back with the transaction:

```rust
let tx = session.tx().await?;
tx.locy("DERIVE infer_edges").await?;  // Auto-applies to tx
tx.commit().await?;
```

### Version Staleness

`DerivedFactSet.evaluated_at_version` records the database version when DERIVE was evaluated. When applying via `tx.apply()`, the version gap is checked — if the database has changed significantly, a warning is emitted.

---

# 11. PRIORITY (Default/Exception Reasoning)

PRIORITY enables defeasible reasoning: higher-priority rules override lower-priority rules for the same KEY group.

## 11.1 Syntax

```
CREATE RULE access PRIORITY 0 AS        -- Default: deny
    MATCH (u:User)-[:MEMBER_OF]->(g:Group)
    WHERE g.name = 'restricted'
    YIELD KEY u, 'deny' AS decision

CREATE RULE access PRIORITY 100 AS      -- Exception: admin override
    MATCH (u:User)-[:HAS_ROLE]->(r:Role)
    WHERE r.name = 'admin'
    YIELD KEY u, 'allow' AS decision
```

Higher number = higher priority. Default priority (when omitted) is 0.

## 11.2 Semantics

Priority filtering is applied **post-fixpoint**: after all strata converge, per-KEY group, only the derivation(s) from the highest-priority clause survive. Equal-priority clauses contribute all their derivations (union).

## 11.3 Rules

- All clauses of a multi-clause rule must either **all have PRIORITY** or **none have PRIORITY**. Mixing produces `MixedPriority`.
- PRIORITY values are integers (positive or negative).

---

# 12. Probabilistic Reasoning

Locy supports probabilistic inference for uncertainty-aware graph reasoning, with three core operations.

## 12.1 MNOR (Noisy-OR)

**Formula:** `P = 1 − ∏(1 − pᵢ)`

**Use case:** "What is the probability that at least one cause produces the effect?"

```
CREATE RULE delivery_risk AS
    MATCH (warehouse:WH)-[route:ROUTE]->(customer:Customer)
    FOLD any_arrives = MNOR(route.reliability)
    YIELD KEY customer, any_arrives PROB
```

With four routes having reliabilities 0.72, 0.54, 0.56, 0.42:
`P = 1 − (1−0.72)(1−0.54)(1−0.56)(1−0.42) = 1 − 0.28 × 0.46 × 0.44 × 0.58 ≈ 0.967`

## 12.2 MPROD (Product)

**Formula:** `P = ∏ pᵢ`

**Use case:** "What is the probability that all components work?"

```
CREATE RULE system_reliability AS
    MATCH (sys:System)-[:REQUIRES]->(comp:Component)
    FOLD all_work = MPROD(comp.reliability)
    YIELD KEY sys, all_work PROB
```

MPROD uses **log-space computation** when the product drops below `probability_epsilon` (default `1e-15`) to prevent floating-point underflow.

## 12.3 PROB and IS NOT Complement

When a rule has a PROB column and another rule uses `IS NOT` against it:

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

- If `a` has a risk of 0.8 in `risky`, then `safe` yields `confidence = 1 − 0.8 = 0.2`.
- If `a` is not in `risky` at all, then `safe` yields `confidence = 1.0`.
- If the negation key matches several facts (a KEY column of `risky` that no literal binds is
  existential), `p` is their noisy-OR.

That `1 − p` is the default-mode value: it treats the negated fact as independent of the rest of
the row. In exact mode (§12.5) the row instead conjoins the negation of the negated facts'
formulas, which differs when they share an event with the rest of the row.

A positive `IS` reference to a PROB rule multiplies the referenced fact's probability `p` into the
calling rule's PROB column, as `IS NOT` multiplies `1 − p`; several references in one clause each
contribute their term. **Count-once rule:** a clause's PROB expression (the FOLD input, or the
PROB YIELD item) that already reads `p` is not charged a second time:

| The PROB expression reads `p` | Multiplied in | Exact mode |
|---|---|---|
| not at all: `FOLD prob = MNOR(e.p)` | yes: `e.p · p` | row event `e.p` ∧ the referenced fact |
| as exactly one product factor: `MNOR(p)`, `MNOR(e.p * p)` | no (already counted) | the same decomposition |
| any other way: `MNOR(1.0 - p)`, `MNOR(p * p)`, `max(p, e.p)` | no (never counted twice) | the row is one independent event; `ProbabilityReadNotFactor` warning |

```
CREATE RULE reach AS
    MATCH (a)-[e:LINK]->(b)
    FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob
CREATE RULE reach AS
    MATCH (a)-[e:LINK]->(mid) WHERE mid IS reach TO b
    FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob
```

Over `s -0.7-> t`, `s -0.3-> m -0.5-> t`, the recursive row is `0.3 · reach(m, t) = 0.15` and
`reach(s, t) = 1 − (1 − 0.7)(1 − 0.15) = 0.745`: the probability that `t` is reachable when each
edge is present independently with its `p`. A PROB column computed after the fold
(`YIELD 1 - total AS x PROB`) has no per-row value, and its positive references stay Boolean.

## 12.4 Shared Proof Detection

MNOR and MPROD combine a group's rows as independent events. That holds unless two proofs of a fact rest on the same event: the same edge (or, generally, the same expression over the same nodes and relationships), or the same referenced fact, or the fact itself through a cycle. The same goes for one row whose positive part and an `IS NOT` rest on one event: `reach(a, b) AND NOT link(m, b)` both read the edge `m → b` when it lies on a path from `a`. Nodes in common are not evidence in common: the two proofs of `reach(s, t)` in §12.3 share the node `s` but no edge, so independence is exact there.

Uni records each MNOR/MPROD rule's derivation rows as lineage and emits a `SharedProbabilisticDependency` warning for a rule when some fact's formula reads one event twice. When no rule warns, every default-mode value is already the possible-worlds probability.

## 12.5 Exact Probability (BDD-Based)

When `exact_probability = true`, each fact whose formula reads an event twice is recomputed by **BDD-based weighted model counting** under possible-worlds semantics:

1. Each derivation row is `(its own event) AND (the formula of every fact it references positively) AND NOT (the formula of any fact its IS NOT references matched)`. The row's own event has the row's PROB value divided by the referenced probabilities and complements it carries; rows over the same expression and the same nodes and relationships share one event, and a referenced or negated fact of a rule without lineage (a non-fold PROB rule) is one event
2. A fact is the OR (MNOR) or the AND (MPROD) of its rows, as a least fixpoint, so a derivation through itself adds nothing. A negated fact sits in a lower stratum, so it is complete before any formula negates it
3. Build a BDD over the events (one variable each) and evaluate its probability via Shannon expansion

On the graph `A -0.5-> B -0.4-> C -0.6-> D`, `A -0.3-> C`, both proofs of `reach(A, D)` need `C → D`: exact mode gives `0.6 · (1 − 0.7 · 0.8) = 0.264`, independence `1 − (1 − 0.12)(1 − 0.18) = 0.2784`.

With negation, on `s -0.7-> t`, `s -0.3-> m -0.5-> t`:

```
CREATE RULE link AS
    MATCH (a)-[e:LINK]->(b)
    FOLD p = MNOR(e.p) YIELD KEY a, KEY b, p
CREATE RULE odd AS
    MATCH (a), (m) WHERE a IS reach TO b, m IS NOT link TO b
    FOLD prob = MNOR(1.0) YIELD KEY a, KEY m, KEY b, prob
```

`odd(s, m, t)` is `(X ∨ (Y ∧ Z)) ∧ ¬Z = X ∧ ¬Z` with `X = s→t`, `Y = s→m`, `Z = m→t`: exact mode gives
`0.7 · 0.5 = 0.35`. Default mode gives `reach(s, t) · (1 − link(m, t)) = 0.745 · 0.5 = 0.3725` and
raises `SharedProbabilisticDependency` for `odd`.

### Fallback

When a fact's formula needs more than `max_bdd_variables` (default 1000) events, the group falls back to independence mode and emits `BddLimitExceeded`. The affected rows are annotated with `approximate = true`.

### Cross-Group Correlation

When a referenced fact is consumed by **different KEY groups** of one rule, per-group BDD is exact internally but cross-group correlation remains approximate. This emits `CrossGroupCorrelationNotExact`.

## 12.6 Top-K Proofs

**`TopKProofs { k }` semiring.** Each fact of an MNOR/MPROD rule is evaluated over its proofs as in §12.5, with each MNOR fact restricted to its `k` most probable rows (by row PROB value; ties by row order). The facts a kept row references keep all their rows. With `k` at least a fact's row count the value is the possible-worlds probability, shared events counted once; with fewer, it is the probability of the kept proofs, a lower bound. A fact with at most `k` rows and no shared event keeps its default value, which is already exact. On the `A … D` graph of §12.5, `TopKProofs(8)` gives `reach(A, D) = 0.264`, and `TopKProofs(1)` keeps `A → C, reach(C, D)` (0.18 against 0.12): `0.3 · 0.6 = 0.18`. A referenced fact of a rule without a PROB column is certain and contributes no event. The shared-proof warning is not raised under `TopKProofs`, which corrects the facts it names.

**`top_k_proofs` (annotation retention).** `top_k_proofs` bounds the number of provenance annotations retained per derivation for EXPLAIN. When `top_k_proofs > 0`, only the k highest-probability annotations are kept (Scallop, Huang et al. 2021).

```mermaid
graph TD
    A["MNOR/MPROD fold<br/>in recursive rule?"] -->|No| B["Standard aggregate"]
    A -->|Yes| C{"Shared proofs<br/>detected?"}
    C -->|No| D["Independence<br/>assumption OK"]
    C -->|Yes| E{"exact_probability<br/>enabled?"}
    E -->|No| F["Independence result<br/>+ SharedProof warning"]
    E -->|Yes| G{"BDD variables<br/>< max_bdd_variables?"}
    G -->|Yes| H["Exact BDD<br/>probability"]
    G -->|No| I["Independence fallback<br/>+ BddLimitExceeded warning"]
```

---

# Part III: Commands

# 13. Commands

Commands execute in **Phase 2** (row-level dispatch) after all strata have converged in Phase 1, one after another in program order. The first command reads the converged derived relations; each later one reads the state the commands before it left (§13.1.1).

## 13.1 Two-Phase Execution

```mermaid
graph TB
    subgraph "Phase 1: Strata Evaluation (DataFusion)"
        LP["LocyProgramExec"] --> S0["Stratum 0: Base rules"]
        S0 --> S1["Stratum 1: Recursive fixpoint"]
        S1 --> S2["Stratum 2+: Dependent strata"]
        S2 --> DS["DerivedStore<br/>(converged facts)"]
    end

    subgraph "Phase 2: Command Dispatch (Row-Level)"
        DS --> CMD{"Command Type"}
        CMD --> QRY["QUERY → read derived store"]
        CMD --> DER["DERIVE → Graph mutations"]
        CMD --> ASM["ASSUME → Savepoint + mutate + evaluate + rollback"]
        CMD --> ABD["ABDUCE → Generate candidates + validate"]
        CMD --> EXP["EXPLAIN → Proof trace"]
    end
```

**Phase 1** runs entirely within DataFusion. Rules compile to `LogicalPlan` nodes, physical planning creates DataFusion operators (`FixpointExec`, `FoldExec`, etc.), and fixpoint iteration runs via semi-naive evaluation.

**Phase 2** operates on converged facts. Commands are not queries — they perform mutations (DERIVE), hypothetical reasoning (ASSUME/ABDUCE), or introspection (EXPLAIN/QUERY).

### 13.1.1 Commands run in sequence

A program's commands behave exactly like the same commands run one after another, each as its own `tx.locy` call, in one transaction. A command that writes — a `DERIVE` that derived something, or a Cypher write — changes the graph, and every later command reads the changed graph and the facts derived from it: a `QUERY`, a second `DERIVE`, `EXPLAIN RULE`, `ABDUCE`, an `ASSUME` (its hypothetical state starts from the written one), `VALIDATE`, and a Cypher read.

After a write, the facts are derived again when the next command that reads them runs, incrementally: a stratum the writes cannot affect keeps its facts, the rest are derived from scratch (the criterion is the one ASSUME uses, §13.4). Consecutive writes are folded into one re-derivation, and nothing is derived after the last write, so a program ending in `DERIVE` pays nothing extra. A program without a write command derives nothing again. `LocyStats::sequenced_strata_evaluated` / `sequenced_strata_reused` show the split. A program that records provenance (an `EXPLAIN RULE`, or shared-proof probability tracking) derives every stratum again after a write, recording provenance for the new state, so EXPLAIN explains the facts it reads.

`ASSUME` and `ABDUCE` write only to a hypothetical state they discard, so they change nothing a later command reads. The same machinery runs an ASSUME body's commands (§13.4).

`LocyResult::derived` holds the facts the program derived before its first command (hydrated in the state the program leaves), not the facts of a later state; read a later state with a `QUERY` after the write.

Before this, every command read the facts derived before the first command ran: a `QUERY` after a `DERIVE` in the same program answered without the derived edges, while a Cypher read after it saw them, and a Cypher write ahead of the program's first `DERIVE` failed with "Mutation context not set".

> **Expression limitation:** WHERE filters in commands use a lightweight row-level evaluator, not DataFusion. `$name` reads the program's parameter in all of them, never a column of the same name. Expression functions like `similar_to()` are limited to pure vector cosine — no auto-embed, FTS, or multi-source fusion. Rule WHERE clauses (Phase 1) have full DataFusion expression support.

## 13.2 QUERY (Goal-Directed Evaluation)

```
QUERY rule_name [WHERE expr] [RETURN items [ORDER BY ...] [SKIP n] [LIMIT n]]
```

Answered from the **derived store** — the same semi-naive fixpoint result that `.derived` exposes — then filtered by WHERE and shaped by RETURN. Because both read the same rows, `QUERY` and `.derived` agree by construction.

Every rule has a published relation, empty when it derived nothing, including a rule with a **generator**: the fixpoint runs generators as a row-explosion operator (`LocyGenerateExec`), so a generator rule's FOLD, BEST BY and post-FOLD WHERE apply and other rules can reference it. There is no second, goal-directed evaluator; a missing relation is an error.

### Goal-directed QUERY (magic sets, on by default)

Without the rewrite a `QUERY ... WHERE` filters the converged relation: `QUERY reach WHERE a.uid = 'c0_0'` derives the whole transitive closure first (76k facts for a 19-row answer in the A1 measurement). Under the default `LocyConfig::goal_directed = GoalDirected::Auto` (and under `On`) the compiled program is rewritten before planning (`uni_locy::magic`, the magic-sets transformation) so the fixpoint derives only what the goal can reach. Answers are unchanged.

- **What binds.** A top-level WHERE conjunct `c.p = v`, `v = c.p` or `c.p IN [...]` where `c` is a node KEY column of the queried rule and `v` a string, integer or boolean literal, or a `$param` holding one (or a list of them). Floats, OR, comparisons between columns and conjuncts on value (non-KEY) columns do not bind; they stay filters. The whole WHERE is still applied to the answer.
- **The rewrite.** Each adorned rule `r` (adornment = which KEY columns are bound) gets a copy `__locy_gd{g}_r_{bf}` whose clauses are guarded by `(bound vars) IS __locy_gdm{g}_r_{bf}`, a magic rule seeded by `MATCH (c:L) WHERE <conjuncts> YIELD KEY c`. A call inside a copy is adorned on the KEY positions bound by the head or by MATCH nodes connected to a bound head variable; it then contributes a magic propagation clause (the connected MATCH paths, the guard, the filters over them). Magic rules read only the graph and other magic rules, so the rewritten program stratifies whenever the original does.
- **Fallback to full evaluation** (never a partial answer): ALONG; FOLD, BEST BY, REQUIRE or post-FOLD WHERE in a *recursive* stratum; PROB columns, MNOR/MPROD, `IS NOT` of a PROB rule; PRIORITY; generators; neural models; DERIVE rules. `IS NOT` targets are always read in full (never adorned). FOLD / BEST BY in a non-recursive stratum are adorned: the guard is on KEY columns, so whole KEY groups are kept or dropped. Only top-level `QUERY` is rewritten: `EXPLAIN RULE`, `DERIVE`, `ABDUCE` and commands inside `ASSUME` use full evaluation.
- **Effect on `.derived`.** The copies and magic rules never appear in `.derived`. A rule that only rewritten goals needed is not evaluated with the program. Under `Auto` it is derived on the first read of `.derived` (Rust: `derived_rules().await` / `derived_rule(name).await`), against the snapshot the evaluation read, and cached, so `.derived` equals `Off`'s; programs with a write command or `EXPLAIN RULE`, and evaluations inside a transaction, are evaluated in full instead. In `On` mode such a rule is *absent* from `.derived` (never present with a partial relation); every other rule is evaluated and published as before. `GoalDirected::Shadow` evaluates every original rule too, so `.derived` is unchanged while QUERY reads the rewritten copies — a verification mode (the Locy TCK runs in it with `UNI_LOCY_TCK_GOAL_DIRECTED=shadow`). `profile()` shows the generated rules.
- **Default: `Auto`** (#307). `Off` evaluates every rule in full, as before `Auto` existed.
- **Not passed sideways:** bindings produced by one IS reference for another (the inner call of non-linear recursion reads its callee in full).

```
QUERY reachable WHERE a.name = 'Alice' RETURN b.name AS destination
QUERY risk_score WHERE account.id = 'ACC-001' RETURN score ORDER BY score DESC LIMIT 5
```

Returns `CommandResult::Query(Vec<FactRow>)`.

## 13.3 DERIVE Command

```
DERIVE rule_name [WHERE expr]
```

Triggers bottom-up materialization and applies graph mutations. See [Section 10.4](#104-derive-command-top-level) for details.

Returns `CommandResult::Derive { affected: usize }`.

## 13.4 ASSUME (Hypothetical Reasoning)

```
ASSUME {
    -- Cypher mutations (CREATE, MERGE, SET, DELETE, etc.)
    CREATE (x:Account {name: 'Suspicious'})-[:TRANSFER]->(existing:Account)
}
THEN {
    -- Locy body (rules, QUERY, Cypher, DERIVE, nested ASSUME)
    QUERY risk_propagation RETURN affected_nodes
}
```

**Execution:**
1. **Fork** the L0 buffer (save current state)
2. **Apply** mutations from the ASSUME block
3. **Re-evaluate** the strata the mutations can affect; every other stratum keeps the facts it had before the block
4. **Execute** body commands
5. **Rollback** — restore L0 to pre-ASSUME state

The database is never permanently modified. ASSUME blocks can be nested (stacked savepoints).

**Incremental re-evaluation.** A stratum is recomputed when one of its rules matches a label whose membership the mutations change (a created node's labels, an added or removed label, every label when a node is deleted), matches a relationship type that gains or loses a relationship, reads a property the mutations `SET` or `REMOVE`, references (`IS` / `IS NOT`) a recomputed rule, or uses a construct whose inputs cannot be read from the syntax (subqueries, `EXISTS`, generators, neural models, plugin or retrieval functions, `rand()`, `timestamp()`). Every other stratum is reused. Recomputed strata are evaluated from scratch. Answers are the same as evaluating the program on the mutated graph; `LocyStats::hypothetical_strata_evaluated` / `hypothetical_strata_reused` show the split. A hypothetical evaluation cut short by the timeout or iteration limit is an error unless `allow_partial` is set.

**Body commands run in sequence**, with the same machinery as a program's top-level commands (§13.1.1). The body behaves exactly like its commands run one after another in a transaction that is rolled back: a `DERIVE` or a Cypher write changes the hypothetical graph, and every later command in the body (`QUERY`, another `DERIVE`, Cypher, a nested ASSUME) reads the changed graph and the facts derived from it. After a command that writes, the parent's strata are re-derived incrementally against the write's footprint when a later body command reads facts (the same criterion as above; a `DERIVE`'s footprint is that of the edge or node writes it ran, and a `DERIVE` that derived nothing writes nothing), and the body's own rules are derived again on top. Before, the body's facts were derived once, before its first command, so a `QUERY` after a `DERIVE` in the same body answered from the graph without the derived edges while a Cypher read saw them.

The ASSUME's result holds one result per body command, in order, each the result the same command gives at the top level: `Query(rows)` for a `QUERY`, `Derive { affected }` for a `DERIVE`, `Cypher(rows)` for a Cypher command, and a nested ASSUME's own `Assume { .. }`. With them it carries `derived`: every rule's facts, the program's and the body's own, in the hypothetical state the body's first command reads (after the ASSUME's mutations, before any body command). That is the point a program's own `LocyResult::derived` is taken at, before its first command; the state after the last body command is not reported, because re-derivation is lazy and a body ending in a write never derives it. A body that only defines rules has no results; its facts are in `derived`. (Until 4.2 the result was the body commands' rows concatenated into one list, with a `DERIVE` contributing an `{affected: n}` row and a rules-only body returning every derived fact as rows.)

`CommandResult::rows()` and `LocyResult::rows()` search depth first: an ASSUME's rows are those of the first body result that produces rows (a `QUERY` or Cypher command, descending into a nested ASSUME), and an ASSUME whose body produced none is skipped. The Python `AssumeCommandResult` has `.results`, `.derived`, and `.rows` (the same depth-first rows, or `[]`). The Locy TCK addresses a nested result by path: `the result at path 0.2 should be a Query with 3 rows` is body command 2 of top-level command 0 (`assume/AssumeBodyResults.feature`).

`ABDUCE` and `EXPLAIN RULE` run inside an ASSUME body, at any nesting depth, against the hypothetical state, and their results are body results (`CommandResult::Abduce`, `CommandResult::Explain`). `EXPLAIN RULE` explains the hypothetical facts from the provenance recorded while deriving them; `ABDUCE` applies each candidate on top of the hypothetical state and validates it against the parent's rules and the body's own. Each gives the answer the same command gives at the top level of a program run in a transaction that applied the mutations and is rolled back. A program that records provenance (an `EXPLAIN RULE` or an `MNOR` / `MPROD` fold anywhere, ASSUME bodies included) records it in every hypothetical evaluation too, so under `exact_probability` a body `QUERY` reads the exact probability, as a top-level one does. (Until 4.2 both were compile errors, `LocyCompileError::AssumeBodyCommandNotAllowed`, and before that the ASSUME computed them and dropped their results.) A `DERIVE` in the body is allowed: its edges land in the hypothetical graph, where every later command in the same body reads them, and are rolled back with it.

Returns `CommandResult::Assume { results: Vec<CommandResult>, derived: HashMap<String, Vec<FactRow>> }`.

```
-- "What if Alice knew Carol?"
ASSUME {
    MATCH (a:Person {name: 'Alice'}), (c:Person {name: 'Carol'})
    CREATE (a)-[:KNOWS]->(c)
}
THEN {
    QUERY reachable WHERE a.name = 'Alice' RETURN b.name
}
```

## 13.5 ABDUCE (Abductive Reasoning)

```
ABDUCE [NOT] rule_name [WHERE expr]
```

ABDUCE takes no `RETURN` clause: its result is the list of candidate modifications, not rows. A
`RETURN` is refused at parse time; narrow the goal with `WHERE` and cap the list with
`max_abduce_results`.

Asks: "What graph modifications would make this rule hold (or stop holding)?"

**Three-phase pipeline:**
1. **Generate candidates**: Build derivation tree via EXPLAIN, extract candidate modifications (RemoveEdge, AddEdge, ChangeProperty)
2. **Validate**: For each candidate, use ASSUME-style fork → mutate → re-evaluate (only the strata the candidate can affect, as for ASSUME) → check if goal holds → rollback
3. **Return**: Every candidate tried, validated ones first, then by ascending cost, up to `max_abduce_results`

Each candidate is a **single** modification, validated on its own; the search never combines candidates, so a goal that only two or more edits together achieve yields no validated candidate. The cost is fixed per kind (`ChangeProperty` 0.5, `RemoveEdge` 1.0, `AddEdge` 1.5; `compute_cost` in `crates/uni-query/src/query/df_graph/locy_abduce.rs`) and ranks kinds of edit, not the size of a change: ABDUCE does not compute a minimal set of changes.

```
-- "What edges would we need to remove to disconnect A from C?"
ABDUCE NOT reachable WHERE a.name = 'A' AND b.name = 'C'

-- "What would need to be true for this account to be flagged?"
ABDUCE flagged WHERE account.id = 'ACC-999'
```

Returns `CommandResult::Abduce(AbductionResult)` containing `Vec<ValidatedModification>`.

**Modification types:**
- `RemoveEdge { source_var, target_var, edge_var, edge_type, match_properties, eid, source_vid, target_vid }` — the edge is identified by `eid` when the rule body binds it, else by its endpoints (`source_vid` is the edge's actual source)
- `AddEdge { source_var, target_var, edge_type, properties }`
- `ChangeProperty { element_var, property, old_value, new_value, vid, eid }` — `element_var` is the rule body's variable; the entity is the node `vid` or the edge `eid`

## 13.6 EXPLAIN RULE (Proof Traces)

```
EXPLAIN RULE rule_name [WHERE expr]
```

EXPLAIN RULE takes no `RETURN` clause: its result is a derivation tree, not rows. A `RETURN` is
refused at parse time; narrow the tree with `WHERE` (and `top_k_proofs`).

Returns the **derivation tree** showing which clauses and base facts produced a result.

With recorded provenance (Mode A: the program has an EXPLAIN or an MNOR/MPROD fold), each
derivation of a matching fact is a child of the root, and below each derivation are the facts it
references positively through a probabilistic `IS` (to a PROB rule, from an MNOR/MPROD rule) —
the same references exact mode and `TopKProofs` evaluate, read from the same hidden columns, so a
subject the rule does not yield (`mid IS reach TO b`) is still shown. A referenced fact is expanded
into its own derivations where it first appears in the tree, to `max_explain_depth` levels;
elsewhere it is a leaf carrying its bindings, marked `(cycle)` (on the path from the root),
`(derived above)` or `(depth limit)`. A reference to a rule without a PROB column is a certain
condition and is not listed. Without recorded provenance (Mode B, also what ABDUCE uses), the
tree is rebuilt from the published facts by re-running each clause's MATCH, one derivation per
fact.

```
EXPLAIN RULE reachable WHERE a.name = 'A' AND b.name = 'C'
```

Returns `CommandResult::Explain(DerivationNode)`.

**DerivationNode structure:**

```rust
DerivationNode {
    rule: String,              // Rule name
    clause_index: usize,       // Which clause produced this
    priority: Option<i64>,     // Clause priority
    bindings: HashMap<String, Value>,     // Variable bindings
    along_values: HashMap<String, Value>, // Accumulated ALONG values
    children: Vec<DerivationNode>,        // Sub-derivations (recursive)
    graph_fact: Option<String>,           // Base graph fact (leaf node)
    approximate: bool,         // True if BDD fell back to independence
    proof_probability: Option<f64>,       // Proof probability (if PROB)
}
```

---

# Part IV: Under the Hood

# 14. Compilation Pipeline

Locy programs are compiled through a strict 7-phase pipeline before execution.

```mermaid
graph LR
    A["Locy Source"] --> B["Parse<br/>(pest grammar)"]
    B --> C["LocyProgram<br/>AST"]
    C --> D["Group Rules<br/>+ Module Resolution"]
    D --> E["Dependency<br/>Graph"]
    E --> F["Stratification<br/>(Tarjan SCC)"]
    F --> G["Wardedness<br/>Check"]
    G --> H["Type Check<br/>& Validation"]
    H --> I["CompiledProgram<br/>(strata + commands)"]
```

## 14.1 Parsing

**Parser:** pest-based PEG grammar (`locy.pest` stacked on `cypher.pest`).

**Entry point:** `locy_query` rule.

The Locy grammar extends Cypher with: `RULE`, `ALONG`, `PREV`, `FOLD`, `BEST`, `DERIVE`, `ASSUME`, `ABDUCE`, `QUERY`, `MODULE`, `USE`, `PRIORITY`, `NEW`, `EXPORT`, `PROB`.

The parser handles Cypher sub-expressions within Locy contexts (ALONG expressions, FOLD expressions, YIELD items) by re-parsing pest sub-trees as Cypher expressions via `reparse_as_cypher_*()` bridge functions.

**Output:** `LocyProgram` AST (see [Appendix B](#appendix-b-ast-type-hierarchy)).

## 14.2 Rule Grouping & Module Resolution

All `CREATE RULE` statements are grouped by their qualified name. Module context resolves `USE` declarations and qualified name references.

**Errors detected:** `ModuleNotFound`, `ImportNotFound`

## 14.3 Dependency Graph Construction

For each IS reference in a rule's WHERE clause:
- **Positive IS:** Creates a positive edge (rule A depends on rule B)
- **IS NOT:** Creates a negative edge (rule A negatively depends on rule B)

```rust
DependencyGraph {
    positive_edges: HashMap<String, HashSet<String>>,
    negative_edges: HashMap<String, HashSet<String>>,
    all_rules: HashSet<String>,
}
```

**Errors detected:** `UndefinedRule`

## 14.4 Stratification (Tarjan SCC + Topological Sort)

1. **Tarjan's SCC algorithm** identifies strongly connected components (groups of mutually-recursive rules).
2. **Cyclic negation detection:** If any negative edge exists within an SCC, the program is rejected.
3. **Recursion classification:** An SCC with >1 member or a self-edge is marked recursive.
4. **Kahn's topological sort** orders SCCs so dependencies are evaluated before dependents.

```rust
StratificationResult {
    sccs: Vec<HashSet<String>>,        // Strongly connected components
    scc_order: Vec<usize>,             // Topological evaluation order
    scc_map: HashMap<String, usize>,   // Rule → SCC index
    is_recursive: Vec<bool>,           // Per-SCC recursion flag
    scc_depends_on: Vec<HashSet<usize>>,
}
```

**Errors detected:** `CyclicNegation`

## 14.5 Wardedness Check

For each DERIVE clause with NEW nodes: verify that every companion node (the node at the other end of the derived edge) is bound by the MATCH pattern — not solely by IS references.

**Errors detected:** `WardednessViolation`

## 14.6 Type Checking & Validation

A two-pass algorithm:

**Pass 1 (per-rule):**
- Mixed priority check → `MixedPriority`
- YIELD schema inference — collect items from all clauses, verify the names, KEY and PROB flags agree by name → `YieldSchemaMismatch`
- FOLD tail agreement across clauses → `ClauseMismatch`; DISTINCT in a recursive FOLD → `DistinctFoldInRecursion`
- Implicit PROB annotation from MNOR/MPROD folds
- Multiple PROB validation → `MultipleProbColumns`
- `prev` in base case check → `PrevInBaseCase`
- Non-monotonic fold in recursion → `NonMonotonicInRecursion`
- BEST BY + monotonic fold → `BestByWithMonotonicFold`
- MSUM non-negativity warning → `MsumNonNegativity`
- MNOR/MPROD domain warning → `ProbabilityDomainViolation`

**Pass 2 (IS-ref validation):**
- IS-ref arity check → `IsArityMismatch`; `IS NOT` comparing a bound variable with a value column → `IsNotBindsValueColumn`
- `prev.field` validation → `PrevFieldNotInSchema`

## 14.7 Program Assembly

Compiled rules are assembled into a `CompiledProgram`:

```rust
CompiledProgram {
    strata: Vec<Stratum>,
    rule_catalog: HashMap<String, CompiledRule>,
    warnings: Vec<CompilerWarning>,
    commands: Vec<CompiledCommand>,
}

Stratum {
    id: usize,
    rules: Vec<CompiledRule>,
    is_recursive: bool,
    depends_on: Vec<usize>,
}

CompiledRule {
    name: String,
    clauses: Vec<CompiledClause>,
    yield_schema: Vec<YieldColumn>,
    priority: Option<i64>,
}

YieldColumn {
    name: String,
    is_key: bool,
    is_prob: bool,
}
```

Non-rule statements are extracted as `CompiledCommand`:
- `GoalQuery`, `Assume(CompiledAssume)`, `Abduce`, `ExplainRule`, `DeriveCommand`, `Cypher`

---

# 15. Execution Model

## 15.1 Two-Phase Execution

**Phase 1 (DataFusion):** Bottom-up stratum evaluation via `LocyProgramExec`. Rules compile to DataFusion `LogicalPlan` nodes. Physical planning uses `CypherPhysicalExprCompiler` for expressions. Fixpoint iteration runs via `FixpointExec`.

**Phase 2 (Row-Level):** Command dispatch via `NativeExecutionAdapter`, in program order. Commands receive the facts of the current state as `Vec<FactRow>` — the converged facts, derived again after a command writes (§13.1.1) — and perform mutations (DERIVE, Cypher writes), hypothetical reasoning (ASSUME/ABDUCE), or introspection (EXPLAIN/QUERY).

## 15.2 Stratum Evaluation Order

Strata are evaluated in topological order:

1. **Non-recursive strata:** Single pass — evaluate all clause bodies once, collect output.
2. **Recursive strata:** Semi-naive fixpoint iteration until convergence.
3. **Post-fixpoint operators:** After convergence, apply PRIORITY filtering, FOLD, the post-FOLD `WHERE`, and BEST BY selection, in that order. PRIORITY and FOLD are *additionally* recomputed once per iteration for a rule whose folded value a same-stratum reference reads — that snapshot is what the reference sees. The post-FOLD `WHERE` and BEST BY stay post-fixpoint only: they filter the folded value, and a non-monotone filter applied per iteration would let a fact appear, vanish and reappear.

   The consequence, which is easy to miss (issue #265): in a rule that references *itself*, the post-FOLD `WHERE` does **not** constrain the recursion. The self-reference reads the rule's unfiltered folded value, so a group the threshold excludes is absent from the answer *while still having derived rows into it*. That is the intended reading when the filter selects what is displayed — a child HAVING removes must still have been visible to its parent during the fixpoint, which is what §15.2's PROB case needs (issue #162) — and it is the only reading available, since "filter the answer" and "the threshold is part of the definition" are spelled identically. The compiler therefore emits a `HavingInRecursivePath` warning rather than rejecting. A rule whose *definition* depends on an aggregate crossing a threshold (ownership or voting control, quorum, a cost ceiling) is written with **`REQUIRE`** instead: it is applied to every iteration's folded snapshot — the view a self-reference reads — so it constrains what the recursion derives, and again at the end so an excluded group stays out of the answer. `REQUIRE` is admitted in a recursive stratum only when the comparison is one-way (a lower bound over a non-decreasing fold, or an upper bound over a non-increasing one); otherwise `NonMonotonicFilterInRecursion`, because a fact that could be withdrawn reads to the change detector as progress and would run the loop to `max_iterations`. Pinned by `crates/uni-locy-tck/tck/features/correlation/{HavingInRecursivePath,RequireInRecursion}.feature`.
4. **Store results:** Converged facts are placed in `DerivedStore` for downstream strata.

## 15.3 Semi-Naive Fixpoint

```mermaid
graph TD
    A["Initialize:<br/>delta = base facts from MATCH"] --> B["Evaluate all rule clauses<br/>using delta as IS-ref input"]
    B --> C["Compute new facts:<br/>candidates − existing facts"]
    C --> D{"Delta empty AND<br/>monotonic aggs stable?"}
    D -->|No| E["Feed delta as input<br/>for next iteration"]
    E --> B
    D -->|Yes| F["Stratum converged"]
    B --> G{"Iteration count ><br/>max_iterations?"}
    G -->|Yes| H["Error:<br/>MaxIterationsExceeded"]
```

**Key optimization:** Instead of re-evaluating all rules against all facts each iteration, only new facts (delta) from the previous iteration are used. This provides exponential speedup for transitive closures.

**Deduplication strategies** (in priority order):
1. **RowConverter** — O(M) per iteration using persistent `HashSet<Box<[u8]>>` encoding. Primary strategy.
2. **LeftAntiJoin** — Vectorized DataFusion anti-join when existing facts ≥ 1000 rows.
3. **Legacy HashSet** — `HashSet<Vec<ScalarKey>>` fallback when RowConverter schema is unsupported.

**Convergence criteria:**
- No new delta facts produced, **AND**
- All monotonic accumulators stable (change < `f64::EPSILON`)

Bounded by `max_iterations` (default 1000) and `timeout` (default 300s).

## 15.4 MonotonicAggState

For strata with monotonic folds (MSUM, MMAX, MMIN, MCOUNT, MNOR, MPROD), a `MonotonicAggState` tracks per-key accumulators:

```rust
MonotonicAggState {
    accumulators: HashMap<(Vec<ScalarKey>, String), f64>,
    prev_snapshot: HashMap<(Vec<ScalarKey>, String), f64>,
    bindings: Vec<MonotonicFoldBinding>,
}
```

Each iteration:
1. Update accumulators with new values from the current iteration
2. Check stability: compare current accumulators against previous snapshot
3. If all accumulators are stable AND no new key tuples → convergence

`MonotonicAggState` is fed the *delta* only, and the merge returns early
without updating it when the delta is empty — so it cannot keep the loop alive
on its own; only new rows can. That is sound wherever a value never moves
without a new row. It stops being sound for a rule whose folded value a
self-reference reads, which is why those rules carry their own whole-row change
test (see [Section 8.2](#82-monotonic-aggregates-safe-in-recursion)) rather than
relying on this state.

## 15.5 IS-Ref Resolution

**Positive IS-ref (semi-join):** For each MATCH row, check if subject(s) exist in target rule's derived relation. If found, bind additional columns and pass through. If not, filter out.

Which relation, exactly, depends on where the reference sits. A reference to a *lower stratum* reads that rule's published, folded facts. A reference *within the same recursive stratum* reads one of two views of the target's in-progress relation: its **folded** view — one row per KEY carrying that KEY's aggregate — when the target carries FOLD and the referring clause has no ALONG; otherwise its **contribution** rows, one per derivation. The contribution view is what ALONG's `prev.x`, a self-negated `IS NOT`, and provenance lineage all require.

**IS NOT Boolean (anti-join):** Keep only MATCH rows where subject does NOT appear in target rule.

**IS NOT Probabilistic (complement):** For matched rows, contribute `1 − p`. For unmatched rows, contribute `1.0`.

## 15.6 DerivedStore

```rust
DerivedStore {
    relations: HashMap<String, Vec<RecordBatch>>,
}
```

Accumulates converged facts from each stratum. Later strata see results from all previously completed strata via shared `DerivedScanEntry` handles injected during planning.

## 15.7 One Evaluator

Every command reads the facts the fixpoint published for the state it runs in — the program's own, or the facts derived again after an earlier command wrote (§13.1.1). A command that does not write never changes what a later command reads (Appendix B2 of the Black Book, C-NONINTERFERENCE):

- **QUERY** filters and projects the rule's relation.
- **EXPLAIN** reads the provenance the fixpoint recorded (Mode A) or, without it, rebuilds the tree from the published facts by re-running each clause's MATCH (Mode B). It does not re-derive the rule.
- **ABDUCE** builds its tree as EXPLAIN does and validates each candidate by re-evaluating the strata under the edit.

A rule's facts carry a node as its VID and a single-hop relationship as its EID; both are hydrated into `Node` / `Edge` values before commands run. The ID spaces overlap, so the columns holding relationships are known from the rules (`uni_locy::entity_columns`), not guessed.

Locy used to keep an in-memory top-down resolver (SLG) for generator rules and EXPLAIN. It implemented no FOLD, BEST BY or post-FOLD WHERE, so its answers could differ from the fixpoint's; it was removed once generators ran in the fixpoint and edges were hydrated. `max_slg_depth` is still accepted, has no effect, and is deprecated: setting it warns.

## 15.8 Expression Evaluation Paths

| Context | Engine | Capabilities |
|---------|--------|-------------|
| Cypher `MATCH ... WHERE/RETURN` | DataFusion | Full (vector, auto-embed, FTS, similar_to) |
| Locy rule `MATCH ... WHERE/YIELD` | DataFusion | Full (via CypherPhysicalExprCompiler) |
| Locy rule `ALONG / FOLD` | DataFusion | Full |
| `DERIVE ... WHERE` | In-memory eval_expr | Limited (vector cosine only for similar_to) |
| `ABDUCE ... WHERE` | In-memory eval_expr | Limited |
| `ASSUME ... THEN` body WHERE | In-memory eval_expr | Limited |

Every in-memory context (`QUERY ... WHERE / RETURN / ORDER BY`, `DERIVE`,
`ABDUCE`, `ASSUME`, `EXPLAIN RULE ... WHERE`) evaluates binary operators
through the same value-level evaluator the Cypher executors share
(`uni_query_functions::expr_eval::eval_binary_op`), so an operator answers
as a Cypher `RETURN` does: `+` over strings, lists and temporal + duration;
checked integer arithmetic; `=` over lists/maps holding NULL is NULL; durations
do not order; `=~` is supported. Four operators are adjusted to match what a
Cypher `RETURN` answers: `AND`/`OR` with a non-boolean, non-NULL operand is a
type error; `STARTS WITH`/`ENDS WITH`/`CONTAINS` over a non-string is NULL;
`^` is always a float; and `string + number/boolean/temporal` concatenates the
operand's `toString`. The matrix test `locy::locy_operator_parity` holds every
operator × operand-type pairing to Cypher.

---

# Part V: Using Locy

# 16. API Reference

## 16.1 Rust API

### Session-Level (Read Scope)

```rust
// Simple evaluation
let result = session.locy("CREATE RULE r AS ... YIELD ...").await?;

// Builder pattern
let result = session.locy_with("QUERY r WHERE x = $val RETURN y")
    .param("val", "Alice")
    .params([("a", Value::from(1)), ("b", Value::from(2))])
    .params_map(hashmap)
    .timeout(Duration::from_secs(60))
    .max_iterations(500)
    .cancellation_token(token)
    .with_config(LocyConfig { .. })
    .run()
    .await?;

// Compilation-only introspection (no execution)
let explain = session.locy_with("CREATE RULE r AS ...")
    .explain()?;
println!("{}", explain.plan_text);
println!("Strata: {}, Recursive: {}", explain.strata_count, explain.has_recursive_strata);
```

### Transaction-Level (Write Scope)

```rust
let tx = session.tx().await?;

// Evaluate within transaction (sees uncommitted writes)
let result = tx.locy("DERIVE infer_edges").await?;

// Builder pattern (same methods as session)
let result = tx.locy_with("QUERY r WHERE x = $val")
    .param("val", "Alice")
    .timeout(Duration::from_secs(30))
    .run()
    .await?;

// Apply session-level derived facts
let session_result = session.locy("DERIVE infer_edges").await?;
let derived = session_result.derived_fact_set.unwrap();
tx.apply(derived).await?;
tx.commit().await?;
```

### Rule Registry

```rust
// Database-level (shared across sessions, durable across restarts —
// persisted to catalog/locy_rules.json and recompiled on open)
db.rules().register("CREATE RULE reach AS ...").await?;

// Session-level (cloned from db on creation, ephemeral)
session.rules().register("CREATE RULE local_rule AS ...").await?;

// Transaction-level (ephemeral)
tx.rules().register("CREATE RULE tx_rule AS ...").await?;

// Operations
let names: Vec<String> = session.rules().list();
let info: Option<RuleInfo> = session.rules().get("reach");
// RuleInfo { name, clause_count, is_recursive }

let removed: bool = session.rules().remove("reach").await?;
session.rules().clear().await?;
let count: usize = session.rules().count();
```

Mutating methods (`register` / `remove` / `clear`) are `async` so the durable
database-level registry can persist. Registering an exact-duplicate program is
a no-op; removing a rule that shares its source program with other rules is
rejected. Registered rules are automatically merged into any subsequent
`session.locy()` / `tx.locy()` calls. Rules from the registry are treated as
external rules during compilation — they participate in dependency analysis and
stratification.

## 16.2 Python API

### Session-Level

```python
# Simple evaluation
result = session.locy("CREATE RULE r AS ... YIELD ...", params={"key": "value"})

# Builder pattern
result = session.locy_with("QUERY r WHERE x = $val") \
    .param("val", "Alice") \
    .params({"a": 1, "b": 2}) \
    .timeout(60.0) \
    .max_iterations(500) \
    .with_config({"exact_probability": True}) \
    .run()

# Compilation-only introspection
explain = session.explain_locy("CREATE RULE r AS ...")
print(explain.plan_text)
print(explain.strata_count, explain.has_recursive_strata)

# Rule registry
session.rules().register("CREATE RULE reach AS ...")
session.rules().list()       # → ["reach"]
session.rules().get("reach") # → RuleInfo
session.rules().remove("reach")
session.rules().count()
```

### Transaction-Level

```python
with session.tx() as tx:
    result = tx.locy("DERIVE infer_edges")

    result = tx.locy_with("QUERY r WHERE x = $val") \
        .param("val", "Alice") \
        .run()

    # Apply session-level derived facts
    session_result = session.locy("DERIVE infer_edges")
    tx.apply(session_result.derived_fact_set)
    tx.commit()
```

### Async API

```python
result = await session.locy("CREATE RULE r AS ...")

async with await session.tx() as tx:
    await tx.locy("DERIVE infer_edges")
    await tx.commit()
```

## 16.3 Result Types

### LocyResult

```rust
LocyResult {
    derived: HashMap<String, Vec<FactRow>>,        // Rule name → derived facts
    stats: LocyStats,                               // Execution statistics
    command_results: Vec<CommandResult>,             // Command outputs
    warnings: Vec<RuntimeWarning>,                  // Runtime warnings
    approximate_groups: HashMap<String, Vec<String>>, // Approximate BDD groups
    derived_fact_set: Option<DerivedFactSet>,        // Collected DERIVE mutations
}
```

**Convenience methods:**
- `result.derived` — all derived relations
- `result.stats` — execution statistics
- `result.command_results` — ordered command outputs
- `result.warnings` / `result.has_warning(code)` — runtime warning inspection
- `result.derived_fact_set` — the program's collected writes, DERIVE mutations and Cypher writes in program order (session-level only)

### CommandResult

```rust
enum CommandResult {
    Query(Vec<FactRow>),
    Assume { results: Vec<CommandResult>, derived: HashMap<String, Vec<FactRow>> },
    Explain(DerivationNode),
    Abduce(AbductionResult),
    Derive { affected: usize },
    Cypher(Vec<FactRow>),
}
```

### LocyStats

```rust
LocyStats {
    strata_evaluated: usize,
    total_iterations: usize,
    derived_nodes: usize,
    derived_edges: usize,
    evaluation_time: Duration,
    queries_executed: usize,
    mutations_executed: usize,
    peak_memory_bytes: usize,
}
```

### DerivedFactSet

```rust
DerivedFactSet {
    vertices: HashMap<String, Vec<Properties>>,  // Label → vertex data
    edges: Vec<DerivedEdge>,                     // Derived edges
    stats: LocyStats,
    evaluated_at_version: u64,                   // DB version at eval time
}

DerivedEdge {
    edge_type: String,
    source_label: String,
    source_properties: Properties,
    target_label: String,
    target_properties: Properties,
    edge_properties: Properties,
}
```

### LocyExplainOutput

```rust
LocyExplainOutput {
    plan_text: String,
    strata_count: usize,
    rule_names: Vec<String>,
    has_recursive_strata: bool,
    warnings: Vec<String>,
    command_count: usize,
}
```

---

# 17. Configuration Reference

## 17.1 LocyConfig Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_iterations` | `usize` | `1000` | Maximum fixpoint iterations per recursive stratum |
| `timeout` | `Duration` | `300s` | Overall evaluation timeout |
| `max_explain_depth` | `usize` | `100` | Maximum recursion depth for EXPLAIN derivation trees |
| `max_slg_depth` | `usize` | `1000` | Deprecated, no effect; will be removed. Setting or reading it warns (a Rust deprecation warning, a Python `DeprecationWarning`) |
| `goal_directed` | `GoalDirected` | `Off` | Answer qualifying `QUERY ... WHERE` commands by the magic-sets rewrite (`On`), or rewrite while still evaluating every rule (`Shadow`); see §13.2 |
| `max_abduce_candidates` | `usize` | `20` | Maximum candidate modifications generated during ABDUCE |
| `max_abduce_results` | `usize` | `10` | Maximum validated results returned from ABDUCE |
| `max_derived_bytes` | `usize` | `256 MiB` | Maximum bytes of derived facts per relation |
| `deterministic_best_by` | `bool` | `true` | BEST BY uses secondary sort for deterministic tie-breaking |
| `strict_probability_domain` | `bool` | `false` | Reject MNOR/MPROD inputs outside [0,1] with error (else clamp) |
| `probability_epsilon` | `f64` | `1e-15` | MPROD switches to log-space when product drops below this |
| `exact_probability` | `bool` | `false` | Use BDD-based exact inference for shared-proof groups |
| `max_bdd_variables` | `usize` | `1000` | Per-group BDD variable cap before fallback to independence |
| `top_k_proofs` | `usize` | `0` | Retain at most k proofs per fact (0 = unlimited) |
| `params` | `HashMap<String, Value>` | `{}` | Parameter bindings for `$name` references |

## 17.2 Setting Configuration

### Rust

```rust
// Individual overrides via builder
session.locy_with(program)
    .timeout(Duration::from_secs(60))
    .max_iterations(500)
    .run()
    .await?;

// Full config override
let config = LocyConfig {
    exact_probability: true,
    strict_probability_domain: true,
    max_bdd_variables: 2000,
    ..Default::default()
};
session.locy_with(program)
    .with_config(config)
    .run()
    .await?;
```

### Python

```python
# Individual overrides
session.locy_with(program) \
    .timeout(60.0) \
    .max_iterations(500) \
    .run()

# Full config override (dict)
session.locy_with(program) \
    .with_config({
        "exact_probability": True,
        "strict_probability_domain": True,
        "max_bdd_variables": 2000,
    }) \
    .run()
```

---

# Part VI: Reference

# 18. Error Reference

## 18.1 Compiler Errors

| Error | Fields | Cause | Fix |
|-------|--------|-------|-----|
| `CyclicNegation` | `rules: Vec<String>` | IS NOT cycle within a strongly connected component | Break the cycle — ensure negated rule is in a lower stratum |
| `UndefinedRule` | `name: String` | IS/QUERY references a rule that doesn't exist | Check spelling; ensure rule is defined or registered |
| `PrevInBaseCase` | `rule: String, field: String` | `prev.field` used in a clause without self-IS-reference | Move `prev` reference to the recursive clause |
| `NonMonotonicInRecursion` | `rule: String, aggregate: String` | SUM/COUNT/AVG/etc. used in a recursive stratum | Use monotonic variant (MSUM/MCOUNT/etc.) or restructure |
| `BestByWithMonotonicFold` | `rule: String, fold: String` | BEST BY combined with MSUM/MNOR/etc. | Remove BEST BY or use non-monotonic fold |
| `WardednessViolation` | `rule: String, variable: String` | NEW node's companion not bound by MATCH | Bind companion variable in the MATCH pattern |
| `YieldSchemaMismatch` | `rule: String, detail: String` | Clauses of same rule differ in column count, column names, or a column's KEY or PROB flag | Name every clause's columns alike, with `AS` |
| `ClauseMismatch` | `rule, part, detail` | Clauses that fold state different FOLD aggregates, post-FOLD WHERE, REQUIRE or BEST BY; a seeding clause states BEST BY; or, without FOLD, clauses state different BEST BY | State the tail identically on every folding clause |
| `DistinctFoldInRecursion` | `rule, fold` | `AGG(DISTINCT ...)` in a recursive rule | Fold the distinct values in a non-recursive rule reading this one |
| `MixedPriority` | `rule: String` | Some clauses have PRIORITY, others don't | Add PRIORITY to all or remove from all |
| `MultipleProbColumns` | `rule: String, count: usize` | More than one PROB annotation per rule | Use at most one PROB column |
| `IsArityMismatch` | `rule, target, expected, actual` | IS reference provides wrong number of bindings | Match binding count to target rule's yield width |
| `IsNotBindsValueColumn` | `rule, target, variable, column` | `IS NOT` compares an already-bound variable with a value column | Test the value in WHERE after a positive reference |
| `PrevOutsideAlong` | `rule, slot` | `prev.<column>` anywhere but as a direct operand of ALONG (including under a function call or parentheses inside ALONG) | Read a referenced rule's value by its column name |
| `UnboundVariable` | `rule, slot, variable, available` | An expression names a variable not visible in its slot (rule body, ALONG, FOLD, YIELD, BEST BY, post-FOLD WHERE, REQUIRE, or an EXPLAIN / ABDUCE / DERIVE WHERE) | Use a name from `available` |
| `FoldNotAnAggregateCall` | `rule, name` | A FOLD binding is not a single aggregate call (`SUM(e.w) * 1.0`) | Fold the call, compute with its result in YIELD |
| `PrevFieldNotInSchema` | `rule, field, available` | `prev.field` references a nonexistent column | Check field name against target rule's yield schema |
| `ModuleNotFound` | `name: String` | USE references unknown module | Ensure module is available |
| `ImportNotFound` | `module, rule: String` | Selective import for nonexistent rule | Check rule name in import list |

## 18.2 Runtime Errors

| Error | Cause | Fix |
|-------|-------|-----|
| `MaxIterationsExceeded` | Fixpoint didn't converge within `max_iterations` | Increase limit, add KEY columns, or simplify rules |
| `Timeout` | Evaluation exceeded `timeout` duration | Increase timeout or optimize rules |
| `MsumNegativeValue` | MSUM accumulated a negative value (violates monotonicity) | Ensure non-negative inputs to MSUM |
| `MemoryLimitExceeded` | Derived relation exceeds `max_derived_bytes` | Increase limit or add KEY constraints to bound output |
| `ExecutorError` | DataFusion execution failure | Check graph state and rule patterns |
| `TypeError` | Type mismatch during evaluation | Check property types in expressions |

## 18.3 Compiler Warnings

| Warning | Code | Meaning |
|---------|------|---------|
| MSUM non-negativity | `MsumNonNegativity` | MSUM argument is not a literal — may be negative, violating monotonicity |
| Probability domain | `ProbabilityDomainViolation` | MNOR/MPROD argument is not a literal — may be outside [0,1] |

## 18.4 Runtime Warnings

| Warning | Code | Meaning |
|---------|------|---------|
| Shared proof | `SharedProbabilisticDependency` | MNOR/MPROD proof paths share base facts — independence assumption may not hold |
| BDD limit | `BddLimitExceeded` | Group exceeded `max_bdd_variables` — fell back to independence mode |
| Cross-group | `CrossGroupCorrelationNotExact` | Base facts shared across different KEY groups — per-group BDD is exact, cross-group is approximate |
| Non-factor probability read | `ProbabilityReadNotFactor` | A clause's PROB expression reads a positively referenced probability other than as one product factor (`1 - p`) — it is not multiplied in again, and exact mode treats the row as one independent event (§12.3) |

---

# 19. Best Practices & Anti-Patterns

## 19.1 Best Practices

### Rule Design

- **Always use KEY columns** for grouping in recursive rules. Without KEYs, every row is unique — no deduplication.
- **Prefer binary IS references** (`x IS rule TO y`) over tuple form for readability.
- **Name rules descriptively:** `reachable`, `shortest_path`, `risk_score` — not `r1`, `temp`.
- **Use modules** for rule namespacing in large programs.

### Recursive Rules

- **Always define a base case** (clause without self-IS-reference) and a recursive case.
- **Use ALONG for per-path metrics** (cost, hops), not FOLD. FOLD rolls up per KEY, composing one level at a time; ALONG accumulates within a single path.
- **Use BEST BY to prune dominated paths** early — dramatically reduces search space.
- **Choose monotonic aggregates carefully:** MSUM for additive quantities, MNOR for probabilistic OR, MPROD for probabilistic AND.

### Performance

- **Add WHERE conditions** to filter early in MATCH patterns — enables predicate pushdown.
- **Use QUERY to shape and filter a rule's results.** It reads the already-materialized fixpoint output, so it does not avoid the derivation cost — it is a projection over it, not a cheaper alternative path.
- **Monitor `stats.peak_memory_bytes`** and `stats.total_iterations` for tuning.
- **Set appropriate `max_iterations`** based on your graph diameter.

### Probability

- **Annotate probability columns with PROB** for correct IS NOT complement semantics.
- **Use `strict_probability_domain = true`** in development to catch [0,1] violations.
- **Enable `exact_probability`** when shared proofs are expected and accuracy matters.
- **Watch for `SharedProbabilisticDependency` warnings** in production.

### Rule Registry

- **Register reusable rules once**, reference them across multiple evaluations.
- **Use `session.rules().register()`** for session-scoped rules.
- Registered rules survive across multiple `session.locy()` calls within the same session.

## 19.2 Anti-Patterns

| Anti-Pattern | Problem | Symptom | Fix |
|-------------|---------|---------|-----|
| **Missing KEY columns** | No deduplication; every row unique | Exponential fact growth, MaxIterationsExceeded | Add KEY columns for fact identity |
| **SUM in recursion** | Non-monotonic aggregate | Compiler error: `NonMonotonicInRecursion` | Use MSUM or restructure to non-recursive |
| **prev in base case** | No previous hop in base case | Compiler error: `PrevInBaseCase` | Use literal values in base case ALONG |
| **Cyclic negation** | A IS NOT B and B IS NOT A | Compiler error: `CyclicNegation` | Ensure negation flows in one direction |
| **Unbounded recursion** | Recursive rule without KEY | MaxIterationsExceeded or MemoryLimitExceeded | Add KEY columns to bound the relation |
| **BEST BY + monotonic FOLD** | Semantically contradictory | Compiler error: `BestByWithMonotonicFold` | Use BEST BY with ALONG, or FOLD without BEST BY |
| **Ignoring warnings** | SharedProof warning unaddressed | Silently incorrect probabilities | Enable `exact_probability` or review rule logic |

---

# 20. Complete Examples

## 20.1 Transitive Closure (Basic Reachability)

**Graph setup:**

```cypher
CREATE (a:Node {name: 'A'}), (b:Node {name: 'B'}),
       (c:Node {name: 'C'}), (d:Node {name: 'D'})
CREATE (a)-[:EDGE]->(b), (b)-[:EDGE]->(c), (c)-[:EDGE]->(d)
```

**Rules:**

```
CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

**Result:** `{(A,B), (A,C), (A,D), (B,C), (B,D), (C,D)}`

## 20.2 Shortest Path (ALONG + BEST BY)

**Graph setup:**

```cypher
CREATE (a:City {name: 'A'}), (b:City {name: 'B'}),
       (c:City {name: 'C'}), (d:City {name: 'D'})
CREATE (a)-[:ROAD {distance: 5}]->(b),
       (b)-[:ROAD {distance: 3}]->(c),
       (a)-[:ROAD {distance: 20}]->(c),
       (c)-[:ROAD {distance: 2}]->(d)
```

**Rules:**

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

**Result:**
- `(A, B, 5)` — direct
- `(B, C, 3)` — direct
- `(A, C, 8)` — via B (not 20 via direct)
- `(C, D, 2)` — direct
- `(B, D, 5)` — via C
- `(A, D, 10)` — via B and C

## 20.3 Risk Propagation (MNOR + Shared Proofs)

**Graph setup:**

```cypher
CREATE (s1:Supplier {name: 'S1'}), (s2:Supplier {name: 'S2'})
CREATE (p:Product {name: 'Widget'})
CREATE (sig1:Signal {risk: 0.3}), (sig2:Signal {risk: 0.5}), (sig3:Signal {risk: 0.2})
CREATE (s1)-[:HAS_SIGNAL]->(sig1), (s1)-[:HAS_SIGNAL]->(sig2)
CREATE (s2)-[:HAS_SIGNAL]->(sig3)
CREATE (s1)-[:SUPPLIES]->(p), (s2)-[:SUPPLIES]->(p)
```

**Rules:**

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

**Result:**
- `supplier_risk(S1) = 1 − (1−0.3)(1−0.5) = 0.65`
- `supplier_risk(S2) = 0.2`
- `product_exposure(Widget) = 1 − (1−0.65)(1−0.2) = 0.72`
- `safe_product(Widget) = 1 − 0.72 = 0.28`

## 20.4 Access Control (PRIORITY + IS NOT)

**Rules:**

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

**Semantics:**
- Regular user in public group → access(user) = 'allow' (priority 0)
- User in restricted group → access(user) = 'deny' (priority 50 overrides 0)
- Admin in restricted group → access(user) = 'allow' (priority 100 overrides 50)

## 20.5 Impact Analysis (ASSUME + ABDUCE)

```
-- Define reachability rule
CREATE RULE reachable AS
    MATCH (a:Server)-[:CONNECTS_TO]->(b:Server)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Server)-[:CONNECTS_TO]->(mid:Server)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b

-- What if we remove the link between Gateway and DB?
ASSUME {
    MATCH (a:Server {name: 'Gateway'})-[r:CONNECTS_TO]->(b:Server {name: 'DB'})
    DELETE r
}
THEN {
    QUERY reachable WHERE a.name = 'WebApp' AND b.name = 'DB'
    RETURN b.name
}

-- What edges must we remove to disconnect WebApp from DB?
ABDUCE NOT reachable WHERE a.name = 'WebApp' AND b.name = 'DB'
```

## 20.6 Graph Materialization (DERIVE + NEW Nodes)

```
CREATE RULE infer_categories AS
    MATCH (p:Product)
    WHERE p.price > 100
    DERIVE (NEW cat:Category {name: 'Premium'})<-[:BELONGS_TO]-(p)

CREATE RULE infer_friendships AS
    MATCH (a:Person)-[:KNOWS]->(mid:Person)-[:KNOWS]->(b:Person)
    WHERE NOT (a)-[:KNOWS]->(b)
    AND a <> b
    DERIVE (a)-[:SUGGESTED_FRIEND {via: mid.name}]->(b)

DERIVE infer_categories
DERIVE infer_friendships
```

## 20.7 Module Composition

**Module: acme.common**

```
MODULE acme.common

CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(b:Node)
    YIELD KEY a, KEY b

CREATE RULE reachable AS
    MATCH (a:Node)-[:EDGE]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b
```

**Module: acme.compliance**

```
MODULE acme.compliance
USE acme.common { reachable }

CREATE RULE audit_path AS
    MATCH (system:System)-[:HOSTS]->(service:Service)
    WHERE system IS reachable TO service
    ALONG hops = 1
    YIELD KEY system, KEY service, hops

CREATE RULE audit_path AS
    MATCH (system:System)-[:HOSTS]->(mid:Service)
    WHERE mid IS reachable TO service
    ALONG hops = prev.hops + 1
    YIELD KEY system, KEY service, hops

QUERY audit_path RETURN system.name, service.name, hops
```

---

# Appendices

## Appendix A: Grammar Reference

Locy uses a **pest-based PEG grammar** (`locy.pest`) stacked on the Cypher grammar (`cypher.pest`). Both files live in `crates/uni-cypher/src/grammar/`.

### Entry Point

```
locy_query = SOI ~ module_declaration? ~ use_declaration* ~ locy_union_query ~ EOI
```

### Program Structure Rules

| Rule | Matches |
|------|---------|
| `locy_query` | Entry point: module + imports + union query |
| `locy_union_query` | Single query or UNION of queries |
| `locy_single_query` | Explain, statement block, or schema command |
| `locy_statement_block` | One or more clauses |
| `locy_clause` | Rule, goal query, derive command, assume, abduce, explain, or Cypher |

### Module System Rules

| Rule | Matches |
|------|---------|
| `module_declaration` | `MODULE qualified.name` |
| `use_declaration` | `USE qualified.name [{ name1, name2 }]` |
| `use_import_list` | `{ name1, name2, ... }` |
| `locy_qualified_name` | `a.b.c.name` (dot-separated identifiers) |

### Rule Definition Rules

| Rule | Matches |
|------|---------|
| `rule_definition` | `CREATE RULE name [PRIORITY n] AS MATCH ... WHERE ... ALONG ... FOLD ... BEST BY ... YIELD/DERIVE` |
| `rule_name` | Simple or qualified identifier |
| `priority_clause` | `PRIORITY integer_literal` |
| `rule_match_clause` | `MATCH pattern` |
| `rule_where_clause` | `WHERE condition, condition, ...` |
| `rule_condition` | IS reference or Cypher expression |
| `is_rule_reference` | `x IS rule [TO y]` or `(x, y) IS rule` |
| `is_not_rule_reference` | `x IS NOT rule [TO y]` or `NOT x IS rule` |
| `rule_terminal_clause` | ALONG + FOLD + BEST BY + YIELD or DERIVE |

### YIELD Rules

| Rule | Matches |
|------|---------|
| `locy_yield_clause` | `YIELD item, item, ...` |
| `locy_yield_item` | `[KEY] expr [AS alias] [PROB]` |
| `key_projection` | `KEY` marker |
| `prob_projection` | `PROB` marker |

### ALONG Rules

| Rule | Matches |
|------|---------|
| `along_clause` | `ALONG declaration, declaration, ...` |
| `along_declaration` | `name = expression` |
| `along_expression` | Locy expression (Cypher + `prev.field`) |
| `prev_reference` | `PREV.identifier` |
| `locy_or_expression` .. `locy_primary_expression` | Full expression precedence chain |

### FOLD Rules

| Rule | Matches |
|------|---------|
| `fold_clause` | `FOLD declaration, declaration, ...` |
| `fold_declaration` | `name = aggregate_function(expr)` |
| `fold_expression` | Cypher expression (aggregate function call) |

### BEST BY Rules

| Rule | Matches |
|------|---------|
| `best_by_clause` | `BEST BY item, item, ...` |
| `best_by_item` | `expression [ASC | DESC]` |

### DERIVE Rules

| Rule | Matches |
|------|---------|
| `derive_clause` | Pattern list or MERGE |
| `derive_pattern` | Forward or backward edge pattern |
| `derive_forward_pattern` | `(node)-[:TYPE {props}]->(node)` |
| `derive_backward_pattern` | `(node)<-[:TYPE {props}]-(node)` |
| `derive_node_spec` | `[NEW] (var[:Label] [{props}])` |
| `derive_edge_spec` | `[:TYPE [{props}]]` |

### Command Rules

| Rule | Matches |
|------|---------|
| `goal_query` | `QUERY rule [WHERE expr] [RETURN ...]` |
| `derive_command` | `DERIVE rule [WHERE expr]` |
| `assume_block` | `ASSUME { mutations } THEN { body }` |
| `abduce_query` | `ABDUCE [NOT] rule [WHERE expr]` (a trailing `RETURN` is refused) |
| `explain_rule_query` | `EXPLAIN RULE rule [WHERE expr]` (a trailing `RETURN` is refused) |

### Reserved Keywords

Locy adds these reserved keywords beyond standard Cypher: `RULE`, `ALONG`, `PREV`, `FOLD`, `BEST`, `DERIVE`, `ASSUME`, `ABDUCE`, `QUERY` (as `QUERY_KW`).

Contextual keywords (additional meaning, not fully reserved): `MODULE`, `USE`, `PRIORITY`, `NEW`, `EXPORT`, `PROB`.

---

## Appendix B: AST Type Hierarchy

Complete type definitions from `crates/uni-cypher/src/locy_ast.rs`:

### Program Structure

```rust
struct LocyProgram {
    module: Option<ModuleDecl>,
    uses: Vec<UseDecl>,
    statements: Vec<LocyStatement>,
}

struct ModuleDecl { name: QualifiedName }
struct UseDecl { name: QualifiedName, imports: Option<Vec<String>> }
struct QualifiedName { parts: Vec<String> }
```

### Statements

```rust
enum LocyStatement {
    Cypher(Query),
    Rule(RuleDefinition),
    GoalQuery(GoalQuery),
    DeriveCommand(DeriveCommand),
    AssumeBlock(AssumeBlock),
    AbduceQuery(AbduceQuery),
    ExplainRule(ExplainRule),
}
```

### Rule Definition

```rust
struct RuleDefinition {
    name: QualifiedName,
    priority: Option<i64>,
    match_pattern: Pattern,
    where_conditions: Vec<RuleCondition>,
    along: Vec<AlongBinding>,
    fold: Vec<FoldBinding>,
    best_by: Option<BestByClause>,
    output: RuleOutput,
}

enum RuleCondition {
    IsReference(IsReference),
    Expression(Expr),
}

struct IsReference {
    subjects: Vec<String>,
    rule_name: QualifiedName,
    target: Option<String>,
    negated: bool,
}
```

### ALONG

```rust
struct AlongBinding { name: String, expr: LocyExpr }

enum LocyExpr {
    PrevRef(String),
    Cypher(Expr),
    BinaryOp { left: Box<LocyExpr>, op: LocyBinaryOp, right: Box<LocyExpr> },
    UnaryOp(UnaryOp, Box<LocyExpr>),
}

enum LocyBinaryOp { Add, Sub, Mul, Div, Mod, Pow, And, Or, Xor }
```

### FOLD, BEST BY

```rust
struct FoldBinding { name: String, aggregate: Expr }
struct BestByClause { items: Vec<BestByItem> }
struct BestByItem { expr: Expr, ascending: bool }
```

### Output

```rust
enum RuleOutput {
    Yield(YieldClause),
    Derive(DeriveClause),
}

struct YieldClause { items: Vec<LocyYieldItem> }
struct LocyYieldItem { is_key: bool, is_prob: bool, expr: Expr, alias: Option<String> }

enum DeriveClause {
    Patterns(Vec<DerivePattern>),
    Merge(String, String),
}

struct DerivePattern {
    direction: Direction,
    source: DeriveNodeSpec,
    edge: DeriveEdgeSpec,
    target: DeriveNodeSpec,
}

struct DeriveNodeSpec { is_new: bool, variable: String, labels: Vec<String>, properties: Option<Expr> }
struct DeriveEdgeSpec { edge_type: String, properties: Option<Expr> }
```

### Commands

```rust
struct GoalQuery { rule_name: QualifiedName, where_expr: Option<Expr>, return_clause: Option<ReturnClause> }
struct DeriveCommand { rule_name: QualifiedName, where_expr: Option<Expr> }
struct AssumeBlock { mutations: Vec<Clause>, body: Vec<LocyStatement> }
struct AbduceQuery { negated: bool, rule_name: QualifiedName, where_expr: Option<Expr>, return_clause: Option<ReturnClause> }
struct ExplainRule { rule_name: QualifiedName, where_expr: Option<Expr>, return_clause: Option<ReturnClause> }
```

---

## Appendix C: Crate Map

| Crate | Role | Key Files |
|-------|------|-----------|
| `uni-cypher` | Grammar (cypher.pest + locy.pest), AST types, parser | `src/grammar/locy.pest`, `src/locy_ast.rs`, `src/grammar/locy_parser.rs`, `src/grammar/locy_walker.rs` |
| `uni-locy` | Compiler pipeline, types, config, result types, errors | `src/compiler/mod.rs`, `src/compiler/stratify.rs`, `src/compiler/typecheck.rs`, `src/config.rs`, `src/types.rs`, `src/result.rs` |
| `uni-query` | Runtime execution (fixpoint, fold, generators, BDD, explain, assume, abduce) | `src/query/df_graph/locy_fixpoint.rs`, `locy_fold.rs`, `locy_bdd.rs`, `locy_planner.rs`, `locy_program.rs`, `locy_explain.rs`, `locy_assume.rs`, `locy_abduce.rs` |
| `uni` | Public API surface (Session, Transaction, builders, RuleRegistry) | `src/api/locy_builder.rs`, `src/api/impl_locy.rs`, `src/api/rule_registry.rs` |
| `uni-locy-tck` | Feature-level conformance tests | `tck/features/*.feature` |
| `uni-db` (Python) | PyO3 bindings for all Locy API | `bindings/uni-db/` |

---

## Appendix D: TCK Coverage Map

**76 feature files, 586 scenarios** covering all Locy features.

### Core Evaluation

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `evaluate/NonRecursive.feature` | 4 | Basic YIELD rules, WHERE filters, multiple rules |
| `evaluate/TransitiveClosure.feature` | 2 | Recursive IS-ref chains |
| `evaluate/MultiStratum.feature` | 3 | Cross-stratum fact injection |
| `evaluate/YieldValueColumns.feature` | 7 | YIELD schema, value columns |
| `evaluate/ParameterBinding.feature` | 5 | `$param` references in rules |
| `evaluate/ErrorConditions.feature` | 8 | Compilation/runtime error cases |
| `evaluate/AlongWithIsRef.feature` | 3 | ALONG + IS-ref combinations |
| `evaluate/CypherFunctions.feature` | 9 | Built-in function evaluation |
| `rules/BasicRules.feature` | 6 | Base + recursive rules |
| `rules/RecursiveRules.feature` | 3 | Fixpoint iteration |

### Aggregation & Selection

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `fold/Aggregation.feature` | 12 | FOLD (SUM, MAX, MIN, COUNT, AVG) |
| `bestby/OptimizedSelection.feature` | 6 | BEST BY (group-by + selection) |
| `priority/PrioritizedRules.feature` | 5 | PRIORITY clause semantics |
| `along/PathCarriedValues.feature` | 10 | ALONG for path-carried aggregation |

### Probabilistic

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `monotonic/MonotonicAggregation.feature` | 36 | MSUM, MMAX, MMIN, MCOUNT, MNOR, MPROD |
| `monotonic/ProbabilisticComplement.feature` | 19 | PROB + IS NOT complement |
| `monotonic/SharedProofDetection.feature` | 6 | Shared-proof dependency warnings |
| `monotonic/ExactProbability.feature` | 17 | BDD-based exact probability |
| `monotonic/ProbabilisticStress.feature` | 10 | Large-scale probabilistic correctness |
| `monotonic/TopKProofs.feature` | 6 | Top-K proof filtering |

### Commands

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `query/GoalDirected.feature` | 9 | QUERY command execution |
| `explain/ProofTraces.feature` | 3 | EXPLAIN with proof tree derivations |
| `assume/Hypothetical.feature` | 6 | ASSUME fork/restore semantics |
| `assume/AssumeBodyResults.feature` | 3 | One result per body command, nested ASSUME results, `derived` |
| `abduce/AbductiveReasoning.feature` | 4 | ABDUCE with explanations |

### Mutation & Visibility

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `derive/DeriveEdges.feature` | 9 | DERIVE edge creation |
| `derive/DeriveVisibility.feature` | 7 | DERIVE visibility to trailing Cypher |
| `derive/CommandSequencing.feature` | 5 | Top-level commands read the state earlier commands left |

### Negation & Stratification

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `negation/StratifiedNegation.feature` | 9 | IS NOT negation, stratification |
| `compile/Stratification.feature` | 6 | Compile-level stratification |

### Module System & Lexical

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `modules/ModuleComposition.feature` | 8 | Multi-program module loading |
| `lexical/ReservedKeywords.feature` | 18 | Lexical restrictions |

### Feature Combinations

| Feature File | Scenarios | Coverage |
|-------------|-----------|----------|
| `combinations/AssumeAbduce.feature` | 3 | ASSUME + ABDUCE together |
| `combinations/PathCombinations.feature` | 5 | ALONG + BEST BY + recursion |
| `combinations/SimilarToAbduceAssume.feature` | 5 | similar_to + hypothetical reasoning |
| `combinations/SimilarToProbability.feature` | 6 | similar_to + probabilistic rules |
| `combinations/ProbAbduceAssume.feature` | 6 | Probabilistic + ABDUCE + ASSUME |
| `combinations/ExplainCombinations.feature` | 6 | EXPLAIN + probabilistic + similarity |
| `combinations/TripleCombinations.feature` | 5 | Three-way feature combinations |

---

*Locy: The Complete Reference — Version 1.0*
*Generated from Uni DB codebase analysis*
