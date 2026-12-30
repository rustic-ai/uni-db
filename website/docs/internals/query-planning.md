# Query Planning

This document describes how Uni transforms Cypher queries into optimized physical execution plans. The query planner is responsible for parsing, semantic analysis, optimization, and code generation.

The parser and the AST are in `crates/uni-cypher`, the logical planner in `crates/uni-query/src/query/planner.rs`, and the physical planner, `HybridPhysicalPlanner`, in `df_planner.rs`. DataFusion executes the plan. Listings on this page are abridged: the real types have more variants and fields.

## Planning Pipeline Overview

```mermaid
flowchart TB
    Query["Cypher Query"]
    Parser["Parser<br/><i>Cypher → AST</i>"]
    Rewriter["Rewriter<br/><i>Function → Predicate<br/>(compile-time optimization)</i>"]
    Planner["QueryPlanner<br/><i>AST → Logical Plan<br/>(names and types checked,<br/>predicates placed)</i>"]
    PhysicalPlanner["Physical Planner<br/><i>Logical Plan → Physical Plan</i>"]
    Executor["Executor<br/><i>Physical Plan → Results</i>"]

    Query --> Parser --> Rewriter --> Planner --> PhysicalPlanner --> Executor
```

---

## Phase 1: Parsing

The parser transforms Cypher text into an Abstract Syntax Tree (AST).

### Parser Architecture

Uni's parser is a [pest](https://pest.rs) PEG grammar — `crates/uni-cypher/src/grammar/cypher.pest`, extended for Locy by `locy.pest`. There is no hand-written lexer or token stream: pest derives the parser from the grammar, and `crates/uni-cypher` walks the resulting parse tree into the AST.

### AST Structure

The types are in `crates/uni-cypher/src/ast.rs`:

```rust
pub enum Query {
    Single(Statement),
    Union { left: Box<Query>, right: Box<Query>, all: bool },
    Schema(Box<SchemaCommand>),
    Explain(Box<Query>),
    /// VERSION / TIMESTAMP AS OF
    TimeTravel { query: Box<Query>, spec: TimeTravelSpec },
}

/// A statement is its clauses in the order they are written.
pub struct Statement {
    pub clauses: Vec<Clause>,
}

pub enum Clause {
    Match(MatchClause), Create(CreateClause), Merge(MergeClause),
    With(WithClause), WithRecursive(WithRecursiveClause), Unwind(UnwindClause),
    Return(ReturnClause), Delete(DeleteClause), Set(SetClause),
    Remove(RemoveClause), Call(CallClause), Foreach(ForeachClause),
}

pub struct MatchClause {
    pub optional: bool,
    pub pattern: Pattern,
    pub where_clause: Option<Expr>,
    pub for_update: bool,
}

pub struct Pattern {
    pub paths: Vec<PathPattern>,
}

pub struct NodePattern {
    pub variable: Option<String>,
    pub labels: LabelExpr,
    pub properties: Option<Expr>,
    pub where_clause: Option<Expr>,
}
```

### Example Parse

<!-- doc-run: setup
import uni_db

db = uni_db.Uni.in_memory()
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (:Paper {title: 'A', year: 2021})-[:CITES]->(:Paper {title: 'B', year: 2019})")
    tx.commit()
-->
<!-- doc-run: cypher -->
```cypher
MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE p.year > 2020
RETURN p.title, cited.title
```

is a `Statement` of two clauses:

```
Match
  pattern: (p:Paper)  -[:CITES]->  (cited:Paper)
  where_clause: BinaryOp { left: Property(Variable("p"), "year"), op: Gt, right: Literal(Integer(2020)) }
Return
  items: Property(Variable("p"), "title"), Property(Variable("cited"), "title")
```

---

## Phase 2: Query Rewriting

Before semantic analysis and logical planning, Uni applies compile-time query rewrites to transform function calls into equivalent predicate expressions.

### Rewriter Architecture

The query rewriter operates on the AST produced by the parser:

```rust
// crates/uni-query/src/query/planner.rs (abridged). `crate::query::rewrite`
// re-exports `uni_query_functions::rewrite`, where the rewriter lives.
fn plan_with_scope_unresolved(
    &self,
    query: Query,
    vars: Vec<VariableInfo>,
) -> Result<LogicalPlan> {
    // Apply query rewrites before planning
    let rewritten_query = crate::query::rewrite::rewrite_query(query)?;
    // Function-call rewrite via ReplacementScanProvider
    let rewritten_query = self.rewrite_function_calls_in_query(rewritten_query)?;
    // ... rest of planning
}
```

### Rewrite Rules

Rules implement the `RewriteRule` trait:

```rust
pub trait RewriteRule: Send + Sync {
    fn function_name(&self) -> &str;
    fn validate_args(&self, args: &[Expr]) -> Result<(), RewriteError>;
    fn rewrite(&self, args: Vec<Expr>, ctx: &RewriteContext) -> Result<Expr, RewriteError>;
}
```

### Example Rewrite

```cypher
// Original query with temporal function
MATCH (p)-[e:EMPLOYED_BY]->(c)
WHERE uni.temporal.validAt(e, 'start', 'end', datetime('2021-06-15'))
RETURN c.name

// Rewritten to predicates (automatic)
MATCH (p)-[e:EMPLOYED_BY]->(c)
WHERE e.start <= datetime('2021-06-15')
  AND (e.end IS NULL OR e.end > datetime('2021-06-15'))
RETURN c.name
```

The comparisons run over whole Arrow columns. On a relationship, as here, a filter above the traversal applies them: relationship predicates are not pushed to storage and relationship properties have no index. On a node they can be pushed into the scan and served by a scalar index.

### Built-in Rewrites

| Function | Rewrite |
|----------|---------|
| `uni.temporal.validAt(e, 'start', 'end', ts)` | `e.start <= ts AND (e.end IS NULL OR e.end > ts)` (half-open `[start, end)`) |
| `uni.temporal.isOngoing(e, 'end')` | `e.end IS NULL` |
| `uni.temporal.precedes(e, 'end', ts)` | `e.end < ts` |

See [Query Rewriting](query-rewriting.md) for detailed documentation.

---

## Phase 3: Semantic Analysis

There is no separate analyzer. `QueryPlanner` walks the clauses in order and keeps the variables in scope, each a `VariableInfo` with its name and kind (node, relationship, path or scalar). While it builds the plan it refuses what cannot run: a name that is not in scope, a name used as two kinds, a wrong number of arguments, an aggregate where none is allowed.

Types come from the schema where a property is declared. A property that is not declared has no type until its value is read: it is a Cypher value, and an operator that cannot take it fails for that row.

---

## Phase 4: Logical Plan

The logical plan represents the query as a tree of relational-style operators.

### Logical Operators

`LogicalPlan` is a real enum, `crates/uni-query/src/query/planner.rs`, with
about seventy variants. The core relational and graph ones (abridged; the
real variants carry more fields):

```rust
pub enum LogicalPlan {
    /// Scan vertices of a declared label
    Scan {
        label_id: u16,
        labels: Vec<String>,
        variable: String,
        filter: Option<Expr>,
        optional: bool,
    },

    /// Expand edges from `source_variable` (single hop or variable-length)
    Traverse {
        input: Box<LogicalPlan>,
        edge_type_ids: Vec<u32>,
        direction: Direction,
        source_variable: String,
        target_variable: String,
        step_variable: Option<String>,
        min_hops: usize,
        max_hops: usize,
        optional: bool,
        edge_filter_expr: Option<Expr>,
        // ... target label, path variable, QPP steps, path mode, ...
    },

    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
        optional_variables: HashSet<String>,
    },

    Project {
        input: Box<LogicalPlan>,
        projections: Vec<(Expr, Option<String>)>,
    },

    Aggregate {
        input: Box<LogicalPlan>,
        group_by: Vec<Expr>,
        aggregates: Vec<Expr>,
    },

    Sort {
        input: Box<LogicalPlan>,
        order_by: Vec<SortItem>,
    },

    /// SKIP / LIMIT
    Limit {
        input: Box<LogicalPlan>,
        skip: Option<CountExpr>,
        fetch: Option<CountExpr>,
    },

    /// Vector top-K search (`k` sized from a directly fed LIMIT when present)
    VectorKnn {
        label_id: u16,
        variable: String,
        property: String,
        query: Expr,
        k: Option<usize>,
        optional: bool,
    },

    /// Cartesian product of disconnected patterns
    CrossJoin {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
    },

    // ... Union, ScanAll, ScanMainByLabels, TraverseMainByType, Unwind,
    // Distinct, Window, Apply, SubqueryCall, SubqueryJoin, ProcedureCall,
    // ShortestPath, AllShortestPaths, QuantifiedPattern, the write clauses
    // (Create, Merge, Set, Remove, Delete, Foreach), DDL and admin commands,
    // fork fusion (FusedIndexScan, FusedIndexScanWrapped) and the Locy
    // operators (LocyProgram, LocyFold, LocyBestBy, LocyDerivedScan, ...).
}
```

### Example Logical Plan

Query:
```cypher
MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE p.year > 2020
RETURN p.title, COUNT(cited) AS citation_count
ORDER BY citation_count DESC
LIMIT 10
```

Logical Plan:
```
Limit(10)
  └── Sort(citation_count DESC)
        └── Aggregate(GROUP BY p, COUNT(cited))
              └── Filter(p.year > 2020)
                    └── Traverse(CITES, OUT, p → cited)
                          └── Scan(:Paper AS p)
```

---

## Phase 5: Optimization and Physical Planning

Uni does not implement a cost-based optimizer, and it does not run DataFusion's
optimizer either. The Cypher and Locy front-ends lower into Uni's own logical
plan, and Uni builds the DataFusion physical `ExecutionPlan` tree itself:

- `crates/uni-query/src/query/planner.rs` builds the logical plan from the AST
  and applies Uni-specific rewrites (for example fork-local index fusion, see
  `rewrite_for_fork_fusion`).
- `crates/uni-query/src/query/df_planner.rs` provides `HybridPhysicalPlanner`.
  It runs two logical pre-passes — `decorrelate`
  (`crates/uni-query/src/query/decorrelate.rs`, correlated subqueries planned as
  joins) and `merge_unwind_in_filters` — then constructs the physical operator
  tree by hand (scans, joins, filters, projections, sorts, and the graph
  operators). Predicate pushdown into scans and join selection are decisions
  this planner makes as it builds the tree.
- `HybridPhysicalPlanner::finish_physical` then rewrites every finished physical
  plan (the statement plan and each execution-time sub-plan: correlated
  subquery bodies, Locy clause bodies; PROFILE too; and EXPLAIN's, which builds
  the physical plan to refuse what running would refuse, then drops it and shows
  the logical plan, so the rules run there but do not change its output): first the physical
  optimizer rules registered by plugins, in ascending precedence; then deadline
  guards (`deadline_guard::insert_deadline_guards`,
  `crates/uni-query/src/query/df_graph/deadline_guard.rs`); then fetch pushdown
  into sorts (`df_graph::fetch_pushdown`,
  `crates/uni-query/src/query/df_graph/fetch_pushdown.rs`).
- No DataFusion logical or physical optimizer pass runs (`create_physical_plan`
  and `SessionState::optimize` are never called). DataFusion's physical planner
  is used only to compile expressions (`create_physical_expr`).

Uni-specific physical operators exist only where DataFusion has no equivalent —
graph expansion, vector/FTS retrieval, and the Locy fixpoint runtime. Those live
alongside the planner in `crates/uni-query/src/query/df_graph/`.

To see the plan a query actually produces, use `EXPLAIN` (below) rather than
reasoning from a documented rule list.

## EXPLAIN Output

Use EXPLAIN to view query plans:

```bash
uni query "EXPLAIN MATCH (p:Paper) WHERE p.year > 2020 RETURN p.title" --path ./storage
```

`EXPLAIN` returns one row with a `plan` column holding the debug-formatted
logical plan (it does not run the query):

```
Project {
    input: Scan {
        label_id: 1,
        labels: [
            "Paper",
        ],
        variable: "p",
        filter: Some(
            BinaryOp {
                left: Property(Variable("p"), "year"),
                op: Gt,
                right: Literal(Integer(2020)),
            },
        ),
        optional: false,
    },
    projections: [
        (Property(Variable("p"), "title"), Some("p.title")),
    ],
}
```

(abridged: the real dump puts every nested value on its own line).

From Rust, `session.query_with(cypher).explain()` returns an `ExplainOutput`
with the same plan text plus index and cost information:

```rust
let explain = session
    .query_with("MATCH (p:Paper) WHERE p.year > 2020 RETURN p.title")
    .explain()
    .await?;
println!("{}", explain.plan_text);        // debug-formatted logical plan
for usage in &explain.index_usage {       // label_or_type, property, index_type, used, reason
    println!("{usage:?}");
}
println!("{:?}", explain.cost_estimates); // estimated_rows, estimated_cost
for warning in &explain.warnings {        // see "EXPLAIN warnings" below
    println!("{warning}");
}
// explain.suggestions: suggested indexes
```

### EXPLAIN warnings

`explain.warnings` lists what the planner could not do for this query:

- `rewrite declined [code]: …` — an optimizer rewrite that was tried and
  declined, with a stable reason code. The common one is a correlated subquery
  the planner could not turn into a join (`decorrelate.correlated_predicate`,
  `decorrelate.variable_length`, …): it still runs, once per outer row.
- `No index available for filter on Label.prop, using full scan` — a filtered,
  declared property that no scalar index covers.
- `Index 'name' on label 'Label' is unavailable: index status is BUILDING` —
  the only index covering a filtered property is not online yet.

`plan_text` shows the plan as it will run, including the `SubqueryJoin` a
correlated subquery became. PROFILE's embedded `explain.warnings` also lists
rewrites declined during physical planning (`hash_join.*`, `vid_lookup.*`,
`property_lookup.*`, `exists_join.*`, `edge_source.*`), which EXPLAIN alone
does not plan far enough to see. Every query reports the same declines, counted
per reason, in `metrics().rewrites_declined` and
`metrics().rewrites_declined_by_reason`.

## Correlated subqueries

A correlated `EXISTS { }`, `COUNT { }`, `COLLECT { }` or `CALL { WITH … }`
whose body is one `MATCH` tied to the outer row only through a bare outer node
(`(i)-[r:R]->(t)`) or through `body_expr = outer_expr` conditions is planned
once and joined to the outer rows (`SubqueryJoinExec`), instead of being
planned and executed once per outer row. `metrics().subquery_executions` reads
0 for such a query; a subquery that still runs per row counts one execution
per outer row there, and EXPLAIN says why it was not joined.

---

## Configuration

There is no `PlannerConfig` type. Execution tuning lives on `UniConfig` (the
serializable instance config). The executor builds DataFusion's `SessionConfig`
from it (`datafusion_session_config`: target partitions from `parallelism`, and
batch size when `execution_batch_size` is set), and query memory is a per-query
memory pool sized from `UniConfig::max_query_memory`.

See [Configuration](../reference/configuration.md) for the knobs Uni actually
exposes.

---

## Next Steps

- [Vectorized Execution](vectorized-execution.md) — How physical plans execute
- [Storage Engine](storage-engine.md) — Data persistence layer
- [Benchmarks](benchmarks.md) — Query performance measurements
