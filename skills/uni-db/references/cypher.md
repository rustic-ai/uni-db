# Cypher Reference (Uni DB)

Condensed syntax reference for the OpenCypher dialect supported by Uni DB.

---

## 1. Clause Reference

One call runs one statement: there is no `;`. A statement ends with `RETURN`, with a writing clause (`CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `FOREACH`) or with `CALL`; one that ends in `MATCH`, `UNWIND` or `WITH` is refused. After `RETURN` come only `ORDER BY`, `SKIP`, `LIMIT`, `UNION` and the time-travel clause (section 8): any other clause after it is a syntax error, so use `WITH` to go on. A blank line in the code blocks below separates statements that are run one by one.

### MATCH

```cypher
MATCH (n:Person {name: 'Alice'})-[r:KNOWS]->(m:Person)
WHERE m.age > 30
RETURN m.name, r.since
```

Finds subgraphs matching a pattern. Inline property filters `{prop: val}` are equivalent to WHERE.

```cypher
MATCH (a:Person)-[:KNOWS]->(b:Person)-[:WORKS_AT]->(c:Company)
RETURN a.name, c.name
```

### OPTIONAL MATCH

Left-outer-join semantics -- unmatched variables become `null` instead of eliminating the row.

```cypher
MATCH (p:Person)
OPTIONAL MATCH (p)-[:KNOWS]->(friend:Person)
RETURN p.name, friend.name
```

### CREATE

```cypher
CREATE (n:Person {name: 'Alice', age: 30})

CREATE (a:Person {name: 'Bob'})-[:KNOWS {since: 2020}]->(b:Person {name: 'Carol'})
```

Each expression creates a NEW node/edge. Use variable binding to reference the same node across patterns.

```cypher
MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'})
CREATE (a)-[:KNOWS {since: 2023}]->(b)
```

### MERGE

Upsert -- create if not exists, update if exists.

```cypher
MERGE (n:Person {name: 'Alice'})
ON CREATE SET n.created = datetime()
ON MATCH SET n.last_seen = datetime()
RETURN n
```

### WITH

Intermediate result projection -- acts as a pipeline stage. Non-aggregated columns become implicit GROUP BY keys.

```cypher
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)
WITH a, COUNT(p) AS paper_count
WHERE paper_count > 5
RETURN a.name, paper_count
```

### WITH RECURSIVE

```cypher
WITH RECURSIVE reachable AS (
    MATCH (n:Person {name: 'Alice'}) RETURN n
    UNION
    MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a IN reachable RETURN b
)
MATCH (m:Person) WHERE m IN reachable RETURN m.name AS name ORDER BY name
```

The CTE name takes no column list (`WITH RECURSIVE name AS (anchor UNION recursive)`); refer to the CTE with `x IN name`.

### RETURN

```cypher
MATCH (n:Person) RETURN n.name, n.age            // Columns

MATCH (n:Person) RETURN n.name AS person_name    // Aliases

MATCH (n:Person) RETURN DISTINCT n.city          // Deduplicate

MATCH (n:Person) RETURN n ORDER BY n.age DESC    // Ordering

MATCH (n:Person) RETURN n SKIP 20 LIMIT 10       // Pagination

MATCH (n:Person) RETURN count(*) AS total        // Aggregation
```

### WHERE

```cypher
MATCH (n:Person) WHERE n.age > 25 AND n.active = true RETURN n

MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n           // also: CONTAINS, ENDS WITH

MATCH (n:Person) WHERE n.name =~ '.*lice.*' RETURN n             // Regex (Rust regex engine)

MATCH (n:Person) WHERE n.name IN ['Alice', 'Bob'] RETURN n

MATCH (n:Person) WHERE n.email IS NOT NULL RETURN n

MATCH (n:Person) WHERE exists(n.email) RETURN n                  // same test; exists() takes one property only

MATCH (n) WHERE n IS :Admin|Owner RETURN n                        // label test (one label or a disjunction)

MATCH (n:Person) WHERE EXISTS { MATCH (n)-[:KNOWS]->() } RETURN n
```

`exists((n)-[:KNOWS]->())` (a pattern inside the function form) is not openCypher 9 and is a parse error; use `EXISTS { ... }` or the bare pattern predicate `WHERE (n)-[:KNOWS]->()`.

### UNWIND

Expand a list into rows.

```cypher
UNWIND $names AS name
MATCH (n:Person {name: name}) RETURN n
```

### DELETE / DETACH DELETE

```cypher
MATCH (n:Person {name: 'Alice'}) DELETE n              // Must have no edges

MATCH (n:Person {name: 'Alice'}) DETACH DELETE n       // Removes all edges first
```

### SET / REMOVE

```cypher
MATCH (n:Person {name: 'Alice'}) SET n.age = 31, n.updated = datetime()   // Set properties

MATCH (n:Person {name: 'Alice'}) SET n = {name: 'Alice', age: 30}          // Replace ALL properties

MATCH (n:Person {name: 'Alice'}) SET n += {city: 'NY', verified: true}     // Merge properties (upsert keys)

MATCH (n:Person {name: 'Alice'}) SET n:Employee                             // Add label

MATCH (n:Person {name: 'Alice'}) REMOVE n.temporary_field                   // Remove property (sets to null)

MATCH (n:Person {name: 'Alice'}) REMOVE n:Employee                          // Remove label
```

### CALL ... YIELD

```cypher
CALL uni.vector.query('Document', 'embedding', $query_vector, 10)
YIELD node, score
RETURN node.title, score
```

### UNION / UNION ALL

```cypher
MATCH (n:Person) RETURN n.name AS name
UNION                                   // Removes duplicates
MATCH (n:Company) RETURN n.name AS name

MATCH (n:Person) RETURN n.name
UNION ALL                               // Keeps duplicates
MATCH (n:Company) RETURN n.name
```

### Subqueries, FOREACH, Row Locks

```cypher
// CALL { } subquery (body may combine statements with UNION / UNION ALL)
MATCH (p:Person)
CALL { WITH p MATCH (p)-[:KNOWS]->(f) RETURN count(f) AS friends }
RETURN p.name, friends

// COUNT { } / COLLECT { } / EXISTS { } subquery expressions
MATCH (p:Person)
RETURN p.name,
       COUNT { (p)-[:KNOWS]->() } AS degree,
       COLLECT { MATCH (p)-[:KNOWS]->(f) RETURN f.name } AS friend_names

// FOREACH: body holds update clauses only (CREATE, MERGE, SET, REMOVE, DELETE, nested FOREACH)
MATCH (p:Person {name: 'Alice'})
FOREACH (t IN ['a', 'b'] | CREATE (p)-[:TAGGED]->(:Tag {name: t}))

// FOR UPDATE: per-key row locks on the matched nodes, held until commit (needs SSI; no-op otherwise)
MATCH (c:Counter {id: 'x'}) FOR UPDATE
SET c.n = c.n + 1
```

---

## 2. Pattern Syntax

### Node Patterns

```cypher
MATCH (n) RETURN *                    // Any node, bound to variable n

MATCH (n:Person) RETURN *             // Node with label

MATCH (n:Person:Employee) RETURN *    // Multiple labels

MATCH (n {name: 'Alice'}) RETURN *    // Property filter

MATCH () RETURN count(*)              // Anonymous node (RETURN * needs a variable)
```

### Edge Patterns

```cypher
MATCH (a)-[r]->(b) RETURN r                 // Outgoing

MATCH (a)<-[r]-(b) RETURN r                 // Incoming

MATCH (a)-[r]-(b) RETURN r                  // Undirected

MATCH (a)-[r:KNOWS]->(b) RETURN r           // Typed

MATCH (a)-[r:KNOWS|FRIEND_OF]->(b) RETURN r // Multiple types (OR)

MATCH (a)-[r:KNOWS {since: 2020}]->(b) RETURN r // With properties
```

### Variable-Length Paths

| Syntax | Meaning |
|---|---|
| `[*1..3]` | 1 to 3 hops |
| `[*2]` | Exactly 2 hops |
| `[*]` or `[*1..]` | No written upper bound — **the planner supplies 100 hops**; truncating there returns a warning that results are incomplete |
| `[*..5]` | 1 to 5 hops |
| `[*3..]` | At least 3 hops, up to the 100-hop default |
| `[*0..]` | Zero or more (source may equal target) |

**Cost model — the single most useful thing to know about these patterns.**
A variable-length pattern runs a graph search, and *then*, only if the query
binds a path variable, expands that search into individual paths. Search cost
tracks edges explored; expansion cost tracks the number of distinct paths, which
grows combinatorially with the hop bound on a graph with cycles.

```cypher
// Expensive: materialises every distinct path
MATCH p = (a:Company {id: 'X'})-[:OWNS*1..6]->(b:Company) RETURN p

// Cheap: identical search, no expansion
MATCH (a:Company {id: 'X'})-[:OWNS*1..6]->(b:Company) RETURN DISTINCT b
```

When paths are genuinely needed:
- `shortestPath` stops at the first path found.
- A `LIMIT` **stops the expansion** rather than trimming its output, so a small
  limit costs little. The graph search still runs in full (a floor under the
  query time), and the limit applies one batch (8192 rows) at a time — so any
  limit up to 8192 costs the same as `LIMIT 1`.
- An unbounded `[*]` with no `LIMIT` and a path variable is unbounded work over
  a cyclic graph, and will hit `query_timeout` or `max_query_memory`.

### Quantified Path Patterns

A parenthesized pattern may carry a quantifier `+`, `*`, `{n}` or `{min,max}`:

```cypher
MATCH (a:Person {name: 'Alice'}) ((x)-[:KNOWS]->(y)){1,3} (b)
WHERE b.age > 30
RETURN b.name
```

A pattern whose inside names variables (`x`, `y` above) needs a declared relationship type (`CREATE EDGE TYPE KNOWS FROM Person TO Person`); over an undeclared one, leave the inner nodes and relationship unnamed.

A `WHERE` inside the parentheses (`((x)-[:KNOWS]->(y) WHERE y.age > 30){1,3}`) is not supported yet: the parser rejects it with an error rather than ignore the predicate. Filter in the enclosing `WHERE` instead, as above; note that this tests the end node `b` only, not every hop.

### Path Patterns

```cypher
// Named path
MATCH p = (a)-[:KNOWS*]->(b)
RETURN nodes(p), relationships(p), length(p)

// Shortest path
MATCH p = shortestPath((a:Person)-[:KNOWS*]-(b:Person))
WHERE a.name = 'Alice' AND b.name = 'Bob'
RETURN p

// To every node reached: an end needs no label
MATCH p = shortestPath((a:Person {name: 'Alice'})-[*]->(b))
RETURN b, length(p)

// All shortest paths
MATCH p = allShortestPaths((a:Person)-[:KNOWS*]-(b:Person))
RETURN p
```

### Comprehensions & Projections

```cypher
// Pattern comprehension
MATCH (a:Person) RETURN [(a)-[:KNOWS]->(b) WHERE b.age > 25 | b.name] AS friends_over_25

// List comprehension
RETURN [x IN range(1, 10) WHERE x % 2 = 0 | x * x] AS even_squares

// Map projection
MATCH (n:Person) RETURN n{.name, .age, city: n.address.city} AS person_data
```

---

## 3. Operators & Expressions

| Category | Operators |
|---|---|
| **Arithmetic** | `+`, `-`, `*`, `/`, `%`, `^` |
| **Comparison** | `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=` |
| **Logical** | `AND`, `OR`, `XOR`, `NOT` |
| **String** | `CONTAINS`, `STARTS WITH`, `ENDS WITH`, `=~` (regex) |
| **List** | `IN`; negate with `NOT x IN [...]` (`x NOT IN` is not supported) |
| **Null** | `IS NULL`, `IS NOT NULL` |

### CASE Expression

```cypher
// Simple form
MATCH (n:Person) RETURN CASE n.status WHEN 'active' THEN 'Active' WHEN 'inactive' THEN 'Inactive' ELSE 'Unknown' END AS label

// Searched form
MATCH (n:Person) RETURN CASE WHEN n.age < 18 THEN 'Minor' WHEN n.age < 65 THEN 'Adult' ELSE 'Senior' END AS label
```

### Quantifiers

`ALL(x IN list WHERE pred)`, `ANY(...)`, `SINGLE(...)`, `NONE(...)`

### REDUCE

```cypher
MATCH (n) RETURN REDUCE(total = 0, x IN n.scores | total + x) AS sum
```

### Parameters

`$name` syntax prevents injection and enables plan caching. Session variables: `$session.tenant_id` (set via `session.params().set("tenant_id", "val")`; also read in the session's transactions and prepared statements, each statement with the values set when it starts).

---

## 4. Built-in Functions

### Aggregation Functions

| Function | Description |
|---|---|
| `count(expr)` / `count(*)` | Count rows; supports `count(DISTINCT x)` |
| `sum(expr)` | Sum numeric values |
| `avg(expr)` | Average |
| `min(expr)` / `max(expr)` | Minimum / Maximum |
| `collect(expr)` | Collect into list; supports `collect(DISTINCT x)` |
| `percentileDisc(expr, p)` | Discrete percentile |
| `percentileCont(expr, p)` | Continuous percentile |

Non-aggregated columns in RETURN become implicit GROUP BY keys.

### Graph Introspection

| Function | Returns | Description |
|---|---|---|
| `id(node_or_rel)` | Integer (Int64) | Internal VID or EID |
| `created_at(node_or_rel)` | DateTime (UTC, ns) | First-insert timestamp. Read-only, system-managed; never changes after creation. |
| `updated_at(node_or_rel)` | DateTime (UTC, ns) | Most-recent write-touch timestamp. Bumps on any CREATE/SET/MERGE that targets the row, including same-value writes. |
| `type(rel)` | String | Edge type name |
| `labels(node)` | List | Node labels |
| `keys(map)` | List | Map keys / property names |
| `properties(node)` | Map | All properties as a map |
| `nodes(path)` | List | Vertices in a path |
| `relationships(path)` | List | Edges in a path |
| `startNode(rel)` | Node | Source vertex |
| `endNode(rel)` | Node | Destination vertex |
| `length(path)` | Integer | Number of relationships in path |

### String Functions

| Function | Description |
|---|---|
| `toString(x)` | Convert to string |
| `toLower(s)` / `lower(s)` | Lowercase |
| `toUpper(s)` / `upper(s)` | Uppercase |
| `trim(s)` / `ltrim(s)` / `rtrim(s)` | Trim whitespace |
| `left(s, n)` / `right(s, n)` | First/last n characters |
| `substring(s, start, [len])` | Substring |
| `replace(s, from, to)` | Replace occurrences |
| `split(s, delim)` | Split into list |
| `lpad(s, len, [pad])` / `rpad(s, len, [pad])` | Pad to length |
| `reverse(s)` | Reverse string |
| `size(s)` | String length |

### Math Functions

| Function | Description |
|---|---|
| `abs(x)`, `ceil(x)`, `floor(x)`, `round(x)` | Rounding / absolute |
| `sqrt(x)`, `exp(x)`, `log(x)`, `log10(x)` | Roots and logarithms |
| `x ^ y`, `pow(x, y)` / `power(x, y)` | Exponentiation of any numbers, always a float, e.g. `2 ^ 3`, `pow(2, 3)` = `8.0` |
| `sign(x)` | -1, 0, or 1 |
| `rand()` | Random float in [0, 1) |
| `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2` | Trigonometric |

### Collection Functions

| Function | Description |
|---|---|
| `size(list)` | List length |
| `head(list)` / `last(list)` | First / last element |
| `tail(list)` | All except first |
| `reverse(list)` | Reverse order |
| `range(start, end, [step])` | Integer range |
| `coalesce(a, b, ...)` | First non-null value |
| `nullif(a, b)` | Return null if a = b |

### Type Conversion

| Function | Description |
|---|---|
| `toInteger(x)` | Convert to integer |
| `toFloat(x)` | Convert to float |
| `toBoolean(x)` | Convert to boolean |
| `toString(x)` | Convert to string |

### Temporal Functions

**Constructors:** `date()`, `time()`, `localtime()`, `datetime()`, `localdatetime()`, `duration()`, `btic()`

**Component maps:** a date is one set: `{year, month, day}`, `{year, week, dayOfWeek}`, `{year, quarter, dayOfQuarter}` or `{year, ordinalDay}`; a time is `hour`, `minute`, `second`, then `millisecond`/`microsecond`/`nanosecond`. A smaller component without its larger one (`{year, day}`, `{minute}`), two date sets in one map, or a `localdatetime`/`datetime` time part without a whole day (`{year, hour}`) is an `InvalidArgument` error. A projected `date:`/`time:`/`datetime:` value supplies the omitted components (`date({date: d, day: 28})`).

**Clock functions:** `datetime.transaction()`, `datetime.statement()`, `datetime.realtime()`

**Epoch:** `datetime.fromepoch(seconds)`, `datetime.fromepochmillis(millis)`

**Duration:** `duration.between(start, end)`, `duration.inMonths()`, `duration.inDays()`, `duration.inSeconds()`

**Temporal property accessors:** `.year`, `.month`, `.day`, `.hour`, `.minute`, `.second`, `.timezone`, on a temporal value: `n.born.year`. On a node, `n.year` is the property `year`.

**Writing:** a `DATE`, `TIME` or `DATETIME` property takes a value of its type (`date('2024-01-31')`, or the Python / Rust value as a parameter); a number is a type error. A `TIMESTAMP` property also takes an integer, which it reads as nanoseconds since 1970-01-01 UTC.

### Temporal Validity

```cypher
MATCH (e:Event) WHERE uni.temporal.validAt(e, 'valid_from', 'valid_to', datetime($time)) RETURN e  // half-open interval

MATCH (e:Event) WHERE e VALID_AT datetime('2024-06-15T12:00:00Z') RETURN e                          // macro shorthand

MATCH (e:Event) WHERE e VALID_AT(datetime($t), 'start_date', 'end_date') RETURN e                   // custom props
```

The property names are literal strings, not parameters or expressions.

### BTIC Temporal Intervals

BTIC encodes half-open time intervals `[lo, hi)` as a single 24-byte property with per-bound granularity and certainty.

**Literal formats:** `btic('1985')` (year), `btic('1985-03')` (month), `btic('1939/1945')` (range), `btic('~1985')` (approximate), `btic('2020-03/')` (ongoing), `btic('/')` (unbounded).

**Accessors:** `btic_lo(b)`, `btic_hi(b)` (DateTime; an error for a bound outside about 1677-2262), `btic_duration(b)` (Int64 ms), `btic_granularity(b)`, `btic_certainty(b)` (String), `btic_is_finite(b)`, `btic_is_unbounded(b)`, `btic_is_instant(b)` (Boolean).

**Predicates (2-arg → Boolean):** `btic_contains_point(b, point)`, `btic_overlaps(a, b)`, `btic_contains(a, b)`, `btic_before(a, b)`, `btic_after(a, b)`, `btic_meets(a, b)`, `btic_adjacent(a, b)`, `btic_disjoint(a, b)`, `btic_equals(a, b)`, `btic_starts(a, b)`, `btic_during(a, b)`, `btic_finishes(a, b)`.

**Set operations:** `btic_intersection(a, b)`, `btic_span(a, b)`, `btic_gap(a, b)` — return Btic or NULL.

**Aggregation:** `btic_min(col)`, `btic_max(col)`, `btic_span_agg(col)`, `btic_count_at(col, point)`.

**Comparison operators:** `<`, `>`, `<=`, `>=`, `=`, `<>` work on BTIC values (lexicographic on `lo`, `hi`, `meta`).

```cypher
// Store and query fuzzy historical dates
CREATE (e:Event {name: 'WW2', period: btic('1939/1945')})

MATCH (e:Event) WHERE btic_overlaps(e.period, btic('1940')) RETURN e.name

MATCH (e:Event) WHERE e.period < btic('1950') RETURN e.name             // comparison operators

MATCH (e:Event) RETURN btic_span_agg(e.period) AS total                 // aggregation
```

**When to use BTIC vs `uni.temporal.validAt`:** Use `validAt` for exact date ranges stored as two columns (`start_date`/`end_date`). Use BTIC for single-column fuzzy intervals with granularity metadata (historical dates, uncertain periods).

### Similarity Functions

| Function | Description |
|---|---|
| `similar_to(source, query [, options])` | Unified similarity: vector cosine, auto-embed, BM25 FTS, or multi-source fusion |
| `vector_similarity(v1, v2)` | Cosine similarity between two vectors |
| `vector_distance(v1, v2 [, metric])` | Distance between two vectors |

```cypher
MATCH (d:Doc) RETURN d.title, similar_to(d.embedding, 'graph databases') AS score ORDER BY score DESC

MATCH (d:Doc) RETURN d.title, similar_to([d.embedding, d.content], [$vec, 'term'], {method: 'weighted', weights: [0.7, 0.3]}) AS score
```

Options: `method` (`'mean'` default = equal-weight average, `'weighted'`, `'rrf'` only with one source), `weights` (list, one per source, sum 1.0; requires `method: 'weighted'`), `fts_k` (BM25 saturation > 0, default 1.0; requires a full-text source). Any other key (including `k`) or a key the method does not read is refused with `InvalidArgument`.

### Bitwise Functions

`uni.bitwise.and(a, b)`, `uni.bitwise.or(a, b)`, `uni.bitwise.xor(a, b)`, `uni.bitwise.not(a)`, `uni.bitwise.shiftLeft(a, n)`, `uni.bitwise.shiftRight(a, n)` (arithmetic; a shift amount outside `0..63` is an error)

---

## 5. Window Functions

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
function(args) OVER ([PARTITION BY expr, ...] [ORDER BY expr [ASC|DESC], ...])
```

| Function | Description |
|---|---|
| `ROW_NUMBER()` | Sequential row number |
| `RANK()` | Rank with gaps for ties |
| `DENSE_RANK()` | Rank without gaps |
| `LAG(expr [, offset])` | Previous row value |
| `LEAD(expr [, offset])` | Next row value |
| `FIRST_VALUE(expr)` | First value in window |
| `LAST_VALUE(expr)` | Last value in window |
| `NTH_VALUE(expr, n)` | Nth value in window |
| `NTILE(n)` | Distribute into n buckets |
| `SUM(expr) OVER (...)` | Aggregate window |
| `AVG(expr) OVER (...)` | Aggregate window |
| `COUNT(expr) OVER (...)` | Aggregate window |
| `MIN(expr) OVER (...)` | Aggregate window |
| `MAX(expr) OVER (...)` | Aggregate window |

```cypher
MATCH (n:Employee)
RETURN n.name, n.salary, n.department,
    ROW_NUMBER() OVER (PARTITION BY n.department ORDER BY n.salary DESC) AS rank,
    SUM(n.salary) OVER (PARTITION BY n.department) AS dept_total
```

A window works in `WITH` too, so its alias can be filtered and sorted on (top-N per group), and in an aggregating `WITH`/`RETURN` it runs over the grouped rows:

```cypher
MATCH (n:Employee)
WITH n, ROW_NUMBER() OVER (PARTITION BY n.department ORDER BY n.salary DESC) AS rn
WHERE rn <= 3
RETURN n.department, n.name, n.salary

MATCH (n:Employee)
WITH n.department AS dept, sum(n.salary) AS total,
     RANK() OVER (ORDER BY sum(n.salary) DESC) AS dept_rank
RETURN dept, total, dept_rank
```

---

## 6. DDL Commands

### Labels

```cypher
CREATE LABEL Person ( name STRING, age INTEGER, email STRING UNIQUE )
ALTER LABEL Person ADD PROPERTY phone STRING
ALTER LABEL Person DROP PROPERTY age
ALTER LABEL Person RENAME PROPERTY name TO full_name
ALTER LABEL Person SET DESCRIPTION 'A human user'
DROP LABEL IF EXISTS Person
```

`ALTER` of a name that is not declared is an error.

Labels, edge types and properties take an optional `DESCRIPTION '...'` (`CREATE LABEL Person (name STRING DESCRIPTION 'Full name') DESCRIPTION 'A human user'`); `ALTER ... SET PROPERTY p DESCRIPTION '...'` / `DROP DESCRIPTION` change it.

A property may carry a constant `DEFAULT` (`CREATE LABEL Item (qty INT DEFAULT 1)`), stored when an insert omits the property; an explicit `NULL` stays NULL and existing rows are not backfilled. `DROP LABEL` / `DROP EDGE TYPE` are refused while data carries them; the error names the count.

### Edge Types

```cypher
CREATE EDGE TYPE KNOWS (weight FLOAT) FROM Person TO Person
ALTER EDGE TYPE KNOWS ADD PROPERTY since DATE
DROP EDGE TYPE IF EXISTS KNOWS
```

### Indexes

```cypher
// Every index needs a declared property of a type it can hold
CREATE LABEL Document (title STRING, embedding VECTOR(384))
CREATE LABEL Article (content STRING)
CREATE LABEL Data (metadata JSON, tags LIST<STRING>)
CREATE INDEX idx_name FOR (p:Person) ON (p.name)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding) OPTIONS { metric: 'cosine' }
CREATE FULLTEXT INDEX idx_content FOR (a:Article) ON EACH [a.content]
CREATE JSON FULLTEXT INDEX idx_meta FOR (d:Data) ON metadata
CREATE INVERTED INDEX idx_tags FOR (d:Data) ON (d.tags) OPTIONS { normalize: true }
DROP INDEX idx_name
```

### Constraints

```cypher
CREATE CONSTRAINT uniq_email ON (p:Person) ASSERT p.email IS UNIQUE
CREATE CONSTRAINT pk_sku ON (p:Product) ASSERT p.sku IS KEY
CREATE CONSTRAINT has_since ON ()-[r:KNOWS]->() ASSERT EXISTS(r.since)
CREATE CONSTRAINT score_chk ON (p:Person) ASSERT p.score >= 0    // CHECK
DROP CONSTRAINT constraint_name
```

The name and `IF NOT EXISTS` are optional; `ON` takes a node pattern `(v:Label)` or a relationship pattern `()-[v:TYPE]->()`, and the label or edge type must be declared. An assertion that is not `IS UNIQUE`, `IS KEY` or `EXISTS(...)` becomes a CHECK constraint. UNIQUE / KEY name declared properties only.

Every kind is enforced for edges as for vertices, on every write path (Cypher, COPY FROM, `bulk_insert_edges`, the bulk writer, forks, promote); a violation is `UniError::Constraint` (`UniConstraintError` in Python). `CREATE CONSTRAINT` first checks the existing rows (flushed and unflushed) and refuses, naming a violating row and recording nothing, when one breaks it; a transaction open across the declaration is held to it at commit. `IF NOT EXISTS` makes an existing name or an identical rule a no-op; `DROP CONSTRAINT IF EXISTS name` succeeds when it is missing. Unnamed constraints are named `{target}_{props}_unique`, `_node_key`, `{target}_{prop}_exists` or `_check` (a digest is appended when a different rule holds that name). `UNIQUE` in a `CREATE LABEL`, `CREATE EDGE TYPE` or `ALTER ... ADD PROPERTY` property definition declares the same constraint. Constraint DDL on a forked session is refused.

CHECK is enforced by the bulk loader and the transactional path, which share one evaluator. It handles the shape `prop op literal` with `op` in `= == != <> > < >= <=` and a literal that is a number, `true`/`false` or a quoted string without spaces; comparisons coerce `Int`/`Float`, so `ASSERT p.score = 5` passes against a stored `5.0`. A missing property passes -- absence is `EXISTS`'s concern. Any other expression (`AND`/`OR`, a function call, a property on the right) is refused at declaration.

### SHOW Commands

`SHOW DATABASE`, `SHOW INDEXES`, `SHOW CONSTRAINTS`, `SHOW CONFIG`, `SHOW STATISTICS`

- `SHOW CONFIG`: a row per option in effect, `name` and `value` (text such as `30s`; null when not set). Nested options are dotted (`compaction.check_interval`); of `file_sandbox.allowed_paths` only the number is shown.
- `SHOW STATISTICS`: a row per label and edge type, with `type` (`Label` / `Edge`), `name`, `count` (rows flushes wrote, updates and deleted nodes included) and `live` (nodes or relationships seen now; scans the graph).

A dropped label or edge type can be declared again on every route, as a new one: old properties, constraints, indexes and defaults do not come back. `PropertyChangeBlocked` refuses it while an old property that the new declaration lacks, or has with another type, cannot be dropped (a fork exists, or a row written since the drop has a value for it).

### Admin Commands

`VACUUM` (reclaim space), `CHECKPOINT` (force flush), `BACKUP TO '/path' [WITH {...}]`, `COPY Label TO|FROM '/path' [WITH {format: 'csv'|'parquet', delimiter, header}]`

With an `AuthzPolicy` registered, a statement needs every verb it uses:

| Statement or operation | Verbs |
| --- | --- |
| Reads, `SHOW`, `session.watch()` | `read` |
| Write clauses, bulk writes, `CHECKPOINT`, `session.flush()` | `write` |
| `CREATE`/`ALTER`/`DROP` of a label, edge type, index or constraint; `uni.schema.create*`/`drop*` | `schema` |
| `VACUUM`, `uni.admin.*`, creating a fork | `dbms` |
| `BACKUP`, `COPY ... TO` | `read` + `dbms` |
| `COPY ... FROM` | `write` + `dbms` |
| `EXPLAIN`, `.explain()` | those of the statement it plans |

A label rule sees labels named in patterns and in procedure arguments. `MATCH (n)` and `(:Doc)-->(x)` touch every label (`"*"`): a principal restricted to some labels must name them. `uni.schema.labels()` and `SHOW STATISTICS` touch every label too.

---

## 7. Built-in Procedures

### Schema Introspection

```cypher
CALL uni.schema.labels() YIELD label, propertyCount, nodeCount, indexCount
CALL uni.schema.edgeTypes() YIELD type, propertyCount, sourceLabels, targetLabels
CALL uni.schema.labelInfo('Person') YIELD property, dataType, nullable, indexed, unique
CALL uni.schema.indexes() YIELD name, type, label, state, properties
CALL uni.schema.constraints() YIELD name, type, enabled, properties, target
```

Index `type` (here and in `SHOW INDEXES`): `SCALAR`, `VECTOR`, `FULLTEXT`, `INVERTED`, `JSON_FTS`, `SPARSE`. Constraint `target` is `(:Label)` or `[:TYPE]`. `DROP INDEX IF EXISTS name` succeeds when the index is missing.

### Vector Search

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.vector.query(label, property, query_vector, k [, filter] [, threshold] [, options])
YIELD node, vid, distance, score, rerank_score
```

`query_vector` can be a `List<Float>` or a `String` (auto-embedded when embedding config exists). Larger `score` is better; `threshold` is a minimum `score`.

### Full-Text Search

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.fts.query(label, property, search_term, k [, filter] [, threshold] [, options])
YIELD node, vid, score, rerank_score
```

BM25-based. `score` is `bm25 / (bm25 + fts_k)` (`options.fts_k`, default 1.0), in `[0, 1)`; `threshold` is a minimum `score`. A plain word list is OR-ed; `AND`, `OR`, `NOT` / `-word`, `"phrase"` and parentheses are interpreted (`AND` binds tighter than `OR`; operators only in upper case). A blank query matches nothing; an all-negated query or an unbalanced quote/parenthesis is an error. On a `JSON` column with a JSON full-text index it searches the document's string values.

### Hybrid Search

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.search(label, properties, query_text, query_vector, k [, filter] [, options])
YIELD node, score, vector_score, fts_score, vid
```

Options: `method` (`'rrf'` default, `'weighted'`, `'relative_score'`/`'rsf'`, `'dbsf'`; any other value is refused), `rrf_k` (`rrf` only), `alpha` (two-way `weighted` only), `weights` (`[vector, fts]`, or `[vector, fts, sparse]` with a sparse arm; weights-capable methods only; two-way weighted `[w_v, w_f]` = `alpha w_v/(w_v+w_f)`), `over_fetch` (>= 1, default 2.0), `nprobes`/`refine_factor`/`ef_search` (vector arm), `sparse_query` (required with a `sparse` arm), `reranker*` / `maxsim_*`. A key the method or the configured arms do not read, an unknown `properties` key, or a `query_vector` without a `vector` arm is refused with `InvalidArgument`.

### Snapshots

`uni.admin.snapshot.create/restore`, `uni.admin.compact`, `uni.admin.verifyEdgeEndpoints`
and the `uni.schema.create*`/`drop*` procedures are not reads: `session.query()` refuses
them. Run them with `session.run()` (admin ones run outside any transaction).

```cypher
CALL uni.admin.snapshot.create('release-v1.0') YIELD snapshot_id
CALL uni.admin.snapshot.list() YIELD snapshot_id, name, created_at, version_hwm
CALL uni.admin.snapshot.restore($snapshot_id) YIELD status
```

### Compaction

```cypher
CALL uni.admin.compact() YIELD tables_optimized, fragments_removed, fragments_added, bytes_reclaimed, duration_ms
CALL uni.admin.compactionStatus() YIELD l1_runs, l1_rows, l1_estimated_bytes, in_progress, pending, total_compactions, total_bytes_reclaimed, status_refreshes
```

---

## 8. Time Travel

Query historical data without restoring a snapshot.

```cypher
// By snapshot ID
MATCH (n:Person) RETURN n.name, n.age VERSION AS OF 'snapshot-abc123'

// By timestamp
MATCH (n:Person) RETURN n.name, n.age TIMESTAMP AS OF '2025-01-15T12:00:00Z'
```

The time-travel clause follows the whole query. An unknown id is `UniError::SnapshotNotFound` (`UniSnapshotNotFoundError`).

---

## 9. EXPLAIN and Profiling

### EXPLAIN

Shows the query plan without executing.

```cypher
EXPLAIN MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE p.year > 2020
RETURN cited.title, COUNT(*) AS citation_count
ORDER BY citation_count DESC LIMIT 10
```

Output: one `plan` column holding the logical plan dump. For structured output (index usage, cost estimates, warnings, suggestions) use the API: `session.query_with(q).explain()` returns `ExplainOutput`.

### PROFILE

`PROFILE` is not a Cypher keyword; profile through the API. `session.query_with(q).profile()` executes the query and returns `(QueryResult, ProfileOutput)`.

<!-- doc-run: setup
from uni_db import Uni

db = Uni.temporary()
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (:Person {name: 'Alice'})-[:KNOWS]->(:Person {name: 'Bob'})")
    tx.commit()
-->
```python
result, prof = session.query_with("MATCH (n:Person)-[:KNOWS]->(m:Person) RETURN n, m").profile()
```

`ProfileOutput`: `total_time_ms`, `peak_memory_bytes`, the plan (Python `plan_text`, Rust `explain`), and per-operator stats `operator`, `actual_rows`, `time_ms` (Python `operators`, Rust `runtime_stats`). `actual_rows` / `time_ms` are optional (`None` = unmeasured, never 0); `time_ms` is the operator's own compute time, excluding its children; a full `ORDER BY` sort's and a hash/cross/nested-loop join's time are `None` (DataFusion 54 misreports them).

---

## 10. Best Practices & Anti-Patterns

### Best Practices

| Practice | Details |
|---|---|
| **Use `$param` parameters** | Prevents injection, enables plan caching |
| **Filter early** | Put WHERE close to MATCH for predicate pushdown |
| **Use LIMIT with ORDER BY** | Enables top-K optimization |
| **Prefer MERGE over CREATE + existence check** | Single atomic upsert |
| **Named paths** | Use `p = (a)-->(b)` when you need path functions |
| **Index WHERE-clause properties** | Avoids full table scans |
| **Index MERGE key properties** | `MERGE (n:L {key: ...})` and `UNWIND ... MERGE` take a batched fast path (no per-row planning); a scalar index on the key makes the match an index point-lookup instead of a label scan |
| **Batch upserts with `UNWIND ... MERGE`** | One statement per batch of rows beats one MERGE statement per row; the single-node MERGE fast path handles intra-batch dedup |
| **Max 2-3 labels per vertex** | Prevents data duplication across tables |

### Anti-Patterns

| Anti-Pattern | Problem | Fix |
|---|---|---|
| **Cartesian products** | Unconnected patterns multiply results | Connect patterns or use WITH |
| **Unbounded VLP `[*]` binding a path** | Path *expansion* is combinatorial on cyclic graphs (the search is not). `[*]` also caps at 100 hops, with a warning when it truncates | Return endpoints instead of `p`; or add a `LIMIT` (stops the expansion); or bound it `[*..5]` |
| **`collect()` without DISTINCT** | Duplicate elements in collected list | Use `collect(DISTINCT x)` |
| **`WITH *`** | Materializes everything in pipeline | Explicitly name needed variables |
| **String concatenation for filters** | Injection risk, no plan caching | Use `$param` parameters |
| **Schemaless everything** | Loses columnar benefits | Define frequent properties in schema |
| **CREATE without variable binding** | Creates duplicate nodes per expression | Bind variable: `(a:Node)...(a)-[:REL]->...` |
| **MERGE on an un-indexed key** | Per-row match degrades to a full label scan (O(N x label_size) for large on-disk labels) | Add a scalar index on the MERGE key |
| **Multi-node/edge MERGE in a hot loop** | `MERGE (a)-[:R]->(b)` uses the per-row general path (builds a plan per row) | MERGE the node single-node, then batched `CREATE`/`MATCH` for edges |
| **Over-indexing** | Write performance cost | Only index queried properties |

---

## 11. Examples

### Example 1: Multi-Hop Traversal with Aggregation

Find the top 5 authors whose papers are most cited by papers from 2023+, returning each author's total received citations.

```cypher
MATCH (recent:Paper)-[:CITES]->(cited:Paper)-[:AUTHORED_BY]->(a:Author)
WHERE recent.year >= 2023
WITH a, COUNT(DISTINCT cited) AS papers_cited, SUM(cited.citations) AS total_citations
ORDER BY total_citations DESC
LIMIT 5
RETURN a.name, papers_cited, total_citations
```

### Example 2: Top-N per Group via Window Function

Find the top 3 most-cited papers in each venue.

```cypher
MATCH (p:Paper)
WITH p, ROW_NUMBER() OVER (PARTITION BY p.venue ORDER BY p.citations DESC) AS rn
WHERE rn <= 3
RETURN p.venue, p.title, p.citations
ORDER BY p.venue, p.citations DESC
```

### Example 3: Upsert with Conditional Logic and Vector Search

Upsert a document node, then find its 10 nearest neighbors by embedding similarity, enriching results with author information.

```cypher
MERGE (d:Document {ext_id: $doc_id})
ON CREATE SET d.title = $title, d.created = datetime()
ON MATCH SET d.updated = datetime()
SET d.embedding = $embedding
```

```cypher
CALL uni.vector.query('Document', 'embedding', $query_vector, 10)
YIELD node, score
MATCH (node)-[:AUTHORED_BY]->(a:Author)
RETURN node.title, score, COLLECT(a.name) AS authors
ORDER BY score DESC
```
