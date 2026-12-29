# Cypher Query Language

<!-- doc-run: cypher -->

Uni supports a substantial subset of the OpenCypher query language, optimized for vectorized execution. This guide covers all supported syntax with practical examples.

## Sample Graph

The examples on this page run on this small graph. Paste the block into a Python session to follow along:

```python
import uni_db

db = uni_db.Uni.temporary()  # or Uni.open("./my-graph")
session = db.session()

with session.tx() as tx:
    for statement in [
        "CREATE LABEL Paper (title STRING, abstract STRING, year INT32, venue STRING, doi STRING, "
        "citations INT, tags LIST<STRING>, embedding VECTOR(4))",
        "CREATE LABEL Author (name STRING NOT NULL, affiliation STRING)",
        "CREATE LABEL Person (name STRING, age INT)",
        "CREATE LABEL Document (title STRING, content STRING, tenant_id STRING, embedding VECTOR(4))",
        "CREATE LABEL Article (title STRING, doc JSON)",
        "CREATE EDGE TYPE CITES (year INT32) FROM Paper TO Paper",
        "CREATE EDGE TYPE AUTHORED_BY (position INT32) FROM Paper TO Author",
        "CREATE EDGE TYPE COAUTHOR (paper STRING) FROM Author TO Author",
        "CREATE EDGE TYPE KNOWS (since INT) FROM Person TO Person",
        "CREATE VECTOR INDEX paper_embeddings FOR (p:Paper) ON p.embedding OPTIONS {type: 'flat'}",
        """
        CREATE (a:Paper {title: 'Attention Is All You Need', abstract: 'transformer attention', year: 2017,
                         venue: 'NeurIPS', doi: '10.1/a', citations: 1200, tags: ['nlp'], embedding: [1.0, 0.0, 0.0, 0.0]}),
               (b:Paper {title: 'Paper A', abstract: 'graph networks', year: 2021,
                         venue: 'NeurIPS', doi: '10.1/b', citations: 150, tags: ['graphs'], embedding: [0.0, 1.0, 0.0, 0.0]}),
               (c:Paper {title: 'Paper B', year: 2023,
                         venue: 'ICML', doi: '10.1/c', citations: 10, embedding: [0.0, 0.0, 1.0, 0.0]}),
               (alice:Author {name: 'Alice', affiliation: 'MIT'}),
               (bob:Author {name: 'Bob', affiliation: 'Stanford'}),
               (c)-[:CITES {year: 2023}]->(b)-[:CITES {year: 2021}]->(a),
               (b)-[:AUTHORED_BY {position: 1}]->(alice),
               (c)-[:AUTHORED_BY {position: 1}]->(alice),
               (c)-[:AUTHORED_BY {position: 2}]->(bob),
               (alice)-[:COAUTHOR {paper: 'Paper B'}]->(bob)
        """,
        """
        CREATE (alice:Person {name: 'Alice', age: 30}), (bob:Person {name: 'Bob', age: 40}),
               (carol:Person {name: 'Carol', age: 25}),
               (alice)-[:KNOWS {since: 2020}]->(bob)-[:KNOWS {since: 2021}]->(carol)
        """,
        "CREATE (:Document {title: 'Notes', content: 'graph search', tenant_id: 'acme-corp', embedding: [1.0, 0.0, 0.0, 0.0]})",
        "CREATE (:Article {title: 'Intro', doc: {title: 'graph basics', body: 'a graph database stores graphs'}})",
    ]:
        tx.execute(statement)
    tx.commit()
```

Run a statement with `session.run(text)`. Where one takes a parameter such as `$year`, pass it: `session.query(text, {"year": 2023})`, or `tx.execute(text, {...})` for a write. The parameters below are the Python variables of the same name.

Some examples name labels or properties the graph does not have, such as `Employee` or `p.keywords`. They run too and find nothing: labels, relationship types and properties need no declaration.

---

## Overview

Cypher is a declarative graph query language that uses ASCII-art patterns to describe graph structures:

```cypher
// Pattern: (startNode)-[relationship]->(endNode)
MATCH (person:Person)-[:KNOWS]->(friend:Person)
WHERE person.age > 30
RETURN friend.name
```

If you need recursive rule-based reasoning, hypothetical scenarios, or abductive remediation, see the [Locy documentation](../locy/index.md), which builds on top of Cypher.

---

## Query Structure

A complete Cypher query follows this structure:

```
[MATCH clause]      -- Pattern matching
[WHERE clause]      -- Filtering
[WITH clause]       -- Intermediate processing
[RETURN clause]     -- Output projection
[ORDER BY clause]   -- Sorting
[SKIP/LIMIT clause] -- Pagination
```

### Example Query

```cypher
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)
WHERE p.year >= 2020 AND a.affiliation = 'MIT'
RETURN p.title, a.name, p.year
ORDER BY p.year DESC
LIMIT 10
```

### Quoted Identifiers

Any name (variable, label, relationship type, property key, map key, alias,
parameter, procedure, index or constraint name) can be written in backticks,
which allows spaces, punctuation and keywords. A backtick inside the name is
written doubled:

```python
params = {"min order": 1}
```

```cypher
MATCH (`the paper`:Paper)
WHERE `the paper`.`order` = $`min order`
RETURN `the paper`.`has``tick` AS `a``b`   // property has`tick, column a`b
```

A dot in a quoted variable is part of its name: after ``WITH a, 5 AS `a.id` ``, `a.id`
is the property of `a` and `` `a.id` `` is 5. In a Locy rule, two such names cannot be
used together.

The quoted and the bare spelling of a name are the same name: `` `p` `` and
`p` are one variable.

---

## MATCH Clause

The `MATCH` clause specifies graph patterns to find.

### Node Patterns

```cypher
// Any node
MATCH (n)
RETURN count(n)

// Node with label
MATCH (p:Paper)
RETURN count(p)

// Node with multiple labels
MATCH (n:Paper:Preprint)
RETURN count(n)

// Node with variable binding
MATCH (paper:Paper)
RETURN paper.title

// Anonymous node (no variable)
MATCH (:Paper)-[:CITES]->(cited)
RETURN cited.title
```

### Node Properties in Pattern

```cypher
// Filter in pattern (equivalent to WHERE)
MATCH (p:Paper {year: 2023})
RETURN p.title

// Multiple properties
MATCH (p:Paper {year: 2023, venue: 'NeurIPS'})
RETURN p.title
```

### Relationship Patterns

```cypher
// Outgoing relationship
MATCH (a)-[:KNOWS]->(b)
RETURN a.name, b.name

// Incoming relationship
MATCH (a)<-[:KNOWS]-(b)
RETURN a.name, b.name

// Either direction
MATCH (a)-[:KNOWS]-(b)
RETURN a.name, b.name

// Any relationship type
MATCH (a)-[r]->(b)
RETURN type(r), count(*)

// Relationship with variable
MATCH (p:Paper)-[c:CITES]->(cited:Paper)
RETURN c  // Access edge properties
```

A `MATCH` alone is no statement: it needs a `RETURN` or a clause that writes.

### Multi-Hop Patterns

```cypher
// 2-hop path
MATCH (a:Paper)-[:CITES]->(b:Paper)-[:CITES]->(c:Paper)
RETURN a.title, b.title, c.title

// Chain multiple relationships
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)-[:AFFILIATED_WITH]->(u:University)
RETURN p.title, a.name, u.name
```

### Variable-Length Paths

Variable-length path patterns allow traversing multiple hops in a single pattern.

```cypher
// 1 to 3 hops
MATCH (a:Paper)-[:CITES*1..3]->(b:Paper)
RETURN a.title, b.title

// Exactly 2 hops
MATCH (a)-[:KNOWS*2]->(b)
RETURN a.name, b.name

// No written upper bound — the planner caps this at 100 hops
MATCH (a)-[:KNOWS*]->(b)
RETURN a.name, b.name

// Zero or more hops
MATCH (a)-[:KNOWS*0..]->(b)
RETURN a.name, b.name

// With path variable
MATCH path = (a:Paper)-[:CITES*1..5]->(b:Paper)
WHERE a.title = 'Attention Is All You Need'
RETURN path, length(path) AS hops
```

A path variable holds the whole pattern, in the order it is written, also where
fixed relationships, variable-length ones and quantified groups alternate:

```cypher
// 2 to 4 relationships
MATCH path = (a:Paper)-[:CITES*1..3]->(b:Paper)-[:AUTHORED_BY]->(c:Author)
RETURN length(path), last(nodes(path)) = c
```

The relationship variable of a variable-length pattern holds a **list** of
relationships, so list functions and comprehensions apply to it:

```cypher
MATCH (a:Paper)-[r:CITES*1..3]->(b:Paper)
RETURN size(r) AS hops, [e IN r | e.year] AS years
```

The same is true of `shortestPath` and `allShortestPaths`:

```cypher
MATCH p = shortestPath((a:Author {name: 'Alice'})-[r:COAUTHOR*]-(b:Author {name: 'Bob'}))
RETURN size(r) AS hops, [e IN r | e.paper] AS papers
```

#### What a variable-length pattern costs

Two different things happen when a variable-length pattern runs, and knowing
which one is expensive is usually enough to fix a slow query.

First a breadth-first search explores the graph and records, compactly, which
vertices reach which. Its cost tracks the **edges explored** — roughly the size
of the reachable neighbourhood — and no hop bound or `LIMIT` avoids it.

Then, *only if the query asks for paths*, those records are expanded into actual
paths. This is where cost can explode: on a graph with cycles, the number of
distinct paths grows combinatorially with the hop bound, even though the search
that found them was cheap.

So the single most effective change is often to stop asking for paths:

```cypher
// Expensive: builds every distinct path
MATCH p = (a:Company {id: 'X'})-[:OWNS*]->(b:Company)
RETURN p

// Cheap: the search runs, the expansion does not
MATCH (a:Company {id: 'X'})-[:OWNS*]->(b:Company)
RETURN DISTINCT b
```

If you need one path rather than all of them, `shortestPath` stops at the first
one it finds and is dramatically cheaper than enumerating and discarding.

#### Using LIMIT with an unbounded pattern

A `LIMIT` stops the path expansion rather than trimming its output, so asking
for a handful of paths costs a handful of paths:

```cypher
// Returns promptly even though the full path set is combinatorial
MATCH p = (a:Company {id: 'X'})-[:OWNS*]->(b:Company)
RETURN length(p) AS hops
LIMIT 5
```

Two things to expect:

- **The search still runs in full.** `LIMIT` cannot avoid the breadth-first
  stage, so there is a floor under the query time set by the size of the
  reachable neighbourhood, not by the limit.
- **The limit takes effect a batch at a time.** Anything up to one batch
  (8192 rows by default) costs the same as `LIMIT 1`; a limit above that costs
  proportionally more batches.

Measured on a 852-vertex, 1013-edge graph with cycles, where the same query
without a limit does not complete within a 30-second timeout:

| Query | Result |
|---|---|
| `... RETURN p LIMIT 5` | 5 rows, ~4 s |
| `... RETURN p LIMIT 8192` | 8192 rows, ~4 s |
| `... RETURN p LIMIT 20000` | 20000 rows, ~16 s |
| `... RETURN count(p)` (no limit) | times out |

The last row is not a defect: counting *every* path of an unbounded pattern over
a cyclic graph is unbounded work. Bound the hops, limit the rows, or ask for
endpoints instead.

### Quantified Path Patterns

A quantified path pattern repeats a whole sub-pattern, rather than a single
relationship:

```cypher
// One or two rounds of "cites a paper that cites another paper"
MATCH (a:Paper {title: 'Paper B'})((x)-[:CITES]->(p:Paper)-[:CITES]->(y)){1,2}(b)
RETURN b.title
```

#### Endpoints

The pattern's start and end are the **outer** nodes on either side — `(a)` and
`(b)` above. Variables declared *inside* the quantifier are group variables (see
below), not the pattern's endpoints, so name the endpoints explicitly when you
need them.

#### Group variables

Every variable declared inside a quantified pattern binds a **list** with one
element per iteration of the quantifier — a *group variable*, following GQL:

```cypher
MATCH (a:Paper {title: 'Paper B'})((x)-[r:CITES]->(p:Paper)){2}(b)
RETURN [n IN p | n.title] AS papers, size(r) AS steps
```

Because consecutive iterations share a boundary node, the sub-pattern's first
and last node variables overlap by one element: in
`((x)-[:E]->(y)-[:L]->(z)){2}`, `z[0]` and `x[1]` are the same node.

A group variable is a list, not a node or relationship. Use it as one:

| Use | Example |
|---|---|
| Whole list | `RETURN p` |
| Length | `size(p)` |
| Per-element property | `[n IN p \| n.title]` |
| Indexing | `p[0]`, `head(p)`, `last(p)` |
| Predicate | `WHERE all(n IN p WHERE n.year > 2020)` |
| Flatten to rows | `UNWIND p AS n RETURN n.title` |

Writing `p.title` is an error, because `p` holds many nodes. The message names
the replacement: `[n IN p | n.title]` for all of them, or `last(p).title` for
the final one.

#### Inner node labels

A label on an inner node holds on every iteration. A label on the sub-pattern's
first node holds for the node that starts each iteration: the outer start node,
and each node where one iteration ends and the next begins. A label on a later
inner node holds for that node on every iteration. Each inner node may carry at
most one label; filter extra labels in `WHERE`.

```cypher
// Every node a hop starts from is a Person; the final node may be anything.
MATCH (a {name: 'Alice'})((x:Person)-[:KNOWS]->(y)){1,3}(b)
RETURN b.name
```

**Restrictions.** A quantified pattern is compiled against declared
relationship types, so an undeclared type is refused, alone or beside declared
ones (`[:CITES|Undeclared]`) — either declare it, or write a sub-pattern of one
relationship without inner variable names so it is planned as an ordinary
variable-length pattern. A relationship type served by a plugin is refused in a
quantified pattern and in a variable-length relationship. Nested quantifiers
are not supported.

---

## WHERE Clause

The `WHERE` clause filters matched patterns.

### Comparison Operators

```cypher
// Equality
MATCH (p:Paper) WHERE p.year = 2023 RETURN p

// Inequality
MATCH (p:Paper) WHERE p.year <> 2020 RETURN p

MATCH (p:Paper) WHERE p.year != 2020 RETURN p

// Comparison
MATCH (p:Paper) WHERE p.year > 2020 RETURN p

MATCH (p:Paper) WHERE p.year >= 2020 RETURN p

MATCH (p:Paper) WHERE p.year < 2025 RETURN p

MATCH (p:Paper) WHERE p.year <= 2025 RETURN p
```

Floats compare numerically, as openCypher specifies: `-0.0 = 0.0` is true and
neither is less than the other; `NaN = x` is false and `NaN <> x` is true for
every number `x` (including `NaN`), and `<`, `<=`, `>`, `>=` with a `NaN`
operand are false. `DISTINCT` and grouping treat `-0.0` and `0.0` as one value
and every `NaN` as one value; `ORDER BY` puts `NaN` after positive infinity.

An integer and a float compare by exact value; the integer is never rounded to
a float. `9007199254740993 = 9007199254740992.0` is false and
`9007199254740993 > 9007199254740992.0` is true, in `WHERE`, `IN`, joins,
`ORDER BY`, `min` and `max`, on literals, parameters and stored properties
alike. An integer equal to a float is the same value: `1` and `1.0` are one row
under `DISTINCT` and `UNION`, one group, and one element of
`collect(DISTINCT ...)`. The value kept is the first one seen, so
`UNWIND [1.0, 1] AS x RETURN DISTINCT x` returns `1.0`. An aggregate over
`DISTINCT` sees those same first values: `sum(DISTINCT x)` over `[1.0, 1]` is
`1.0`, and `collect(DISTINCT x)` is `[1.0]`. `UNION` of an integer column with
a float column keeps each row's own type.

The same rules hold inside lists and maps, on stored and computed values alike:

- Two `datetime` or `time` values with an offset are equal when they are the same
  instant. `DISTINCT`, grouping, `UNION`, joins and `MERGE` treat them as one
  value and show the first one seen, with its offset.
- A node or a relationship is the same value as long as it is the same element,
  whatever its properties were when a row read it. Two nodes with equal
  properties are two values. A path is its nodes and relationships in order.
- `null` inside a list or a map makes `=` unknown: `[1, null] = [1, 2]` and
  `[null] = [null]` are null, `[1, null] = [2, null]` is false. `DISTINCT` and
  grouping do treat `[null]` and `[null]` as one value.
- Values of different types are not equal, and `<` between them is null. A date
  is not equal to its text: write `n.day = date('2024-01-15')`.
- Two durations are equal when their months, days and seconds are. Only equal
  ones compare: `duration('P1M') < duration('P31D')` is null.
- A condition is a boolean or null. `WHERE n.name` on a text is an error.

### Boolean Logic

```cypher
// AND
MATCH (p:Paper) WHERE p.year > 2020 AND p.venue = 'NeurIPS' RETURN p

// OR
MATCH (p:Paper) WHERE p.venue = 'NeurIPS' OR p.venue = 'ICML' RETURN p

// NOT
MATCH (p:Paper) WHERE NOT p.is_retracted RETURN p

// Parentheses for grouping
MATCH (p:Paper) WHERE (p.year > 2020 AND p.venue = 'NeurIPS') OR p.citations > 1000 RETURN p
```

### NULL Handling

```cypher
// Check for NULL
MATCH (p:Paper) WHERE p.doi IS NULL RETURN p

MATCH (p:Paper) WHERE p.doi IS NOT NULL RETURN p

// COALESCE (use default if NULL)
MATCH (p:Person) RETURN COALESCE(p.nickname, p.name) AS display_name
```

Operators follow openCypher's NULL rules, whether an operand is a literal, a
declared property or a schemaless one:

- Arithmetic, comparison, string and regex operators over NULL return NULL,
  whatever the other operand is: `'ab' + null`, `p.missing ^ 2` and
  `p.title =~ null` are all NULL.
- `AND`, `OR` and `XOR` use three-valued (Kleene) logic. An operand that decides
  the answer wins whatever the other operand is, in either position:
  `false AND x` is false and `true OR x` is true. Otherwise a non-boolean
  operand is a type error, beside NULL too: `null AND p.count` is an error, not
  NULL. A number, string, list or map *literal* under `AND`/`OR`/`XOR`/`NOT` is
  rejected when the query is compiled.
- `STARTS WITH`, `ENDS WITH` and `CONTAINS` with a non-string operand return
  NULL.
- A list expression over a NULL list is NULL: `reduce`, `all`, `any`, `none`,
  `single`, `[x IN xs | ..]` and `x IN xs`. Over a value that is no list it is an
  error. A vector counts as the list of its numbers. Write
  `coalesce(n.tags, [])` where a missing list is to be an empty one.
- Most functions of a NULL are NULL, also `date.truncate('month', n.missing)`; without
  the argument, `date.truncate('month')` takes the current date. `id`, `type`,
  `labels`, `keys` and `properties` of a value they do not take are an error.
- A map projection of a NULL is NULL: `n {.name}` after an `OPTIONAL MATCH` that
  found no `n`.

### String Operations

```cypher
// Starts with
MATCH (p:Paper) WHERE p.title STARTS WITH 'Attention' RETURN p

// Ends with
MATCH (p:Paper) WHERE p.title ENDS WITH 'Networks' RETURN p

// Contains: substring match
MATCH (p:Paper) WHERE p.title CONTAINS 'Transformer' RETURN p

// Substring match on a JSON document column (a JSON FTS index narrows the scan)
MATCH (a:Article) WHERE a.doc CONTAINS 'graph database' RETURN a

// Substring match on one path of a JSON document column
MATCH (a:Article) WHERE a.doc.title CONTAINS 'graph' RETURN a

// Regular expression matching: the pattern must match the WHOLE title
MATCH (p:Paper) WHERE p.title =~ '.*Transform.*' RETURN p

// Case-insensitive regex
MATCH (p:Paper) WHERE p.email =~ '(?i)john@.*' RETURN p

// Email pattern matching (anchors are implied)
MATCH (p:Paper) WHERE p.email =~ '[\\w.-]+@[\\w.-]+\\.\\w+' RETURN p
```

**Note:** `CONTAINS` is always a plain substring test and produces no relevance score. On a JSON column that has a JSON full-text index, the index is used only as a prefilter: it narrows the scan to candidate rows and the substring test still runs on each of them, so the result is the same with or without the index. For BM25-ranked full-text search use the `uni.fts.query` procedure or `similar_to` (see [Full-Text + JSON Search](../features/full-text-json-search.md#fts-query-procedure)).

**Regex Notes:**
- `=~` matches the **whole** string (Java's `Pattern.matches` semantics):
  `'abc' =~ 'b'` is `false` and `'abc' =~ '.*b.*'` is `true`. Write `.*` on
  either side to search inside a string.
- The end of the pattern is the absolute end of the string: `'abc\n' =~ 'abc'`
  and `'abc\n' =~ 'abc$'` are `false`, also under `(?m)`. Alternation is
  decided over the whole string, so `'ab' =~ 'a|ab'` is `true`.
- Patterns use Java's `java.util.regex` syntax and defaults
  (`Pattern.compile(p)` with no flags):
  - `\w`, `\d`, `\s`, `\b` and the POSIX classes (`\p{Lower}`, `\p{Alpha}`, …)
    are ASCII: `'é' =~ '\\w'` is `false`. `(?U)` makes them Unicode.
  - `(?i)` folds ASCII letters only: `'É' =~ '(?i)é'` is `false`. Add `(?u)`
    (or `(?U)`) for Unicode case folding: `'É' =~ '(?iu)é'` is `true`.
  - `.` matches any character except a line terminator (`\n`, `\r`, U+0085,
    U+2028, U+2029); `(?s)` lets it match those too.
  - `$` also matches before a final line terminator (`'a\n' =~ 'a$\\n'` is
    `true`); `(?m)` makes `^`/`$` match at every line break.
  - `\v` is vertical whitespace, `\<`/`\>` are the literal characters, and
    `\p{..}` names follow Java (`\p{IsGreek}`, `\p{sc=Greek}`, `\p{Lu}`).
- Java syntax is accepted exactly as Java accepts it, and a pattern Java
  rejects is an invalid-pattern error. That includes `\Q…\E`, `\h`/`\H`,
  `\v`/`\V`, `\R`, `\Z`, `\z`, `\G` (the start, under `matches()`), `\e`,
  `\cX`, octal (`\0101`), `\k<name>`, `(?d)` (UNIX_LINES: only `\n` ends a
  line), flag groups such as `(?)` and `(?i-i)`, `(?x)` comments, class
  intersections (`[a-z&&[^k]]`), and stacked quantifiers with Java's meaning
  (`x{1}{2}` is `x` followed by an empty string repeated twice).
- Every pattern Java accepts is accepted, with Java's meaning; no valid
  pattern is refused. That includes look-ahead and look-behind (also with
  `\b`, look-arounds or backreferences in the body, and over emoji and other
  supplementary characters), backreferences (case-insensitive ones under
  `(?i)` and `(?iu)` too, and backreferences inside the group they name),
  atomic groups (`(?>…)`), possessive quantifiers (`a*+`), Unicode blocks
  (`\p{InGreek}`, `\p{block=Greek}`), the `Character` predicates
  (`\p{javaLowerCase}`, `\p{javaJavaIdentifierStart}`, …), named characters
  (`\N{LATIN SMALL LETTER A}`), grapheme clusters (`\X`) and boundaries
  (`\b{g}`), and `(?c)` (canonical equivalence for classes and properties:
  `'e\u0301' =~ '(?c)[é]'` is `true`).
  - Patterns with those constructs (and with `\b`, a multi-line or inner
    `^`/`$`, or a quantified `\R`) run on a backtracking matcher over the
    string's UTF-16 units, which follows Java's corner cases too: a capture
    made in a look-ahead survives backtracking past it, a loop ends at its
    first empty iteration (`'a' =~ '(?:a|\G){2}'` is `false`), a
    look-behind can start inside a surrogate pair, and `(?i)` backreferences
    fold case as Java does (`'kK' =~ '(?i)(k)\1'` is `true`, `'k\u212A' =~
    '(?i)(k)\1'` is `false`, `true` under `(?iu)`). Every other pattern runs
    on a linear-time automaton. The choice is made once per pattern.
  - Where Java's matcher itself throws on an input (it can read past the end
    of the string, as `\b{g}` does after a look-ahead that reached the end:
    `'ab' =~ '(?=ab)a\b{g}b'`), the query fails with an error naming the
    exception, as a Java matcher would.
- **Backtrack limit.** The backtracking matcher stops after
  `regex_backtrack_limit` backtracking steps per match (default 10,000,000,
  about 0.1–0.3 s for a refused match) and the query fails with `UniError::RegexBacktrackLimit`
  (`UniRegexBacktrackLimitError` in Python, with `pattern` and `limit`).
  Patterns like `(a+)+b` that backtrack exponentially in Java reach it on
  long inputs; Java has no limit and would keep searching. Raise it with
  `UniConfig { regex_backtrack_limit, .. }` or `config({"regex_backtrack_limit":
  …})` in Python. A long scan of `=~` rows also honours the query timeout:
  the deadline is checked between rows.
- **Recursion limit.** Java's matcher runs out of stack on a backtracking
  loop over a long string (`(?:a|b)*` past about 1,500 characters on a
  default thread stack) and throws `StackOverflowError`. uni-db keeps its
  backtracking state on an explicit stack and answers such inputs: a match
  fails with a "Regex recursion limit exceeded" error only when its
  backtrack stack outgrows a 64 MB budget (a 200,000-character
  `(?:a|b)*(?=)` match is answered, a 2,400,000-character one is not). Loops Java runs without
  recursion (`a*`, `(?:ab)*`) and patterns the automaton answers have no
  such limit. A pattern nested more than 2,000 groups deep is rejected with
  Java's "Stack overflow during pattern compilation".
- **Reference JVM and Unicode version.** The semantics are pinned to Java 21
  and Unicode 15.0.
  Character classes, properties, scripts, blocks, character names, case
  folding, grapheme clusters and canonical equivalence use Java 21's
  Unicode 15.0 data, generated from that JDK, whatever the Rust toolchain:
  a character assigned in Unicode 16.0 or later is unassigned (`\p{Cn}`),
  and scripts added since (`\p{IsGaray}`, …) are unknown names, as on
  Java 21.
- Agreement with Java 21 is checked against answers recorded from the JDK
  for generated and hand-written cases (constructs, anchors, Unicode
  properties, blocks and `\p{java…}`, character names, grapheme clusters,
  `(?c)`, case-insensitive backreferences, empty loop iterations,
  look-arounds). Where Java 25 answers differently (Unicode 16.0 data and
  Java 25's newer grapheme rules), uni-db answers as Java 21. Look-behinds
  whose length arithmetic nears 2^31 (`{2147483647,}`, zero-width loops of
  about 10^9 iterations) can still differ from Java.
- NULL operands return NULL (Cypher semantics)
- Invalid regex patterns return an error

### List Operations

```cypher
// IN list
MATCH (p:Paper) WHERE p.venue IN ['NeurIPS', 'ICML', 'ICLR'] RETURN p

// Not in list
MATCH (p:Paper) WHERE NOT p.venue IN ['Workshop', 'Demo'] RETURN p
```

A node or relationship is also found in a list of integer ids: `n IN [7]` is
`id(n) IN [7]`. This is an extension; `n = 7` is not true, and a text such as
`'7'` is no id.

### Property Existence

```cypher
// Check if property exists
MATCH (p:Paper) WHERE p.abstract IS NOT NULL RETURN p

// Check if property is absent
MATCH (p:Paper) WHERE p.doi IS NULL RETURN p

// The openCypher 9 function form: the same test as `p.abstract IS NOT NULL`
MATCH (p:Paper) WHERE exists(p.abstract) RETURN p
```

`exists()` takes exactly one property (`variable.prop`, on a node, a
relationship or a map). Any other argument is a parse error. In particular
`exists((a)-[:CITES]->(b))` is not openCypher 9 and is refused: write the
pattern as a predicate (`WHERE (a)-[:CITES]->(b)`) or as an existential
subquery (`WHERE EXISTS { (a)-[:CITES]->(b) }`).

---

## RETURN Clause

The `RETURN` clause specifies output columns.

### Basic Projections

```cypher
// Single property
MATCH (p:Paper)
RETURN p.title

// Multiple properties
MATCH (p:Paper)
RETURN p.title, p.year, p.venue

// All properties as a map
MATCH (p:Paper)
RETURN properties(p)

// Map projection: all properties
MATCH (p:Paper)
RETURN p {.*}

// Map projection: selected properties
MATCH (p:Paper)
RETURN p {.title, .year}

// Entire node
MATCH (p:Paper)
RETURN p
```

### Aliases

```cypher
// AS keyword
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)
RETURN p.title AS paper_title, a.name AS author_name

// Expression aliases
MATCH (p:Paper)
RETURN p.year + 1 AS next_year
```

### Expressions

```cypher
// Arithmetic
MATCH (p:Paper)
RETURN p.citations * 2 AS double_citations

// String concatenation
MATCH (p:Paper)
RETURN p.title + ' (' + p.venue + ')' AS formatted

// A number, boolean or temporal concatenates its toString()
RETURN 'v' + 1.0, 'due ' + duration('P1D')   // 'v1.0', 'due P1D'

// `^` is always a float
RETURN 2 ^ 3   // 8.0

// Temporal arithmetic takes durations; subtracting two values of one
// temporal type gives a duration, and a number is not a duration:
// date('2020-01-02') + 1 is a type error
RETURN date('2020-01-02') - date('2020-01-01') AS a,   // P1D
       date('2020-01-01') - date('2020-01-02') AS b,   // P-1D (a - b is duration.between(b, a))
       date('2021-01-04') - date('2020-01-01') AS c,   // P1Y3D: months, then days
       datetime('2021-01-04T00:00Z') - datetime('2020-01-01T00:00Z') AS d,   // P1YT72H: months, then time
       duration('P1D') * 2 AS e                        // P2D

// Text is text, even if it looks like a date or a duration:
// 'P1D' * 2 is an error, so write duration('P1D') * 2
RETURN '2020-01-01' + 'P1D' AS a,    // '2020-01-01P1D'
       '10' < '9' AS b               // true

// Conditional (CASE)
MATCH (p:Paper)
RETURN CASE
  WHEN p.citations > 1000 THEN 'High Impact'
  WHEN p.citations > 100 THEN 'Medium Impact'
  ELSE 'Low Impact'
END AS impact_level
```

### Temporal values from components

`date()`, `localtime()`, `time()`, `localdatetime()` and `datetime()` take a
map of components. A component left out takes its smallest value, but a
larger one may not be left out when a smaller one is given, and a date is
given by one set of components (openCypher):

| Date set | Example |
|----------|---------|
| calendar | `date({year: 1984, month: 10, day: 11})` |
| week | `date({year: 1984, week: 10, dayOfWeek: 3})` |
| quarter | `date({year: 1984, quarter: 3, dayOfQuarter: 45})` |
| ordinal | `date({year: 1984, ordinalDay: 202})` |

A time is `hour`, `minute`, `second`, then any of `millisecond`,
`microsecond`, `nanosecond` (they add up). A `localdatetime` or `datetime`
with a time part names a whole day: a complete date set, or a date projected
with `date:`. These are refused with an `InvalidArgument` error naming the
key: `date({year: 2020, day: 5})` (`day` without `month`),
`date({year: 2020, month: 3, week: 10})` (two date sets),
`localtime({minute: 5})` (`minute` without `hour`),
`localdatetime({year: 2020, hour: 1})` (no whole day). A projected value
(`{date: d, ...}`, `{time: t, ...}`, `{datetime: dt, ...}`) supplies the
components the map leaves out, so `date({date: d, day: 28})` and
`localtime({time: t, second: 42})` are fine; two date sets are still refused.
Beside `week`, `year` is the week-based year; `weekYear` (only when
projecting a date) means the same and is not given with `year`.

### Datetimes outside the supported range

A `datetime` or `localdatetime` is a 64-bit count of nanoseconds, from
`1677-09-21T00:12:43.145224192Z` to `2262-04-11T23:47:16.854775807Z`. The
constructors accept an instant outside that range but return it as text:

- **Written to a declared `DATETIME` or `TIMESTAMP` property**, it is a type
  error that names the property, the value and the range.
- **Written to an undeclared property**, it is stored as that text. Declaring
  the property as `DATETIME` later is refused while such a value is there.
- **Compared with a datetime of its type**, it is the instant it spells:
  `datetime('1600-01-01T00:00Z') < datetime('2000-01-01T00:00Z')` is true. A
  `datetime` and a `localdatetime` still compare to `NULL`.

It can still be moved by a duration, subtracted and sorted among the datetimes,
since the text stands for one. That holds for any text that spells a date *and* a
time outside the range, also for text you wrote yourself: no other text is taken
for a date. `'1600-01-01T00:00Z' + duration('P1D')` is therefore a day later, and
`'1600-01-01T00:00+05:00' < '1600-01-01T00:00Z'` compares the instants. `=` compares
the characters, as of any text. `'1600-01-01'` has no time and is only text. Arithmetic on durations that leaves 64 bits, or a
date moved past the last year there is, is an error.

A `date` covers every year: `date('1600-01-01') < date('2000-01-01')` is `true`,
and a declared `DATE` property stores it. For a time of day in those years, use
an [interval](temporal-intervals.md).

**Only a temporal value goes into a temporal property.** A number written to a declared
`DATE`, `TIME` or `DATETIME` property is a type error, by Cypher, by a bulk load and by
the Python API alike. `{day: 2020}` is not a year: write `date('2020-01-01')` or, for
milliseconds since the epoch, `datetime({epochMillis: n})`.

### DISTINCT

```cypher
// Remove duplicates
MATCH (p:Paper)
RETURN DISTINCT p.venue

// Distinct combinations
MATCH (p:Paper)
RETURN DISTINCT p.venue, p.year
```

---

## Aggregations

Uni supports standard aggregation functions.

### Aggregation Functions

| Function | Description | Example |
|----------|-------------|---------|
| `COUNT(*)` | Count all rows | `RETURN COUNT(*)` |
| `COUNT(x)` | Count non-null values | `RETURN COUNT(p.doi)` |
| `COUNT(DISTINCT x)` | Count distinct values | `RETURN COUNT(DISTINCT p.venue)` |
| `SUM(x)` | Sum of numbers or of durations; `0` when there are none (no rows, or all NULL). Any other value, or numbers mixed with durations, is a type error | `RETURN SUM(p.citations)` |
| `AVG(x)` | Average of numbers (a float) or of durations (a duration); NULL when there are none. Other values are a type error | `RETURN AVG(p.citations)` |
| `MIN(x)` | Minimum, in `ORDER BY` order (durations by length, date-times by instant, offset kept) | `RETURN MIN(p.year)` |
| `MAX(x)` | Maximum, in `ORDER BY` order | `RETURN MAX(p.year)` |
| `COLLECT(x)` | Collect into list | `RETURN COLLECT(p.title)` |

`DISTINCT` inside the parentheses applies to aggregate functions only;
`toUpper(DISTINCT x)` and any other scalar function with `DISTINCT` is a
syntax error (it used to be ignored).

`SUM` over integers is an exact integer, whatever the column's type (a
declared `Int`, a schemaless property, a list element): `9007199254740992 + 1`
sums to `9007199254740993`, not to a rounded float. If the total leaves the
64-bit integer range, the sum continues as a float rather than wrapping or
failing — `sum` over `[9223372036854775807, 1]` is `9.223372036854776e18` —
and stays a float from there. A float among the inputs makes the sum a float.
Sum overflow widens to a float; the `+` operator, unlike `sum`, raises an error on
integer overflow. The same holds for a window `sum`, and for Locy's FOLD
`SUM` / `MSUM` and `QUERY ... RETURN sum(...)`.

### Implicit Grouping

Non-aggregated columns become GROUP BY keys:

```cypher
// Group by venue, count papers per venue
MATCH (p:Paper)
RETURN p.venue, COUNT(p) AS paper_count
ORDER BY paper_count DESC
```

### Aggregation Examples

```cypher
// Count papers per author
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)
RETURN a.name, COUNT(p) AS papers, AVG(p.citations) AS avg_citations
ORDER BY papers DESC

// Most cited papers per venue
MATCH (p:Paper)
RETURN p.venue, MAX(p.citations) AS top_citations, COUNT(p) AS total
ORDER BY top_citations DESC
```

---

## Window Functions

Window functions perform calculations across a set of rows related to the current row, without collapsing results like aggregations.

### Basic Syntax

<!-- doc-check: skip reason="signature notation, not a query" -->
<!-- doc-run: skip reason="signature notation, not a query" -->
```cypher
function_name(args) OVER (
  [PARTITION BY partition_expr, ...]
  [ORDER BY order_expr [ASC|DESC], ...]
)
```

### Supported Window Functions

| Function | Description | Example |
|----------|-------------|---------|
| `row_number()` | Sequential row number | `row_number() OVER (ORDER BY p.year)` |
| `rank()` | Rank with gaps for ties | `rank() OVER (ORDER BY p.citations DESC)` |
| `dense_rank()` | Rank without gaps | `dense_rank() OVER (ORDER BY p.citations DESC)` |
| `sum()` | Running sum of numbers or durations; `0` over a frame with no non-null value. Integers sum exactly, continuing as a float only on 64-bit overflow, as the aggregate does | `sum(p.citations) OVER (ORDER BY p.year)` |
| `avg()` | Running average of numbers or durations | `avg(p.citations) OVER (PARTITION BY p.venue)` |
| `count()` | Running count | `count(*) OVER (PARTITION BY p.venue)` |
| `min()` / `max()` | Running min/max | `max(p.citations) OVER (PARTITION BY p.author)` |

### Examples

**Ranking within partitions:**
```cypher
MATCH (p:Paper)
RETURN p.title, p.venue, p.citations,
       rank() OVER (PARTITION BY p.venue ORDER BY p.citations DESC) AS venue_rank
ORDER BY p.venue, venue_rank
```

**Running totals:**
```cypher
MATCH (p:Paper)
WHERE p.author = 'Alice'
RETURN p.title, p.year, p.citations,
       sum(p.citations) OVER (ORDER BY p.year) AS cumulative_citations
ORDER BY p.year
```

**Top N per group:** a window in `WITH` is a column the clause's `WHERE` and
`ORDER BY`, and later clauses, can read by its alias.
```cypher
MATCH (p:Paper)
WITH p, row_number() OVER (PARTITION BY p.venue ORDER BY p.citations DESC) AS rn
WHERE rn <= 3
RETURN p.venue, p.title, p.citations
ORDER BY p.venue, p.citations DESC
```

**Windows over grouped rows:** in a `WITH` or `RETURN` that aggregates, a
window runs after the grouping, so it can rank or total the groups.
```cypher
MATCH (p:Paper)
WITH p.venue AS venue, count(*) AS papers,
     rank() OVER (ORDER BY count(*) DESC) AS venue_rank,
     sum(count(*)) OVER () AS all_papers
RETURN venue, papers, venue_rank, all_papers
ORDER BY venue_rank
```

**Windows in expressions:** arguments, partition keys and order keys can be any
expression, and a window can be part of a larger one.
```cypher
MATCH (p:Paper)
RETURN p.title,
       p.citations * 100.0 / sum(p.citations) OVER (PARTITION BY p.year / 10) AS share
ORDER BY share DESC
```

A window function stands in the items or the `ORDER BY` of `RETURN` and `WITH`.
In a `WHERE` or another clause, inside an aggregate or another window function,
or in the body of a comprehension it is refused with
`SyntaxError: InvalidWindowFunction`: compute it in a `WITH` and use its alias.
The offset and default of `lag()` and `lead()`, the count of `ntile()` and the
position of `nth_value()` are constants or parameters.

---

## Scalar Functions

Uni provides a comprehensive set of scalar functions for data transformation. A call with too few or too many arguments is a syntax error, and so is a call of a function that does not exist. A function gives the same answer in every clause, in Locy and in a declared function.

### String Functions

String functions take strings: `NULL` gives `NULL`, and any other value is a type error, so write `toUpper(toString(n.year))`. The start, length and count arguments must be non-negative integers.

| Function | Description | Example |
|----------|-------------|---------|
| `toUpper(s)` / `upper(s)` | Convert to uppercase | `RETURN toUpper('hello')` → `'HELLO'` |
| `toLower(s)` / `lower(s)` | Convert to lowercase | `RETURN toLower('HELLO')` → `'hello'` |
| `trim(s)` | Remove leading/trailing whitespace | `RETURN trim('  hi  ')` → `'hi'` |
| `ltrim(s)` | Remove leading whitespace | `RETURN ltrim('  hi')` → `'hi'` |
| `rtrim(s)` | Remove trailing whitespace | `RETURN rtrim('hi  ')` → `'hi'` |
| `substring(s, start, [len])` | Extract substring | `RETURN substring('hello', 1, 3)` → `'ell'` |
| `left(s, n)` | First n characters | `RETURN left('hello', 2)` → `'he'` |
| `right(s, n)` | Last n characters | `RETURN right('hello', 2)` → `'lo'` |
| `reverse(s)` | Reverse string | `RETURN reverse('hello')` → `'olleh'` |
| `replace(s, old, new)` | Replace occurrences | `RETURN replace('hello', 'l', 'x')` → `'hexxo'` |
| `split(s, delim)` | Split into list | `RETURN split('a,b,c', ',')` → `['a','b','c']` |
| `lpad(s, len, [pad])` | Pad left to length | `RETURN lpad('5', 3, '0')` → `'005'` |
| `rpad(s, len, [pad])` | Pad right to length | `RETURN rpad('5', 3, '0')` → `'500'` |

### Math Functions

Math functions take numbers: `NULL` gives `NULL`, and any other value (a string, a duration) is a type error. So are `stDev`, `variance` and the percentiles over a value that is not a number.

`percentileDisc(x, p)` returns one of its inputs, unchanged: over integers it returns an integer, exactly. `percentileCont(x, p)` returns a float interpolated between the inputs around the percentile. The percentile `p` must be a number between `0.0` and `1.0`; a NULL is an error.

| Function | Description | Example |
|----------|-------------|---------|
| `abs(n)` | Absolute value | `RETURN abs(-5)` → `5` |
| `ceil(n)` | Round up | `RETURN ceil(4.2)` → `5` |
| `floor(n)` | Round down | `RETURN floor(4.8)` → `4` |
| `round(n)` | Round to nearest | `RETURN round(4.5)` → `5` |
| `sqrt(n)` | Square root; `NULL` for a negative number | `RETURN sqrt(16)` → `4` |
| `sign(n)` | Sign (-1, 0, 1) | `RETURN sign(-5)` → `-1` |
| `log(n)` / `ln(n)` | Natural logarithm; `NULL` unless `n` is above 0 | `RETURN log(2.718)` → `~1` |
| `log10(n)` | Base-10 logarithm; `NULL` unless `n` is above 0 | `RETURN log10(100)` → `2` |
| `exp(n)` | e^n | `RETURN exp(1)` → `~2.718` |
| `power(base, exp)` / `pow(base, exp)` | Exponentiation of any numbers, always a float; `base ^ exp` is the operator form | `RETURN pow(2, 3)` → `8.0`; `RETURN 2 ^ 3` → `8.0` |
| `sin(n)`, `cos(n)`, `tan(n)` | Trigonometric | `RETURN sin(0)` → `0` |
| `asin(n)`, `acos(n)`, `atan(n)` | Inverse trigonometric; `asin` and `acos` give `NULL` outside -1 to 1 | `RETURN asin(0)` → `0` |

### List Functions

| Function | Description | Example |
|----------|-------------|---------|
| `size(list)` | Length of a list or a string; an error for a map, where `size(keys(map))` counts the keys | `RETURN size([1,2,3])` → `3` |
| `head(list)` | First element | `RETURN head([1,2,3])` → `1` |
| `tail(list)` | All but first element | `RETURN tail([1,2,3])` → `[2,3]` |
| `last(list)` | Last element | `RETURN last([1,2,3])` → `3` |
| `keys(map)` | Keys of a map | `RETURN keys({a:1, b:2})` → `['a','b']` |
| `range(start, end, [step])` | Integer sequence from `start` to `end` inclusive; `null` if any argument is `null`. A non-integer argument raises `InvalidArgumentType`, a zero step `NumberOutOfRange` | `RETURN range(1, 5)` → `[1,2,3,4,5]`; `RETURN range(0, null)` → `null` |

### Path Functions

| Function | Description | Example |
|----------|-------------|---------|
| `length(path)` | Number of relationships in path | `RETURN length(path)` |
| `nodes(path)` | List of nodes in path | `RETURN nodes(path)` |
| `relationships(path)` | List of relationships in path | `RETURN relationships(path)` |

### System-Managed Timestamps

Every vertex and edge automatically carries creation and modification timestamps maintained by the storage layer. They are exposed as Cypher functions and return `DateTime` (UTC, nanosecond precision). Read-only, no schema declaration required.

| Function | Description | Example |
|----------|-------------|---------|
| `created_at(n)` / `created_at(r)` | Wall-clock time when the row was first inserted. Never changes after creation. | `WHERE created_at(n) > datetime("2026-05-01")` |
| `updated_at(n)` / `updated_at(r)` | Most-recent write-touch timestamp. Bumps on any CREATE/SET/MERGE that targets the row, including same-value writes. | `RETURN n ORDER BY updated_at(n) DESC` |

```cypher
// Find recently created people
MATCH (n:Person) WHERE created_at(n) > datetime("2026-05-01") RETURN n

// Edges work the same way
MATCH (a)-[r:KNOWS]->(b) RETURN r, created_at(r), updated_at(r)
```

The bulk loader can supply explicit per-row values; otherwise the engine assigns timestamps at insertion time. Both are kept on declared and schemaless labels and edge types, before and after a flush, and `updated_at` is never earlier than `created_at`. An update (`SET`, `REMOVE`, `MERGE ... ON MATCH SET`) keeps `created_at` whether or not the vertex has been flushed.

### Type Conversion Functions

| Function | Description | Example |
|----------|-------------|---------|
| `toInteger(x)` | Convert to integer | `RETURN toInteger('42')` → `42` |
| `toFloat(x)` | Convert to float | `RETURN toFloat('3.14')` → `3.14` |
| `toString(x)` | Convert to string | `RETURN toString(42)` → `'42'` |
| `toBoolean(x)` | Convert to boolean | `RETURN toBoolean('true')` → `true` |

### Similarity Functions

| Function | Description | Example |
|----------|-------------|---------|
| `similar_to(sources, queries [, options])` | Unified similarity scoring (vector similarity, BM25, or hybrid fusion). Metric-aware: uses the index's configured distance metric (Cosine, L2, or Dot). | `RETURN similar_to(n.embedding, $vec)` |
| `vector_similarity(v1, v2)` | Cosine similarity between two vectors (NULL if either is NULL); MaxSim with `v2` as the query for two multi-vectors. Evaluated per row: a `WHERE` threshold returns every matching node and never uses a vector index (use `~=` for top-K). | `WHERE vector_similarity(a.embed, b.embed) > 0.8` |
| `vector_distance(v1, v2 [, metric])` | Distance between two vectors. | `RETURN vector_distance(a.embed, b.embed, 'cosine')` |

`similar_to` is an expression function — it works in `WHERE`, `RETURN`, `WITH`, `ORDER BY`, and Locy rule bodies. Unlike `CALL uni.search(...)`, it scores one already-bound node (point computation), not a top-K scan.

These need a vector index with an embedding model on `Document.embedding` and a full-text index on `Document.content`:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// Single vector source with auto-embedding
MATCH (d:Document) WHERE similar_to(d.embedding, 'search query') > 0.6
RETURN d.title, similar_to(d.embedding, 'search query') AS score

// Multi-source hybrid (vector + FTS)
MATCH (d:Document)
RETURN d.title, similar_to([d.embedding, d.content], 'query') AS relevance
ORDER BY relevance DESC

// Weighted fusion
MATCH (d:Document)
RETURN d.title, similar_to([d.embedding, d.content], 'query',
  {method: 'weighted', weights: [0.7, 0.3]}) AS score
```

See the [Vector Search guide](vector-search.md#similar_to-expression-function) for full details.

### Null Handling Functions

| Function | Description | Example |
|----------|-------------|---------|
| `coalesce(x, y, ...)` | First non-null value | `RETURN coalesce(null, 'default')` → `'default'` |
| `nullif(a, b)` | Return null if a = b | `RETURN nullif(5, 5)` → `null` |

### Example Usage

```cypher
// String manipulation
MATCH (p:Paper)
RETURN toUpper(p.title) AS upper_title,
       substring(p.abstract, 0, 100) AS abstract_preview

// Math operations
MATCH (p:Paper)
RETURN p.title, round(p.citations / 10.0) * 10 AS rounded_citations

// List operations
MATCH (a:Author)
WHERE size(a.affiliations) > 1
RETURN a.name, head(a.affiliations) AS primary_affiliation

// Type conversion
MATCH (p:Paper)
WHERE toInteger(p.year_str) > 2020
RETURN p.title
```

---

## ORDER BY, SKIP, LIMIT

### Sorting

```cypher
// Ascending (default)
MATCH (p:Paper) RETURN p.title ORDER BY p.year

// Descending
MATCH (p:Paper) RETURN p.title ORDER BY p.year DESC

// Multiple columns
MATCH (p:Paper) RETURN p.title ORDER BY p.year DESC, p.title ASC

// By alias
MATCH (p:Paper)
RETURN p.title, p.citations AS cites
ORDER BY cites DESC
```

### Pagination

```cypher
// First 10 results
MATCH (p:Paper) RETURN p.title LIMIT 10

// Skip first 20, take next 10
MATCH (p:Paper) RETURN p.title SKIP 20 LIMIT 10

// Combined
MATCH (p:Paper)
RETURN p.title
ORDER BY p.year DESC
SKIP 100
LIMIT 25
```

A count is a number, a parameter, or arithmetic over them. A count with
`rand()`, such as `LIMIT toInteger(rand() * 10)`, is drawn anew each time the
statement runs.

---

## CREATE Clause

Create new nodes and relationships.

### Creating Nodes

```cypher
// Simple node
CREATE (p:Paper {title: 'My Paper'})

// With properties
CREATE (p:Paper {
  title: 'New Research',
  year: 2024,
  venue: 'ArXiv',
  citations: 0
})
RETURN p

// Multiple nodes
CREATE (a:Author {name: 'Alice'}), (b:Author {name: 'Bob'})
```

A pattern predicate (`CREATE (n:Paper WHERE n.year > 2000)`) is refused in
`CREATE` and `MERGE`: only `MATCH` patterns filter. Give property values in the
pattern map instead.

### Creating Relationships

```cypher
// Between existing nodes
MATCH (p:Paper {title: 'Paper A'}), (a:Author {name: 'Alice'})
CREATE (p)-[:AUTHORED_BY {position: 1}]->(a)

// Create node and relationship together
CREATE (p:Paper {title: 'New Paper'})-[:AUTHORED_BY]->(a:Author {name: 'New Author'})
```

All properties can come from one parameter, `CREATE (p)-[:AUTHORED_BY $props]->(a)`.
It must be a map; anything else, null included, is refused.

A relationship needs both of its nodes. If a variable at an end is null, for
example after an `OPTIONAL MATCH` that found nothing, `CREATE` and `MERGE` are
refused with a type error. Leave such rows out first: `WITH a WHERE a IS NOT NULL`.

### Returning Created Elements

```cypher
CREATE (p:Paper {title: 'My Paper', year: 2024})
RETURN p.title, p.year
```

### Write Counters

`tx.execute(...)` returns an `ExecuteResult` whose counters describe what the
statement changed. openCypher does not specify execution counters; these
match the reference openCypher behaviour (measured), with the TCK's (entity, key, value) rule for
properties:

| Counter | Counts |
|---|---|
| `nodes_created` / `nodes_deleted` | Nodes created or deleted. A `SET`, `REMOVE` or `MERGE ... ON MATCH` on an existing node creates nothing. |
| `relationships_created` / `relationships_deleted` | The same for relationships, including those `DETACH DELETE` removes. |
| `properties_set` | Properties added, or overwritten with a different value. Assigning the value a property already has counts nothing. |
| `properties_removed` | Properties removed by an explicit `REMOVE` or `SET ... = null`, or overwritten with a different value. The properties of a deleted node or relationship are not counted. |
| `labels_added` / `labels_removed` | Per node whose label set changes (`labelsAdded` / `labelsRemoved`). Deleting a node does not count its labels. |

An entity created and changed in one statement reports only its final state,
and an entity named twice in one `DELETE` is counted once.

The openCypher TCK's "side effects" (`+labels`, `-properties`, ...) are not
these counters: the TCK harness diffs the graph before and after the
statement. By that diff `CREATE (:Label), (:Label)` is `+labels 1` (one label
newly in use) and deleting a node with two properties is `-properties 2`;
here they report `labels_added = 2` and `properties_removed = 0`.

```cypher
CREATE (:Person {name: 'Alice', age: 30})-[:KNOWS {since: 2020}]->(:Person {name: 'Bob'})

// nodes_deleted = 1, relationships_deleted = 1, properties_removed = 0
MATCH (n:Person {name: 'Alice'}) DETACH DELETE n
```

---

## WITH Clause

The `WITH` clause chains query parts together.

### Intermediate Processing

```cypher
// Filter after aggregation
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)
WITH a, COUNT(p) AS paper_count
WHERE paper_count > 5
RETURN a.name, paper_count
```

### WHERE After ORDER BY / SKIP / LIMIT

A `WHERE` that follows `WITH … ORDER BY … SKIP … LIMIT` filters the rows the
page kept; it does not run before the page:

```cypher
UNWIND range(1, 10) AS x
WITH x ORDER BY x LIMIT 3
WHERE x > 2
RETURN collect(x)   // [3]
```

### Subquery-like Behavior

```cypher
// First find top authors, then their papers
MATCH (a:Author)<-[:AUTHORED_BY]-(p:Paper)
WITH a, COUNT(p) AS papers
ORDER BY papers DESC
LIMIT 10
MATCH (a)<-[:AUTHORED_BY]-(recent:Paper)
WHERE recent.year >= 2022
RETURN a.name, recent.title
```

---

## UNWIND Clause

Expand a list into individual rows.

```cypher
// Expand literal list
UNWIND [1, 2, 3] AS num
RETURN num

// Expand list property
MATCH (p:Paper)
UNWIND p.keywords AS keyword
RETURN keyword, COUNT(*) AS usage
ORDER BY usage DESC

// Create multiple from list
UNWIND ['Alice', 'Bob', 'Charlie'] AS name
CREATE (a:Author {name: name})
```

---

## CALL Clause (Procedures)

Invoke built-in procedures.

A `CALL` can stand alone or follow other clauses. Standalone, `YIELD` is
optional and every result column is returned. Inside a query, the procedure
runs once per input row, and a procedure that returns results must name the
ones it uses with `YIELD`; only a procedure with no results may be called
without it. Each yielded column has the type the procedure declares, and a
`YIELD` of a name the procedure does not declare is a compile-time error
(`UndefinedVariable`) listing its outputs. This holds for the search procedures
(`uni.vector.query`, `uni.fts.query`, …) too: write `YIELD node AS paper` for the
matched node under another name.

```cypher
UNWIND ['1', '2'] AS s
CALL uni.number.parseInt(s) YIELD result
RETURN s, result + 1 AS next
```

### Vector Search

These need a declared `VECTOR(N)` property with a vector index, as `Paper.embedding` of the [sample graph](#sample-graph) has.

```python
query_vector = [1.0, 0.0, 0.0, 0.0]
```

```cypher
// Basic vector search
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10)
YIELD node, distance
RETURN node.title, distance

// With threshold
CALL uni.vector.query('Paper', 'embedding', $query_vector, 100, NULL, 0.3)
YIELD node, distance
WHERE distance < 0.2
RETURN node.title, distance
```

### NLP Extraction

With a kniv v7 model in the Xervo catalog, extract facts and entities from
text, or analyse it word by word and sentence by sentence. See
[NLP Extraction](../features/nlp-extraction.md).

<!-- doc-run: skip reason="needs an NLP model" -->
```cypher
// Facts, with relations taken from the declared edge types
MATCH (d:Document)
CALL uni.nlp.extract(d.text, {schema: 'graph'})
YIELD head_text, relation, tail_text, polarity, modality
WHERE modality IN ['asserted', 'reported']
RETURN d.id, head_text, relation, tail_text, polarity

// Entities, grouped across their mentions
CALL uni.nlp.entities('Ada Lovelace met Charles Babbage.', {entity_types: ['person']})
YIELD text, entity_type, mentions
RETURN text, entity_type, mentions

// Words: part of speech, lemma, dependency head and relation
CALL uni.nlp.words('Ada Lovelace wrote the first program.')
YIELD word, text, pos, lemma, head, deprel
RETURN word, text, pos, lemma, head, deprel

// Sentences: sentiment and dialogue acts
CALL uni.nlp.sentences('I love it! Did Babbage build the engine?')
YIELD sentence, text, sentiment, acts
RETURN sentence, text, sentiment, acts
```

### Schema Introspection

```cypher
// List labels
CALL uni.schema.labels()
YIELD label
RETURN label

// List relationship types
CALL uni.schema.relationshipTypes()
YIELD relationshipType
RETURN relationshipType

// List indexes
CALL uni.schema.indexes()
YIELD name, type, label, properties, state
RETURN *
```

---

## Index Management

### Create Indexes

```cypher
// Scalar index
CREATE INDEX paper_year_idx FOR (p:Paper) ON (p.year)

// Named index
CREATE INDEX paper_year FOR (p:Paper) ON (p.year)

// Another scalar kind (OPTIONS: type = btree | hash | bitmap | label_list)
CREATE INDEX paper_venue FOR (p:Paper) ON (p.venue) OPTIONS {type: 'bitmap'}

// Vector index: the property must be declared VECTOR(N) first
CREATE VECTOR INDEX document_embeddings
FOR (d:Document) ON d.embedding
OPTIONS {type: 'hnsw'}

// Full-text index on STRING properties, for uni.fts.query, uni.search and similar_to
CREATE FULLTEXT INDEX paper_text
FOR (p:Paper) ON EACH [p.title, p.abstract]

// JSON full-text index on a declared JSON property (OPTIONS: with_positions, paths)
CREATE JSON FULLTEXT INDEX article_fts
FOR (a:Article) ON doc
OPTIONS {with_positions: true}

// Inverted index on a LIST<STRING> property (OPTIONS: normalize, max_terms_per_doc)
CREATE INVERTED INDEX paper_tags
FOR (p:Paper) ON (p.tags)
OPTIONS {normalize: true}
```

Every index needs a declared label and declared properties of a type it can index. A
property has one vector index: `DROP INDEX` the old one before you create another. Every
index kind refuses an `OPTIONS` key it does not read, and a value of the
wrong type. A scalar index over a predicate (`CREATE INDEX … WHERE …`) is
refused: scalar indexes cover every row. See
[Indexing](../concepts/indexing.md) for each kind's options.

### Drop Indexes

```cypher
DROP INDEX paper_year
DROP INDEX IF EXISTS paper_year   // no error when the index does not exist
```

### Show Indexes

```cypher
SHOW INDEXES
```

Each row has `name`, `type` and `details`. `type` is one of `SCALAR`,
`VECTOR`, `FULLTEXT`, `INVERTED`, `JSON_FTS` or `SPARSE`; `uni.schema.indexes()`
uses the same names.

### Show Configuration and Statistics

```cypher
SHOW CONFIG
SHOW STATISTICS
```

`SHOW CONFIG` has a row for each option the database was opened with, sorted by
`name`. `value` is text (`true`, `10000`, `30s`), or null for an option that is
not set. An option of a nested group has the name of both, such as
`compaction.check_interval`. Two things are not shown: the deprecated
`partial_lance_writes` and `compaction.worker_threads`, which have no effect, and
the paths of `file_sandbox.allowed_paths`, of which you see the number.

`SHOW STATISTICS` has a row for each label and edge type that is declared or that
data has:

| Column | Meaning |
|--------|---------|
| `type` | `Label` or `Edge` |
| `name` | The label or edge type |
| `count` | Rows that flushes have written for it, those of updates and of nodes deleted since included. `0` before the first flush, and for a label that is not declared |
| `live` | Nodes or relationships the statement sees now, unflushed ones included |

`live` is counted by a scan of all nodes and relationships, so the statement takes
a while on a large graph.

---

## Query Parameters

Use parameters to avoid injection and improve plan caching.

### Parameter Syntax

```python
year, venue = 2021, "NeurIPS"
```

```cypher
// In query
MATCH (p:Paper)
WHERE p.year = $year AND p.venue = $venue
RETURN p.title
```

### CLI Usage

`uni query` takes only the statement and `--path`; it has no parameter flag. Write values inline on the command line, and pass parameters through the API (`.param("year", 2023)` on a query builder in Rust, `params={"year": 2023}` in Python):

```bash
uni query "MATCH (p:Paper) WHERE p.year = 2023 RETURN p" \
    --path ./storage
```

---

## Session Variables

Session variables (`$session.*`) provide scoped context for multi-tenant queries. Set them with `session.params().set(...)`; every later statement of that session can read them, also in a transaction (`tx.query`, `tx.execute`, `tx.locy`) and from a prepared statement.

=== "Rust"

    ```rust
    // Set tenant context on the session
    let session = db.session();
    session.params().set("tenant_id", "acme-corp");
    session.params().set("user_id", "user-123");

    // All queries have access to $session.* variables
    let results = session.query(r#"
        MATCH (d:Document)
        WHERE d.tenant_id = $session.tenant_id
        RETURN d.title AS title
    "#).await?;
    ```

=== "Python"

    ```python
    # Set tenant context on the session
    session = db.session()
    session.params().set("tenant_id", "acme-corp")
    session.params().set("user_id", "user-123")

    # All queries have access to $session.* variables
    results = session.query("""
        MATCH (d:Document)
        WHERE d.tenant_id = $session.tenant_id
        RETURN d.title AS title
    """)
    ```

Session variables use the `$session.property_name` syntax (a plain `$tenant_id` does not see them).

- A statement reads the values that are set when it starts. A value changed after a transaction began, or after a statement was prepared, is seen by the next statement.
- A parameter `session` that you bind yourself is merged with them, and your keys win: `{"session": {"tenant_id": "other"}}` replaces only `tenant_id`. If the session has parameters and yours is not a map, the statement is refused (`InvalidArgument`, Python `UniInvalidArgumentError`).
- A fork's session starts with none of its own.

---

## Temporal Queries

Uni provides functions for querying temporal (time-based) data with validity ranges.

### validAt Function

Check if a node or edge was valid at a specific point in time:

```python
time = check_time = "2024-06-15T12:00:00Z"
as_of_date = "2024-01-01"
product_id = 1
```

```cypher
// Basic validAt usage
MATCH (e:Event)
WHERE uni.temporal.validAt(e, 'valid_from', 'valid_to', datetime($time))
RETURN e.name, e.valid_from, e.valid_to
```

**Parameters:**
- `e`: Node or edge to check
- `'valid_from'`: Property name for start time, a literal string
- `'valid_to'`: Property name for end time, a literal string
- `datetime($time)`: Point in time to check

**Semantics:** `valid_from <= time < valid_to` (half-open interval)

### VALID_AT Macro

For convenience, use the `VALID_AT` macro with default property names:

```cypher
// Macro form (uses 'valid_from' and 'valid_to' by default)
MATCH (e:Event)
WHERE e VALID_AT datetime('2024-06-15T12:00:00Z')
RETURN e.name
```

`VALID_AT` binds like any other comparison: `e VALID_AT t AND e.active` means
`(e VALID_AT t) AND e.active`.

### Custom Property Names

Specify custom property names if your schema differs:

```cypher
// With custom property names
MATCH (c:Contract)
WHERE c VALID_AT(datetime($check_time), 'start_date', 'end_date')
RETURN c.name, c.value
```

### Temporal Query Patterns

**Find currently valid records:**

```cypher
MATCH (e:Employee)
WHERE uni.temporal.validAt(e, 'hire_date', 'termination_date', datetime())
RETURN e.name, e.department
```

**Find records valid at a historical point:**

```cypher
MATCH (p:Price)
WHERE p.product_id = $product_id
  AND uni.temporal.validAt(p, 'effective_from', 'effective_to', datetime('2024-01-01'))
RETURN p.amount
```

**Temporal edges:**

```cypher
MATCH (e:Employee)-[r:WORKS_IN]->(d:Department)
WHERE uni.temporal.validAt(r, 'start_date', 'end_date', datetime($as_of_date))
RETURN e.name, d.name
```

**Open-ended validity (NULL end date):**

```cypher
// Records with NULL valid_to are considered currently valid
MATCH (m:Membership)
WHERE m.valid_to IS NULL
  OR m.valid_to > datetime()
RETURN m
```

### BTIC Temporal Intervals

For fuzzy historical dates, variable-precision intervals, or Allen's interval algebra, use **BTIC** — a single-column temporal interval type with per-bound granularity and certainty metadata.

```cypher
// Create an event with a year-precision interval
CREATE (e:Event {name: 'WW2', period: btic('1939/1945')})

// Query: find events overlapping with the 1940s
MATCH (e:Event) WHERE btic_overlaps(e.period, btic('1940')) RETURN e.name

// Comparison operators work on BTIC
MATCH (e:Event) WHERE e.period < btic('1950') RETURN e.name
```

BTIC includes 30+ functions: accessors (`btic_lo`, `btic_hi`, `btic_duration`), 12 Allen algebra predicates (`btic_overlaps`, `btic_before`, `btic_meets`, ...), set operations (`btic_intersection`, `btic_span`, `btic_gap`), and aggregation (`btic_min`, `btic_max`, `btic_span_agg`).

**See the full guide: [Temporal Intervals (BTIC)](temporal-intervals.md).**

---

## SET / REMOVE Clause

Update properties and labels on existing nodes and relationships.

### Setting Properties

```cypher
// Set a single property
MATCH (n:Person {name: 'Alice'})
SET n.age = 31

// Set multiple properties at once
MATCH (n:Person {name: 'Alice'})
SET n.age = 25, n.email = 'alice@example.com'

// Set a property on a relationship
MATCH (a:Person)-[r:KNOWS]->(b:Person)
WHERE a.name = 'Alice' AND b.name = 'Bob'
SET r.since = 2020
```

The target is a property of a node or relationship that an earlier clause bound.
A name that nothing binds is refused, and so is a part of a value: for a map in
`n.address`, write `SET n.address = {city: 'Boston', zip: n.address.zip}`, not
`SET n.address.city = 'Boston'`. A null target, as an `OPTIONAL MATCH` leaves one,
is skipped. The same rules hold for `REMOVE`, for `ON CREATE SET` and `ON MATCH SET`,
and in the body of a `FOREACH`.

### Setting Properties with Parameters

```python
name, new_age = "Alice", 31
```

```cypher
MATCH (p:Person {name: $name})
SET p.age = $new_age
```

### Replace and Merge Property Maps

```cypher
// Replace ALL properties on a node (keeps internal fields like _vid)
MATCH (n:Person {name: 'Alice'})
SET n = {name: 'Alice', age: 30, city: 'Boston'}

// Merge properties — existing keys are overwritten, others are preserved
MATCH (n:Person {name: 'Alice'})
SET n += {city: 'New York', verified: true}
```

### Adding Labels

```cypher
// Add a label to an existing node
MATCH (p:Person {name: 'Alice'})
SET p:Employee
```

### Removing Properties

Use `REMOVE` to delete a property from a node or relationship, setting it to `null`.

```cypher
// Remove a property from a node
MATCH (u:User {name: 'Alice'})
REMOVE u.age
RETURN u.age  // returns null

// Remove a property from a relationship
MATCH (:User {name: 'Alice'})-[r:FOLLOWS]->(:User {name: 'Bob'})
REMOVE r.since
RETURN r.since  // returns null
```

### Removing Labels

```cypher
// Remove a label from a node
MATCH (p:Person)
REMOVE p:Employee
```

`REMOVE p:A:B` removes both labels. `REMOVE p:A|B` is refused, as `SET p:A|B`
is: `|` selects one of several labels in a pattern and lists nothing to remove.

---

## MERGE Clause

`MERGE` is the upsert operation — it matches an existing pattern or creates it if it doesn't exist. Combine with `ON CREATE SET` and `ON MATCH SET` to control which properties are set in each case.

### Basic MERGE (Nodes)

```cypher
// Create node if it doesn't exist, otherwise match it
MERGE (n:Person {name: 'Alice'})

// MERGE with property defaults
MERGE (n:Person {name: 'Alice'})
ON CREATE SET n.created_at = datetime()
ON MATCH SET n.last_seen = datetime()
```

### MERGE with ON CREATE / ON MATCH

```cypher
// Different actions depending on create vs match
MERGE (p:Person {name: 'Alice'})
ON CREATE SET p.created = 1
ON MATCH SET p.matched = 1
RETURN p.created, p.matched
```

When the node doesn't exist, `ON CREATE SET` runs. When it already exists, `ON MATCH SET` runs.

### MERGE Relationships

```cypher
// Merge a relationship between existing nodes
MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'})
MERGE (a)-[r:KNOWS]->(b)
RETURN r
```

If the `KNOWS` relationship already exists between Alice and Bob, it is matched. Otherwise, it is created.
Two such relationships are two matches, so `MERGE` returns two rows, also when the relationship has no name.

A pattern of several relationships is matched as a whole, as in `MATCH`: no relationship is used twice in one match. If the whole pattern has no match, all of it is created, except what earlier clauses bound.

```cypher
// Matches only where two different relationships lead to b
MERGE (a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})<-[:KNOWS]-(c:Person)
```

---

## OPTIONAL MATCH

`OPTIONAL MATCH` works like `MATCH` but uses left-outer-join semantics — if no match is found, bound variables from the pattern become `null` instead of eliminating the row.

### Basic Usage

```cypher
// Find all people and their friends (if any)
MATCH (p:Person)
OPTIONAL MATCH (p)-[:KNOWS]->(friend:Person)
RETURN p.name, friend.name
```

People with no friends still appear in the results — `friend.name` is `null` for them.

### Filtering Unmatched Rows

```cypher
// Find people who DON'T know anyone
MATCH (n:Person)
OPTIONAL MATCH (n)-[r:KNOWS]->()
WITH n, r
WHERE r IS NULL
RETURN n.name
```

A `WHERE` written directly after an `OPTIONAL MATCH` is part of it: a match it rejects becomes
`null`. A `WHERE` on any later clause filters rows, whichever clause bound its variables:

```cypher
MATCH (p:Person)
OPTIONAL MATCH (p)-[:KNOWS]->(friend:Person)
MATCH (c:Company)
WHERE friend.age > 30   // drops people without such a friend
RETURN p.name, friend.name, c.name
```

The second form reads every friend before filtering. When the condition belongs to the
optional pattern, write it there: the lookup can then use an index.

### With Variable-Length Paths

```cypher
// Optional traversal with variable-length paths
MATCH (a:Person {name: 'Alice'})
OPTIONAL MATCH (a)-[*1..3]->(b:Person)
RETURN a.name, b.name
```

---

## DELETE Clause

Remove nodes and relationships from the graph.

### Deleting Relationships

```cypher
// Delete a specific relationship
MATCH (a:Author)-[r:AUTHORED]->(p:Paper)
WHERE a.name = 'Alice' AND p.title = 'Old Paper'
DELETE r

// Delete all relationships of a type
MATCH ()-[r:DEPRECATED]->()
DELETE r
```

### Deleting Nodes

```cypher
// Delete a node (must have no relationships)
MATCH (p:Paper {title: 'Deleted Paper'})
DELETE p

// Delete node and all its relationships (DETACH)
MATCH (p:Paper {title: 'Deleted Paper'})
DETACH DELETE p

// Delete multiple nodes
MATCH (p:Paper)
WHERE p.year < 1990
DETACH DELETE p
```

### Conditional Deletion

```cypher
// Delete only if condition is met
MATCH (p:Paper)
WHERE p.citations = 0 AND p.year < 2000
DETACH DELETE p
RETURN COUNT(*) AS deleted_count
```

---

## UNION Clause

Combine results from multiple queries.

### UNION (Distinct)

```cypher
// Combine results, removing duplicates
MATCH (a:Author {affiliation: 'MIT'})
RETURN a.name AS name
UNION
MATCH (a:Author {affiliation: 'Stanford'})
RETURN a.name AS name
```

### UNION ALL (Keep Duplicates)

```cypher
// Combine results, keeping all rows
MATCH (p:Paper)-[:CITES]->(:Paper {title: 'Paper A'})
RETURN p.title AS title
UNION ALL
MATCH (p:Paper)-[:CITES]->(:Paper {title: 'Paper B'})
RETURN p.title AS title
```

### Multi-way UNION

```cypher
// Combine multiple queries
MATCH (a:Author) WHERE a.h_index > 50
RETURN a.name AS name, 'high_impact' AS category
UNION
MATCH (a:Author) WHERE a.papers > 100
RETURN a.name AS name, 'prolific' AS category
UNION
MATCH (a:Author) WHERE a.citations > 10000
RETURN a.name AS name, 'highly_cited' AS category
```

---

## WITH RECURSIVE Clause

WITH RECURSIVE enables Common Table Expressions (CTEs) for complex recursive queries.
The body is a `UNION` of a base query and a recursive query that refers to the CTE by
name; each part returns one column. The query that follows the CTE tests membership with
`IN`.

```cypher
// Find all transitive citations (papers cited by papers cited by...)
WITH RECURSIVE citation_chain AS (
    // Base case: direct citations
    MATCH (start:Paper {title: 'Paper B'})-[:CITES]->(cited:Paper)
    RETURN cited
    UNION
    // Recursive case: citations of citations
    MATCH (prev:Paper)-[:CITES]->(cited:Paper)
    WHERE prev IN citation_chain
    RETURN cited
)
MATCH (p:Paper) WHERE p IN citation_chain
RETURN p.title AS title
```

!!! tip "Alternative: Variable-Length Paths"
    For simpler recursive traversals, variable-length path patterns (`*1..N`) are often more concise:
    ```cypher
    MATCH (start:Paper {title: 'Paper B'})-[:CITES*1..5]->(cited:Paper)
    RETURN DISTINCT cited.title
    ```

---

## EXPLAIN Clause

Inspect the query execution plan without running the query.

### Basic EXPLAIN

```cypher
// Show query plan
EXPLAIN MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE p.year > 2020
RETURN cited.title, COUNT(*) AS citation_count
ORDER BY citation_count DESC
LIMIT 10
```

### Understanding the Plan

The plan shows:
- **Scan operations**: How data is accessed, with any filter pushed into the scan
- **Filter operations**: Where predicates are applied
- **Traversals**: How patterns are matched
- **Aggregation**: Grouping and aggregation steps
- **Sort/Limit**: Final ordering and pagination

### EXPLAIN Output Example

`EXPLAIN` returns one row with a `plan` column holding the logical plan, outermost
operator first:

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
    ...
```

For structured output, call `explain()` on a query builder. It returns an `ExplainOutput`
with `plan_text` (the same tree), `index_usage` (for each scan: label or type, property,
index type, whether the index is used and why), `cost_estimates` (`estimated_rows`,
`estimated_cost`), `warnings`, and `suggestions` (indexes that would help).

`warnings` lists what the planner could not do: a correlated subquery it could not
plan as a join (`rewrite declined [decorrelate.…]`, which then runs once per outer
row), a filtered property no index covers (`No index available for filter on
Paper.year, using full scan`), and an index that exists but is not online yet. An
empty list means none of those apply.

```python
explain = session.query_with(
    "MATCH (p:Paper) WHERE p.year > 2020 RETURN p.title"
).explain()

for usage in explain.index_usage:
    print(usage["property"], usage["index_type"], usage["used"], usage.get("reason"))  # "reason" is present only when set
print(explain.cost_estimates["estimated_rows"])
print(explain.warnings)  # e.g. ['No index available for filter on Paper.year, using full scan']
```

---

## Profiling

Cypher has no `PROFILE` keyword: in a session it is a syntax error. Call `profile()` on a
query builder: it executes the query and returns the result together with a
`ProfileOutput` of runtime statistics. (`uni query "PROFILE ..."` works because the
[CLI](performance-tuning.md#profile) takes the word off and does the same.)

=== "Rust"

    ```rust
    // Execute with profiling
    let (result, profile) = db
        .session()
        .query_with("MATCH (p:Person) WHERE p.age > 25 RETURN p.name")
        .profile()
        .await?;

    println!("Total time: {}ms", profile.total_time_ms);
    println!("Rows scanned: {}", result.metrics().rows_scanned);
    println!(
        "Planning: logical {:.3}ms, physical {:.3}ms over {} plan(s)",
        profile.logical_planning_ms, profile.physical_planning_ms, profile.physical_plans
    );

    // Per-operator statistics; `None` means unmeasured, never zero
    for op in &profile.runtime_stats {
        println!("{op}"); // "SortExec  8192 rows  time unmeasured"
        if let (Some(ms), Some(rows)) = (op.time_ms, op.actual_rows) {
            println!("  {:.3} ms for {rows} rows", ms);
        }
    }
    ```

=== "Python"

    ```python
    # Execute with profiling
    results, profile = session.query_with(
        "MATCH (p:Person) WHERE p.age > 25 RETURN p.name AS name"
    ).profile()

    print(f"Total time: {profile.total_time_ms}ms")
    print(f"Peak memory: {profile.peak_memory_bytes} bytes")
    for op in profile.operators:
        # time_ms / actual_rows are None when unmeasured
        print(op["operator"], op["time_ms"], op["actual_rows"])
    ```

### Profile Output

The profile includes:
- **total_time_ms**: Total query execution time
- **runtime_stats** (Python: `operators`): Per-operator breakdown, children before
  parents. `actual_rows` is the rows the operator produced and `time_ms` its **own compute
  time**: the time spent in its children is charged to them, not to it, so on a
  single-partition plan the operator times sum to at most `total_time_ms` (a plan that runs
  several partitions in parallel can exceed it). Time an operator spends waiting for input
  is its input's. Both fields are optional (`Option` in Rust, `None` in Python) and `None`
  means *unmeasured*, never zero: an operator that ran and produced nothing reports `0`.
  Two DataFusion figures known to be wrong are reported as `None`: a full `ORDER BY` sort
  (no `LIMIT`), whose metric misses the sort, and hash, cross and nested-loop joins,
  whose metric includes their build side's time. A bounded `ORDER BY … LIMIT` sort is
  timed.
  An operator that runs sub-plans per row (a correlated `CALL { … }`, a Locy fixpoint)
  counts that work as its own, since those plans are not its children.
- **logical_planning_ms** / **physical_planning_ms** / **physical_plans** (Rust): planning cost.
  `physical_plans` is one for the query plus one per sub-plan built while it runs, so a
  correlated `CALL { ... }` body planned once per outer row shows up as a count that grows
  with the rows
- **peak_memory_bytes**: The most memory the query held *reserved* from its query memory
  pools at once, summed over every plan it built (sub-plans included). This is the quantity
  `max_query_memory` bounds, not process RSS: an allocation that does not reserve through the
  pool is not counted, and a query whose operators reserve nothing reads `0`. Per-operator
  `memory_bytes` is not measured yet and reads `0`.

The result's `metrics()` carries the query-level counters, including **rows_scanned**
(rows examined by scans, before filtering). A variable-length pattern with an inline
property map, such as `-[:R*1..3 {w: 1}]->` or `->(b:N {x: 2})`, scans every edge of the
type before walking from the anchor, and that scan is included in `rows_scanned`.

---

## Common Query Patterns

### Find Connected Nodes

```cypher
MATCH (start:Paper {title: 'Attention Is All You Need'})
MATCH (start)-[:CITES]->(cited)
RETURN cited.title, cited.year
ORDER BY cited.year DESC
```

### Bidirectional Relationships

```cypher
// Papers that cite each other
MATCH (a:Paper)-[:CITES]->(b:Paper)-[:CITES]->(a)
RETURN a.title, b.title
```

### Shortest Path

The `shortestPath` function finds the shortest path between two nodes. Either end may be a new variable, with or without a label, one that an earlier clause has bound, or nameless (`()`). From one bound end the search finds every node it reaches.

```cypher
// Basic shortest path
MATCH path = shortestPath((a:Author {name: 'Alice'})-[:COAUTHOR*]-(b:Author {name: 'Bob'}))
RETURN path

// With an upper hop bound
MATCH path = shortestPath((a:Person)-[:KNOWS*1..6]-(b:Person))
WHERE a.name = 'Alice' AND b.name = 'Bob'
RETURN path, length(path) AS hops

// Maximum hops only (at most 5 hops), between nodes bound before
MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'})
MATCH path = shortestPath((a)-[:KNOWS*..5]-(b))
RETURN path

// Every node that Alice reaches, whatever its label
MATCH path = shortestPath((a:Person {name: 'Alice'})-[*]->(b))
RETURN labels(b), length(path) AS hops

// Zero-length path (source equals target with min_hops=0)
MATCH (a:Person {name: 'Alice'})
MATCH path = shortestPath((a)-[:KNOWS*0..3]-(a))
RETURN path
```

**Hop Constraint Semantics:**
- `*` or `*1..` — No *written* upper bound. The planner supplies a default of **100 hops**
- `*1..6` — Between 1 and 6 hops
- `*..5` — At most 5 hops (1 to 5)
- `*0..` — Zero or more hops (allows source == target)
- A lower bound above 1 (`*2..6`, `*3..`) is rejected with an error: the search
  returns the first, shortest match, so honouring a higher minimum would need a
  different search.

**When there is no path.** A mandatory `MATCH` drops a pair that has no path
between its endpoints, as openCypher specifies; `OPTIONAL MATCH` keeps the
row with the path `NULL`. This applies to `shortestPath`, `allShortestPaths`
and the unnamed form `MATCH shortestPath(...)`. A node is its own target only
through the zero-length path, so `(a)-[*]->(a)` finds nothing and `*0..` finds
the path of length 0.

```cypher
// Only the people Alice can reach
MATCH (a:Person {name: 'Alice'}), (b:Person)
MATCH p = shortestPath((a)-[:KNOWS*]->(b))
RETURN b.name, length(p)

// Everyone, with hops NULL for those she cannot reach
MATCH (a:Person {name: 'Alice'}), (b:Person)
OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]->(b))
RETURN b.name, length(p)

// With an unbound target, each person gets the people they reach,
// or one row with NULLs if they reach nobody
MATCH (a:Person)
OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*]->(b:Person))
RETURN a.name, b.name, length(p)
```

A `WHERE` on the path (`WHERE length(p) > 2`) filters the shortest path that was
found; it does not search for a longer path that would pass.

**A property map on the relationship restricts the search.** The result is the
shortest path whose every relationship matches the map, not the shortest path
filtered afterwards. A map value may be computed from the row — the endpoints
or variables from earlier clauses — and each row is searched under its own
values; a `NULL` value matches no relationship.

```cypher
// Shortest route over roads of the traveller's own class
MATCH (a:City {name: 'Oslo'}), (b:City {name: 'Rome'}), (t:Traveller {id: 1})
MATCH p = shortestPath((a)-[:ROAD* {class: t.class}]-(b))
RETURN length(p)
```

A value that names the path or its relationship variable is refused.

!!! warning "Changed in 5.0.0"
    Before 5.0.0 a mandatory `MATCH` kept every no-path pair as a row with a
    `NULL` path, and an `OPTIONAL MATCH` with an unbound target returned a
    `NULL`-path row for every unreachable target. Queries that relied on that —
    for example counting rows to count candidate pairs — should use `OPTIONAL
    MATCH`.

!!! warning "An omitted upper bound means 100, not infinity"
    A pattern with no upper bound is planned with a maximum of 100 hops. If
    the traversal actually reaches that ceiling with more graph left, the query
    returns a **warning** saying the results are incomplete — check
    `result.warnings` when a `[*]` answer looks short. On a chain 150 vertices
    long, `-[:R*]->` finds paths up to length
    100; writing `-[:R*1..140]->` finds paths up to length 140. An explicit
    bound above 100 is honoured, so write one whenever the graph might be
    deeper than that.

### Degree Counting

```cypher
// Count outgoing relationships
MATCH (p:Paper)-[c:CITES]->()
RETURN p.title, COUNT(c) AS out_degree
ORDER BY out_degree DESC
```

### Top-K with Ties

`LIMIT 10` returns ten rows and drops others that tie with the tenth. `rank()` keeps them:

```cypher
MATCH (p:Paper)
WITH p, rank() OVER (ORDER BY p.citations DESC) AS place
WHERE place <= 10
RETURN p.title, p.citations, place
ORDER BY place
```

---

## Graph Algorithms

Uni provides graph algorithms as `uni.algo.*` procedures. Most take the node labels and relationship types to project as their first two arguments, followed by algorithm-specific arguments. See [Graph Algorithms](../features/graph-algorithms.md) for more.

They also take a `(graphRef, config)` pair of maps, such as `uni.algo.pageRank({nodeLabels: ['User'], edgeTypes: ['FOLLOWS']}, {dampingFactor: 0.9})`. Every key of both maps is validated: an unknown, mistyped or unsupported key (a negative iteration count, `write` on `labelPropagation`, which is read-only) is refused with an `InvalidArgument` error that lists the accepted keys. See [Configuration Maps](../features/graph-algorithms.md#configuration-maps).

The labels and relationship types an algorithm runs on must be declared: a name that is only in the data fails with `Label 'Station' not found`. The examples use the [sample graph](#sample-graph) and these stations:

```cypher
CREATE LABEL Station (name STRING)

CREATE EDGE TYPE CONNECTS (distance FLOAT) FROM Station TO Station

CREATE (a:Station {name: 'A'})-[:CONNECTS {distance: 2.0}]->(b:Station {name: 'B'}),
       (b)-[:CONNECTS {distance: 1.0}]->(c:Station {name: 'C'}),
       (a)-[:CONNECTS {distance: 4.0}]->(c)
```

### Centrality Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| PageRank | `uni.algo.pageRank` | Importance based on incoming links |
| Betweenness | `uni.algo.betweenness` | Nodes on shortest paths |
| Closeness | `uni.algo.closeness` | Average distance to all nodes |
| Degree Centrality | `uni.algo.degreeCentrality` | Connection count |
| Harmonic Centrality | `uni.algo.harmonicCentrality` | Harmonic mean distance |
| Eigenvector Centrality | `uni.algo.eigenvectorCentrality` | Influence via neighbors |
| Katz Centrality | `uni.algo.katzCentrality` | Weighted path influence |

```cypher
// PageRank
CALL uni.algo.pageRank(['Paper'], ['CITES'])
YIELD nodeId, score
RETURN nodeId, score
ORDER BY score DESC

// Betweenness Centrality
CALL uni.algo.betweenness(['Author'], ['COAUTHOR'], true, 100)
YIELD nodeId, score

// Closeness Centrality
CALL uni.algo.closeness(['Station'], ['CONNECTS'])
YIELD nodeId, score
```

### Community Detection Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| Louvain | `uni.algo.louvain` | Modularity-based community detection |
| Label Propagation | `uni.algo.labelPropagation` | Fast community detection |
| WCC | `uni.algo.wcc` | Weakly connected components |
| SCC | `uni.algo.scc` | Strongly connected components |
| K-Core | `uni.algo.kCore` | K-core decomposition |
| Triangle Count | `uni.algo.triangleCount` | Count triangles per node |

```cypher
// Louvain
CALL uni.algo.louvain(['Person'], ['KNOWS'])
YIELD nodeId, communityId

// Label Propagation
CALL uni.algo.labelPropagation(['Person'], ['KNOWS'])
YIELD nodeId, communityId

// Weakly Connected Components
CALL uni.algo.wcc(['Person'], ['KNOWS'])
YIELD nodeId, componentId

// Strongly Connected Components
CALL uni.algo.scc(['Paper'], ['CITES'])
YIELD nodeId, componentId

// K-Core Decomposition
CALL uni.algo.kCore(['Person'], ['KNOWS'], 3)
YIELD nodeId, coreNumber

// Triangle Count
CALL uni.algo.triangleCount(['Station'], ['CONNECTS'])
YIELD nodeId, triangleCount
```

### Path Finding Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| Dijkstra | `uni.algo.dijkstra` | Shortest weighted path |
| Bellman-Ford | `uni.algo.bellmanFord` | Shortest path with negative weights |
| A* | `uni.algo.astar` | Heuristic shortest path |
| Bidirectional Dijkstra | `uni.algo.bidirectionalDijkstra` | Two-way shortest path |
| K-Shortest Paths | `uni.algo.kShortestPaths` | Multiple shortest paths |
| All Simple Paths | `uni.algo.allSimplePaths` | All paths between nodes |
| APSP | `uni.algo.allPairsShortestPath` | All pairs shortest path |

The start and end are given by node id:

```python
rows = session.query("MATCH (s:Station) WHERE s.name IN ['A', 'C'] RETURN id(s) AS id ORDER BY s.name")
start_id, end_id = [row["id"] for row in rows]
```

```cypher
// Dijkstra shortest path
CALL uni.algo.dijkstra(['Station'], ['CONNECTS'], $start_id, $end_id, 'distance')
YIELD path, distance

// K-Shortest Paths
CALL uni.algo.kShortestPaths(['Station'], ['CONNECTS'], $start_id, $end_id, 5)
YIELD path, cost

// All Pairs Shortest Path
CALL uni.algo.allPairsShortestPath(['Station'], ['CONNECTS'])
YIELD sourceNodeId, targetNodeId, distance
```

With `endNode`, `uni.algo.dijkstra` returns one row for that node, or no row when it cannot be reached or is farther than `maxDistance`. Without it, it returns every node within `maxDistance`.

`uni.algo.bellmanFord`, `sssp`, `allPairsShortestPath`, `diameter` and `metrics` accept negative edge weights, and fail on a cycle of negative weight, where no shortest path exists. `dijkstra`, `bidirectionalDijkstra`, `kShortestPaths` and `harmonicCentrality` are undefined for a negative distance, `maxFlow` and `fordFulkerson` for a negative capacity, and `randomWalk` for a negative probability: they refuse one with an `InvalidArgument` error that names the edge.

### Similarity & Traversal Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| Node Similarity | `uni.algo.nodeSimilarity` | Jaccard similarity |
| Random Walk | `uni.algo.randomWalk` | Random graph traversal |
| Maximal Cliques | `uni.algo.maximalCliques` | Find all maximal cliques |
| Graph Coloring | `uni.algo.graphColoring` | Vertex coloring |

```cypher
// Node Similarity (Jaccard)
CALL uni.algo.nodeSimilarity(['Paper', 'Author'], ['AUTHORED_BY'])
YIELD node1, node2, similarity

// Random Walk
CALL uni.algo.randomWalk(['Paper'], ['CITES'], 10, 5)
YIELD path
```

### Structural Analysis Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| Topological Sort | `uni.algo.topoSort` | DAG ordering |
| Cycle Detection | `uni.algo.hasCycle` | Find cycles |
| Bipartite Check | `uni.algo.isBipartite` | Test bipartiteness |
| Bridges | `uni.algo.bridges` | Find bridge edges |
| Articulation Points | `uni.algo.articulationPoints` | Find cut vertices |
| Elementary Circuits | `uni.algo.elementaryCircuits` | Find simple cycles, by default up to 10 nodes long |

```cypher
// Topological sort (for DAGs)
CALL uni.algo.topoSort(['Paper'], ['CITES'])
YIELD nodeId, order

// Find articulation points
CALL uni.algo.articulationPoints(['Station'], ['CONNECTS'])
YIELD node
```

### Flow & Matching Algorithms

| Algorithm | Procedure | Description |
|-----------|-----------|-------------|
| Maximum Matching | `uni.algo.maxMatching` | Maximum cardinality matching |
| Minimum Spanning Tree | `uni.algo.mst` | MST using Prim/Kruskal |
| Maximum Flow (Dinic) | `uni.algo.maxFlow` | Maximum flow |
| Ford-Fulkerson | `uni.algo.fordFulkerson` | Maximum flow |

```cypher
// Minimum Spanning Tree
CALL uni.algo.mst(['Station'], ['CONNECTS'], 'distance')
YIELD source, target, weight

// Maximum Matching
CALL uni.algo.maxMatching(['Paper', 'Author'], ['AUTHORED_BY'])
YIELD node1, node2
```

---

## Schema DDL

Uni supports Data Definition Language (DDL) statements for managing schema.

### Create Label (Vertex Type)

```cypher
// Create a label with properties
CREATE LABEL Report (
  title STRING NOT NULL,
  year INT32,
  abstract STRING,
  embedding VECTOR(768)
)

// Create label with default values
CREATE LABEL Reviewer (
  name STRING NOT NULL,
  h_index INT32 DEFAULT 0,
  active BOOLEAN DEFAULT true
)
```

A property is optional unless it is `NOT NULL`. (The schema builder of Rust and Python is the other way round: `.property()` and `.vector()` declare a required value, `.property_nullable()` an optional one.)

A `DEFAULT` is stored when an insert does not name the property: Cypher `CREATE` and `MERGE`, bulk loads and `COPY FROM` alike, on labels and edge types. It is evaluated once, when the DDL runs, and must be a constant expression: literals, lists, maps, operators and functions of constants (`DEFAULT date('2020-01-01')`, `DEFAULT 3 + 4`). Variables, parameters, property reads, aggregates and functions without a fixed result (`rand()`, `timestamp()`, `datetime()`) are refused, as is a value the declared type cannot hold. An explicit `NULL` in a write is kept as NULL (a `NOT NULL` property then refuses it). Rows that exist before the default is declared are not backfilled: `ALTER LABEL ... ADD PROPERTY p T DEFAULT v` fills `p` for new rows only.

`NOT NULL` means the same on an edge type as on a label: every write of a relationship (`CREATE`, `MERGE` and its `ON CREATE SET` / `ON MATCH SET`, `SET r.p = null`, `REMOVE r.p`, `SET r = {..}`, `COPY FROM`, bulk loads) that leaves the property missing or null is refused with a constraint error naming the property and the edge type. The check is made when the statement ends, so `CREATE (a)-[r:T]->(b) SET r.p = 1` satisfies it. A `NOT NULL` property declared on a label or edge type that already holds rows applies to every later write: those rows keep reading `null` (they have no value for it), a new row without it is refused, and so is an update that leaves an old row without it.

#### Parameterized container types

Property types can be parameterized, including nested forms:

```cypher
CREATE LABEL Chapter (
  title    STRING,
  embedding VECTOR(384),            // fixed-dimension dense vector
  tags     LIST<STRING>,            // typed list
  tokens   LIST<VECTOR(96)>,        // multi-vector (ColBERT / late-interaction)
  scores   MAP<STRING, FLOAT>,      // typed map (string keys)
  sections MAP<STRING, LIST<INT>>   // nested: map of lists
)
```

`LIST<T>` accepts any element type (scalars, `VECTOR(N)`, nested `LIST`/`MAP`). `MAP<K, V>` requires string keys; `V` may be any scalar or nested container. A `LIST<VECTOR(N)>` property is the storage type for multi-vector search — see [Vector Search — Multi-Vector](../features/vector-search.md#multi-vector-search-colbert-late-interaction).

### Create Edge Type

```cypher
// Create edge type with source/destination constraints
CREATE EDGE TYPE REVIEWED (
  position INT32,
  corresponding BOOLEAN DEFAULT false
) FROM Reviewer TO Report

// Edge type between nodes of one label
CREATE EDGE TYPE COLLABORATES (
  papers_count INT32
) FROM Author TO Author
```

### Alter Schema

```cypher
// Add a property to an existing label
ALTER LABEL Report ADD PROPERTY pages INT32

// Rename a property
ALTER LABEL Report RENAME PROPERTY pages TO page_count

// Drop a property
ALTER LABEL Report DROP PROPERTY abstract
```

`ALTER LABEL` and `ALTER EDGE TYPE` of a name that is not declared are an error.

Values that nodes or relationships already have for a property you add are converted to its type. If one cannot be converted, `ADD PROPERTY` is refused with `UniError::DeclaredTypeConflict` and changes nothing. Only current values count, not those of deleted rows or values replaced since. While an open transaction still reads such an earlier value, the statement is refused with `UniError::PropertyChangeBlocked`; end that transaction and run it again. A snapshot you took by name keeps the earlier value.

`RENAME PROPERTY` and `DROP PROPERTY` change the stored nodes or relationships with the schema: after a rename every value is under the new name, and after a drop it is gone, also if you add a property of that name later. A dropped value comes back only by restoring a snapshot taken before.

- `NOT NULL`, `DEFAULT` and the description follow the new name.
- A label and an edge type with the same name share their properties. Adding, renaming or dropping one with either `ALTER LABEL` or `ALTER EDGE TYPE` does it for the nodes and the relationships. While only the edge type is declared, it says nothing about nodes with a label of that name; declaring the label checks their values.
- Both are refused with `UniError::PropertyChangeBlocked` (Python `UniPropertyChangeBlockedError`), which names everything in the way, while:
    - an index, a constraint or a generated column uses the property; drop it first, and declare it again on the new name;
    - the database has a fork; drop it first, since a fork keeps the names it was created with;
    - a node with the label has another label that declares the property, or the new name, too;
    - a node or relationship has a value under the new name already, in a property that was never declared; remove that value first;
    - the transaction that runs the `ALTER` gave a stored node the label, or changed the labels of a node that has it; commit that first.
- Both write out what is in memory and rewrite the stored property map of every row with the label or type, so on a large label they take a while. Other statements wait meanwhile. A statement, cursor, transaction or bulk load that began before ends with `UniError::StoreRestored` and can be begun again; the transaction that runs the `ALTER` goes on. Like other schema changes, they stay if that transaction is rolled back.
- If the statement times out or is canceled while it waits or looks at the rows, nothing has changed. Once it has begun to change the rows it goes on in the background to its end, although the statement ends with the timeout or cancel error: the next statement waits for it and sees the new names, and closing the database waits for it too. So check the schema before you run it again after a timeout, or give it a longer one.

### Drop Schema Elements

```cypher
// Drop an edge type (must have no edges)
DROP EDGE TYPE REVIEWED

// Drop a label (must have no vertices)
DROP LABEL Report
```

A drop is refused while data carries the label or edge type, counting unflushed writes and the current transaction's own. The error names it and the count, for example `Cannot drop label 'Report': 3 vertices still carry it; remove the label from them or delete them first`. `uni.schema.dropLabel` and `uni.schema.dropEdgeType` refuse the same way. Dropping a name that is not declared is an error, in both forms.

A dropped name is free: `CREATE LABEL`, `CREATE EDGE TYPE` (also with `IF NOT EXISTS`), `uni.schema.createLabel` / `createEdgeType`, the schema builder and a schema file declare it as a new label or type, with new properties and types. Nothing of the old declaration comes back: no property, constraint, index or default.

- The columns of old properties are dropped first, as `ALTER ... DROP PROPERTY` does and with the same effect on other statements, unless the new declaration has the property with the same type.
- The declaration is refused with `UniError::PropertyChangeBlocked` while such a property cannot be dropped: the database has a fork, or a row written under the name after the drop has a value for it. Drop the fork, remove the value, or declare the property again with the type it had.
- On a fork, `fork_schema()` declares a name that primary dropped only if it had no properties. Otherwise declare it on the primary database again.

---

## Constraints

Define and manage data integrity constraints.

### Create Constraints

```cypher
// Unique constraint
CREATE CONSTRAINT paper_doi_unique
ON (p:Paper) ASSERT p.doi IS UNIQUE

// Existence constraint (property must be present)
CREATE CONSTRAINT author_name_exists
ON (a:Author) ASSERT EXISTS(a.name)

// Check constraint (custom validation)
CREATE CONSTRAINT paper_year_valid
ON (p:Paper) ASSERT p.year >= 1900
```

A constraint targets a declared label (`ON (p:Paper)`) or a declared edge type (`ON ()-[r:CITES]-()`); declaring one on a label or edge type the schema does not declare is refused, since schemaless data is not checked. Every kind is enforced for edges as for vertices, on every write path: Cypher `CREATE`, `MERGE`, `SET` and `REMOVE`, `COPY ... FROM`, `bulk_insert_edges`, the bulk writer, forks and promote. A violation fails the write with a constraint error (`UniError::Constraint`, `UniConstraintError` in Python). `SET n:Label` holds the node to that label's constraints as a create would, and `REMOVE n:Label` frees the keys it held.

**When two keys are equal.** UNIQUE and NODE KEY compare values as `=` does: `1` and `1.0` collide, and so do `0.0` and `-0.0`, `[1, 2]` and `[1.0, 2]`, or one instant written in two time zones. `1` and `'1'` do not, nor do `'a'` and `'A'`, two Unicode forms of one text, or a date and its text. `null` and NaN equal nothing, so UNIQUE accepts any number of rows without the property, with `null` or with NaN. NODE KEY requires every property to be present and not null.

`CREATE CONSTRAINT` checks the rows that already exist, flushed or not, before it records anything. When a row breaks the constraint the statement fails with a constraint error that names the constraint and a violating row (for UNIQUE, two rows and their shared value), and the catalog is unchanged: fix or delete those rows and declare it again. A transaction that was open while the constraint was declared is held to it when it commits. A UNIQUE or NODE KEY constraint names only declared properties.

CHECK covers a single `property <op> literal` comparison, where `<op>` is one of `=`, `!=`/`<>`, `>`, `<`, `>=`, `<=` and the literal is an integer, a float, `true`, `false` or a quoted string without spaces. Spacing around the operator does not matter: `ASSERT p.age>=18` and `ASSERT p.age >= 18` are the same constraint. Any other expression is refused when the constraint is declared, with the reason: a comparison joined with `AND`/`OR` (declare one constraint per comparison instead), a function call, or a right-hand side that names a property (`ASSERT p.year >= p.min_year`). Numeric comparisons, including `=` and `!=`, coerce across `Int` and `Float`, so `ASSERT p.score = 5` holds for a stored `5.0`. NaN compares as in a query: it satisfies no comparison except `<>`, so `ASSERT p.score >= 0` refuses it. A missing, `null` or removed property passes; use an `EXISTS(p.prop)` constraint to require presence.

`CREATE CONSTRAINT IF NOT EXISTS` does nothing when a constraint with that name, or one stating the same rule, already exists; without `IF NOT EXISTS` either case is an error. A constraint declared without a name is named after what it states: `{target}_{properties}_unique`, `{target}_{properties}_node_key`, `{target}_{property}_exists` or `{target}_{property}_check` (the name `CREATE LABEL ... UNIQUE` gives). When a different rule already holds that name (a second CHECK on the same property), the name is followed by a digest of the rule, so two constraints never share a name. A `UNIQUE` in a property definition of `CREATE LABEL`, `CREATE EDGE TYPE` or `ALTER ... ADD PROPERTY` declares the same constraint, checked against existing values the same way.

Constraint DDL on a forked session is refused: declare the constraint on primary. A fork opened after that is held to it, and promoting a fork's rows to primary enforces it.

### Show Constraints

```cypher
// List all constraints
SHOW CONSTRAINTS

// Filter by label
SHOW CONSTRAINTS ON (Paper)
```

### Drop Constraints

```cypher
DROP CONSTRAINT paper_doi_unique
DROP CONSTRAINT IF EXISTS paper_doi_unique   // no error when it does not exist
```

---

## Database Management

Administrative commands and procedures for database maintenance.

### BACKUP

Create a backup of the database to a specified destination.

```cypher
// Backup to local path
BACKUP TO './backups/backup_2026_01_17'
```

<!-- doc-run: skip reason="needs an S3 bucket" -->
```cypher
// Backup to S3
BACKUP TO 's3://my-bucket/backups/backup_2026_01_17'
```

A backup is itself a store: open it with `Uni::open("./backups/backup_2026_01_17")` (or the S3 URI) to read or restore from it. It holds the primary's data, indexes, schema, Locy rules, snapshot history and declared plugins; forks are not included. BACKUP flushes first and returns `status`, `snapshot_id`, `objects` and `bytes`. It fails in a fork session, and for a destination that already holds a store. A URL with the same scheme as the database's object store uses its endpoint and credentials. Local paths and `file://` URIs are checked against the file sandbox. A backup interrupted part way is refused at open: delete it and back up again. It can run while the application writes: the copy holds whole commits only. [Operations](operations.md) has the steps to put a backup in the place of a damaged store, and what to keep beside it.

### CHECKPOINT

Flush L0 to L1 so recent writes become part of a durable snapshot boundary.

```cypher
CHECKPOINT
```

### VACUUM

Flush and compact all L1 runs into L2 for storage hygiene. This frees no disk space;
`CALL uni.admin.compact()` does.

```cypher
VACUUM
```

An `AuthzPolicy` sees the action `dbms` for `BACKUP`, `VACUUM` and `COPY`; `BACKUP` and
`COPY … TO` also need `read`, and `COPY … FROM` `write`. `CHECKPOINT` needs `write`. See
[Authorizing statements](../plugins/trust-and-capabilities.md#authorizing-statements).

### Running administrative procedures

`uni.admin.compact`, `uni.admin.snapshot.create`, `uni.admin.snapshot.restore`,
`uni.admin.snapshot.delete` and `uni.admin.verifyEdgeEndpoints` change the database as a whole, so they are
not reads: `session.query()`, a session prepared query, a pinned session, a
read-only handle and a `VERSION AS OF` statement refuse them with the read-only
error. Run them with `session.run()` (Rust `Session::run`, Python
`session.run()`, the `uni query` CLI), which executes them outside any
transaction — `snapshot.restore`, `snapshot.delete` and `verifyEdgeEndpoints`
refuse to run inside one. An `AuthzPolicy` sees the action `dbms` for them. `compactionStatus()` and
`snapshot.list()` are reads and run anywhere.

### Compaction

```cypher
// Trigger storage compaction
CALL uni.admin.compact()
YIELD tables_optimized, fragments_removed, fragments_added, bytes_reclaimed, duration_ms

// Check compaction status
CALL uni.admin.compactionStatus()
YIELD l1_runs, l1_estimated_bytes, in_progress, pending
```

### Edge endpoint verification

A store written by an earlier release may hold edges whose endpoints violate
their type's declared labels, so the planner does not narrow an unlabelled
endpoint of those types until they are verified:

```python
# One declared edge type by name; without an argument, every unverified one
session.run("""
    CALL uni.admin.verifyEdgeEndpoints('CITES')
    YIELD edge_type, edges_checked, source_violations, target_violations, conformance
""")
```

A type with no violation is recorded `verified` and saved at once; one with
violations stays `unverified` and its edges stay readable (delete them, then
verify again). The whole LDBC SF1 store (15 types, 13M edges) verifies in about
12 s. Run it outside a transaction: it waits up to 10 s for transactions opened
before it to finish, then fails. A fork created, or a snapshot taken, before
the verification does not use it, and restoring such a snapshot withdraws it.

Verification is no longer what keeps `MATCH ()-[r:R]->()` fast. When the
source cannot be narrowed to a label (an unverified type, a type with several
declared source labels, `[:R|S]`, or no type), the query reads its sources
from the relationship type's adjacency rather than scanning every vertex, with
the same results. At LDBC SF1, `MATCH ()-[w:WORK_AT]->() RETURN count(w)` on an
unverified store went from about 6 s to about 0.12 s. Inside a read-write
transaction every vertex is still read, so that concurrent changes to them
conflict as before.

Opening a store that an earlier release wrote to after a type was `enforced`
or `verified` (an unflushed WAL segment or a flush from that release) sets
every such type back to `unverified`, logs a warning naming them, and saves
that: the earlier release did not check endpoints. Verify again to restore
narrowing.

A `SET` or `REMOVE` cannot change a relationship's endpoints or type: a map
carrying `_eid`, `_src`, `_dst` and `_type` that names other ones than the
stored edge is refused with `EdgeIdentityChange` (Python
`UniEdgeIdentityError`).

### Snapshots

```cypher
// Create a named snapshot
CALL uni.admin.snapshot.create('before_migration')
YIELD snapshot_id

// List available snapshots
CALL uni.admin.snapshot.list()
YIELD snapshot_id, name, created_at, version_hwm
```

Restore and delete take the snapshot's id, not its name. `session.run()` takes no parameters, so write the id into the statement or set it as a [session variable](#session-variables), or call the method of the database:

```python
snapshots = session.query("CALL uni.admin.snapshot.list() YIELD snapshot_id, name")
snapshot_id = next(row["snapshot_id"] for row in snapshots if row["name"] == "before_migration")

# Restore to a snapshot (data and schema), by id
session.params().set("snapshot_id", snapshot_id)
session.run("CALL uni.admin.snapshot.restore($session.snapshot_id) YIELD status")
# the same: db.restore_snapshot(snapshot_id)

# Delete a snapshot, releasing the storage versions it pins
session.run("CALL uni.admin.snapshot.delete($session.snapshot_id) YIELD status")
# the same: db.delete_snapshot(snapshot_id)
```

A restore puts the whole database back: everything written after the snapshot is gone, and so is what was declared after it. It is refused while a transaction is open or the database has a fork, and for a snapshot that a flush made rather than `snapshot.create` or `db.create_snapshot`. Read [Restoring a Snapshot](../features/snapshots-time-travel.md#restoring-a-snapshot) before you rely on it.

### Schema Introspection

```cypher
// List all labels
CALL uni.schema.labels()
YIELD label, propertyCount, nodeCount, indexCount
RETURN label, nodeCount

// List all relationship types
CALL uni.schema.relationshipTypes()
YIELD type, sourceLabels, targetLabels, propertyCount
RETURN type

// sourceLabels and targetLabels are lists
CALL uni.schema.relationshipTypes()
YIELD type, sourceLabels
WHERE 'Paper' IN sourceLabels
RETURN type

// List all edge types (alias)
CALL uni.schema.edgeTypes()
YIELD type, sourceLabels, targetLabels, propertyCount

// List all indexes; `properties` is a list
CALL uni.schema.indexes()
YIELD name, type, label, properties, state
WHERE type = 'VECTOR'
RETURN name, label

// List all constraints; `target` is `(:Label)` or `[:TYPE]`, as SHOW CONSTRAINTS writes it
CALL uni.schema.constraints()
YIELD name, type, label, properties, enabled, target
RETURN name, type, target

// Get detailed label info
CALL uni.schema.labelInfo('Paper')
YIELD property, dataType, nullable, indexed, unique
RETURN property, dataType
```

### Schema DDL Procedures

Create and modify schema at runtime via procedures. They are schema writes,
not reads: run them with `session.run()` (an auto-commit transaction) or in a
transaction; `session.query()` refuses them. An `AuthzPolicy` sees the action
`schema`.

```cypher
// Create a new label
CALL uni.schema.createLabel('Product', {
  properties: {
    name: { type: 'STRING', nullable: false },
    sku: { type: 'STRING' },
    price: { type: 'FLOAT64' },
    embedding: { type: 'VECTOR(384)' }   // a vector type needs its dimension
  }
})

// Create an edge type
CALL uni.schema.createEdgeType('PURCHASED', ['Customer'], ['Product'], {
  properties: {
    quantity: { type: 'INT32' },
    timestamp: { type: 'DATETIME' }
  }
})

// Create an index
CALL uni.schema.createIndex('Product', 'name', { type: 'BTREE' })

// Create a vector index
CALL uni.schema.createIndex('Product', 'embedding', {
  type: 'VECTOR'
})

// Create a constraint on a label or an edge type ('UNIQUE', 'NODE_KEY' or 'EXISTS')
CALL uni.schema.createConstraint('Product', 'UNIQUE', ['sku'])
CALL uni.schema.createConstraint('CITES', 'EXISTS', ['year'])

// Drop operations; a name that does not exist is an error
CALL uni.schema.dropConstraint('Product_sku_unique')
CALL uni.schema.dropIndex('Product_name_btree')
CALL uni.schema.dropEdgeType('PURCHASED')
CALL uni.schema.dropLabel('Product')
```

Property types in `createLabel` and `createEdgeType` are `STRING`, `INT` (`INTEGER`,
`INT64`), `INT32`, `FLOAT` (`FLOAT64`, `DOUBLE`), `FLOAT32`, `BOOL` (`BOOLEAN`),
`DATETIME`, `DATE`, `BTIC`, `VECTOR(N)`, `LIST<T>` and `MAP<STRING, V>`. The drop procedures
take the name alone; an index or constraint created by a procedure without a `name` is
named `{label}_{property}_{type}` (for example `Product_name_btree`), and a constraint
as Cypher names it (`Product_sku_unique`), as `SHOW INDEXES` and `SHOW CONSTRAINTS` list.
`createConstraint` targets a declared label or a declared edge type (a name declared as
both is refused as ambiguous: use `CREATE CONSTRAINT`), checks the rows the target already
holds like `CREATE CONSTRAINT`, and does nothing when the same rule is already recorded.

---

## CRDT Properties

Uni supports CRDT (Conflict-free Replicated Data Type) properties for distributed, eventually-consistent data. CRDT properties can be defined in the schema and manipulated via Cypher.

### Schema Definition

Declare CRDT properties with the schema builder:

```rust
use uni_db::{CrdtType, DataType};

db.schema()
    .label("Page")
        .property_nullable("title", DataType::String)
        .property_nullable("view_count", DataType::Crdt(CrdtType::GCounter))
        .property_nullable("tags", DataType::Crdt(CrdtType::ORSet))
        .property_nullable("metadata", DataType::Crdt(CrdtType::LWWMap))
    .apply()
    .await?;
```

In Python, `CrdtType.G_COUNTER`, `OR_SET`, `LWW_MAP` and so on are functions, so call them:

```python
from uni_db import CrdtType, DataType

(
    db.schema()
    .label("Page")
    .property_nullable("title", DataType.STRING())
    .property_nullable("view_count", DataType.crdt(CrdtType.G_COUNTER()))
    .property_nullable("tags", DataType.crdt(CrdtType.OR_SET()))
    .property_nullable("metadata", DataType.crdt(CrdtType.LWW_MAP()))
    .apply()
)
```

Cypher DDL accepts only `GCOUNTER` and `LWWREGISTER`:

```cypher
CREATE LABEL Visit (day STRING, views GCOUNTER)
```

### Supported CRDT Types

A CRDT value is written and read as its *payload*, a map with the kind `t` and the state `d`:

| Type | Description | Payload |
|------|-------------|---------|
| `GCounter` | Grow-only counter | `{t: 'gc', d: {counts: {actor: n}}}` |
| `GSet` | Grow-only set | `{t: 'gs', d: {elements: [..]}}` |
| `ORSet` | Add/remove set (add-wins) | `{t: 'os', d: {dots: {element: [[actor, n]]}, vv: {actor: n}}}` |
| `LWWRegister` | Single value (last-writer-wins) | `{t: 'lr', d: {value: v, timestamp: n}}` |
| `LWWMap` | Key-value map (per-key LWW) | `{t: 'lm', d: {map: {key: {value: v, timestamp: n}}}}` |
| `Rga` | Ordered sequence | Built with the `uni-crdt` crate |

### Updating CRDT Properties

Write a payload with `CREATE` or `SET`. A `SET` *merges* it into the stored value instead of replacing it; any other value, a plain number for a counter say, is refused:

```cypher
// 5 views counted by node_a
CREATE (:Page {title: 'Home', view_count: {t: 'gc', d: {counts: {node_a: 5}}}})

// 3 views counted by node_b: merged with the 5 of node_a
MATCH (p:Page {title: 'Home'})
SET p.view_count = {t: 'gc', d: {counts: {node_b: 3}}}
```

A counter holds one total for each actor, and a merge keeps the larger of two totals of one actor. So an actor writes its new total, not the increment.

### Querying CRDT Properties

Reading the property gives the payload, not a total or a list. Take what you need out of it:

```cypher
// {t: 'gc', d: {counts: {node_a: 5, node_b: 3}}}
MATCH (p:Page)
RETURN p.view_count

// The total: 8
MATCH (p:Page)
WITH p.view_count.d.counts AS counts
RETURN reduce(total = 0, k IN keys(counts) | total + counts[k]) AS views

// The elements of an ORSet
MATCH (p:Page) WHERE p.tags IS NOT NULL
RETURN keys(p.tags.d.dots) AS tags
```

### CRDT Kinds and Plugins

!!! warning "No `crdt.*` Cypher functions exist"
    Earlier revisions of this page documented a `crdt.increment()` /
    `crdt.orset_add()` / `crdt.map_put()` family plus an 18-function table.
    **None of those functions is registered anywhere in the codebase** and none
    ever was. They are removed here rather than reworded.

CRDTs are a **plugin surface**, not a set of query-language functions. A provider
implements `CrdtKindProvider` and registers a named kind on the registrar; merge
semantics then apply automatically when concurrent writes to that property are
reconciled.

The built-in kinds (`crates/uni-plugin-builtin/src/crdts.rs`) are:

| Kind id | Semantics |
|---|---|
| `lww-register` | Last-writer-wins single value (equal timestamps keep the larger value, so merge order does not matter) |
| `or-set` | Observed-remove set (add wins over concurrent remove) |
| `g-counter` | Grow-only counter |
| `mv-register` | Multi-value register (keeps concurrent siblings) |
| `rga` | Replicated growable array (ordered sequence) |

```rust
// Registration is the extension point; there is no Cypher-level CRDT call.
r.crdt_kind(CrdtKind::new("g-counter"), Arc::new(GCounterProvider))?;
```

Declare a CRDT-typed property through the schema (`DataType::Crdt(..)`) and write
its payload with `SET` as above; the registered provider merges concurrent updates.

### Distributed Sync

CRDT properties enable conflict-free synchronization across distributed nodes:

```
┌─────────────┐         ┌─────────────┐
│   Node A    │◄───────►│   Node B    │
│             │         │             │
│ increment   │         │ increment   │
│ view_count  │         │ view_count  │
│    +5       │         │    +3       │
└──────┬──────┘         └──────┬──────┘
       │                       │
       └───────────┬───────────┘
                   │
                   ▼
            ┌─────────────┐
            │   Merged    │
            │ view_count  │
            │     = 8     │
            └─────────────┘
```

For detailed CRDT semantics and merge behavior, see [CRDT Types](../concepts/crdt-types.md).

---

## Cypher Feature Status

| Feature | Status |
|---------|--------|
| MATCH (basic patterns) | Stable |
| WHERE (comparisons, boolean) | Stable |
| RETURN, ORDER BY, LIMIT, SKIP | Stable |
| Aggregations (COUNT, SUM, AVG, MIN, MAX, COLLECT) | Stable |
| Window Functions (OVER clause) | Stable |
| Scalar Functions (40+ functions) | Stable |
| CREATE (nodes and relationships) | Stable |
| WITH clause | Stable |
| UNWIND | Stable |
| CALL procedures | Stable |
| Index management | Stable |
| JSON Full-Text Search (CONTAINS) | Stable |
| Variable-length paths (`*1..3`) | Stable |
| MERGE | Stable |
| SET / REMOVE | Stable |
| DELETE / DETACH DELETE | Stable |
| UNION / UNION ALL | Stable |
| EXPLAIN (with index usage) | Stable |
| Temporal Queries (`uni.temporal.validAt`, `VALID_AT`) | Stable |
| Schema DDL (CREATE/ALTER/DROP LABEL) | Stable |
| Schema DDL Procedures (`uni.schema.createLabel`, etc.) | Stable |
| Constraints (UNIQUE, EXISTS, CHECK) | Stable |
| Composite Key Constraints | Stable |
| Graph Algorithms (`uni.algo.*`) | Stable |
| CRDT Properties | Stable |
| Database Management (BACKUP, COPY, compaction) | Stable |
| Snapshots (create, list, restore) | Stable |
| Schema Introspection (`uni.schema.*`) | Stable |
| Inverted Index (`CREATE INVERTED INDEX`, or `uni.schema.createIndex` type `INVERTED`; the planner uses it to narrow scans to candidate rows) | Used as a scan prefilter |
| OPTIONAL MATCH | Stable |
| Subqueries (EXISTS, CALL) | Stable |
| WITH RECURSIVE (CTEs) | Stable |
| Profiling (`query_with(...).profile()`) | Stable |
| Session Variables (`$session.*`) | Stable |
| Multi-label Nodes | Stable |
| Regular Expression Matching (`=~`) | Stable |
| shortestPath with Hop Constraints (`*1..5`) | Stable |
| Quantified Path Patterns (`(( … )){n,m}`) | Stable |
| Group Variables in Quantified Patterns | Stable |
| BTree Index STARTS WITH Optimization | Stable |

---

## Next Steps

- [Vector Search](vector-search.md) — Semantic similarity queries
- [Data Ingestion](data-ingestion.md) — Bulk import and streaming writes
- [Performance Tuning](performance-tuning.md) — Query optimization strategies
- [Operations](operations.md) — Backup, restore and running a store
- [Troubleshooting](../reference/troubleshooting.md) — Common issues and solutions
