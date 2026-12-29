# Schema & Indexing

Uni lets you define schema, constraints, and indexes to enforce correctness and speed up queries. You can start schemaless and evolve toward typed properties.

## What It Provides

- Typed properties, and [constraints](#constraints): unique, node key, exists and check.
- [Scalar indexes](#scalar-indexes) for equality, ranges, intervals and points, and inverted indexes for lists.
- Vector indexes: 8 single-vector ANN algorithms with quantization options, sparse vectors, and MUVERA for multi-vector (ColBERT) columns. See [Vector Search](vector-search.md).
- Full-text indexes over text and JSON. See [Full-Text + JSON Search](full-text-json-search.md).
- Fast predicate pushdown and index usage in the planner.

<!-- doc-run: cypher -->

## Example

=== "Rust"
    ```rust
    use uni_db::{DataType, IndexType, ScalarType, Uni};

    let db = Uni::open("./my_db").build().await?;

    db.schema()
        .label("User")
            .property("email", DataType::String)
            .property("age", DataType::Int64)
            .index("email", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await?;

    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")

    db.schema() \
        .label("User") \
            .property("email", "string") \
            .property("age", "int64") \
            .index("email", "btree") \
            .done() \
        .apply()
    ```

In the schema builder `.property()` and `.vector()` declare a value every node must have, and `.property_nullable()` one it may lack. In Cypher it is the other way round: `CREATE LABEL User (email STRING NOT NULL, age INT)` requires only what says `NOT NULL`. To change a declared label, see [ALTER](../guides/cypher-querying.md#alter-schema); for the choice between typed and schemaless data, [Schema Design](../guides/schema-design.md).

## Constraints

```cypher
CREATE LABEL Member (email STRING, first STRING, last STRING, age INT)

CREATE EDGE TYPE RATED (day STRING, stars INT) FROM Member TO Member

// No two members share an email
CREATE CONSTRAINT member_email ON (m:Member) ASSERT m.email IS UNIQUE

// Several properties together, all required: the names stand without a variable
CREATE CONSTRAINT member_name ON (m:Member) ASSERT (first, last) IS NODE KEY

// The property must be there
CREATE CONSTRAINT member_has_email ON (m:Member) ASSERT EXISTS(m.email)

// Any condition over the node
CREATE CONSTRAINT member_age ON (m:Member) ASSERT m.age >= 0

// The same on relationships
CREATE CONSTRAINT rated_stars ON ()-[r:RATED]-() ASSERT r.stars <= 5

SHOW CONSTRAINTS
```

| Kind | Written as | Refuses |
|---|---|---|
| Unique | `x.p IS UNIQUE`, `(p, q) IS UNIQUE` | A second node or relationship with the same value. One without a value (or without one of several) is not compared. |
| Node key | `x.p IS NODE KEY`, `(p, q) IS NODE KEY` | The same, and a missing value |
| Exists | `EXISTS(x.p)`, or `NOT NULL` in the declaration of the property | A missing value |
| Check | any condition | An entity for which it is false; null passes |

A constraint is checked when a statement ends, on the rows it leaves, so one clause may create a node and a later one complete it:

```cypher
CREATE (m:Member {email: 'ada@example.com'})
SET m.first = 'Ada', m.last = 'Lovelace'
```

A violation raises `UniError::Constraint` (Python `UniConstraintError`), and the transaction can only be rolled back. If two open transactions write the same key, the second to commit fails with the retriable `ConstraintConflict`. See [Constraints](../guides/cypher-querying.md#constraints) in the Cypher guide for more.

## Scalar Indexes

Create one with `CREATE INDEX name FOR (n:Label) ON (n.property)`, with `uni.schema.createIndex`, or with `.index(...)` in the schema builder. The kinds are BTree (the default), Bitmap and Hash, which is stored as a BTree; all three serve the same predicates. A fourth kind, `LABEL_LIST`, can be created on a list, but no query uses it: take an inverted index. [Indexing](../concepts/indexing.md) describes how the planner picks an index.

```cypher
CREATE LABEL Trip (day DATETIME, leaves TIME, span BTIC, place POINT, tags LIST<STRING>, attrs MAP<STRING, INT>)

CREATE INDEX trip_day FOR (t:Trip) ON (t.day)

CREATE INDEX trip_seats FOR (t:Trip) ON (t.attrs.seats)

CREATE INVERTED INDEX trip_tags FOR (t:Trip) ON (t.tags)
```

What an index on each type serves. In every case the other side is a constant: a literal, a parameter, or a function of constants.

| Property type | Served by the index | Reads the whole label |
|---|---|---|
| `STRING`, numbers, `BOOL`, `DATE` | `=`, `<`, `<=`, `>`, `>=`, `IN`, a value in a pattern map, `IS NULL`, `IS NOT NULL`, and `STARTS WITH` on a string | `<>`, `ENDS WITH`, `CONTAINS`, `=~` |
| `DATETIME` | `=`, `<`, `<=`, `>`, `>=`, `IN` and a value in a pattern map, with a constant `DATETIME`, compared by its instant | `<>`, other types |
| `TIME` | As `DATETIME`, with a constant `TIME`, compared by UTC time. Times do not wrap at midnight: `time('23:00-05:00')` is after `time('04:00Z')`. | `<>`, `localtime` and other types. A `localtime` stored in a `TIME` property matches no comparison with a `TIME`, indexed or not. |
| `BTIC` | `btic_overlaps`, `btic_contains`, `btic_during`, `btic_before`, `btic_after`, `btic_meets`, `btic_starts`, `btic_finishes`, `btic_equals`, `btic_disjoint`, `btic_adjacent` with the property as either argument; `btic_contains_point(p, t)` with an integer in milliseconds, a datetime or a date; `=` and `IN` with intervals; `btic_lo(p)` and `btic_hi(p)` compared with a datetime | Everything else |
| `POINT`, `POINT3D`, `GEOPOINT` | `point.withinBBox(p, lowerLeft, upperRight)`, where a geographic box may cross the antimeridian, and `distance(p, c) < r` or `<= r`, in either order. The constant has the CRS of the property; another one raises the same error as without the index. The z of a 3-D point is not indexed. | `=` and ordering |
| `MAP<STRING, T>`, on a key: `ON (n.m.k)`, or `'m.k'` as the property name | `n.m.k =`, `<`, `<=`, `>`, `>=`, `IN` with constants of `T`, a string, integer or float type (an integer against a float map too). Each key can have its own index; a map without the key counts as null. | The map as a whole |
| `LIST<STRING>`, with `CREATE INVERTED INDEX` | `ANY(x IN n.tags WHERE x IN ['a', 'b'])` | Other list predicates |

On `DATETIME`, `TIME`, `BTIC`, points and map keys the index is built on hidden columns that Uni fills itself; they never show up as properties.

A type that no scalar index serves is refused, with the kind that fits:

| Type | Index instead |
|---|---|
| `LIST<STRING>` | `CREATE INVERTED INDEX` |
| `VECTOR`, a list of vectors | `CREATE VECTOR INDEX` |
| `JSON` | `CREATE JSON FULLTEXT INDEX`, or declare a typed `MAP` and index a key |
| `MAP` as a whole | an index on `n.m.<key>` |
| other lists, `DURATION` (durations have no order) | none; queries read the label |

A `DURATION` or `JSON` BTree made before 7.0.0 keeps working. An index on a property the label does not declare is refused as well.

### What an Index Changes

An index never changes which rows a query returns: the predicate is still applied to every row the index reads. It can change whether a query fails. A predicate that raises an error on some row (for example `a.doc.n CONTAINS '7'` on a row whose `doc` is a string, not a map) raises it without the index, but with the index that row may never be read, and the query answers without it.

An index name names one index: `CREATE INDEX i …` is refused when `i` is already an index on another label or property, or of another kind (drop it first, or choose another name); repeating the same declaration, or `IF NOT EXISTS`, is not an error. An expression that is not a property chain, such as `n.m.a + 1`, is an expression index, not a key path into the map. No query uses an expression index yet.

## Use Cases

- Enforcing data consistency in production.
- Speeding up high-selectivity filters and joins.
- Adding indexes incrementally as query patterns stabilize.

## When To Use

Start with a minimal schema for agility, then add indexes and constraints once your access patterns are clear.
