# Schema Design Guide

<!-- doc-run: cypher -->

A well-designed schema is crucial for performance, maintainability, and query efficiency. This guide covers best practices for modeling your domain in Uni.

To try the Cypher examples, open a database and run them with `session.run(...)`:

```python
import uni_db

db = uni_db.Uni.temporary()  # or Uni.open("./my-graph")
session = db.session()
```

## Schema Design Principles

### 1. Model the Domain, Not the Queries

Design your schema around your domain entities, not specific queries:

```
✓ Good: Entities represent real-world concepts
  Paper, Author, Venue, Citation

✗ Bad: Entities shaped by specific queries
  PaperWithAuthorNames, RecentPapersByVenue
```

### 2. Use Labels for Types, Not States

Labels define entity types, not transient states:

```
✓ Good: Labels are stable types
  :Paper, :Author, :Venue

✗ Bad: Labels represent changeable states
  :PublishedPaper, :DraftPaper, :RetractedPaper
  (Use a "status" property instead)
```

### 3. Relationships Are First-Class

Graph relationships are powerful—use them:

```
✓ Good: Relationships as edges
  (paper)-[:AUTHORED_BY]->(author)
  (paper)-[:CITES]->(cited)

✗ Bad: Relationships as properties
  Paper { author_ids: ["a1", "a2"] }
```

### 4. Keep Vertices Focused

Each vertex should represent one cohesive entity:

```
✓ Good: Focused vertex
  Paper { title, year, abstract }

✗ Bad: Kitchen sink vertex
  Paper { title, year, author_name, venue_name, citation_count }
  (author_name, venue_name should be separate vertices)
```

---

## Labels

### Naming Conventions

| Convention | Example | Rationale |
|------------|---------|-----------|
| Singular nouns | `:Paper` | Represents one entity |
| PascalCase | `:ResearchPaper` | Standard convention |
| Descriptive | `:AcademicPaper` | Clear meaning |
| Avoid abbreviations | `:Organization` not `:Org` | Readable |

### Label Granularity

**Too Few Labels:**
```
// All entities in one label - hard to query efficiently
:Entity { type: "paper", ... }
:Entity { type: "author", ... }
```

**Too Many Labels:**
```
// Fragmented - complex schema, poor caching
:NeurIPSPaper, :ICMLPaper, :ICLRPaper, :ArXivPaper
```

**Just Right:**
```
// Labels represent fundamental types
:Paper { venue: "NeurIPS" }  // venue is a property
:Author
:Venue
```

### Label Hierarchy Considerations

Uni supports multi-label vertices — each vertex can have one or more labels. The complete label set is stored as a `_labels: List<Utf8>` column in every per-label table. For modelling hierarchies you can use multi-labels directly, or consider these patterns:

```cypher
// Option 1: Multi-label vertex (preferred)
CREATE (p:Paper:ConferenceSubmission {title: "..."})

// Option 2: Property-based classification
CREATE (:Paper {paper_type: "research", venue_type: "conference"})

// Option 3: Composition via edges
CREATE (paper:Paper)-[:IN_CATEGORY]->(category:Category)
```

---

## Edge Types

### Naming Conventions

| Convention | Example | Rationale |
|------------|---------|-----------|
| UPPER_SNAKE_CASE | `:AUTHORED_BY` | Visually distinct from labels |
| Verb phrases | `:CITES`, `:BELONGS_TO` | Describes relationship |
| Past tense or present | `:WROTE` or `:WRITES` | Consistent style |
| Active voice | `:CITES` not `:CITED_BY` | Clear direction |

### Direction Semantics

Choose direction based on typical query patterns:

```
// Natural reading direction: subject -[verb]-> object
(paper)-[:CITES]->(cited_paper)      // Paper cites another paper
(paper)-[:AUTHORED_BY]->(author)     // Paper is authored by author
(author)-[:WORKS_AT]->(institution)  // Author works at institution

// Query from either direction
MATCH (a:Author)<-[:AUTHORED_BY]-(p:Paper)  // Find author's papers
MATCH (p:Paper)-[:AUTHORED_BY]->(a:Author)  // Find paper's authors
```

### Edge Properties

Use edge properties sparingly for relationship metadata:

```json
{
  "edge_types": {
    "AUTHORED_BY": {
      "id": 1,
      "src_labels": ["Paper"],
      "dst_labels": ["Author"]
    }
  },
  "properties": {
    "AUTHORED_BY": {
      "position": { "type": "Int32" },      // Author order
      "contribution": { "type": "String" }   // Role: "lead", "contributor"
    }
  }
}
```

**When to Use Edge Properties:**
- Relationship metadata (timestamps, weights, roles)
- Data specific to the relationship, not the connected vertices

**When to Avoid Edge Properties:**
- Data that every vertex query needs (edge properties are read only when the edge is traversed)
- Large data (embeddings, documents)

---

## Property Design

### Data Type Selection

| Data Type | Use Case | Example |
|-----------|----------|---------|
| `String` | Text, identifiers | title, name, doi |
| `Int32` | Small integers | year, count |
| `Int64` | Large integers | timestamp_ms, big_count |
| `Float64` | Decimal values | price, score |
| `Bool` | Flags | is_published, is_retracted |
| `Timestamp`, `DateTime` | Date/time, 1677-09-21 to 2262-04-11 | created_at, published_at |
| `Date` | Calendar dates of any year | born_on, founded_on |
| `Btic` | Temporal intervals with granularity | valid_period, event_when |
| `Vector` | Embeddings | embedding, image_vector |
| `List<T>` | Typed arrays | tags (`List<String>`), scores (`List<Float64>`) |
| `List<Vector>` | Multi-vector (ColBERT / late-interaction) | tokens (`List<Vector(96)>`) |
| `Map<K, V>` | Typed string-keyed maps | scores (`Map<String, Float64>`) |
| `Json` | Semi-structured | metadata, config |
| `Bytes` | Raw binary blobs | image, audio, pdf, model_weights |

### Nullability

Be intentional about nullable properties:

```json
{
  "Paper": {
    // Required: every paper has these
    "title": { "type": "String", "nullable": false },

    // Optional: not all papers have these
    "abstract": { "type": "String", "nullable": true },
    "doi": { "type": "String", "nullable": true }
  }
}
```

In the schema builder (Rust and Python), `.property()` and `.vector()` declare a **required** value and `.property_nullable()` an optional one. In Cypher DDL it is the other way round: a property is optional unless it says `NOT NULL`.

### Property Naming

| Convention | Example | Notes |
|------------|---------|-------|
| snake_case | `created_at` | Consistent with JSON |
| Descriptive | `citation_count` not `cc` | Self-documenting |
| No prefixes | `title` not `paper_title` | Label provides context |

**Reserved names.** A few names belong to the engine. A write that sets a
property named `overflow_json`, `_vid`, `_uid`, `_eid`, `_labels`,
`_label`, `_type`, `_type_name`, `_src`, `_dst`, `_src_vid`, `_dst_vid`,
`_all_props`, `_score`, `_fwd`, `_deleted`, `_version`, `_created_at`,
`_updated_at`, Lance's row columns (`_rowid`, `_rowaddr`, `_rowoffset`,
`_row_created_at_version`, `_row_last_updated_at_version`), `__set_struct__`
or `__with_passthrough__`, or one starting with `_gen_`, `__fde_`, `__jfts_`,
`__key_` or `__alias_of__` — through `CREATE`, `SET`, `MERGE`, bulk insert, the bulk
writer or the Python API — fails with
`UniError::InvalidIdentifier` (Python: `UniInvalidIdentifierError`), declared
label or not. Any other name is yours, including one that starts with `_`: an
undeclared `_source` or `__tag` property reads back like any other, through
`n._source`, `keys(n)`, `properties(n)`, `n {.*}`, the returned node and Locy.
Declaring a property cannot use a leading `_` at all, nor `ext_id`, `eid`,
`src_vid`, `dst_vid` or `op`. `ext_id` is the vertex's external id; `eid`,
`src_vid`, `dst_vid`, `op`, `type`, `labels` and `props_json` work as
undeclared properties.

**Characters a declared property cannot use.** A declared property is a storage
column, and a column name cannot contain `.` or a backtick: declaring one fails
with a schema error (through `CREATE LABEL`, `CREATE EDGE TYPE`,
`ALTER … ADD PROPERTY`, rename, and the schema builder). Such a name still works
as an undeclared property, written with backticks in Cypher (`` n.`a.b` ``,
`` n.`has``tick` ``). Spaces, keywords and other punctuation are fine in a
declared name.

**Case matters.** `Paper` and `paper` are two labels, and `KNOWS` and `knows`
two relationship types, in queries, schema calls, bulk loads, procedures, forks
and authorization policies. A read that names a declared name in another case finds
nothing of it and warns: ``There is no label `paper`; did you mean `Paper`?``. For a
name that is only in the data, never declared, there is no such hint.

**Labels and relationship types may hold any character**, declared or not, written
with backticks in Cypher (`` (:`Pull Request`) ``, `` -[:`IN/OUT`]-> ``). A name with
whitespace, a control character, `/`, `\` or `?` is stored under an escaped file
name. A name may have any length.

**File names.** Some file systems ignore case, so only one spelling of a name is
used for a file as it is: `Paper` for labels, `KNOWS` for relationship types and
`title` for indexed properties. The table of any other name, such as
`ResearchPaper` or `knows`, has a hash before its name
(`c<hash>-vertices_ResearchPaper.lance`). A name too long for a file is cut after a
longer hash (`h<hash>-vertices_…`). Tables written by releases before 7.0.0
keep their files.

### Avoid Property Bloat

```
✓ Good: Focused properties
  Paper { title, year, venue, abstract, doi }

✗ Bad: Everything on one vertex
  Paper {
    title, year, venue, abstract, doi,
    author_names,        // Should be vertex + edge
    all_citations,       // Should be edges
    raw_pdf_bytes,       // Too large
    processing_status    // Transient state
  }
```

---

## Vector Properties

### Dimension Planning

Vector dimensions are immutable after schema creation:

```json
{
  "embedding": {
    "type": "Vector",
    "dimensions": 768  // Cannot change later
  }
}
```

The declared dimension is enforced at write time (since 2.5.0): a wrong-length vector fails with a `TypeError` naming the declared and actual lengths, and an auto-embed model whose output width differs from the declared dimension errors, naming the embedding alias. Re-applying an identical schema is idempotent, but re-declaring an existing property with a different type or dimension (e.g. `VECTOR(4)` → `VECTOR(8)`) raises a schema conflict error (Python: `UniSchemaError`) — use a new property name (see [Embedding Versioning](#embedding-versioning)) or migrate the data.

**Choosing Dimensions:**

| Model Family | Typical Dimensions | Notes |
|--------------|-------------------|-------|
| Sentence Transformers | 384-768 | General text |
| OpenAI embeddings | 1536-3072 | Commercial |
| CLIP | 512-768 | Multimodal |
| Custom | Varies | Match your model |

### Multiple Embeddings

For different embedding types, use separate properties:

```json
{
  "Paper": {
    "title_embedding": { "type": "Vector", "dimensions": 384 },
    "abstract_embedding": { "type": "Vector", "dimensions": 768 },
    "figure_embedding": { "type": "Vector", "dimensions": 512 }
  }
}
```

### Multi-Vector (ColBERT) Properties

For late-interaction retrieval, store **many vectors per row** (one per token) in a `List<Vector(dim)>` property. Multi-vectors must be schema-declared — they cannot live on a schemaless property:

```cypher
CREATE LABEL Document (
  title  STRING,
  tokens LIST<VECTOR(96)>   // per-token (ColBERT) vectors
)
```

Pair it with a MUVERA index for fast first-stage retrieval, then exact MaxSim re-ranking. See [Vector Search — Multi-Vector](../features/vector-search.md#multi-vector-search-colbert-late-interaction).

### Typed Collection Properties

Beyond vectors, properties can declare typed collections — `List<T>` and string-keyed `Map<K, V>`, including nested forms:

```cypher
CREATE LABEL Article (
  tags     LIST<STRING>,             // typed list
  scores   MAP<STRING, FLOAT>,       // typed map
  sections MAP<STRING, LIST<INT>>    // nested
)
```

Use a typed collection when the shape is known (it stores compactly and validates on write); fall back to `Json` for ad-hoc, varying structures.

### Embedding Versioning

When upgrading embedding models:

```json
{
  "Paper": {
    // Current
    "embedding": { "type": "Vector", "dimensions": 768 },

    // Legacy (deprecated)
    "embedding_v1": { "type": "Vector", "dimensions": 384 }
  }
}
```

---

## Schemaless Properties (Overflow)

### Overview

Uni supports **schemaless properties** - properties not defined in the schema that can still be stored and queried. These properties are automatically stored in an `overflow_json` column and are queried by name like any other property.

### When to Use Schemaless Properties

**Ideal Use Cases:**
- 🔄 Rapidly evolving schemas during development
- 🧪 Prototyping and exploratory data analysis
- 📝 User-defined metadata fields
- 🎯 Optional/rare properties (< 10% of vertices have them)
- 🌊 Variable property sets (different vertices have different properties)

**Avoid for:**
- ❌ Frequently queried core properties
- ❌ Properties needing indexes
- ❌ Properties used in aggregations/sorting
- ❌ Performance-critical query paths

### Creating Schemaless Labels

#### Pure Schemaless (No Schema Properties)

```rust
// Create label with NO property definitions
db.schema().label("Document").apply().await?;

// Create with arbitrary properties
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Document {
    title: 'Research Paper',
    author: 'Alice',
    tags: ['ml', 'nlp'],
    year: 2024,
    conference: 'NeurIPS'
})").await?;
tx.commit().await?;

// Query works normally
let results = session.query("
    MATCH (d:Document)
    WHERE d.author = 'Alice' AND d.year > 2023
    RETURN d.title, d.conference
").await?;
```

#### Mixed Schema + Schemaless

```rust
// Define core properties in schema
db.schema()
    .label("Person")
    .property("name", DataType::String)            // Schema property (fast), required
    .property_nullable("email", DataType::String)  // Schema property (fast), optional
    .apply().await?;

// Create with schema + overflow properties
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Person {
    name: 'Bob',           // Schema (typed column)
    email: 'bob@x.com',    // Schema (typed column)
    city: 'NYC',           // Overflow (overflow_json)
    github: 'bob123',      // Overflow (overflow_json)
    verified: true         // Overflow (overflow_json)
})").await?;
tx.commit().await?;
```

### Storage and Performance

#### How It Works

```
┌─────────────────────────────────────────────────────────────────┐
│                      PROPERTY STORAGE                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  Properties defined in schema:                                  │
│  ┌──────────────┬──────────────┬───────────────────────────┐   │
│  │ name         │ email        │ ...                       │   │
│  │ (String col) │ (String col) │                           │   │
│  └──────────────┴──────────────┴───────────────────────────┘   │
│                   Typed Arrow Columns                           │
│                   - Fast filtering/sorting                      │
│                   - Type-specific compression                   │
│                   - Indexable                                   │
│                                                                 │
│  Properties NOT in schema:                                      │
│  ┌────────────────────────────────────────────────────────┐    │
│  │ overflow_json (LargeBinary column)                      │    │
│  │                                                         │    │
│  │ CypherValue binary blob:                                │    │
│  │ {                                                       │    │
│  │   "city": "NYC",                                        │    │
│  │   "github": "bob123",                                   │    │
│  │   "verified": true                                      │    │
│  │ }                                                       │    │
│  └────────────────────────────────────────────────────────┘    │
│                   CypherValue Binary Format                     │
│                   - Queryable by property name                  │
│                   - No schema migration needed                  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

#### Performance Comparison

| Operation | Schema Properties | Overflow Properties |
|-----------|------------------|---------------------|
| **WHERE filtering** | ⚡ ~2-3ms (columnar) | 🟡 ~5-10ms (blob decode) |
| **ORDER BY** | ⚡ Fast (native sort) | 🟡 Slower (extract + sort) |
| **Aggregations** | ⚡ Fast (columnar) | 🟡 Slower (extract + aggregate) |
| **Compression** | ⚡ 5-20x (type-specific) | 🔴 ~2x (binary blob) |
| **Indexing** | ✅ Supported | ❌ Not supported |
| **Schema changes** | ⚠️ Migration required | ✅ No migration |

### Querying Overflow Properties

Overflow properties are queried with the same syntax as schema properties. The scan
reads each one out of the row's `overflow_json` blob (a binary-encoded `CypherValue`
map) and the filter applies to it as to any other column; no query rewriting or
extraction functions are involved:

```cypher
MATCH (p:Person) WHERE p.city = 'NYC' RETURN p.github
```

### A Declaration Applies Only to Its Own Label

Declaring `price: FLOAT` on `Product` types `price` on `Product` vertices only.
The same name on another label, or on a relationship type that does not
declare it, keeps whatever value was written: `MATCH (o:Offer) RETURN o.price`
returns the integer or string stored there, in a `CALL { ... }` subquery and a
Locy rule as much as in a plain `MATCH`. A relationship matched over several
types (`[e]`, `[e:A|B]`) takes a declared type only when every one of those
types declares it the same way. A `UNION` whose branches return different
types for one column (a typed property and an untyped one, or `1` and `'a'`)
returns each row's own value.

### Enforcing Strict Schema

If you want to disable schemaless labels and edge types entirely, enable `strict_schema`:

=== "Rust"
    ```rust
    let config = UniConfig { strict_schema: true, ..UniConfig::default() };
    let db = Uni::in_memory().config(config).build().await?;
    ```

=== "Python"
    ```python
    import uni_db

    strict_db = uni_db.UniBuilder.in_memory().strict_schema(True).build()
    ```

With `strict_schema` enabled:

- `CREATE (:UndeclaredLabel {...})` → error
- `CREATE (a)-[:UNDECLARED_TYPE]->(b)` → error
- `MERGE (:UndeclaredLabel {...})` → error
- Unknown **properties** are still accepted (stored in overflow) — only labels and edge types are enforced

This is useful in production to catch typos and enforce schema-first discipline. Error messages include the undeclared name and suggest using `db.schema()` to declare it.

### Design Guidelines

#### Good: Core Properties in Schema, Optional in Overflow

```rust
db.schema()
    .label("Product")
    // Core properties everyone queries
    .property("name", DataType::String)
    .property("price", DataType::Float64)
    .property("category", DataType::String)
    .apply().await?;

// Create with overflow for optional metadata
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Product {
    name: 'Widget',
    price: 19.99,
    category: 'electronics',
    // Overflow properties:
    manufacturer: 'ACME',
    warranty_months: 24,
    color: 'blue'
})").await?;
tx.commit().await?;
```

#### Bad: Frequently-Queried Properties in Overflow

```rust
// Don't do this!
db.schema().label("Product").apply().await?;  // No properties

// All properties in overflow (slow queries!)
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Product {
    name: 'Widget',     // Should be schema property!
    price: 19.99,       // Should be schema property!
    category: 'electronics'  // Should be schema property!
})").await?;
tx.commit().await?;

// This query will be slow (blob decoding for every row)
session.query("
    MATCH (p:Product)
    WHERE p.price < 50 AND p.category = 'electronics'
    RETURN p
    ORDER BY p.price
").await?;
```

### Migration from Overflow to Schema

When an overflow property becomes frequently queried, migrate it to schema:

```rust
// Declare the property; existing overflow values are promoted into the
// typed column as part of this call, so no backfill is needed.
db.schema()
    .label("Product")
    .property_nullable("manufacturer", DataType::String)
    .apply().await?;

// Existing and future rows now use the typed column
```

### Edge Overflow Properties

Edges also support overflow properties:

```rust
db.schema()
    .label("Person")
    .edge_type("KNOWS", &["Person"], &["Person"])
        .property("since", DataType::Int32)  // Only 'since' in schema
    .apply().await?;

// Create with overflow edge properties
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE
    (a:Person {name: 'Alice'})-[:KNOWS {
        since: 2020,         // Schema property
        context: 'work',     // Overflow property
        strength: 0.9        // Overflow property
    }]->(b:Person {name: 'Bob'})
").await?;
tx.commit().await?;
```

### Null Handling

Overflow properties handle nulls gracefully:

```cypher
// Explicit null
CREATE (:Person {name: 'Alice', city: null})

// Missing property (implicit null)
CREATE (:Person {name: 'Bob'})

// Both return null for city
MATCH (p:Person) RETURN p.city
```

---

## Index Planning

### Index Strategy

Plan indexes based on query patterns:

```cypher
// The vector index needs a declared VECTOR(N) property
// (on an existing label: ALTER LABEL Paper ADD PROPERTY embedding VECTOR(768))
CREATE LABEL Paper (title STRING, year INT32, doi STRING, embedding VECTOR(768))

// Vector index for similarity search
CREATE VECTOR INDEX paper_embeddings
FOR (p:Paper) ON p.embedding
OPTIONS { type: "hnsw" }

// Scalar index for frequent filters
CREATE INDEX paper_year FOR (p:Paper) ON (p.year)

// Scalar index for unique lookups
CREATE INDEX paper_doi FOR (p:Paper) ON (p.doi)
```

DDL `OPTIONS` also set the metric and tuning parameters (`metric`, `m`, `ef_construction`, `partitions`, `sub_vectors`, `num_bits`, and the MUVERA keys), for example `OPTIONS { type: 'hnsw_sq', metric: 'l2', m: 32, ef_construction: 200 }`. See [Index Tuning](vector-search.md#index-tuning).

Scalar indexes also work on `DATETIME`, `TIME`, `BTIC` and point properties, and on a key of a typed map (`ON (p.scores.recall)`); list, vector and JSON properties take their own index kinds. See [Indexing — Property Types](../concepts/indexing.md#property-types).

### Declaring indexes with the schema builder or procedures

`db.schema()...apply()`, `uni.schema.createIndex` and `uni.schema.createLabel`
check each new index against the schema before anything is recorded: a vector
index on a property that is not a declared `VECTOR(N)`, a vector metric or
algorithm that has no ANN index, PQ `sub_vectors` that do not divide the
dimension, an `ivf_rq` index on a dimension that is no multiple of 8, or an invalid full-text analyzer refuses the whole call, and none of
its labels, properties or indexes is declared. A build that fails after the
declaration was recorded (an I/O error, for example) returns the error and
leaves the index listed as `FAILED`, or `STALE` for a vector index
(`uni.schema.indexes`, `get_label_info`); the other indexes of the call are built.
Rebuild it with `db.indexes().rebuild(label)` once the cause is fixed. A vector
search keeps the declared metric meanwhile.

### Index Selection Guidelines

| Query Pattern | Index Type | Example |
|---------------|------------|---------|
| `WHERE x = 5` | BTree | Year, ID |
| `WHERE x > 5` | BTree | Year ranges |
| `WHERE x IN [...]` | BTree | Categories |
| Vector similarity | HNSW / IVF_PQ | Embeddings |
| Text search | Full-text | Title, abstract |

---

## Schema Evolution

### Adding Properties

Safe operation—existing rows read NULL for the new property:

```json
// Before
{ "Paper": { "title": "String" } }

// After (add new property)
{ "Paper": {
    "title": "String",
    "citation_count": { "type": "Int32", "nullable": true }  // New
}}
```

This works whether the label is empty or already holds millions of rows, and
**no data is rewritten**: the column is added as a storage-metadata change, so
the cost does not grow with table size. Open forks keep working too—there is no
need to drop and recreate them.

Three behaviours worth knowing:

**A `NOT NULL` property on a populated label or edge type applies to new
writes.** The builder's `property()` defaults to `NOT NULL`, but rows (or
relationships) that already exist have no value for a property you are only now
declaring. They keep reading `null`; every write after the declaration is held
to it: creating a row without the property is refused with a constraint error,
and so is an update that leaves an old row without it (supply the value in the
same update, for example `SET n.name = 'x', n.age = coalesce(n.age, 0)`). This
holds for every declaration surface: the builder, `ALTER ... ADD PROPERTY`,
`load_schema`, and `CREATE EDGE TYPE` / `CREATE LABEL` (and their `uni.schema.*`
procedures) over schemaless data, and it survives a reopen. Schema
introspection reports such a property as not nullable. Two related cases: a
fork created before the declaration is not held to it (the fork may hold rows
written without it; promoting such a row to the primary is refused), and an
open that replays committed WAL records lacking the value accepts those
records, with a warning, while later writes are held to the declaration. An
auto-embedded `NOT NULL` column is satisfied by its embedding, also with
`defer_embeddings`, when the row has source text. Use `property_nullable()` to say so explicitly and skip the
warning.

**Catalogs saved by earlier releases.** Before this rule, a `NOT NULL` declared
on a populated label or edge type was recorded as a plain nullable property,
and nothing else recorded the declaration. Such a catalog cannot tell those
properties from ones declared nullable, so they are not enforced on writes and
the declaration cannot be recovered from it. The first open of such a catalog
logs one warning naming every nullable property as a candidate (a writable
open then records that it has warned; a read-only open warns each time).
Re-apply your schema, with the builder's `apply()` or `load_schema`, to record
the declarations again: from then on they hold every new write.

**`NOT NULL` is enforced on edge types exactly as on labels.** A relationship
written without a `NOT NULL` property of its type, or with it set to null, is
refused (`UniError::Constraint`, Python `UniConstraintError`) on every write
path: Cypher `CREATE`, `MERGE` (with `ON CREATE SET` / `ON MATCH SET`), `SET`,
`REMOVE`, `COPY FROM`, `bulk_insert_edges`, the bulk writer, forks and promote.
Because `property()` declares `NOT NULL`, declare an optional edge property with
`property_nullable()`, or give it a `DEFAULT`.

**Constraints are checked when a statement ends.** What counts is the graph the
whole statement leaves, not what each clause leaves for the next. So a statement
may create a relationship and fill in its required properties in a later `SET`,
move unique values between entities (`MATCH (n:Item) SET n.position = n.position + 1`),
or connect a node before it gets the label the relationship type asks for. This
holds for `NOT NULL`, `EXISTS`, `CHECK`, `UNIQUE`, `NODE KEY`, the uniqueness of
`ext_id` and the declared ends of relationship types. A statement that ends with
a violation is refused as a whole, and its transaction can only be rolled back.
Each statement is checked by itself: a transaction cannot leave a violation for
its next statement to repair.

**Declaring a property that already has schemaless data keeps its values.**
Properties you write without declaring are stored in an overflow blob (see
[Schemaless Properties](#schemaless-properties-overflow)). Declaring such a
property promotes those values into the typed column, so reads keep returning
them:

```cypher
// citation_count is not declared, so it is stored in the overflow blob
CREATE (:Paper {title: 'A', citation_count: 12})

// declaring it later promotes the stored values into the typed column
ALTER LABEL Paper ADD PROPERTY citation_count INT32

// still 12
MATCH (p:Paper) RETURN p.citation_count
```

This promotion reads and rewrites the label's table once, so its cost grows with
the size of the data. Declaring properties up front avoids it entirely.

**Renaming or dropping a property changes the stored rows.** The typed column is
renamed or dropped without rewriting it, but every row is also kept with all its
properties in one map, and those maps are rewritten. The cost grows with the
number of rows of the label or relationship type, and other statements wait
meanwhile. An index, constraint, generated column or fork that uses the property
has to be dropped first; see
[Alter Schema](cypher-querying.md#alter-schema).

### Deprecating Properties

The schema has no mark for a deprecated property, and `load_schema` refuses keys it does not know. Replace one in three steps:

```cypher
// 1. Add the new property and fill it from the old one
ALTER LABEL Paper ADD PROPERTY digital_object_id STRING

MATCH (p:Paper) WHERE p.doi IS NOT NULL AND p.digital_object_id IS NULL
SET p.digital_object_id = p.doi

// 2. Move readers and writers to the new name, then
// 3. drop the old property, and first the index on it
DROP INDEX paper_doi

ALTER LABEL Paper DROP PROPERTY doi
```

Take a snapshot before the last step: a dropped value comes back only by restoring one. If only the name changes, one `ALTER LABEL Paper RENAME PROPERTY doi TO digital_object_id` does it all; see [Alter Schema](cypher-querying.md#alter-schema).

### Adding Labels/Edge Types

Safe operation—new types get new ID ranges:

```json
// Add new label
{
  "labels": {
    "Paper": { "id": 1 },
    "Preprint": { "id": 2 }  // New label
  }
}
```

### Breaking Changes (Avoid)

These require data migration:
- Changing property types (re-declaring an existing property with a different type raises a schema conflict error — Python: `UniSchemaError`)
- Changing vector dimensions (same schema conflict error — declare a new property instead)
- Renaming labels (ID is fixed)
- Changing edge type direction semantics

---

## Example Schemas

> These JSON snippets are **conceptual** and meant for design discussions.  
> The on-disk `schema.json` format includes additional metadata fields and enum casing.  
> Use Cypher DDL or the Rust/Python schema builders for real schema creation.

### Academic Papers

```json
{
  "schema_version": 1,

  "labels": {
    "Paper": { "id": 1 },
    "Author": { "id": 2 },
    "Venue": { "id": 3 },
    "Institution": { "id": 4 }
  },

  "edge_types": {
    "CITES": { "id": 1, "src_labels": ["Paper"], "dst_labels": ["Paper"] },
    "AUTHORED_BY": { "id": 2, "src_labels": ["Paper"], "dst_labels": ["Author"] },
    "PUBLISHED_IN": { "id": 3, "src_labels": ["Paper"], "dst_labels": ["Venue"] },
    "AFFILIATED_WITH": { "id": 4, "src_labels": ["Author"], "dst_labels": ["Institution"] }
  },

  "properties": {
    "Paper": {
      "title": { "type": "String", "nullable": false },
      "abstract": { "type": "String", "nullable": true },
      "year": { "type": "Int32", "nullable": false },
      "doi": { "type": "String", "nullable": true },
      "embedding": { "type": "Vector", "dimensions": 768 }
    },
    "Author": {
      "name": { "type": "String", "nullable": false },
      "email": { "type": "String", "nullable": true },
      "orcid": { "type": "String", "nullable": true }
    },
    "Venue": {
      "name": { "type": "String", "nullable": false },
      "type": { "type": "String", "nullable": true }
    },
    "AUTHORED_BY": {
      "position": { "type": "Int32", "nullable": true }
    }
  }
}
```

### E-Commerce

```json
{
  "schema_version": 1,

  "labels": {
    "User": { "id": 1 },
    "Product": { "id": 2 },
    "Category": { "id": 3 },
    "Order": { "id": 4 }
  },

  "edge_types": {
    "PURCHASED": { "id": 1, "src_labels": ["User"], "dst_labels": ["Product"] },
    "VIEWED": { "id": 2, "src_labels": ["User"], "dst_labels": ["Product"] },
    "IN_CATEGORY": { "id": 3, "src_labels": ["Product"], "dst_labels": ["Category"] },
    "ORDERED": { "id": 4, "src_labels": ["Order"], "dst_labels": ["Product"] },
    "PLACED_BY": { "id": 5, "src_labels": ["Order"], "dst_labels": ["User"] }
  },

  "properties": {
    "User": {
      "email": { "type": "String", "nullable": false },
      "name": { "type": "String", "nullable": true },
      "preference_embedding": { "type": "Vector", "dimensions": 128 }
    },
    "Product": {
      "name": { "type": "String", "nullable": false },
      "description": { "type": "String", "nullable": true },
      "price": { "type": "Float64", "nullable": false },
      "embedding": { "type": "Vector", "dimensions": 384 }
    },
    "PURCHASED": {
      "quantity": { "type": "Int32", "nullable": false },
      "timestamp": { "type": "Timestamp", "nullable": false }
    }
  }
}
```

---

## Schema Validation Checklist

Before deploying your schema:

- [ ] All labels use singular PascalCase nouns
- [ ] All edge types use UPPER_SNAKE_CASE verbs
- [ ] All properties use snake_case
- [ ] Required properties are marked `nullable: false`
- [ ] Vector dimensions match your embedding model
- [ ] Edge type constraints match your domain rules
- [ ] Indexes planned for common query patterns
- [ ] No circular dependencies or overly complex relationships
- [ ] Schema version tracked for evolution

---

## Next Steps

- [Data Ingestion](data-ingestion.md) — Import data with your schema
- [Indexing](../concepts/indexing.md) — Configure indexes
- [Cypher Querying](cypher-querying.md) — Query your schema
- [Upgrading](upgrading.md) — When to re-apply a schema after an upgrade
