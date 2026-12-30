# Pydantic OGM Reference

**uni-pydantic** is a Pydantic-based Object-Graph Mapping (OGM) library for Uni. It provides type-safe Python models for graph nodes and edges with full IDE autocomplete support.

## Installation

```bash
pip install uni-pydantic
```

Or install from source:

```bash
cd bindings/uni-pydantic
uv sync        # also builds uni-db from ../uni-db
```

## Quick Start

```python
from uni_pydantic import UniNode, UniEdge, UniSession, Field, Relationship, Vector
import uni_db

# Define your models
class Person(UniNode):
    __label__ = "Person"

    name: str
    age: int | None = None
    email: str = Field(unique=True, index="btree")

class Knows(UniEdge):
    __edge_type__ = "KNOWS"
    __from__ = Person
    __to__ = Person

    since: int

# Connect and sync schema
db = uni_db.Uni.open("./my_graph")
session = UniSession(db)
session.register(Person, Knows)
session.sync_schema()

# Create data with type safety
alice = Person(name="Alice", age=30, email="alice@example.com")
bob = Person(name="Bob", age=25, email="bob@example.com")

session.add_all([alice, bob])
session.commit()

# Query with type-safe builder
adults = session.query(Person).filter(Person.age >= 18).all()
```

---

## Core Classes

### UniNode

Base class for graph vertices. Subclass to define your node types.

<!-- doc-run: fresh -->
<!-- doc-run: setup
from datetime import date
from uni_pydantic import Field, Relationship, UniEdge, UniNode, Vector
-->

```python
class Company(UniNode):
    name: str

class Person(UniNode):
    """A person in the social graph."""
    __label__ = "Person"  # Optional, defaults to class name

    # Properties with types
    name: str                           # Required string
    age: int | None = None              # Optional int
    email: str = Field(unique=True)     # Unique constraint
    bio: str | None = Field(default=None, index="fulltext")  # Fulltext indexed
    tags: list[str] = Field(default_factory=list)
    embedding: Vector[768] | None = None  # Vector with auto-index

    # Relationships (lazy-loaded)
    friends: list["Person"] = Relationship("FRIEND_OF", direction="both")
    company: "Company | None" = Relationship("WORKS_AT")
```

A field without a default and without `None` is required: the model demands it, and the
database refuses a node without it on every other route too.

**Class Attributes:**

| Attribute | Type | Description |
|-----------|------|-------------|
| `__label__` | `str` | Vertex label name (defaults to class name) |
| `__relationships__` | `dict` | Auto-populated relationship configs |

**Instance Properties:**

| Property | Type | Description |
|----------|------|-------------|
| `vid` | `int \| None` | Vertex ID assigned by database |
| `uid` | `str \| None` | Content id passed to `from_properties`. The session does not fill it in, and `session.get(..., uid=...)` raises `QueryError`: use `vid` or a unique property |
| `is_persisted` | `bool` | Whether saved to database |
| `is_dirty` | `bool` | Whether has unsaved changes |

**Methods:**

```python
person = Person(name="Alice", email="alice@example.com")

# Convert to property dict for storage
props = person.to_properties()

# Create from property dict
person = Person.from_properties({"name": "Alice", "email": "alice@example.com"}, vid=123)

# Get property fields (excluding relationships)
fields = Person.get_property_fields()

# Get relationship configurations
rels = Person.get_relationship_fields()
```

### UniEdge

Base class for graph edges with properties.

```python
class FriendshipEdge(UniEdge):
    """Friendship with properties."""
    __edge_type__ = "FRIEND_OF"
    __from__ = Person
    __to__ = Person

    since: date
    strength: float = 1.0
```

**Class Attributes:**

| Attribute | Type | Description |
|-----------|------|-------------|
| `__edge_type__` | `str` | Edge type name |
| `__from__` | `type \| tuple` | Source node type(s) |
| `__to__` | `type \| tuple` | Target node type(s) |

**Instance Properties:**

| Property | Type | Description |
|----------|------|-------------|
| `eid` | `int \| None` | Edge ID assigned by database |
| `src_vid` | `int \| None` | Source vertex ID |
| `dst_vid` | `int \| None` | Destination vertex ID |
| `is_persisted` | `bool` | Whether saved to database |

---

## Field Configuration

The `Field()` function extends Pydantic's Field with graph database options.

```python
from uni_pydantic import Field

class Article(UniNode):
    # Index types
    title: str = Field(index="btree")           # B-tree index
    slug: str = Field(index="btree", unique=True) # BTree index + unique
    content: str = Field(index="fulltext", tokenizer="standard")

    # Vector field with metric
    embedding: Vector[768] = Field(metric="cosine")

    # Default values
    views: int = Field(default=0)
    tags: list[str] = Field(default_factory=list)
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `index` | `"btree" \| "hash" \| "bitmap" \| "inverted" \| "fulltext" \| "vector" \| "sparse"` | Index to build on the property. Any other value raises `SchemaError` at class definition. Not allowed on `UniEdge` fields |
| `unique` | `bool` | Declare an enforced UNIQUE constraint (named `{Label}_{field}_unique`), on node and edge fields. A second row with the same value fails its commit with `uni_db.UniConstraintError`. `sync_schema()` refuses it with `SchemaError` when existing rows already share a value |
| `tokenizer` | `"standard" \| "whitespace" \| "ngram"` | Tokenizer of a fulltext index (default `"standard"`). Requires `index="fulltext"`; any other combination or value raises `SchemaError` |
| `metric` | `"l2" \| "cosine" \| "dot"` | Distance metric of a vector index (default `"l2"` when unset). Requires `index="vector"` or a `Vector[N]` field |
| `generated` | `str` | Not supported: raises `SchemaError`. uni-db has no user-declared generated properties; compute the value in a `@before_create` / `@before_update` hook |

Plus all standard Pydantic Field options (`default`, `default_factory`, `alias`, `description`, etc.).
A field with an `alias` is stored under its field name and loaded back by that name.

**Note:** `hash` is accepted and built as a B-tree, which serves equality as well.

!!! note "The default metric differs from Cypher"
    A vector index that a model declares measures by `"l2"` unless `metric=` is given.
    `CREATE VECTOR INDEX` in Cypher uses `cosine` by default. Give the metric that your
    embedding model was trained for.

---

## Relationships

Declare relationships between nodes using `Relationship()`.

```python
from uni_pydantic import Relationship

class Person(UniNode):
    # Outgoing relationship (default)
    follows: list["Person"] = Relationship("FOLLOWS")

    # Incoming relationship
    followers: list["Person"] = Relationship("FOLLOWS", direction="incoming")

    # Bidirectional
    friends: list["Person"] = Relationship("FRIEND_OF", direction="both")

    # Single optional relationship
    manager: "Person | None" = Relationship("REPORTS_TO")

    # With edge model for properties
    friendships: list[tuple["Person", FriendshipEdge]] = Relationship(
        "FRIEND_OF",
        edge_model=FriendshipEdge
    )
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `edge_type` | `str` | Edge type name (e.g., "FOLLOWS") |
| `direction` | `"outgoing" \| "incoming" \| "both"` | Traversal direction. Any other value raises `SchemaError` |
| `edge_model` | `type[UniEdge]` | Edge model for edge properties. Must be a `UniEdge` subclass (an explicit `__edge_type__` on it must equal `edge_type`), and the field must be annotated `list[tuple[Target, EdgeModel]]` or `tuple[Target, EdgeModel] \| None`. Loading returns `(node, edge)` pairs |
| `eager` | `bool` | Load the relationship with every `query(...).all()` / `first()` / `one()` and `session.get()` that returns the model. One level: the loaded targets' own `eager` relationships are not followed |
| `cascade_delete` | `bool` | Deprecated, removed in 8.0.0. Deleting a node always removes its relationships (`DETACH DELETE`), so `True` is redundant and emits a `DeprecationWarning`, and `False` cannot be honoured and raises `SchemaError` |

`Relationship()` fields are allowed on `UniNode` models only; on a `UniEdge` they raise
`SchemaError`. Loading a relationship whose target model was never passed to
`session.register()` raises `NotRegisteredError`.

---

## Vector Type

Fixed-dimension vectors for embeddings.

```python
from uni_pydantic import Vector

class Document(UniNode):
    # 1536-dimensional vector (OpenAI ada-002)
    embedding: Vector[1536]

    # With custom metric
    title_embedding: Vector[768] = Field(metric="cosine")
```

At runtime, vectors are stored as `list[float]`. The dimension is validated on assignment.

### Multi-vector (ColBERT) fields

A `list[Vector[N]]` field stores many vectors per row (per-token / ColBERT) and maps to the `list:vector:N` schema type — the storage type for [MaxSim / multi-vector search](../features/vector-search.md#multi-vector-search-colbert-late-interaction):

```python
class Document(UniNode):
    title: str
    tokens: list[Vector[96]]   # -> list:vector:96 (multi-vector)
```

!!! note "Multi-vector indexes are configured outside `Field()`"
    A vector index on a `list[Vector[N]]` field (e.g. MUVERA) is **not** auto-created from `Field()`. Declare the model, then create the index via the imperative schema API or Cypher DDL, e.g. `CREATE VECTOR INDEX doc_tokens FOR (d:Document) ON d.tokens OPTIONS { type: 'muvera' }`.

### Typed map fields

A `dict[str, V]` field maps to a typed `map:string:V` schema type (string keys), recursing for nested values. A bare `dict` falls back to schemaless JSON.

```python
class Article(UniNode):
    title: str
    scores: dict[str, float] = {}        # -> map:string:float64
    sections: dict[str, list[int]] = {}  # -> map:string:list:int64
```

### Type mapping reference

| Python type | Uni type |
|-------------|----------|
| `Vector[N]` | `vector:N` |
| `list[Vector[N]]` | `list:vector:N` (multi-vector / ColBERT) |
| `list[T]` | `list:T` (e.g. `list:int64`) |
| `dict[str, V]` | `map:string:V` (e.g. `map:string:float64`) |
| `dict` (untyped) | `json` |

---

## UniSession

Session for database operations.

<!-- doc-run: fresh -->
<!-- doc-run: setup
from datetime import date
from uni_pydantic import Field, Relationship, SparseVector, UniEdge, UniNode, Vector

class Company(UniNode):
    __label__ = "Company"
    name: str

class Person(UniNode):
    __label__ = "Person"
    name: str
    age: int | None = None
    email: str = Field(unique=True)
    bio: str | None = Field(default=None, index="fulltext")
    tags: list[str] = Field(default_factory=list)
    embedding: Vector[768] | None = None
    friends: list["Person"] = Relationship("FRIEND_OF", direction="both")
    company: "Company | None" = Relationship("WORKS_AT")

class FriendshipEdge(UniEdge):
    __edge_type__ = "FRIEND_OF"
    __from__ = Person
    __to__ = Person
    since: date
    strength: float = 1.0
-->

```python
from uni_pydantic import UniSession
import uni_db

db = uni_db.Uni.open("./my_graph")
session = UniSession(db)
```

### Model Registration

```python
# Register models for schema generation
session.register(Person, Company, FriendshipEdge)

# Sync schema to database (creates labels, properties, indexes)
session.sync_schema()
```

`sync_schema()` declares every registered label and edge type, new or existing, with all
of their properties, indexes and UNIQUE constraints, and applies them as one atomic schema
change. A field, index or constraint added to an existing model is added to the stored
label; re-syncing an unchanged model changes nothing. It never drops anything. Any failure
(a field whose type conflicts with the stored one, an index the column cannot hold, a
UNIQUE constraint that existing rows already break, a read-only database, an edge type
whose stored endpoints lack one the models add) raises `SchemaError` with the uni-db error
as `__cause__`, and nothing of that sync is applied.

### CRUD Operations

```python
# Create
alice = Person(name="Alice", age=30, email="alice@example.com")
bob = Person(name="Bob", age=25, email="bob@example.com")
session.add_all([alice, bob])
session.commit()

# Read by ID; None if there is no such person
person = session.get(Person, vid=alice.vid)

# Read by property
person = session.get(Person, email="alice@example.com")

# Update
alice.age = 31
session.commit()  # Auto-detects dirty fields

# Refresh from database
session.refresh(alice)

# Create many
people = [Person(name=f"User{i}", email=f"user{i}@example.com") for i in range(1000)]
session.add_all(people)
session.commit()

# Delete
session.delete(people[0])
session.commit()
```

`commit()` writes every pending insert, update and delete in one database
transaction: all of them are applied or none is. The `before_*` hooks of every
pending entity run before anything is written, and the `after_*` hooks only once
the transaction has committed. If a hook, a write (a UNIQUE violation, say) or the
commit fails, the transaction is rolled back, the error is raised unchanged, and the
session keeps its pending changes: new entities stay unsaved, dirty ones stay dirty,
deletions stay pending, so you can fix the cause and call `commit()` again.

Once the transaction has committed, every `after_*` hook runs, also when an earlier one
fails. The first error is raised at the end, with the others as notes on it. The data is
stored then, and the session knows it: calling `commit()` again writes nothing twice.

An unsaved entity waits for one commit only. `add()` raises `SessionError` for an entity
that is already stored, or that waits in another session or transaction; adding it twice
to the same session has no effect. An update of a node that something else has deleted
raises `SessionError`, and nothing of that commit is stored; `rollback()` drops the change
and makes the entity unsaved.

A change is noticed when a field is assigned. A list or dict changed in place
(`alice.tags.append("x")`) is not noticed; assign it to have it stored:

```python
alice.tags.append("x")
alice.tags = alice.tags
session.commit()
```

In an `AsyncUniSession`, a task that is cancelled while the database commits waits until
the outcome is known and recorded, and runs the `after_*` hooks, before `CancelledError`
is raised. A commit cancelled earlier is rolled back.

### Creating Edges

```python
# Create edge between nodes
session.create_edge(alice, "FRIEND_OF", bob, {"since": date(2020, 1, 1), "strength": 1.0})

# With edge model
friendship = FriendshipEdge(since=date.today(), strength=0.9)
session.create_edge(alice, "FRIEND_OF", bob, friendship)

# Update or read the edges between two nodes
session.update_edge(alice, "FRIEND_OF", bob, {"strength": 1.0})  # -> edges updated
session.get_edge(alice, "FRIEND_OF", bob, edge_model=FriendshipEdge)

# Delete the edges between two nodes
session.delete_edge(alice, "FRIEND_OF", bob)  # -> edges deleted
```

When an edge model is registered for the edge type, a dict given to `create_edge` is
validated by it and gets its defaults, as an instance of the model would; no properties
at all count as an empty dict. `update_edge` checks each value against its field and
changes only the properties you name: it fills in no defaults and does not run the
validators of the whole model. Either raises pydantic's `ValidationError`. Without a
registered model the dict is stored as it is. Each of these methods is a transaction of its own;
`create_edge` of a [transaction](#transactions) is part of that.

The OGM writes labels, edge types and property keys into the Cypher text, so
each must be a plain identifier (letters, digits and underscores, not starting
with a digit); anything else raises `CypherInjectionError`. A model whose
`__label__` / `__edge_type__`, or a `Relationship(...)` whose edge type, is not
one is refused when the class is defined. When an edge model is registered for
the edge type, the keys of a `properties` dict passed to `create_edge` /
`update_edge` must be fields of that model. Property values are always bound as
parameters, so a property may have any name the model allows (`src` and `dst`
included). The query builder's numeric options (`k`, `threshold`, `alpha`,
`rrf_k`, `over_fetch`, `weights`) must be numbers (`QueryError` otherwise), and
a `FilterExpr` validates its property name when it is built.

### Raw Cypher

```python
# Execute raw Cypher
results = session.cypher(
    "MATCH (p:Person) WHERE p.age > $age RETURN p.name as name",
    params={"age": 18}
)

# With result type mapping
people = session.cypher(
    "MATCH (p:Person) RETURN p",
    result_type=Person
)
```

### Bulk Loading

`bulk_add` writes many new nodes with the bulk writer, which is faster than `add_all` and
`commit()`. The whole call is one load: all nodes are stored or none. It returns their
vertex ids.

```python
from uni_pydantic import BulkLoadError

newcomers = [Person(name=f"New{i}", email=f"new{i}@example.com") for i in range(5000)]
try:
    vids = session.bulk_add(newcomers)
except BulkLoadError:
    ...  # nothing was stored, so the call can be repeated
```

`BulkLoadError` means that nothing was stored. After `uni_db.UniBulkCommitIncompleteError`
the load is committed, so do not repeat it; after `uni_db.UniBulkCommitOutcomeUnknownError`
open the database again and ask `bulk_load_applied(error.load_id)`.

### Plans, Rules and Schema Files

```python
plan = session.explain("MATCH (p:Person) WHERE p.age > 18 RETURN p.name AS name")
print(plan.plan_text)

rows, profile = session.profile("MATCH (p:Person) RETURN count(p) AS people")
print(rows[0]["people"], profile.total_time_ms)

# Evaluate a Locy program; the result is a uni_db.LocyResult
result = session.locy(
    "CREATE RULE adult AS MATCH (p:Person) WHERE p.age >= 18 YIELD KEY p.name AS name"
)
print(len(result.derived["adult"]))

# Write the database's schema to a file, and declare what a file holds
session.save_schema("schema.json")
session.load_schema("schema.json")
```

`session.db` is the `uni_db.Uni` below. `session.close()` forgets every pending change;
used as `with UniSession(db) as session:`, the session closes itself. The database stays
open: end it with `db.shutdown()`.

---

## Query Builder

Type-safe query construction with method chaining.

```python
# Basic query
people = session.query(Person).all()

# Filtering
adults = (
    session.query(Person)
    .filter(Person.age >= 18)
    .filter(Person.email.is_not_null())
    .all()
)

# Ordering and pagination
page = (
    session.query(Person)
    .order_by(Person.name)
    .skip(20)
    .limit(10)
    .all()
)

# Get first/one
first = session.query(Person).filter(Person.name == "Alice").first()

# Count
count = session.query(Person).filter(Person.age >= 18).count()

# Check existence
exists = session.query(Person).filter(Person.email == "test@example.com").exists()

# Bulk delete / update, in one transaction; return the number of nodes affected
session.query(Person).filter(Person.age < 18).delete()
session.query(Person).order_by(Person.age).limit(1).update(age=0)
```

`count()` and `exists()` answer for the rows `all()` would return: they honour `distinct()`,
`skip()` and `limit()`, and for a search they count the search rows. `delete()` and
`update()` act on the scoped set: `order_by()`, `skip()` and `limit()` choose which matches
are written (`.limit(1).delete()` deletes one node), and `timeout()` / `max_memory()` apply
to the write. They raise `QueryError` when combined with a search or a `traverse()`.

`eager_load()` raises `RelationshipError` for a name that is not a relationship field of the
model. `traverse()` returns the nodes at the end of the traversal, hydrated as the
`target_model` argument or else as the relationship's target model.

After a `traverse()`, a condition applies to the node its property belongs to:

<!-- doc-run: setup
class Author(UniNode):
    name: str
    books: list["Book"] = Relationship("WROTE")

class Book(UniNode):
    title: str
    year: int

class Wrote(UniEdge):
    __edge_type__ = "WROTE"
    __from__ = Author
    __to__ = Book

class Document(UniNode):
    title: str
    content: str = Field(index="fulltext")
    year: int
    embedding: Vector[3] = Field(metric="cosine")
    splade: SparseVector[100] = Field(index="sparse")

session.register(Author, Book, Wrote, Document)
session.sync_schema()
session.add_all([
    Document(title="Q1", content="quarterly revenue", year=2024,
             embedding=[1.0, 0.0, 0.0], splade={1: 1.0}),
])
session.commit()
query_vec = [1.0, 0.0, 0.0]
sparse_vec = {1: 1.4, 7: 0.9}
-->

```python
# Books since 2000 of the authors named Ann
books = (
    session.query(Author)
    .filter(Author.name == "Ann")
    .traverse(Author.books)
    .filter(Book.year >= 2000)
    .order_by(Book.year)
    .all()
)
```

When a path visits several nodes of one model, the condition applies to the one reached last at
that point of the chain. `filter_by()` and a property name given to `order_by()` mean the nodes
reached last, and `eager_load()` loads relationships of the returned nodes. A property of a model
that is not on the path raises `QueryError`.

A stored row that does not satisfy its model raises `uni_pydantic.ValidationError` (label and
vid in the message, the pydantic error as `__cause__`) from `all()`, `get()`, relationship
loading and `cypher(result_type=...)`; rows are never dropped from a result.

### Filter Operators

```python
# Comparison
Person.age == 30
Person.age != 30
Person.age < 30
Person.age <= 30
Person.age > 30
Person.age >= 30

# Null checks
Person.email.is_null()
Person.email.is_not_null()

# String operations
Person.name.like("Al.*")   # regex (=~), matches the whole name
Person.name.starts_with("Al")
Person.name.ends_with("ice")
Person.name.contains("lic")

# Collection membership
Person.age.in_([25, 30, 35])
Person.age.not_in([25, 30, 35])
```

### Vector Search

```python
# Dense similarity search; k results, metric set at schema level
similar = (
    session.query(Document)
    .vector_search("embedding", query_vec, k=5, threshold=0.8)
    .all()
)
```

### Sparse Search

```python
# Learned-sparse (SPLADE); query is a SparseVector, dict[int, float], or (indices, values)
hits = (
    session.query(Document)
    .sparse_search("splade", {1: 1.4, 7: 0.9}, k=10)
    .all()
)
```

In a search, `order_by()` replaces the score order over the chosen top-`k` rows, `skip()`
and `limit()` page through them (`limit(0)` returns nothing), and `filter()` trims them. A
builder runs one search: a second `vector_search` / `sparse_search` / `hybrid_search` call,
or a search combined with `traverse()`, raises `QueryError`.

#### Pre-filtering

`pre_filter` scopes a vector or sparse search **before** the top-`k` cut: only rows that pass it
are ranked. It is a predicate over the model's stored columns by bare name. `.filter()` is
different: it trims the `k` rows the search already returned, so it can leave fewer than `k`.

```python
adults = (
    session.query(Document)
    .vector_search("embedding", query_vec, k=5, pre_filter="year >= 2020")
    .all()
)
```

### Hybrid Search

Three-way fused dense + full-text + sparse retrieval, wrapping the
[`uni.search`](../features/hybrid-search.md) procedure. Supply at least one of
`vector` / `fts` / `sparse`; a single shared query text (from `fts` or the `query_text=`
kwarg) drives both full-text matching and dense auto-embed.

```python
hits = (
    session.query(Document)
    .hybrid_search(
        vector=("embedding", query_vec),       # (property, precomputed vec) or bare "embedding" to auto-embed
        fts=("content", "quarterly revenue"),   # (property, full-text query)
        sparse=("splade", sparse_vec),          # (property, sparse query)
        method="rrf",                           # default (None) = engine default 'rrf'; or "weighted",
                                                # "relative_score"/"rsf", "dbsf" with weights=[v, f, s]
        k=10,
    )
    .all()
)
```

Each result carries a `.search_scores` sidecar (`None` for non-search queries):

| Attribute | Meaning |
|---|---|
| `score` | Fused score (hybrid) or per-source score (single-source), used for ordering |
| `vector` / `fts` / `sparse` | Per-arm branch scores (`None` when that arm is off) |
| `rerank` | Reranker score, when a reranker ran |
| `distance` | Raw dense distance |

```python
for doc in hits:
    print(doc.title, doc.search_scores.score, doc.search_scores.vector)
```

### Bulk Operations

```python
# Bulk delete
deleted = session.query(Person).filter(Person.age < 18).delete()

# Bulk update
updated = session.query(Person).filter(Person.name == "Alice").update(age=31)
```

---

## Transactions

```python
# Context manager (auto-commit/rollback)
with session.transaction() as tx:
    dana = Person(name="Dana", email="dana@example.com")
    eli = Person(name="Eli", email="eli@example.com")
    tx.add(dana)
    tx.add(eli)
    # Commit creates the added nodes before the edges, so an edge may join
    # nodes added in the same transaction as well as persisted ones
    tx.create_edge(dana, "FRIEND_OF", eli, FriendshipEdge(since=date.today()))
    # Auto-commits on success, rolls back on exception

# Manual control
tx = session.begin()
try:
    tx.add(Person(name="Charlie", email="charlie@example.com"))
    tx.commit()
except Exception:
    tx.rollback()
```

`tx.create_edge` accepts a node that is persisted or was `tx.add`-ed to the same
transaction; any other unsaved node raises `NotPersisted`. When a commit fails, the
transaction rolls back and the nodes it had created get their unsaved state back
(no `vid`, not in the session's identity map), so they can be added again. A
transaction that has ended, or is being committed, takes nothing more: `add` and
`create_edge` raise `TransactionError`.

---

## Async

`AsyncUniSession` works on a `uni_db.AsyncUni` and has the methods of `UniSession`. Those
that reach the database are awaited; `register`, `query`, `add`, `add_all`, `delete` and
`close` are not. `AsyncQueryBuilder` is built the same way, and what ends it (`all`,
`first`, `one`, `count`, `exists`, `delete`, `update`) is awaited.

```python
import asyncio
from uni_pydantic import AsyncUniSession

async def main():
    db = await uni_db.AsyncUni.in_memory()
    async with AsyncUniSession(db) as session:
        session.register(Person, Company, FriendshipEdge)
        await session.sync_schema()

        session.add(Person(name="Alice", age=30, email="alice@example.com"))
        await session.commit()

        async with await session.transaction() as tx:  # an AsyncUniTransaction
            tx.add(Person(name="Bob", age=25, email="bob@example.com"))

        adults = await session.query(Person).filter(Person.age >= 18).all()
        print([person.name for person in adults])
    await db.shutdown()

asyncio.run(main())
```

Attribute access cannot be awaited, so a relationship is not loaded lazily here: ask for
it with `eager_load()` or `eager=True`.

---

## Lifecycle Hooks

Decorators for model lifecycle events.

```python
from uni_pydantic import before_create, after_create, before_update, before_delete
from datetime import datetime

class Person(UniNode):
    name: str
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @before_create
    def set_created_at(self):
        self.created_at = datetime.now()

    @after_create
    def log_creation(self):
        print(f"Created: {self.name}")

    @before_update
    def set_updated_at(self):
        self.updated_at = datetime.now()

    @before_delete
    def check_deletion(self):
        if self.name == "Admin":
            raise ValueError("Cannot delete admin user")
```

**Available Hooks:**

| Hook | Timing |
|------|--------|
| `@before_create` | Before insert |
| `@after_create` | After the insert's transaction commits |
| `@before_update` | Before update |
| `@after_update` | After the update's transaction commits |
| `@before_delete` | Before delete |
| `@after_delete` | After the delete's transaction commits |
| `@before_load` | Before hydration from DB |
| `@after_load` | After hydration from DB, also by `refresh()` |

In an `after_*` hook of a write, the entity is stored and `is_dirty` is `False`. A field
the hook sets is a new change, which the next `commit()` writes. A field that
`@after_load` sets is a computed value, not a change: it is not written back.

`@before_load` receives the raw property dict before an instance exists, so it must be a
`classmethod` (either decorator order); a plain method raises `SchemaError` at class
definition. Hooks run for node models only: a hook on a `UniEdge` raises `SchemaError`.
The decorator alone makes a method a hook, whatever its name: `_stamp` runs as `stamp` does.

---

## Type Mapping

Automatic conversion between Python and Uni types:

| Python Type | Uni DataType | Notes |
|-------------|--------------|-------|
| `str` | `string` | UTF-8 string |
| `int` | `int64` | 64-bit integer |
| `float` | `float64` | 64-bit float |
| `bool` | `bool` | Boolean |
| `datetime` | `datetime` | Date and time |
| `date` | `date` | Date only |
| `time` | `time` | Time only |
| `timedelta` | `duration` | Time duration without months |
| `uni_db.CalendarDuration` | `duration` | Any duration, months included |
| `uni_db.Duration`, `uni_db.DateTime`, `uni_db.Time` | `duration`, `datetime`, `time` | To the nanosecond, in JSON too |
| `uni_db.WideDate` | `date` | Date of any year |
| `bytes` | `bytes` | Binary data |
| `dict` | `json` | JSON object |
| `uni_pydantic.Btic` | `btic` | Bounded temporal interval |
| `list[T]` | `list:T` | Typed list |
| `Vector[N]` | `vector:N` | N-dim vector |
| `SparseVector[N]` | `sparse_vector:N` | Learned-sparse vector, saved as `uni_db.SparseVector` |
| `T \| None` | `T` + nullable | Optional field (`Vector[N] \| None` is a nullable vector column) |

A value with nanoseconds loads into a `datetime`, `time` or `timedelta` field as the
[subclass](python-api.md#dates-times-and-durations) that has them, and is saved with
them. Pydantic writes such a field to JSON to the microsecond; a field declared as
one of the `uni_db` types writes every digit, and holds that type for every value. A
duration with months in a `timedelta` field, and a year past 9999 in a `date` field,
raise `TypeMappingError` when loaded: declare the field as `uni_db.CalendarDuration`
or `uni_db.WideDate`.

---

## Exceptions

```python
from uni_pydantic import (
    UniPydanticError,    # Base exception
    SchemaError,         # Schema definition errors
    QueryError,          # Query building/execution errors
    SessionError,        # Session state errors
    NotPersisted,        # Entity not saved
    LazyLoadError,       # Relationship loading without session
    TransactionError,    # Transaction state errors
    TypeMappingError,    # Unsupported type conversion
    ValidationError,     # A stored row does not satisfy its model
    NotRegisteredError,  # A relationship's target model is not registered
    RelationshipError,   # Unknown relationship name (eager_load)
    BulkLoadError,       # bulk_add failed and stored nothing
    CypherInjectionError,  # A name that is no plain identifier
)
```

They extend one another: `NotPersisted`, `NotRegisteredError` and `TransactionError` are
`SessionError`s, `TypeMappingError` is a `SchemaError`, `LazyLoadError` a
`RelationshipError` and `CypherInjectionError` a `QueryError`. Errors of the database
itself, such as a broken constraint, are raised as the classes of `uni_db`
([Errors](errors.md)).

`NotTrackedError` is deprecated (nothing raises it; accessing it warns) and is removed in
8.0.0.

---

## Complete Example

<!-- doc-run: fresh -->
```python
from datetime import date
from uni_pydantic import (
    UniNode, UniEdge, UniSession,
    Field, Relationship, Vector,
    before_create
)
import uni_db

# Models
class User(UniNode):
    __label__ = "User"

    email: str = Field(unique=True, index="btree")
    name: str = Field(index="btree")
    bio: str | None = Field(default=None, index="fulltext")
    created_at: date | None = None

    posts: list["Post"] = Relationship("AUTHORED", direction="outgoing")
    followers: list["User"] = Relationship("FOLLOWS", direction="incoming")
    following: list["User"] = Relationship("FOLLOWS", direction="outgoing")

    @before_create
    def set_created(self):
        self.created_at = date.today()

class Post(UniNode):
    __label__ = "Post"

    title: str
    content: str = Field(index="fulltext")
    embedding: Vector[384] | None = None

    author: User | None = Relationship("AUTHORED", direction="incoming")

class Follows(UniEdge):
    __edge_type__ = "FOLLOWS"
    __from__ = User
    __to__ = User

    since: date

# Usage
db = uni_db.Uni.open("./social_graph")
session = UniSession(db)
session.register(User, Post, Follows)
session.sync_schema()

# Create users
alice = User(email="alice@example.com", name="Alice")
bob = User(email="bob@example.com", name="Bob")
session.add_all([alice, bob])
session.commit()

# Create follow relationship
session.create_edge(alice, "FOLLOWS", bob, Follows(since=date.today()))
session.commit()

# Query
popular_users = (
    session.query(User)
    .filter(User.name.starts_with("A"))
    .order_by(User.created_at, descending=True)
    .limit(10)
    .all()
)
```
