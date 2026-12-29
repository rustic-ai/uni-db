# Pydantic OGM Guide

<!-- doc-run: cypher -->

This guide shows you how to use **uni-pydantic**, a Pydantic-based Object-Graph Mapping (OGM) library that provides type-safe Python models for working with Uni graph databases.

The examples build on each other: run them in one Python session, from top to bottom.

## Why Use an OGM?

While you can always use raw Cypher queries with `uni_db`, an OGM offers:

- **Type Safety**: Full IDE autocomplete and type checking
- **Less Boilerplate**: Define models once, use them everywhere
- **Validation**: Pydantic validates your data automatically
- **Schema Generation**: Auto-create database schema from models
- **Cleaner Code**: Object-oriented API vs string-based queries

## Installation

```bash
pip install uni-pydantic
```

## Defining Models

### Nodes

Create node models by subclassing `UniNode`:

```python
from uni_pydantic import UniNode, Field, Relationship, Vector

class Person(UniNode):
    # Optional: set label name (defaults to class name)
    __label__ = "Person"

    # Required property
    name: str

    # Optional property with default
    age: int | None = None

    # Indexed property with an enforced UNIQUE constraint
    email: str = Field(index="btree", unique=True)

    # Fulltext searchable
    bio: str | None = Field(default=None, index="fulltext")

    # List property; an empty list by default
    tags: list[str] = []

    # Vector for embeddings (optional, so a Person can be created without one)
    embedding: Vector[768] | None = Field(default=None, metric="cosine")

    # Relationships (covered below)
    friends: list["Person"] = Relationship("FRIEND_OF", direction="both")
```

### Edges

Define edge models for edges with properties:

```python
from uni_pydantic import UniEdge
from datetime import date

class FriendshipEdge(UniEdge):
    __edge_type__ = "FRIEND_OF"
    __from__ = Person
    __to__ = Person

    since: date
    strength: float = 1.0
```

### Relationships

Declare relationships using `Relationship()`:

```python
class Company(UniNode):
    name: str

class Employee(UniNode):
    name: str

    # Outgoing: Employee -[:FOLLOWS]-> Employee
    following: list["Employee"] = Relationship("FOLLOWS", direction="outgoing")

    # Incoming: Employee <-[:FOLLOWS]- Employee
    followers: list["Employee"] = Relationship("FOLLOWS", direction="incoming")

    # Both directions
    colleagues: list["Employee"] = Relationship("WORKS_WITH", direction="both")

    # Single optional relationship
    employer: "Company | None" = Relationship("WORKS_AT")
```

Relationships load lazily on first access. `eager=True` loads one with every query or
`session.get()` that returns the model (one level), which is how an `AsyncUniSession`, where
lazy access raises, reads relationships without calling `eager_load()`. With
`edge_model=`, a relationship returns `(node, edge)` pairs:

```python
class Member(UniNode):
    __label__ = "Person"
    name: str
    # Loaded with every query / get that returns a Member
    employer: "Company | None" = Relationship("WORKS_AT", eager=True)
    # (friend, FriendshipEdge) pairs: the edge's since / strength come along
    friendships: list[tuple["Member", FriendshipEdge]] = Relationship(
        "FRIEND_OF", direction="both", edge_model=FriendshipEdge
    )
```

Deleting a node always removes its relationships. The relationship target model must be
registered with the session; loading a relationship to an unregistered model raises
`NotRegisteredError`.

### Vectors

A `Vector[N]` field holds an embedding of `N` floats, a `SparseVector[N]` field
learned-sparse term weights:

```python
from uni_pydantic import SparseVector, Vector

class Document(UniNode):
    title: str
    content: str = Field(index="fulltext")
    year: int | None = None
    embedding: Vector[1536]  # OpenAI ada-002 dimensions
    summary_vec: Vector[768] | None = None  # optional: a nullable vector column
    splade: SparseVector[30522] | None = None  # learned-sparse term weights
```

## Setting Up a Session

Connect to the database and register your models:

```python
from uni_pydantic import UniSession
import uni_db

# Open database
db = uni_db.Uni.open("./my_graph")

# Create session
session = UniSession(db)

# Register all models
session.register(Person, Company, Employee, Document, FriendshipEdge)

# Create schema in database (labels, properties, indexes, constraints)
session.sync_schema()
```

`sync_schema()` applies every registered model in one atomic schema change, including
models whose label already exists: a new field, index or `unique=True` on an existing model
is added. Re-running it on unchanged models changes nothing. If anything cannot be applied
(for example a field type that conflicts with the stored one, or `unique=True` over rows
that already share a value) it raises `SchemaError` and applies nothing.

## CRUD Operations

### Create

```python
# Create a node
alice = Person(name="Alice", age=30, email="alice@example.com")
session.add(alice)
session.commit()

# alice.vid is now populated
print(f"Created Alice with vid={alice.vid}")

# Bulk create
users = [Person(name=f"User{i}", email=f"user{i}@example.com") for i in range(100)]
session.add_all(users)
session.commit()
```

### Read

```python
# By vertex ID (None if there is no such vertex)
person = session.get(Person, vid=alice.vid)

# By unique property
person = session.get(Person, email="alice@example.com")

# Query builder (more below)
people = session.query(Person).filter(Person.age >= 18).all()
```

### Update

```python
# Modify and commit - assigned fields are auto-detected
alice.age = 31
alice.bio = "Software engineer"
session.commit()

# A list or dict changed in place is not noticed: assign it
alice.tags.append("admin")
alice.tags = alice.tags
session.commit()
```

Up to 7.0.1 a hook that failed after a commit, or an entity added in two places, could
store a node twice. To find such nodes, group them by a property that should be unique:

```cypher
MATCH (n:Person)
WITH n.email AS key, collect(id(n)) AS ids
WHERE size(ids) > 1
RETURN key, ids
```

### Delete

```python
session.delete(users[0])
session.commit()
```

## Query Builder

The query builder provides a type-safe, fluent API for building queries.

### Basic Queries

```python
# Get all
all_people = session.query(Person).all()

# Get first match
alice = session.query(Person).filter(Person.name == "Alice").first()

# Count
adult_count = session.query(Person).filter(Person.age >= 18).count()

# Check existence
exists = session.query(Person).filter(Person.email == "test@test.com").exists()
```

### Filtering

```python
# Comparison operators
adults = session.query(Person).filter(Person.age >= 18).all()
not_bob = session.query(Person).filter(Person.name != "Bob").all()

# Null checks
with_bio = session.query(Person).filter(Person.bio.is_not_null()).all()

# String matching
a_names = session.query(Person).filter(Person.name.starts_with("A")).all()
smiths = session.query(Person).filter(Person.name.ends_with("Smith")).all()

# Collection membership
specific = session.query(Person).filter(Person.age.in_([25, 30, 35])).all()

# Chain multiple filters (AND)
results = (
    session.query(Person)
    .filter(Person.age >= 21)
    .filter(Person.email.is_not_null())
    .all()
)
```

### Ordering and Pagination

```python
# Order by
sorted_people = (
    session.query(Person)
    .order_by(Person.name)
    .all()
)

# Descending order
oldest_first = (
    session.query(Person)
    .order_by(Person.age, descending=True)
    .all()
)

# Pagination
page_2 = (
    session.query(Person)
    .order_by(Person.name)
    .skip(20)    # Skip first 20
    .limit(10)   # Take 10
    .all()
)
```

### Bulk Operations

```python
# Delete all matching
deleted_count = (
    session.query(Person)
    .filter(Person.age < 18)
    .delete()
)

# Update all matching
updated_count = (
    session.query(Person)
    .filter(Person.age.is_null())
    .update(age=0)
)

# order_by / skip / limit choose which matches are written: this deletes one node
session.query(Person).order_by(Person.age).limit(1).delete()
```

`delete()` and `update()` refuse a builder with a search or a `traverse()` (`QueryError`):
run the query with `all()` and act on the returned instances instead.

### Vector, Sparse & Hybrid Search

The query builder wraps uni's retrieval procedures, so you stay in typed, model-bound code instead
of hand-writing Cypher. These examples use the `Document` model defined under [Vectors](#vectors).

```python
# Your embedding model produces these; constant vectors stand in for it here
query_vec = [0.1] * 1536
sparse_vec = {1: 1.4, 7: 0.9}  # {term_id: weight}

session.add_all([
    Document(
        title="Q3 report",
        content="Quarterly revenue grew by a tenth",
        year=2024,
        embedding=query_vec,
        splade=sparse_vec,  # saved as uni_db.SparseVector
    ),
    Document(
        title="Travel policy",
        content="Book trains rather than flights",
        year=2019,
        embedding=[0.1, -0.1] * 768,
    ),
])
session.commit()
```

```python
# Dense vector search
similar = (
    session.query(Document)
    .vector_search("embedding", query_vec, k=5, threshold=0.8)
    .all()
)

# Learned-sparse (SPLADE) search
# query is a SparseVector, dict[int, float], or (indices, values) pair
sparse_hits = (
    session.query(Document)
    .sparse_search("splade", {1: 1.4, 7: 0.9}, k=10)
    .all()
)

# Three-way fused hybrid search (dense + full-text + sparse)
hits = (
    session.query(Document)
    .hybrid_search(
        vector=("embedding", query_vec),       # (property, precomputed vec); bare "embedding" auto-embeds
        fts=("content", "quarterly revenue"),   # (property, full-text query text)
        sparse=("splade", sparse_vec),          # (property, sparse query)
        method="rrf",                           # default (None) = engine default 'rrf'; or "weighted",
                                                # "relative_score"/"rsf", "dbsf" with weights=[v, f, s]
        k=10,
    )
    .all()
)
```

`pre_filter` scopes a vector or sparse search **before** the top-`k` cut: only rows that pass it
are ranked. It is a predicate over the model's stored columns by bare name. `.filter()` is
different: it trims the `k` rows the search already returned, so it can leave fewer than `k`.

```python
recent = (
    session.query(Document)
    .vector_search("embedding", query_vec, k=5, pre_filter="year >= 2020")
    .all()
)
```

Every result from these three methods carries a `.search_scores` sidecar:

```python
for doc in hits:
    s = doc.search_scores             # SearchScores (None for ordinary queries)
    print(doc.title, s.score)         # fused score used for ordering
    print(s.vector, s.fts, s.sparse)  # per-arm branch scores (None when that arm is off)
```

!!! note "Under the hood"
    `hybrid_search()` wraps the [`uni.search`](../features/hybrid-search.md) procedure. Supply at
    least one of `vector` / `fts` / `sparse`; a single shared query text (from `fts`'s text or the
    `query_text=` kwarg) drives both full-text matching and dense auto-embed. See
    [Hybrid Search](../features/hybrid-search.md) for fusion methods (RRF vs weighted) and score
    transparency. `method` defaults to `None`, which leaves the choice to the engine (`'rrf'`).
    `weights` and `alpha` need a method that reads them (`weights`: `'weighted'`,
    `'relative_score'`/`'rsf'`, `'dbsf'`; `alpha`: two-way `'weighted'`), and `rrf_k` needs
    `'rrf'`; otherwise `hybrid_search()` raises `QueryError`. `weights` has 3 entries
    `[vector, fts, sparse]` with a sparse arm and 2 `[vector, fts]` without one.

## Creating Edges

```python
bob = Person(name="Bob", email="bob@example.com")
charlie = Person(name="Charlie", email="charlie@example.com")
session.add_all([bob, charlie])
session.commit()

# Create edge with properties dict
session.create_edge(alice, "FRIEND_OF", bob, {"since": date(2020, 1, 1), "strength": 0.9})

# Create edge with edge model
friendship = FriendshipEdge(since=date.today(), strength=0.8)
session.create_edge(alice, "FRIEND_OF", charlie, friendship)
```

Once the edge model is registered, a dict is checked and completed as an instance is: its
values are converted, and a field you leave out gets its default (`strength` would be 1.0).
An edge without `since`, or with a number for that date, is refused with pydantic's
`ValidationError`. Of an edge type without a registered model, the dict is stored as it is.

`session.create_edge` commits at once, in a transaction of its own; it does not wait for
`session.commit()`. Both endpoints must already be saved (have a `vid`). To create several
edges, or nodes and edges, atomically, use `tx.create_edge` inside a
[transaction](#transactions).

## Raw Cypher

When you need features not yet in the query builder, use raw Cypher:

```python
# Simple query
results = session.cypher(
    "MATCH (p:Person) WHERE p.age > $age RETURN p.name as name, p.age as age",
    params={"age": 25}
)
for row in results:
    print(f"{row['name']}: {row['age']}")

# With type mapping (returns Person instances)
people = session.cypher(
    "MATCH (p:Person)-[:FRIEND_OF]-(friend) WHERE p.name = $name RETURN friend",
    params={"name": "Alice"},
    result_type=Person
)
```

## Transactions

```python
# Context manager (recommended)
with session.transaction() as tx:
    dana = Person(name="Dana", email="dana@example.com")
    erin = Person(name="Erin", email="erin@example.com")
    tx.add(dana)
    tx.add(erin)
    # nodes added above are fine; `since` is required by FriendshipEdge
    tx.create_edge(dana, "FRIEND_OF", erin, FriendshipEdge(since=date.today()))
    # Commits automatically, rolls back on exception

# Manual transaction
tx = session.begin()
try:
    tx.add(Person(name="Frank", email="frank@example.com"))
    tx.commit()
except Exception:
    tx.rollback()
    raise
```

## Lifecycle Hooks

Add custom logic at various points in the entity lifecycle:

```python
from uni_pydantic import before_create, after_create, before_update
from datetime import datetime

class Account(UniNode):
    name: str
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @before_create
    def set_timestamps(self):
        self.created_at = datetime.now()
        self.updated_at = datetime.now()

    @after_create
    def log_creation(self):
        print(f"Created account: {self.name}")

    @before_update
    def update_timestamp(self):
        self.updated_at = datetime.now()

# A model defined later is registered and synced the same way
session.register(Account)
session.sync_schema()
session.add(Account(name="alice"))
session.commit()  # prints "Created account: alice"
```

## Working with Vectors

The `Document` model and its data come from [Vectors](#vectors) and
[Vector, Sparse & Hybrid Search](#vector-sparse-hybrid-search). Besides the query builder,
Cypher functions work on the same fields:

```python
similar_docs = session.cypher(
    """
    MATCH (d:Document)
    WHERE similar_to(d.embedding, $query_vec) > 0.8
    RETURN d.title as title
    """,
    params={"query_vec": query_vec}
)
```

### Multi-vector (ColBERT) and typed maps

Use `list[Vector[N]]` for late-interaction (ColBERT) token embeddings, and `dict[str, V]` for typed maps:

```python
from uni_pydantic import Vector

class Passage(UniNode):
    title: str
    tokens: list[Vector[96]]          # multi-vector -> list:vector:96
    section_scores: dict[str, float] = {}   # typed map -> map:string:float64

session.register(Passage)
session.sync_schema()

passage = Passage(
    title="My Passage",
    tokens=[Vector[96]([0.1] * 96), Vector[96]([0.2] * 96)],
    section_scores={"intro": 0.9, "body": 0.7},
)
session.add(passage)
session.commit()
```

A MUVERA / MaxSim index on the `tokens` field is created via Cypher DDL or the imperative schema API (not via `Field()`); see [Vector Search — Multi-Vector](../features/vector-search.md#multi-vector-search-colbert-late-interaction).

## Best Practices

### 1. Define Models in Separate Module

```python
# models.py
from uni_pydantic import UniNode, UniEdge, Field, Relationship

class User(UniNode):
    ...

class Post(UniNode):
    ...
```

### 2. Use Type Hints Consistently

```python
# Good
friends: list["Person"] = Relationship("FRIEND_OF")
manager: "Person | None" = Relationship("REPORTS_TO")

# Avoid
friends = Relationship("FRIEND_OF")  # No type hint
```

### 3. Batch Operations

```python
batch = [Person(name=f"Batch{i}", email=f"batch{i}@example.com") for i in range(6)]

# Good - single commit
session.add_all(batch[:3])
session.commit()

# Avoid - one commit per node
for person in batch[3:]:
    session.add(person)
    session.commit()
```

### 4. Use Transactions for Related Operations

```python
# Commit creates the transaction's nodes before its edges, so an edge may
# join nodes added in the same transaction (or nodes saved earlier)
grace = Person(name="Grace", email="grace@example.com")
heidi = Person(name="Heidi", email="heidi@example.com")
with session.transaction() as tx:
    for person in (grace, heidi):
        tx.add(person)
    tx.create_edge(grace, "FRIEND_OF", heidi, FriendshipEdge(since=date.today()))
    tx.create_edge(grace, "FRIEND_OF", bob, FriendshipEdge(since=date.today()))
    # All or nothing
```

## Next Steps

- [Pydantic OGM Reference](../reference/pydantic-ogm.md) - Complete API documentation
- [Hybrid Search](../features/hybrid-search.md) - Fusion methods behind `hybrid_search()`
- [Example Notebooks](../examples/index.md) - Interactive examples with uni-pydantic
- [Schema Design](schema-design.md) - Best practices for graph modeling
