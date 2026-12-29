# Uni: Embedded Graph & Vector Database

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Rust](https://img.shields.io/badge/rust-1.97+-orange.svg)](https://www.rust-lang.org)
[![Python](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org)

**Uni** is an embedded database that combines a property graph (OpenCypher), vector search, and columnar storage (Lance) into a single engine. Designed for applications requiring local, fast, multimodal data access with object storage (S3/GCS/Azure/local) durability.

Part of [The Rustic Initiative](https://www.rustic.ai) by [Dragonscale Industries Inc.](https://www.dragonscale.ai)

## Key Features

- **Embedded & Serverless:** Runs as a library within your application — no server process.
- **Property Graph:** OpenCypher queries with MATCH, CREATE, WHERE, ORDER BY, LIMIT, and aggregations.
- **Serializable Transactions:** Snapshot isolation + optimistic concurrency control, on by default — conflicting concurrent commits abort with a retriable error instead of silently losing writes.
- **Locy Reasoning:** Datalog-style recursive rules over the graph, with probabilistic semantics and neural predicates.
- **Vector Search:** K-NN similarity search (L2, cosine) with pre-filter and threshold support, plus hybrid vector + BM25 fusion.
- **Columnar Storage:** Lance-backed persistence on local disk or object storage (S3/GCS/Azure).
- **Graph Algorithms:** PageRank, Louvain, shortest path, and more via the built-in algorithm library.
- **Forks:** Named, durable, writable graph branches with nesting, TTL, structural diff, and content-UID-keyed write-audit-publish promotion to primary. See [`website/docs/features/forks.md`](website/docs/features/forks.md).
- **Rust & Python:** Native Rust crate and Python bindings (PyO3).

## Getting Started

Coming from an earlier release? Read [Upgrading](https://rustic-ai.github.io/uni-db/guides/upgrading/) and the [release notes](docs/release_notes/) before you open an existing store.

In the schema builder, `.property()` and `.vector()` declare a **required** value: a write without it fails. `.property_nullable()` declares an optional one.

### Rust

Requires Rust 1.97 or newer. Add to your `Cargo.toml`:

```toml
[dependencies]
uni-db = "7"
```

```rust
use uni_db::{DataType, Uni};

let db = Uni::open("./my_graph").build().await?;

// Define schema
db.schema()
    .label("Person")
    .property("name", DataType::String)
    .property("age", DataType::Int)
    .done()
    .apply()
    .await?;

// Write data in a transaction
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Person {name: 'Alice', age: 30})").await?;
tx.execute("CREATE (:Person {name: 'Bob', age: 25})").await?;
tx.commit().await?;

// Query through the session
let results = session
    .query_with("MATCH (p:Person) WHERE p.age > $min RETURN p.name AS name")
    .param("min", 28)
    .fetch_all()
    .await?;
```

### Python

Requires Python 3.12 or newer.

```bash
pip install uni-db
```

```python
import uni_db

# Open or create a database
db = uni_db.Uni.open("./my_graph")

# Define schema
(
    db.schema()
    .label("Person")
    .property("name", "string")
    .property("age", "int")
    .index("name", "btree")
    .done()
    .apply()
)

# Write data in a transaction
session = db.session()
tx = session.tx()
tx.execute("CREATE (:Person {name: 'Alice', age: 30})")
tx.execute("CREATE (:Person {name: 'Bob', age: 25})")
tx.commit()

# Query through the session
results = session.query_with(
    "MATCH (p:Person) WHERE p.age > $min RETURN p.name AS name"
).param("min", 28).fetch_all()

for row in results:
    print(row["name"])  # Alice
```

## Vector Search

This continues the Python example above. The vectors come from your embedding model; constant ones stand in for them here.

```python
my_embedding = [0.1] * 128
query_embedding = [0.1] * 128

# Create schema with an indexed vector property
(
    db.schema()
    .label("Document")
    .property("text", "string")
    .vector("embedding", 128)
    .index("embedding", {"type": "vector", "metric": "cosine"})
    .done()
    .apply()
)

# Insert data
tx = session.tx()
tx.execute_with(
    "CREATE (:Document {text: $text, embedding: $vec})"
).param("text", "hello world").param("vec", my_embedding).run()
tx.commit()

# K-NN search via Cypher procedure
results = session.query_with("""
    CALL uni.vector.query('Document', 'embedding', $vec, 10)
    YIELD node, distance
    RETURN node.text AS text, distance
    ORDER BY distance
""").param("vec", query_embedding).fetch_all()
```

## Async API

The async API mirrors the sync one (`AsyncUni`, sessions, transactions):

```python
import asyncio
import uni_db

async def main():
    async with await uni_db.AsyncUni.open("./my_async_graph") as db:
        session = db.session()
        tx = await session.tx()
        await tx.execute("CREATE (:Person {name: 'Alice', age: 30})")
        await tx.commit()
        results = await session.query("MATCH (p:Person) RETURN p.name AS name")
        print([row["name"] for row in results])  # ['Alice']

asyncio.run(main())
```

One process holds a store for writing at a time, so this example uses a directory of its own.

## Python OGM (uni-pydantic)

```bash
pip install uni-pydantic
```

```python
import uni_db
from uni_pydantic import UniNode, UniSession, Field, Relationship, Vector

class Member(UniNode):
    name: str
    age: int | None = None
    email: str = Field(unique=True, index="btree")
    embedding: Vector[128] | None = Field(default=None, metric="cosine")
    friends: list["Member"] = Relationship("FRIEND_OF", direction="both")

session = UniSession(uni_db.Uni.open("./my_members"))
session.register(Member)
session.sync_schema()

alice = Member(name="Alice", age=30, email="alice@example.com")
session.add(alice)
session.commit()

adults = session.query(Member).filter(Member.age >= 18).order_by(Member.name).all()
print([m.name for m in adults])  # ['Alice']
```

## Documentation

- [Full Documentation](https://rustic-ai.github.io/uni-db)
- [Upgrading](https://rustic-ai.github.io/uni-db/guides/upgrading/)
- [Release Notes](docs/release_notes/)
- [GitHub Repository](https://github.com/rustic-ai/uni-db)

## License

Apache 2.0 — see [LICENSE](LICENSE) for details.

---

**Uni** is developed by [Dragonscale Industries Inc.](https://www.dragonscale.ai) as part of [The Rustic Initiative](https://www.rustic.ai).
