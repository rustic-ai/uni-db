# uni-db: Python Bindings for Uni Graph Database

[![PyPI](https://img.shields.io/pypi/v/uni-db.svg)](https://pypi.org/project/uni-db/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Python bindings for the **Uni** embedded graph database.

Part of [The Rustic Initiative](https://www.rustic.ai) by [Dragonscale Industries Inc.](https://www.dragonscale.ai)

## Installation

Requires Python 3.12 or newer (on an older Python, `pip` installs 6.0.0).

```bash
pip install uni-db
```

Wheels with GPU support and a smaller one without Candle are listed under
[Wheel variants](https://rustic-ai.github.io/uni-db/getting-started/installation/#wheel-variants).
Coming from an earlier release? Read [Upgrading](https://rustic-ai.github.io/uni-db/guides/upgrading/) before you open an
existing store.

The Python examples below continue one another, from top to bottom.

## Quick Start

```python
from uni_db import Uni

# Open or create a database (`Uni.in_memory()` for an ephemeral one)
db = Uni.open("./my_graph")

# Define schema
db.schema() \
    .label("Person") \
        .property("name", "string") \
        .property_nullable("age", "int64") \
        .index("name", "btree") \
    .apply()

# Write data. `Uni` is lifecycle and admin only: reads go through a Session,
# writes through a transaction on one.
session = db.session()
tx = session.tx()
tx.execute("CREATE (p:Person {name: 'Alice', age: 30})")
tx.execute("CREATE (p:Person {name: 'Bob', age: 25})")
tx.commit()

# Query (read-only)
results = session.query(
    "MATCH (p:Person) WHERE p.age > $min RETURN p.name",
    {"min": 28},
)
print([row.to_dict() for row in results])  # [{'p.name': 'Alice'}]
```

## Schema Operations

```python
# Labels, edge types, properties and indexes are all declared through the
# schema builder and committed together by a single `.apply()`.
#
# `.property()` and `.vector()` declare a REQUIRED value: a write without it
# fails. `.property_nullable()` declares an optional one.
db.schema() \
    .label("Person") \
        .property("name", "string") \
        .property_nullable("age", "int64") \
        .property_nullable("embedding", "vector:384") \
        .index("name", "btree") \
        .index("embedding", {"type": "vector", "metric": "cosine"}) \
        .done() \
    .edge_type("KNOWS", ["Person"], ["Person"]) \
        .property_nullable("since", "date") \
    .apply()

# Introspection
db.schema().current()        # dict view of the whole schema
db.schema().current_typed()  # typed `Schema` object
```

## Transactions

```python
tx = db.session().tx()
tx.execute("CREATE (p:Person {name: 'Charlie'})")
tx.commit()   # or tx.rollback()
```

## Bulk Loading

The bulk writer is built from a transaction.

```python
tx = db.session().tx()
writer = tx.bulk_writer().build()
vids = writer.insert_vertices("Person", [
    {"name": "Alice", "age": 30},
    {"name": "Bob",   "age": 25},
])
writer.insert_edges("KNOWS", [
    (vids[0], vids[1], {}),   # (src_vid, dst_vid, properties)
])
writer.commit()
tx.commit()
```

## Vector Search

```python
# Declare the vector column and its index
db.schema() \
    .label("Document") \
        .property("text", "string") \
        .property("category", "string") \
        .vector("embedding", 128) \
        .index("embedding", {"type": "vector", "metric": "cosine"}) \
    .apply()

my_embedding = [0.1] * 128  # stand-in for the output of your embedding model

session = db.session()
tx = session.tx()
tx.execute(
    "CREATE (d:Document {text: 'hello world', category: 'tech', embedding: $v})",
    {"v": my_embedding},
)
tx.commit()
db.flush()

# K-NN search. `k` is required.
results = session.query('''
    CALL uni.vector.query('Document', 'embedding', $vec, 10)
    YIELD node, score
    RETURN node.text AS text, score
    ORDER BY score DESC
''', {"vec": my_embedding})

# K-NN with pre-filter (SQL WHERE expression)
results = session.query('''
    CALL uni.vector.query('Document', 'embedding', $vec, 10, 'category = "tech"')
    YIELD node, score
    RETURN node.text AS text, score
''', {"vec": my_embedding})

# K-NN with a similarity floor. `threshold` is a MINIMUM SIMILARITY on the
# same scale as `score` (larger is a better match), not a maximum distance.
results = session.query('''
    CALL uni.vector.query('Document', 'embedding', $vec, 10, NULL, 0.8)
    YIELD node, score
    RETURN node.text AS text, score
''', {"vec": my_embedding})
```

`YIELD` columns: `node` (the matched vertex), `score` (similarity, larger is better) and `distance` (the raw metric distance).

## Async API

```python
import asyncio
from uni_db import AsyncUni

async def main():
    # or: await AsyncUni.temporary()
    async with await AsyncUni.open("./my_async_graph") as db:
        session = db.session()
        tx = await session.tx()
        await tx.execute("CREATE (p:Person {name: 'Alice', age: 30})")
        await tx.commit()

        results = await session.query("MATCH (p:Person) RETURN p.name AS name")
        print([row["name"] for row in results])  # ['Alice']

asyncio.run(main())
```

A store is open for writing in one place at a time: opening `./my_graph` again
while `db` above holds it raises `UniStoreLockedError`. Call `db.shutdown()` first.

## Forks

Named, durable, isolated branches of the graph. A fork lets a session
reason about an alternate version of the database — what-if analysis,
audits, scenario sandboxing — that survives across restarts.

```python
import uni_db
from datetime import timedelta

fork_db = uni_db.Uni.temporary()
fork_db.schema().label("Person").property("name", "string").apply()

primary = fork_db.session()

# Open or create a fork. The TTL drops it after an hour.
fork = primary.fork("scenario_1").ttl(timedelta(hours=1)).build()
tx = fork.tx()
tx.execute("CREATE (:Person {name: 'fork-only'})")
tx.commit()

# Fork sees primary state + its own writes; primary unchanged.
print(fork.query("MATCH (p:Person) RETURN count(p) AS n")[0]["n"])     # 1
print(primary.query("MATCH (p:Person) RETURN count(p) AS n")[0]["n"])  # 0

# A tag names the fork's state at this point and protects the fork: while it
# has a tag, `drop_fork` raises `UniForkTaggedError` and nothing is removed.
fork_db.tag_fork("scenario_1", "audit-2026-q1")
print(fork_db.list_fork_tags("scenario_1"))
del fork, tx

try:
    fork_db.drop_fork("scenario_1")
except uni_db.UniForkTaggedError as e:
    print(e)

# Give the state up: remove the tag, then drop the fork.
fork_db.untag_fork("scenario_1", "audit-2026-q1")
fork_db.drop_fork("scenario_1")
```

A tag does not outlive its fork. To keep an audited state, keep the fork and its
tag for as long as you need it, and give such a fork no TTL.

The async surface mirrors this exactly through `AsyncUni` /
`AsyncSession`. See the
[examples](https://github.com/rustic-ai/uni-db/tree/main/bindings/uni-db/examples)
`fork_quickstart.py` and `fork_audit.py` for runnable demos,
[Forks & Branches](https://rustic-ai.github.io/uni-db/features/forks/) for the
concepts, and the
[Python API reference](https://rustic-ai.github.io/uni-db/reference/python-api/)
for every method, type and error.

## Query Utilities

```python
# Parameterized queries
results = session.query(
    "MATCH (p:Person) WHERE p.name = $name RETURN p",
    {"name": "Alice"},
)

# Explain / profile
plan = session.query_with("MATCH (p:Person) RETURN p").explain()
print(plan.plan_text)

results, stats = session.query_with("MATCH (p:Person) RETURN p").profile()
print(stats.total_time_ms)
```

## Development

```bash
git clone https://github.com/rustic-ai/uni-db
cd uni-db/bindings/uni-db
uv sync --group dev
uv run maturin develop   # builds and installs the extension module
uv run pytest            # run tests
```

## Links

- [Documentation](https://rustic-ai.github.io/uni-db)
- [Upgrading](https://rustic-ai.github.io/uni-db/guides/upgrading/)
- [Release notes](https://github.com/rustic-ai/uni-db/tree/main/docs/release_notes)
- [GitHub](https://github.com/rustic-ai/uni-db)
- [Issues](https://github.com/rustic-ai/uni-db/issues)

## License

Apache 2.0
