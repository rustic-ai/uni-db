# uni-pydantic Design (Current)

## Overview

uni-pydantic is a Pydantic v2-based OGM for the Uni graph database. It provides
schema-from-models generation, a type-safe query builder, and a session API for
CRUD operations. The implementation is synchronous (matching the current
uni_db bindings) and focuses on additive schema sync.

## Current Implementation

### Core Models

- `UniNode` and `UniEdge` are Pydantic v2 models with dirty tracking and
  session-aware identity fields (`_vid`, `_uid`).
- `Vector[N]` is supported as a custom type for fixed-dimension embeddings.
- Relationship fields are declared with `Relationship(...)` and exposed through
  `RelationshipDescriptor` for lazy loading.

### Schema Generation

- `SchemaGenerator` registers node/edge models, builds a `DatabaseSchema`, and
  applies it to `uni_db.Uni`.
- Schema sync is additive-only and atomic: one `db.schema()` builder declares
  every registered label and edge type, new or existing, with every property,
  index (`btree`, `hash`, `bitmap`, `inverted`, `fulltext` with its tokenizer,
  `vector` with its metric, `sparse`) and `unique=True` constraint, and
  `apply()` runs once. An unchanged re-sync is a no-op in the engine. Any
  failure raises `SchemaError` with the uni-db error as `__cause__`.
- Edge-property indexes are not supported (refused at class definition);
  edge `unique=True` is.

### Session & CRUD

- `UniSession` provides:
  - `register`, `sync_schema`, `add`, `add_all`, `commit`, `delete`, `refresh`.
  - `begin()` and context-managed `transaction()` using `uni_db.Transaction`.
- `commit()` writes pending inserts/updates/deletes and calls `db.flush()`.
- `_core.py` alone owns what a session knows of an entity (unsaved, pending,
  clean, changed, to be deleted). `UniSession` and `AsyncUniSession` share it and
  add only the database calls. A commit takes the pending work out, writes it, and
  then settles it or puts it back; no user code runs in between, and all `after_*`
  hooks run after it is settled. `check_source_patterns.py` (rule `ogm-state`)
  keeps other files from changing that state.

### Query DSL

- `QueryBuilder` supports:
  - `filter`, `order_by`, `limit`, `skip`, `distinct`.
  - `traverse` and `eager_load` (relationship traversal / prefetch).
  - `vector_search` using `CALL uni.vector.query`.
- Queries are compiled to Cypher and executed via `uni_db.Uni.query` or
  `uni_db.Uni.execute`.
- Every builder setting reaches the Cypher or is refused: `count()` /
  `exists()` / `delete()` / `update()` honour distinct, skip, limit and order;
  writes refuse a search or a traversal; a second search, or a search with a
  traversal, is refused.

### Relationships

- Lazy and eager loading share one query builder and one hydrator
  (`query.relationship_query`, `query.hydrate_relationship_rows`): rows are
  hydrated as the registered target model (or a registered subclass); an
  unregistered target raises `NotRegisteredError`. With `edge_model=` each
  result is a `(node, edge)` pair. `eager=True` relationships load with every
  query / `get` that returns the model, one level deep.
- Deleting a node always removes its relationships (`DETACH DELETE`);
  `cascade_delete` is deprecated.

### Lifecycle Hooks

- Supported hook decorators: `before_create`, `after_create`, `before_update`,
  `after_update`, `before_delete`, `after_delete`, `before_load`, `after_load`.

## Data Type Mapping (Python -> Uni)

- `str` -> `string`
- `int` -> `int64`
- `float` -> `float64`
- `bool` -> `bool`
- `datetime` -> `datetime`
- `date` -> `date`
- `time` -> `time`
- `timedelta` -> `duration`
- `bytes` -> `bytes`
- `dict` -> `json`
- `list[T]` -> `list<T>`
- `Vector[N]` -> `vector:N`
- `T | None` -> nullable

## Known Gaps / Not Yet Implemented

- `Field(generated=...)` is refused: uni-db has no user-declared generated
  properties.
- Edge-property indexes are refused: the engine indexes vertex labels only.
- An existing edge type's endpoints cannot be widened; `sync_schema` refuses a
  model that adds one.

## Package Layout

```
uni-pydantic/
├── pyproject.toml
├── src/uni_pydantic/
│   ├── __init__.py
│   ├── _core.py
│   ├── base.py
│   ├── exceptions.py
│   ├── fields.py
│   ├── hooks.py
│   ├── query.py
│   ├── schema.py
│   ├── session.py
│   └── types.py
└── tests/
```
