# Uni - Embedded Graph Database

[![Crates.io](https://img.shields.io/crates/v/uni-db.svg)](https://crates.io/crates/uni-db)
[![Documentation](https://docs.rs/uni-db/badge.svg)](https://docs.rs/uni-db)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

**Uni** is an embedded, multimodal database that combines **Property Graph** (OpenCypher), **Vector Search**, and **Columnar Storage** (Lance) into a single engine. It is designed for high-performance, local-first applications with object storage durability (S3/GCS/Azure).

Part of [The Rustic Initiative](https://www.rustic.ai) by [Dragonscale Industries Inc.](https://www.dragonscale.ai)

## Features

- **Embedded**: Runs in-process with your application (no sidecar required).
- **Multimodal**: Graph + Vector + Columnar in one engine.
- **OpenCypher**: Execute complex graph pattern matching queries.
- **Vector Search**: Native support for vector embeddings and KNN search.
- **Hybrid Storage**: Fast local WAL/ID allocation with bulk data + catalog metadata in S3/GCS/Azure.
- **Graph Algorithms**: Built-in PageRank, WCC, ShortestPath, and more.

## Installation

Add `uni-db` to your `Cargo.toml`. The crate is published as `uni-db`; the
library is imported as `uni_db`. Rust 1.97 or newer is required.

```toml
[dependencies]
uni-db = "7"
tokio = { version = "1", features = ["full"] }
```

## Quick Start

### 1. Open Database

```rust
use uni_db::{DataType, IndexType, Uni, VectorAlgo, VectorIndexCfg, VectorMetric};

#[tokio::main]
async fn main() -> Result<(), uni_db::UniError> {
    // Open (or create) a local database
    let db = Uni::open("./my_graph_db")
        .build()
        .await?;
    
    // Define the schema. `.property()` declares a required value and
    // `.property_nullable()` an optional one.
    db.schema()
        .label("Person")
            .property("name", DataType::String)
            .property("age", DataType::Int64)
            .property_nullable("embedding", DataType::Vector { dimensions: 384 })
            .index("embedding", IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: None,
            }))
        .apply()
        .await?;

    // The steps below go here.
    Ok(())
}
```

`.vector("embedding", 384)` is short for a **required** vector property: every
write to the label must then supply one.

### 2. Insert Data

Writes go through a transaction on a session; `Session::query` is read-only.

```rust
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (p:Person {name: 'Alice', age: 30})").await?;

// Values from outside go in as parameters. `embedding` is a stand-in for the
// output of your embedding model.
let embedding: Vec<f32> = vec![0.1; 384];
tx.execute_with("CREATE (p:Person {name: $name, age: $age, embedding: $embedding})")
    .param("name", "Bob")
    .param("age", 41)
    .param("embedding", embedding)
    .run()
    .await?;
tx.commit().await?;
```

### 3. Query Data

```rust
let results = db
    .session()
    .query("MATCH (p:Person) WHERE p.age > 25 RETURN p.name, p.age")
    .await?;

for row in results.rows() {
    let name: String = row.get("p.name")?;
    let age: i64 = row.get("p.age")?;
    println!("Found: {name} ({age})");
}
```

### 4. Vector Search

Vector search is a procedure call in Cypher — `uni.vector.query(label,
property, query, k)`. `k` is required, and the yielded `score` increases with
similarity.

```rust
let query_vec: Vec<f32> = vec![0.1; 384];
let session = db.session();
let results = session
    .query_with(
        "CALL uni.vector.query('Person', 'embedding', $q, 5) \
         YIELD node, score \
         RETURN node.name AS name, score ORDER BY score DESC",
    )
    .param("q", query_vec)
    .fetch_all()
    .await?;
```

## Storage Backends

Uni supports local filesystem and object storage (S3, GCS, Azure).

### Hybrid Mode (Recommended for Cloud)

Keep WAL and ID allocation on fast local disk (SSD), while storing bulk data and catalog metadata in S3.

```rust
let db = Uni::open("./local_meta")
    .hybrid("s3://my-bucket/graph-data")
    .build()
    .await?;
```

Credentials, region and endpoint come from the environment (`AWS_*`,
`GOOGLE_*`, `AZURE_*`); `.cloud_storage(CloudStorageConfig::S3 { .. })` or
`.storage_option(key, value)` sets them in code.

## Performance

For allocation-heavy workloads (many small mutations, concurrent Cypher
`CREATE`/`MERGE`, etc.), the default glibc allocator becomes the dominant
bottleneck — its per-arena locks and the kernel's per-CPU page allocator
serialize under concurrent churn. Opt in to mimalloc:

```toml
[dependencies]
uni-db = { version = "7", features = ["mimalloc"] }
```

```rust
// in your binary's main.rs:
#[global_allocator]
static GLOBAL: uni_db::MiMalloc = uni_db::MiMalloc;
```

In the `concurrent_mutations` benchmark (`cargo bench --bench
concurrent_mutations`) this was 2.5 to 3.1 times faster, for 24 sessions down to
one; see the
[measured table](https://rustic-ai.github.io/uni-db/guides/performance-tuning/#use-mimalloc-as-global-allocator).
The `uni` CLI binary already does this by default.

## Documentation

- [Full Documentation](https://rustic-ai.github.io/uni-db)
- [Rust API Reference](https://docs.rs/uni-db)
- [Upgrading](https://rustic-ai.github.io/uni-db/guides/upgrading/)
- [Release Notes](https://github.com/rustic-ai/uni-db/tree/main/docs/release_notes)
- [GitHub Repository](https://github.com/rustic-ai/uni-db)

## License

Apache 2.0 - see [LICENSE](https://github.com/rustic-ai/uni-db/blob/main/LICENSE) for details.

---

Developed by [Dragonscale Industries Inc.](https://www.dragonscale.ai) as part of [The Rustic Initiative](https://www.rustic.ai).
