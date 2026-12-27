# Bulk Ingest

Uni includes a bulk writer optimized for high-throughput ingestion. It batches writes and rebuilds indexes at commit time for faster loading.

## What It Provides

- High-throughput vertex and edge insertion.
- Index rebuilding at commit, or deferred per index kind to a background worker.
- Auto-embedding, defaults and declared-type handling, as for a Cypher `CREATE`.
- Progress tracking and stats.

## Example

The bulk writer is strict: the labels and edge types it writes must be declared first.

=== "Rust"
    ```rust
    use std::collections::HashMap;
    use uni_db::{EdgeData, Uni, Value};

    // Runs inside an async fn, e.g. `#[tokio::main] async fn main() -> uni_db::Result<()>`
    // (a complete program is on the Embedded & Serverless page).
    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let tx = session.tx().await?;
    tx.execute("CREATE LABEL Person (name STRING)").await?;
    tx.execute("CREATE EDGE TYPE KNOWS () FROM Person TO Person").await?;
    tx.commit().await?;

    let tx = session.tx().await?;
    let mut writer = tx.bulk_writer().build()?;

    let mut v1 = HashMap::new();
    v1.insert("name".to_string(), Value::from("Alice"));
    let mut v2 = HashMap::new();
    v2.insert("name".to_string(), Value::from("Bob"));

    let vids = writer.insert_vertices("Person", vec![v1, v2]).await?;
    writer
        .insert_edges("KNOWS", vec![EdgeData::new(vids[0], vids[1], HashMap::new())])
        .await?;
    let stats = writer.commit().await?;

    println!("{:?}", stats);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()

    tx = session.tx()
    tx.execute("CREATE LABEL Person (name STRING)")
    tx.execute("CREATE EDGE TYPE KNOWS () FROM Person TO Person")
    tx.commit()

    tx = session.tx()
    writer = tx.bulk_writer().build()

    vids = writer.insert_vertices("Person", [
        {"name": "Alice"},
        {"name": "Bob"},
    ])
    writer.insert_edges("KNOWS", [(vids[0], vids[1], {})])
    stats = writer.commit()

    print(stats)
    ```

## What Each Insert Does

A row goes through the same rules a Cypher `CREATE` of it would:

- **Defaults.** Declared `DEFAULT`s fill properties the row does not name.
- **Declared form.** A list of numbers written to a `VECTOR(n)` property is stored as a vector, a list of such lists in a multi-vector property as a list of vectors, an integer in a `FLOAT` property as a float, and a CRDT (JSON text or a map) as the validated CRDT. An invalid CRDT, or a CRDT of another type, is refused. A bulk-loaded row therefore has the same content identity as the same row created by Cypher, so fork diff and promote pair them. Each loaded vertex is also registered in its label's UID index, which promote uses to find a primary vertex; vertices loaded by an earlier release, which did not register them, are registered once when the database is next opened writable.
- **Auto-embedding.** If a vector or sparse index on the label has an `embedding` config, the writer fills the column from its source properties using the database's embedding runtime (see [Vector Search](../guides/vector-search.md#preparing-uni-xervo-for-auto-embedding)). A vector the row supplies is kept; a `null` (Python `None`) counts as not supplied and is filled. Texts go to the model in chunks of 256. Without a configured runtime the insert fails with `Uni-Xervo runtime not configured for auto-embedding`: configure one, supply the vectors, or remove the `embedding` config.
- **Vector dimensions** are checked on every insert. **NOT NULL, UNIQUE, NODE KEY, EXISTS and CHECK** constraints, and the uniqueness of `ext_id`, are checked when `validate_constraints` is on (the default).

A failed `insert_vertices` call has no effect: none of its rows is staged and no id is allocated. Rows from earlier calls stay staged until `commit()`. The appender stages rows a buffer at a time (`batch_size`), so a failure there drops that buffer.

## Index Rebuilds at Commit

The bulk writer does not update user indexes while it loads; `commit()` rebuilds the indexes of every label the load wrote. Each kind of index can instead be deferred to the background index worker:

| Builder call | Effect |
|---|---|
| `defer_vector_indexes(true)` | Vector, multi-vector and sparse-vector indexes are marked stale at commit and rebuilt in the background. |
| `defer_scalar_indexes(true)` | Every other index (scalar, full-text, JSON full-text, inverted) is marked stale at commit and rebuilt in the background. |
| `defer_*_indexes(false)` | That kind is rebuilt before `commit()` returns. |
| `async_indexes(true)` | Defers every kind whose own `defer_*` flag is not set. |

The default is to rebuild every index before `commit()` returns. A stale index is not used by queries until its rebuild finishes, so results stay correct (queries scan instead). `stats.indexes_pending` and `stats.index_task_ids` report scheduled rebuilds; `db.indexes().rebuild_status()` (Rust and Python) tracks them. The appender takes the same two `defer_*` calls.

## Commit, Abort and Recovery

- **Nothing is visible before `commit()`.** Rows are staged; `commit()` makes the whole load visible at once, and readers never see part of it. `abort()` discards everything staged.
- **The load commits on its own.** Committing or rolling back the transaction the writer was built from neither adds to nor undoes the load.
- **`commit()` says whether to retry.** `Ok(stats)` means the load is applied. `BulkCommitIncomplete` means it is committed and will be finished in the background or at the next open: do not retry. `BulkCommitOutcomeUnknown` means the commit point may or may not have been written: reopen and check `db.bulk_load_applied(load_id)` (the id is also `stats.load_id`) before retrying. Any other error leaves nothing behind, so retrying is safe.
- **A load that failed part way cannot be committed.** Once a call fails after taking rows, every later call returns `BulkLoadFailed` with that failure and nothing is stored. A bulk writer call refused before that has no effect; for the appender, any failed `append` ends the load.
- **Before-triggers block a load.** A synchronous before-trigger that watches what the load writes refuses it with `BulkLoadBlockedByTrigger`; `skip_before_triggers(true)` on the builder loads anyway without running them. After-phase triggers and CDC still receive the load's events.

See [Data Ingestion](../guides/data-ingestion.md#what-commit-returning-means) for the full contract.

## Use Cases

- Initial dataset loads.
- Importing large CSV/JSONL exports.
- Batch updates after offline processing.

## When To Use

Use bulk ingest when load speed matters more than per-write latency and you can rebuild indexes at the end.
