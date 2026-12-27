//! A column nothing reads is not copied into the rows an operator makes (#373).
//!
//! Each statement binds one 256 KiB value and then turns that row into
//! [`ROWS`]. With the value unread afterwards it may cost a few copies more than
//! the same statement over a short one. Copied per row it is 256 MiB.

// Rust guideline compliant

use uni_db::{Uni, Value};

use super::{exclusive, peak_during};

const ROWS: usize = 1_024;
const PAYLOAD: usize = 256 * 1024;

/// How many copies of the value a statement may hold at once.
const COPIES: usize = 24;

async fn graph() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Hub")
        .property_nullable("k", uni_db::DataType::Int64)
        .label("Item")
        .property_nullable("x", uni_db::DataType::Int64)
        .edge_type("E", &["Hub"], &["Item"])
        .property_nullable("w", uni_db::DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "CREATE (h:Undeclared) WITH h UNWIND range(1, {ROWS}) AS i CREATE (h)-[:LOOSE]->(:Loose {{x: i}})"
    ))
    .await?;
    tx.execute(&format!(
        "CREATE (h:Hub {{k: 1}}) WITH h UNWIND range(1, {ROWS}) AS i CREATE (h)-[:E {{w: i}}]->(:Item {{x: i}})"
    ))
    .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// How far live bytes rise during `query` with a `$p` holding one string of
/// `payload` bytes, and the total it returns.
async fn measure(db: &Uni, query: &str, payload: usize) -> anyhow::Result<(usize, i64)> {
    let list = Value::List(vec![Value::String("x".repeat(payload))]);
    // Once to warm caches that outlive the statement.
    for _ in 0..2 {
        db.session()
            .query_with(query)
            .param("p", Value::List(vec![Value::String("y".into())]))
            .fetch_all()
            .await
            .map_err(|e| anyhow::anyhow!("{query}: {e}"))?;
    }
    let session = db.session();
    let (result, peak) = peak_during(session.query_with(query).param("p", list).fetch_all()).await;
    Ok((peak, result?.rows()[0].get::<i64>("t")?))
}

async fn assert_not_copied(queries: &[(&str, i64)]) -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let db = graph().await?;
    let mut offenders = Vec::new();
    for (query, want) in queries {
        let (small, total) = measure(&db, query, 1).await?;
        assert_eq!(total, *want, "{query}");
        let (large, total) = measure(&db, query, PAYLOAD).await?;
        assert_eq!(total, *want, "{query}");
        let copies = large.saturating_sub(small) / PAYLOAD;
        println!("{copies:5} copies  {query}");
        if copies > COPIES {
            offenders.push(format!("{copies} copies: {query}"));
        }
    }
    assert!(offenders.is_empty(), "\n{}", offenders.join("\n"));
    Ok(())
}

/// The value is bound below the operator and read by nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_unread_column_is_dropped_below_every_fan_out() -> anyhow::Result<()> {
    let n = ROWS as i64;
    assert_not_copied(&[
        ("UNWIND $p AS p UNWIND range(1, 1024) AS i RETURN count(i) AS t", n),
        ("UNWIND $p AS p MATCH (r:Item) RETURN count(r) AS t", n),
        ("UNWIND $p AS p MATCH (r:Item) WHERE r.x >= 0 RETURN count(r.x) AS t", n),
        ("UNWIND $p AS p MATCH (:Hub)-[:E]->(r) RETURN count(r) AS t", n),
        ("UNWIND $p AS p MATCH (:Hub)-[:E*1..2]->(r) RETURN count(r) AS t", n),
        (
            "UNWIND $p AS p MATCH (:Undeclared)-[:LOOSE]->(r:Loose) RETURN count(r) AS t",
            n,
        ),
        (
            "UNWIND $p AS p MATCH (:Undeclared)-[:LOOSE*1..2]->(r:Loose) RETURN count(r) AS t",
            n,
        ),
        ("UNWIND $p AS p OPTIONAL MATCH (r:Item) RETURN count(r) AS t", n),
        ("UNWIND $p AS p OPTIONAL MATCH (:Hub)-[:E]->(r) WHERE r.x > 0 RETURN count(r) AS t", n),
        (
            "UNWIND $p AS p MATCH (h:Hub), (r:Item) MATCH q = shortestPath((h)-[:E*1..2]->(r)) RETURN count(q) AS t",
            n,
        ),
        (
            "UNWIND $p AS p CALL { UNWIND range(1, 1024) AS i RETURN i } RETURN count(i) AS t",
            n,
        ),
        (
            "UNWIND $p AS p CALL uni.algo.wcc({nodeLabels: ['Item'], edgeTypes: ['E']}, {}) YIELD nodeId RETURN count(nodeId) AS t",
            n,
        ),
        ("UNWIND $p AS p WITH p, 1 AS one UNWIND range(1, 1024) AS i WITH p, i RETURN count(i) AS t", n),
        ("UNWIND $p AS p RETURN size([i IN range(1, 1024) | i]) AS t", n),
        ("UNWIND $p AS p RETURN size([i IN range(1, 1024) WHERE i > 0 | i + 1]) AS t", n),
        (
            "UNWIND $p AS p RETURN CASE WHEN all(i IN range(1, 1024) WHERE i > 0) THEN 1 ELSE 0 END AS t",
            1,
        ),
        ("UNWIND $p AS p RETURN reduce(a = 0, i IN range(1, 1024) | a + 1) AS t", n),
        (
            "UNWIND $p AS p MATCH (h:Hub) RETURN size([(h)-[:E]->(r) | r.x]) AS t",
            n,
        ),
    ])
    .await
}

/// The operator itself is the last to read the value.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_only_the_operator_reads_ends_there() -> anyhow::Result<()> {
    let n = ROWS as i64;
    assert_not_copied(&[
        ("UNWIND $p AS p UNWIND range(1, 1023 + size([p])) AS i RETURN count(i) AS t", n),
        (
            "UNWIND $p AS p CALL { WITH p UNWIND range(1, 1023 + size([p])) AS i RETURN i } RETURN count(i) AS t",
            n,
        ),
        (
            "UNWIND $p AS p WITH [p] AS l UNWIND l AS x UNWIND range(1, 1024) AS i RETURN count(i) AS t",
            n,
        ),
    ])
    .await
}

/// What something above still reads is copied into every row, but `UNWIND` and
/// `CALL` hold only one batch of them, closed by bytes and not only by rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_read_above_is_copied_in_bounded_batches() -> anyhow::Result<()> {
    /// A batch closes at 16 MiB, and a few are alive while one is evaluated.
    const COPIES_IN_BATCHES: usize = 5 * 64;
    let _alone = exclusive().await;
    let db = graph().await?;
    for fan_out in [
        "UNWIND range(1, 1024) AS i",
        "CALL { UNWIND range(1, 1024) AS i RETURN i }",
        "CALL { WITH p UNWIND range(1, 1023 + size([p])) AS i RETURN i }",
    ] {
        let query = format!(
            "UNWIND $p AS p {fan_out} RETURN sum(CASE WHEN p STARTS WITH 'z' THEN 0 ELSE 1 END) AS t"
        );
        let (small, _) = measure(&db, &query, 1).await?;
        let (large, total) = measure(&db, &query, PAYLOAD).await?;
        assert_eq!(total, ROWS as i64);
        let copies = large.saturating_sub(small) / PAYLOAD;
        println!("{copies:5} copies  {query}");
        assert!(
            copies <= COPIES_IN_BATCHES,
            "{copies} copies at once: {query}"
        );
    }
    Ok(())
}
