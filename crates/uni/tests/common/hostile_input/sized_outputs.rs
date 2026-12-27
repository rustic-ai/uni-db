// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A result whose size is an argument is charged before it is allocated.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, IndexType, Uni, UniError, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

/// Runs each statement against a small store; each must be refused with a
/// memory error (not abort, not time out).
async fn all_refused(statements: &[&str]) -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {n: 2000000000, s: 'abcdefgh'})")
        .await?;
    tx.commit().await?;
    let mut wrong = Vec::new();
    for q in statements {
        eprintln!("> {q}");
        match db
            .session()
            .query_with(q)
            .param("big", 2_000_000_000_i64)
            // Growing to the limit takes a while in an unoptimized build.
            .timeout(Duration::from_secs(150))
            .fetch_all()
            .await
        {
            Ok(r) => wrong.push(format!("{q}: answered {:?}", r.rows().len())),
            Err(e) => {
                let text = e.to_string();
                if !(text.contains("memory") || text.contains("Memory")) {
                    wrong.push(format!("{q}: {text}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

fn in_child(test: &str) {
    let name = format!("hostile_input::sized_outputs::{test}");
    match run_in_child(&name, Duration::from_secs(170), 14_000) {
        ChildEnd::Passed => {}
        other => panic!("{test}: {other:?}"),
    }
}

macro_rules! refused {
    ($name:ident, $($q:expr),+ $(,)?) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() -> Result<()> {
            if !is_child() {
                in_child(stringify!($name));
                return Ok(());
            }
            all_refused(&[$($q),+]).await
        }
    };
}

refused!(
    a_range_is_charged_before_it_is_built,
    "RETURN size(range(1, 2000000000)) AS n",
    // The integers fit; the values the caller gets do not.
    "RETURN range(1, 60000000) AS l",
    "RETURN size(range(1, $big)) AS n",
    "RETURN size(range($big, 1, -1)) AS n",
    "MATCH (x:N) RETURN size(range(1, x.n)) AS n",
    "UNWIND range(1, 2000000000) AS i RETURN count(i) AS n",
    "UNWIND range(1, $big) AS i RETURN i",
    "MATCH (x:N) UNWIND range(1, x.n) AS i RETURN count(i) AS n",
    "MATCH (x:N) WHERE size(range(1, x.n)) > 0 RETURN x.s",
    "RETURN [i IN range(1, $big) | i] AS n",
    "RETURN reduce(a = 0, i IN range(1, $big) | a + i) AS n",
    "RETURN any(i IN range(1, $big) WHERE i < 0) AS n",
);

refused!(
    a_padded_string_is_charged_before_it_is_built,
    "MATCH (x:N) RETURN size(lpad(x.s, x.n)) AS n",
    "MATCH (x:N) WHERE rpad(x.s, x.n, 'ab') = '' RETURN x.s",
    "RETURN size(lpad('a', $big, 'x')) AS n",
    "RETURN size(rpad('a', $big, 'x')) AS n",
);

refused!(
    text_that_grows_by_its_own_size_is_charged,
    "WITH reduce(s = 'ab', i IN range(1, 40) | s + s) AS s RETURN size(s) AS n",
    "WITH reduce(s = 'ab', i IN range(1, 40) | replace(s, 'a', s)) AS s RETURN size(s) AS n",
    "WITH reduce(l = [1, 2], i IN range(1, 40) | l + l) AS l RETURN size(l) AS n",
);

/// The bound does not reach what a statement could always do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_sizes_still_answer() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let rows = db
        .session()
        .query("RETURN size(range(1, 1000000)) AS a, size(range(10, 1)) AS b, range(9223372036854775806, 9223372036854775807) AS c")
        .await?;
    assert_eq!(rows.rows()[0].get::<i64>("a")?, 1_000_000);
    assert_eq!(rows.rows()[0].get::<i64>("b")?, 0);
    Ok(())
}

/// A count larger than the data is no allocation, and an iteration count or a
/// walk length ends with the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_huge_count_argument_costs_what_the_data_does() -> Result<()> {
    if !is_child() {
        in_child("a_huge_count_argument_costs_what_the_data_does");
        return Ok(());
    }
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("D")
        .property("v", DataType::Vector { dimensions: 2 })
        .property("s", DataType::SparseVector { dimensions: 8 })
        .property("t", DataType::String)
        .index("s", IndexType::sparse(8))
        .edge_type("R", &["D"], &["D"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute_with(
        "CREATE (a:D {v: [1.0, 0.0], s: $s, t: 'red lamp'}), \
         (b:D {v: [0.0, 1.0], s: $s, t: 'red desk'}), \
         (a)-[:R]->(b), (b)-[:R]->(a)",
    )
    .param(
        "s",
        Value::SparseVector {
            indices: vec![1],
            values: vec![1.0],
        },
    )
    .run()
    .await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE FULLTEXT INDEX ft FOR (n:D) ON EACH [n.t]")
        .await?;
    tx.commit().await?;

    const MAX: &str = "9223372036854775807";
    let session = db.session();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (what, call) in [
            ("vector", "uni.vector.query('D', 'v', [1.0, 0.0], K)"),
            (
                "tuned vector",
                "uni.vector.query('D', 'v', [1.0, 0.0], 5, null, null, \
                 {nprobes: K, refine_factor: 4294967295, ef_search: K})",
            ),
            ("text", "uni.fts.query('D', 't', 'red', K)"),
            (
                "sparse",
                "uni.sparse.query('D', 's', {indices: [1], values: [1.0]}, K)",
            ),
            (
                "hybrid",
                "uni.search('D', {vector: 'v', fts: 't'}, 'red', [1.0, 0.0], 5, null, \
                 {over_fetch: 1e300})",
            ),
        ] {
            let q = format!(
                "CALL {} YIELD vid RETURN count(vid) AS n",
                call.replace('K', MAX)
            );
            eprintln!("> {q}");
            match session.query(&q).await {
                Ok(r) => assert_eq!(r.rows()[0].get::<i64>("n")?, 2, "{what} ({flushed})"),
                Err(e) => assert!(
                    matches!(
                        e,
                        UniError::InvalidArgument { .. } | UniError::MemoryLimitExceeded { .. }
                    ),
                    "{what} ({flushed}): {e:?}"
                ),
            }
        }
    }
    for call in [
        "uni.algo.randomWalk(['D'], ['R'], K, 1)",
        "uni.algo.randomWalk(['D'], ['R'], 3, K)",
        "uni.algo.pageRank(['D'], ['R'], 0.85, K, 0.0)",
        "uni.algo.eigenvectorCentrality(['D'], ['R'], K, 0.0)",
        "uni.algo.katzCentrality(['D'], ['R'], 0.1, 1.0, K, 0.0)",
        "uni.algo.labelPropagation(['D'], ['R'], K)",
        "uni.algo.pagerank({nodeLabels: ['D'], edgeTypes: ['R'], maxIterations: K})",
    ] {
        let q = format!("CALL {}", call.replace('K', MAX));
        eprintln!("> {q}");
        let started = std::time::Instant::now();
        // Ends either way; a wrong argument would be neither.
        if let Err(e) = session
            .query_with(&q)
            .timeout(Duration::from_secs(1))
            .fetch_all()
            .await
        {
            assert!(
                matches!(
                    e,
                    UniError::Timeout { .. } | UniError::MemoryLimitExceeded { .. }
                ),
                "{call}: {e:?}"
            );
        }
        assert!(started.elapsed() < Duration::from_secs(10), "{call}");
    }
    // The algorithms are off the blocking pool too: nothing holds the shutdown.
    db.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_property_has_a_bounded_width() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for ddl in [
        "CREATE LABEL W (v VECTOR(4000000000))",
        "CALL uni.schema.createLabel('W', {properties: {v: {type: 'VECTOR(4000000000)'}}})",
    ] {
        let tx = db.session().tx().await?;
        let e = tx.execute(ddl).await.expect_err(ddl);
        assert!(e.to_string().contains("65536"), "{ddl}: {e}");
    }
    Ok(())
}

/// An index search and an index build allocate from these numbers before they
/// look at a vector. None can find or link more than there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_search_setting_costs_what_the_table_does() -> Result<()> {
    if !is_child() {
        in_child("a_vector_search_setting_costs_what_the_table_does");
        return Ok(());
    }
    for index in [
        "type: 'hnsw_sq', m: 16, ef_construction: 100",
        "type: 'hnsw_sq', m: 4000000000, ef_construction: 4000000000",
        "type: 'hnsw_flat', ef_construction: 4000000000",
        "type: 'ivf_pq', partitions: 4000000000, sub_vectors: 2",
    ] {
        let db = Uni::in_memory().build().await?;
        db.schema()
            .label("V")
            .property("e", DataType::Vector { dimensions: 4 })
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("UNWIND range(1, 600) AS i CREATE (:V {e: [i * 1.0, 1.0, 2.0, 3.0]})")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            "CREATE VECTOR INDEX vi FOR (n:V) ON (n.e) OPTIONS {{{index}}}"
        ))
        .await?;
        tx.commit().await?;
        for (args, found) in [
            ("3", 3),
            ("9000000000000000000", 600),
            ("3, null, null, {ef_search: 4000000000000000}", 3),
            ("3, null, null, {refine_factor: 4000000000}", 3),
            ("3, null, null, {nprobes: 9000000000000000000}", 3),
            ("4000000000, null, null, {refine_factor: 4000000000}", 600),
        ] {
            eprintln!("> {index} / {args}");
            let rows = db
                .session()
                .query(&format!(
                    "CALL uni.vector.query('V', 'e', [1.0, 1.0, 2.0, 3.0], {args}) \
                     YIELD vid RETURN count(vid) AS n"
                ))
                .await?;
            let n: i64 = rows.rows()[0].get("n")?;
            // A graph search is approximate: at most all, at least the few asked for.
            assert!(
                n >= found.min(3) && n <= found,
                "{index} / {args}: {n} of {found}"
            );
        }
    }
    Ok(())
}
