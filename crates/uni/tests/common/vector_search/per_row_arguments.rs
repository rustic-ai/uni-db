// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A search or scoring argument that differs between rows is read per row.
//!
//! `similar_to` took the query text, the label and the kind of comparison from
//! the first row it saw and applied them to the whole batch, so every other
//! row was scored against somebody else's query. Each test here runs one
//! statement over several rows and compares it with one statement per row.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, IndexType, Uni, Value, VectorAlgo, VectorIndexCfg, VectorMetric};

async fn write(db: &Uni, statements: &[&str]) -> Result<()> {
    let session = db.session();
    let tx = session.tx().await?;
    for s in statements {
        tx.execute(s).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// The rows of `cypher`, each as its values.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// Two documents, one about apples and one about bananas.
async fn docs() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("name", DataType::String)
        .property("text", DataType::String)
        .vector("emb", 2)
        .index(
            "emb",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::Cosine,
                embedding: None,
            }),
        )
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE (:Doc {name: 'd1', text: 'apple pie with apple sauce', emb: [1.0, 0.0]})",
            "CREATE (:Doc {name: 'd2', text: 'banana bread', emb: [0.0, 1.0]})",
            "CREATE FULLTEXT INDEX doc_text FOR (d:Doc) ON EACH [d.text]",
        ],
    )
    .await?;
    Ok(db)
}

/// `per_row` over every query at once equals `one` run for each of them.
///
/// `$Q` in `one` is replaced by the query; `queries` are Cypher literals in
/// the order `per_row` returns them.
async fn assert_same(db: &Uni, per_row: &str, one: &str, queries: &[&str]) -> Result<()> {
    let mut want = Vec::new();
    for q in queries {
        want.extend(rows(db, &one.replace("$Q", q)).await?);
    }
    assert!(!want.is_empty(), "{one} returns nothing for {queries:?}");
    assert_eq!(rows(db, per_row).await?, want, "{per_row}");
    Ok(())
}

#[tokio::test]
async fn similar_to_scores_text_against_each_rows_query() -> Result<()> {
    let db = docs().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        assert_same(
            &db,
            "UNWIND ['apple', 'banana'] AS q MATCH (d:Doc) \
             RETURN d.name AS n, similar_to(d.text, q) AS s ORDER BY q, n",
            "MATCH (d:Doc) RETURN d.name AS n, similar_to(d.text, $Q) AS s ORDER BY n",
            &["'apple'", "'banana'"],
        )
        .await?;
        // Each source of a fused call has its own query column.
        assert_same(
            &db,
            "UNWIND ['apple', 'banana'] AS q MATCH (d:Doc) \
             RETURN d.name AS n, similar_to([d.emb, d.text], [[1.0, 0.0], q]) AS s ORDER BY q, n",
            "MATCH (d:Doc) \
             RETURN d.name AS n, similar_to([d.emb, d.text], [[1.0, 0.0], $Q]) AS s ORDER BY n",
            &["'apple'", "'banana'"],
        )
        .await?;
        // A filter keeps the document that matches its row's query.
        let kept = rows(
            &db,
            "UNWIND ['apple', 'banana'] AS q MATCH (d:Doc) WHERE similar_to(d.text, q) > 0.0 \
             RETURN q, d.name ORDER BY q",
        )
        .await?;
        let s = |v: &str| Value::String(v.to_string());
        assert_eq!(
            kept,
            [[s("apple"), s("d1")], [s("banana"), s("d2")]],
            "flushed {flushed}"
        );
    }
    Ok(())
}

/// A NULL query scores NULL for its own row only, wherever it stands.
#[tokio::test]
async fn a_null_query_is_one_rows_null() -> Result<()> {
    let db = docs().await?;
    db.flush().await?;
    let got = rows(
        &db,
        "UNWIND [null, 'apple', 'banana'] AS q MATCH (d:Doc) \
         RETURN similar_to(d.text, q) IS NULL AS missing, count(*) AS c ORDER BY missing",
    )
    .await?;
    assert_eq!(
        got,
        [
            [Value::Bool(false), Value::Int(4)],
            [Value::Bool(true), Value::Int(2)]
        ]
    );
    Ok(())
}

/// Each row says for itself which comparison its operands call for.
#[tokio::test]
async fn similar_to_picks_the_comparison_per_row() -> Result<()> {
    let db = docs().await?;
    db.flush().await?;
    let got = rows(
        &db,
        "UNWIND [{i: 0, s: [1.0, 0.0], q: [1.0, 0.0]}, \
                 {i: 1, s: {indices: [1], values: [2.0]}, q: {indices: [1], values: [3.0]}}, \
                 {i: 2, s: [[1.0, 0.0], [0.0, 1.0]], q: [[1.0, 0.0], [0.0, 1.0]]}] AS r \
         RETURN similar_to(r.s, r.q) AS s ORDER BY r.i",
    )
    .await?;
    // Cosine of a vector with itself, a dot product, and MaxSim over two.
    assert_eq!(
        got,
        [
            [Value::Float(1.0)],
            [Value::Float(6.0)],
            [Value::Float(2.0)]
        ]
    );
    Ok(())
}

/// A row is looked up in the index of its own label.
#[tokio::test]
async fn similar_to_uses_each_rows_label() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("A")
        .property("text", DataType::String)
        .label("B")
        .property("text", DataType::String)
        .label("Aa")
        .property_nullable("other", DataType::String)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE (:A {text: 'apple pie'}), (:A {text: 'bread'})",
            "CREATE (:B {text: 'apple tart'}), (:B {text: 'soup'})",
            "CREATE (:Aa:B {text: 'apple cake'})",
            "CREATE FULLTEXT INDEX a_text FOR (d:A) ON EACH [d.text]",
            "CREATE FULLTEXT INDEX b_text FOR (d:B) ON EACH [d.text]",
        ],
    )
    .await?;
    let s = |v: &str| vec![Value::String(v.to_string())];
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let got = rows(
            &db,
            "MATCH (d:A|B) WHERE similar_to(d.text, 'apple') > 0.0 RETURN d.text AS t ORDER BY t",
        )
        .await?;
        assert_eq!(
            got,
            [s("apple cake"), s("apple pie"), s("apple tart")],
            "flushed {flushed}"
        );
    }
    Ok(())
}

/// Scoring is of the row at hand, not of the best thousand rows.
#[tokio::test]
async fn similar_to_scores_every_matching_row() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("text", DataType::String)
        .apply()
        .await?;
    write(
        &db,
        &[
            "UNWIND range(1, 1500) AS i CREATE (:Doc {text: 'apple number ' + toString(i)})",
            "CREATE FULLTEXT INDEX doc_text FOR (d:Doc) ON EACH [d.text]",
        ],
    )
    .await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let got = rows(
            &db,
            "MATCH (d:Doc) WHERE similar_to(d.text, 'apple') > 0.0 RETURN count(*) AS c",
        )
        .await?;
        assert_eq!(got, [[Value::Int(1500)]], "flushed {flushed}");
    }
    Ok(())
}

/// A rule body scores as Cypher does.
#[tokio::test]
async fn a_rule_scores_text_against_each_rows_query() -> Result<()> {
    let db = docs().await?;
    write(&db, &["CREATE (:Term {t: 'apple'}), (:Term {t: 'banana'})"]).await?;
    db.flush().await?;
    // Both orders: either side may repeat within a batch of rows.
    for pattern in ["(q:Term), (d:Doc)", "(d:Doc), (q:Term)"] {
        let result = db
            .session()
            .locy(&format!(
                "CREATE RULE hit AS MATCH {pattern} WHERE similar_to(d.text, q.t) > 0.0 \
                 YIELD KEY q, KEY d\nQUERY hit RETURN q.t AS t, d.name AS n"
            ))
            .await?;
        let mut got: Vec<(String, String)> = result
            .rows()
            .map_or(&[][..], |r| &r[..])
            .iter()
            .map(|r| (r["t"].to_string(), r["n"].to_string()))
            .collect();
        got.sort();
        assert_eq!(
            got,
            [
                ("apple".to_string(), "d1".to_string()),
                ("banana".to_string(), "d2".to_string())
            ],
            "{pattern}"
        );
    }
    Ok(())
}

/// The search procedures and `~=` run once per row, with that row's arguments.
#[tokio::test]
async fn search_procedures_read_their_arguments_per_row() -> Result<()> {
    let db = docs().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        assert_same(
            &db,
            "UNWIND ['apple', 'banana'] AS q CALL uni.fts.query('Doc', 'text', q, 5) \
             YIELD node, score RETURN node.name AS n, score ORDER BY q, n",
            "CALL uni.fts.query('Doc', 'text', $Q, 5) \
             YIELD node, score RETURN node.name AS n, score ORDER BY n",
            &["'apple'", "'banana'"],
        )
        .await?;
        assert_same(
            &db,
            "UNWIND [{i: 0, v: [1.0, 0.0]}, {i: 1, v: [0.0, 1.0]}] AS q \
             CALL uni.vector.query('Doc', 'emb', q.v, 1) \
             YIELD node, distance RETURN node.name AS n, distance ORDER BY q.i",
            "CALL uni.vector.query('Doc', 'emb', $Q, 1) \
             YIELD node, distance RETURN node.name AS n, distance",
            &["[1.0, 0.0]", "[0.0, 1.0]"],
        )
        .await?;
        // The number of results is an argument as well.
        assert_same(
            &db,
            "UNWIND [1, 2] AS k CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], k) \
             YIELD node RETURN k, count(node) AS c ORDER BY k",
            "CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], $Q) \
             YIELD node RETURN $Q AS k, count(node) AS c",
            &["1", "2"],
        )
        .await?;
        assert_same(
            &db,
            "UNWIND [{i: 0, t: 'apple', v: [1.0, 0.0]}, {i: 1, t: 'banana', v: [0.0, 1.0]}] AS q \
             CALL uni.search('Doc', {vector: 'emb', fts: 'text'}, q.t, q.v, 1) \
             YIELD node RETURN node.name AS n ORDER BY q.i",
            "WITH $Q AS q CALL uni.search('Doc', {vector: 'emb', fts: 'text'}, q.t, q.v, 1) \
             YIELD node RETURN node.name AS n",
            &[
                "{t: 'apple', v: [1.0, 0.0]}",
                "{t: 'banana', v: [0.0, 1.0]}",
            ],
        )
        .await?;
        assert_same(
            &db,
            "UNWIND [{i: 0, v: [1.0, 0.0]}, {i: 1, v: [0.0, 1.0]}] AS q \
             MATCH (d:Doc) WHERE vector_similarity(d.emb, q.v) > 0.5 RETURN d.name AS n ORDER BY q.i",
            "MATCH (d:Doc) WHERE vector_similarity(d.emb, $Q) > 0.5 RETURN d.name AS n",
            &["[1.0, 0.0]", "[0.0, 1.0]"],
        )
        .await?;
    }
    Ok(())
}

/// `~=` with a query vector from the row finds that row's neighbors, or is
/// refused; it never answers one row with another's.
#[tokio::test]
async fn the_nearest_operator_reads_its_query_per_row() -> Result<()> {
    let db = docs().await?;
    db.flush().await?;
    let got = rows(
        &db,
        "UNWIND [{i: 0, v: [1.0, 0.0]}, {i: 1, v: [0.0, 1.0]}] AS q \
         MATCH (d:Doc) WHERE d.emb ~= q.v RETURN q.i AS i, d.name AS n, d._score AS s \
         ORDER BY i, s DESC, n",
    )
    .await;
    match got {
        Err(e) => eprintln!("refused: {e:#}"),
        Ok(got) => {
            let firsts: Vec<_> = [0, 1]
                .iter()
                .filter_map(|i| got.iter().find(|r| r[0] == Value::Int(*i)))
                .map(|r| r[1].to_string())
                .collect();
            assert_eq!(firsts, ["d1", "d2"], "{got:?}");
        }
    }
    Ok(())
}

/// Each source is looked up under its own variable, not under the first one's.
#[tokio::test]
async fn each_source_belongs_to_its_own_node() -> Result<()> {
    let db = docs().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        // d1 is about apples and d2 is not: the mean is half of d1's score.
        let got = rows(
            &db,
            "MATCH (a:Doc {name: 'd1'}), (b:Doc {name: 'd2'}) \
             RETURN similar_to(a.text, 'apple') AS one, \
                    similar_to([a.text, b.text], 'apple') AS both, \
                    similar_to([b.text, a.text], 'apple') AS swapped",
        )
        .await?;
        let score = |i: usize| got[0][i].as_f64().unwrap();
        assert!(score(0) > 0.0, "control: {got:?}");
        for i in [1, 2] {
            assert!(
                (score(i) - score(0) / 2.0).abs() < 1e-6,
                "flushed {flushed}: {got:?}"
            );
        }
    }
    Ok(())
}

/// A vector is compared by the metric of its own label's index, and by cosine
/// where the label has none.
#[tokio::test]
async fn similar_to_uses_each_rows_metric() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let index = |metric| {
        IndexType::Vector(VectorIndexCfg {
            algorithm: VectorAlgo::Flat,
            metric,
            embedding: None,
        })
    };
    db.schema()
        .label("A")
        .vector("emb", 2)
        .index("emb", index(VectorMetric::L2))
        .label("B")
        .vector("emb", 2)
        .index("emb", index(VectorMetric::Dot))
        .label("C")
        .vector("emb", 2)
        .apply()
        .await?;
    write(
        &db,
        &["CREATE (:A {emb: [3.0, 0.0]}), (:B {emb: [3.0, 0.0]}), (:C {emb: [3.0, 0.0]})"],
    )
    .await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let mut want = Vec::new();
        for label in ["A", "B"] {
            want.extend(
                rows(
                    &db,
                    &format!("MATCH (d:{label}) RETURN similar_to(d.emb, [1.0, 0.0]) AS s"),
                )
                .await?,
            );
        }
        assert_ne!(want[0], want[1], "control: L2 and dot differ");
        // The same direction: cosine is 1.
        want.push(vec![Value::Float(1.0)]);
        let got = rows(
            &db,
            "MATCH (d:A|B|C) RETURN similar_to(d.emb, [1.0, 0.0]) AS s ORDER BY labels(d)[0]",
        )
        .await?;
        assert_eq!(got, want, "flushed {flushed}, A, B, C together");
        let alone = rows(&db, "MATCH (d:C) RETURN similar_to(d.emb, [1.0, 0.0]) AS s").await?;
        assert_eq!(alone, want[2..], "flushed {flushed}, C alone");
    }
    Ok(())
}

/// Text that is not an indexed property of the node cannot be scored by an
/// index of the node's.
#[tokio::test]
async fn text_that_no_index_covers_is_refused() -> Result<()> {
    let db = docs().await?;
    db.flush().await?;
    let mut wrong = Vec::new();
    for source in [
        "toUpper(d.text)",
        "d.name",
        "'apple'",
        "m.text",
        "[d.text, toUpper(d.text)]",
    ] {
        let q = format!(
            "MATCH (d:Doc) WITH d, {{text: 'apple'}} AS m \
             RETURN similar_to({source}, 'apple') AS s"
        );
        if let Ok(got) = rows(&db, &q).await {
            wrong.push(format!("{source}: {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "scored\n{}", wrong.join("\n"));
    Ok(())
}
