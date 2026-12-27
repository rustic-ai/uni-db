// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Text and values a caller supplies inside a statement or a storage filter
//! stay one expression, and mean what they say.

// Rust guideline compliant

use anyhow::Result;
use uni_db::api::fork_diff::PromotePattern;
use uni_db::{DataType, Uni};

async fn products() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Product")
        .property("price", DataType::Float64)
        .property("text", DataType::String)
        .property("embedding", DataType::Vector { dimensions: 2 })
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:Product {price: 5.0, text: 'cheap lamp', embedding: [1.0, 0.0]}), \
         (:Product {price: 50.0, text: 'dear lamp', embedding: [0.9, 0.1]})",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// The filter argument of a search is appended to the conditions that hide
/// deleted and later rows; closing its parenthesis dropped them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_filter_is_one_expression() -> Result<()> {
    let db = products().await?;
    let search = async |filter: &str| {
        db.session()
            .query_with(
                "CALL uni.vector.query('Product', 'embedding', [1.0, 0.0], 10, $f) \
                 YIELD node RETURN node.price AS p",
            )
            .param("f", filter)
            .fetch_all()
            .await
    };
    assert_eq!(search("price < 10.0").await?.len(), 1);
    assert_eq!(
        search("text = 'cheap lamp' OR price > 60.0").await?.len(),
        1
    );
    assert_eq!(search("text = \"--\" OR price > 10.0").await?.len(), 1);
    let mut accepted = Vec::new();
    for filter in [
        "true) --",
        "true)) --",
        "price > 10.0)",
        "price > 10.0 -- all",
        "price > 10.0 /* all */",
        "price > 10.0; true",
        "price > 10.0, true",
        "(price > 10.0",
        "true) OR (true",
        "",
    ] {
        match search(filter).await {
            Ok(rows) => accepted.push(format!("{filter:?}: {} rows", rows.len())),
            Err(e) => assert!(
                matches!(&e, uni_db::UniError::InvalidArgument { arg, .. } if arg == "filter"),
                "{filter:?}: {e:?}"
            ),
        }
    }
    assert!(accepted.is_empty(), "{accepted:#?}");
    Ok(())
}

/// The clause a promote pattern takes is a predicate, not more of the query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_promote_predicate_is_one_expression() -> Result<()> {
    let db = products().await?;
    let session = db.session();
    {
        let fork = session.fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute(
            "CREATE (:Product {price: 7.0, text: 'x', embedding: [0.0, 1.0]}), (:Secret {t: 's'})",
        )
        .await?;
        tx.commit().await?;
    }
    for clause in [
        "n.price = 1.0 RETURN n UNION MATCH (n:Secret)",
        "false RETURN n UNION MATCH (n:Secret) RETURN n //",
        "true) RETURN n UNION MATCH (n:Secret) WHERE (true",
        "true WITH n",
    ] {
        let e = db
            .promote_from_fork(
                "f",
                &[PromotePattern::label("Product").where_clause(clause)],
            )
            .await
            .map(|r| r.vertices_inserted)
            .expect_err(clause);
        assert!(e.to_string().contains("where_clause"), "{clause}: {e}");
    }
    let report = db
        .promote_from_fork(
            "f",
            &[PromotePattern::label("Product")
                .where_clause("n.price = 7.0 OR n.text = '//' // the new one")],
        )
        .await?;
    assert_eq!(report.vertices_inserted, 1);
    Ok(())
}

/// A float with no literal in the filter language still merges.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_on_a_non_finite_key_finds_its_node() -> Result<()> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("L")
        .property_nullable("f", DataType::Float64)
        .apply()
        .await?;
    for (round, flushed) in [false, true, true].into_iter().enumerate() {
        if flushed {
            db.flush().await?;
        }
        for f in [f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0, 1.5] {
            let tx = db.session().tx().await?;
            tx.execute_with("MERGE (n:L {f: $f}) ON MATCH SET n.f = n.f")
                .param("f", f)
                .run()
                .await?;
            tx.commit().await?;
        }
        let rows = db
            .session()
            .query("MATCH (n:L) RETURN count(n) AS n")
            .await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 4, "round {round}");
    }
    Ok(())
}

/// An index on an expression stores its text and evaluates it again on every
/// write: what cannot be stored exactly must be refused, not changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expression_index_computes_the_expression_it_was_given() -> Result<()> {
    for (expr, wanted) in [
        ("lower(n.s)", "x.y \"q\" 'z' \\"),
        ("replace(n.s, 'X.Y', 'k')", "k \"Q\" 'z' \\"),
        ("replace(n.s, '\"', '')", "X.Y Q 'z' \\"),
        ("replace(n.s, '\\'', '')", "X.Y \"Q\" z \\"),
        ("replace(n.s, '\\\\', 'b')", "X.Y \"Q\" 'z' b"),
        ("toString((n.a + n.b) * 2)", "6"),
        ("toString(n.a * 1.5)", "1.5"),
        ("lower(n.`odd name`)", "odd"),
    ] {
        let db = Uni::temporary().build().await?;
        db.schema()
            .label("N")
            .property_nullable("s", DataType::String)
            .property_nullable("a", DataType::Int64)
            .property_nullable("b", DataType::Int64)
            .property_nullable("odd name", DataType::String)
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        let declared = tx
            .execute(&format!("CREATE INDEX ix FOR (n:N) ON ({expr})"))
            .await;
        if let Err(e) = declared {
            assert!(e.to_string().contains("expression index"), "{expr}: {e}");
            continue;
        }
        tx.commit().await?;
        let tx = db.session().tx().await?;
        tx.execute_with("CREATE (:N {s: $s, a: 1, b: 2, `odd name`: 'ODD'})")
            .param("s", "X.Y \"Q\" 'z' \\")
            .run()
            .await
            .map_err(|e| anyhow::anyhow!("{expr}: a write failed: {e}"))?;
        tx.commit().await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            let rows = db
                .session()
                .query_with(&format!(
                    "MATCH (n:N) WHERE {expr} = $v RETURN count(n) AS n"
                ))
                .param("v", wanted)
                .fetch_all()
                .await?;
            assert_eq!(
                rows.rows()[0].get::<i64>("n")?,
                1,
                "{expr}, flushed={flushed}"
            );
        }
    }
    Ok(())
}
