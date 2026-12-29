// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a declaration, a search or a function cannot do is refused when it is
//! asked for, and a full-text index over several properties is built.
//!
//! The storage engine builds a full-text index on one column, so one declared
//! over two was recorded and never built. Beside it, a search yielded null for
//! a score it does not compute, `n._uid` was null in every row, and an index
//! was recorded on a property that nobody declared.

// Rust guideline compliant

use std::collections::BTreeSet;

use anyhow::{Context, Result};
use uni_common::core::schema::{
    DistanceMetric, FullTextIndexConfig, IndexDefinition, IndexMetadata, IndexStatus,
    JsonFtsIndexConfig, ScalarIndexConfig, ScalarIndexType, TokenizerConfig, VectorIndexConfig,
    VectorIndexType,
};
use uni_db::{DataType, IndexType, ScalarType, Session, Uni, UniConfig, UniError, Value};

fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config
}

/// Declares `Doc`: two texts, a vector, multi-vectors, a JSON document, a list.
async fn declare_doc(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property_nullable("title", DataType::String)
        .property_nullable("body", DataType::String)
        .property_nullable("emb", DataType::Vector { dimensions: 2 })
        .property_nullable(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .property_nullable("doc", DataType::CypherValue)
        .property_nullable("tags", DataType::List(Box::new(DataType::String)))
        .apply()
        .await?;
    Ok(())
}

async fn store() -> Result<Uni> {
    let db = Uni::in_memory().config(config()).build().await?;
    declare_doc(&db).await?;
    Ok(db)
}

async fn write(session: &Session, cypher: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(cypher)
        .await
        .with_context(|| cypher.to_string())?;
    tx.commit().await?;
    Ok(())
}

/// Row 1 has `apple` in its title, row 2 in its body.
async fn add_rows(db: &Uni) -> Result<()> {
    write(
        &db.session(),
        "CREATE (:Doc {k: 1, title: 'apple pie', body: 'plain', emb: [1.0, 0.0], \
                       tokens: [[1.0, 0.0]]}), \
                (:Doc {k: 2, title: 'pear', body: 'apple juice', emb: [0.0, 1.0], \
                       tokens: [[0.0, 1.0]]})",
    )
    .await
}

/// Column `k` of the answer, in order.
async fn keys(session: &Session, cypher: &str) -> Result<Vec<i64>> {
    let found = session
        .query(cypher)
        .await
        .with_context(|| cypher.to_string())?;
    let mut keys: Vec<i64> = found
        .rows()
        .iter()
        .map(|row| row.get("k"))
        .collect::<Result<_, _>>()?;
    keys.sort_unstable();
    Ok(keys)
}

/// The rows whose `property` has the word `apple`.
async fn apples(session: &Session, property: &str) -> Result<Vec<i64>> {
    keys(
        session,
        &format!(
            "CALL uni.fts.query('Doc', '{property}', 'apple', 10) YIELD node RETURN node.k AS k"
        ),
    )
    .await
}

/// The error of `cypher`, which must fail.
async fn refusal(db: &Uni, cypher: &str) -> String {
    match db.session().run(cypher).await {
        Ok(found) => panic!("{cypher} is not refused: {found:?}"),
        Err(error) => error.to_string(),
    }
}

fn status(db: &Uni, index: &str) -> Option<IndexStatus> {
    db.indexes()
        .list(None)
        .into_iter()
        .find(|known| known.name() == index)
        .map(|known| known.metadata().status.clone())
}

fn index_names(db: &Uni) -> BTreeSet<String> {
    let indexes = db.indexes().list(None);
    indexes.iter().map(|i| i.name().to_string()).collect()
}

/// The storage engine's full-text indexes of `Doc` that cover rows and whose
/// name starts with `words`.
async fn built(db: &Uni) -> Result<BTreeSet<String>> {
    Ok(db
        .storage()
        .head_backend()
        .list_indexes("vertices_Doc")
        .await?
        .into_iter()
        .filter(|index| index.name.starts_with("words") && index.covers_rows)
        .map(|index| index.name)
        .collect())
}

fn both_built() -> BTreeSet<String> {
    BTreeSet::from(["words__body".to_string(), "words__title".to_string()])
}

const WORDS: &str = "CREATE FULLTEXT INDEX words FOR (d:Doc) ON EACH [d.title, d.body]";

/// Declared over stored rows or before the first, the index over two properties
/// is built, serves a search of either, and takes in later rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_text_index_over_two_properties_is_built() -> Result<()> {
    for rows_first in [true, false] {
        let db = store().await?;
        if rows_first {
            add_rows(&db).await?;
            db.flush().await?;
        }
        db.session().run(WORDS).await?;
        if !rows_first {
            add_rows(&db).await?;
            assert_eq!(apples(&db.session(), "title").await?, [1], "unflushed");
            assert_eq!(apples(&db.session(), "body").await?, [2], "unflushed");
            db.flush().await?;
        }
        let what = format!("rows first: {rows_first}");
        assert_eq!(status(&db, "words"), Some(IndexStatus::Online), "{what}");
        assert_eq!(built(&db).await?, both_built(), "{what}");
        assert_eq!(apples(&db.session(), "title").await?, [1], "{what}");
        assert_eq!(apples(&db.session(), "body").await?, [2], "{what}");

        // Rows no index covers yet, then flushed, then rebuilt.
        write(
            &db.session(),
            "CREATE (:Doc {k: 3, title: 'apple', body: 'apple'})",
        )
        .await?;
        for step in ["unflushed", "flushed", "rebuilt"] {
            match step {
                "flushed" => db.flush().await?,
                "rebuilt" => {
                    db.indexes().rebuild("Doc", false).await?;
                }
                _ => {}
            }
            let what = format!("{what}, {step}");
            assert_eq!(apples(&db.session(), "title").await?, [1, 3], "{what}");
            assert_eq!(apples(&db.session(), "body").await?, [2, 3], "{what}");
            assert_eq!(status(&db, "words"), Some(IndexStatus::Online), "{what}");
        }

        db.session().run("DROP INDEX words").await?;
        assert_eq!(built(&db).await?, BTreeSet::new(), "{what}: dropped");
    }
    Ok(())
}

/// A fork searches both properties, over inherited rows and its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_searches_both_properties_of_the_index() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    db.flush().await?;
    db.session().run(WORDS).await?;
    let fork = db.session().fork("f").await?;
    write(&fork, "CREATE (:Doc {k: 3, title: 'apple', body: 'apple'})").await?;
    for flushed in [false, true] {
        if flushed {
            fork.flush().await?;
        }
        assert_eq!(apples(&fork, "title").await?, [1, 3], "flushed: {flushed}");
        assert_eq!(apples(&fork, "body").await?, [2, 3], "flushed: {flushed}");
    }
    assert_eq!(apples(&db.session(), "title").await?, [1]);
    assert_eq!(apples(&db.session(), "body").await?, [2]);
    Ok(())
}

/// Records `index` in the catalog past the checks a declaration makes, as an
/// earlier release did.
async fn record(db: &Uni, index: IndexDefinition) -> Result<()> {
    db.schema_manager().add_index(index)?;
    db.schema_manager().save().await?;
    Ok(())
}

/// A store that holds the index as `STALE`, never built, has it built by the
/// next flush of the label or by a rebuild.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_never_built_is_built_later() -> Result<()> {
    for by_rebuild in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().context("utf8")?;
        let db = Uni::open(path).config(config()).build().await?;
        declare_doc(&db).await?;
        add_rows(&db).await?;
        db.flush().await?;
        record(
            &db,
            IndexDefinition::FullText(FullTextIndexConfig {
                name: "words".into(),
                label: "Doc".into(),
                properties: vec!["title".into(), "body".into()],
                tokenizer: TokenizerConfig::Standard,
                with_positions: false,
                metadata: IndexMetadata {
                    status: IndexStatus::Stale,
                    ..Default::default()
                },
            }),
        )
        .await?;
        assert_eq!(built(&db).await?, BTreeSet::new(), "premise: not built");
        db.shutdown().await?;

        let db = Uni::open(path).config(config()).build().await?;
        if by_rebuild {
            db.indexes().rebuild("Doc", false).await?;
        } else {
            write(&db.session(), "CREATE (:Doc {k: 4, title: 'fig'})").await?;
            db.flush().await?;
        }
        let what = format!("by rebuild: {by_rebuild}");
        assert_eq!(status(&db, "words"), Some(IndexStatus::Online), "{what}");
        assert_eq!(built(&db).await?, both_built(), "{what}");
        db.shutdown().await?;

        let db = Uni::open(path).config(config()).build().await?;
        assert_eq!(status(&db, "words"), Some(IndexStatus::Online), "{what}");
        assert_eq!(apples(&db.session(), "title").await?, [1], "{what}");
        assert_eq!(apples(&db.session(), "body").await?, [2], "{what}");
        db.shutdown().await?;
    }
    Ok(())
}

/// A name a search does not provide is refused with the names it does, and what
/// it provides, or a name for the node, is yielded.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_yields_only_what_it_provides() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    db.flush().await?;
    db.session().run(WORDS).await?;
    let text = "CALL uni.fts.query('Doc', 'title', 'apple', 5)";
    let vector = "CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], 1)";
    for (call, name) in [
        (text, "distance"),
        (text, "vector_score"),
        (vector, "fts_score"),
        (vector, "sparse_score"),
    ] {
        let error = refusal(&db, &format!("{call} YIELD node, {name} RETURN {name}")).await;
        assert!(
            error.contains(name) && error.contains("its outputs are: node, vid"),
            "{name}: {error}"
        );
    }
    for call in [
        format!("{text} YIELD node, vid, score RETURN node.k AS k, score, vid"),
        format!("{vector} YIELD node AS n, distance RETURN n.k AS k, distance"),
        format!("{vector} YIELD found, score RETURN found.k AS k, score"),
    ] {
        assert_eq!(keys(&db.session(), &call).await?, [1], "{call}");
    }
    Ok(())
}

/// `n._uid` is refused wherever it is read; a map's key of the name is data.
#[tokio::test(flavor = "multi_thread")]
async fn the_content_uid_cannot_be_read() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    write(
        &db.session(),
        "MATCH (a:Doc {k: 1}), (b:Doc {k: 2}) CREATE (a)-[:NEXT]->(b)",
    )
    .await?;
    for cypher in [
        "MATCH (n:Doc) RETURN n._uid AS u",
        "MATCH (n) RETURN n._uid AS u",
        "MATCH (n:Doc) RETURN n['_uid'] AS u",
        "MATCH (n:Doc) RETURN n {._uid} AS u",
        "MATCH (n:Doc) WHERE n._uid = 'x' RETURN n",
        "MATCH (n:Doc {_uid: 'x'}) RETURN n",
        "MATCH (n:Doc) WITH n AS m ORDER BY m._uid RETURN m",
        "MATCH (n:Doc) WITH collect(n) AS ns RETURN [m IN ns | m._uid] AS u",
        "MATCH (n:Doc) WHERE EXISTS { MATCH (n)-->(m) WHERE m._uid = 'x' } RETURN n",
        "MATCH (n:Doc) RETURN [(n)-->(m) | m._uid] AS u",
        "MATCH (n:Doc) UNWIND [n._uid] AS u RETURN u",
        "MATCH ()-[r:NEXT]->() RETURN r._uid AS u",
    ] {
        let error = refusal(&db, cypher).await;
        assert!(
            error.contains("_uid cannot be read") && error.contains("id("),
            "{cypher}: {error}"
        );
    }
    let found = db
        .session()
        .query("WITH {_uid: 7} AS m RETURN m._uid AS k")
        .await?;
    assert_eq!(found.rows()[0].get::<i64>("k")?, 7);
    Ok(())
}

/// `similar_to` compares two vectors written in the query.
#[tokio::test(flavor = "multi_thread")]
async fn similar_to_takes_two_literal_vectors() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    for (cypher, wanted) in [
        ("RETURN similar_to([1.0, 0.0], [1.0, 0.0]) AS s", 1.0),
        ("RETURN similar_to([1, 0], [0, 1]) AS s", 0.0),
        ("RETURN similar_to([1.0, 0.0], [-1.0, 0.0]) AS s", -1.0),
        (
            "MATCH (d:Doc {k: 1}) RETURN similar_to(d.emb, [1.0, 0.0]) AS s",
            1.0,
        ),
    ] {
        let found = db.session().query(cypher).await.context(cypher)?;
        let score: f64 = found.rows()[0].get("s")?;
        // The two places a cosine may be scaled to.
        let scaled = f64::midpoint(1.0, wanted);
        assert!(
            (score - wanted).abs() < 1e-5 || (score - scaled).abs() < 1e-5,
            "{cypher}: {score}"
        );
    }
    Ok(())
}

/// The functions of time say that they take the name of a property as a
/// literal, instead of that they are not known.
#[tokio::test(flavor = "multi_thread")]
async fn valid_at_names_its_properties_with_literals() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    db.schema()
        .label("Job")
        .property("k", DataType::Int64)
        .property("since", DataType::DateTime)
        .property_nullable("until", DataType::DateTime)
        .apply()
        .await?;
    write(
        &db.session(),
        "CREATE (:Job {k: 1, since: datetime('2020-01-01T00:00:00Z')})",
    )
    .await?;
    let now = "datetime('2021-01-01T00:00:00Z')";
    for call in [
        format!("uni.temporal.validAt(j, $p, 'until', {now})"),
        format!("uni.temporal.validAt(j, 'since', toLower('UNTIL'), {now})"),
        format!("uni.temporal.validAt(j, 1, 'until', {now})"),
        "uni.temporal.isOngoing(j, $p)".to_string(),
    ] {
        let error = db
            .session()
            .query_with(&format!("MATCH (j:Job) RETURN {call} AS x"))
            .param("p", Value::from("since"))
            .fetch_all()
            .await
            .expect_err(&call)
            .to_string();
        assert!(
            error.contains("must be a literal string") && !error.contains("Unknown function"),
            "{call}: {error}"
        );
    }
    let valid = format!(
        "MATCH (j:Job) WHERE uni.temporal.validAt(j, 'since', 'until', {now}) RETURN j.k AS k"
    );
    assert_eq!(keys(&db.session(), &valid).await?, [1]);
    Ok(())
}

/// A MaxSim rerank over anything but a declared multi-vector property is
/// refused by every search.
#[tokio::test(flavor = "multi_thread")]
async fn maxsim_reranks_by_a_multi_vector_property() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    db.flush().await?;
    db.session().run(WORDS).await?;
    let options = |property: &str| {
        format!(
            "{{reranker: 'maxsim', reranker_property: '{property}', maxsim_query: [[1.0, 0.0]]}}"
        )
    };
    let searches = |property: &str| {
        let options = options(property);
        [
            format!(
                "CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], 1, null, null, {options}) \
                 YIELD node RETURN node.k AS k"
            ),
            format!(
                "CALL uni.fts.query('Doc', 'title', 'apple', 1, null, null, {options}) \
                 YIELD node RETURN node.k AS k"
            ),
            format!(
                "CALL uni.search('Doc', {{vector: 'emb', fts: 'title'}}, 'apple', [1.0, 0.0], 1, \
                 null, {options}) YIELD node RETURN node.k AS k"
            ),
        ]
    };
    for (property, what) in [("emb", "VECTOR"), ("title", "STRING"), ("gone", "declared")] {
        for search in searches(property) {
            let error = refusal(&db, &search).await;
            assert!(
                error.contains("reranker_property")
                    && error.contains(&format!("Doc.{property}"))
                    && error.contains(what),
                "{search}: {error}"
            );
        }
    }
    for search in searches("tokens") {
        assert_eq!(keys(&db.session(), &search).await?, [1], "{search}");
    }
    Ok(())
}

fn vector_index(name: &str) -> IndexDefinition {
    IndexDefinition::Vector(VectorIndexConfig {
        name: name.into(),
        label: "Doc".into(),
        property: "emb".into(),
        index_type: VectorIndexType::Flat,
        metric: DistanceMetric::Cosine,
        embedding_config: None,
        metadata: IndexMetadata::default(),
        default_refine_factor: None,
    })
}

fn scalar_index(name: &str, property: &str, index_type: ScalarIndexType) -> IndexDefinition {
    IndexDefinition::Scalar(ScalarIndexConfig {
        name: name.into(),
        label: "Doc".into(),
        properties: vec![property.into()],
        index_type,
        where_clause: None,
        metadata: IndexMetadata::default(),
        key: None,
    })
}

fn json_index(name: &str, column: &str) -> IndexDefinition {
    IndexDefinition::JsonFullText(JsonFtsIndexConfig {
        name: name.into(),
        label: "Doc".into(),
        column: column.into(),
        paths: Vec::new(),
        with_positions: false,
        metadata: IndexMetadata::default(),
    })
}

/// A second vector index on a property is refused on every route, and the first
/// may be declared again.
#[tokio::test(flavor = "multi_thread")]
async fn a_property_has_one_vector_index() -> Result<()> {
    let db = store().await?;
    let first = "CREATE VECTOR INDEX one FOR (d:Doc) ON (d.emb) OPTIONS {type: 'flat'}";
    db.session().run(first).await?;
    for second in [
        "CREATE VECTOR INDEX two FOR (d:Doc) ON (d.emb) OPTIONS {type: 'flat'}",
        "CALL uni.schema.createIndex('Doc', 'emb', {type: 'VECTOR', name: 'two'})",
    ] {
        let error = refusal(&db, second).await;
        assert!(
            error.contains("already has the vector index 'one'"),
            "{second}: {error}"
        );
    }
    assert_eq!(index_names(&db), BTreeSet::from(["one".to_string()]));
    db.session()
        .run(
            "CREATE VECTOR INDEX one IF NOT EXISTS FOR (d:Doc) ON (d.emb) \
              OPTIONS {type: 'flat'}",
        )
        .await?;
    db.session().run("DROP INDEX one").await?;
    db.session()
        .run("CREATE VECTOR INDEX two FOR (d:Doc) ON (d.emb) OPTIONS {type: 'flat'}")
        .await?;
    assert_eq!(index_names(&db), BTreeSet::from(["two".to_string()]));
    Ok(())
}

/// An index on a property that is not declared, or that it cannot index, is
/// refused on every route, and nothing is recorded.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_needs_a_property_it_can_index() -> Result<()> {
    let db = store().await?;
    for (declaration, reason) in [
        ("CREATE INDEX i FOR (d:Doc) ON (d.gone)", "'gone'"),
        ("CREATE JSON FULLTEXT INDEX i FOR (d:Doc) ON gone", "'gone'"),
        ("CREATE JSON FULLTEXT INDEX i FOR (d:Doc) ON k", "Doc.k"),
        (
            "CALL uni.schema.createIndex('Doc', 'gone', {type: 'BTREE', name: 'i'})",
            "'gone'",
        ),
        (
            "CALL uni.schema.createIndex('Doc', 'gone', {type: 'LABEL_LIST', name: 'i'})",
            "'gone'",
        ),
        (
            "CALL uni.schema.createIndex('Doc', 'title', {type: 'LABEL_LIST', name: 'i'})",
            "Doc.title",
        ),
        (
            "CREATE FULLTEXT INDEX i FOR (d:Doc) ON EACH [d.title, d.k]",
            "Doc.k",
        ),
    ] {
        let error = refusal(&db, declaration).await;
        assert!(error.contains(reason), "{declaration}: {error}");
    }
    let error = db
        .schema()
        .label("Doc")
        .index("gone", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await
        .expect_err("a builder index on an undeclared property");
    assert!(error.to_string().contains("'gone'"), "{error}");
    let error = db
        .schema()
        .label("Doc")
        .index("k", IndexType::FullText)
        .apply()
        .await
        .expect_err("a full-text index on a number");
    assert!(error.to_string().contains("Doc.k"), "{error}");
    assert_eq!(index_names(&db), BTreeSet::new());

    // Declared together, in either order.
    db.schema()
        .label("Note")
        .index("text", IndexType::Scalar(ScalarType::BTree))
        .property("text", DataType::String)
        .apply()
        .await?;
    db.session()
        .run("CREATE JSON FULLTEXT INDEX by_doc FOR (d:Doc) ON doc")
        .await?;
    db.session()
        .run("CALL uni.schema.createIndex('Doc', 'tags', {type: 'LABEL_LIST', name: 'by_tag'})")
        .await?;
    Ok(())
}

/// A schema file is held to the same rules, and one refused changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_file_with_a_refused_index_changes_nothing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("schema.json");
    for (indexes, reason) in [
        (
            vec![vector_index("one"), vector_index("two")],
            "already has the vector index",
        ),
        (
            vec![scalar_index("i", "gone", ScalarIndexType::BTree)],
            "'gone'",
        ),
        (vec![json_index("i", "gone")], "'gone'"),
        (
            vec![scalar_index("i", "title", ScalarIndexType::LabelList)],
            "Doc.title",
        ),
    ] {
        let source = store().await?;
        let mut schema = source.schema().current().as_ref().clone();
        schema.indexes.extend(indexes);
        std::fs::write(&file, serde_json::to_string(&schema)?)?;

        let db = Uni::in_memory().config(config()).build().await?;
        let error = db
            .load_schema(&file)
            .await
            .expect_err("the file is refused")
            .to_string();
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(!db.label_exists("Doc").await?, "{reason}: half applied");
    }
    Ok(())
}

/// A store that holds such indexes opens, answers, and takes its own schema
/// again without a change.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_with_such_indexes_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("store");
    let path = path.to_str().context("utf8")?;
    let file = dir.path().join("schema.json");
    let held = ["by_gone", "json_gone", "one", "two"].map(str::to_string);
    {
        let db = Uni::open(path).config(config()).build().await?;
        declare_doc(&db).await?;
        for index in [
            vector_index("one"),
            vector_index("two"),
            scalar_index("by_gone", "gone", ScalarIndexType::BTree),
            json_index("json_gone", "gone"),
        ] {
            record(&db, index).await?;
        }
        add_rows(&db).await?;
        db.shutdown().await?;
    }
    let db = Uni::open(path).config(config()).build().await?;
    assert_eq!(index_names(&db), BTreeSet::from(held.clone()));
    let nearest = "CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], 1) YIELD node \
                   RETURN node.k AS k";
    assert_eq!(keys(&db.session(), nearest).await?, [1]);

    let before = db.schema().current().schema_version;
    db.save_schema(&file).await?;
    db.load_schema(&file).await?;
    assert_eq!(db.schema().current().schema_version, before);
    assert_eq!(index_names(&db), BTreeSet::from(held));
    db.shutdown().await?;
    Ok(())
}

/// The drop procedures refuse what is not there, or no longer, as `dropIndex`
/// does.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_what_is_not_there_is_an_error() -> Result<()> {
    let db = store().await?;
    db.schema()
        .edge_type("NEXT", &["Doc"], &["Doc"])
        .apply()
        .await?;
    for (procedure, name) in [("dropLabel", "Doc"), ("dropEdgeType", "NEXT")] {
        let missing = refusal(&db, &format!("CALL uni.schema.{procedure}('Gone')")).await;
        assert!(missing.contains("Gone"), "{procedure}: {missing}");
        let drop = format!("CALL uni.schema.{procedure}('{name}')");
        db.session().run(&drop).await?;
        let again = refusal(&db, &drop).await;
        assert!(again.contains(name), "{procedure}: {again}");
    }
    let missing = refusal(&db, "CALL uni.schema.dropConstraint('Gone')").await;
    assert!(missing.contains("Gone"), "{missing}");
    db.session().run("DROP LABEL IF EXISTS Doc").await?;
    Ok(())
}

/// The storage engine's indexes of `Doc` that are not the engine's own, as
/// `(name, column)`.
async fn stored_on(db: &Uni) -> Result<BTreeSet<(String, String)>> {
    let stored = db
        .storage()
        .head_backend()
        .list_indexes("vertices_Doc")
        .await?;
    Ok(stored
        .into_iter()
        .map(|index| (index.name, index.columns.join(",")))
        .filter(|(_, column)| !["_vid", "_uid", "ext_id"].contains(&column.as_str()))
        .collect())
}

fn pairs(expected: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    let owned = |(name, column): &(&str, &str)| (name.to_string(), column.to_string());
    expected.iter().map(owned).collect()
}

fn text_index(name: &str, properties: &[&str]) -> IndexDefinition {
    IndexDefinition::FullText(FullTextIndexConfig {
        name: name.into(),
        label: "Doc".into(),
        properties: properties.iter().map(ToString::to_string).collect(),
        tokenizer: TokenizerConfig::Standard,
        with_positions: false,
        metadata: IndexMetadata::default(),
    })
}

/// The procedure drops what the statement does: every stored part. Both are
/// refused on a fork and for an index that is not there.
#[tokio::test(flavor = "multi_thread")]
async fn both_ways_to_drop_an_index_drop_what_is_stored() -> Result<()> {
    for drop in ["DROP INDEX words", "CALL uni.schema.dropIndex('words')"] {
        let db = store().await?;
        add_rows(&db).await?;
        db.flush().await?;
        db.session().run(WORDS).await?;
        assert_eq!(built(&db).await?, both_built(), "{drop}: premise");

        let fork = db.session().fork("f").await?;
        let error = fork.run(drop).await.expect_err("on a fork").to_string();
        assert!(error.contains("forked session"), "{drop}: {error}");
        assert_eq!(built(&db).await?, both_built(), "{drop}: refused");
        assert_eq!(status(&db, "words"), Some(IndexStatus::Online), "{drop}");

        db.session().run(drop).await?;
        assert_eq!(built(&db).await?, BTreeSet::new(), "{drop}");
        assert_eq!(status(&db, "words"), None, "{drop}");
        assert_eq!(apples(&db.session(), "title").await?, [1], "{drop}");

        let again = db.session().run(drop).await.expect_err("dropped already");
        assert!(
            matches!(&again, UniError::IndexNotFound { index } if index == "words"),
            "{drop}: {again:?}"
        );
    }
    Ok(())
}

/// What an index dropped by an earlier release left in storage serves no later
/// one: neither one of its name on another property, nor one of another name on
/// its property.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_index_does_not_take_what_a_dropped_one_left() -> Result<()> {
    for route in ["statement", "builder", "file"] {
        let db = store().await?;
        add_rows(&db).await?;
        db.flush().await?;
        db.session()
            .run("CREATE FULLTEXT INDEX fts_Doc_body FOR (d:Doc) ON EACH [d.title]")
            .await?;
        db.session()
            .run("CREATE INDEX of_body FOR (d:Doc) ON (d.body)")
            .await?;
        // As `uni.schema.dropIndex` did: the catalog entry alone.
        for name in ["fts_Doc_body", "of_body"] {
            db.schema_manager().remove_index(name)?;
        }
        db.schema_manager().save().await?;
        assert_eq!(
            stored_on(&db).await?,
            pairs(&[("fts_Doc_body", "title"), ("of_body", "body")]),
            "{route}: premise"
        );

        match route {
            "statement" => {
                db.session()
                    .run("CREATE FULLTEXT INDEX fts_Doc_body FOR (d:Doc) ON EACH [d.body]")
                    .await?;
            }
            "builder" => {
                db.schema()
                    .label("Doc")
                    .index("body", IndexType::FullText)
                    .apply()
                    .await?;
            }
            _ => {
                let dir = tempfile::tempdir()?;
                let file = dir.path().join("schema.json");
                let mut schema = db.schema().current().as_ref().clone();
                schema.indexes.push(text_index("fts_Doc_body", &["body"]));
                std::fs::write(&file, serde_json::to_string(&schema)?)?;
                db.load_schema(&file).await?;
            }
        }
        let names = index_names(&db);
        assert_eq!(names.len(), 1, "{route}: {names:?}");
        let name = names.first().context("one index")?;
        assert_eq!(stored_on(&db).await?, pairs(&[(name, "body")]), "{route}");
        assert_eq!(status(&db, name), Some(IndexStatus::Online), "{route}");
        assert_eq!(apples(&db.session(), "body").await?, [2], "{route}");
        assert_eq!(apples(&db.session(), "title").await?, [1], "{route}");
    }
    Ok(())
}

/// The indexes a schema file adds are built, over the rows that are there.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_file_has_its_indexes_built() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("schema.json");
    let db = store().await?;
    add_rows(&db).await?;
    db.flush().await?;
    let mut schema = db.schema().current().as_ref().clone();
    schema.indexes.push(text_index("words", &["title", "body"]));
    std::fs::write(&file, serde_json::to_string(&schema)?)?;
    db.load_schema(&file).await?;
    assert_eq!(built(&db).await?, both_built());
    assert_eq!(status(&db, "words"), Some(IndexStatus::Online));
    assert_eq!(apples(&db.session(), "body").await?, [2]);
    Ok(())
}

/// No two indexes are stored under one name, whichever is declared first:
/// `words__title` is a part of `words` and can be the name of an index, and
/// `a__b__c` can be read in two ways.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_an_index_is_stored_under_is_taken() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property_nullable("title", DataType::String)
        .property_nullable("body", DataType::String)
        .property_nullable("b__c", DataType::String)
        .property_nullable("c", DataType::String)
        .apply()
        .await?;
    for (one, other) in [
        (WORDS, "CREATE INDEX words__title FOR (d:Doc) ON (d.k)"),
        (
            "CREATE FULLTEXT INDEX a FOR (d:Doc) ON EACH [d.b__c, d.title]",
            "CREATE FULLTEXT INDEX a__b FOR (d:Doc) ON EACH [d.c, d.body]",
        ),
    ] {
        for (first, second) in [(one, other), (other, one)] {
            db.session().run(first).await?;
            let before = index_names(&db);
            let error = refusal(&db, second).await;
            let name = before.first().context("one index")?;
            assert!(error.contains(name.as_str()), "{second}: {error}");
            assert_eq!(index_names(&db), before, "{second}");
            db.session().run(&format!("DROP INDEX {name}")).await?;
        }
    }
    let error = refusal(&db, "CREATE INDEX _vid_idx FOR (d:Doc) ON (d.k)").await;
    assert!(error.contains("_vid_idx"), "{error}");
    Ok(())
}

/// A catalog of an earlier release may hold two indexes of one stored name. The
/// one that has the name keeps it, the other says why it is not built, and
/// both properties are searched.
#[tokio::test(flavor = "multi_thread")]
async fn an_earlier_store_with_one_name_for_two_indexes_answers() -> Result<()> {
    let db = store().await?;
    add_rows(&db).await?;
    let mut schema = db.schema_manager().schema().as_ref().clone();
    schema.indexes.push(text_index("words", &["title", "body"]));
    schema
        .indexes
        .push(scalar_index("words__title", "k", ScalarIndexType::BTree));
    db.schema_manager().replace_schema(schema);
    db.schema_manager().save().await?;
    db.flush().await?;

    let expected = pairs(&[("words__body", "body"), ("words__title", "k")]);
    for step in ["flushed", "rebuilt"] {
        if step == "rebuilt" {
            let error = db
                .indexes()
                .rebuild("Doc", false)
                .await
                .expect_err("one index has no name to be stored under")
                .to_string();
            assert!(
                error.contains("'words'") && error.contains("'words__title'"),
                "{error}"
            );
        }
        assert_eq!(stored_on(&db).await?, expected, "{step}");
        assert_eq!(status(&db, "words"), Some(IndexStatus::Stale), "{step}");
        let other = status(&db, "words__title");
        assert_eq!(other, Some(IndexStatus::Online), "{step}");
        assert_eq!(apples(&db.session(), "title").await?, [1], "{step}");
        assert_eq!(apples(&db.session(), "body").await?, [2], "{step}");
    }

    // Dropping the one leaves what the other has.
    db.session().run("DROP INDEX words").await?;
    assert_eq!(stored_on(&db).await?, pairs(&[("words__title", "k")]));
    db.session().run("DROP INDEX words__title").await?;
    db.session().run(WORDS).await?;
    assert_eq!(built(&db).await?, both_built());
    Ok(())
}

/// Properties that differ only in case, and long names, have an index each.
#[tokio::test(flavor = "multi_thread")]
async fn parts_of_an_index_differ_in_case_and_at_the_end() -> Result<()> {
    let long = "p".repeat(200);
    let longer = format!("{long}q");
    let index = "i".repeat(200);
    let db = Uni::in_memory().config(config()).build().await?;
    let properties = ["title", "Title", long.as_str(), longer.as_str()];
    let mut label = db.schema().label("Doc").property("k", DataType::Int64);
    for property in properties {
        label = label.property_nullable(property, DataType::String);
    }
    label.apply().await?;
    for (k, property) in properties.iter().enumerate() {
        write(
            &db.session(),
            &format!("CREATE (:Doc {{k: {k}, {property}: 'apple'}})"),
        )
        .await?;
    }
    db.flush().await?;
    let on: Vec<String> = properties.iter().map(|p| format!("d.{p}")).collect();
    db.session()
        .run(&format!(
            "CREATE FULLTEXT INDEX {index} FOR (d:Doc) ON EACH [{}]",
            on.join(", ")
        ))
        .await?;
    assert_eq!(status(&db, &index), Some(IndexStatus::Online));
    let expected: BTreeSet<(String, String)> = properties
        .iter()
        .map(|property| (format!("{index}__{property}"), property.to_string()))
        .collect();
    assert_eq!(stored_on(&db).await?, expected);
    for (k, property) in properties.iter().enumerate() {
        let found = apples(&db.session(), property).await?;
        assert_eq!(found, [i64::try_from(k)?], "{property}");
    }
    db.session()
        .run(&format!("CALL uni.schema.dropIndex('{index}')"))
        .await?;
    assert_eq!(stored_on(&db).await?, BTreeSet::new());
    Ok(())
}

/// The properties of a relationship type have no indexes, so its config takes
/// none; what else the config holds is read, or refused by name.
#[tokio::test(flavor = "multi_thread")]
async fn an_edge_type_takes_no_indexes() -> Result<()> {
    let db = store().await?;
    let create = |config: &str| {
        format!("CALL uni.schema.createEdgeType('NEXT', ['Doc'], ['Doc'], {config})")
    };
    for (config, reason) in [
        (
            "{properties: {w: {type: 'INT64'}}, indexes: [{property: 'w', type: 'BTREE'}]}",
            "indexes",
        ),
        ("{indexes: []}", "indexes"),
        ("{index: []}", "index"),
        ("{properties: {w: {type: 'INT64', unique: true}}}", "unique"),
    ] {
        let error = db
            .session()
            .run(&create(config))
            .await
            .expect_err("refused");
        assert!(
            matches!(&error, UniError::InvalidArgument { .. })
                && error.to_string().contains(reason),
            "{config}: {error:?}"
        );
        assert!(!db.edge_type_exists("NEXT").await?, "{config}");
    }
    db.session()
        .run(&create("{properties: {w: {type: 'INT64'}}}"))
        .await?;
    assert!(db.edge_type_exists("NEXT").await?);
    Ok(())
}

/// What is declared already is refused with one error for each kind, by the
/// procedure and by the statement.
#[tokio::test(flavor = "multi_thread")]
async fn declaring_again_is_a_typed_error() -> Result<()> {
    let db = store().await?;
    db.schema()
        .edge_type("NEXT", &["Doc"], &["Doc"])
        .apply()
        .await?;
    for again in [
        "CALL uni.schema.createEdgeType('NEXT', ['Doc'], ['Doc'], {})",
        "CREATE EDGE TYPE NEXT (w INT) FROM Doc TO Doc",
    ] {
        let error = db.session().run(again).await.expect_err("declared");
        assert!(
            matches!(&error, UniError::EdgeTypeAlreadyExists { edge_type } if edge_type == "NEXT"),
            "{again}: {error:?}"
        );
    }
    for again in [
        "CALL uni.schema.createLabel('Doc', {})",
        "CREATE LABEL Doc (k INT)",
    ] {
        let error = db.session().run(again).await.expect_err("declared");
        assert!(
            matches!(&error, UniError::LabelAlreadyExists { label } if label == "Doc"),
            "{again}: {error:?}"
        );
    }
    db.session()
        .run("CREATE EDGE TYPE IF NOT EXISTS NEXT (w INT) FROM Doc TO Doc")
        .await?;
    Ok(())
}

/// `compact` of a name that is neither a label nor a relationship type says so,
/// with the name in another case if there is one.
#[tokio::test(flavor = "multi_thread")]
async fn compacting_an_unknown_name_is_not_found() -> Result<()> {
    let db = store().await?;
    db.schema()
        .edge_type("NEXT", &["Doc"], &["Doc"])
        .apply()
        .await?;
    for (name, hint) in [("Gone", None), ("doc", Some("Doc"))] {
        let error = db.compaction().compact(name).await.expect_err("unknown");
        assert!(
            matches!(&error, UniError::LabelNotFound { label, similar }
                if label == name && similar.as_deref() == hint),
            "{name}: {error:?}"
        );
    }
    let error = db.compaction().compact("next").await.expect_err("unknown");
    assert!(
        matches!(&error, UniError::EdgeTypeNotFound { edge_type, similar }
            if edge_type == "next" && similar.as_deref() == Some("NEXT")),
        "{error:?}"
    );
    db.compaction().compact("Doc").await?;
    db.compaction().compact("NEXT").await?;
    Ok(())
}
