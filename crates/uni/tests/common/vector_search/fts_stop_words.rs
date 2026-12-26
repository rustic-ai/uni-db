// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A full-text index removes the stop words of every language it accepts.
//!
//! Arabic, Greek, Romanian, Tamil and Turkish were refused with "has no
//! built-in stop words", though the index library has their lists.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(fts_stop_words)'

// Rust guideline compliant

use anyhow::{Context, Result};
use uni_db::{DataType, Uni, UniConfig, Value};

/// A language and a word of its built-in list.
const LANGUAGES: [(&str, &str); 18] = [
    ("arabic", "إلى"),
    ("danish", "og"),
    ("dutch", "de"),
    ("english", "the"),
    ("finnish", "ja"),
    ("french", "et"),
    ("german", "und"),
    ("greek", "και"),
    ("hungarian", "és"),
    ("italian", "il"),
    ("norwegian", "og"),
    ("portuguese", "de"),
    ("romanian", "acesta"),
    ("russian", "и"),
    ("spanish", "y"),
    ("swedish", "och"),
    ("tamil", "அது"),
    ("turkish", "ama"),
];

/// The ids of the rows of `language` that `query` finds, in id order.
async fn found(db: &Uni, language: &str, query: &str) -> Result<Vec<i64>> {
    let rows = db
        .session()
        .query_with(&format!(
            "CALL uni.fts.query('{language}', 'body', $q, 10) YIELD node \
             RETURN node.id AS id ORDER BY id"
        ))
        .param("q", query)
        .fetch_all()
        .await?;
    rows.iter().map(|row| Ok(row.get::<i64>("id")?)).collect()
}

#[tokio::test]
async fn fts_stop_words_of_every_language_are_removed() -> Result<()> {
    let db = Uni::in_memory()
        .config(UniConfig {
            auto_flush_threshold: usize::MAX,
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    for (language, stop_word) in LANGUAGES {
        db.schema()
            .label(language)
            .property("id", DataType::Int)
            .property("body", DataType::String)
            .apply()
            .await?;
        let session = db.session();
        let tx = session.tx().await?;
        tx.execute(&format!(
            "CREATE FULLTEXT INDEX fts_{language} FOR (n:{language}) ON EACH [n.body] \
             OPTIONS {{language: '{language}', stopwords: true, stemmer: false}}"
        ))
        .await
        .with_context(|| format!("index for {language}"))?;
        for (id, body) in [
            (1, format!("{stop_word} quartz")),
            (2, stop_word.to_string()),
        ] {
            tx.execute_with(&format!("CREATE (:{language} {{id: $id, body: $body}})"))
                .param("id", Value::Int(id))
                .param("body", body)
                .run()
                .await?;
        }
        tx.commit().await?;
    }
    for state in ["unflushed", "flushed"] {
        for (language, stop_word) in LANGUAGES {
            let at = format!("{language}, {state}");
            assert_eq!(found(&db, language, "quartz").await?, [1], "{at}: a word");
            let none = Vec::<i64>::new();
            assert_eq!(
                found(&db, language, stop_word).await?,
                none,
                "{at}: a stop word"
            );
            let both = format!("{stop_word} quartz");
            assert_eq!(found(&db, language, &both).await?, [1], "{at}: both");
        }
        db.flush().await?;
    }
    for (language, _) in LANGUAGES {
        let built = db
            .indexes()
            .list(Some(language))
            .iter()
            .any(|index| index.metadata().last_built_at.is_some());
        assert!(built, "the {language} index is not built");
    }
    Ok(())
}
