// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `CREATE FULLTEXT INDEX ... OPTIONS {..}` analyzer options are typed.
//!
//! An analyzer option of the wrong type used to fall back to its default: a
//! `lower_case: 'no'` built a lower-casing index, `ngram_min: '2'` 3-grams,
//! `max_token_length: -5` a limit of 0, `stopwords: ['the', 1]` dropped the
//! `1`. Grams on a non-n-gram tokenizer were ignored, and when both spellings
//! of one option were given (`analyzer` / `tokenizer`, `stemmer` / `stem`,
//! `stopwords` / `stop_words`) one was silently dropped. Each is refused now
//! with an error naming the option, and the refused index is not declared.

use anyhow::Result;
use uni_db::{Uni, UniError};

use super::text;

async fn run(db: &Uni, stmt: &str) -> uni_db::Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

async fn open() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE LABEL Doc (body STRING)").await?;
    Ok(db)
}

fn declared(db: &Uni, name: &str) -> bool {
    db.schema_manager()
        .schema()
        .indexes
        .iter()
        .any(|i| i.name() == name)
}

#[tokio::test]
async fn wrongly_typed_analyzer_options_are_refused() -> Result<()> {
    let db = open().await?;
    for (options, key) in [
        ("{tokenizer: 3}", "tokenizer"),
        ("{analyzer: true}", "analyzer"),
        ("{language: 1}", "language"),
        ("{lower_case: 'no'}", "lower_case"),
        ("{stemmer: 1}", "stemmer"),
        ("{stem: 'yes'}", "stem"),
        ("{ascii_folding: 0}", "ascii_folding"),
        ("{max_token_length: '40'}", "max_token_length"),
        ("{max_token_length: 2.5}", "max_token_length"),
        ("{max_token_length: -5}", "max_token_length"),
        ("{max_token_length: 0}", "max_token_length"),
        ("{tokenizer: 'ngram', ngram_min: '2'}", "ngram_min"),
        ("{tokenizer: 'ngram', ngram_max: 4.0}", "ngram_max"),
        ("{stopwords: ['the', 1]}", "stopwords"),
        ("{stopwords: 'the'}", "stopwords"),
        ("{with_positions: 'yes'}", "with_positions"),
    ] {
        let stmt =
            format!("CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.body] OPTIONS {options}");
        let err = run(&db, &stmt).await.expect_err(&format!(
            "{options}: a wrongly typed option must be refused"
        ));
        assert!(
            matches!(err, UniError::InvalidArgument { .. }),
            "{options}: expected InvalidArgument, got {err:?}"
        );
        assert!(text(&err).contains(key), "{options}: {}", text(&err));
        assert!(
            !declared(&db, "doc_fts"),
            "{options}: a refused index is not declared"
        );
    }
    Ok(())
}

#[tokio::test]
async fn options_the_tokenizer_does_not_use_are_refused() -> Result<()> {
    let db = open().await?;
    for (options, key) in [
        // Gram bounds mean nothing to a word tokenizer.
        ("{ngram_min: 2}", "ngram_min"),
        ("{tokenizer: 'whitespace', ngram_max: 4}", "ngram_max"),
        // Two spellings of one option: one of them was dropped.
        (
            "{analyzer: 'standard', tokenizer: 'whitespace'}",
            "tokenizer",
        ),
        ("{stemmer: true, stem: false}", "stem"),
        ("{stopwords: true, stop_words: false}", "stop_words"),
    ] {
        let stmt =
            format!("CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.body] OPTIONS {options}");
        let err = run(&db, &stmt)
            .await
            .expect_err(&format!("{options}: an unused option must be refused"));
        assert!(
            matches!(err, UniError::InvalidArgument { .. }),
            "{options}: expected InvalidArgument, got {err:?}"
        );
        assert!(text(&err).contains(key), "{options}: {}", text(&err));
        assert!(
            !declared(&db, "doc_fts"),
            "{options}: a refused index is not declared"
        );
    }
    Ok(())
}

#[tokio::test]
async fn well_typed_analyzer_options_still_build() -> Result<()> {
    let db = open().await?;
    run(
        &db,
        "CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.body] OPTIONS \
         {tokenizer: 'ngram', ngram_min: 2, ngram_max: 4, lower_case: false, \
          stopwords: ['the'], max_token_length: 20, with_positions: false}",
    )
    .await?;
    assert!(declared(&db, "doc_fts"));
    Ok(())
}
