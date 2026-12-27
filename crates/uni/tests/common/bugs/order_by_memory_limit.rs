// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `ORDER BY` answers the same under a memory limit as without one.
//!
//! Every existing `ORDER BY` test runs with unlimited memory, so no operator
//! spills and an order that only holds in memory looks correct: the `DISTINCT
//! … ORDER BY` sort sat below a hash aggregate for exactly that reason (RFC
//! `rfc_class_remediation_test_framework_2026_12_19.md` §2 K4, §4.4).
//!
//! The corpus covers the `ORDER BY` shapes of the openCypher TCK
//! (`ReturnOrderBy1`-`6`, `WithOrderBy1`-`4`, `ReturnSkipLimit`,
//! `WithSkipLimit`, `Aggregation`): single and multiple keys in both
//! directions, aliases and projected expressions, nulls, mixed types, lists,
//! entities, `DISTINCT`, grouped aggregation, `SKIP`/`LIMIT`, and an order
//! consumed by `collect` or `UNWIND`. Each query's order is total, so the
//! answer is one exact row sequence.
//!
//! # The oracle and the ladder
//!
//! Each query runs once unlimited under `profile()`, which gives the answer to
//! match and `peak_memory_bytes`, the most it held reserved. It then runs at
//! fractions of that peak. A run below the peak that succeeds had to fit its
//! operators under the cap, which is the spill path; it must return the
//! unlimited answer exactly. A run that fails with resources exhausted is a
//! correct refusal and is not counted. A query marked `spills` must succeed
//! at least once below its peak, so the ladder cannot pass by refusing
//! everything.
//!
//! Verified discriminating: with the old `DISTINCT … ORDER BY` plan, the
//! DISTINCT and aggregate parts return wrong orders under caps (for example
//! `RETURN DISTINCT r ORDER BY r.id DESC LIMIT 5` at 128 MB of a 171 MB peak).

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniConfig, Value};

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        // The ladder reruns each query several times; the default 30 s is a
        // per-statement bound and a debug build over the large set needs more.
        query_timeout: std::time::Duration::from_secs(600),
        ..Default::default()
    }
}

/// `n` flushed `:Row` vertices with unique `id` (a permutation of `0..n`) and
/// properties of every orderable kind, some null.
async fn rows(n: i64) -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    db.schema()
        .label("Row")
        .property("id", DataType::Int64)
        .property("g", DataType::Int64)
        .property_nullable("s", DataType::String)
        .property_nullable("f", DataType::Float64)
        .property("b", DataType::Bool)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "UNWIND range(0, {last}) AS x \
         WITH (x * 2654435761) % {n} AS i \
         CREATE (:Row {{id: i, g: i % 97, \
                        s: CASE WHEN i % 11 = 0 THEN null ELSE 'name-' + toString(i % 1013) END, \
                        f: CASE WHEN i % 13 = 0 THEN null ELSE toFloat(i % 503) / 7.0 END, \
                        b: i % 3 = 0}})",
        last = n - 1
    ))
    .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// One query of the corpus.
struct Case {
    query: &'static str,
    /// Whether the query must succeed below its unlimited peak at least once.
    spills: bool,
}

const fn case(query: &'static str, spills: bool) -> Case {
    Case { query, spills }
}

// The corpus, in three parts. `spills: false` marks a query that keeps little
// (a `TopK`, a few thousand groups), so its peak is about DataFusion's 10 MiB
// `sort_spill_reservation_bytes` and a cap below it can only refuse. Measured
// at 100k rows, every `spills: true` query succeeds below its peak.

/// Sorts: keys, directions, nulls, mixed types, lists, SKIP/LIMIT.
const SORTS: &[Case] = &[
    // ReturnOrderBy1/2: one key, both directions, aliases, projected exprs.
    // `SKIP $tail` keeps the answer small (the result itself counts against
    // the cap) while the sort still orders every row: with no `LIMIT` there is
    // no fetch to push, so the sort stays a full (spilling) sort.
    case(
        "MATCH (r:Row) RETURN r.id AS id ORDER BY id SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN r.id ORDER BY r.id DESC SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN r.id AS id ORDER BY -id LIMIT 25",
        false,
    ),
    case(
        "MATCH (r:Row) RETURN r.id AS id, r.g AS g ORDER BY g DESC, id SKIP $tail",
        true,
    ),
    // Nulls sort last ascending, first descending (ReturnOrderBy1 [9]-[12]).
    case(
        "MATCH (r:Row) RETURN r.s AS s, r.id AS id ORDER BY s, id SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN r.f AS f, r.id AS id ORDER BY f DESC, id SKIP $tail",
        true,
    ),
    // Mixed types in one key (ReturnOrderBy1 [11]-[12]).
    case(
        "MATCH (r:Row) \
         RETURN CASE WHEN r.b THEN r.s ELSE r.f END AS v, r.id AS id \
         ORDER BY v, id SKIP $tail",
        true,
    ),
    // Lists (ReturnOrderBy1 [5]-[6]).
    case(
        "MATCH (r:Row) RETURN [r.g, r.id % 5] AS l, r.id AS id ORDER BY l DESC, id SKIP $tail",
        true,
    ),
    // ORDER BY a non-projected variable (ReturnOrderBy2 [1]).
    case(
        "MATCH (r:Row) RETURN r.s AS s ORDER BY r.id DESC SKIP $tail",
        true,
    ),
    // ReturnSkipLimit / WithSkipLimit. `skip + fetch` is pushed into the sort
    // (#361), so each is a `TopK` of 1,050 / 107 rows that keeps little and
    // cannot spill, like `ORDER BY -id LIMIT 25` above.
    case(
        "MATCH (r:Row) RETURN r.id AS id ORDER BY id SKIP 1000 LIMIT 50",
        false,
    ),
    case(
        "MATCH (r:Row) WITH r ORDER BY r.id DESC SKIP 7 LIMIT 100 RETURN r.id AS id",
        false,
    ),
];

/// DISTINCT then ORDER BY (ReturnOrderBy2 [4], [5], [9]; WithOrderBy1 [44]).
const DISTINCTS: &[Case] = &[
    case(
        "MATCH (r:Row) RETURN DISTINCT r.g AS g ORDER BY g DESC",
        false,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r.id AS id ORDER BY -id SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r.id AS id ORDER BY id DESC LIMIT 10",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r.id % 4000 AS m, r.b AS b ORDER BY b, m DESC",
        false,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r.id AS id, r.g AS g ORDER BY g, id DESC SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r ORDER BY r.id DESC LIMIT 5",
        true,
    ),
    case("MATCH (r:Row) RETURN DISTINCT r.s ORDER BY r.s", false),
    case(
        "MATCH (r:Row) WITH DISTINCT r.id AS id ORDER BY id DESC SKIP $tail RETURN id",
        true,
    ),
    case(
        "MATCH (r:Row) WITH DISTINCT r.id AS id ORDER BY r.id SKIP 10 LIMIT 20 RETURN id",
        true,
    ),
];

/// Grouped aggregation then ORDER BY (Aggregation, WithOrderBy4), and an order
/// consumed by `collect` or `UNWIND` (WithOrderBy1, Aggregation).
const AGGREGATES: &[Case] = &[
    case(
        "MATCH (r:Row) RETURN r.id % 4000 AS m, count(*) AS c, sum(r.id) AS t \
         ORDER BY t DESC, m SKIP 3980",
        false,
    ),
    case(
        "MATCH (r:Row) RETURN r.id AS k, count(*) AS c ORDER BY k DESC SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) RETURN r.g AS g, count(*) AS c ORDER BY c DESC, g LIMIT 10",
        false,
    ),
    case(
        "MATCH (r:Row) WITH r.id % 4000 AS m, max(r.f) AS mf ORDER BY mf DESC, m LIMIT 30 \
         RETURN m, mf",
        false,
    ),
    case(
        "MATCH (r:Row) RETURN DISTINCT r.id AS k, count(*) AS c ORDER BY k DESC SKIP $tail",
        true,
    ),
    case(
        "MATCH (r:Row) WITH r ORDER BY r.id DESC RETURN collect(r.id)[0..20] AS head",
        true,
    ),
    case(
        "MATCH (r:Row) WITH r ORDER BY r.id DESC \
         WITH r.id % 4000 AS m, collect(r.id) AS ids ORDER BY m LIMIT 50 RETURN m, ids",
        true,
    ),
    case(
        "MATCH (r:Row) WITH r ORDER BY r.id WITH collect(r.id) AS ids \
         UNWIND ids AS id RETURN id SKIP $tail",
        true,
    ),
    case(
        "UNWIND range(0, 59999) AS x WITH DISTINCT (x * 7) % 59999 AS y \
         ORDER BY y DESC RETURN y SKIP 59980",
        true,
    ),
];

/// Fractions of the unlimited peak to cap at, as (numerator, denominator).
///
/// A sort that must spill also needs its merge reservation, so the capped runs
/// that succeed are the upper rungs; the nightly set adds deeper ones.
const FRACTIONS: [(usize, usize); 3] = [(3, 4), (1, 2), (1, 3)];

/// Smallest cap tried: below this, every query of the corpus only refuses.
const MIN_CAP: usize = 4 << 20;

fn rows_of(result: &uni_db::QueryResult) -> Vec<Vec<Value>> {
    result.rows().iter().map(|r| r.values().to_vec()).collect()
}

/// Binds `$tail` to `tail` when `query` reads it.
fn bind_tail<'a>(
    builder: uni_db::api::session::QueryBuilder<'a>,
    query: &str,
    tail: i64,
) -> uni_db::api::session::QueryBuilder<'a> {
    if query.contains("$tail") {
        builder.param("tail", tail)
    } else {
        builder
    }
}

/// Runs the corpus over `session`; returns one message per wrong answer, and
/// one listing the `spills` queries no capped run exercised.
///
/// `tail` is bound to `$tail`: the row count minus 20, so a `SKIP $tail`
/// returns the last 20 rows of a full sort.
async fn run_corpus(
    session: &Session,
    corpus: &[Case],
    tail: i64,
    extra_fractions: &[(usize, usize)],
) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    let mut unexercised = Vec::new();
    let fractions: Vec<(usize, usize)> = FRACTIONS.iter().chain(extra_fractions).copied().collect();
    for case in corpus {
        // `$tail` is passed as a parameter, also to `profile()`, which plans
        // under the statement's parameters (#365).
        let query = case.query;
        let (want, profile) = bind_tail(session.query_with(query), query, tail)
            .profile()
            .await?;
        let want = rows_of(&want);
        let peak = profile.peak_memory_bytes;
        let mut capped_ok = 0usize;
        for &(num, den) in &fractions {
            let cap = peak * num / den;
            if cap < MIN_CAP {
                continue;
            }
            let capped = bind_tail(session.query_with(query), query, tail)
                .max_memory(cap)
                .fetch_all()
                .await;
            match capped {
                Ok(r) => {
                    capped_ok += 1;
                    let got = rows_of(&r);
                    if got != want {
                        let first_bad = got.iter().zip(&want).position(|(a, b)| a != b);
                        failures.push(format!(
                            "cap={cap} (peak {peak}) rows={}/{} first_bad={first_bad:?}: {}",
                            got.len(),
                            want.len(),
                            query
                        ));
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    eprintln!(
                        "cap={cap:>9} refused: {} :: {}",
                        &msg[..msg.len().min(100)],
                        query
                    );
                }
            }
        }
        eprintln!(
            "peak={peak:>9} capped_ok={capped_ok} rows={} :: {}",
            want.len(),
            query
        );
        if case.spills && capped_ok == 0 {
            unexercised.push(format!("peak {peak}: {query}"));
        }
    }
    if !unexercised.is_empty() {
        failures.push(format!(
            "never succeeded below the unlimited peak, so no spill path was exercised:\n{}",
            unexercised.join("\n")
        ));
    }
    Ok(failures)
}

/// Rows in the PR-sized fixture: enough that most spilling shapes peak well
/// above the 10 MiB sort reservation, so a cap between the two exists.
const PR_ROWS: i64 = 100_000;

/// Runs `corpus` over a fresh fixture of `n` rows and asserts it.
async fn check(corpus: &[Case], n: i64, extra_fractions: &[(usize, usize)]) -> Result<()> {
    let db = rows(n).await?;
    let failures = run_corpus(&db.session(), corpus, n - 20, extra_fractions).await?;
    assert!(
        failures.is_empty(),
        "ORDER BY under a memory limit:\n{}",
        failures.join("\n")
    );
    Ok(())
}

// The PR-sized set is split three ways so nextest runs the parts side by side.

/// The sort shapes over the PR-sized fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sorts_match_under_memory_limit() -> Result<()> {
    check(SORTS, PR_ROWS, &[]).await
}

/// The DISTINCT shapes over the PR-sized fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distincts_match_under_memory_limit() -> Result<()> {
    check(DISTINCTS, PR_ROWS, &[]).await
}

/// The aggregate and consumer shapes over the PR-sized fixture.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aggregates_match_under_memory_limit() -> Result<()> {
    check(AGGREGATES, PR_ROWS, &[]).await
}

/// The whole corpus over 200k rows with a deeper ladder: the nightly set.
///
/// Ignored because it takes minutes; the nightly `ignored-sweep` job runs it
/// (`scripts/ci/ignored_tests.py`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "slow: 200k rows x the full corpus x a deep memory ladder; nightly sweep"]
async fn order_by_corpus_matches_under_memory_limit_large() -> Result<()> {
    let deeper = [(1, 4), (1, 6), (1, 8), (1, 12)];
    for corpus in [SORTS, DISTINCTS, AGGREGATES] {
        check(corpus, 200_000, &deeper).await?;
    }
    Ok(())
}
