// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `DISTINCT … ORDER BY` must return rows in order when the aggregate spills.
//!
//! RFC `rfc_class_remediation_test_framework_2026_12_19.md` §2 K4 / §4.4. The
//! planner put the sort *below* the hash aggregate that implements DISTINCT
//! (`Limit → Distinct → Project → Sort`) and relied on the aggregate emitting
//! groups in input order. DataFusion's `Single`-mode hash aggregate keeps input
//! order only while it fits in memory: once it spills it merges the spilled
//! runs back sorted by group key. With 50k rows and a 12 MiB
//! `max_query_memory`, `RETURN DISTINCT i.seq % 7 AS g, i.seq AS k ORDER BY k
//! DESC LIMIT 10` answered `[0, 7, 14, …]` instead of `[49999, …]`, with no
//! error and no warning.
//!
//! The sweep runs each shape at a ladder of memory limits. A limit too small
//! for the query errors (resources exhausted), which is a correct answer and is
//! not counted; a wrong order is. Each shape must also succeed at some
//! non-zero limit, so a ladder that errors everywhere cannot pass vacuously.
//!
//! Verified discriminating: with the old plan (sort below the `Distinct`), the
//! sweep, the plan-shape test and the `WITH DISTINCT` refusal all fail.

// Rust guideline compliant

use anyhow::{Result, anyhow};
use uni_db::{DataType, Session, Uni, UniConfig, Value};

/// Rows in the fixture. Large enough that the aggregate spills at the limits
/// in [`LIMITS`] (measured: 12 MiB reproduced the defect before the fix).
const N: i64 = 50_000;

/// Memory limits to sweep; `0` means unlimited.
const LIMITS: [usize; 11] = [
    0,
    32 << 20,
    24 << 20,
    16 << 20,
    12 << 20,
    10 << 20,
    8 << 20,
    7 << 20,
    6 << 20,
    5 << 20,
    4 << 20,
];

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// `N` flushed items, `seq` a permutation of `0..N` (insertion order is not
/// sorted, so an order that survives is the sort's, not the scan's).
async fn items() -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    db.schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "UNWIND range(0, {last}) AS x \
         WITH (x * 2654435761) % {N} AS s \
         CREATE (:Item {{seq: s}})",
        last = N - 1
    ))
    .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// One probed shape: a query and the exact rows it must return, in order.
struct Case {
    tag: &'static str,
    query: &'static str,
    want: Vec<Vec<Value>>,
}

fn ints(xs: impl IntoIterator<Item = i64>) -> Vec<Vec<Value>> {
    xs.into_iter().map(|x| vec![Value::Int(x)]).collect()
}

fn rows_of(result: &uni_db::QueryResult) -> Vec<Vec<Value>> {
    result.rows().iter().map(|r| r.values().to_vec()).collect()
}

/// Run every case at every limit; return the (limit, tag) pairs that answered
/// in the wrong order, and fail if a case never succeeded under a limit.
async fn sweep(s: &Session, cases: &[Case]) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    let mut succeeded_limited = vec![false; cases.len()];
    for limit in LIMITS {
        for (i, case) in cases.iter().enumerate() {
            let mut b = s.query_with(case.query);
            if limit > 0 {
                b = b.max_memory(limit);
            }
            match b.fetch_all().await {
                Ok(r) => {
                    let got = rows_of(&r);
                    let ok = got == case.want;
                    let first_bad = got.iter().zip(&case.want).position(|(a, b)| a != b);
                    eprintln!(
                        "mem={limit:>9} {:48} rows={:>5} ok={ok} first_bad={first_bad:?}",
                        case.tag,
                        got.len(),
                    );
                    if !ok {
                        wrong.push(format!("mem={limit} {}", case.tag));
                    }
                    if limit > 0 {
                        succeeded_limited[i] = true;
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    eprintln!(
                        "mem={limit:>9} {:48} ERROR {}",
                        case.tag,
                        &msg[..msg.len().min(140)]
                    );
                }
            }
        }
    }
    for (case, ok) in cases.iter().zip(succeeded_limited) {
        if !ok {
            return Err(anyhow!(
                "`{}` never succeeded under a memory limit, so the sweep measured nothing for it",
                case.tag
            ));
        }
    }
    Ok(wrong)
}

fn desc(m: i64, take: usize) -> Vec<i64> {
    (0..m).rev().take(take).collect()
}

/// `RETURN DISTINCT` / `WITH DISTINCT` followed by `ORDER BY`.
#[tokio::test]
async fn distinct_order_by_survives_aggregate_spill() -> Result<()> {
    let db = items().await?;
    let s = db.session();
    let cases = vec![
        Case {
            tag: "k ASC LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY k LIMIT 10",
            want: ints(0..10),
        },
        Case {
            tag: "-k LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY -k LIMIT 10",
            want: ints(desc(N, 10)),
        },
        Case {
            tag: "dupes g=seq%5000 ORDER BY -g LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq % 5000 AS g ORDER BY -g LIMIT 10",
            want: ints(desc(5000, 10)),
        },
        Case {
            tag: "(g, k) ORDER BY k DESC LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq % 7 AS g, i.seq AS k \
                    ORDER BY k DESC LIMIT 10",
            want: desc(N, 10)
                .into_iter()
                .map(|k| vec![Value::Int(k % 7), Value::Int(k)])
                .collect(),
        },
        Case {
            tag: "ORDER BY projected expr i.seq DESC LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY i.seq DESC LIMIT 10",
            want: ints(desc(N, 10)),
        },
        Case {
            tag: "unaliased i.seq ORDER BY i.seq DESC LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq ORDER BY i.seq DESC LIMIT 10",
            want: ints(desc(N, 10)),
        },
        Case {
            tag: "DISTINCT i ORDER BY i.seq DESC LIMIT",
            query: "MATCH (i:Item) WITH DISTINCT i ORDER BY i.seq DESC LIMIT 10 \
                    RETURN i.seq AS k",
            want: ints(desc(N, 10)),
        },
        Case {
            tag: "WITH DISTINCT -k LIMIT",
            query: "MATCH (i:Item) WITH DISTINCT i.seq AS k ORDER BY -k LIMIT 10 RETURN k",
            want: ints(desc(N, 10)),
        },
        Case {
            tag: "WITH DISTINCT ORDER BY i.seq DESC SKIP LIMIT",
            query: "MATCH (i:Item) WITH DISTINCT i.seq AS k ORDER BY i.seq DESC \
                    SKIP 5 LIMIT 5 RETURN k",
            want: ints(desc(N, 10).into_iter().skip(5)),
        },
        Case {
            tag: "DISTINCT + count(*) ORDER BY -g LIMIT",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq % 5000 AS g, count(*) AS c \
                    ORDER BY -g LIMIT 10",
            want: desc(5000, 10)
                .into_iter()
                .map(|g| vec![Value::Int(g), Value::Int(N / 5000)])
                .collect(),
        },
        Case {
            tag: "no LIMIT, -k, full order",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY -k",
            want: ints(desc(N, N as usize)),
        },
        Case {
            tag: "no LIMIT, dupes -g, full order",
            query: "MATCH (i:Item) RETURN DISTINCT i.seq % 5000 AS g ORDER BY -g",
            want: ints(desc(5000, 5000)),
        },
        Case {
            tag: "WITH DISTINCT ORDER BY then collect",
            query: "MATCH (i:Item) WITH DISTINCT i.seq % 5000 AS g ORDER BY -g \
                    RETURN collect(g)[0..5] AS head",
            want: vec![vec![Value::List(
                desc(5000, 5).into_iter().map(Value::Int).collect(),
            )]],
        },
    ];
    let wrong = sweep(&s, &cases).await?;
    assert!(
        wrong.is_empty(),
        "DISTINCT … ORDER BY returned a wrong order: {wrong:#?}"
    );
    Ok(())
}

/// Shapes without DISTINCT whose order passes through an operator that does
/// not preserve it: a grouped aggregate after ORDER BY, and `collect` after
/// ORDER BY (with and without grouping keys).
#[tokio::test]
async fn ordered_input_to_aggregates_survives_spill() -> Result<()> {
    let db = items().await?;
    let s = db.session();
    let cases = vec![
        Case {
            tag: "grouped count ORDER BY -g LIMIT",
            query: "MATCH (i:Item) RETURN i.seq % 5000 AS g, count(*) AS c \
                    ORDER BY -g LIMIT 10",
            want: desc(5000, 10)
                .into_iter()
                .map(|g| vec![Value::Int(g), Value::Int(N / 5000)])
                .collect(),
        },
        Case {
            tag: "WITH grouped count ORDER BY -g LIMIT",
            query: "MATCH (i:Item) WITH i.seq % 5000 AS g, count(*) AS c \
                    ORDER BY -g LIMIT 10 RETURN g, c",
            want: desc(5000, 10)
                .into_iter()
                .map(|g| vec![Value::Int(g), Value::Int(N / 5000)])
                .collect(),
        },
        Case {
            tag: "ORDER BY then ungrouped collect",
            query: "MATCH (i:Item) WITH i.seq AS k ORDER BY -k \
                    RETURN collect(k)[0..5] AS head",
            want: vec![vec![Value::List(
                desc(N, 5).into_iter().map(Value::Int).collect(),
            )]],
        },
        Case {
            tag: "ORDER BY then grouped collect (g=k%5000)",
            query: "MATCH (i:Item) WITH i.seq % 5000 AS g, i.seq AS k ORDER BY -k \
                    WITH g, collect(k) AS ks ORDER BY g DESC LIMIT 3 RETURN g, ks",
            want: desc(5000, 3)
                .into_iter()
                .map(|g| {
                    let ks = (0..N / 5000)
                        .rev()
                        .map(|j| Value::Int(j * 5000 + g))
                        .collect();
                    vec![Value::Int(g), Value::List(ks)]
                })
                .collect(),
        },
        Case {
            tag: "ORDER BY then UNWIND collect",
            query: "MATCH (i:Item) WITH i.seq AS k ORDER BY -k WITH collect(k) AS ks \
                    UNWIND ks AS k RETURN k LIMIT 5",
            want: ints(desc(N, 5)),
        },
    ];
    let wrong = sweep(&s, &cases).await?;
    assert!(
        wrong.is_empty(),
        "an ORDER BY did not survive an aggregate: {wrong:#?}"
    );
    Ok(())
}

/// The sort runs above the DISTINCT aggregate, and `RETURN DISTINCT … ORDER BY
/// … LIMIT` gives it the `LIMIT` as a fetch (a `TopK`).
///
/// Profile stats are collected post-order (children first), so in this linear
/// plan an operator listed after another runs above it. A sort below the
/// aggregate would be listed first and would emit every input row.
#[tokio::test]
async fn distinct_order_by_limit_sorts_above_the_aggregate_with_a_fetch() -> Result<()> {
    const LIMIT: usize = 10;
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    db.schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("UNWIND range(0, 4999) AS x CREATE (:Item {seq: x % 1000})")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    let s = db.session();
    // `WITH … ORDER BY … LIMIT` is planned by a second, pushdown-free copy of
    // the limit planning (`plan_internal_with_aliases`), so its sort gets no
    // fetch whatever the DISTINCT does; that copy goes with the fetch-pushdown
    // pass (RFC P4), and only its placement is asserted here.
    for (q, takes_fetch) in [
        (
            "MATCH (i:Item) RETURN DISTINCT i.seq AS k ORDER BY k DESC LIMIT 10",
            true,
        ),
        (
            "MATCH (i:Item) WITH DISTINCT i.seq AS k ORDER BY k DESC LIMIT 10 RETURN k",
            false,
        ),
    ] {
        let (result, profile) = s.query_with(q).profile().await?;
        assert_eq!(
            rows_of(&result),
            ints(desc(1000, LIMIT)),
            "wrong answer for `{q}`"
        );
        let ops: Vec<(&str, Option<usize>)> = profile
            .runtime_stats
            .iter()
            .map(|st| (st.operator.as_str(), st.actual_rows))
            .collect();
        let sort = ops
            .iter()
            .position(|(op, _)| op.contains("Sort"))
            .ok_or_else(|| anyhow!("no sort ran for `{q}`: {ops:?}"))?;
        let agg = ops
            .iter()
            .position(|(op, _)| op.contains("Aggregate"))
            .ok_or_else(|| anyhow!("no aggregate ran for `{q}`: {ops:?}"))?;
        assert!(
            sort > agg,
            "the sort runs below the DISTINCT aggregate in `{q}`: {ops:?}"
        );
        assert!(
            !takes_fetch || ops[sort].1.is_some_and(|r| r <= LIMIT),
            "the sort emitted {:?} rows for LIMIT {LIMIT}, so the fetch was not pushed \
             into it in `{q}`: {ops:?}",
            ops[sort].1
        );
    }
    Ok(())
}

/// What an `ORDER BY` after DISTINCT may name, now that it sorts the
/// deduplicated rows: aliases (an alias shadows the variable it spells), a
/// repeated projected expression, a property of a projected entity, and a
/// projected aggregate. A variable the projection dropped is refused, by
/// `WITH DISTINCT` as by `RETURN DISTINCT` (TCK `ReturnOrderBy2` [13]).
#[tokio::test]
async fn distinct_order_by_names_only_projected_columns() -> Result<()> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("UNWIND range(0, 9) AS i CREATE (:P {k: i, g: i % 3})")
        .await?;
    tx.commit().await?;
    let ok: Vec<(&str, Vec<Vec<Value>>)> = vec![
        (
            "MATCH (n:P) WITH DISTINCT n AS m ORDER BY m.k DESC LIMIT 3 RETURN m.k AS k",
            ints([9, 8, 7]),
        ),
        (
            "MATCH (n:P) RETURN DISTINCT n.k AS k, n.g AS g ORDER BY n.g DESC, n.k LIMIT 4",
            vec![
                vec![Value::Int(2), Value::Int(2)],
                vec![Value::Int(5), Value::Int(2)],
                vec![Value::Int(8), Value::Int(2)],
                vec![Value::Int(1), Value::Int(1)],
            ],
        ),
        (
            "MATCH (n:P) WITH DISTINCT n.k AS k ORDER BY n.k DESC LIMIT 2 RETURN k",
            ints([9, 8]),
        ),
        (
            "UNWIND [1, 2, 3, 3] AS x WITH DISTINCT x AS y, -x AS x ORDER BY x RETURN y",
            ints([3, 2, 1]),
        ),
        (
            "MATCH (n:P) RETURN DISTINCT n.g AS g, count(*) AS c ORDER BY count(*) DESC, g",
            vec![
                vec![Value::Int(0), Value::Int(4)],
                vec![Value::Int(1), Value::Int(3)],
                vec![Value::Int(2), Value::Int(3)],
            ],
        ),
        (
            "MATCH (n:P) RETURN DISTINCT n.g ORDER BY n.g DESC",
            ints([2, 1, 0]),
        ),
    ];
    for (q, want) in ok {
        let got = rows_of(&s.query(q).await?);
        assert_eq!(got, want, "wrong answer for `{q}`");
    }
    for q in [
        "MATCH (n:P) RETURN DISTINCT n.g AS g ORDER BY n.k",
        "MATCH (n:P) WITH DISTINCT n.g AS g ORDER BY n.k RETURN g",
    ] {
        let err = s
            .query(q)
            .await
            .err()
            .ok_or_else(|| anyhow!("`{q}` must be refused: n.k is not projected"))?;
        assert!(
            err.to_string().contains("UndefinedVariable"),
            "`{q}` refused with the wrong error: {err}"
        );
    }
    Ok(())
}
