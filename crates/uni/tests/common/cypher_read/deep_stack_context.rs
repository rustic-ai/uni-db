// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a statement runs under does not depend on the stack it runs on.
//!
//! A deep statement runs on a larger stack; subquery expressions and the
//! branches of a distinct `UNION` run on other threads. Each test runs one
//! statement as it is and again behind clauses that change nothing but its
//! depth, and expects the same rows or the same error: the database's CRDT
//! read mode, values handed on by reference, the deadline, cancellation, the
//! memory budget, parameters, the statement clock, the regex limit and the
//! session's own functions all have to reach the other stack and thread.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(deep_stack_context)'

// Rust guideline compliant

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow_schema::DataType as ArrowType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use tokio_util::sync::CancellationToken;
use uni_common::CrdtDecodeMode;
use uni_db::{Session, Uni, UniConfig, UniError, Value};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};
use uni_query::deep_stack;

use crate::bugs::crdt_decode_mode_cypher::db_with_invalid_flushed_crdt;

/// `body` where a statement can hold it, and once more behind a chain that
/// takes it to a stack of its own. `body` returns one column `v`.
fn placed(body: &str) -> Vec<(&'static str, [String; 2])> {
    let chain = |n: usize| format!("WITH 0 AS x {}", "WITH x AS x ".repeat(n));
    let both = |shape: &dyn Fn(&str) -> String| {
        let pair = [shape(&chain(1)), shape(&chain(150))];
        assert_eq!(deep_stack::bytes_for_statement(&pair[0]), 0, "{}", pair[0]);
        assert!(deep_stack::bytes_for_statement(&pair[1]) > 0);
        pair
    };
    vec![
        ("plain", both(&|c| format!("{c} {body}"))),
        (
            "in a subquery",
            both(&|c| format!("{c} RETURN COLLECT {{ {body} }} AS v")),
        ),
        (
            "deep in a subquery",
            both(&|c| format!("RETURN COLLECT {{ {c} {body} }} AS v")),
        ),
        (
            "in a union",
            both(&|c| format!("{c} {body} UNION RETURN null AS v")),
        ),
    ]
}

/// The rows, order aside, or the error's variant and message.
fn outcome(r: uni_db::Result<uni_db::QueryResult>) -> Result<Vec<String>, UniError> {
    let mut rows: Vec<String> = r?
        .rows()
        .iter()
        .map(|row| {
            // As JSON, whose maps have one order.
            let values = row.values().iter().cloned().map(serde_json::Value::from);
            serde_json::Value::Array(values.collect()).to_string()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// Runs `body` everywhere with `run`: the same outcome on either stack, and
/// one that `expected` accepts.
async fn same_on_both<F, Fut>(
    kind: &str,
    body: &str,
    run: F,
    expected: impl Fn(&Result<Vec<String>, UniError>) -> bool,
) where
    F: Fn(String) -> Fut,
    Fut: Future<Output = uni_db::Result<uni_db::QueryResult>>,
{
    let mut wrong = Vec::new();
    for (place, [ordinary, deep]) in placed(body) {
        let ordinary = outcome(run(ordinary).await);
        let deep = outcome(run(deep).await);
        for (stack, r) in [("ordinary", &ordinary), ("deep", &deep)] {
            if !expected(r) {
                wrong.push(format!("{kind}, {place}, {stack} stack: {r:?}"));
            }
        }
        let same = match (&ordinary, &deep) {
            (Ok(a), Ok(b)) => a == b,
            (Err(a), Err(b)) => std::mem::discriminant(a) == std::mem::discriminant(b),
            _ => false,
        };
        if !same {
            wrong.push(format!("{kind}, {place}: {ordinary:?} against {deep:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Takes far longer than any limit below, a small batch at a time.
const ENDLESS: &str = "UNWIND range(1, 1000) AS a UNWIND range(1, 1000) AS b \
                       UNWIND range(1, 1000) AS c UNWIND range(1, 1000) AS d \
                       WITH a, d WHERE a * d % 7 = 9 RETURN count(*) AS v";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_crdt_read_mode() -> Result<()> {
    let body = "MATCH (d:Doc {id: 1}) RETURN [d.tags][0] AS v";
    for mode in [CrdtDecodeMode::Lenient, CrdtDecodeMode::Strict] {
        let db = db_with_invalid_flushed_crdt(mode).await?;
        let s = db.session();
        same_on_both(
            &format!("{mode:?}"),
            body,
            |q| {
                let s = s.clone();
                async move { s.query(&q).await }
            },
            |r| match mode {
                CrdtDecodeMode::Lenient => r.is_ok(),
                CrdtDecodeMode::Strict => r
                    .as_ref()
                    .is_err_and(|e| e.to_string().contains("beyond the version vector")),
            },
        )
        .await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_values_and_parameters() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let run = |q: String| {
        let s = s.clone();
        async move {
            let list = (0..2000).map(Value::Int).collect();
            s.query_with(&q)
                .param("list", Value::List(list))
                .param("one", Value::Int(1))
                .fetch_all()
                .await
        }
    };
    // A long list is handed on by reference, across the subquery's boundary.
    let by_reference = "UNWIND range(1, 300) AS i WITH collect([i, 's' + i]) AS l \
                        UNWIND range(1, 20) AS k \
                        RETURN COLLECT { UNWIND l AS e WITH e WHERE e[0] % 100 = 0 RETURN e[1] } \
                        AS v LIMIT 1";
    same_on_both("by reference", by_reference, run, |r| {
        r.as_ref().is_ok_and(|rows| rows.concat().contains("s300"))
    })
    .await;
    let parameters = "UNWIND range(1998, 2003) AS i \
                      WITH i WHERE i IN $list AND EXISTS { WITH i WHERE i > $one RETURN i } \
                      RETURN i + $one AS v";
    same_on_both("parameters", parameters, run, |r| {
        r.as_ref()
            .is_ok_and(|rows| rows.concat().contains("2000") && !rows.concat().contains("2001"))
    })
    .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_statement_clock() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let body = "WITH datetime() AS t UNWIND range(1, 3) AS i \
                WITH t, i, COLLECT { RETURN datetime() }[0] AS u \
                RETURN t = u AND u = datetime() AS v";
    same_on_both(
        "clock",
        body,
        |q| {
            let s = s.clone();
            async move { s.query(&q).await }
        },
        |r| {
            r.as_ref().is_ok_and(|rows| {
                rows.concat().contains("true") && !rows.concat().contains("false")
            })
        },
    )
    .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_deadline() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    same_on_both(
        "deadline",
        ENDLESS,
        |q| {
            let s = s.clone();
            async move {
                s.query_with(&q)
                    .timeout(Duration::from_secs(3))
                    .fetch_all()
                    .await
            }
        },
        |r| matches!(r, Err(UniError::Timeout { .. })),
    )
    .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_cancellation() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    same_on_both(
        "cancellation",
        ENDLESS,
        |q| {
            let s = s.clone();
            async move {
                let token = CancellationToken::new();
                let cancel = token.clone();
                let cancelled = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    cancel.cancel();
                });
                let r = s
                    .query_with(&q)
                    .timeout(Duration::from_secs(100))
                    .cancellation_token(token)
                    .fetch_all()
                    .await;
                cancelled.abort();
                r
            }
        },
        |r| {
            r.as_ref()
                .is_err_and(|e| !matches!(e, UniError::Timeout { .. }))
        },
    )
    .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_memory_budget() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let body = "UNWIND range(1, 200000) AS i \
                WITH collect('a string long enough to weigh something ' + i) AS l \
                RETURN size(l) AS v";
    let run = |bytes: usize| {
        let s = s.clone();
        move |q: String| {
            let s = s.clone();
            async move { s.query_with(&q).max_memory(bytes).fetch_all().await }
        }
    };
    same_on_both("small budget", body, run(1 << 20), |r| {
        matches!(r, Err(UniError::MemoryLimitExceeded { .. }))
    })
    .await;
    same_on_both("large budget", body, run(1 << 30), Result::is_ok).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_regex_limit() -> Result<()> {
    let config = UniConfig {
        regex_backtrack_limit: 50,
        ..UniConfig::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    let s = db.session();
    let body = "UNWIND ['aaaaaaaaaaaaaaaaaaaaaaaa'] AS a RETURN a =~ '(?:(a+)+)+b(?=)' AS v";
    same_on_both(
        "regex",
        body,
        |q| {
            let s = s.clone();
            async move { s.query(&q).await }
        },
        |r| r.as_ref().is_err_and(|e| e.to_string().contains("50")),
    )
    .await;
    Ok(())
}

/// `sess.seven()`: returns 7.
struct Seven(FnSignature);

impl ScalarPluginFn for Seven {
    fn signature(&self) -> &FnSignature {
        &self.0
    }

    fn invoke(&self, _: &[ColumnarValue], _: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(7))))
    }
}

fn register_seven(session: &Session) -> Result<()> {
    let signature = FnSignature {
        args: vec![],
        returns: ArgType::Primitive(ArrowType::Int64),
        volatility: Volatility::Volatile,
        null_handling: NullHandling::PropagateNulls,
    };
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("sess"), &caps, session.plugin_registry());
    r.scalar_fn(
        QName::new("sess", "seven"),
        signature.clone(),
        Arc::new(Seven(signature)),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deep_stack_context_session_functions() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    register_seven(&s)?;
    let body = "UNWIND range(1, 2) AS i WITH i, COLLECT { RETURN sess.seven() } AS l \
                RETURN l[0] + sess.seven() + i AS v";
    same_on_both(
        "session function",
        body,
        |q| {
            let s = s.clone();
            async move { s.query(&q).await }
        },
        |r| {
            r.as_ref()
                .is_ok_and(|rows| rows.concat().contains("15") && rows.concat().contains("16"))
        },
    )
    .await;
    Ok(())
}
