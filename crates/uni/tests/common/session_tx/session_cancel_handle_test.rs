// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `Session::cancel_handle` cancels while the session itself is locked away.

use std::sync::Arc;
use std::time::Duration;

use uni_db::{Uni, UniError};

const LONG_QUERY: &str = "UNWIND range(1, 1000) AS a UNWIND range(1, 1000) AS b \
     UNWIND range(1, 1000) AS c RETURN count(*) AS n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handle_cancels_the_query_holding_the_session_lock() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let handle = session.cancel_handle();
    let session = Arc::new(tokio::sync::Mutex::new(session));
    let mut running = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.lock().await.query(LONG_QUERY).await }
    });
    // Until the query holds the lock.
    while session.try_lock().is_ok() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let token = handle.token();
    handle.cancel();
    assert!(token.is_cancelled());

    // Holding the lock is not running yet: a cancel in between reaches nothing,
    // so cancel until the query ends.
    let cancelled = async {
        loop {
            match tokio::time::timeout(Duration::from_millis(50), &mut running).await {
                Ok(outcome) => break outcome,
                Err(_) => handle.cancel(),
            }
        }
    };
    let outcome = tokio::time::timeout(Duration::from_secs(20), cancelled).await??;
    assert!(matches!(outcome, Err(UniError::Cancelled)), "{outcome:?}");

    // The handle and the session share the fresh token, and queries run again.
    let session = session.lock().await;
    assert!(!handle.token().is_cancelled());
    assert_eq!(session.query("RETURN 1 AS x").await?.rows().len(), 1);
    session.cancellation_token().cancel();
    assert!(handle.token().is_cancelled());
    Ok(())
}
