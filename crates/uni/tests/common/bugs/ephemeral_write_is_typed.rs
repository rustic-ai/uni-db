// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A write to an ephemeral entity reaches the caller as
//! `UniError::EphemeralWriteAttempt`.
//!
//! The write executor raised the variant, but the query layer classified the
//! error by its text and reported it as a generic `UniError::Query` ("SET
//! failed: Cannot mutate ephemeral node 0 ..."), so the typed variant (and
//! the Python `UniEphemeralWriteError` it maps to) never reached a caller.

use anyhow::Result;
use uni_db::{Uni, UniError};

#[tokio::test]
async fn a_set_on_an_ephemeral_node_is_typed() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    let err = tx
        .execute("CALL uni.create.vNode(['Tmp'], {}) YIELD node SET node.x = 1")
        .await
        .expect_err("an ephemeral node is return-only");
    assert!(
        matches!(err, UniError::EphemeralWriteAttempt { kind: "node", .. }),
        "expected EphemeralWriteAttempt, got {err:?}"
    );
    Ok(())
}
