// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Reachability probe for #369: can a client Cypher write deliver a crafted
//! ORSet v2 payload (a live dot beyond its version vector) to the decoder, and
//! does the commit-time merge-on-write then resurrect a removed element?
//!
//! Scenario: the stored value carries `x` under dot (a,2). A second, honest
//! client read that value, removed `x` with the `uni_crdt` API (which leaves
//! the version vector unchanged) and wrote the result back. Merge-on-write
//! joins the written state with the stored one. With a consistent stored
//! version vector (`a: 2`) `x` stays removed; with `a: 1` it comes back.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(crdt_wire_payload_from_cypher)'

use anyhow::Result;
use uni_db::{CrdtType, DataType, Uni};

async fn x_present_after_remove(stored_vv: u64) -> Result<(bool, bool)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("id", DataType::Int64)
        .property("tags", DataType::Crdt(CrdtType::ORSet))
        .apply()
        .await?;

    let crafted =
        format!(r#"{{"t":"os","d":{{"dots":{{"x":[["a",2]]}},"vv":{{"a":{stored_vv}}}}}}}"#);
    let tx = db.session().tx().await?;
    // P3: the write path validates CRDT payloads, so the crafted one is
    // refused here. A refusal means nothing was stored for a later merge to
    // resurrect `x` from: it counts as (not accepted, not present).
    if let Err(e) = tx
        .execute(&format!("CREATE (:Doc {{id: 1, tags: '{crafted}'}})"))
        .await
    {
        let msg = e.to_string();
        assert!(
            msg.contains("invalid ORSet payload") && msg.contains("beyond the version vector"),
            "refused for the wrong reason: {msg}"
        );
        eprintln!("vv={stored_vv}: refused: {msg}");
        return Ok((false, false));
    }
    tx.commit().await?;

    let read = db
        .session()
        .query("MATCH (d:Doc {id: 1}) RETURN d.tags")
        .await?;
    let stored: serde_json::Value = read.rows()[0].value("d.tags").unwrap().clone().into();
    let accepted = stored["d"]["dots"].get("x").is_some();

    // Honest client: decode, remove x, re-encode (vv unchanged by remove).
    let uni_crdt::Crdt::ORSet(mut set) = serde_json::from_value::<uni_crdt::Crdt>(stored)? else {
        anyhow::bail!("expected ORSet");
    };
    set.remove(&"x".to_string());
    let written = serde_json::to_string(&uni_crdt::Crdt::ORSet(set))?;

    let tx = db.session().tx().await?;
    tx.execute(&format!("MATCH (d:Doc {{id: 1}}) SET d.tags = '{written}'"))
        .await?;
    tx.commit().await?;

    let read = db
        .session()
        .query("MATCH (d:Doc {id: 1}) RETURN d.tags")
        .await?;
    let after: serde_json::Value = read.rows()[0].value("d.tags").unwrap().clone().into();
    eprintln!("vv={stored_vv}: after = {after}");
    Ok((accepted, after["d"]["dots"].get("x").is_some()))
}

#[tokio::test]
async fn crdt_wire_payload_from_cypher_resurrects_removed_element() -> Result<()> {
    let control = x_present_after_remove(2).await?;
    let crafted = x_present_after_remove(1).await?;
    assert_eq!(
        (control, crafted),
        ((true, false), (false, false)),
        "((accepted, x present after remove) for vv=2, same for vv=1): the crafted \
         payload must be refused, or at least not resurrect x"
    );
    Ok(())
}
