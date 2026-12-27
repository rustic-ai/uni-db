// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Timeouts and TTLs too long to be a point in time mean "no limit".
//!
//! `Instant + Duration` and `DateTime + TimeDelta` panic when the result is
//! out of range, so `Duration::MAX`, a common way to say "forever", took the
//! caller's thread down.

use std::time::Duration;

use uni_db::{Uni, UniConfig};

const RULE: &str = "CREATE RULE r AS MATCH (n:X) YIELD KEY n";

#[tokio::test]
async fn a_statement_timeout_of_duration_max_is_no_limit() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema().label("X").apply().await?;
    let session = db.session();
    let forever = Duration::MAX;

    let query = || session.query_with("RETURN 1 AS x").timeout(forever);
    assert_eq!(query().fetch_all().await?.rows().len(), 1);
    assert_eq!(query().cursor().await?.collect_remaining().await?.len(), 1);
    session.locy_with(RULE).timeout(forever).run().await?;

    let tx = session.tx_with().timeout(forever).start().await?;
    tx.execute_with("CREATE (:X)")
        .timeout(forever)
        .run()
        .await?;
    let seen = tx
        .query_with("MATCH (n:X) RETURN n")
        .timeout(forever)
        .fetch_all()
        .await?;
    assert_eq!(seen.rows().len(), 1);
    tx.locy_with(RULE).timeout(forever).run().await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn a_configured_query_timeout_of_duration_max_is_no_limit() -> anyhow::Result<()> {
    let config = UniConfig {
        query_timeout: Duration::MAX,
        ..Default::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    let session = db.session();
    assert_eq!(session.query("RETURN 1 AS x").await?.rows().len(), 1);
    let tx = session.tx().await?;
    tx.execute("CREATE (:X {i: 1})").await?;
    tx.commit().await?;
    assert_eq!(session.query("MATCH (n:X) RETURN n").await?.rows().len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_fork_ttl_past_the_calendar_never_expires() -> anyhow::Result<()> {
    let config = UniConfig {
        disable_fork_sweeper: true,
        ..Default::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    let session = db.session();
    // The first is out of the calendar's range, the second of the TTL type's.
    session
        .fork("far")
        .ttl(Duration::from_secs(9_000_000_000_000))
        .await?;
    session.fork("forever").ttl(Duration::MAX).await?;
    session
        .fork("near")
        .ttl(Duration::from_secs(86_400))
        .await?;
    for fork in db.list_forks().await {
        assert_eq!(
            fork.ttl_expires_at.is_some(),
            fork.name == "near",
            "{}: {:?}",
            fork.name,
            fork.ttl_expires_at
        );
    }
    Ok(())
}
