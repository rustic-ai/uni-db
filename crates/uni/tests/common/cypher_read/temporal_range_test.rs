// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Date arithmetic past the range of a date.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, Value};

/// Rows of `cypher` on a fresh session, as value vectors.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// A date out of range is an error, never a panic.
#[tokio::test]
async fn huge_durations_are_errors() -> Result<()> {
    let mut wrong = Vec::new();
    for q in [
        "RETURN date('2020-01-01') + duration({years: 300000})",
        "RETURN date('2020-01-01') - duration({years: 300000})",
        // 2^32 years wrap to 0 when the year is narrowed to 32 bits.
        "RETURN date('2020-01-01') + duration({years: 4294967296})",
        "RETURN date('2020-01-01') + duration({days: 9000000000000000000})",
        "RETURN date('2020-01-01') - duration({days: 9000000000000000000})",
        "RETURN date('2020-01-01') - duration({days: -1e30})",
        "RETURN date('2020-01-01') + duration('P9000000000000000000Y')",
        "RETURN date('2020-01-01') + duration('P9000000000000000000M9000000000000000000M')",
        "RETURN date('2020-01-01') + duration('P9000000000000000000W')",
        "RETURN datetime('2020-01-01T00:00:00Z') + duration({days: 9000000000000000000})",
        "RETURN localdatetime('2020-01-01T00:00:00') + duration({days: 9000000000000000000})",
        "RETURN datetime('2020-01-01T00:00:00Z') + duration({years: 300000})",
        "RETURN localdatetime('2020-01-01T00:00:00') + duration({months: 9000000000})",
        "WITH date('2020-01-01') AS d UNWIND [300000] AS y RETURN d + duration({years: y})",
    ] {
        let db = Uni::in_memory().build().await?;
        let q_owned = q.to_string();
        let ran = tokio::spawn(async move { rows(&db, &q_owned).await }).await;
        match ran {
            Ok(Err(e)) if !e.to_string().to_lowercase().contains("panic") => {}
            Ok(other) => wrong.push(format!("{q} => {other:?}")),
            Err(join) => wrong.push(format!("{q} => panic: {join}")),
        }
    }
    assert!(wrong.is_empty(), "want a query error\n{}", wrong.join("\n"));
    Ok(())
}

/// The distance between two years no date column holds is still an answer:
/// openCypher `Temporal10`, durations between extreme dates.
#[tokio::test]
async fn durations_between_extreme_years_are_answers() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (q, want) in [
        (
            "RETURN duration.between(date('-999999999-01-01'), date('+999999999-12-31')) AS d",
            "P1999999998Y11M30D",
        ),
        (
            "RETURN duration.inSeconds(localdatetime('-999999999-01-01'), \
             localdatetime('+999999999-12-31T23:59:59')) AS d",
            "PT17531639991215H59M59S",
        ),
    ] {
        for q in [q.to_string(), format!("{} ORDER BY d", q)] {
            let got = rows(&db, &q).await?;
            assert_eq!(got, [[Value::String(want.to_string())]], "{q}");
        }
    }
    Ok(())
}
