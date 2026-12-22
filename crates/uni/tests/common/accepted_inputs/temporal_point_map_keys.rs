// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Map arguments of the temporal and spatial constructors are read whole.
//!
//! `date({year: 2020, mnth: 3})` built 2020-01-01, `duration({dayz: 1})` a
//! zero duration, `datetime({..., timezone: 'X', tz: 'Y'})` dropped `tz`, a
//! truncate adjustment map's unknown key (or a non-map third argument) was
//! dropped, and `point({x: 1, y: 2, crs: 'wgs-84'})` built a Cartesian point
//! (`crs`, `srid` and `height` were never read). The openCypher temporal
//! proposal lists the components each constructor takes and says nothing of
//! other keys; a key nobody reads is refused now, naming it, instead of
//! producing a value the caller did not ask for.

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

use super::text;

async fn ret(db: &Uni, expr: &str) -> uni_db::Result<Value> {
    let rows = db.session().query(&format!("RETURN {expr} AS v")).await?;
    Ok(rows.rows()[0].value("v").cloned().unwrap_or(Value::Null))
}

async fn refused(db: &Uni, expr: &str, key: &str) {
    let err = ret(db, expr)
        .await
        .expect_err(&format!("{expr}: an unread key must be refused"));
    assert!(
        matches!(err, UniError::InvalidArgument { .. }),
        "{expr}: expected InvalidArgument, got {err:?}"
    );
    assert!(text(&err).contains(key), "{expr}: {}", text(&err));
}

#[tokio::test]
async fn temporal_constructors_refuse_unknown_keys() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, key) in [
        ("date({year: 2020, mnth: 3})", "mnth"),
        ("date({year: 2020, month: 3, hour: 4})", "hour"),
        ("date({year: 2020, timezone: '+01:00'})", "timezone"),
        ("localtime({hour: 1, minut: 2})", "minut"),
        ("localtime({hour: 1, timezone: '+01:00'})", "timezone"),
        ("time({hour: 1, tz: '+01:00'})", "tz"),
        (
            "localdatetime({year: 2020, hour: 1, timezone: '+01:00'})",
            "timezone",
        ),
        (
            "datetime({year: 2020, month: 1, day: 1, tz: 'Europe/Paris'})",
            "tz",
        ),
        ("duration({dayz: 1})", "dayz"),
        ("duration({days: 1, year: 1})", "year"),
        ("date.truncate('month', date('2020-05-17'), {dy: 3})", "dy"),
        (
            "localtime.truncate('hour', localtime('10:20:30'), {timezone: '+01:00'})",
            "timezone",
        ),
        (
            "datetime.truncate('day', datetime('2020-05-17T10:20:30Z'), {hours: 2})",
            "hours",
        ),
    ] {
        refused(&db, expr, key).await;
    }
    Ok(())
}

#[tokio::test]
async fn a_truncate_adjustment_must_be_a_map() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = ret(&db, "date.truncate('month', date('2020-05-17'), 3)")
        .await
        .expect_err("a non-map adjustment must be refused, not dropped");
    assert!(text(&err).contains("map"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn point_refuses_keys_it_does_not_read() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, key) in [
        ("point({x: 1, y: 2, crs: 'wgs-84'})", "crs"),
        (
            "point({latitude: 1, longitude: 2, crs: 'cartesian'})",
            "crs",
        ),
        ("point({x: 1, y: 2, srid: 4326})", "srid"),
        ("point({latitude: 1, longitude: 2, height: 3})", "height"),
        ("point({latitude: 1, longitude: 2, z: 3})", "z"),
        ("point({latitude: 1, longitude: 2, x: 3})", "x"),
        ("point({x: 1, y: 2, w: 3})", "w"),
    ] {
        refused(&db, expr, key).await;
    }
    Ok(())
}

#[tokio::test]
async fn a_crs_or_srid_naming_the_built_point_is_honoured() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, crs) in [
        ("point({x: 1, y: 2, crs: 'cartesian'})", "Cartesian"),
        ("point({x: 1, y: 2, srid: 7203})", "Cartesian"),
        (
            "point({x: 1, y: 2, z: 3, crs: 'Cartesian-3D'})",
            "Cartesian-3D",
        ),
        ("point({x: 1, y: 2, z: 3, srid: 9157})", "Cartesian-3D"),
        ("point({latitude: 1, longitude: 2, crs: 'WGS-84'})", "WGS84"),
        ("point({latitude: 1, longitude: 2, srid: 4326})", "WGS84"),
    ] {
        let v = ret(&db, &format!("{expr}.crs")).await?;
        assert_eq!(v, Value::String(crs.into()), "{expr}");
    }
    Ok(())
}

#[tokio::test]
async fn the_documented_keys_still_build() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, want) in [
        (
            "toString(date({year: 2020, month: 3, day: 4}))",
            "2020-03-04",
        ),
        (
            "toString(date({year: 2020, week: 2, dayOfWeek: 3}))",
            "2020-01-08",
        ),
        (
            "toString(localtime({hour: 1, minute: 2, second: 3, millisecond: 4}))",
            "01:02:03.004",
        ),
        (
            "toString(time({hour: 1, timezone: '+01:00'}))",
            "01:00+01:00",
        ),
        ("toString(duration({days: 1, hours: 2}))", "P1DT2H"),
        (
            "toString(date.truncate('month', date('2020-05-17'), {day: 3}))",
            "2020-05-03",
        ),
    ] {
        let v = ret(&db, expr).await?;
        assert_eq!(v, Value::String(want.into()), "{expr}");
    }
    Ok(())
}
