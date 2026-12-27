// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Temporal constructor maps take only the component combinations openCypher
//! allows.
//!
//! The openCypher temporal proposal: omitted components take their minimal
//! value, but "it is however not permitted to omit a value of higher
//! significance than one that has been specified", and a date is given by one
//! set of components (calendar, week, ordinal; the TCK adds quarter). Before,
//! `date({year: 2020, day: 5})` built 2020-01-05, `date({year: 2020, month:
//! 3, week: 10})` built the week date and dropped `month`, and
//! `localtime({minute: 5})` built 00:05. Each is refused now, naming the key.

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

use super::text;

async fn ret(db: &Uni, expr: &str) -> uni_db::Result<Value> {
    let rows = db.session().query(&format!("RETURN {expr} AS v")).await?;
    Ok(rows.rows()[0].value("v").cloned().unwrap_or(Value::Null))
}

async fn refused(db: &Uni, expr: &str, key: &str) {
    let got = ret(db, expr).await;
    let err = match got {
        Ok(v) => panic!("{expr}: a forbidden combination must be refused, got {v:?}"),
        Err(e) => e,
    };
    assert!(
        matches!(err, UniError::InvalidArgument { .. }),
        "{expr}: expected InvalidArgument, got {err:?}"
    );
    assert!(text(&err).contains(key), "{expr}: {}", text(&err));
}

#[tokio::test]
async fn a_smaller_component_without_its_larger_one_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, key) in [
        ("date({year: 2020, day: 5})", "day"),
        ("date({year: 2020, dayOfWeek: 3})", "dayOfWeek"),
        ("date({year: 2020, dayOfQuarter: 3})", "dayOfQuarter"),
        ("localtime({minute: 5})", "minute"),
        ("localtime({hour: 1, second: 5})", "second"),
        ("time({hour: 1, minute: 2, millisecond: 5})", "millisecond"),
        ("time({hour: 1, nanosecond: 5})", "nanosecond"),
        (
            "localdatetime({year: 2020, month: 1, day: 1, minute: 5})",
            "minute",
        ),
        (
            "datetime({year: 2020, month: 1, day: 1, second: 5})",
            "second",
        ),
        ("localdatetime({year: 2020, month: 2, hour: 1})", "hour"),
        ("datetime({year: 2020, hour: 1})", "hour"),
        (
            "localdatetime({year: 2020, week: 3, minute: 0, hour: 1})",
            "hour",
        ),
        // With a projected date the date part is whole, but a time part
        // still needs its larger components.
        (
            "localdatetime({date: date('2020-01-01'), minute: 5})",
            "minute",
        ),
    ] {
        refused(&db, expr, key).await;
    }
    Ok(())
}

#[tokio::test]
async fn two_date_forms_in_one_map_are_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, key) in [
        ("date({year: 2020, month: 3, week: 10})", "week"),
        ("date({year: 2020, day: 3, ordinalDay: 10})", "ordinalDay"),
        ("date({year: 2020, quarter: 2, dayOfWeek: 1})", "quarter"),
        (
            "localdatetime({year: 2020, week: 1, dayOfWeek: 1, ordinalDay: 3})",
            "ordinalDay",
        ),
        // A projected date supplies the missing components but does not make
        // two forms one.
        (
            "date({date: date('2020-05-17'), month: 2, week: 3})",
            "week",
        ),
        (
            "date({date: date('2020-05-17'), weekYear: 2019, year: 2018, week: 3})",
            "weekYear",
        ),
        (
            "date({date: date('2020-05-17'), weekYear: 2019})",
            "weekYear",
        ),
    ] {
        refused(&db, expr, key).await;
    }
    Ok(())
}

#[tokio::test]
async fn the_allowed_combinations_still_build() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expr, want) in [
        ("date({year: 1984})", "1984-01-01"),
        ("date({year: 1984, month: 10})", "1984-10-01"),
        ("date({year: 1984, week: 10})", "1984-03-05"),
        ("date({year: 1984, quarter: 3})", "1984-07-01"),
        ("date({year: 1984, ordinalDay: 202})", "1984-07-20"),
        ("date({date: date('1984-11-11'), day: 28})", "1984-11-28"),
        ("date({date: date('1984-11-11'), week: 1})", "1984-01-08"),
        // Beside `week`, `year` is the week-based year (it was dropped when
        // projecting a date).
        (
            "date({date: date('1984-11-11'), year: 1990, week: 1})",
            "1990-01-07",
        ),
        ("localtime({hour: 12})", "12:00"),
        (
            "localtime({hour: 12, minute: 31, second: 14, millisecond: 1, microsecond: 2, nanosecond: 3})",
            "12:31:14.001002003",
        ),
        (
            "localtime({time: localtime('12:31:14'), nanosecond: 5})",
            "12:31:14.000000005",
        ),
        ("localdatetime({year: 1984})", "1984-01-01T00:00"),
        (
            "localdatetime({year: 1984, ordinalDay: 202, hour: 12})",
            "1984-07-20T12:00",
        ),
        (
            "localdatetime({date: date('1984-10-11'), hour: 12})",
            "1984-10-11T12:00",
        ),
    ] {
        let got = ret(&db, expr).await?;
        assert_eq!(got.to_string(), want, "{expr}");
    }
    Ok(())
}
