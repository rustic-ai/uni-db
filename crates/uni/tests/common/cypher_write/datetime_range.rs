// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `datetime` no declared property can hold is refused when it is written.
//!
//! A declared `DATETIME` or `TIMESTAMP` property stores nanoseconds since 1970
//! in 64 bits: 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z.
//! A value outside is carried as text, which such a column cannot hold: the
//! commit succeeded, a nullable property then read NULL, and a required one
//! failed every flush, after which the label could not be read. Every route
//! now refuses it, naming the property, the value and the range. A store whose
//! WAL already holds such a commit still opens.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use uni_common::core::id::{Eid, Vid};
use uni_db::api::bulk::EdgeData;
use uni_db::api::fork_diff::PromotePattern;
use uni_db::{DataType, Transaction, Uni, UniConfig, UniError, Value};
use uni_store::runtime::wal::{Mutation, WriteAheadLog};

const LOWEST: &str = "1677-09-21T00:12:43.145224192Z";
const HIGHEST: &str = "2262-04-11T23:47:16.854775807Z";

/// Out-of-range values as a statement gives them, one a constructor's result
/// each way and one the text itself.
const VALUES: [&str; 5] = [
    "datetime('1600-01-01T00:00:00Z')",
    "datetime('2300-01-01T00:00:00+01:00')",
    "localdatetime('1600-01-01T00:00:00')",
    "localdatetime('2300-01-01T00:00:00')",
    "'1600-01-01T00:00:00Z'",
];

const VERTEX_ROUTES: [&str; 13] = [
    "CREATE literal",
    "CREATE",
    "UNWIND CREATE",
    "MERGE",
    "MERGE ON CREATE",
    "MERGE ON MATCH",
    "SET",
    "SET +=",
    "SET label",
    "DERIVE",
    "batch",
    "bulk",
    "appender",
];
const EDGE_ROUTES: [&str; 7] = [
    "CREATE literal",
    "CREATE",
    "MERGE",
    "SET",
    "DERIVE",
    "batch",
    "bulk",
];

fn props(v: &Value) -> HashMap<String, Value> {
    HashMap::from([
        ("name".to_owned(), Value::String("new".into())),
        ("at".to_owned(), v.clone()),
    ])
}

/// `Event` and the edge type `AT`, each with `at`; `Plain` declares nothing.
async fn declare(db: &Uni, data_type: &DataType, nullable: bool) -> Result<()> {
    let mut schema = db.schema();
    let mut label = schema
        .label("Event")
        .property_nullable("name", DataType::String);
    label = if nullable {
        label.property_nullable("at", data_type.clone())
    } else {
        label.property("at", data_type.clone())
    };
    schema = label.done();
    let mut edge = schema
        .label("Plain")
        .done()
        .edge_type("AT", &[], &[])
        .property_nullable("name", DataType::String);
    edge = if nullable {
        edge.property_nullable("at", data_type.clone())
    } else {
        edge.property("at", data_type.clone())
    };
    edge.done().apply().await?;
    let tx = db.session().tx().await?;
    let ok = "datetime('2000-01-01T00:00:00Z')";
    tx.execute(&format!(
        "CREATE (p:Plain {{name: 'p'}}), (:Event {{name: 'old', at: {ok}}}), \
         (p)-[:AT {{name: 'old', at: {ok}}}]->(p)"
    ))
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn vertex(tx: &Transaction, route: &str, text: &str, v: &Value) -> Result<(), UniError> {
    let cypher = |statement: &'static str| {
        let v = v.clone();
        async move {
            tx.execute_with(statement)
                .param("v", v)
                .run()
                .await
                .map(drop)
        }
    };
    match route {
        "CREATE literal" => tx
            .execute(&format!("CREATE (:Event {{name: 'new', at: {text}}})"))
            .await
            .map(drop),
        "CREATE" => cypher("CREATE (:Event {name: 'new', at: $v})").await,
        "UNWIND CREATE" => cypher("UNWIND [$v] AS v CREATE (:Event {name: 'new', at: v})").await,
        "MERGE" => cypher("MERGE (:Event {name: 'new', at: $v})").await,
        "MERGE ON CREATE" => cypher("MERGE (e:Event {name: 'new'}) ON CREATE SET e.at = $v").await,
        "MERGE ON MATCH" => cypher("MERGE (e:Event {name: 'old'}) ON MATCH SET e.at = $v").await,
        "SET" => cypher("MATCH (e:Event {name: 'old'}) SET e.at = $v").await,
        "SET +=" => cypher("MATCH (e:Event {name: 'old'}) SET e += {at: $v}").await,
        "SET label" => {
            cypher("CREATE (:Plain {name: 'new', at: $v})").await?;
            cypher("MATCH (e:Plain {name: 'new'}) SET e:Event").await
        }
        "DERIVE" => {
            cypher("CREATE (:Plain {name: 'new', at: $v})").await?;
            tx.locy(
                "CREATE RULE mk AS MATCH (s:Plain {name: 'new'}) \
                 DERIVE (NEW n:Event {name: 'new', at: s.at})<-[:FROM]-(s)\nDERIVE mk",
            )
            .await
            .map(drop)
        }
        "batch" => tx
            .bulk_insert_vertices("Event", vec![props(v)])
            .await
            .map(drop),
        "bulk" => {
            let mut bulk = tx.bulk_writer().build()?;
            let done = bulk
                .insert_vertices("Event", vec![props(v)])
                .await
                .map(drop);
            bulk.abort().await?;
            done.map_err(typed)
        }
        "appender" => {
            let mut appender = tx.appender("Event").batch_size(1).build()?;
            let done = appender.append(props(v)).await.map(drop);
            appender.abort().await?;
            done
        }
        other => unreachable!("{other}"),
    }
}

async fn edge(tx: &Transaction, route: &str, text: &str, v: &Value) -> Result<(), UniError> {
    let cypher = |statement: &'static str| {
        let v = v.clone();
        async move {
            tx.execute_with(statement)
                .param("v", v)
                .run()
                .await
                .map(drop)
        }
    };
    let plain = || async {
        let found = tx.query("MATCH (p:Plain) RETURN id(p) AS v").await?;
        found.rows()[0].get::<i64>("v").map(|v| Vid::new(v as u64))
    };
    match route {
        "CREATE literal" => tx
            .execute(&format!(
                "MATCH (p:Plain) CREATE (p)-[:AT {{name: 'new', at: {text}}}]->(p)"
            ))
            .await
            .map(drop),
        "CREATE" => cypher("MATCH (p:Plain) CREATE (p)-[:AT {name: 'new', at: $v}]->(p)").await,
        "MERGE" => cypher("MATCH (p:Plain) MERGE (p)-[:AT {name: 'new', at: $v}]->(p)").await,
        "SET" => cypher("MATCH ()-[r:AT]->() SET r.at = $v").await,
        "DERIVE" => {
            cypher("CREATE (:Plain {name: 'new', at: $v})").await?;
            tx.locy(
                "CREATE RULE mk AS MATCH (s:Plain {name: 'new'}) \
                 DERIVE (s)-[:AT {name: 'new', at: s.at}]->(s)\nDERIVE mk",
            )
            .await
            .map(drop)
        }
        "batch" => {
            let p = plain().await?;
            tx.bulk_insert_edges("AT", vec![(p, p, props(v))])
                .await
                .map(drop)
        }
        "bulk" => {
            let p = plain().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let done = bulk
                .insert_edges("AT", vec![EdgeData::new(p, p, props(v))])
                .await
                .map(drop);
            bulk.abort().await?;
            done.map_err(typed)
        }
        other => unreachable!("{other}"),
    }
}

/// The error a bulk load's `anyhow::Error` carries.
fn typed(e: anyhow::Error) -> UniError {
    e.downcast().unwrap_or_else(UniError::Internal)
}

/// What is wrong with `outcome` as the refusal of an out-of-range value.
fn problem(outcome: Result<(), UniError>, year: &str) -> Option<String> {
    let error = match outcome {
        Ok(()) => return Some("accepted".to_owned()),
        Err(e) => e,
    };
    let text = error.to_string();
    let named = [
        "'at'",
        year,
        "1677-09-21T00:12:43.145224192Z",
        "2262-04-11T23:47:16.854775807Z",
    ]
    .into_iter()
    .all(|part| text.contains(part));
    (!matches!(error, UniError::Type { .. }) || !named).then(|| format!("{error:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_route_refuses_a_datetime_out_of_range() -> Result<()> {
    let mut wrong = Vec::new();
    for data_type in [DataType::DateTime, DataType::Timestamp] {
        for nullable in [true, false] {
            let db = Uni::in_memory().build().await?;
            declare(&db, &data_type, nullable).await?;
            for text in VALUES {
                let year = if text.contains("1600") {
                    "1600"
                } else {
                    "2300"
                };
                let v = db
                    .session()
                    .query(&format!("RETURN {text} AS v"))
                    .await?
                    .rows()[0]
                    .value("v")
                    .cloned()
                    .expect("one value");
                let routes = VERTEX_ROUTES
                    .iter()
                    .map(|r| (false, *r))
                    .chain(EDGE_ROUTES.iter().map(|r| (true, *r)));
                for (is_edge, route) in routes {
                    let tx = db.session().tx().await?;
                    let outcome = if is_edge {
                        edge(&tx, route, text, &v).await
                    } else {
                        vertex(&tx, route, text, &v).await
                    };
                    tx.rollback();
                    if let Some(p) = problem(outcome, year) {
                        let what = if is_edge { "edge" } else { "vertex" };
                        wrong.push(format!(
                            "{data_type:?} nullable={nullable} {what} {route} {text}: {p}"
                        ));
                    }
                }
            }
            // The refusals left nothing behind and the store still flushes.
            db.flush().await?;
            let left = db
                .session()
                .query("MATCH (e:Event) RETURN toString(e.at) AS at")
                .await?;
            anyhow::ensure!(left.len() == 1, "{} rows left", left.len());
            assert_eq!(left.rows()[0].get::<String>("at")?, "2000-01-01T00:00Z");
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[tokio::test]
async fn copy_refuses_a_datetime_out_of_range() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Uni::in_memory().build().await?;
    declare(&db, &DataType::DateTime, true).await?;
    let id = db
        .session()
        .query("MATCH (p:Plain) RETURN id(p) AS v")
        .await?
        .rows()[0]
        .get::<i64>("v")?;
    let nodes = dir.path().join("events.csv");
    std::fs::write(&nodes, "name,at\nnew,1600-01-01T00:00:00Z\n")?;
    let edges = dir.path().join("at.csv");
    std::fs::write(
        &edges,
        format!("src,dst,name,at\n{id},{id},new,1600-01-01T00:00:00Z\n"),
    )?;
    for (target, file) in [("Event", &nodes), ("AT", &edges)] {
        let tx = db.session().tx().await?;
        let outcome = tx
            .execute(&format!(
                "COPY {target} FROM '{}'",
                crate::paths::slashed(&file)
            ))
            .await
            .map(drop);
        tx.rollback();
        assert_eq!(problem(outcome, "1600"), None, "COPY {target}");
    }
    Ok(())
}

/// Out of range inside a declared list or map, and in a DDL default.
#[tokio::test]
async fn a_nested_or_default_datetime_out_of_range_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Log")
        .property_nullable("at", DataType::List(Box::new(DataType::DateTime)))
        .done()
        .label("Named")
        .property_nullable(
            "at",
            DataType::Map(Box::new(DataType::String), Box::new(DataType::DateTime)),
        )
        .done()
        .apply()
        .await?;
    for statement in [
        "CREATE (:Log {at: [datetime(), datetime('1600-01-01T00:00:00Z')]})",
        "CREATE (:Named {at: {a: datetime('1600-01-01T00:00:00Z')}})",
    ] {
        let tx = db.session().tx().await?;
        let outcome = tx.execute(statement).await.map(drop);
        tx.rollback();
        assert_eq!(problem(outcome, "1600"), None, "{statement}");
    }
    let tx = db.session().tx().await?;
    let error = tx
        .execute("CREATE LABEL D (at DATETIME DEFAULT datetime('1600-01-01T00:00:00Z'))")
        .await
        .map(drop)
        .expect_err("a default the type cannot hold");
    assert!(error.to_string().contains("1600"), "{error}");
    tx.rollback();
    Ok(())
}

/// Text a schemaless row keeps is refused by the declaration that would lose it.
#[tokio::test]
async fn declaring_over_a_datetime_out_of_range_is_refused() -> Result<()> {
    for flushed in [false, true] {
        let db = Uni::in_memory().build().await?;
        let s = db.session();
        let tx = s.tx().await?;
        tx.execute("CREATE (:Free {at: datetime('1600-01-01T00:00:00Z')})")
            .await?;
        tx.commit().await?;
        if flushed {
            db.flush().await?;
        }
        let error = db
            .schema()
            .label("Free")
            .property_nullable("at", DataType::DateTime)
            .done()
            .apply()
            .await
            .expect_err("the declaration would lose the value");
        assert!(
            matches!(error, UniError::DeclaredTypeConflict { .. }),
            "{error:?}"
        );
        // Undeclared, it stays the text it was.
        let kept = s.query("MATCH (f:Free) RETURN f.at AS at").await?;
        assert_eq!(
            kept.rows()[0].value("at"),
            Some(&Value::String("1600-01-01T00:00Z".into())),
            "flushed={flushed}"
        );
    }
    Ok(())
}

/// A declaration that lands while a transaction holding such a text is open.
#[tokio::test]
async fn a_declaration_during_the_transaction_refuses_the_commit() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Late {at: datetime('1600-01-01T00:00:00Z')})")
        .await?;
    db.schema()
        .label("Late")
        .property_nullable("at", DataType::DateTime)
        .done()
        .apply()
        .await?;
    let error = tx.commit().await.expect_err("the commit would lose it");
    assert!(error.to_string().contains("1600"), "{error:?}");
    let left = db.session().query("MATCH (l:Late) RETURN l").await?;
    assert_eq!(left.len(), 0);
    Ok(())
}

/// A fork holds the text on an undeclared label; primary declares it later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_refuses_a_datetime_out_of_range() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Other {n: 1})").await?;
    tx.commit().await?;
    {
        let fork = session.fork("old").await?;
        let tx = fork.tx().await?;
        tx.execute("CREATE (:Doc {name: 'd', at: datetime('1600-01-01T00:00:00Z')})")
            .await?;
        tx.commit().await?;
        fork.flush().await?;
    }
    db.schema()
        .label("Doc")
        .property_nullable("name", DataType::String)
        .property_nullable("at", DataType::DateTime)
        .done()
        .apply()
        .await?;
    let outcome = db
        .promote_from_fork("old", &[PromotePattern::label("Doc")])
        .await;
    let error = match outcome {
        Err(e) => e.to_string(),
        Ok(report) => panic!("promoted: {report:?}"),
    };
    assert!(error.contains("1600"), "{error}");
    let left = db.session().query("MATCH (d:Doc) RETURN d").await?;
    assert_eq!(left.len(), 0, "nothing promoted");
    Ok(())
}

/// Both ends of the range, with offsets whose local time lies outside it, and
/// dates far outside, are stored and read back.
#[tokio::test]
async fn the_whole_range_and_wider_dates_are_stored() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8").to_owned();
    let offset_high = "2262-04-12T00:47:16+01:00";
    let offset_low = "1677-09-20T23:12:44-01:00";
    let datetimes = [LOWEST, HIGHEST, offset_high, offset_low];
    let dates = ["0001-01-01", "1600-01-01", "2300-01-01", "9999-12-31"];
    {
        let db = Uni::open(&path).build().await?;
        db.schema()
            .label("T")
            .property_nullable("i", DataType::Int64)
            .property_nullable("at", DataType::DateTime)
            .property_nullable("day", DataType::Date)
            .done()
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        for (i, (at, day)) in datetimes.iter().zip(dates).enumerate() {
            tx.execute(&format!(
                "CREATE (:T {{i: {i}, at: datetime('{at}'), day: date('{day}')}})"
            ))
            .await?;
        }
        tx.commit().await?;
        check(&db, &datetimes, &dates).await?;
        db.flush().await?;
        check(&db, &datetimes, &dates).await?;
        db.shutdown().await?;
    }
    let db = Uni::open(&path).build().await?;
    check(&db, &datetimes, &dates).await?;

    async fn check(db: &Uni, datetimes: &[&str], dates: &[&str]) -> Result<()> {
        for (i, (at, day)) in datetimes.iter().zip(dates).enumerate() {
            let r = db
                .session()
                .query(&format!(
                    "MATCH (t:T {{i: {i}}}) RETURN t.at = datetime('{at}') AS same, \
                     toString(t.at) AS at, toString(t.day) AS day, \
                     t.day = date('{day}') AS same_day"
                ))
                .await?;
            let row = &r.rows()[0];
            assert!(row.get::<bool>("same")?, "{at}");
            assert_eq!(&row.get::<String>("at")?, at);
            assert!(row.get::<bool>("same_day")?, "{day}");
            assert_eq!(&row.get::<String>("day")?, day);
        }
        let ordered = db
            .session()
            .query("MATCH (t:T) RETURN toString(t.day) AS day ORDER BY t.day DESC")
            .await?;
        assert_eq!(ordered.rows()[0].get::<String>("day")?, "9999-12-31");
        Ok(())
    }
    Ok(())
}

/// The epoch constructors gave 1970-01-01 for an instant out of range.
#[tokio::test]
async fn epoch_constructors_keep_an_instant_out_of_range() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for call in [
        "datetime.fromepoch(-11676096000, 0)",
        "datetime.fromepochmillis(-11676096000000)",
        "datetime({epochSeconds: -11676096000})",
    ] {
        let r = db
            .session()
            .query(&format!("RETURN toString({call}) AS v"))
            .await?;
        assert_eq!(
            r.rows()[0].get::<String>("v")?,
            "1600-01-01T00:00Z",
            "{call}"
        );
    }
    Ok(())
}

/// An interval holds the times of day a datetime cannot, as documented.
#[tokio::test]
async fn an_interval_stores_years_no_datetime_can() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Era")
        .property_nullable("span", DataType::Btic)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Era {span: btic('1600')}), (:Era {span: btic('500 BCE')})")
        .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for literal in ["1600", "500 BCE"] {
            let r = db
                .session()
                .query(&format!(
                    "MATCH (e:Era) WHERE e.span = btic('{literal}') RETURN count(e) AS c"
                ))
                .await?;
            assert_eq!(
                r.rows()[0].get::<i64>("c")?,
                1,
                "{literal} flushed={flushed}"
            );
        }
    }
    Ok(())
}

/// An instant out of range compares as the instant it is, on either side.
#[tokio::test]
async fn a_datetime_out_of_range_compares_as_its_instant() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (left, right) in [
        (
            "datetime('1600-01-01T00:00:00Z')",
            "datetime('2000-01-01T00:00:00Z')",
        ),
        (
            "datetime('2000-01-01T00:00:00Z')",
            "datetime('2300-01-01T00:00:00Z')",
        ),
    ] {
        for (op, holds) in [("<", true), (">", false)] {
            let r = db
                .session()
                .query(&format!("RETURN {left} {op} {right} AS v"))
                .await?;
            assert_eq!(
                r.rows()[0].value("v"),
                Some(&Value::Bool(holds)),
                "{left} {op} {right}"
            );
        }
    }
    Ok(())
}

/// A `Timestamp` property takes text; none of it may be lost at the flush.
#[tokio::test]
async fn text_a_timestamp_cannot_read_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property_nullable("at", DataType::Timestamp)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    let outcome = tx.execute("CREATE (:T {at: 'hello'})").await;
    assert!(matches!(outcome, Err(UniError::Type { .. })), "{outcome:?}");
    tx.rollback();
    for text in [
        "2000-01-01T00:00:00Z",
        "2000-01-01T00:00",
        "2000-01-01T00:00:00.5+01:00",
    ] {
        let tx = db.session().tx().await?;
        tx.execute(&format!("CREATE (:T {{at: '{text}'}})")).await?;
        tx.commit().await?;
    }
    db.flush().await?;
    let r = db
        .session()
        .query("MATCH (t:T) WHERE t.at IS NOT NULL RETURN count(t) AS c")
        .await?;
    assert_eq!(r.rows()[0].get::<i64>("c")?, 3);
    Ok(())
}

/// Commits an earlier release left in the WAL: the store opens, the lost value
/// is NULL, a required property is recorded nullable, and flushes work.
#[tokio::test]
async fn a_wal_holding_a_datetime_out_of_range_still_opens() -> Result<()> {
    for data_type in [DataType::DateTime, DataType::Timestamp] {
        for nullable in [true, false] {
            replay(&data_type, nullable).await?;
        }
    }
    Ok(())
}

async fn replay(data_type: &DataType, nullable: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8").to_owned();
    let config = || UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    };
    let (plain, at) = {
        let db = Uni::open(&path).config(config()).build().await?;
        declare(&db, data_type, nullable).await?;
        db.flush().await?;
        let r = db
            .session()
            .query("MATCH (p:Plain) RETURN id(p) AS v")
            .await?;
        let at = db.schema_manager().schema().edge_type_id_by_name("AT");
        (r.rows()[0].get::<i64>("v")? as u64, at.expect("declared"))
    };
    {
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let wal = WriteAheadLog::new(store, ObjectStorePath::from("wal"));
        wal.initialize().await?;
        wal.ensure_lsn_above(1_000)?;
        let old = Value::String("1600-01-01T00:00Z".into());
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(10_000),
            properties: props(&old),
            labels: vec!["Event".to_owned()],
            created_at: None,
            updated_at: None,
        })?;
        wal.append(Mutation::InsertEdge {
            src_vid: Vid::new(plain),
            dst_vid: Vid::new(plain),
            edge_type: at,
            eid: Eid::new(10_000),
            version: 1_000_000,
            properties: props(&old),
            edge_type_name: Some("AT".to_owned()),
            created_at: None,
            updated_at: None,
        })?;
        wal.flush().await?;
    }
    let case = format!("{data_type:?} nullable={nullable}");
    for stage in ["replayed", "flushed", "reopened"] {
        let db = Uni::open(&path).config(config()).build().await?;
        if stage == "flushed" {
            db.flush().await?;
        }
        for pattern in ["(x:Event)", "()-[x:AT]->()"] {
            let r = db
                .session()
                .query(&format!(
                    "MATCH {pattern} RETURN x.name AS name, toString(x.at) AS at ORDER BY name"
                ))
                .await?;
            let seen: Vec<(String, Option<String>)> = r
                .rows()
                .iter()
                .map(|row| Ok((row.get("name")?, row.get("at")?)))
                .collect::<Result<_, UniError>>()?;
            assert_eq!(
                seen,
                [
                    ("new".to_owned(), None),
                    ("old".to_owned(), Some("2000-01-01T00:00Z".to_owned())),
                ],
                "{case} {stage} {pattern}"
            );
        }
        // An ordinary write still goes in, and a required property is still
        // required of it.
        let tx = db.session().tx().await?;
        let missing = tx.execute("CREATE (:Event {name: 'x'})").await;
        assert_eq!(missing.is_ok(), nullable, "{case} {stage}: {missing:?}");
        tx.rollback();
        db.shutdown().await?;
    }
    Ok(())
}

/// The batch API and the bulk writer take values that went through no
/// statement. One the declared type cannot hold is refused as a statement
/// refuses it; text a statement would convert is stored converted.
#[tokio::test]
async fn typed_writes_hold_a_value_to_its_declared_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property_nullable("n", DataType::Int64)
        .property_nullable("at", DataType::DateTime)
        .done()
        .apply()
        .await?;
    let row = |name: &str, v: Value| HashMap::from([(name.to_owned(), v)]);
    let text = |s: &str| Value::String(s.to_owned());
    let mut wrong = Vec::new();
    for (name, v) in [
        ("n", text("hello")),
        ("n", Value::Float(1.5)),
        ("at", text("hello")),
        ("at", text("1600-W10-1T00:00:00Z")),
        ("at", Value::Int(5)),
    ] {
        for route in ["batch", "bulk"] {
            let tx = db.session().tx().await?;
            let outcome = if route == "batch" {
                tx.bulk_insert_vertices("T", vec![row(name, v.clone())])
                    .await
                    .map(drop)
            } else {
                let mut bulk = tx.bulk_writer().build()?;
                let done = bulk.insert_vertices("T", vec![row(name, v.clone())]).await;
                bulk.abort().await?;
                done.map(drop).map_err(typed)
            };
            tx.rollback();
            match outcome {
                Err(UniError::Type { .. }) => {}
                other => wrong.push(format!("{route} {name} = {v:?}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("T", vec![row("at", text("2000-01-01T00:00:00Z"))])
        .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let r = db
            .session()
            .query("MATCH (t:T) RETURN t.at = datetime('2000-01-01T00:00:00Z') AS same")
            .await?;
        assert!(r.rows()[0].get::<bool>("same")?, "flushed={flushed}");
    }
    Ok(())
}
