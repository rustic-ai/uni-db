// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! One rule for equality, equivalence, comparison, order, truth and functions,
//! whichever engine evaluates it.
//!
//! Every expected value comes from openCypher: "OC9" is
//! `crates/uni-query/docs/openCypher9.pdf`, cited by printed page, and the
//! other names are TCK features under `crates/uni-tck/tck/features`. None is
//! copied from what an engine answers.
//!
//! # Rows that fail today
//!
//! `known_failures.txt` lists each cell that gives another answer, as
//! `package | design row | table | case | route | carrier`. A cell that fails
//! and is not listed fails the test, and so does a listed cell that passes or
//! no longer exists: whoever repairs one removes its line. A failing test
//! prints the lines to add and to remove.

// Rust guideline compliant

mod arguments;
mod check;
mod equality;
mod expression_identity;
mod functions;
mod kernels;
mod one_evaluator;
mod order;
mod truth;
mod windows;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use futures::FutureExt;
use uni_db::locy::{CommandResult, LocyConfig};
use uni_db::{Session, Uni, UniConfig, Value};

const KNOWN: &str = include_str!("known_failures.txt");

/// What a cell answered: a value, or an error's text.
type Answer = std::result::Result<Value, String>;

/// What openCypher says a cell answers.
#[derive(Clone, Debug)]
enum Expect {
    Is(Value),
    Error,
    /// The refusal of a function that does not exist.
    UnknownFunction,
}

impl Expect {
    /// A three-valued truth.
    fn truth(t: Option<bool>) -> Self {
        Expect::Is(t.map_or(Value::Null, Value::Bool))
    }

    fn count(n: i64) -> Self {
        Expect::Is(Value::Int(n))
    }

    /// Whether `answer` is the expected one. A panic, a timeout and a plan that
    /// does not exist are never the expected error.
    fn met_by(&self, answer: &Answer) -> bool {
        match (self, answer) {
            (Expect::Is(v), Ok(w)) => canon(v) == canon(w),
            (Expect::Error, Err(e)) => ![
                "panicked",
                "timed out",
                "nsupported",
                "not supported",
                "nternal",
                "nknown function",
                // A literal the parser refused, not its use.
                "value too large",
            ]
            .iter()
            .any(|other| e.contains(other)),
            (Expect::UnknownFunction, Err(e)) => e.contains("nknown function"),
            _ => false,
        }
    }
}

/// A value's text with map keys sorted and one spelling of NaN. Integers and
/// floats stay apart, and so do the two zeros.
fn canon(value: &Value) -> String {
    match value {
        Value::Map(map) => {
            let entries: BTreeMap<_, _> = map.iter().map(|(k, v)| (k, canon(v))).collect();
            format!("{entries:?}")
        }
        Value::List(items) => format!("{:?}", items.iter().map(canon).collect::<Vec<_>>()),
        Value::Float(f) if f.is_nan() => "NaN".to_string(),
        other => format!("{other:?}"),
    }
}

tokio::task_local! {
    /// Set while a table runs over flushed values: [`commit`] then flushes.
    static FLUSHED: ();
}

fn is_flushed() -> bool {
    FLUSHED.try_with(|()| ()).is_ok()
}

/// The carriers of a value that is a property of a stored row.
const STORED: [&str; 4] = [
    "declared",
    "property",
    "schemaless",
    "schemaless against literal",
];

/// Whether this run has no cells for `carrier`: a flush changes stored values
/// only.
fn skips(carrier: &str) -> bool {
    is_flushed() && !STORED.contains(&carrier)
}

/// Runs a table over unflushed values, then over the same ones flushed.
///
/// The second run holds only the cells of stored values, whose carriers it
/// calls `.. flushed`.
async fn unflushed_and_flushed(run: impl AsyncFn() -> Result<Sheet>) -> Result<()> {
    let mut sheet = run().await?;
    let flushed = FLUSHED.scope((), run()).await?;
    anyhow::ensure!(!flushed.seen.is_empty(), "no cell of a flushed value");
    sheet.seen.extend(flushed.seen);
    sheet.failed.extend(flushed.failed);
    sheet.finish()
}

/// A database that flushes only when told to.
///
/// One that also flushes on a timer has flushed a slow test's values half way
/// through, and a carrier of unflushed values is then none.
async fn database() -> Result<Uni> {
    let config = UniConfig {
        auto_flush_interval: None,
        ..UniConfig::default()
    };
    Ok(Uni::in_memory().config(config).build().await?)
}

/// The cells of one table, and which of them failed.
struct Sheet {
    table: &'static str,
    seen: BTreeSet<String>,
    /// The line of each failed cell, with the answer it gave.
    failed: BTreeMap<String, String>,
}

/// Where a cell belongs: the package that repairs it and its design row.
#[derive(Clone, Copy)]
struct Owner(&'static str, &'static str);

impl Sheet {
    fn new(table: &'static str) -> Self {
        Self {
            table,
            seen: BTreeSet::new(),
            failed: BTreeMap::new(),
        }
    }

    /// Records the answer of one cell.
    fn cell(
        &mut self,
        owner: Owner,
        case: &str,
        route: &str,
        carrier: &str,
        expect: &Expect,
        answer: &Answer,
    ) {
        if skips(carrier) {
            return;
        }
        let stage = if is_flushed() { " flushed" } else { "" };
        // A test's output does not keep tabs.
        let case: String = case
            .chars()
            .map(|c| match c {
                ' '..='~' => c.to_string(),
                _ => c.escape_unicode().to_string(),
            })
            .collect();
        let id = format!("{} | {case} | {route} | {carrier}{stage}", self.table);
        assert!(self.seen.insert(id.clone()), "two cells named {id}");
        if !expect.met_by(answer) {
            let got = match answer {
                Ok(v) => canon(v),
                Err(e) => format!("error {}", e.lines().next().unwrap_or_default()),
            };
            self.failed.insert(
                format!("{} | {} | {id}", owner.0, owner.1),
                format!("{got}, expected {expect:?}"),
            );
        }
    }

    /// Compares the failed cells with the list.
    fn finish(self) -> Result<()> {
        // Every case has its cells in one table, so a line belongs to it by
        // its third column.
        let known: BTreeSet<&str> = KNOWN
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .filter(|l| l.split(" | ").nth(2) == Some(self.table))
            .collect();
        let mut report = String::new();
        for (line, got) in &self.failed {
            if !known.contains(line.as_str()) {
                report += &format!("NEW {line} => {got}\n");
            }
        }
        for line in &known {
            if !self.failed.contains_key(*line) {
                report += &format!("FIXED {line}\n");
            }
        }
        anyhow::ensure!(
            report.is_empty(),
            "{}: {} cells, {} failed, {} listed. NEW lines are failures the list does not \
             have, FIXED lines are listed and do not fail:\n{report}",
            self.table,
            self.seen.len(),
            self.failed.len(),
            known.len()
        );
        Ok(())
    }
}

/// No line of the list is written twice or names an unknown table.
#[test]
fn the_list_of_known_failures_is_well_formed() {
    let mut seen = BTreeSet::new();
    for line in KNOWN
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let columns: Vec<_> = line.split(" | ").collect();
        assert_eq!(columns.len(), 6, "{line}");
        assert!(
            ["B2", "B3", "B4a", "B4b", "unplanned"].contains(&columns[0]),
            "{line}"
        );
        assert!(
            ["equality", "order", "truth", "functions"].contains(&columns[2]),
            "{line}"
        );
        assert!(seen.insert(line), "twice: {line}");
    }
}

/// Runs `cell`, turning a panic into an error that never counts as expected.
async fn guarded(cell: impl Future<Output = Answer>) -> Answer {
    std::panic::AssertUnwindSafe(cell)
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| {
            let text = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_default();
            Err(format!("panicked: {text}"))
        })
}

type Params = HashMap<String, Value>;

/// The rows of a query, each as its first column.
async fn column(session: &Session, cypher: &str, params: &Params) -> Result<Vec<Value>, String> {
    let mut query = session.query_with(cypher);
    for (k, v) in params {
        query = query.param(k, v.clone());
    }
    let result = query.fetch_all().await.map_err(|e| format!("{e:#}"))?;
    Ok(result
        .rows()
        .iter()
        .map(|r| r.values().first().cloned().unwrap_or(Value::Null))
        .collect())
}

/// The one cell of a query.
async fn ask(session: &Session, cypher: &str, params: &Params) -> Answer {
    guarded(async {
        match column(session, cypher, params).await?.as_slice() {
            [v] => Ok(v.clone()),
            rows => Err(format!("one row expected, got {rows:?}")),
        }
    })
    .await
}

/// Runs `write` and then `read` in one transaction that is rolled back.
async fn ask_after(session: &Session, write: &str, read: &str, params: &Params) -> Answer {
    guarded(async {
        let tx = session.tx().await.map_err(|e| format!("{e:#}"))?;
        let mut statement = tx.execute_with(write);
        for (k, v) in params {
            statement = statement.param(k, v.clone());
        }
        statement.run().await.map_err(|e| format!("{e:#}"))?;
        let result = tx.query(read).await.map_err(|e| format!("{e:#}"))?;
        match result.rows() {
            [row] => Ok(row.values()[0].clone()),
            rows => Err(format!("one row expected, got {}", rows.len())),
        }
    })
    .await
}

/// The rows of the last `QUERY` of a Locy program.
async fn locy(
    session: &Session,
    program: &str,
    params: &Params,
) -> std::result::Result<Vec<HashMap<String, Value>>, String> {
    let mut builder = session.locy_with(program).with_config(LocyConfig {
        timeout: Some(Duration::from_secs(60)),
        ..Default::default()
    });
    for (k, v) in params {
        builder = builder.param(k, v.clone());
    }
    let result = builder.run().await.map_err(|e| format!("{e:#}"))?;
    match result.command_results.last() {
        Some(CommandResult::Query(rows)) => Ok(rows
            .iter()
            .map(|r| r.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .collect()),
        other => Err(format!("a QUERY result expected, got {other:?}")),
    }
}

/// How many rows the last `QUERY` of a Locy program gives.
async fn locy_count(session: &Session, program: &str, params: &Params) -> Answer {
    guarded(async {
        let rows = locy(session, program, params).await?;
        Ok(Value::Int(rows.len() as i64))
    })
    .await
}

/// Column `v` of the one row of a Locy program's last `QUERY`.
async fn locy_ask(session: &Session, program: &str, params: &Params) -> Answer {
    guarded(async {
        match locy(session, program, params).await?.as_slice() {
            [row] => Ok(row.get("v").cloned().unwrap_or(Value::Null)),
            rows => Err(format!("one row expected, got {}", rows.len())),
        }
    })
    .await
}

/// Whether an undeclared property refuses the value: a map, or a list of lists
/// or maps, as openCypher has it (Set1 \[10\]).
fn needs_declaration(value: &Value) -> bool {
    match value {
        Value::Map(_) => true,
        Value::List(items) => items
            .iter()
            .any(|v| matches!(v, Value::Map(_) | Value::List(_))),
        _ => false,
    }
}

/// The value of a constant expression.
async fn eval(db: &Uni, expr: &str) -> Result<Value> {
    ask(
        &db.session(),
        &format!("RETURN {expr} AS v"),
        &Params::new(),
    )
    .await
    .map_err(|e| anyhow::anyhow!("{expr}: {e}"))
}

async fn commit(db: &Uni, cypher: &str, params: &Params) -> Result<()> {
    let tx = db.session().tx().await?;
    let mut statement = tx.execute_with(cypher);
    for (k, v) in params {
        statement = statement.param(k, v.clone());
    }
    use anyhow::Context as _;
    statement.run().await.with_context(|| cypher.to_string())?;
    tx.commit().await?;
    if is_flushed() {
        db.flush().await?;
    }
    Ok(())
}
