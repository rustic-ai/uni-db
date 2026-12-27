// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! API-path differential (RFC 2026-12-19 section 6.2, defect class K3).
//!
//! Every metamorphic oracle in this suite compares variants of a query on
//! **one** API path, so a defect the whole path shares cancels out. Class K3
//! lives exactly there: planners and executors built from scratch at a
//! particular entry point (prepare, PROFILE, Locy, a subquery planner, a
//! read-only handle) lost part of the database's configuration, and only that
//! entry point answered wrong.
//!
//! This harness runs each case through every API path and compares:
//!
//! - **Oracle:** each path returns the same row multiset as the reference path
//!   (`Session::query_with(..).fetch_all()`), or the same error class. Rows are
//!   compared after [`canon`], which drops entity ids, so handles built from
//!   the same statements (on disk, after a crash) compare equal.
//! - **Declared differences:** a path that legitimately differs says so in
//!   [`declared`], with a reason, and is held to that declared behaviour
//!   instead (for example, a read-only path must refuse a write and leave the
//!   graph unchanged).
//! - **Writes** run on an isolated copy of the seed graph per path; the
//!   resulting graphs are compared as well as the returned rows.
//!
//! # Paths
//!
//! See [`Path`]. Two of them are not API entry points but planner
//! construction sites that a query reaches through every entry point: the
//! expression-subquery planners behind `COUNT {}` and `EXISTS {}`. A defect
//! there (a subquery planner without the plugin registry) is shared by every
//! API path, so the differential needs a path that plans the same body at top
//! level and in a subquery to see it.
//!
//! # Corpus
//!
//! - the K3 repros (catalog labels in subqueries, `LIMIT $k` / `SKIP $s` under
//!   prepare and PROFILE, parameters inside subquery bodies, writes);
//! - `querygen` output (`arb_case` and `arb_agg_case`, drawn from a fixed
//!   proptest seed).
//!
//! The TCK scenario queries are not included: each scenario carries its own
//! graph setup and expected-result table, which the cucumber harness owns;
//! replaying them per API path needs that harness's world model and is left to
//! a TCK-side runner.
//!
//! The PR set ([`tests::pr_differential`]) is the K3 repros plus 24 generated
//! cases. The nightly set ([`tests::nightly_differential`], `#[ignore]`d, run
//! by the nightly ignored-test sweep) draws 256.
//!
//! The read-only-after-crash path needs the crash harness, which exists only
//! with the `failpoints` feature (ci.yml's failpoints lane runs the `pr_` set
//! with it). Without the feature that path is skipped and the skip is printed.

// Rust guideline compliant

pub mod catalog;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use uni_db::{QueryResult, Session, Uni, UniConfig, UniError, Value};

use crate::metamorphic::seed::{PAD_NODES, SEED_STATEMENTS, apply_seed_schema};
use crate::querygen::render::render;

/// Every way a statement can reach the engine that the differential covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Path {
    /// `Session::query`, the plan-cache path. Not applicable to a case with
    /// parameters: it takes none (session parameters bind as
    /// `$session.<name>`).
    SessionQuery,
    /// `Session::query_with(..).fetch_all()`: the reference path. With the
    /// default configuration it runs through the session plan cache.
    QueryWith,
    /// `Session::query_with(..).timeout(..).fetch_all()`: a per-statement
    /// configuration bypasses the plan cache and plans afresh.
    QueryWithTimeout,
    /// `Session::query_with(..).cursor()`, drained.
    Cursor,
    /// `Transaction::query_with(..).fetch_all()`, then commit.
    TxCommit,
    /// `Transaction::query_with(..).fetch_all()`, then rollback.
    TxRollback,
    /// `Session::prepare` (or `Transaction::prepare` for a write), then
    /// `execute`.
    Prepared,
    /// `Session::query_with(..).profile()`, rows only; its embedded EXPLAIN's
    /// row estimate must also equal the standalone EXPLAIN's (#365).
    Profile,
    /// `Session::query_with(..).explain()`, which must succeed, then the query.
    ExplainThenQuery,
    /// A session pinned to a snapshot taken after seeding.
    Pinned,
    /// A fork with no changes.
    Fork,
    /// A `read_only()` reopen of an on-disk copy after a flush.
    ReadOnlyFlushed,
    /// A `read_only()` reopen of an on-disk copy whose last writes are only
    /// in the WAL: the writing process aborted after them.
    ReadOnlyCrashed,
    /// The read-only MATCH body as a Locy rule, `YIELD KEY` per column.
    Locy,
    /// [`Path::Locy`] on the read-only-after-crash handle.
    LocyReadOnlyCrashed,
    /// A count case's MATCH body as `RETURN COUNT { MATCH … } AS c`.
    CountSubquery,
    /// A count case's MATCH body as `RETURN EXISTS { MATCH … } AS c`.
    ExistsSubquery,
}

impl Path {
    /// Every path, in report order.
    pub const ALL: [Path; 17] = [
        Path::SessionQuery,
        Path::QueryWith,
        Path::QueryWithTimeout,
        Path::Cursor,
        Path::TxCommit,
        Path::TxRollback,
        Path::Prepared,
        Path::Profile,
        Path::ExplainThenQuery,
        Path::Pinned,
        Path::Fork,
        Path::ReadOnlyFlushed,
        Path::ReadOnlyCrashed,
        Path::Locy,
        Path::LocyReadOnlyCrashed,
        Path::CountSubquery,
        Path::ExistsSubquery,
    ];
}

/// One statement of the corpus.
#[derive(Clone, Debug)]
pub struct Case {
    /// A short name for reports.
    pub name: String,
    /// The statement.
    pub cypher: String,
    /// Its parameters.
    pub params: Vec<(String, Value)>,
    /// Whether it writes.
    pub writes: bool,
    /// For a pure `MATCH … [WHERE …] RETURN e AS a, …` read with property-only
    /// projections: the MATCH part and the `(expr, alias)` projections, from
    /// which the Locy rule is built.
    pub locy: Option<(String, Vec<(String, String)>)>,
    /// For a `MATCH … RETURN count(*) AS c` case: the MATCH part, which the
    /// subquery paths wrap in `COUNT {}` / `EXISTS {}`.
    pub count_body: Option<String>,
}

impl Case {
    fn read(name: &str, cypher: &str) -> Self {
        let mut case = Self {
            name: name.to_string(),
            cypher: cypher.to_string(),
            params: Vec::new(),
            writes: false,
            locy: None,
            count_body: None,
        };
        case.derive_forms();
        case
    }

    fn write(name: &str, cypher: &str) -> Self {
        Self {
            name: name.to_string(),
            cypher: cypher.to_string(),
            params: Vec::new(),
            writes: true,
            locy: None,
            count_body: None,
        }
    }

    fn param(mut self, key: &str, value: impl Into<Value>) -> Self {
        // The Locy and subquery paths bind the same parameters, so a form
        // `derive_forms` recognised stays valid.
        self.params.push((key.to_string(), value.into()));
        self
    }

    /// Recognise the Locy and subquery forms from the statement text.
    ///
    /// Conservative: anything but a single `MATCH … [WHERE …] RETURN …` with
    /// no `ORDER BY`, `SKIP`, `LIMIT`, `DISTINCT`, `WITH` or subquery is left
    /// without either form.
    fn derive_forms(&mut self) {
        let text = self.cypher.as_str();
        let upper = text.to_uppercase();
        let disqualified = [
            " ORDER BY ",
            " SKIP ",
            " LIMIT ",
            " DISTINCT ",
            " WITH ",
            "{",
            " UNWIND ",
            "OPTIONAL",
        ]
        .iter()
        .any(|kw| upper.contains(kw));
        if disqualified || !upper.starts_with("MATCH ") || upper.matches(" RETURN ").count() != 1 {
            return;
        }
        let Some(at) = upper.find(" RETURN ") else {
            return;
        };
        let body = text[..at].trim().to_string();
        let projection = text[at + " RETURN ".len()..].trim();
        if projection.eq_ignore_ascii_case("count(*) AS c") {
            self.count_body = Some(body);
            return;
        }
        let mut items = Vec::new();
        for item in projection.split(", ") {
            let Some((expr, alias)) = item.rsplit_once(" AS ") else {
                return;
            };
            // A bare entity projects an entity, which Locy and Cypher encode
            // differently; property projections only.
            if !expr.contains('.') || expr.contains('(') {
                return;
            }
            items.push((expr.trim().to_string(), alias.trim().to_string()));
        }
        self.locy = Some((body, items));
    }
}

// ── canonical results ────────────────────────────────────────────────────────

/// A value rendered canonically: map keys sorted, entity ids dropped, floats
/// in `Debug` form. Two handles built by the same statements render their
/// rows identically even where they allocated different ids.
pub fn canon(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => format!("{i}"),
        Value::Float(f) => format!("{f:?}"),
        Value::String(s) => format!("{s:?}"),
        Value::List(items) => format!(
            "[{}]",
            items.iter().map(canon).collect::<Vec<_>>().join(",")
        ),
        Value::Map(m) => canon_map(m),
        Value::Node(n) => {
            let mut labels = n.labels.clone();
            labels.sort();
            format!("(:{} {})", labels.join(":"), canon_map(&n.properties))
        }
        Value::Edge(e) => format!("[:{} {}]", e.edge_type, canon_map(&e.properties)),
        other => format!("{other:?}"),
    }
}

fn canon_map(m: &HashMap<String, Value>) -> String {
    let sorted: BTreeMap<&String, String> = m.iter().map(|(k, v)| (k, canon(v))).collect();
    let parts: Vec<String> = sorted.iter().map(|(k, v)| format!("{k}:{v}")).collect();
    format!("{{{}}}", parts.join(","))
}

/// A result as a multiset of canonical rows: column name to value, sorted.
pub type Bag = BTreeMap<String, usize>;

fn bag_of_rows<'a>(rows: impl Iterator<Item = Vec<(&'a str, &'a Value)>>) -> Bag {
    let mut bag = Bag::new();
    for mut row in rows {
        row.sort_by(|a, b| a.0.cmp(b.0));
        let key = row
            .iter()
            .map(|(c, v)| format!("{c}={}", canon(v)))
            .collect::<Vec<_>>()
            .join(" | ");
        *bag.entry(key).or_default() += 1;
    }
    bag
}

fn bag_of(result: &QueryResult) -> Bag {
    let columns = result.columns().to_vec();
    bag_of_rows(result.rows().iter().map(|row| {
        columns
            .iter()
            .map(String::as_str)
            .zip(row.values().iter())
            .collect()
    }))
}

/// The same bag with each row counted once: Locy derives a set of facts.
fn distinct(bag: &Bag) -> Bag {
    bag.keys().map(|k| (k.clone(), 1)).collect()
}

/// The error class of `e`: its variant name.
fn class(e: &UniError) -> String {
    let debug = format!("{e:?}");
    debug
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .next()
        .unwrap_or_default()
        .to_string()
}

/// What one path produced.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// Rows, and for a write the resulting graph.
    Rows { rows: Bag, graph: Option<Bag> },
    /// An error, by class, with its message for the report, and for a write
    /// the graph it left.
    Error {
        class: String,
        message: String,
        graph: Option<Bag>,
    },
    /// The path does not apply to the case (no Locy or subquery form).
    NotApplicable,
}

fn outcome_of(r: std::result::Result<Bag, UniError>, graph: Option<Bag>) -> Outcome {
    match r {
        Ok(rows) => Outcome::Rows { rows, graph },
        Err(e) => Outcome::Error {
            class: class(&e),
            message: e.to_string(),
            graph,
        },
    }
}

// ── the handles ──────────────────────────────────────────────────────────────

/// A configuration with no background flush, so a test decides what is in L1.
fn quiet() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// Writes the seed graph's rows into `db` (whose schema is applied), in two
/// transactions; `flush_between` flushes after the first.
async fn write_seed(db: &Uni, flush_between: bool) -> Result<()> {
    let (first, second) = SEED_STATEMENTS.split_at(SEED_STATEMENTS.len() / 2);
    let tx = db.session().tx().await?;
    for stmt in first {
        tx.execute(stmt).await?;
    }
    tx.commit().await?;
    if flush_between {
        db.flush().await?;
    }
    let tx = db.session().tx().await?;
    for stmt in second {
        tx.execute(stmt).await?;
    }
    tx.execute(&format!("UNWIND range(1, {PAD_NODES}) AS i CREATE (:Pad)"))
        .await?;
    tx.commit().await?;
    Ok(())
}

/// A fresh in-memory seed database with the catalog registered.
async fn fresh_seed() -> Result<Uni> {
    let db = Uni::in_memory().config(quiet()).build().await?;
    apply_seed_schema(&db).await?;
    write_seed(&db, true).await?;
    catalog::register(&db)?;
    Ok(db)
}

/// The canonical graph of a session's view: every node and every edge.
async fn graph_of(session: &Session) -> std::result::Result<Bag, UniError> {
    let mut bag = bag_of(
        &session
            .query("MATCH (n) RETURN labels(n) AS l, properties(n) AS p")
            .await?,
    );
    let edges = session
        .query(
            "MATCH (a)-[r]->(b) RETURN type(r) AS t, properties(r) AS p, \
             properties(a) AS pa, properties(b) AS pb",
        )
        .await?;
    for (k, n) in bag_of(&edges) {
        *bag.entry(format!("edge {k}")).or_default() += n;
    }
    Ok(bag)
}

/// The databases the read paths run against, built once per run.
pub struct Handles {
    /// The in-memory primary every primary path reads.
    primary: Uni,
    /// The snapshot taken after seeding, for [`Path::Pinned`].
    snapshot: String,
    /// The graph before any write, for the writes' declared outcomes.
    seed_graph: Bag,
    /// A fork of the primary with no changes, for [`Path::Fork`] reads.
    fork: Session,
    /// The read-only reopen after a flush; its directory.
    read_only_flushed: (Uni, tempfile::TempDir),
    /// The read-only reopen after a crash, when the crash harness exists.
    read_only_crashed: Option<(Uni, tempfile::TempDir)>,
}

impl Handles {
    /// Build every handle.
    ///
    /// # Errors
    ///
    /// Any failure building or seeding a database.
    pub async fn build() -> Result<Self> {
        let primary = fresh_seed().await?;
        let snapshot = primary.create_snapshot("api_paths").await?;
        // Cached row counts, so EXPLAIN estimates from statistics and
        // PROFILE's embedded EXPLAIN must read the same ones (#365).
        for label in ["Person", "Company", "Pad"] {
            primary
                .storage()
                .refresh_row_count(&uni_store::storage::cardinality::CardinalityKey::Vertex(
                    label.into(),
                ))
                .await?;
        }
        let seed_graph = graph_of(&primary.session()).await?;
        let fork = primary.session().fork("api_paths").await?;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        {
            let db = Uni::open(path.to_string_lossy())
                .config(quiet())
                .build()
                .await?;
            apply_seed_schema(&db).await?;
            write_seed(&db, true).await?;
            db.flush().await?;
            db.shutdown().await?;
        }
        let ro = Uni::open_existing(path.to_string_lossy())
            .config(quiet())
            .read_only()
            .build()
            .await?;
        catalog::register(&ro)?;

        Ok(Self {
            primary,
            snapshot,
            seed_graph,
            fork,
            read_only_flushed: (ro, dir),
            read_only_crashed: crashed_handle().await?,
        })
    }
}

#[cfg(all(unix, feature = "failpoints"))]
const CRASH_CHILD: &str = "api_paths::tests::api_paths_crash_child_resilience";

/// The read-only reopen of a database whose writing process aborted after
/// committing the seed's second half, which is in the WAL only.
#[cfg(all(unix, feature = "failpoints"))]
async fn crashed_handle() -> Result<Option<(Uni, tempfile::TempDir)>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    crate::crash_harness::run_child_async(CRASH_CHILD, "seed-then-abort", &path).await;
    let db = Uni::open_existing(path.to_string_lossy())
        .config(quiet())
        .read_only()
        .build()
        .await?;
    catalog::register(&db)?;
    Ok(Some((db, dir)))
}

#[cfg(not(all(unix, feature = "failpoints")))]
async fn crashed_handle() -> Result<Option<(Uni, tempfile::TempDir)>> {
    eprintln!(
        "api_paths: the read-only-after-crash paths are skipped: the crash harness \
         needs the `failpoints` feature"
    );
    Ok(None)
}

/// The child process's body: seed with a flush between the halves, then
/// abort before anything flushes the second half.
#[cfg(all(unix, feature = "failpoints"))]
pub async fn crash_child_body(path: &std::path::Path) -> Result<()> {
    let db = Uni::open(path.to_string_lossy())
        .config(quiet())
        .build()
        .await?;
    apply_seed_schema(&db).await?;
    write_seed(&db, true).await?;
    std::process::abort();
}

// ── running a case on a path ─────────────────────────────────────────────────

async fn query_with(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    let mut q = session.query_with(&case.cypher);
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    q.fetch_all().await.map(|r| bag_of(&r))
}

async fn query_with_timeout(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    let mut q = session
        .query_with(&case.cypher)
        .timeout(std::time::Duration::from_secs(120));
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    q.fetch_all().await.map(|r| bag_of(&r))
}

async fn cursor(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    let mut q = session.query_with(&case.cypher);
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    let cursor = q.cursor().await?;
    let columns = cursor.columns().to_vec();
    let rows = cursor.collect_remaining().await?;
    Ok(bag_of_rows(rows.iter().map(|row| {
        columns
            .iter()
            .map(String::as_str)
            .zip(row.values().iter())
            .collect()
    })))
}

async fn session_query(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    session.query(&case.cypher).await.map(|r| bag_of(&r))
}

async fn tx_query(
    session: &Session,
    case: &Case,
    commit: bool,
) -> std::result::Result<Bag, UniError> {
    let tx = session.tx().await?;
    let mut q = tx.query_with(&case.cypher);
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    let rows = q.fetch_all().await.map(|r| bag_of(&r));
    if commit && rows.is_ok() {
        tx.commit().await?;
    } else {
        tx.rollback();
    }
    rows
}

async fn prepared(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    let params: Vec<(&str, Value)> = case
        .params
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();
    if case.writes {
        let tx = session.tx().await?;
        let p = tx.prepare(&case.cypher).await?;
        let rows = p.execute(&params).await.map(|r| bag_of(&r));
        drop(p);
        if rows.is_ok() {
            tx.commit().await?;
        }
        return rows;
    }
    let p = session.prepare(&case.cypher).await?;
    p.execute(&params).await.map(|r| bag_of(&r))
}

/// The profiled rows, after checking the embedded EXPLAIN against the
/// standalone one.
async fn profile(session: &Session, case: &Case) -> Result<std::result::Result<Bag, UniError>> {
    let mut q = session.query_with(&case.cypher);
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    let (result, prof) = match q.profile().await {
        Ok(out) => out,
        Err(e) => return Ok(Err(e)),
    };
    if !case.writes {
        let mut e = session.query_with(&case.cypher);
        for (k, v) in &case.params {
            e = e.param(k.as_str(), v.clone());
        }
        if let Ok(standalone) = e.explain().await {
            let (embedded, alone) = (
                prof.explain.cost_estimates.estimated_rows,
                standalone.cost_estimates.estimated_rows,
            );
            if (embedded - alone).abs() > f64::EPSILON {
                bail!(
                    "PROFILE's embedded EXPLAIN estimates {embedded} rows where the \
                     standalone EXPLAIN estimates {alone} (#365)"
                );
            }
        }
    }
    Ok(Ok(bag_of(&result)))
}

async fn explain_then_query(session: &Session, case: &Case) -> std::result::Result<Bag, UniError> {
    let mut e = session.query_with(&case.cypher);
    for (k, v) in &case.params {
        e = e.param(k.as_str(), v.clone());
    }
    e.explain().await?;
    query_with(session, case).await
}

async fn locy(session: &Session, case: &Case) -> Option<std::result::Result<Bag, UniError>> {
    let (body, items) = case.locy.as_ref()?;
    let yields = items
        .iter()
        .map(|(expr, alias)| format!("KEY {expr} AS {alias}"))
        .collect::<Vec<_>>()
        .join(", ");
    let program = format!("CREATE RULE api_paths AS {body} YIELD {yields}");
    let mut builder = session.locy_with(&program);
    for (k, v) in &case.params {
        builder = builder.param(k.as_str(), v.clone());
    }
    let result = match builder.run().await {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    let facts = match result.derived_rules().await {
        Ok(f) => f.get("api_paths").cloned().unwrap_or_default(),
        Err(e) => return Some(Err(e)),
    };
    Some(Ok(bag_of_rows(facts.iter().map(|row| {
        row.iter().map(|(k, v)| (k.as_str(), v)).collect()
    }))))
}

async fn subquery(
    session: &Session,
    case: &Case,
    exists: bool,
) -> Option<std::result::Result<Bag, UniError>> {
    let body = case.count_body.as_ref()?;
    let cypher = if exists {
        format!("RETURN EXISTS {{ {body} }} AS c")
    } else {
        format!("RETURN COUNT {{ {body} }} AS c")
    };
    let mut q = session.query_with(&cypher);
    for (k, v) in &case.params {
        q = q.param(k.as_str(), v.clone());
    }
    Some(q.fetch_all().await.map(|r| bag_of(&r)))
}

/// Run `case` on `path`. Reads run on the shared handles; a write runs on a
/// fresh copy, and its outcome carries the resulting graph.
///
/// # Errors
///
/// A harness failure (a database that cannot be built), or a PROFILE whose
/// embedded EXPLAIN disagrees with the standalone one.
pub async fn run(handles: &Handles, path: Path, case: &Case) -> Result<Outcome> {
    // A write gets an isolated primary; a read shares the seeded one.
    // A write a path performs gets an isolated primary. A path that refuses
    // writes (or rolls them back) runs on the shared primary, whose graph is
    // then checked against the seed: a refusal that still wrote leaves it
    // changed, and every later case reports it too.
    let own = if case.writes && matches!(path, Path::TxCommit | Path::Prepared | Path::Fork) {
        Some(fresh_seed().await?)
    } else {
        None
    };
    let primary = own.as_ref().unwrap_or(&handles.primary);
    let session = primary.session();
    let graph_after = |s: Session| async move { graph_of(&s).await.ok() };

    let outcome = match path {
        Path::QueryWith => {
            let r = query_with(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::QueryWithTimeout => {
            let r = query_with_timeout(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::Cursor => {
            let r = cursor(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::SessionQuery => {
            if !case.params.is_empty() {
                // `Session::query` takes no statement parameters: session
                // parameters bind as `$session.<name>`, a different statement.
                return Ok(Outcome::NotApplicable);
            }
            let r = session_query(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::TxCommit | Path::TxRollback => {
            let r = tx_query(&session, case, path == Path::TxCommit).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::Prepared => {
            let r = prepared(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::Profile => {
            let r = profile(&session, case).await?;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::ExplainThenQuery => {
            let r = explain_then_query(&session, case).await;
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::Pinned => {
            let mut pinned = primary.session();
            pinned.pin_to_version(&handles.snapshot).await?;
            let r = if case.writes {
                tx_query(&pinned, case, true).await
            } else {
                query_with(&pinned, case).await
            };
            outcome_of(
                r,
                graph_after(primary.session()).await.filter(|_| case.writes),
            )
        }
        Path::Fork => {
            let fork = match &own {
                Some(_) => session.fork("api_paths").await?,
                None => handles.fork.clone(),
            };
            let r = if case.writes {
                tx_query(&fork, case, true).await
            } else {
                query_with(&fork, case).await
            };
            let graph = if case.writes {
                graph_of(&fork).await.ok()
            } else {
                None
            };
            outcome_of(r, graph)
        }
        Path::ReadOnlyFlushed => {
            let s = handles.read_only_flushed.0.session();
            let r = if case.writes {
                tx_query(&s, case, true).await
            } else {
                query_with(&s, case).await
            };
            outcome_of(
                r,
                graph_after(handles.read_only_flushed.0.session())
                    .await
                    .filter(|_| case.writes),
            )
        }
        Path::ReadOnlyCrashed => {
            let Some((db, _)) = &handles.read_only_crashed else {
                return Ok(Outcome::NotApplicable);
            };
            let r = if case.writes {
                tx_query(&db.session(), case, true).await
            } else {
                query_with(&db.session(), case).await
            };
            outcome_of(r, graph_after(db.session()).await.filter(|_| case.writes))
        }
        Path::Locy | Path::LocyReadOnlyCrashed => {
            if case.writes {
                return Ok(Outcome::NotApplicable);
            }
            let s = match path {
                Path::Locy => session,
                _ => match &handles.read_only_crashed {
                    Some((db, _)) => db.session(),
                    None => return Ok(Outcome::NotApplicable),
                },
            };
            match locy(&s, case).await {
                Some(r) => outcome_of(r, None),
                None => Outcome::NotApplicable,
            }
        }
        Path::CountSubquery | Path::ExistsSubquery => {
            match subquery(&session, case, path == Path::ExistsSubquery).await {
                Some(r) => outcome_of(r, None),
                None => Outcome::NotApplicable,
            }
        }
    };
    Ok(outcome)
}

// ── the oracle ───────────────────────────────────────────────────────────────

/// What a path is held to for a case.
#[derive(Debug)]
pub enum Expected {
    /// The reference outcome.
    Same,
    /// The reference rows as a set (Locy derives facts, one per key).
    SameSet,
    /// The reference's `count(*)` as `EXISTS`: `true` exactly when it is
    /// positive.
    ExistsOfCount,
    /// The reference rows, with the graph left as seeded (the write is rolled
    /// back).
    SameRowsSeedGraph,
    /// An error (the path refuses writes), with the graph left as seeded.
    RefusedSeedGraph,
}

/// The per-path declared-difference table: how `path` legitimately differs
/// from the reference for `case`, with the reason. [`Expected::Same`] for
/// every combination not listed.
pub fn declared(path: Path, case: &Case) -> (Expected, &'static str) {
    use Expected::*;
    match (path, case.writes) {
        (Path::Locy | Path::LocyReadOnlyCrashed, false) => (
            SameSet,
            "a Locy rule derives a set of facts keyed by its YIELD KEY columns; \
             Cypher returns a bag",
        ),
        (Path::ExistsSubquery, false) => (
            ExistsOfCount,
            "EXISTS { body } is true exactly when the body's count(*) is positive",
        ),
        (Path::TxRollback, true) => (
            SameRowsSeedGraph,
            "the write runs and returns its rows, and the rollback discards it",
        ),
        (
            Path::SessionQuery
            | Path::QueryWith
            | Path::QueryWithTimeout
            | Path::Cursor
            | Path::Profile
            | Path::ExplainThenQuery
            | Path::Pinned
            | Path::ReadOnlyFlushed
            | Path::ReadOnlyCrashed,
            true,
        ) => (
            RefusedSeedGraph,
            "a session statement, a pinned snapshot and a read-only handle refuse \
             writes (mutations need a transaction on a writable, unpinned view)",
        ),
        _ => (Same, "no declared difference"),
    }
}

/// The reference path for a case: `query_with` for a read, a committed
/// transaction for a write.
pub fn reference(case: &Case) -> Path {
    if case.writes {
        Path::TxCommit
    } else {
        Path::QueryWith
    }
}

/// Check `got` (from `path`) against the reference outcome under the
/// declared-difference table. `Ok(())` when it holds.
///
/// # Errors
///
/// A description of the disagreement.
pub fn check(
    handles: &Handles,
    path: Path,
    case: &Case,
    reference_outcome: &Outcome,
    got: &Outcome,
) -> Result<()> {
    if matches!(got, Outcome::NotApplicable) {
        return Ok(());
    }
    let (expected, reason) = declared(path, case);
    let mismatch = |want: String| {
        anyhow!(
            "{path:?} disagrees with {:?} on `{}` ({}).\n  declared: {expected:?} ({reason})\n  \
             want: {want}\n  got:  {got:?}",
            reference(case),
            case.cypher,
            case.name,
        )
    };
    match expected {
        Expected::Same => match (reference_outcome, got) {
            (Outcome::Rows { rows: a, graph: ga }, Outcome::Rows { rows: b, graph: gb })
                if a == b && ga == gb =>
            {
                Ok(())
            }
            (
                Outcome::Error {
                    class: a,
                    graph: ga,
                    ..
                },
                Outcome::Error {
                    class: b,
                    graph: gb,
                    ..
                },
            ) if a == b && ga == gb => Ok(()),
            _ => Err(mismatch(format!("{reference_outcome:?}"))),
        },
        Expected::SameSet => match (reference_outcome, got) {
            (Outcome::Rows { rows: a, .. }, Outcome::Rows { rows: b, .. })
                if distinct(a) == distinct(b) =>
            {
                Ok(())
            }
            (Outcome::Error { class: a, .. }, Outcome::Error { class: b, .. }) if a == b => Ok(()),
            _ => Err(mismatch(format!("{reference_outcome:?} as a set"))),
        },
        Expected::ExistsOfCount => {
            let Outcome::Rows { rows, .. } = reference_outcome else {
                return match got {
                    Outcome::Error { .. } => Ok(()),
                    _ => Err(mismatch(format!("an error, as {reference_outcome:?}"))),
                };
            };
            let positive = rows.keys().any(|k| k != "c=0");
            let want: Bag = [(format!("c={positive}"), 1)].into_iter().collect();
            match got {
                Outcome::Rows { rows, .. } if *rows == want => Ok(()),
                _ => Err(mismatch(format!("{want:?}"))),
            }
        }
        Expected::SameRowsSeedGraph => match (reference_outcome, got) {
            (Outcome::Rows { rows: a, .. }, Outcome::Rows { rows: b, graph })
                if a == b && graph.as_ref() == Some(&handles.seed_graph) =>
            {
                Ok(())
            }
            (Outcome::Error { class: a, .. }, Outcome::Error { class: b, .. }) if a == b => Ok(()),
            _ => Err(mismatch(format!(
                "the reference rows and the seed graph ({} entries)",
                handles.seed_graph.len()
            ))),
        },
        Expected::RefusedSeedGraph => match got {
            // A refusal that still wrote is the read-only bypass class.
            Outcome::Error { graph, .. } if graph.as_ref() == Some(&handles.seed_graph) => Ok(()),
            _ => Err(mismatch(format!(
                "a refusal leaving the seed graph ({} entries)",
                handles.seed_graph.len()
            ))),
        },
    }
}

/// Run every case through every path and collect the disagreements.
///
/// # Errors
///
/// A harness failure; the disagreements are returned, not raised.
pub async fn differential(handles: &Handles, cases: &[Case]) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    for case in cases {
        let reference_path = reference(case);
        let reference_outcome = run(handles, reference_path, case)
            .await
            .with_context(|| format!("reference run of `{}`", case.cypher))?;
        for path in Path::ALL {
            if path == reference_path {
                continue;
            }
            let got = match run(handles, path, case).await {
                Ok(o) => o,
                Err(e) => {
                    failures.push(format!("{path:?} on `{}`: {e:#}", case.cypher));
                    continue;
                }
            };
            if let Err(e) = check(handles, path, case, &reference_outcome, &got) {
                failures.push(e.to_string());
            }
        }
    }
    Ok(failures)
}

// ── corpus ───────────────────────────────────────────────────────────────────

/// The K3 repros and the hand-written cases around them.
pub fn k3_corpus() -> Vec<Case> {
    vec![
        // Catalog labels resolve through the plugin registry; a subquery
        // planner without it counted 0 (`issue_362_365_class_p7`).
        Case::read("catalog-count", "MATCH (n:CatLabel) RETURN count(*) AS c"),
        Case::read("catalog-rows", "MATCH (n:CatLabel) RETURN n.id AS id"),
        Case::read(
            "catalog-call-subquery",
            "CALL { MATCH (n:CatLabel) RETURN count(n) AS k } RETURN k",
        ),
        // `LIMIT $k` / `SKIP $s` under prepare and PROFILE
        // (`issue_362_365_class_p4`).
        Case::read(
            "limit-param",
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name LIMIT $k",
        )
        .param("k", 3),
        Case::read(
            "skip-limit-param",
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name SKIP $s LIMIT $k",
        )
        .param("s", 2)
        .param("k", 4),
        Case::read(
            "with-limit-param",
            "MATCH (p:Person) WITH p ORDER BY p.name LIMIT $k RETURN p.name AS name",
        )
        .param("k", 2),
        Case::read(
            "limit-param-expression",
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name LIMIT $k + 1",
        )
        .param("k", 1),
        // Parameters inside subquery bodies reach the subquery planner.
        Case::read(
            "count-subquery-param",
            "RETURN COUNT { MATCH (p:Person) WHERE p.age > $a } AS c",
        )
        .param("a", 25),
        Case::read(
            "exists-subquery-param",
            "MATCH (p:Person) WHERE EXISTS { MATCH (p)-[:WORKS_AT]->(c:Company) \
             WHERE c.founded = $f } RETURN p.name AS name",
        )
        .param("f", 1999),
        // Count cases the subquery paths re-plan as COUNT {} / EXISTS {}.
        Case::read("person-count", "MATCH (p:Person) RETURN count(*) AS c"),
        Case::read(
            "edge-count",
            "MATCH (p:Person)-[:WORKS_AT]->(c:Company) WHERE c.founded = 1999 RETURN count(*) AS c",
        ),
        Case::read(
            "empty-count",
            "MATCH (p:Person) WHERE p.age > 1000 RETURN count(*) AS c",
        ),
        // Reads whose rows include WAL-only data on the crashed handle.
        Case::read(
            "person-rows",
            "MATCH (p:Person) RETURN p.name AS name, p.age AS age",
        ),
        Case::read(
            "edge-rows",
            "MATCH (p:Person)-[:WORKS_AT]->(c:Company) RETURN p.name AS p, c.name AS c",
        ),
        // A missing parameter is the same error class on every path.
        Case::read(
            "limit-missing-param",
            "MATCH (p:Person) RETURN p.name AS name ORDER BY name LIMIT $missing",
        ),
        // Writes: compared by rows and the resulting graph.
        Case::write(
            "create",
            "CREATE (n:Person {name: 'w1', age: 7}) RETURN n.name AS name",
        ),
        Case::write(
            "set-param",
            "MATCH (p:Person) WHERE p.age = $a SET p.score = 9.5 RETURN p.name AS name",
        )
        .param("a", 30),
        Case::write(
            "unwind-create-param",
            "UNWIND range(1, $n) AS i CREATE (:Pad)",
        )
        .param("n", 3),
        Case::write(
            "detach-delete",
            "MATCH (p:Person {name: 'p1'}) DETACH DELETE p",
        ),
    ]
}

/// `n` generated read cases from a fixed seed: filter-projection cases and
/// aggregate cases, alternating.
pub fn generated_corpus(n: usize, seed: u8) -> Vec<Case> {
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &[seed; 32]),
    );
    let rows = crate::querygen::arb_case();
    let aggs = crate::querygen::arb_agg_case();
    (0..n)
        .map(|i| {
            let (kind, query) = if i % 2 == 0 {
                let tree = rows.new_tree(&mut runner).expect("generate a case");
                ("rows", tree.current().base_query())
            } else {
                let tree = aggs.new_tree(&mut runner).expect("generate a case");
                ("agg", tree.current().base_query())
            };
            Case::read(&format!("querygen-{kind}-{i}"), &render(&query))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn run_corpus(cases: Vec<Case>) -> Result<()> {
        let handles = Handles::build().await?;
        let failures = differential(&handles, &cases).await?;
        let applicable_locy = cases.iter().filter(|c| c.locy.is_some()).count();
        let applicable_count = cases.iter().filter(|c| c.count_body.is_some()).count();
        eprintln!(
            "api_paths: {} cases ({} with a Locy form, {} with a subquery form) x {} paths; \
             crash paths {}",
            cases.len(),
            applicable_locy,
            applicable_count,
            Path::ALL.len(),
            if handles.read_only_crashed.is_some() {
                "run"
            } else {
                "skipped"
            }
        );
        // The forms the subquery and Locy paths rely on must be produced, or
        // those paths compare nothing.
        assert!(applicable_locy > 0, "no case has a Locy form");
        assert!(applicable_count > 0, "no case has a subquery form");
        if !failures.is_empty() {
            bail!(
                "{} API-path disagreements:\n\n{}",
                failures.len(),
                failures.join("\n\n")
            );
        }
        Ok(())
    }

    /// The PR set: the K3 repros and 24 generated cases.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pr_differential() -> Result<()> {
        let mut cases = k3_corpus();
        cases.extend(generated_corpus(24, 7));
        run_corpus(cases).await
    }

    /// The nightly set: 256 generated cases on top of the K3 repros. Run by
    /// the nightly ignored-test sweep.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "nightly: 256 generated cases through every API path"]
    async fn nightly_differential() -> Result<()> {
        let mut cases = k3_corpus();
        cases.extend(generated_corpus(256, 11));
        run_corpus(cases).await
    }

    /// The forms recognised from statement text, checked on fixed inputs so a
    /// change to the recogniser cannot silently empty the Locy or subquery
    /// paths.
    #[test]
    fn forms_are_recognised() {
        let c = Case::read(
            "t",
            "MATCH (a:Person) WHERE a.age > 3 RETURN a.name AS c0, a.age AS c1",
        );
        assert_eq!(
            c.locy,
            Some((
                "MATCH (a:Person) WHERE a.age > 3".to_string(),
                vec![
                    ("a.name".to_string(), "c0".to_string()),
                    ("a.age".to_string(), "c1".to_string())
                ]
            ))
        );
        let c = Case::read("t", "MATCH (a:Person) RETURN count(*) AS c");
        assert_eq!(c.count_body.as_deref(), Some("MATCH (a:Person)"));
        let c = Case::read("t", "MATCH (a:Person) RETURN a AS c0");
        assert!(c.locy.is_none(), "a bare entity has no Locy form");
        let c = Case::read(
            "t",
            "MATCH (a:Person) RETURN a.name AS n ORDER BY n LIMIT 2",
        );
        assert!(c.locy.is_none() && c.count_body.is_none());
    }

    /// Child process entry point for the read-only-after-crash handle.
    #[cfg(all(unix, feature = "failpoints"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "internal: child process entry point for the abort harness"]
    async fn api_paths_crash_child_resilience() {
        let Some((scenario, path)) = crate::crash_harness::child_env() else {
            return;
        };
        match scenario.as_str() {
            "seed-then-abort" => crash_child_body(&path).await.unwrap(),
            other => crate::crash_harness::unknown_scenario(CRASH_CHILD, other),
        }
    }
}
