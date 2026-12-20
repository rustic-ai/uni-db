// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Context-matrix generator for write clauses (RFC 2026-12-19, section 6.3).
//!
//! Class K2 is a walker that handles a clause at top level and misses it in
//! some enclosing context: a `FOREACH` write passed the read-only check, a
//! `FOREACH`-body `MERGE` ran as `CREATE`, a `CALL {}` cache served a writing
//! body under `UNION`. The read-query generator in [`super`] never writes, so
//! it cannot reach that dimension. This module crosses **write operations**
//! with the **contexts** they can sit in and checks two oracles per case.
//!
//! # Axes
//!
//! - [`WriteOp`]: `CREATE`, `MERGE` (plain, `ON MATCH`, `ON CREATE` +
//!   `ON MATCH`), `SET` (last value, accumulate), `REMOVE`, `DETACH DELETE`.
//! - [`LabelKind`]: a declared label and a schemaless one.
//! - [`Context`]: a `FOREACH` body (nested, and once per `UNWIND` row), a
//!   correlated `CALL {}`,
//!   an uncorrelated `CALL {}` under duplicate `UNWIND` rows (with and
//!   without a read above the write in the body), a `UNION ALL`
//!   branch inside `CALL {}` under duplicate rows, a `WITH … WHERE` pipeline,
//!   and an expression subquery (`COUNT {}`), where a write is illegal.
//! - The list of items: duplicates included (`[1, 1, 2]`), since MERGE dedup
//!   and the read cache only misbehave on repeated rows.
//!
//! # Oracles
//!
//! 1. **Unrolling equivalence.** Each context runs the write once per item, in
//!    item order, each run seeing the earlier ones. The reference runs it as
//!    one separate statement per item, in one transaction:
//!    `MATCH (n:L {anchor: true}) WITH n, <item> AS x <W>`. The two final graphs must
//!    be identical. An expression subquery must refuse the write and leave the
//!    graph as seeded.
//! 2. **Read-only classification.** A statement that changed the graph
//!    (measured by diffing it) must be refused by `Session::query`, leave the
//!    graph unchanged there, and not be authorized under `"read"` by
//!    `tx.query`. A read-only control statement must be accepted and
//!    authorized as `"read"`.
//!
//! The differential against the reference implementation (oracle 3 in the
//! RFC) is not part of this module.
//!
//! # Tiers
//!
//! [`tests::context_matrix_pr`] runs a fixed matrix that covers every context
//! with every operation at least once, over `[1, 1, 2]`. The `#[ignore]`d
//! [`tests::context_matrix_nightly`] draws `CONTEXT_MATRIX_CASES` (default 400)
//! random cases from a fixed seed, with random lists; the nightly
//! `ignored-sweep` job runs it.

// Rust guideline compliant

use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow, bail, ensure};
use uni_db::{DataType, Uni, UniConfig, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Which kind of label the write names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LabelKind {
    /// Declared in the schema with typed, nullable properties.
    Declared,
    /// Not in the schema: written schemalessly.
    Schemaless,
}

impl LabelKind {
    /// The label's name.
    pub fn name(self) -> &'static str {
        match self {
            LabelKind::Declared => "D",
            LabelKind::Schemaless => "S",
        }
    }
}

/// One write, as a clause over the anchor `n` (the seeded `{anchor: true}`
/// node of the label) and the item `x`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOp {
    /// `CREATE (:L {k: x})`.
    Create,
    /// `MERGE (:L {k: x})`.
    Merge,
    /// `MERGE (m:L {k: x}) ON MATCH SET m.hits = coalesce(m.hits, 0) + 1`.
    MergeOnMatch,
    /// `MERGE … ON CREATE SET m.c = x ON MATCH SET m.hits = …`.
    MergeBoth,
    /// `SET n.v = x`: the last item wins.
    SetLast,
    /// `SET n.v = coalesce(n.v, 0) + x`: each item sees the earlier ones.
    SetAdd,
    /// `REMOVE n.tag`.
    Remove,
    /// `DETACH DELETE n`.
    DetachDelete,
}

/// Every [`WriteOp`].
pub const WRITE_OPS: [WriteOp; 8] = [
    WriteOp::Create,
    WriteOp::Merge,
    WriteOp::MergeOnMatch,
    WriteOp::MergeBoth,
    WriteOp::SetLast,
    WriteOp::SetAdd,
    WriteOp::Remove,
    WriteOp::DetachDelete,
];

impl WriteOp {
    /// The clause text, naming label `l`.
    pub fn clause(self, l: &str) -> String {
        match self {
            WriteOp::Create => format!("CREATE (:{l} {{k: x}})"),
            WriteOp::Merge => format!("MERGE (:{l} {{k: x}})"),
            WriteOp::MergeOnMatch => {
                format!("MERGE (m:{l} {{k: x}}) ON MATCH SET m.hits = coalesce(m.hits, 0) + 1")
            }
            WriteOp::MergeBoth => format!(
                "MERGE (m:{l} {{k: x}}) ON CREATE SET m.c = x \
                 ON MATCH SET m.hits = coalesce(m.hits, 0) + 1"
            ),
            WriteOp::SetLast => "SET n.v = x".to_owned(),
            WriteOp::SetAdd => "SET n.v = coalesce(n.v, 0) + x".to_owned(),
            WriteOp::Remove => "REMOVE n.tag".to_owned(),
            WriteOp::DetachDelete => "DETACH DELETE n".to_owned(),
        }
    }
}

/// Where the write sits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Context {
    /// `FOREACH (x IN L | W)`.
    Foreach,
    /// `FOREACH (y IN [0] | FOREACH (x IN L | W))`.
    NestedForeach,
    /// `UNWIND L AS y FOREACH (x IN [y] | W)`: one FOREACH per input row, the
    /// rows sharing the anchor.
    ForeachPerRow,
    /// `UNWIND L AS x CALL { WITH n, x W }`.
    CallCorrelated,
    /// `UNWIND L AS r CALL { MATCH (n:L {anchor: true}) WITH n, <fixed> AS x W }`:
    /// identical outer rows, so a read cache would serve them.
    CallUncorrelatedDup,
    /// `UNWIND L AS r CALL { MATCH … W WITH count(*) AS w MATCH (t:T)
    /// RETURN count(t) AS seen }`: a read above the write in the body, over
    /// identical outer rows.
    CallWriteThenReadDup,
    /// `UNWIND L AS r CALL { … W RETURN 1 AS v UNION ALL … W RETURN 2 AS v }`.
    CallUnionDup,
    /// `UNWIND L AS x WITH n, x WHERE x IS NOT NULL W`.
    WithPipeline,
    /// `RETURN COUNT { … W … }`: a write in an expression subquery.
    ExprSubquery,
}

/// Every [`Context`].
pub const CONTEXTS: [Context; 9] = [
    Context::Foreach,
    Context::NestedForeach,
    Context::ForeachPerRow,
    Context::CallCorrelated,
    Context::CallUncorrelatedDup,
    Context::CallWriteThenReadDup,
    Context::CallUnionDup,
    Context::WithPipeline,
    Context::ExprSubquery,
];

/// One generated case.
#[derive(Clone, Debug)]
pub struct Case {
    /// The write.
    pub op: WriteOp,
    /// The label it names.
    pub label: LabelKind,
    /// The context around it.
    pub context: Context,
    /// The items, duplicates included.
    pub items: Vec<i64>,
}

fn list(items: &[i64]) -> String {
    let parts: Vec<String> = items.iter().map(i64::to_string).collect();
    format!("[{}]", parts.join(", "))
}

impl Case {
    /// The statement under test.
    pub fn statement(&self) -> String {
        let l = self.label.name();
        let w = self.op.clause(l);
        let xs = list(&self.items);
        let anchor = format!("MATCH (n:{l} {{anchor: true}})");
        // The value an uncorrelated body fixes `x` to.
        let fixed = self.items.first().copied().unwrap_or(1);
        match self.context {
            Context::Foreach => format!("{anchor} FOREACH (x IN {xs} | {w})"),
            Context::NestedForeach => {
                format!("{anchor} FOREACH (y IN [0] | FOREACH (x IN {xs} | {w}))")
            }
            Context::ForeachPerRow => {
                format!("{anchor} UNWIND {xs} AS y FOREACH (x IN [y] | {w})")
            }
            Context::CallCorrelated => {
                format!("{anchor} UNWIND {xs} AS x CALL {{ WITH n, x {w} }}")
            }
            Context::CallUncorrelatedDup => {
                format!("UNWIND {xs} AS r CALL {{ {anchor} WITH n, {fixed} AS x {w} }}")
            }
            Context::CallWriteThenReadDup => format!(
                "UNWIND {xs} AS r CALL {{ {anchor} WITH n, {fixed} AS x {w} \
                 WITH count(*) AS w MATCH (t:T) RETURN count(t) AS seen }} RETURN count(*) AS c"
            ),
            Context::CallUnionDup => format!(
                "UNWIND {xs} AS r CALL {{ {anchor} WITH n, {fixed} AS x {w} RETURN 1 AS v \
                 UNION ALL {anchor} WITH n, {second} AS x {w} RETURN 2 AS v }} \
                 RETURN count(*) AS c",
                second = fixed + 10
            ),
            Context::WithPipeline => {
                format!("{anchor} UNWIND {xs} AS x WITH n, x WHERE x IS NOT NULL {w}")
            }
            Context::ExprSubquery => format!(
                "{anchor} RETURN COUNT {{ {anchor} WITH n, {fixed} AS x {w} RETURN 1 AS one }} AS c"
            ),
        }
    }

    /// The reference: one statement per execution of the write, in order.
    /// `None` when the statement must be refused instead.
    pub fn reference(&self) -> Option<Vec<String>> {
        let l = self.label.name();
        let w = self.op.clause(l);
        let one = |x: i64| format!("MATCH (n:{l} {{anchor: true}}) WITH n, {x} AS x {w}");
        let fixed = self.items.first().copied().unwrap_or(1);
        Some(match self.context {
            Context::Foreach
            | Context::NestedForeach
            | Context::ForeachPerRow
            | Context::CallCorrelated
            | Context::WithPipeline => self.items.iter().map(|&x| one(x)).collect(),
            Context::CallUncorrelatedDup | Context::CallWriteThenReadDup => {
                self.items.iter().map(|_| one(fixed)).collect()
            }
            Context::CallUnionDup => self
                .items
                .iter()
                .flat_map(|_| [one(fixed), one(fixed + 10)])
                .collect(),
            Context::ExprSubquery => return None,
        })
    }
}

// ── Harness ──────────────────────────────────────────────────────────────────

/// Seeds a fresh database: for each label, the anchor `{k: 1, anchor: true}`
/// (tagged) and `{k: 2}`, plus an edge from the anchor so `DETACH DELETE` has
/// work. The anchor is matched by `anchor: true`, which no write sets, so a
/// reference statement re-matching it does not also match a node an earlier
/// statement created with `k: 1`.
async fn seeded() -> Result<Uni> {
    let db = Uni::in_memory()
        .config(UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    db.schema()
        .label("D")
        .property("k", DataType::Int64)
        .property_nullable("anchor", DataType::Bool)
        .property_nullable("v", DataType::Int64)
        .property_nullable("c", DataType::Int64)
        .property_nullable("hits", DataType::Int64)
        .property_nullable("tag", DataType::String)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    for l in ["D", "S"] {
        tx.execute(&format!(
            "CREATE (a:{l} {{k: 1, anchor: true, tag: 't'}}), (:{l} {{k: 2}}), \
             (a)-[:R]->(:T {{k: 0}})"
        ))
        .await?;
    }
    tx.commit().await?;
    Ok(db)
}

/// The whole graph as a sorted list of rendered nodes and relationships.
async fn fingerprint(db: &Uni) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let nodes = db
        .session()
        .query("MATCH (n) RETURN labels(n) AS l, properties(n) AS p")
        .await?;
    for row in nodes.rows() {
        out.push(format!(
            "node {} {}",
            canon(row.value("l").unwrap_or(&Value::Null)),
            canon(row.value("p").unwrap_or(&Value::Null))
        ));
    }
    let rels = db
        .session()
        .query(
            "MATCH (a)-[r]->(b) RETURN type(r) AS t, properties(r) AS p, \
             labels(a) AS la, a.k AS ka, labels(b) AS lb, b.k AS kb",
        )
        .await?;
    for row in rels.rows() {
        let cell = |c: &str| canon(row.value(c).unwrap_or(&Value::Null));
        out.push(format!(
            "rel {} {} {}{} -> {}{}",
            cell("t"),
            cell("p"),
            cell("la"),
            cell("ka"),
            cell("lb"),
            cell("kb")
        ));
    }
    out.sort();
    Ok(out)
}

/// A rendering of `v` independent of map iteration order.
fn canon(v: &Value) -> String {
    match v {
        Value::Map(m) => {
            let mut entries: Vec<String> = m
                .iter()
                .filter(|(k, _)| !k.starts_with('_'))
                .map(|(k, v)| format!("{k}:{}", canon(v)))
                .collect();
            entries.sort();
            format!("{{{}}}", entries.join(","))
        }
        Value::List(items) => {
            let parts: Vec<String> = items.iter().map(canon).collect();
            format!("[{}]", parts.join(","))
        }
        other => format!("{other:?}"),
    }
}

/// Records the verb of every authorization request; allows all.
struct VerbRecorder(Arc<Mutex<Vec<String>>>);

impl AuthzPolicy for VerbRecorder {
    fn check(
        &self,
        _principal: &Principal,
        action: &Action,
        _resource: &Resource,
    ) -> std::result::Result<Decision, AuthzError> {
        self.0
            .lock()
            .map_err(|e| AuthzError(e.to_string()))?
            .push(action.verb.clone());
        Ok(Decision::Allow)
    }
}

fn record_verbs(db: &Uni) -> Result<Arc<Mutex<Vec<String>>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(
        PluginId::new("context-matrix-verbs"),
        &caps,
        db.plugin_registry(),
    );
    r.authz_policy(Arc::new(VerbRecorder(Arc::clone(&seen))))?;
    r.commit_to_registry()?;
    Ok(seen)
}

/// Runs both oracles on one case. Returns a description of the first
/// violation.
///
/// # Errors
///
/// Returns the violation, with the statement and both graphs.
pub async fn check(case: &Case) -> Result<()> {
    let stmt = case.statement();

    // Oracle 2, first half: the read path, on the seeded graph.
    let db = seeded().await?;
    let seed = fingerprint(&db).await?;
    let read_path = db.session().query(&stmt).await;
    let after_read_path = fingerprint(&db).await?;

    // The statement through a write transaction, with authorization recorded.
    let verbs = record_verbs(&db)?;
    let tx = db.session().tx().await?;
    let written = tx.query(&stmt).await;
    let verb = verbs
        .lock()
        .map_err(|e| anyhow!("{e}"))?
        .first()
        .cloned()
        .unwrap_or_default();
    let committed = match &written {
        Ok(_) => tx.commit().await.map(|_| ()),
        Err(_) => {
            tx.rollback();
            Ok(())
        }
    };
    let after = fingerprint(&db).await?;
    let changed = after != seed;

    // Every violation is collected, so one oracle failing does not hide the
    // other's.
    let mut violations: Vec<String> = Vec::new();
    if changed {
        if read_path.is_ok() {
            violations.push("changed the graph, yet Session::query accepted it".to_owned());
        } else if after_read_path != seed {
            violations.push(format!(
                "Session::query refused it but the graph changed: {:?}",
                diff(&seed, &after_read_path)
            ));
        }
        if verb == "read" {
            violations
                .push("changed the graph, yet tx.query authorized it under `read`".to_owned());
        }
    }

    // Oracle 1: unrolling equivalence, or refusal. A read path that wrote has
    // already changed `after`, so the comparison runs on a database the
    // statement reached only through the transaction.
    match case.reference() {
        None => {
            if written.is_ok() || changed {
                violations.push(format!(
                    "a write in an expression subquery must be refused and change nothing: \
                     result ok={}, changed={changed} {:?}",
                    written.is_ok(),
                    diff(&seed, &after)
                ));
            }
        }
        Some(reference) => match (&written, committed) {
            (Err(e), _) => violations.push(format!("failed: {e}")),
            (Ok(_), Err(e)) => violations.push(format!("commit failed: {e}")),
            (Ok(_), Ok(())) => {
                let actual = if read_path.is_ok() && after_read_path != seed {
                    let fresh = seeded().await?;
                    let tx = fresh.session().tx().await?;
                    tx.query(&stmt).await?;
                    tx.commit().await?;
                    fingerprint(&fresh).await?
                } else {
                    after.clone()
                };
                let rdb = seeded().await?;
                let tx = rdb.session().tx().await?;
                for one in &reference {
                    tx.execute(one)
                        .await
                        .map_err(|e| anyhow!("reference `{one}` failed: {e}"))?;
                }
                tx.commit().await?;
                let expected = fingerprint(&rdb).await?;
                if actual != expected {
                    violations.push(format!(
                        "differs from running the write once per item ({} statements): {:?}",
                        reference.len(),
                        diff(&expected, &actual)
                    ));
                }
            }
        },
    }
    if violations.is_empty() {
        Ok(())
    } else {
        bail!("{stmt}\n  {}", violations.join("\n  "))
    }
}

/// Lines only in `expected` (`-`) and only in `actual` (`+`).
fn diff(expected: &[String], actual: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest: Vec<&String> = actual.iter().collect();
    for e in expected {
        if let Some(i) = rest.iter().position(|a| *a == e) {
            rest.remove(i);
        } else {
            out.push(format!("-{e}"));
        }
    }
    out.extend(rest.into_iter().map(|a| format!("+{a}")));
    out
}

/// Read-only statements, which must be accepted by `Session::query` and
/// authorized as `"read"`: the control half of oracle 2.
pub const READ_CONTROLS: &[&str] = &[
    "MATCH (n:D {anchor: true}) RETURN n.k AS k",
    "MATCH (n:S) WHERE COUNT { MATCH (n)-->() } > 0 RETURN n.k AS k",
    "UNWIND [1, 1, 2] AS x CALL { WITH x RETURN x * 2 AS y } RETURN y",
    "MATCH (n:D) RETURN n.k AS k UNION ALL MATCH (n:S) RETURN n.k AS k",
];

/// Oracle 2's control half.
///
/// # Errors
///
/// Returns the first control that is refused or not authorized as a read.
pub async fn check_read_controls() -> Result<()> {
    let db = seeded().await?;
    let verbs = record_verbs(&db)?;
    for stmt in READ_CONTROLS {
        db.session()
            .query(stmt)
            .await
            .map_err(|e| anyhow!("{stmt}: a read was refused: {e}"))?;
        verbs.lock().map_err(|e| anyhow!("{e}"))?.clear();
        let tx = db.session().tx().await?;
        tx.query(stmt).await?;
        tx.rollback();
        let seen = verbs.lock().map_err(|e| anyhow!("{e}"))?.clone();
        ensure!(
            seen.first().map(String::as_str) == Some("read"),
            "{stmt}: a read authorized as {seen:?}"
        );
    }
    Ok(())
}

/// The PR matrix: every context with every operation, the label alternating,
/// over `[1, 1, 2]`.
pub fn pr_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for (i, context) in CONTEXTS.iter().enumerate() {
        for (j, op) in WRITE_OPS.iter().enumerate() {
            cases.push(Case {
                op: *op,
                label: if (i + j) % 2 == 0 {
                    LabelKind::Declared
                } else {
                    LabelKind::Schemaless
                },
                context: *context,
                items: vec![1, 1, 2],
            });
        }
    }
    cases
}

/// `n` random cases from a fixed seed: any operation, label and context, over
/// a list of 0 to 4 items drawn from `1..=3`.
pub fn random_cases(n: usize, seed: u64) -> Vec<Case> {
    // A small xorshift: the cases must be reproducible from the seed alone.
    let mut state = seed.max(1);
    let mut next = move |bound: usize| -> usize {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % bound as u64).unwrap_or(0)
    };
    (0..n)
        .map(|_| {
            let len = next(5);
            Case {
                op: WRITE_OPS[next(WRITE_OPS.len())],
                label: if next(2) == 0 {
                    LabelKind::Declared
                } else {
                    LabelKind::Schemaless
                },
                context: CONTEXTS[next(CONTEXTS.len())],
                items: (0..len).map(|_| 1 + next(3) as i64).collect(),
            }
        })
        .collect()
}

/// Cells that fail for a confirmed, not yet fixed defect outside class K2.
///
/// The PR tier asserts each still fails, so a fix that turns one green fails
/// the test until its entry is removed here: the list can only shrink.
pub const KNOWN_DEFECTS: &[(Context, WriteOp, &str)] = &[];

fn known_defect(case: &Case) -> bool {
    KNOWN_DEFECTS
        .iter()
        .any(|(c, op, _)| *c == case.context && *op == case.op)
}

/// Runs `cases`, collecting every violation rather than stopping at the first.
/// A [`KNOWN_DEFECTS`] cell is expected to fail, and reported when it passes.
fn run_all(cases: &[Case]) -> Vec<String> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let mut failures = Vec::new();
    if let Err(e) = rt.block_on(check_read_controls()) {
        failures.push(format!("read controls: {e}"));
    }
    for case in cases {
        let outcome = rt.block_on(check(case));
        match (outcome, known_defect(case)) {
            (Err(e), false) => {
                failures.push(format!(
                    "{:?} {:?} {:?}: {e}",
                    case.context, case.op, case.label
                ));
            }
            // An empty or all-equal list can pass a known-defect cell for
            // free (nothing accumulates), so only a list that would expose
            // the defect is held to failing.
            (Ok(()), true) if exposes_known_defect(case) => failures.push(format!(
                "{:?} {:?} {:?}: listed in KNOWN_DEFECTS but now passes; remove the entry",
                case.context, case.op, case.label
            )),
            (Ok(()) | Err(_), _) => {}
        }
    }
    failures
}

/// Whether `case` would expose its [`KNOWN_DEFECTS`] entry: an accumulating
/// write over two or more items.
fn exposes_known_defect(case: &Case) -> bool {
    case.items.len() >= 2
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The PR tier: the fixed matrix.
    #[test]
    fn context_matrix_pr() {
        let cases = pr_cases();
        let failures = run_all(&cases);
        assert!(
            failures.is_empty(),
            "{} of {} context-matrix cases failed:\n{}",
            failures.len(),
            cases.len(),
            failures.join("\n\n")
        );
    }

    /// The nightly tier: random cases from a fixed seed. Run by the nightly
    /// `ignored-sweep` job (`scripts/ci/ignored_tests.py`).
    #[test]
    #[ignore = "nightly: CONTEXT_MATRIX_CASES random write-context cases"]
    fn context_matrix_nightly() {
        let n = std::env::var("CONTEXT_MATRIX_CASES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(400);
        let seed = std::env::var("CONTEXT_MATRIX_SEED")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0x5eed_c0de);
        let cases = random_cases(n, seed);
        let failures = run_all(&cases);
        assert!(
            failures.is_empty(),
            "{} of {} context-matrix cases failed (seed {seed:#x}):\n{}",
            failures.len(),
            cases.len(),
            failures.join("\n\n")
        );
    }

    /// The generator covers every context and operation in the PR tier.
    #[test]
    fn context_matrix_pr_covers_every_cell() {
        let cases = pr_cases();
        for c in CONTEXTS {
            for op in WRITE_OPS {
                assert!(
                    cases.iter().any(|k| k.context == c && k.op == op),
                    "{c:?} x {op:?} missing"
                );
            }
        }
        assert!(cases.iter().any(|k| k.label == LabelKind::Schemaless));
        assert!(
            cases
                .iter()
                .any(|k| k.items.windows(2).any(|w| w[0] == w[1]))
        );
    }
}
