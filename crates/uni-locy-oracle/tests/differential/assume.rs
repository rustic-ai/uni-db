// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A4: incremental `ASSUME` against a fresh evaluation of the mutated graph.
//!
//! The oracle's IR fixes each clause's base tuples at generation time, so it
//! cannot evaluate a hypothetical graph. The reference here is the engine
//! itself, without any hypothetical machinery: the same program evaluated on a
//! second database whose graph had the mutation committed. `ASSUME` reuses the
//! strata the mutation cannot affect (`uni_locy::incremental`); the fresh run
//! derives everything. Any difference in a `QUERY` answer is a reuse that was
//! not sound, or a recomputation that missed part of the change.
//!
//! Each case is a [`random_program_strategy`] program (recursion, negation,
//! FOLD, ALONG, BEST BY, PROB, binding families) and one random mutation from
//! a family chosen to hit a subset of the program's inputs: an edge of one
//! type created or deleted, a node created or deleted, an edge weight or a
//! node property set, a label removed, or something no rule reads. Floors
//! require both reused and recomputed strata, and answers the mutation
//! actually changed, so the run cannot pass vacuously.
//!
//! Both sides run under the same explicit budget ([`Budget`]: a timeout that
//! applies to the whole evaluation and to every operator inside it, and an
//! iteration cap), never the database's default limits. A case in which
//! either side exhausts its budget is inconclusive: it is neither a pass nor a
//! divergence, it is logged with its seed, and another case is drawn in its
//! place. A machine under heavy load used to make the slower side hit the
//! default 30 s operator limit and report "ASSUME timed out, fresh answered"
//! as a divergence.
//!
//! Replay a run with `ORACLE_RANDOM_SEED=<seed>` (printed at the start and in
//! every failure); `ORACLE_ASSUME_TIMEOUT_SECS` sets the per-evaluation
//! timeout (default 300).

// Rust guideline compliant

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::Result;
use proptest::strategy::{Strategy, ValueTree};
use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
use uni_common::Value;
use uni_db::locy::CommandResult;
use uni_db::{Uni, UniError};

type FactRow = std::collections::HashMap<String, Value>;
use uni_locy_oracle::eval::check_program;
use uni_locy_oracle::generator::random_program_strategy;
use uni_locy_oracle::ir::Generated;

use super::random::splitmix;

/// A cell independent of VIDs and map order: a node by its seeded `id`.
fn cell(v: &Value) -> String {
    match v {
        Value::Node(n) => format!("node:{:?}", n.properties.get("id")),
        Value::Edge(e) => {
            let mut props: Vec<String> = e
                .properties
                .iter()
                .map(|(k, v)| format!("{k}={v:?}"))
                .collect();
            props.sort();
            format!("edge:{}:{}", e.edge_type, props.join(","))
        }
        // MNOR / MPROD / MSUM fold in row order, and row order follows the
        // physical layout, which differs between the two databases; the last
        // bits of a float can differ with it. Compared to 12 significant
        // digits (the oracle's own PROB fixed point is coarser still).
        Value::Float(f) => format!("Float({f:.11e})"),
        Value::List(items) => format!("[{}]", items.iter().map(cell).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

fn canonical(rows: &[FactRow]) -> Vec<String> {
    let mut out: Vec<String> = rows
        .iter()
        .map(|row| {
            let mut cells: Vec<String> = row
                .iter()
                .map(|(k, v)| format!("{k}={}", cell(v)))
                .collect();
            cells.sort();
            cells.join(",")
        })
        .collect();
    out.sort();
    out
}

/// One random mutation over the generated graph and the family it is from.
fn mutation(node_count: i64, rng: &mut u64) -> (&'static str, String) {
    let n = node_count.max(2);
    let mut pick = || (splitmix(rng) % n as u64) as i64;
    let (x, y) = {
        let (a, b) = (pick(), pick());
        // New edges go to a greater id, as the generator's do, so a DAG stays
        // one (ALONG facts are per path and need acyclic input).
        if a < b {
            (a, b)
        } else if b < a {
            (b, a)
        } else {
            (0, n - 1)
        }
    };
    let w = 1 + (splitmix(rng) % 5) as i64;
    match splitmix(rng) % 10 {
        0 => (
            "create EDGE",
            format!(
                "MATCH (a:Node {{id: {x}}}), (b:Node {{id: {y}}}) CREATE (a)-[:EDGE {{w: {w}}}]->(b)"
            ),
        ),
        1 => (
            "create EDGE2",
            format!(
                "MATCH (a:Node {{id: {x}}}), (b:Node {{id: {y}}}) CREATE (a)-[:EDGE2 {{w: {w}}}]->(b)"
            ),
        ),
        2 => (
            "delete EDGE",
            format!("MATCH (a:Node {{id: {x}}})-[r:EDGE]->(:Node) DELETE r"),
        ),
        3 => (
            "delete EDGE2",
            format!("MATCH (a:Node {{id: {x}}})-[r:EDGE2]->(:Node) DELETE r"),
        ),
        4 => (
            "create node",
            format!(
                "MATCH (a:Node {{id: {x}}}) CREATE (a)-[:EDGE {{w: {w}}}]->(:Node {{id: {}, name: 's{}'}})",
                n + 100,
                n + 100
            ),
        ),
        5 => (
            "delete node",
            format!("MATCH (a:Node {{id: {x}}}) DETACH DELETE a"),
        ),
        6 => (
            "set weight",
            format!("MATCH (:Node {{id: {x}}})-[r]->(:Node) SET r.w = {w}"),
        ),
        7 => (
            "set name",
            format!("MATCH (a:Node {{id: {x}}}) SET a.name = 's{y}'"),
        ),
        8 => (
            "remove label",
            format!("MATCH (a:Node {{id: {x}}}) REMOVE a:Node"),
        ),
        _ => (
            "unrelated",
            format!(
                "MATCH (a:Node {{id: {x}}}) SET a.unused = {w} CREATE (:Other {{id: 999}})-[:OTHER]->(:Other)"
            ),
        ),
    }
}

/// Reuse counters over one subset of the compared cases.
#[derive(Debug, Default)]
struct Subset {
    cases: usize,
    reused: usize,
    evaluated: usize,
}

impl Subset {
    fn add(&mut self, (reused, evaluated): (usize, usize)) {
        self.cases += 1;
        self.reused += reused;
        self.evaluated += evaluated;
    }

    /// Reused strata as a percentage of all strata, for messages.
    fn reuse_pct(&self) -> f64 {
        let all = self.reused + self.evaluated;
        if all == 0 {
            0.0
        } else {
            100.0 * self.reused as f64 / all as f64
        }
    }
}

#[derive(Debug, Default)]
struct Totals {
    cases: usize,
    compared: usize,
    changed: usize,
    reused: usize,
    evaluated: usize,
    /// Compared cases whose program can reuse strata (no provenance tracker).
    eligible: Subset,
    /// Compared cases whose program runs with a provenance tracker, so the
    /// runtime never offers `ASSUME` a baseline to reuse.
    tracked: Subset,
    skipped_errors: usize,
    /// Cases in which a side exhausted its budget, with their seeds: neither
    /// passes nor divergences, and replaced by another draw.
    inconclusive: Vec<String>,
    families: BTreeMap<&'static str, usize>,
    divergences: Vec<String>,
}

/// The explicit budget one evaluation runs under; both sides of a case get
/// the same one.
#[derive(Debug, Clone, Copy)]
struct Budget {
    /// The whole evaluation's timeout, which every operator inside it also
    /// observes (`LocyBuilder::timeout`).
    timeout: Duration,
    /// The fixpoint iteration cap per recursive stratum.
    max_iterations: usize,
}

impl Budget {
    /// The budget for a normal run: `ORACLE_ASSUME_TIMEOUT_SECS` (default
    /// 300 s, ten times the database's default operator limit) and the
    /// default iteration cap.
    fn from_env() -> Self {
        let secs = std::env::var("ORACLE_ASSUME_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(300);
        Self {
            timeout: Duration::from_secs(secs),
            max_iterations: uni_db::locy::LocyConfig::default().max_iterations,
        }
    }
}

/// Every relation's `QUERY` answer with the reuse counters, or the error.
type Answer = std::result::Result<(Vec<Vec<String>>, (usize, usize)), UniError>;

/// Whether `e` reports an exhausted budget (time, iterations or memory)
/// rather than a failure of the program on this graph.
fn exhausted(e: &UniError) -> bool {
    matches!(
        e,
        UniError::LocyIncomplete { .. }
            | UniError::Timeout { .. }
            | UniError::MemoryLimitExceeded { .. }
    )
}

/// What one case's two answers mean.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// Both answered; compare them.
    Compare,
    /// Both failed with a non-budget error: the mutated graph is beyond the
    /// program (an ALONG cycle, a limit), and both say so.
    BothFailed,
    /// A side exhausted its budget: no verdict either way.
    Inconclusive(String),
    /// Exactly one side failed, for a reason other than its budget.
    Divergence(String),
}

/// Classify a case from its two answers. A budget exhaustion on either side
/// takes precedence over every other outcome: it says nothing about
/// soundness.
fn verdict(hypothetical: &Answer, fresh: &Answer) -> Verdict {
    match (hypothetical, fresh) {
        (Err(e), _) if exhausted(e) => Verdict::Inconclusive(format!("ASSUME side: {e}")),
        (_, Err(e)) if exhausted(e) => Verdict::Inconclusive(format!("fresh side: {e}")),
        (Ok(_), Ok(_)) => Verdict::Compare,
        (Err(_), Err(_)) => Verdict::BothFailed,
        (Ok(_), Err(e)) => Verdict::Divergence(format!("ASSUME answered, fresh failed: {e:#}")),
        (Err(e), Ok(_)) => Verdict::Divergence(format!("ASSUME failed, fresh answered: {e:#}")),
    }
}

/// Every relation's `QUERY` answer, in relation order, or the error.
async fn answers(db: &Uni, text: &str, budget: Budget) -> Answer {
    let result = db
        .session()
        .locy_with(text)
        .timeout(budget.timeout)
        .max_iterations(budget.max_iterations)
        .run()
        .await?;
    let rows = result
        .command_results
        .iter()
        .filter_map(|c| match c {
            CommandResult::Query(rows) => Some(canonical(rows)),
            // Each ASSUME's body is one QUERY (`THEN { QUERY r }`).
            CommandResult::Assume { results, .. } => match results.as_slice() {
                [CommandResult::Query(rows)] => Some(canonical(rows)),
                other => panic!("expected the ASSUME body's one QUERY, got {other:?}"),
            },
            _ => None,
        })
        .collect();
    let stats = result.stats();
    Ok((
        rows,
        (
            stats.hypothetical_strata_reused,
            stats.hypothetical_strata_evaluated,
        ),
    ))
}

async fn seeded(g: &Generated, mutation: Option<&str>) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(&g.base_graph_cypher).await?;
    if let Some(m) = mutation {
        tx.execute(m).await?;
    }
    tx.commit().await?;
    Ok(db)
}

/// How [`run_case_with`] runs a case; [`CaseSetup::normal`] for the oracle.
#[derive(Debug, Clone)]
struct CaseSetup {
    /// The ASSUME side's budget.
    hypothetical: Budget,
    /// The fresh side's budget.
    fresh: Budget,
    /// A mutation the fresh database gets instead of the ASSUME's own: only
    /// the tests of the harness itself set it, to seed a real divergence.
    fresh_mutation: Option<String>,
}

impl CaseSetup {
    /// Both sides under `budget`, the fresh side under the same mutation.
    fn normal(budget: Budget) -> Self {
        Self {
            hypothetical: budget,
            fresh: budget,
            fresh_mutation: None,
        }
    }
}

/// Whether a case was compared, or what else became of it.
#[derive(Debug, PartialEq, Eq)]
enum CaseOutcome {
    /// Not run: the program is outside the oracle, or its base evaluation
    /// failed.
    Skipped,
    /// Ran and was classified (compared, both failed, or a divergence).
    Classified,
    /// A side exhausted its budget.
    Inconclusive,
}

async fn run_case(
    g: &Generated,
    seed: u64,
    budget: Budget,
    totals: &mut Totals,
) -> Result<CaseOutcome> {
    run_case_with(g, seed, &CaseSetup::normal(budget), totals).await
}

async fn run_case_with(
    g: &Generated,
    seed: u64,
    setup: &CaseSetup,
    totals: &mut Totals,
) -> Result<CaseOutcome> {
    if check_program(&g.oracle_rules).is_err() {
        return Ok(CaseOutcome::Skipped);
    }
    let mut rels: Vec<&String> = g.key_schema.keys().collect();
    rels.sort();
    if rels.is_empty() {
        return Ok(CaseOutcome::Skipped);
    }
    let node_count = g.base_graph_cypher.matches(":Node {id:").count() as i64;
    let mut rng = seed;
    let (family, m) = mutation(node_count, &mut rng);

    let queries: Vec<String> = rels.iter().map(|r| format!("QUERY {r}")).collect();
    let base_db = seeded(g, None).await?;
    let base = match answers(
        &base_db,
        &format!("{}\n{}", g.program_text, queries.join("\n")),
        setup.fresh,
    )
    .await
    {
        Ok((base, _)) => base,
        Err(e) if exhausted(&e) => {
            totals
                .inconclusive
                .push(format!("case seed {seed}: base evaluation: {e}"));
            return Ok(CaseOutcome::Inconclusive);
        }
        Err(_) => {
            totals.skipped_errors += 1;
            return Ok(CaseOutcome::Skipped);
        }
    };
    let assume_text = format!(
        "{}\n{}",
        g.program_text,
        rels.iter()
            .map(|r| format!("ASSUME {{ {m} }} THEN {{ QUERY {r} }}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Whether the runtime will offer this program a baseline to reuse: the
    // engine's own predicate over the same text it is about to run.
    let tracked = base_db
        .session()
        .compile_locy(&assume_text)
        .map(|p| p.needs_provenance_tracker());
    let hypothetical = answers(&base_db, &assume_text, setup.hypothetical).await;
    let fresh_db = seeded(g, Some(setup.fresh_mutation.as_deref().unwrap_or(&m))).await?;
    let fresh = answers(
        &fresh_db,
        &format!("{}\n{}", g.program_text, queries.join("\n")),
        setup.fresh,
    )
    .await;
    match verdict(&hypothetical, &fresh) {
        Verdict::Inconclusive(why) => {
            totals.inconclusive.push(format!(
                "case seed {seed} [{family}]: {why} (budget {:?} / {:?})",
                setup.hypothetical, setup.fresh
            ));
            return Ok(CaseOutcome::Inconclusive);
        }
        Verdict::BothFailed => {
            totals.cases += 1;
            *totals.families.entry(family).or_default() += 1;
            totals.skipped_errors += 1;
            return Ok(CaseOutcome::Classified);
        }
        Verdict::Divergence(why) => {
            totals.cases += 1;
            *totals.families.entry(family).or_default() += 1;
            totals.divergences.push(format!(
                "[{family}] case seed {seed}: {why}\n   mutation: {m}\n{}",
                g.program_text
            ));
            return Ok(CaseOutcome::Classified);
        }
        Verdict::Compare => {}
    }
    totals.cases += 1;
    *totals.families.entry(family).or_default() += 1;
    match (hypothetical, fresh) {
        (Ok((got, stats)), Ok((want, _))) => {
            totals.compared += 1;
            totals.reused += stats.0;
            totals.evaluated += stats.1;
            // It ran, so it compiled.
            match tracked {
                Ok(true) => totals.tracked.add(stats),
                Ok(false) => totals.eligible.add(stats),
                Err(e) => anyhow::bail!("ASSUME ran but did not compile: {e}"),
            }
            if want != base {
                totals.changed += 1;
            }
            for ((rel, got), want) in rels.iter().zip(&got).zip(&want) {
                if got != want {
                    totals.divergences.push(format!(
                        "[{family}] case seed {seed} {rel}: assume {got:?}\n   fresh {want:?}\n   mutation: {m}\n   program:\n{}\n   graph: {}",
                        g.program_text, g.base_graph_cypher
                    ));
                }
            }
        }
        _ => unreachable!("verdict() returned Compare only when both answered"),
    }
    Ok(CaseOutcome::Classified)
}

fn drive(cases: u32) {
    let seed = std::env::var("ORACLE_RANDOM_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64)
        });
    let started = Instant::now();
    eprintln!("[oracle:assume] seed={seed} (ORACLE_RANDOM_SEED replays) cases={cases}");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let mut state = seed;
    let bytes: Vec<u8> = (0..4)
        .flat_map(|_| splitmix(&mut state).to_le_bytes())
        .collect();
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &bytes),
    );
    let strategy = random_program_strategy();
    let budget = Budget::from_env();
    let mut totals = Totals::default();
    // An inconclusive case is replaced by another draw, up to as many
    // replacements as there are cases; past that the run reports how many
    // were inconclusive instead of passing on too few.
    let mut drawn = 0_u32;
    let mut done = 0_u32;
    while done < cases && drawn < cases * 2 {
        drawn += 1;
        let g = strategy
            .new_tree(&mut runner)
            .expect("the strategy draws a program")
            .current();
        let case_seed = splitmix(&mut state);
        let outcome = rt
            .block_on(run_case(&g, case_seed, budget, &mut totals))
            .unwrap_or_else(|e| {
                panic!(
                    "seed={seed} case seed {case_seed}: infrastructure failure: {e}\n{}",
                    g.program_text
                )
            });
        match outcome {
            CaseOutcome::Inconclusive => eprintln!(
                "[oracle:assume] seed={seed}: inconclusive, drawing another case: {}",
                totals.inconclusive.last().map_or("", String::as_str)
            ),
            CaseOutcome::Skipped | CaseOutcome::Classified => done += 1,
        }
    }
    eprintln!(
        "[oracle:assume] {} cases in {:.1?}: compared {}, answers changed by the mutation {}, \
         strata reused {} / evaluated {}, reuse-eligible cases {} (reused {} / evaluated {}, \
         {:.1}%), tracked cases {} (reused {} / evaluated {}), both-error {}, inconclusive {}, \
         families {:?}, divergences {}",
        totals.cases,
        started.elapsed(),
        totals.compared,
        totals.changed,
        totals.reused,
        totals.evaluated,
        totals.eligible.cases,
        totals.eligible.reused,
        totals.eligible.evaluated,
        totals.eligible.reuse_pct(),
        totals.tracked.cases,
        totals.tracked.reused,
        totals.tracked.evaluated,
        totals.skipped_errors,
        totals.inconclusive.len(),
        totals.families,
        totals.divergences.len()
    );
    // Every check runs and every failure is reported together: a divergence
    // (which an unsound reuse usually also causes) must not hide that the
    // tracked-reuse pin fired, or the reverse.
    let mut failures: Vec<String> = Vec::new();
    if !totals.divergences.is_empty() {
        failures.push(format!(
            "{} divergences; first:\n{}",
            totals.divergences.len(),
            totals
                .divergences
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n\n")
        ));
    }
    if done < cases {
        failures.push(format!(
            "only {done} of {cases} cases reached a verdict: {} draws were inconclusive \
             (a side exhausted the {budget:?} budget; raise ORACLE_ASSUME_TIMEOUT_SECS). \
             first: {:?}",
            totals.inconclusive.len(),
            totals.inconclusive.iter().take(3).collect::<Vec<_>>()
        ));
    }
    // Floors: reuse must engage, recomputation must happen, and the mutation
    // must change answers, or agreement proves nothing.
    let n = totals.compared.max(1);
    if totals.compared * 2 < totals.cases {
        failures.push(format!("too few compared: {totals:?}"));
    }
    // Reuse is only possible where the runtime offers a baseline: a program
    // with a provenance tracker (an MNOR / MPROD fold, or EXPLAIN) never
    // gets one, so the reuse floor is taken over the other programs only,
    // and needs enough of them that it cannot hold vacuously.
    let min_eligible = (totals.compared / 6).max(3);
    let e = &totals.eligible;
    if e.cases < min_eligible {
        failures.push(format!(
            "only {} of {} compared cases can reuse strata (no provenance tracker); the \
             reuse floor needs at least {min_eligible}. eligible {:?}, tracked {:?}",
            e.cases, totals.compared, e, totals.tracked
        ));
    }
    if e.reused * 100 < 10 * (e.reused + e.evaluated) {
        failures.push(format!(
            "reuse-eligible cases reused {} of {} strata ({:.1}%), below the 10% floor. \
             eligible {:?}, tracked {:?}",
            e.reused,
            e.reused + e.evaluated,
            e.reuse_pct(),
            e,
            totals.tracked
        ));
    }
    // Pins today's behavior: with a provenance tracker the runtime skips the
    // top-level baseline, and a hypothetical state that records provenance
    // reuses nothing either, so nothing is reused. Expected to change if
    // baseline reuse is ever made sound under provenance; update this then.
    // It needs tracked cases to mean anything.
    if totals.tracked.cases == 0 {
        failures.push(format!(
            "no compared case runs with a provenance tracker, so the tracked-reuse pin is \
             vacuous. tracked {:?}, eligible {:?}",
            totals.tracked, totals.eligible
        ));
    }
    if totals.tracked.reused != 0 {
        failures.push(format!(
            "programs with a provenance tracker reused {} strata, but the runtime gives them \
             no baseline (impl_locy.rs, `enable_top_level_baseline`) and reuses nothing in a \
             state that records provenance (`re_evaluate_strata_reusing`). If baseline reuse \
             was made sound under provenance, this pin is expected to change. tracked {:?}, \
             eligible {:?}",
            totals.tracked.reused, totals.tracked, totals.eligible
        ));
    }
    if totals.evaluated * 100 < 10 * (totals.reused + totals.evaluated) {
        failures.push(format!("too little recomputation: {totals:?}"));
    }
    if totals.changed * 100 < 20 * n {
        failures.push(format!(
            "too few answers changed by the mutation: {totals:?}"
        ));
    }
    assert!(
        failures.is_empty(),
        "seed={seed}: {} check(s) failed:\n- {}",
        failures.len(),
        failures.join("\n- ")
    );
}

fn assume_cases(default: u32) -> u32 {
    std::env::var("ORACLE_ASSUME_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// `ASSUME` answers equal a fresh evaluation of the mutated graph.
#[test]
fn assume_matches_a_fresh_evaluation() {
    drive(assume_cases(48));
}

/// The same at soak volume (`ORACLE_ASSUME_CASES`, default 500).
#[test]
#[ignore = "soak: incremental ASSUME against fresh evaluation"]
fn assume_soak() {
    drive(assume_cases(500));
}

/// Draw `n` programs from a fixed seed, for the harness's own tests.
fn fixed_programs(n: usize) -> Vec<Generated> {
    let mut state = 0x5eed_u64;
    let bytes: Vec<u8> = (0..4)
        .flat_map(|_| splitmix(&mut state).to_le_bytes())
        .collect();
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &bytes),
    );
    let strategy = random_program_strategy();
    (0..n)
        .map(|_| {
            strategy
                .new_tree(&mut runner)
                .expect("the strategy draws a program")
                .current()
        })
        .collect()
}

/// A budget exhausted on one side is inconclusive whatever the other side
/// did; a real disagreement is still a divergence.
#[test]
fn verdict_separates_exhausted_budgets_from_divergences() {
    let answered: Answer = Ok((vec![vec!["x".to_owned()]], (0, 1)));
    let timed_out = || -> Answer { Err(UniError::Timeout { timeout_ms: 1 }) };
    let failed = || -> Answer {
        Err(UniError::Query {
            message: "an ALONG cycle".to_owned(),
            query: None,
        })
    };
    assert!(matches!(
        verdict(&timed_out(), &answered),
        Verdict::Inconclusive(_)
    ));
    assert!(matches!(
        verdict(&answered, &timed_out()),
        Verdict::Inconclusive(_)
    ));
    assert!(matches!(
        verdict(&timed_out(), &failed()),
        Verdict::Inconclusive(_)
    ));
    assert_eq!(verdict(&answered, &answered), Verdict::Compare);
    assert_eq!(verdict(&failed(), &failed()), Verdict::BothFailed);
    assert!(matches!(
        verdict(&failed(), &answered),
        Verdict::Divergence(_)
    ));
    assert!(matches!(
        verdict(&answered, &failed()),
        Verdict::Divergence(_)
    ));
}

/// End to end: a forced timeout on the ASSUME side alone makes every case
/// inconclusive, never a divergence and never a compared pass.
#[test]
fn a_forced_timeout_on_one_side_is_inconclusive() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let generous = Budget::from_env();
    let setup = CaseSetup {
        hypothetical: Budget {
            timeout: Duration::from_nanos(1),
            ..generous
        },
        fresh: generous,
        fresh_mutation: None,
    };
    let mut totals = Totals::default();
    let mut inconclusive = 0;
    for (i, g) in fixed_programs(12).iter().enumerate() {
        let outcome = rt
            .block_on(run_case_with(g, i as u64, &setup, &mut totals))
            .expect("the harness runs");
        if outcome == CaseOutcome::Inconclusive {
            inconclusive += 1;
        } else {
            assert_eq!(outcome, CaseOutcome::Skipped, "{totals:?}");
        }
    }
    assert!(inconclusive >= 3, "too few cases ran: {totals:?}");
    assert!(totals.divergences.is_empty(), "{:?}", totals.divergences);
    assert_eq!(totals.compared, 0, "{totals:?}");
    assert_eq!(totals.inconclusive.len(), inconclusive);
}

/// End to end: a fresh database given a different mutation than the ASSUME
/// (every node deleted) disagrees with it, and the harness reports that as a
/// divergence under the normal budget.
#[test]
fn a_seeded_mismatch_is_reported_as_a_divergence() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let setup = CaseSetup {
        fresh_mutation: Some("MATCH (a:Node) DETACH DELETE a".to_owned()),
        ..CaseSetup::normal(Budget::from_env())
    };
    let mut totals = Totals::default();
    for (i, g) in fixed_programs(24).iter().enumerate() {
        rt.block_on(run_case_with(g, i as u64, &setup, &mut totals))
            .expect("the harness runs");
        if !totals.divergences.is_empty() {
            break;
        }
    }
    assert!(
        !totals.divergences.is_empty(),
        "a deliberate mismatch was not reported: {totals:?}"
    );
    assert!(totals.inconclusive.is_empty(), "{:?}", totals.inconclusive);
}
