// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Plugin optimizer rules: physical rules run on every finished physical
//! plan (Cypher, Locy clause bodies, PROFILE), in precedence order, under a
//! schema-preservation check; logical-phase registrations are refused,
//! because uni builds no DataFusion logical plan for a rule to rewrite.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::common::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use uni_db::{PluginRefusal, Uni, UniError};
use uni_plugin::traits::operator::{OptimizerPhase, OptimizerRuleProvider};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, ProvidedSurfaces, Scope, SideEffects,
};

/// What a test rule does to the plan it is given.
#[derive(Clone, Copy, Debug)]
enum Action {
    /// Return the plan unchanged.
    Keep,
    /// Project away every column but the first.
    DropColumns,
}

#[derive(Debug)]
struct TestRule {
    name: String,
    runs: Arc<AtomicUsize>,
    order: Arc<Mutex<Vec<String>>>,
    action: Action,
}

impl PhysicalOptimizerRule for TestRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        {
            let mut o = self.order.lock().expect("order mutex");
            if o.last() != Some(&self.name) || o.len() < 2 {
                o.push(self.name.clone());
            }
        }
        match self.action {
            Action::Keep => Ok(plan),
            Action::DropColumns => {
                if plan.schema().fields().len() < 2 {
                    return Ok(plan);
                }
                let first = plan.schema().field(0).name().clone();
                let col = datafusion::physical_expr::expressions::col(&first, &plan.schema())?;
                Ok(Arc::new(ProjectionExec::try_new(vec![(col, first)], plan)?))
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema_check(&self) -> bool {
        true
    }
}

struct Provider {
    phase: OptimizerPhase,
    precedence: i32,
    rule: Arc<TestRule>,
}

impl OptimizerRuleProvider for Provider {
    fn physical_rule(&self) -> Option<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        Some(Arc::clone(&self.rule) as _)
    }
    fn phase(&self) -> OptimizerPhase {
        self.phase
    }
    fn precedence(&self) -> i32 {
        self.precedence
    }
}

struct RulePlugin {
    manifest: PluginManifest,
    providers: Vec<Arc<Provider>>,
}

impl RulePlugin {
    fn new(id: &str, providers: Vec<Arc<Provider>>) -> Self {
        Self {
            manifest: PluginManifest {
                id: PluginId::new(id),
                version: "0.1.0".parse().expect("static version"),
                abi: AbiRange::parse("^1").expect("static abi"),
                depends_on: vec![],
                capabilities: CapabilitySet::from_iter_of([Capability::Operator]),
                determinism: Determinism::Pure,
                side_effects: SideEffects::ReadOnly,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides: ProvidedSurfaces::default(),
                docs: String::new(),
                metadata: BTreeMap::new(),
            },
            providers,
        }
    }
}

impl Plugin for RulePlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }
    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        for p in &self.providers {
            r.optimizer_rule(Arc::clone(p) as _)?;
        }
        Ok(())
    }
}

struct Probe {
    runs: Arc<AtomicUsize>,
    order: Arc<Mutex<Vec<String>>>,
}

fn provider(
    name: &str,
    phase: OptimizerPhase,
    precedence: i32,
    action: Action,
) -> (Arc<Provider>, Probe) {
    let runs = Arc::new(AtomicUsize::new(0));
    let order = Arc::new(Mutex::new(Vec::new()));
    let rule = Arc::new(TestRule {
        name: name.to_owned(),
        runs: Arc::clone(&runs),
        order: Arc::clone(&order),
        action,
    });
    (
        Arc::new(Provider {
            phase,
            precedence,
            rule,
        }),
        Probe { runs, order },
    )
}

async fn seeded_db() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (:Opt {x: 1, y: 2})-[:R]->(:Opt {x: 2, y: 3})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

#[tokio::test]
async fn physical_rule_runs_on_cypher_query() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let (p, probe) = provider("count_cypher", OptimizerPhase::Physical, 0, Action::Keep);
    db.add_plugin(RulePlugin::new("optc", vec![p]))?;
    let rows = db
        .session()
        .query("MATCH (n:Opt) WHERE n.x = 1 RETURN n.y AS y")
        .await?;
    assert_eq!(rows.rows()[0].get::<i64>("y")?, 2);
    assert!(probe.runs.load(Ordering::SeqCst) > 0, "the rule never ran");
    Ok(())
}

#[tokio::test]
async fn physical_rule_runs_on_locy_clause_body() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let (p, probe) = provider("count_locy", OptimizerPhase::Physical, 0, Action::Keep);
    db.add_plugin(RulePlugin::new("optl", vec![p]))?;
    let before = probe.runs.load(Ordering::SeqCst);
    let res = db
        .session()
        .locy(
            "CREATE RULE linked AS MATCH (a:Opt)-[:R]->(b:Opt) YIELD KEY a, KEY b\n\
             QUERY linked RETURN a, b",
        )
        .await?;
    assert!(res.rows().is_some_and(|r| !r.is_empty()));
    assert!(
        probe.runs.load(Ordering::SeqCst) > before,
        "the rule never ran on the Locy clause body"
    );
    Ok(())
}

/// EXPLAIN builds the physical plan to refuse what running the statement
/// would refuse (`Executor::check_plan`) and then drops it: the rules run on
/// that plan, and EXPLAIN still renders the logical plan, unchanged by them.
#[tokio::test]
async fn physical_rule_runs_on_explain_without_changing_its_output() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let cypher = "MATCH (n:Opt) RETURN n.x AS x";
    let plain = db.session().query_with(cypher).explain().await?.plan_text;
    let (p, probe) = provider("count_explain", OptimizerPhase::Physical, 0, Action::Keep);
    db.add_plugin(RulePlugin::new("optx", vec![p]))?;
    let with_rule = db.session().query_with(cypher).explain().await?.plan_text;
    assert!(
        probe.runs.load(Ordering::SeqCst) > 0,
        "EXPLAIN builds the physical plan, so the rule runs"
    );
    assert_eq!(plain, with_rule, "EXPLAIN renders the logical plan");
    Ok(())
}

/// A rule that breaks the schema fails EXPLAIN as it fails running the
/// statement: EXPLAIN builds the same physical plan.
#[tokio::test]
async fn a_schema_changing_rule_fails_explain_as_it_fails_the_query() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let (p, _probe) = provider(
        "drop_explain",
        OptimizerPhase::Physical,
        0,
        Action::DropColumns,
    );
    db.add_plugin(RulePlugin::new("optd", vec![p]))?;
    let cypher = "MATCH (n:Opt) RETURN n.x AS x, n.y AS y";
    let run = db
        .session()
        .query(cypher)
        .await
        .expect_err("the rule breaks the schema");
    let explain = db
        .session()
        .query_with(cypher)
        .explain()
        .await
        .expect_err("EXPLAIN builds the same physical plan");
    assert!(run.to_string().contains("drop_explain"), "{run}");
    assert!(explain.to_string().contains("drop_explain"), "{explain}");
    Ok(())
}

/// PROFILE executes the physical plan, so the rules run there too.
#[tokio::test]
async fn physical_rule_runs_on_profile() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let (p, probe) = provider("count_profile", OptimizerPhase::Physical, 0, Action::Keep);
    db.add_plugin(RulePlugin::new("opte", vec![p]))?;
    let _ = db
        .session()
        .query_with("MATCH (n:Opt) RETURN n.x AS x")
        .profile()
        .await?;
    assert!(
        probe.runs.load(Ordering::SeqCst) > 0,
        "PROFILE skipped the rule"
    );
    Ok(())
}

#[tokio::test]
async fn physical_rules_run_in_precedence_order() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let shared = Arc::new(Mutex::new(Vec::new()));
    let mk = |name: &str, prec: i32| {
        let rule = Arc::new(TestRule {
            name: name.to_owned(),
            runs: Arc::new(AtomicUsize::new(0)),
            order: Arc::clone(&shared),
            action: Action::Keep,
        });
        Arc::new(Provider {
            phase: OptimizerPhase::Physical,
            precedence: prec,
            rule,
        })
    };
    // Registered high precedence first; the lower one must run first.
    db.add_plugin(RulePlugin::new("optp", vec![mk("p10", 10), mk("pm5", -5)]))?;
    shared.lock().expect("mutex").clear();
    db.session().query("RETURN 1 AS one").await?;
    let order = shared.lock().expect("mutex").clone();
    assert!(order.len() >= 2, "both rules ran: {order:?}");
    assert_eq!(&order[..2], &["pm5".to_owned(), "p10".to_owned()]);
    Ok(())
}

#[tokio::test]
async fn physical_rule_changing_schema_is_refused() -> anyhow::Result<()> {
    let db = seeded_db().await?;
    let (p, _probe) = provider(
        "drop_cols",
        OptimizerPhase::Physical,
        0,
        Action::DropColumns,
    );
    db.add_plugin(RulePlugin::new("opts", vec![p]))?;
    let err = db
        .session()
        .query("MATCH (n:Opt) RETURN n.x AS x, n.y AS y")
        .await
        .expect_err("a rule that changes the plan schema must fail the query");
    let msg = err.to_string();
    assert!(msg.contains("drop_cols"), "error names the rule: {msg}");
    assert!(msg.contains("schema"), "error says why: {msg}");
    Ok(())
}

fn refusal(err: &UniError) -> Option<PluginRefusal> {
    match err {
        UniError::PluginRefused { reason, .. } => Some(*reason),
        _ => None,
    }
}

#[tokio::test]
async fn logical_rule_registration_is_refused() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let (p, _) = provider("logical", OptimizerPhase::Logical, 0, Action::Keep);
    let err = db
        .add_plugin(RulePlugin::new("optlog", vec![p]))
        .expect_err("a logical-phase rule can never run and must be refused");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::SurfaceUnsupported),
        "got {err:?}"
    );
    assert!(
        err.to_string().contains("Physical"),
        "says what to do: {err}"
    );
    assert!(db.plugin(&PluginId::new("optlog")).is_none());
    assert!(db.plugin_registry().optimizer_rules().is_empty());
    Ok(())
}

#[tokio::test]
async fn both_phase_rule_registration_is_refused() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let (p, _) = provider("both", OptimizerPhase::Both, 0, Action::Keep);
    let err = db
        .add_plugin(RulePlugin::new("optboth", vec![p]))
        .expect_err("a both-phase rule must be refused");
    assert_eq!(refusal(&err), Some(PluginRefusal::SurfaceUnsupported));
    assert!(db.plugin_registry().optimizer_rules().is_empty());
    Ok(())
}

#[tokio::test]
async fn builtin_registers_no_optimizer_rules() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    assert!(db.plugin_registry().optimizer_rules().is_empty());
    Ok(())
}
