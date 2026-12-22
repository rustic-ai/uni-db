// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `CREATE MODEL ... CALIBRATION <method>` is a contract, not a label.
//!
//! A declared method other than `none` says "this model is served through a
//! fitted calibrator of that method". The parameters of such a calibrator come
//! from a `CALIBRATE` fit, so the declaration can only be honoured when the
//! classifier registered under the model's name carries one. Evaluation refuses
//! to start otherwise: the declaration used to change no probability and only
//! silenced the uncalibrated-model warnings.
//!
//! Also covered: `CALIBRATE` fits on the base classifier's raw outputs, methods
//! with no binary implementation are refused at compile time, the model-output
//! memo does not serve a value computed under another calibrator, and the
//! remaining `CREATE MODEL` clauses are honoured or refused.

use anyhow::Result;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use uni_db::locy::{CommandResult, LocyConfig};
use uni_db::{Uni, UniError, Value};
use uni_locy::calibration::{Calibrator, ConformalPredictor, PlattScaling};
use uni_locy::{CalibratedClassifier, MockClassifier, NeuralClassifier};

const PLATT: PlattScaling = PlattScaling { a: 0.5, b: 0.0 };

fn sigmoid(x: f64) -> f64 {
    1.0 / (1.0 + (-x).exp())
}

fn logit(p: f64) -> f64 {
    (p / (1.0 - p)).ln()
}

/// `PLATT` applied to the mock's constant 0.9: `sigmoid(0.5 * logit(0.9))`.
fn platt_of_0_9() -> f64 {
    sigmoid(PLATT.a * logit(0.9) + PLATT.b)
}

fn model(calibration: &str) -> String {
    format!(
        "CREATE MODEL scorer AS INPUT (s) OUTPUT PROB risk \
         USING xervo('classify/scorer') {calibration}\n"
    )
}

const RULE: &str = "CREATE RULE risky AS MATCH (s:Supplier) YIELD KEY s, scorer(s) AS risk PROB\n";
const QUERY: &str = "QUERY risky RETURN s.name AS name, risk\n";

fn bare(value: f64) -> Arc<dyn NeuralClassifier> {
    Arc::new(MockClassifier::constant("mock/constant", value))
}

fn wrapped(value: f64, calibrator: Arc<dyn Calibrator>) -> Arc<dyn NeuralClassifier> {
    Arc::new(CalibratedClassifier::new("scorer", bare(value), calibrator))
}

fn config_with(classifier: Arc<dyn NeuralClassifier>) -> LocyConfig {
    let mut c = LocyConfig {
        neural_predicates_preview: true,
        ..Default::default()
    };
    c.classifier_registry
        .insert("scorer".to_string(), classifier);
    c
}

async fn db_with_suppliers(names: &[&str]) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    for name in names {
        tx.execute(&format!("CREATE (:Supplier {{name: '{name}'}})"))
            .await?;
    }
    tx.commit().await?;
    Ok(db)
}

fn risks(rows: &[uni_db::locy::FactRow]) -> Vec<f64> {
    let mut out: Vec<f64> = rows
        .iter()
        .map(|r| r.get("risk").and_then(Value::as_f64).unwrap_or(f64::NAN))
        .collect();
    out.sort_by(f64::total_cmp);
    out
}

fn assert_calibration_refused(err: &UniError, declared: &str, registered: &str) {
    match err {
        UniError::ModelCalibrationNotRegistered {
            model,
            declared: d,
            registered: r,
        } => {
            assert_eq!(model, "scorer");
            assert_eq!(d, declared);
            assert_eq!(r, registered);
        }
        other => panic!("expected ModelCalibrationNotRegistered, got {other:?}"),
    }
    let msg = err.to_string();
    for needle in ["CALIBRATE scorer", "CalibratedClassifier", "calibrator="] {
        assert!(msg.contains(needle), "message lacks {needle:?}: {msg}");
    }
}

#[tokio::test]
async fn declared_calibration_without_calibrator_is_refused() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION platt_scaling"));
    let result = db
        .session()
        .locy_with(&program)
        .with_config(config_with(bare(0.9)))
        .run()
        .await;
    let err = result.expect_err("a declared calibration with a bare classifier must refuse");
    assert_calibration_refused(&err, "platt_scaling", "a classifier with no calibrator");
    Ok(())
}

#[tokio::test]
async fn declared_calibration_with_no_classifier_is_refused() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION platt_scaling"));
    let config = LocyConfig {
        neural_predicates_preview: true,
        ..Default::default()
    };
    let err = db
        .session()
        .locy_with(&program)
        .with_config(config)
        .run()
        .await
        .expect_err("no classifier registered");
    assert_calibration_refused(&err, "platt_scaling", "no classifier");
    Ok(())
}

#[tokio::test]
async fn declared_calibration_method_mismatch_is_refused() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION isotonic_regression"));
    let err = db
        .session()
        .locy_with(&program)
        .with_config(config_with(wrapped(0.9, Arc::new(PLATT))))
        .run()
        .await
        .expect_err("an isotonic declaration served by a Platt calibrator must refuse");
    assert_calibration_refused(
        &err,
        "isotonic_regression",
        "a classifier with a Platt calibrator",
    );
    Ok(())
}

#[tokio::test]
async fn declared_conformal_alpha_mismatch_is_refused() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION conformal(0.05)"));
    let calibrator = Arc::new(ConformalPredictor {
        alpha: 0.1,
        quantile: 0.05,
    });
    let err = db
        .session()
        .locy_with(&program)
        .with_config(config_with(wrapped(0.9, calibrator)))
        .run()
        .await
        .expect_err("a conformal(0.05) declaration served at alpha 0.1 must refuse");
    assert_calibration_refused(
        &err,
        "conformal(0.05)",
        "a classifier with a conformal calibrator at alpha 0.1",
    );
    Ok(())
}

/// The refusal holds on the transaction path too.
#[tokio::test]
async fn declared_calibration_without_calibrator_is_refused_in_transaction() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION platt_scaling"));
    let tx = db.session().tx().await?;
    let err = tx
        .locy_with(&program)
        .with_config(config_with(bare(0.9)))
        .run()
        .await
        .expect_err("transaction path must refuse as well");
    assert_calibration_refused(&err, "platt_scaling", "a classifier with no calibrator");
    tx.rollback();
    Ok(())
}

/// Control: with a matching calibrator registered, the PROB column carries
/// the calibrated value and MNOR composes calibrated values.
#[tokio::test]
async fn declared_calibration_with_matching_calibrator_feeds_prob_and_mnor() -> Result<()> {
    let db = db_with_suppliers(&["A", "B"]).await?;
    let program = format!(
        "{}{RULE}\
         CREATE RULE any_risk AS MATCH (s:Supplier) WHERE s IS risky \
         FOLD total = MNOR(risk) YIELD total\n\
         {QUERY}",
        model("CALIBRATION platt_scaling")
    );
    let result = db
        .session()
        .locy_with(&program)
        .with_config(config_with(wrapped(0.9, Arc::new(PLATT))))
        .run()
        .await?;
    let p = platt_of_0_9();
    let got = risks(result.rows().expect("rows"));
    assert_eq!(got.len(), 2);
    for r in &got {
        assert!((r - p).abs() < 1e-9, "risk {r} != calibrated {p}");
    }
    let total = result
        .evaluated_rules()
        .get("any_risk")
        .and_then(|rows| rows.first())
        .and_then(|row| row.get("total"))
        .and_then(Value::as_f64)
        .expect("any_risk.total");
    let expected = 1.0 - (1.0 - p).powi(2);
    assert!(
        (total - expected).abs() < 1e-9,
        "MNOR {total} != {expected}"
    );
    Ok(())
}

fn calibration_samples() -> &'static str {
    "UNWIND range(0, 39) AS i CREATE (:Sample {idx: i, label: i % 2 = 0})"
}

fn calibrate_program(method: &str) -> String {
    format!(
        "{}CALIBRATE scorer ON MATCH (s:Sample) TARGET s.label METHOD {method} HOLDOUT 0.25\n",
        model("")
    )
}

/// `CALIBRATE` over a classifier already wrapped in a calibrator fits on the
/// base classifier's outputs: `raw_brier` describes those, not the wrapped
/// classifier's calibrated outputs.
#[tokio::test]
async fn calibrate_fits_on_raw_outputs_of_wrapped_classifier() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(calibration_samples()).await?;
    tx.commit().await?;
    let result = db
        .session()
        .locy_with(&calibrate_program("platt_scaling"))
        .with_config(config_with(wrapped(0.9, Arc::new(PLATT))))
        .run()
        .await?;
    let cal = result
        .command_results()
        .iter()
        .find_map(|r| match r {
            CommandResult::Calibrate(c) => Some(c.clone()),
            _ => None,
        })
        .expect("calibrate result");
    // Half the holdout rows are positive: Brier of a constant 0.9 is
    // ((0.9 - 1)^2 + (0.9 - 0)^2) / 2 = 0.41.
    assert!(
        (cal.raw_brier - 0.41).abs() < 1e-9,
        "raw_brier {} describes calibrated outputs, not the base classifier's",
        cal.raw_brier
    );
    Ok(())
}

/// A counting classifier, so a test can show that nothing ran.
fn counting(value: f64) -> (Arc<dyn NeuralClassifier>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    let classifier: Arc<dyn NeuralClassifier> =
        Arc::new(MockClassifier::new("mock/counting", move |_| {
            c.fetch_add(1, Ordering::Relaxed);
            value
        }));
    (classifier, calls)
}

fn assert_compile_error(err: &UniError, needles: &[&str]) {
    let msg = err.to_string();
    assert!(
        matches!(err, UniError::Query { .. }) && msg.contains("LocyCompileError"),
        "expected a compile error, got {err:?}"
    );
    for needle in needles {
        assert!(msg.contains(needle), "message lacks {needle:?}: {msg}");
    }
}

#[tokio::test]
async fn calibrate_method_dirichlet_refused_at_compile() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(calibration_samples()).await?;
    tx.commit().await?;
    let (classifier, calls) = counting(0.9);
    let err = db
        .session()
        .locy_with(&calibrate_program("dirichlet"))
        .with_config(config_with(classifier))
        .run()
        .await
        .expect_err("METHOD dirichlet has no binary implementation");
    assert_compile_error(&err, &["dirichlet", "scorer"]);
    assert_eq!(calls.load(Ordering::Relaxed), 0, "the classifier ran");
    Ok(())
}

#[tokio::test]
async fn create_model_calibration_dirichlet_refused_at_compile() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model("CALIBRATION dirichlet"));
    let err = db
        .session()
        .locy_with(&program)
        .with_config(config_with(bare(0.9)))
        .run()
        .await
        .expect_err("CALIBRATION dirichlet cannot be applied");
    assert_compile_error(&err, &["dirichlet", "scorer"]);
    Ok(())
}

/// A shared memo must not serve a value computed under another calibrator.
#[tokio::test]
async fn shared_cache_does_not_serve_precalibration_values() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!("{}{RULE}{QUERY}", model(""));
    let cache = Arc::new(uni_locy::ModelInvocationCache::new(1024));

    let mut first = config_with(bare(0.9));
    first.classifier_cache = Some(Arc::clone(&cache));
    let raw = db
        .session()
        .locy_with(&program)
        .with_config(first)
        .run()
        .await?;
    assert_eq!(risks(raw.rows().expect("rows")), vec![0.9]);

    let mut second = config_with(wrapped(0.9, Arc::new(PLATT)));
    second.classifier_cache = Some(Arc::clone(&cache));
    let calibrated = db
        .session()
        .locy_with(&program)
        .with_config(second)
        .run()
        .await?;
    let got = risks(calibrated.rows().expect("rows"));
    assert_eq!(got.len(), 1);
    assert!(
        (got[0] - platt_of_0_9()).abs() < 1e-9,
        "served {} from the memo instead of the calibrated {}",
        got[0],
        platt_of_0_9()
    );
    Ok(())
}

#[tokio::test]
async fn output_label_and_vector_refused_at_compile() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    for kind in ["LABEL", "VECTOR"] {
        let program = format!(
            "CREATE MODEL scorer AS INPUT (s) OUTPUT {kind} risk \
             USING xervo('classify/scorer')\n{RULE}{QUERY}"
        );
        let err = db
            .session()
            .locy_with(&program)
            .with_config(config_with(bare(0.9)))
            .run()
            .await
            .expect_err("OUTPUT LABEL / VECTOR have no classifier contract");
        assert_compile_error(&err, &[kind, "scorer", "PROB", "SCORE"]);
    }
    Ok(())
}

/// Control: `OUTPUT SCORE` is honoured (a plain number, not a probability).
#[tokio::test]
async fn output_score_still_evaluates() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = "CREATE MODEL scorer AS INPUT (s) OUTPUT SCORE risk \
                   USING xervo('classify/scorer')\n\
                   CREATE RULE risky AS MATCH (s:Supplier) YIELD KEY s, scorer(s) AS risk\n\
                   QUERY risky RETURN s.name AS name, risk\n";
    let result = db
        .session()
        .locy_with(program)
        .with_config(config_with(bare(0.3)))
        .run()
        .await?;
    assert_eq!(risks(result.rows().expect("rows")), vec![0.3]);
    Ok(())
}

/// `VERSION` reaches EXPLAIN's neural provenance.
#[tokio::test]
async fn model_version_is_surfaced_in_explain() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!(
        "{}{RULE}EXPLAIN RULE risky\n",
        model("CALIBRATION none VERSION '3.1.0'")
    );
    let result = db
        .session()
        .locy_with(&program)
        .with_config(config_with(bare(0.9)))
        .run()
        .await?;
    let tree = result
        .command_results()
        .iter()
        .find_map(|r| match r {
            CommandResult::Explain(node) => Some(node.clone()),
            _ => None,
        })
        .expect("explain result");
    let call = tree
        .children
        .first()
        .and_then(|c| c.neural_calls.first())
        .expect("a neural call on the first derivation");
    assert_eq!(call.model_name, "scorer");
    assert_eq!(call.model_version.as_deref(), Some("3.1.0"));
    Ok(())
}

/// An `ASSUME` body whose rule invokes the program's model `scorer`.
fn assume_program(calibration: &str) -> String {
    format!(
        "{}ASSUME {{ CREATE (:Supplier {{name: 'H'}}) }} THEN {{\n\
         {RULE}{QUERY}}}\n",
        model(calibration)
    )
}

/// The rows of the single `QUERY` inside the program's single `ASSUME`.
fn assume_query_rows(result: &uni_db::locy::LocyResult) -> Vec<uni_db::locy::FactRow> {
    let body = result
        .command_results()
        .iter()
        .find_map(|r| match r {
            CommandResult::Assume { results, .. } => Some(results.clone()),
            _ => None,
        })
        .expect("assume result");
    body.iter()
        .find_map(|r| match r {
            CommandResult::Query(rows) => Some(rows.clone()),
            _ => None,
        })
        .expect("query result inside the assume body")
}

#[tokio::test]
async fn assume_body_rule_invokes_program_model() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let result = db
        .session()
        .locy_with(&assume_program("CALIBRATION platt_scaling"))
        .with_config(config_with(wrapped(0.9, Arc::new(PLATT))))
        .run()
        .await?;
    let rows = assume_query_rows(&result);
    let expected = platt_of_0_9();
    let got = risks(&rows);
    assert_eq!(got.len(), 2, "A and the hypothetical H: {got:?}");
    for risk in got {
        assert!((risk - expected).abs() < 1e-9, "risk {risk} != {expected}");
    }
    Ok(())
}

#[tokio::test]
async fn assume_body_declared_calibration_without_calibrator_is_refused() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let result = db
        .session()
        .locy_with(&assume_program("CALIBRATION platt_scaling"))
        .with_config(config_with(bare(0.9)))
        .run()
        .await;
    let err = result.expect_err("a declared calibration with a bare classifier must refuse");
    assert_calibration_refused(&err, "platt_scaling", "a classifier with no calibrator");
    Ok(())
}

/// The first EXPLAIN neural call of `program` run under `config`.
async fn explained_call(
    db: &Uni,
    program: &str,
    config: LocyConfig,
) -> Result<uni_locy::NeuralProvenance> {
    let result = db
        .session()
        .locy_with(program)
        .with_config(config)
        .run()
        .await?;
    let tree = result
        .command_results()
        .iter()
        .find_map(|r| match r {
            CommandResult::Explain(node) => Some(node.clone()),
            _ => None,
        })
        .expect("explain result");
    Ok(tree
        .children
        .first()
        .and_then(|c| c.neural_calls.first())
        .cloned()
        .expect("a neural call on the first derivation"))
}

/// Control for the test below: runs one after another re-record every row
/// they explain, so a reused store shows each run its own records.
#[tokio::test]
async fn shared_provenance_store_is_keyed_by_calibrator() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let store = Arc::new(uni_locy::NeuralProvenanceStore::new());

    // Calibrated first, then bare: the bare run must report no calibration.
    let mut first = config_with(wrapped(0.9, Arc::new(PLATT)));
    first.classifier_provenance_store = Some(Arc::clone(&store));
    let calibrated = explained_call(
        &db,
        &format!(
            "{}{RULE}EXPLAIN RULE risky\n",
            model("CALIBRATION platt_scaling")
        ),
        first,
    )
    .await?;
    assert!((calibrated.raw_probability - 0.9).abs() < 1e-9);
    assert!((calibrated.calibrated_probability.expect("calibrated") - platt_of_0_9()).abs() < 1e-9);

    let mut second = config_with(bare(0.9));
    second.classifier_provenance_store = Some(Arc::clone(&store));
    let raw = explained_call(
        &db,
        &format!("{}{RULE}EXPLAIN RULE risky\n", model("")),
        second,
    )
    .await?;
    assert_eq!(
        raw.calibrated_probability, None,
        "EXPLAIN under no calibrator reported a calibrated value from an earlier run"
    );
    assert!((raw.raw_probability - 0.9).abs() < 1e-9);
    Ok(())
}

/// A memoized output served from a shared cache still reports the base
/// classifier's raw output in EXPLAIN, not the calibrated value.
#[tokio::test]
async fn memo_hit_keeps_the_raw_probability_in_explain() -> Result<()> {
    let db = db_with_suppliers(&["A"]).await?;
    let program = format!(
        "{}{RULE}EXPLAIN RULE risky\n",
        model("CALIBRATION platt_scaling")
    );
    let cache = Arc::new(uni_locy::ModelInvocationCache::new(1024));

    let mut first = config_with(wrapped(0.9, Arc::new(PLATT)));
    first.classifier_cache = Some(Arc::clone(&cache));
    let _ = explained_call(&db, &program, first).await?;

    let mut second = config_with(wrapped(0.9, Arc::new(PLATT)));
    second.classifier_cache = Some(Arc::clone(&cache));
    let call = explained_call(&db, &program, second).await?;
    assert!(
        (call.raw_probability - 0.9).abs() < 1e-9,
        "EXPLAIN reported raw {} for a memo hit; the base classifier returned 0.9",
        call.raw_probability
    );
    assert!((call.calibrated_probability.expect("calibrated") - platt_of_0_9()).abs() < 1e-9);
    Ok(())
}

/// A classifier that, on its first call, signals `reached` and waits for
/// `release` before answering `0.5`.
#[derive(Debug)]
struct GateClassifier {
    reached: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    called: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl NeuralClassifier for GateClassifier {
    async fn classify(
        &self,
        inputs: &[uni_locy::ClassifyInput],
    ) -> uni_locy::neural::ClassifierResult<Vec<f64>> {
        if !self.called.swap(true, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Ok(vec![0.5; inputs.len()])
    }

    fn name(&self) -> &str {
        "gate"
    }
}

/// Two evaluations sharing one provenance store at the same time, under
/// different calibrators: the second records the same (model, input) while
/// the first is between recording and EXPLAIN. EXPLAIN must report the
/// first run's own calibration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_runs_sharing_a_provenance_store_keep_their_calibration() -> Result<()> {
    let db = Arc::new(db_with_suppliers(&["A"]).await?);
    let store = Arc::new(uni_locy::NeuralProvenanceStore::new());
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    // Run A: `risky` under PLATT, then `gated` (a later stratum) blocks in
    // its classifier until run B is done, then EXPLAIN RULE risky.
    let program_a = format!(
        "{}CREATE MODEL gate AS INPUT (s) OUTPUT PROB g USING xervo('classify/gate')\n\
         {RULE}CREATE RULE gated AS MATCH (s:Supplier) WHERE s IS risky \
         YIELD KEY s, gate(s) AS g PROB\nEXPLAIN RULE risky\n",
        model("CALIBRATION platt_scaling")
    );
    let mut config_a = config_with(wrapped(0.9, Arc::new(PLATT)));
    config_a.classifier_registry.insert(
        "gate".to_string(),
        Arc::new(GateClassifier {
            reached: Arc::clone(&reached),
            release: Arc::clone(&release),
            called: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    config_a.classifier_provenance_store = Some(Arc::clone(&store));
    let db_a = Arc::clone(&db);
    let run_a = tokio::spawn(async move { explained_call(&db_a, &program_a, config_a).await });

    // Run B, uncalibrated, while A waits in `gate`.
    reached.notified().await;
    let mut config_b = config_with(bare(0.9));
    config_b.classifier_provenance_store = Some(Arc::clone(&store));
    db.session()
        .locy_with(&format!("{}{RULE}{QUERY}", model("")))
        .with_config(config_b)
        .run()
        .await?;
    release.notify_one();

    let call = run_a.await??;
    assert_eq!(call.model_name, "scorer");
    let calibrated = call
        .calibrated_probability
        .expect("run A's EXPLAIN reported no calibration: it read run B's record");
    assert!((calibrated - platt_of_0_9()).abs() < 1e-9);
    Ok(())
}
