// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `CALIBRATE` and `VALIDATE` measure what they were given, or refuse.
//!
//! A row without a `TARGET` value has no label. It was counted as a negative
//! example, which bends the fitted calibrator and every metric towards zero.
//! A prediction that is no probability (NaN, or outside `[0, 1]`) was fitted
//! and scored, or silently clamped.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use uni_db::Uni;
use uni_db::locy::{CommandResult, LocyConfig};
use uni_locy::ValidationResult;
use uni_locy::{CalibrationResult, ClassifierError, ClassifyInput, FeatureValue, NeuralClassifier};

const METHODS: [&str; 6] = [
    "platt_scaling",
    "isotonic_regression",
    "temperature_scaling",
    "beta_calibration",
    "conformal",
    "none",
];

/// Returns its input as the probability.
#[derive(Debug)]
struct Passthrough;

#[async_trait]
impl NeuralClassifier for Passthrough {
    async fn classify(&self, inputs: &[ClassifyInput]) -> Result<Vec<f64>, ClassifierError> {
        Ok(inputs
            .iter()
            .map(|i| match i.features.values().next() {
                Some(FeatureValue::Float(f)) => *f,
                other => panic!("expected a float input, got {other:?}"),
            })
            .collect())
    }

    fn name(&self) -> &str {
        "classify/scorer"
    }
}

fn config() -> LocyConfig {
    let mut config = LocyConfig::default();
    config
        .classifier_registry
        .insert("scorer".to_string(), Arc::new(Passthrough));
    config
}

const MODEL: &str = "CREATE MODEL scorer AS INPUT (s) FEATURES s.p OUTPUT PROB risk \
                     USING xervo('classify/scorer')\n";

/// A database of samples: `p` a prediction and `y` a label or `null`, both
/// written as Cypher literals.
async fn samples(rows: &[(&str, &str)]) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    for (i, (p, y)) in rows.iter().enumerate() {
        tx.execute(&format!("CREATE (:Sample {{i: {i}, p: {p}, y: {y}}})"))
            .await?;
    }
    tx.commit().await?;
    Ok(db)
}

async fn calibrate(db: &Uni, method: &str) -> Result<CalibrationResult> {
    let result = db
        .session()
        .locy_with(&format!(
            "{MODEL}CALIBRATE scorer ON MATCH (s:Sample) TARGET s.y METHOD {method} HOLDOUT 0.25"
        ))
        .with_config(config())
        .run()
        .await?;
    match result.command_results.as_slice() {
        [CommandResult::Calibrate(c)] => Ok(c.clone()),
        other => bail!("unexpected results {other:?}"),
    }
}

async fn validate(db: &Uni) -> Result<ValidationResult> {
    let result = db
        .session()
        .locy(
            "CREATE RULE risky AS MATCH (s:Sample) YIELD KEY s, s.p AS risk PROB\n\
             VALIDATE risky ON MATCH (s:Sample) TARGET s.y \
             METRICS brier_score, log_loss, ece, debiased_ece, accuracy, auc",
        )
        .await?;
    match result.command_results.as_slice() {
        [CommandResult::Validate(v)] => Ok(v.clone()),
        other => bail!("unexpected results {other:?}"),
    }
}

/// Twenty labelled samples whose scores separate the classes imperfectly.
fn labelled() -> Vec<(&'static str, &'static str)> {
    const P: [&str; 5] = ["0.1", "0.3", "0.5", "0.7", "0.9"];
    const Y: [&str; 7] = ["false", "true", "false", "true", "true", "false", "true"];
    (0..20).map(|i| (P[i % 5], Y[i % 7])).collect()
}

/// `labelled()` with an unlabelled sample after each of its samples.
fn with_unlabelled() -> Vec<(&'static str, &'static str)> {
    labelled()
        .into_iter()
        .flat_map(|row| [row, ("0.6", "null")])
        .collect()
}

/// Samples without a label change nothing about a calibration.
#[tokio::test]
async fn calibrate_leaves_out_rows_without_a_target() -> Result<()> {
    let (plain, mixed) = (
        samples(&labelled()).await?,
        samples(&with_unlabelled()).await?,
    );
    for method in METHODS {
        let (want, got) = (
            calibrate(&plain, method).await?,
            calibrate(&mixed, method).await?,
        );
        let key = |c: &CalibrationResult| {
            (
                (c.n_samples, c.holdout_size),
                [c.raw_brier, c.raw_ece, c.calibrated_brier, c.calibrated_ece],
                c.calibrator.apply_batch(&[0.2, 0.5, 0.8]),
            )
        };
        assert_eq!(key(&got), key(&want), "{method}");
        assert_eq!(got.n_samples, 20, "{method}");
    }
    Ok(())
}

/// Samples without a label change no metric.
#[tokio::test]
async fn validate_leaves_out_rows_without_a_target() -> Result<()> {
    let want = validate(&samples(&labelled()).await?).await?;
    let got = validate(&samples(&with_unlabelled()).await?).await?;
    assert_eq!(got.n_samples, 20);
    assert_eq!(got.metrics, want.metrics);
    Ok(())
}

/// With no label at all there is nothing to fit or to measure.
#[tokio::test]
async fn no_target_at_all_is_refused() -> Result<()> {
    let db = samples(&[("0.2", "null"); 8]).await?;
    let c = calibrate(&db, "platt_scaling").await;
    let v = validate(&db).await;
    for (what, error) in [
        ("CALIBRATE", c.map(|c| format!("{c:?}"))),
        ("VALIDATE", v.map(|v| format!("{v:?}"))),
    ] {
        let error = error.expect_err(what).to_string();
        assert!(error.contains("TARGET"), "{what}: {error}");
    }
    Ok(())
}

/// A target that says neither yes nor no is refused.
#[tokio::test]
async fn a_target_that_is_no_label_is_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for target in ["0.0 / 0.0", "[1, 2]", "date('2020-01-01')"] {
        let mut rows = labelled();
        rows[9].1 = target;
        let db = samples(&rows).await?;
        if let Ok(c) = calibrate(&db, "platt_scaling").await {
            wrong.push(format!("CALIBRATE with {target}: {} samples", c.n_samples));
        }
        if let Ok(v) = validate(&db).await {
            wrong.push(format!("VALIDATE with {target}: {} samples", v.n_samples));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A prediction that is no probability is refused, wherever it falls.
#[tokio::test]
async fn a_prediction_that_is_no_probability_is_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for bad in ["0.0 / 0.0", "1.5", "-0.25", "1.0 / 0.0"] {
        // Row 1 is held out and row 12 is fitted on.
        for at in [1, 12] {
            let mut rows = labelled();
            rows[at].0 = bad;
            let db = samples(&rows).await?;
            for method in METHODS {
                if let Ok(c) = calibrate(&db, method).await {
                    wrong.push(format!(
                        "CALIBRATE {method}, {bad} at {at}: raw_brier {}",
                        c.raw_brier
                    ));
                }
            }
            if let Ok(v) = validate(&db).await {
                wrong.push(format!("VALIDATE, {bad} at {at}: {:?}", v.metrics));
            }
        }
    }
    assert!(wrong.is_empty(), "want refusals\n{}", wrong.join("\n"));
    Ok(())
}

/// A classifier's output that is no probability is refused in a rule.
#[tokio::test]
async fn a_rule_refuses_a_model_output_that_is_no_probability() -> Result<()> {
    for bad in ["0.0 / 0.0", "1.5", "-0.25"] {
        let db = samples(&[("0.5", "true"), (bad, "true")]).await?;
        let result = db
            .session()
            .locy_with(&format!(
                "{MODEL}CREATE RULE risky AS MATCH (s:Sample) \
                 YIELD KEY s, scorer(s.p) AS risk PROB\nQUERY risky RETURN risk"
            ))
            .with_config(config())
            .run()
            .await;
        match result {
            Err(e) => assert!(e.to_string().contains("outside [0, 1]"), "{bad}: {e}"),
            Ok(r) => bail!("{bad}: served as a probability: {:?}", r.rows()),
        }
    }
    Ok(())
}

/// The reported quantile is the largest nonconformity score, not half of the
/// clipped band around one half.
#[tokio::test]
async fn a_wide_conformal_band_reports_its_quantile() -> Result<()> {
    // Every held-in score is wrong by 0.9.
    let db = samples(&[("0.9", "false"); 20]).await?;
    let c = calibrate(&db, "conformal").await?;
    let quantile = c.confidence_band_quantile.expect("a conformal band");
    assert!((quantile - 0.9).abs() < 1e-9, "{quantile}");
    Ok(())
}
