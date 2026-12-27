// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Phase C C3: `VALIDATE` statement runtime.
//!
//! For a `CompiledValidate { rule_name, prob_column, pattern, ... }`:
//!
//! 1. Build a Cypher `MATCH pattern [WHERE ...] RETURN <KEY vars>, target`
//!    query — this is the ground-truth source.
//! 2. Execute, pull `(key_tuple, label)` rows.
//! 3. Look up the rule's derived facts in `DerivedStore`, indexed by
//!    KEY column tuple → PROB column value.
//! 4. Join the two on the key tuple to produce `(prediction, label)`
//!    pairs (rows in either side without a match are dropped — this is
//!    intentional, matches sklearn semantics).
//! 5. Compute each requested metric via the `uni_locy::calibration`
//!    library functions.
//!
//! Unlike `CALIBRATE`, this never invokes a classifier or fits
//! anything — the rule has already been evaluated by the fixpoint
//! loop and the metric pass just *measures*.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::locy_calibrate::target_to_label;
use uni_common::Value;
use uni_common::core::id::Vid;
use uni_common::semantics::{push_entity_key, push_key};
use uni_common::value::EntityRef;
use uni_cypher::ast::{Clause, Expr, MatchClause, ReturnClause, ReturnItem, Statement};
use uni_cypher::locy_ast::ValidationMetric;
use uni_locy::{
    CompiledValidate, FactRow, ValidationResult, accuracy, auc, brier_score, debiased_ece,
    expected_calibration_error, log_loss,
};

/// Number of bins for ECE / debiased_ECE in the VALIDATE pass.
const ECE_BINS: usize = 10;

#[derive(Debug)]
pub enum ValidateRuntimeError {
    RuleNotDerived {
        rule_name: String,
    },
    EmptyDataset {
        rule_name: String,
    },
    JoinKeysMissing {
        rule_name: String,
        key: String,
    },
    /// The TARGET is null on every joined row.
    NoLabels {
        rule_name: String,
        rows: usize,
    },
    /// A TARGET value that says neither yes nor no.
    InvalidTarget {
        rule_name: String,
        message: String,
    },
    /// A value of the PROB column that is no probability.
    InvalidPrediction {
        rule_name: String,
        column: String,
        value: String,
    },
}

impl std::fmt::Display for ValidateRuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RuleNotDerived { rule_name } => write!(
                f,
                "VALIDATE: rule '{rule_name}' has no derived facts; \
                 ensure it appears in a stratum before VALIDATE"
            ),
            Self::EmptyDataset { rule_name } => write!(
                f,
                "VALIDATE: rule '{rule_name}' produced no \
                 (prediction, label) pairs (empty join)"
            ),
            Self::JoinKeysMissing { rule_name, key } => write!(
                f,
                "VALIDATE: rule '{rule_name}' KEY column '{key}' missing \
                 from either the rule's derived facts or the TARGET query rows"
            ),
            Self::NoLabels { rule_name, rows } => write!(
                f,
                "VALIDATE: rule '{rule_name}' has no label to be measured against: TARGET is \
                 null on all {rows} joined rows"
            ),
            Self::InvalidTarget { rule_name, message } => {
                write!(f, "VALIDATE: rule '{rule_name}': {message}")
            }
            Self::InvalidPrediction {
                rule_name,
                column,
                value,
            } => write!(
                f,
                "VALIDATE: rule '{rule_name}' yields {value} as '{column}', which is no \
                 probability: it must be a number in [0, 1]"
            ),
        }
    }
}

impl std::error::Error for ValidateRuntimeError {}

/// Build the ground-truth collection query: the MATCH pattern + WHERE
/// + RETURN of the TARGET expression plus all KEY-shaped projections
///   needed to join with the rule's derived facts.
///
/// We use the YIELD-key variable names as both the pattern-bound
/// variables and the RETURN aliases — this mirrors the rule's own
/// KEY shape so the join can match by name.
pub fn validate_collection_query(
    cmd: &CompiledValidate,
    key_columns: &[String],
) -> uni_cypher::ast::Query {
    let mut items: Vec<ReturnItem> = Vec::with_capacity(key_columns.len() + 1);
    for col in key_columns {
        items.push(ReturnItem::Expr {
            expr: Expr::Variable(col.clone()),
            alias: Some(col.clone()),
            source_text: None,
        });
    }
    items.push(ReturnItem::Expr {
        expr: cmd.target_expr.clone(),
        alias: Some("__validate_target".to_string()),
        source_text: None,
    });
    let stmt = Statement {
        clauses: vec![
            Clause::Match(MatchClause {
                optional: false,
                pattern: cmd.pattern.clone(),
                where_clause: cmd.where_expr.clone(),
                for_update: false,
            }),
            Clause::Return(ReturnClause {
                distinct: false,
                items,
                order_by: None,
                skip: None,
                limit: None,
            }),
        ],
    };
    uni_cypher::ast::Query::Single(stmt)
}

/// The columns of a rule's fact batches that hold node or relationship ids.
///
/// A fact carries an entity as its bare id, which as a value is an integer:
/// only the column says that `7` is the node 7 and not the number.
#[must_use]
pub fn id_columns(batches: &[arrow_array::RecordBatch]) -> HashSet<String> {
    batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .filter(|f| *f.data_type() == arrow_schema::DataType::UInt64)
                .map(|f| f.name().clone())
                .collect()
        })
        .unwrap_or_default()
}

/// Which side of the join a row is on.
#[derive(Clone, Copy)]
enum Side {
    Fact,
    Target,
}

/// The key of `row` over the rule's KEY columns, on which facts and target
/// rows join by `=`.
///
/// `Err` names a column the row lacks; `Ok(None)` is a row that joins nothing:
/// a value that equals nothing (null, NaN), or one that is no entity where the
/// facts hold entities.
fn row_key<'a>(
    row: &FactRow,
    side: Side,
    key_columns: &'a [String],
    ids: &HashSet<String>,
) -> Result<Option<Vec<u8>>, &'a str> {
    let mut key = Vec::new();
    let mut joins = true;
    for column in key_columns {
        let value = row.get(column).ok_or(column.as_str())?;
        if !ids.contains(column) {
            joins &= push_key(value, &mut key);
            continue;
        }
        let id = match (value.entity_ref(), side) {
            (Some(EntityRef::Vertex(vid)), _) => Some(vid.as_u64()),
            (Some(EntityRef::Edge(eid)), _) => Some(eid.as_u64()),
            (None, Side::Fact) => value.as_id_bits(),
            (None, Side::Target) => None,
        };
        match id {
            // The column holds one kind of entity, so the id tells them apart.
            Some(id) => push_entity_key(EntityRef::Vertex(Vid::new(id)), &mut key),
            None => joins = false,
        }
    }
    Ok(joins.then_some(key))
}

/// Execute the validation pass. `rule_facts` is the rule's derived
/// fact set, `ids` its [`id_columns`], `target_rows`
/// is the Cypher MATCH+TARGET query result.
pub fn run_validate(
    cmd: &CompiledValidate,
    rule_key_columns: &[String],
    ids: &HashSet<String>,
    rule_facts: &[FactRow],
    target_rows: Vec<FactRow>,
) -> Result<ValidationResult, ValidateRuntimeError> {
    if rule_facts.is_empty() {
        return Err(ValidateRuntimeError::RuleNotDerived {
            rule_name: cmd.rule_name.clone(),
        });
    }
    let missing = |key: &str| ValidateRuntimeError::JoinKeysMissing {
        rule_name: cmd.rule_name.clone(),
        key: key.to_string(),
    };
    // Index rule facts by KEY tuple → PROB value.
    let mut by_key: HashMap<Vec<u8>, f64> = HashMap::with_capacity(rule_facts.len());
    for row in rule_facts {
        let key = row_key(row, Side::Fact, rule_key_columns, ids).map_err(missing)?;
        let prob = match row.get(&cmd.prob_column) {
            Some(Value::Float(f)) => *f,
            Some(Value::Int(i)) => *i as f64,
            // A fact without a prediction joins nothing.
            None | Some(Value::Null) => continue,
            Some(other) => {
                return Err(ValidateRuntimeError::InvalidPrediction {
                    rule_name: cmd.rule_name.clone(),
                    column: cmd.prob_column.clone(),
                    value: other.to_string(),
                });
            }
        };
        let prob = uni_locy::checked_probability(prob).map_err(|_| {
            ValidateRuntimeError::InvalidPrediction {
                rule_name: cmd.rule_name.clone(),
                column: cmd.prob_column.clone(),
                value: prob.to_string(),
            }
        })?;
        if let Some(key) = key {
            by_key.insert(key, prob);
        }
    }

    // Join target rows onto the by_key index.
    let mut preds: Vec<f64> = Vec::new();
    let mut labels: Vec<bool> = Vec::new();
    // A row without a label is left out, not taken for a negative one.
    let mut n_unlabelled = 0;
    for row in &target_rows {
        let key = row_key(row, Side::Target, rule_key_columns, ids).map_err(missing)?;
        if let Some(&pred) = key.and_then(|key| by_key.get(&key)) {
            let label = target_to_label(row.get("__validate_target")).map_err(|message| {
                ValidateRuntimeError::InvalidTarget {
                    rule_name: cmd.rule_name.clone(),
                    message,
                }
            })?;
            match label {
                Some(label) => {
                    preds.push(pred);
                    labels.push(label);
                }
                None => n_unlabelled += 1,
            }
        }
    }
    if preds.is_empty() && n_unlabelled > 0 {
        return Err(ValidateRuntimeError::NoLabels {
            rule_name: cmd.rule_name.clone(),
            rows: n_unlabelled,
        });
    }
    if preds.is_empty() {
        // Diagnostic: surface what we saw on each side of the join so
        // mismatches are debuggable from the error message.
        let rule_sample = rule_facts
            .first()
            .map(|r| r.keys().cloned().collect::<Vec<_>>().join(","));
        let target_sample = target_rows
            .first()
            .map(|r| r.keys().cloned().collect::<Vec<_>>().join(","));
        tracing::warn!(
            "VALIDATE empty join for rule '{}'. rule_facts={}, target_rows={}, \
             rule_cols={:?}, target_cols={:?}, key_columns={:?}, \
             rule_key_sample={:?}, target_key_sample={:?}",
            cmd.rule_name,
            rule_facts.len(),
            target_rows.len(),
            rule_sample,
            target_sample,
            rule_key_columns,
            rule_facts
                .first()
                .and_then(|r| r.get(&rule_key_columns[0]).cloned()),
            target_rows
                .first()
                .and_then(|r| r.get(&rule_key_columns[0]).cloned()),
        );
        return Err(ValidateRuntimeError::EmptyDataset {
            rule_name: cmd.rule_name.clone(),
        });
    }
    let mut metrics_out: Vec<(ValidationMetric, f64)> = Vec::with_capacity(cmd.metrics.len());
    for m in &cmd.metrics {
        let v = match m {
            ValidationMetric::BrierScore => brier_score(&preds, &labels),
            ValidationMetric::LogLoss => log_loss(&preds, &labels),
            ValidationMetric::Ece => expected_calibration_error(&preds, &labels, ECE_BINS),
            ValidationMetric::DebiasedEce => debiased_ece(&preds, &labels, ECE_BINS),
            ValidationMetric::Accuracy => accuracy(&preds, &labels),
            ValidationMetric::Auc => auc(&preds, &labels),
        };
        metrics_out.push((*m, v));
    }
    Ok(ValidationResult {
        rule_name: cmd.rule_name.clone(),
        prob_column: cmd.prob_column.clone(),
        n_samples: preds.len(),
        n_unlabelled,
        metrics: metrics_out,
    })
}

/// Re-export an `Arc<dyn ...>` wrapper for symmetry with locy_calibrate.
/// (The runtime doesn't actually need this — included so dispatch
/// callers can `?` on a unified `Result<ValidationResult, _>` shape.)
pub fn into_arc_error(e: ValidateRuntimeError) -> Arc<dyn std::error::Error + Send + Sync> {
    Arc::new(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uni_cypher::ast::Pattern;

    fn fact_row(pairs: &[(&str, Value)]) -> FactRow {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn dummy_cmd() -> CompiledValidate {
        CompiledValidate {
            rule_name: "risky".into(),
            pattern: Pattern { paths: vec![] },
            where_expr: None,
            target_expr: Expr::Variable("label".into()),
            metrics: vec![
                ValidationMetric::BrierScore,
                ValidationMetric::Accuracy,
                ValidationMetric::Auc,
            ],
            prob_column: "risk".into(),
        }
    }

    #[test]
    fn validate_joins_facts_with_target_rows() {
        let cmd = dummy_cmd();
        let rule_facts = vec![
            fact_row(&[("s", Value::Int(1)), ("risk", Value::Float(0.9))]),
            fact_row(&[("s", Value::Int(2)), ("risk", Value::Float(0.1))]),
            fact_row(&[("s", Value::Int(3)), ("risk", Value::Float(0.8))]),
            fact_row(&[("s", Value::Int(4)), ("risk", Value::Float(0.2))]),
        ];
        let target_rows = vec![
            fact_row(&[
                ("s", Value::Int(1)),
                ("__validate_target", Value::Bool(true)),
            ]),
            fact_row(&[
                ("s", Value::Int(2)),
                ("__validate_target", Value::Bool(false)),
            ]),
            fact_row(&[
                ("s", Value::Int(3)),
                ("__validate_target", Value::Bool(true)),
            ]),
            fact_row(&[
                ("s", Value::Int(4)),
                ("__validate_target", Value::Bool(false)),
            ]),
        ];
        let res = run_validate(
            &cmd,
            &["s".to_string()],
            &HashSet::new(),
            &rule_facts,
            target_rows,
        )
        .unwrap();
        assert_eq!(res.n_samples, 4);
        // Perfect alignment: high probs on True, low on False.
        // Brier should be very small.
        let brier = res.metric(ValidationMetric::BrierScore).unwrap();
        assert!(brier < 0.05, "expected small Brier, got {brier}");
        // Accuracy = 1 (all predictions correct at threshold 0.5).
        let acc = res.metric(ValidationMetric::Accuracy).unwrap();
        assert_eq!(acc, 1.0);
        // AUC = 1 for perfect separation.
        let a = res.metric(ValidationMetric::Auc).unwrap();
        assert!((a - 1.0).abs() < 1e-12);
    }

    #[test]
    fn validate_drops_unjoinable_rows() {
        let cmd = dummy_cmd();
        let rule_facts = vec![fact_row(&[
            ("s", Value::Int(1)),
            ("risk", Value::Float(0.9)),
        ])];
        let target_rows = vec![fact_row(&[
            ("s", Value::Int(99)),
            ("__validate_target", Value::Bool(true)),
        ])];
        let err = run_validate(
            &cmd,
            &["s".to_string()],
            &HashSet::new(),
            &rule_facts,
            target_rows,
        )
        .unwrap_err();
        assert!(matches!(err, ValidateRuntimeError::EmptyDataset { .. }));
    }

    #[test]
    fn validate_errors_on_no_rule_facts() {
        let cmd = dummy_cmd();
        let err = run_validate(&cmd, &["s".to_string()], &HashSet::new(), &[], vec![]).unwrap_err();
        assert!(matches!(err, ValidateRuntimeError::RuleNotDerived { .. }));
    }
}
