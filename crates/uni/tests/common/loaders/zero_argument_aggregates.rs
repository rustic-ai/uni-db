// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A plugin aggregate declared without arguments counts the rows of its group.
//!
//! DataFusion hands an aggregate's accumulator one array per argument and no
//! row count, so a zero-argument aggregate's accumulator received `&[]` for
//! every batch and could not tell how many rows the batch held. The Rhai and
//! Python adapters took the row count from the first argument (none) and
//! folded nothing, so the aggregate returned its initial state: a count of 0
//! for every group. The WASM and Extism adapters refused the batch (pinned in
//! their own crates). The planner now passes the row count through
//! `PluginAccumulator::update_rows`.

// Rust guideline compliant

use uni_db::{Uni, Value};

/// `UNWIND`s three rows, two in group 1 and one in group 2, and counts them
/// with `agg` (a zero-argument aggregate call), ungrouped and grouped.
async fn assert_counts(db: &Uni, agg: &str) -> anyhow::Result<()> {
    let session = db.session();
    let rows = session
        .query(&format!("UNWIND [1, 1, 2] AS x RETURN {agg} AS c"))
        .await?;
    assert_eq!(
        rows.rows()[0].value("c"),
        Some(&Value::Int(3)),
        "{agg} over three rows"
    );
    let rows = session
        .query(&format!(
            "UNWIND [1, 1, 2] AS x RETURN x, {agg} AS c ORDER BY x"
        ))
        .await?;
    let got: Vec<(Option<&Value>, Option<&Value>)> = rows
        .rows()
        .iter()
        .map(|r| (r.value("x"), r.value("c")))
        .collect();
    assert_eq!(
        got,
        vec![
            (Some(&Value::Int(1)), Some(&Value::Int(2))),
            (Some(&Value::Int(2)), Some(&Value::Int(1))),
        ],
        "{agg} grouped"
    );
    Ok(())
}

#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn a_zero_argument_rhai_aggregate_counts_its_rows() -> anyhow::Result<()> {
    use uni_plugin::{Capability, CapabilitySet};
    let db = Uni::in_memory().build().await?;
    let script = r#"
        fn uni_manifest() {
            #{
                id: "t.ra",
                version: "0.1.0",
                determinism: "pure",
                aggregate_fns: [ #{ name: "cnt", args: [], returns: "int", state: "int" } ],
            }
        }
        fn cnt_init() { 0 }
        fn cnt_accumulate(state) { state + 1 }
        fn cnt_merge(a, b) { a + b }
        fn cnt_finalize(state) { state }
    "#;
    db.load_rhai_plugin(
        &uni_plugin_rhai::RhaiLoader::new(),
        script,
        &CapabilitySet::from_iter_of([Capability::AggregateFn]),
    )?;
    assert_counts(&db, "t.ra.cnt()").await
}

#[cfg(feature = "pyo3-plugins")]
#[tokio::test]
async fn a_zero_argument_python_aggregate_counts_its_rows() -> anyhow::Result<()> {
    use pyo3::Python;
    use uni_plugin::{Capability, CapabilitySet};
    const MODULE: &str = r#"
db.set_plugin_id("t.pa")
db.set_version("0.1.0")

@db.aggregate_fn("cnt", args=[], returns="int")
class Cnt:
    @staticmethod
    def init():
        return 0

    @staticmethod
    def accumulate(state):
        return state + 1

    @staticmethod
    def merge(a, b):
        return a + b

    @staticmethod
    def finalize(state):
        return state
"#;
    Python::initialize();
    let db = Uni::in_memory().build().await?;
    let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id("t.pa");
    let caps = CapabilitySet::from_iter_of([Capability::AggregateFn]);
    Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, "t.pa", &caps))?;
    assert_counts(&db, "t.pa.cnt()").await
}

#[tokio::test]
async fn a_zero_argument_declared_aggregate_counts_its_rows() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        r#"CALL uni.plugin.declareAggregate(
            't.da.cnt', '0', '$state + 1', '$state', 'int', '[]'
        )"#,
    )
    .await?;
    tx.commit().await?;
    assert_counts(&db, "t.da.cnt()").await
}

/// Native aggregates: one whose accumulator counts through `update_rows`, and
/// one that implements only `update_batch`, which cannot see a row count and
/// is refused rather than folding nothing.
mod native {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_schema::DataType;
    use datafusion::logical_expr::Volatility;
    use datafusion::scalar::ScalarValue;
    use uni_db::Uni;
    use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
    use uni_plugin::traits::scalar::ArgType;
    use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

    use super::assert_counts;

    struct Count {
        sig: AggSignature,
    }

    struct CountAcc {
        n: i64,
    }

    impl AggregatePluginFn for Count {
        fn signature(&self) -> &AggSignature {
            &self.sig
        }

        fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
            Box::new(CountAcc { n: 0 })
        }
    }

    impl PluginAccumulator for CountAcc {
        fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
            self.n += values.first().map_or(0, |a| a.len() as i64);
            Ok(())
        }

        fn update_rows(&mut self, _values: &[ArrayRef], rows: usize) -> Result<(), FnError> {
            self.n += rows as i64;
            Ok(())
        }

        fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
            let arr = states[0]
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .expect("int64 state");
            self.n += arr.iter().flatten().sum::<i64>();
            Ok(())
        }

        fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
            Ok(vec![ScalarValue::Int64(Some(self.n))])
        }

        fn evaluate(&self) -> Result<ScalarValue, FnError> {
            Ok(ScalarValue::Int64(Some(self.n)))
        }

        fn size(&self) -> usize {
            std::mem::size_of::<Self>()
        }
    }

    /// An accumulator that relies on the trait's default `update_rows`.
    struct BatchOnlyAcc;

    impl PluginAccumulator for BatchOnlyAcc {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<(), FnError> {
            Ok(())
        }
        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<(), FnError> {
            Ok(())
        }
        fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
            Ok(vec![ScalarValue::Int64(Some(0))])
        }
        fn evaluate(&self) -> Result<ScalarValue, FnError> {
            Ok(ScalarValue::Int64(Some(0)))
        }
        fn size(&self) -> usize {
            0
        }
    }

    struct BatchOnly {
        sig: AggSignature,
    }

    impl AggregatePluginFn for BatchOnly {
        fn signature(&self) -> &AggSignature {
            &self.sig
        }
        fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
            Box::new(BatchOnlyAcc)
        }
    }

    fn signature() -> AggSignature {
        AggSignature {
            args: vec![],
            returns: ArgType::Primitive(DataType::Int64),
            state_fields: vec![arrow_schema::Field::new("n", DataType::Int64, true)],
            volatility: Volatility::Immutable,
            supports_partial: true,
        }
    }

    async fn db() -> anyhow::Result<Uni> {
        let db = Uni::in_memory().build().await?;
        let caps = CapabilitySet::from_iter_of([Capability::AggregateFn]);
        let registry = db.session().instance_plugin_registry().clone();
        let mut r = PluginRegistrar::new(PluginId::new("t.na"), &caps, &registry);
        r.aggregate_fn(
            QName::new("t.na", "cnt"),
            signature(),
            Arc::new(Count { sig: signature() }),
        )?;
        r.aggregate_fn(
            QName::new("t.na", "old"),
            signature(),
            Arc::new(BatchOnly { sig: signature() }),
        )?;
        r.commit_to_registry()?;
        // What every install path does after a commit: route the names through
        // aggregate translation.
        uni_cypher::register_plugin_aggregate("t.na.cnt");
        uni_cypher::register_plugin_aggregate("t.na.old");
        Ok(db)
    }

    #[tokio::test]
    async fn a_zero_argument_native_aggregate_counts_its_rows() -> anyhow::Result<()> {
        assert_counts(&db().await?, "t.na.cnt()").await
    }

    #[tokio::test]
    async fn an_accumulator_without_update_rows_is_refused() -> anyhow::Result<()> {
        let err = db()
            .await?
            .session()
            .query("UNWIND [1, 2] AS x RETURN t.na.old() AS c")
            .await
            .expect_err("a zero-argument aggregate that cannot count rows must be refused");
        let text = format!("{err:#}");
        assert!(text.contains("update_rows"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_zero_argument_aggregate_refuses_arguments() -> anyhow::Result<()> {
        let err = db()
            .await?
            .session()
            .query("UNWIND [1, 2] AS x RETURN t.na.cnt(x) AS c")
            .await
            .expect_err("an argument to a zero-argument aggregate must be refused");
        let text = format!("{err:#}");
        assert!(text.contains("takes no arguments"), "{text}");
        Ok(())
    }
}
