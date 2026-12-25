// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Whether a function call is an aggregate is decided by the registries the
//! statement resolves plugins against, not by a process-wide name list.
//!
//! The planner routed a call through aggregate translation when its name was
//! in a process-global set that install paths filled. Two consequences:
//! an aggregate committed straight through a `PluginRegistrar` onto
//! `session.plugin_registry()` was never published, so it planned as an
//! unknown scalar function; and a name one database published routed as an
//! aggregate in every database and session of the process, so a scalar of
//! the same name elsewhere failed as an unsupported aggregate.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow_array::ArrayRef;
use arrow_schema::DataType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, ProvidedSurfaces, QName, Scope, SideEffects,
};

use super::text;

/// Counts its argument's rows.
struct Count;

struct CountAcc(i64);

fn aggregate_signature() -> AggSignature {
    AggSignature {
        args: vec![ArgType::Primitive(DataType::Int64)],
        returns: ArgType::Primitive(DataType::Int64),
        state_fields: vec![arrow_schema::Field::new("n", DataType::Int64, true)],
        volatility: Volatility::Immutable,
        supports_partial: true,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
    }
}

impl AggregatePluginFn for Count {
    fn signature(&self) -> &AggSignature {
        static SIG: OnceLock<AggSignature> = OnceLock::new();
        SIG.get_or_init(aggregate_signature)
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        Box::new(CountAcc(0))
    }
}

impl PluginAccumulator for CountAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
        self.0 += values.first().map_or(0, |a| a.len() as i64);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
        let arr = states[0]
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("int64 state");
        self.0 += arr.iter().flatten().sum::<i64>();
        Ok(())
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        Ok(vec![ScalarValue::Int64(Some(self.0))])
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        Ok(ScalarValue::Int64(Some(self.0)))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Returns 7 for every row of its one argument.
struct Seven;

impl ScalarPluginFn for Seven {
    fn signature(&self) -> &FnSignature {
        static SIG: OnceLock<FnSignature> = OnceLock::new();
        SIG.get_or_init(|| FnSignature {
            args: vec![ArgType::Primitive(DataType::Int64)],
            returns: ArgType::Primitive(DataType::Int64),
            volatility: Volatility::Immutable,
            null_handling: NullHandling::PropagateNulls,
        })
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(7))))
    }
}

/// Commit the aggregate `ns.local` into `session`'s own registry through a
/// registrar, as the documented session plugin API does.
fn register_session_aggregate(session: &Session, ns: &str, local: &str) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::AggregateFn]);
    let mut r = PluginRegistrar::new(PluginId::new(ns), &caps, session.plugin_registry());
    r.aggregate_fn(
        QName::new(ns, local),
        aggregate_signature(),
        Arc::new(Count),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// Commit the one-argument scalar `ns.local` into `session`'s own registry.
fn register_session_scalar(session: &Session, ns: &str, local: &str) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new(ns), &caps, session.plugin_registry());
    r.scalar_fn(
        QName::new(ns, local),
        Seven.signature().clone(),
        Arc::new(Seven),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// An instance plugin providing the aggregate `inst.f`, installed with
/// `Uni::add_plugin` (an install path that published the name process-wide).
struct InstanceAggregate {
    manifest: OnceLock<PluginManifest>,
}

impl Plugin for InstanceAggregate {
    fn manifest(&self) -> &PluginManifest {
        self.manifest.get_or_init(|| PluginManifest {
            id: PluginId::new("inst"),
            version: "0.1.0".parse().expect("static version"),
            abi: AbiRange::parse("^1").expect("static abi"),
            depends_on: vec![],
            capabilities: CapabilitySet::from_iter_of([Capability::AggregateFn]),
            determinism: Determinism::Pure,
            side_effects: SideEffects::ReadOnly,
            scope: Scope::Instance,
            hash: None,
            signature: None,
            provides: ProvidedSurfaces {
                aggregate_fns: vec!["f".into()],
                ..ProvidedSurfaces::default()
            },
            docs: "aggregate routing test plugin".to_owned(),
            metadata: BTreeMap::new(),
        })
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        r.aggregate_fn(
            QName::new("inst", "f"),
            aggregate_signature(),
            Arc::new(Count),
        )?;
        Ok(())
    }
}

/// The single value of `query`'s column `v`.
async fn single(session: &Session, query: &str) -> Result<Value> {
    let rows = session.query(query).await?;
    rows.rows()
        .first()
        .and_then(|r| r.value("v").cloned())
        .ok_or_else(|| anyhow::anyhow!("{query}: no value"))
}

#[tokio::test]
async fn a_registrar_committed_session_aggregate_is_an_aggregate() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    register_session_aggregate(&session, "sa", "cnt")?;
    assert_eq!(
        single(&session, "UNWIND [1, 2, 3] AS x RETURN sa.cnt(x) AS v").await?,
        Value::Int(3),
        "ungrouped"
    );
    let rows = session
        .query("UNWIND [1, 1, 2] AS x RETURN x, sa.cnt(x) AS v ORDER BY x")
        .await?;
    let got: Vec<_> = rows
        .rows()
        .iter()
        .map(|r| (r.value("x").cloned(), r.value("v").cloned()))
        .collect();
    assert_eq!(
        got,
        vec![
            (Some(Value::Int(1)), Some(Value::Int(2))),
            (Some(Value::Int(2)), Some(Value::Int(1))),
        ],
        "grouped"
    );
    Ok(())
}

#[tokio::test]
async fn sessions_of_one_database_classify_a_name_independently() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let with_aggregate = db.session();
    let with_scalar = db.session();
    let with_nothing = db.session();
    register_session_aggregate(&with_aggregate, "two", "f")?;
    register_session_scalar(&with_scalar, "two", "f")?;

    assert_eq!(
        single(
            &with_aggregate,
            "UNWIND [1, 2, 3] AS x RETURN two.f(x) AS v"
        )
        .await?,
        Value::Int(3),
        "the session holding the aggregate folds the rows"
    );
    let rows = with_scalar
        .query("UNWIND [1, 2, 3] AS x RETURN two.f(x) AS v")
        .await?;
    assert_eq!(rows.rows().len(), 3, "the scalar is called per row");
    assert!(
        rows.rows()
            .iter()
            .all(|r| r.value("v") == Some(&Value::Int(7))),
        "the scalar session's call is a scalar call"
    );
    let err = with_nothing
        .query("UNWIND [1, 2, 3] AS x RETURN two.f(x) AS v")
        .await
        .expect_err("a session without the function must not see another session's");
    let msg = text(&err);
    assert!(msg.contains("Unknown function 'two.f'"), "{msg}");
    Ok(())
}

/// The transactions of all sessions share one plan cache, and a plan has the
/// name classified in it.
#[tokio::test]
async fn transactions_of_two_sessions_share_no_plan_of_a_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let with_aggregate = db.session();
    let with_scalar = db.session();
    register_session_aggregate(&with_aggregate, "two", "f")?;
    register_session_scalar(&with_scalar, "two", "f")?;
    let query = "UNWIND [1, 2, 3] AS x RETURN two.f(x) AS v";
    for (session, rows, value) in [(&with_aggregate, 1, 3), (&with_scalar, 3, 7)] {
        let tx = session.tx().await?;
        let got = tx.query(query).await?;
        tx.rollback();
        assert_eq!(got.len(), rows, "expected {rows} rows of {value}");
        assert!(
            got.rows()
                .iter()
                .all(|r| r.value("v") == Some(&Value::Int(value)))
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_aggregate_installed_in_one_database_does_not_route_in_another() -> Result<()> {
    let first = Uni::in_memory().build().await?;
    first.add_plugin(InstanceAggregate {
        manifest: OnceLock::new(),
    })?;
    let second = Uni::in_memory().build().await?;
    let scalar_session = second.session();
    register_session_scalar(&scalar_session, "inst", "f")?;

    assert_eq!(
        single(
            &first.session(),
            "UNWIND [1, 2, 3] AS x RETURN inst.f(x) AS v"
        )
        .await?,
        Value::Int(3),
        "the installing database folds the rows"
    );
    let rows = scalar_session
        .query("UNWIND [1, 2, 3] AS x RETURN inst.f(x) AS v")
        .await?;
    assert_eq!(
        rows.rows().len(),
        3,
        "the other database's scalar is per row"
    );
    let err = second
        .session()
        .query("UNWIND [1, 2] AS x RETURN inst.f(x) AS v")
        .await
        .expect_err("the other database does not have the function");
    let msg = text(&err);
    assert!(msg.contains("Unknown function 'inst.f'"), "{msg}");
    Ok(())
}

/// The Locy compiler refuses a session's plugin aggregate in a YIELD item, as
/// it refuses a built-in aggregate there, and lets a session without it treat
/// the name as the scalar it registered.
#[tokio::test]
async fn locy_yield_classifies_a_session_aggregate_by_session() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {k: 1}), (:N {k: 2})").await?;
    tx.commit().await?;
    let with_aggregate = db.session();
    let with_scalar = db.session();
    register_session_aggregate(&with_aggregate, "ly", "f")?;
    register_session_scalar(&with_scalar, "ly", "f")?;
    let program = "CREATE RULE r AS MATCH (n:N) YIELD KEY n, ly.f(n.k) AS t\nQUERY r RETURN t";

    let err = with_aggregate
        .locy(program)
        .await
        .expect_err("a plugin aggregate in YIELD must be refused");
    let msg = text(&err);
    assert!(
        msg.contains("InvalidAggregation") && msg.contains("YIELD column 't'"),
        "{msg}"
    );

    let result = with_scalar.locy(program).await?;
    let rows = result
        .rows()
        .ok_or_else(|| anyhow::anyhow!("the QUERY returns rows"))?;
    assert_eq!(rows.len(), 2, "one fact per node");
    assert!(
        rows.iter().all(|r| r.get("t") == Some(&Value::Int(7))),
        "the scalar session's call is a scalar call"
    );
    Ok(())
}

/// A prepared program is compiled again once a plugin comes, in the session's
/// registry or the database's: the compiler asks both what a name is.
#[tokio::test]
async fn a_prepared_program_is_compiled_against_the_plugins_there_are() -> Result<()> {
    let program = "CREATE RULE r AS MATCH (n:N) YIELD KEY n, inst.f(n.k) AS t\nQUERY r RETURN t";
    for in_session in [true, false] {
        let db = Uni::in_memory().build().await?;
        let session = db.session();
        let tx = session.tx().await?;
        tx.execute("CREATE (:N {k: 1})").await?;
        let on_session = session.prepare_locy(program).await?;
        let on_tx = tx.prepare_locy(program).await?;

        if in_session {
            register_session_aggregate(&session, "inst", "f")?;
        } else {
            db.add_plugin(InstanceAggregate {
                manifest: OnceLock::new(),
            })?;
        }
        for (route, prepared) in [("session", &on_session), ("transaction", &on_tx)] {
            let err = prepared
                .execute(&[])
                .await
                .expect_err("a plugin aggregate in YIELD must be refused");
            let msg = text(&err);
            assert!(
                msg.contains("InvalidAggregation") && msg.contains("YIELD column 't'"),
                "{route}, in the session's registry: {in_session}: {msg}"
            );
        }
        tx.rollback();
    }
    Ok(())
}
