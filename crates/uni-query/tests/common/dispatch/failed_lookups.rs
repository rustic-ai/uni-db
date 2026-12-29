// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `EXPLAIN RULE` tells a lookup that failed, or a value it cannot compute,
//! from one that found nothing or matched.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, LargeBinaryArray, RecordBatch};
use async_trait::async_trait;
use uni_common::core::id::Vid;
use uni_common::{Node, Value};
use uni_cypher::ast::{Expr, Pattern};
use uni_locy::{CompiledProgram, FactRow, LocyConfig, LocyError, LocyStats};
use uni_query::query::df_graph::locy_delta::{RowRelation, RowStore};
use uni_query::query::df_graph::locy_eval::record_batches_to_locy_rows;
use uni_query::query::df_graph::locy_explain::{
    ProvenanceAnnotation, ProvenanceStore, explain_rule,
};
use uni_query::query::df_graph::locy_traits::DerivedFactSource;

/// Entities that cannot be read, and fixed body rows per `MATCH`.
#[derive(Default)]
struct Source {
    /// The rows of each clause's pattern, by the label it matches.
    body: HashMap<String, Vec<RecordBatch>>,
}

#[async_trait]
impl DerivedFactSource for Source {
    fn lookup_derived(&self, _rule_name: &str) -> Result<Vec<FactRow>, LocyError> {
        Ok(Vec::new())
    }

    async fn execute_pattern(
        &self,
        pattern: &Pattern,
        _where_conditions: &[Expr],
    ) -> Result<Vec<RecordBatch>, LocyError> {
        let shown = format!("{pattern:?}");
        Ok(self
            .body
            .iter()
            .find(|(label, _)| shown.contains(label.as_str()))
            .map(|(_, rows)| rows.clone())
            .unwrap_or_default())
    }

    async fn lookup_nodes_by_vids(&self, _vids: &[u64]) -> Result<HashMap<u64, Value>, LocyError> {
        Err(LocyError::ExecutorError {
            message: "injected node lookup failure".to_string(),
        })
    }

    async fn lookup_edges_by_eids(&self, _eids: &[u64]) -> Result<HashMap<u64, Value>, LocyError> {
        Err(LocyError::ExecutorError {
            message: "injected edge lookup failure".to_string(),
        })
    }
}

fn compiled(program: &str) -> CompiledProgram {
    let program = uni_cypher::parse_locy(program).unwrap();
    uni_locy::compile(&program).unwrap()
}

fn explain_query(program: &CompiledProgram) -> uni_cypher::locy_ast::ExplainRule {
    program
        .commands
        .iter()
        .find_map(|c| match c {
            uni_locy::CompiledCommand::ExplainRule(e) => Some(e.clone()),
            _ => None,
        })
        .unwrap()
}

/// The recorded derivations name nodes by id; `WHERE n.name = ..` needs the
/// nodes. When they cannot be read, the ids stayed ids, the condition was NULL
/// for every derivation, and the fallback explained the fact without them.
#[tokio::test]
async fn explain_fails_when_the_entities_of_a_derivation_cannot_be_read() {
    let program = compiled(
        "CREATE RULE adult AS MATCH (n:Person) YIELD KEY n \
         EXPLAIN RULE adult WHERE n.name = 'Ann'",
    );
    let ann = Value::Node(Node {
        vid: Vid::new(7),
        labels: vec!["Person".to_string()],
        properties: HashMap::from([("name".to_string(), Value::String("Ann".into()))]),
    });
    let facts = RowStore::from([(
        "adult".to_string(),
        RowRelation::new(
            vec!["n".to_string()],
            vec![HashMap::from([("n".to_string(), ann)])],
        ),
    )]);
    let tracker = ProvenanceStore::new();
    tracker.record(
        b"d1".to_vec(),
        ProvenanceAnnotation {
            rule_name: "adult".to_string(),
            clause_index: 0,
            fact_key: b"k1".to_vec(),
            derivation: b"d1".to_vec(),
            support: Vec::new(),
            along_values: HashMap::new(),
            iteration: 0,
            fact_row: HashMap::from([("n".to_string(), Value::Int(7))]),
            proof_probability: None,
            neural_calls: Vec::new(),
        },
    );
    let explained = explain_rule(
        &explain_query(&program),
        &program,
        &Source::default(),
        &LocyConfig::default(),
        &facts,
        &mut LocyStats::default(),
        Some(&tracker),
        None,
    )
    .await;
    let error = explained
        .map(|tree| format!("{tree:?}"))
        .expect_err("the failed lookup is reported");
    assert!(
        error.to_string().contains("injected node lookup failure"),
        "{error}"
    );
}

/// Node 1 with `w`, and one body row binding it to `n`.
fn node(w: i64) -> Value {
    Value::Node(Node {
        vid: Vid::new(1),
        labels: vec!["N".to_string()],
        properties: HashMap::from([("w".to_string(), Value::Int(w))]),
    })
}

fn body_rows(w: i64) -> Vec<RecordBatch> {
    let encoded = uni_common::cypher_value_codec::encode(&node(w));
    let n: ArrayRef = Arc::new(LargeBinaryArray::from(vec![encoded.as_slice()]));
    vec![RecordBatch::try_from_iter([("n", n)]).unwrap()]
}

/// The first clause's value cannot be computed in memory; the second clause's
/// is the fact's. An uncomputable value counted as equal, so the first clause
/// was shown as the fact's derivation.
#[tokio::test]
async fn explain_prefers_a_clause_whose_values_are_known_to_match() {
    for uncomputable in ["unknown.fn(n.w)", "similar_to('a', 'b')"] {
        assert_second_clause_explains(uncomputable).await;
    }
}

async fn assert_second_clause_explains(uncomputable: &str) {
    let program = compiled(&format!(
        "CREATE RULE r AS MATCH (n:First) YIELD KEY n, {uncomputable} AS v \
         CREATE RULE r AS MATCH (n:Second) YIELD KEY n, n.w AS v \
         EXPLAIN RULE r",
    ));
    let facts = RowStore::from([(
        "r".to_string(),
        RowRelation::new(
            vec!["n".to_string(), "v".to_string()],
            vec![HashMap::from([
                ("n".to_string(), node(5)),
                ("v".to_string(), Value::Int(5)),
            ])],
        ),
    )]);
    let source = Source {
        body: HashMap::from([
            ("First".to_string(), body_rows(1)),
            ("Second".to_string(), body_rows(5)),
        ]),
    };
    let tree = explain_rule(
        &explain_query(&program),
        &program,
        &source,
        &LocyConfig::default(),
        &facts,
        &mut LocyStats::default(),
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(tree.children.len(), 1, "{tree:?}");
    assert_eq!(
        tree.children[0].clause_index, 1,
        "{uncomputable}: explained by a clause that yields another value: {tree:?}"
    );
}

/// `EXPLAIN RULE r` over one fact, `n` with `v` 5, whose clause has one body
/// row binding `n` to a node with `w` 0.
async fn explain_error(program: &str) -> String {
    let program = compiled(program);
    let facts = RowStore::from([(
        "r".to_string(),
        RowRelation::new(
            vec!["n".to_string(), "v".to_string()],
            vec![HashMap::from([
                ("n".to_string(), node(0)),
                ("v".to_string(), Value::Int(5)),
            ])],
        ),
    )]);
    let source = Source {
        body: HashMap::from([("First".to_string(), body_rows(0))]),
    };
    explain_rule(
        &explain_query(&program),
        &program,
        &source,
        &LocyConfig::default(),
        &facts,
        &mut LocyStats::default(),
        None,
        None,
    )
    .await
    .map(|tree| format!("{tree:?}"))
    .expect_err("the evaluation failure is reported")
    .to_string()
}

/// A yielded value whose evaluation fails is an error. It counted as "could
/// not be compared", so the fact was explained by a row that may not yield it.
#[tokio::test]
async fn explain_reports_a_yielded_value_that_fails_to_evaluate() {
    let error = explain_error(
        "CREATE RULE r AS MATCH (n:First) YIELD KEY n, 1 / n.w AS v \
         EXPLAIN RULE r",
    )
    .await;
    assert!(error.contains("zero"), "{error}");
}

/// A source that hands over no parameters has each `$name` refused by name,
/// in the command and in the rule it explains.
#[tokio::test]
async fn a_source_without_parameters_refuses_each_parameter() {
    for program in [
        "CREATE RULE r AS MATCH (n:First) YIELD KEY n, 5 AS v \
         EXPLAIN RULE r WHERE n.w = $limit",
        "CREATE RULE r AS MATCH (n:First) YIELD KEY n, $limit AS v \
         EXPLAIN RULE r",
    ] {
        let error = explain_error(program).await;
        assert!(
            error.contains("ParameterMissing") && error.contains("limit"),
            "{program}: {error}"
        );
    }
}

/// A column no decoder reads used to give every fact NULL in it, a value a
/// rule can test and a fact can hold.
#[test]
fn a_fact_that_does_not_decode_is_an_error() {
    let bad: ArrayRef = Arc::new(Decimal128Array::from(vec![5_i128]));
    let batch = RecordBatch::try_from_iter([("amount", bad)]).unwrap();
    let rows = format!("{:?}", record_batches_to_locy_rows(&[batch]));
    assert!(
        rows.starts_with("Err(") && rows.contains("amount"),
        "an undecodable fact read as {rows}"
    );
}

/// Bytes no CypherValue encodes to.
fn garbage() -> ArrayRef {
    Arc::new(LargeBinaryArray::from(vec![b"\xff\xfe nothing".as_slice()]))
}

/// Every query-side reader of an encoded value refuses one that does not
/// decode. Each used to answer NULL.
#[test]
fn an_undecodable_value_is_an_error_everywhere() {
    use arrow_schema::{DataType, Field};
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF};
    use datafusion::scalar::ScalarValue;
    use uni_query::query::df_graph::common::{extract_vids_from_cypher_value_column, loop_lists};
    use uni_query_functions::df_udfs::{create_cypher_size_udf, create_id_udf, scalar_to_value};

    let scalar = ScalarValue::try_from_array(&garbage(), 0).unwrap();
    let call = |udf: ScalarUDF, arg: ColumnarValue| {
        udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![arg],
            arg_fields: vec![Arc::new(Field::new("v", DataType::LargeBinary, true))],
            number_rows: 1,
            return_field: Arc::new(Field::new("r", DataType::Int64, true)),
            config_options: Arc::new(datafusion::config::ConfigOptions::default()),
        })
    };
    let answered: Vec<&str> = [
        (
            "entity column",
            extract_vids_from_cypher_value_column(garbage().as_ref()).is_ok(),
        ),
        ("list column", loop_lists(&garbage(), "a loop").is_ok()),
        ("function argument", scalar_to_value(&scalar).is_ok()),
        (
            "id()",
            call(create_id_udf(), ColumnarValue::Array(garbage())).is_ok(),
        ),
        (
            "size()",
            call(create_cypher_size_udf(), ColumnarValue::Scalar(scalar)).is_ok(),
        ),
    ]
    .into_iter()
    .filter_map(|(what, answered)| answered.then_some(what))
    .collect();
    assert!(answered.is_empty(), "answered: {answered:?}");
}
