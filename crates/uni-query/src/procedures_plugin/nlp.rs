// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The `uni.nlp.*` procedures, over a kniv v7 model from the Uni-Xervo
//! runtime:
//!
//! - `uni.nlp.extract` / `uni.nlp.entities`: fact and entity extraction,
//!   thin adapters over [`crate::nlp::run_extract`] that run against the
//!   session's schema (a forked session's merged schema included).
//! - `uni.nlp.words` / `uni.nlp.sentences`: per-word and per-sentence
//!   linguistic analysis, over [`crate::nlp::run_analyze`].
//!
//! Each decodes its `input` and `options` arguments and emits one row per
//! fact, entity, word or sentence.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use uni_common::Value;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName, SideEffects};

use crate::nlp::{
    AnalyzeKind, AnalyzeOptions, AnalyzeRows, AnalyzedSentence, AnalyzedWord, ExtractKind,
    ExtractOptions, ExtractRows, ExtractedEntity, ExtractedFact, NlpExtractError, NlpInput,
    run_analyze, run_extract,
};
use crate::procedures_plugin::host_args::{arg, arg_with_default};
use crate::procedures_plugin::vector::run_search_procedure;
use crate::query::df_graph::procedure_call::build_typed_column;
use crate::query::executor::procedure_host::QueryProcedureHost;

/// A dynamic-value (list or map) yield column, as list yields are elsewhere.
fn list_field(name: &str) -> Field {
    Field::new(name.to_owned(), DataType::LargeBinary, true).with_metadata(HashMap::from([(
        "cv_encoded".to_owned(),
        "true".to_owned(),
    )]))
}

fn int(name: &str) -> Field {
    Field::new(name.to_owned(), DataType::Int64, true)
}

fn text(name: &str) -> Field {
    Field::new(name.to_owned(), DataType::Utf8, true)
}

fn flag(name: &str) -> Field {
    Field::new(name.to_owned(), DataType::Boolean, true)
}

fn float(name: &str) -> Field {
    Field::new(name.to_owned(), DataType::Float64, true)
}

fn args() -> Vec<uni_plugin::traits::procedure::NamedArgType> {
    vec![
        arg(
            "input",
            ArgType::CypherValue,
            "Text to analyse: a string, a list of strings (one document each), \
             or a list of {speaker, text} maps (one conversation).",
        ),
        arg_with_default(
            "options",
            ArgType::CypherValue,
            ScalarValue::Null,
            "Options map (optional): `alias`, `relations`, `entity_types`, `schema` \
             ('graph' or {labels, edge_types}), `top_per_pair`, `rel_offsets`.",
        ),
    ]
}

fn extract_signature() -> &'static ProcedureSignature {
    static SIG: OnceLock<ProcedureSignature> = OnceLock::new();
    SIG.get_or_init(|| ProcedureSignature {
        args: args(),
        yields: vec![
            int("doc"),
            int("window"),
            int("head"),
            text("head_text"),
            text("head_type"),
            flag("head_speaker"),
            int("head_start"),
            int("head_end"),
            int("head_turn"),
            text("relation"),
            int("tail"),
            text("tail_text"),
            text("tail_type"),
            flag("tail_speaker"),
            int("tail_start"),
            int("tail_end"),
            int("tail_turn"),
            text("polarity"),
            text("modality"),
            int("holder"),
            int("time"),
            float("margin"),
            float("confidence"),
            text("model_alias"),
            text("model_id"),
        ],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Extract facts (head --relation--> tail, with polarity, modality, holder, \
               time and margin) from text with a kniv v7 model."
            .to_owned(),
    })
}

fn entities_signature() -> &'static ProcedureSignature {
    static SIG: OnceLock<ProcedureSignature> = OnceLock::new();
    SIG.get_or_init(|| ProcedureSignature {
        args: args(),
        yields: vec![
            int("doc"),
            int("window"),
            int("entity"),
            text("text"),
            text("entity_type"),
            flag("speaker"),
            list_field("mentions"),
            list_field("mention_starts"),
            list_field("mention_ends"),
            list_field("mention_turns"),
            text("model_alias"),
            text("model_id"),
        ],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Extract typed entities, grouped across their mentions, from text with a \
               kniv v7 model."
            .to_owned(),
    })
}

fn analyze_args() -> Vec<uni_plugin::traits::procedure::NamedArgType> {
    vec![
        arg(
            "input",
            ArgType::CypherValue,
            "Text to analyse: a string, a list of strings (one document each), \
             or a list of {speaker, text} maps (one conversation).",
        ),
        arg_with_default(
            "options",
            ArgType::CypherValue,
            ScalarValue::Null,
            "Options map (optional): `alias`.",
        ),
    ]
}

fn words_signature() -> &'static ProcedureSignature {
    static SIG: OnceLock<ProcedureSignature> = OnceLock::new();
    SIG.get_or_init(|| ProcedureSignature {
        args: analyze_args(),
        yields: vec![
            int("doc"),
            int("window"),
            int("sentence"),
            int("word"),
            text("text"),
            int("start"),
            int("end"),
            int("turn"),
            text("speaker"),
            text("pos"),
            text("morph"),
            text("lemma"),
            int("head"),
            text("deprel"),
            text("model_alias"),
            text("model_id"),
        ],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Analyse text word by word with a kniv v7 model: part of speech, \
               morphology, lemma, and dependency head and relation."
            .to_owned(),
    })
}

fn sentences_signature() -> &'static ProcedureSignature {
    static SIG: OnceLock<ProcedureSignature> = OnceLock::new();
    SIG.get_or_init(|| ProcedureSignature {
        args: analyze_args(),
        yields: vec![
            int("doc"),
            int("window"),
            int("sentence"),
            text("text"),
            int("start"),
            int("end"),
            int("turn"),
            text("speaker"),
            text("sentiment"),
            list_field("acts"),
            list_field("act_scores"),
            flag("whole"),
            text("model_alias"),
            text("model_id"),
        ],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Analyse text sentence by sentence with a kniv v7 model: sentiment and \
               dialogue acts."
            .to_owned(),
    })
}

fn opt_int(v: Option<usize>) -> Value {
    v.map_or(Value::Null, |n| Value::Int(n as i64))
}

fn int_list(vs: &[Option<usize>]) -> Value {
    Value::List(vs.iter().map(|v| opt_int(*v)).collect())
}

fn fact_value(row: &ExtractedFact, column: &str) -> Value {
    match column {
        "doc" => Value::Int(row.doc as i64),
        "window" => Value::Int(row.window as i64),
        "head" => Value::Int(row.head as i64),
        "head_text" => Value::String(row.head_text.clone()),
        "head_type" => Value::String(row.head_type.clone()),
        "head_speaker" => Value::Bool(row.head_speaker),
        "head_start" => opt_int(row.head_start),
        "head_end" => opt_int(row.head_end),
        "head_turn" => opt_int(row.head_turn),
        "relation" => Value::String(row.relation.clone()),
        "tail" => Value::Int(row.tail as i64),
        "tail_text" => Value::String(row.tail_text.clone()),
        "tail_type" => Value::String(row.tail_type.clone()),
        "tail_speaker" => Value::Bool(row.tail_speaker),
        "tail_start" => opt_int(row.tail_start),
        "tail_end" => opt_int(row.tail_end),
        "tail_turn" => opt_int(row.tail_turn),
        "polarity" => Value::String(row.polarity.clone()),
        "modality" => Value::String(row.modality.clone()),
        "holder" => opt_int(row.holder),
        "time" => opt_int(row.time),
        "margin" => Value::Float(row.margin),
        "confidence" => Value::Float(row.confidence),
        "model_alias" => Value::String(row.model_alias.clone()),
        "model_id" => Value::String(row.model_id.clone()),
        _ => Value::Null,
    }
}

fn entity_value(row: &ExtractedEntity, column: &str) -> Value {
    match column {
        "doc" => Value::Int(row.doc as i64),
        "window" => Value::Int(row.window as i64),
        "entity" => Value::Int(row.entity as i64),
        "text" => Value::String(row.text.clone()),
        "entity_type" => Value::String(row.entity_type.clone()),
        "speaker" => Value::Bool(row.speaker),
        "mentions" => Value::List(
            row.mentions
                .iter()
                .map(|m| Value::String(m.clone()))
                .collect(),
        ),
        "mention_starts" => int_list(&row.mention_starts),
        "mention_ends" => int_list(&row.mention_ends),
        "mention_turns" => int_list(&row.mention_turns),
        "model_alias" => Value::String(row.model_alias.clone()),
        "model_id" => Value::String(row.model_id.clone()),
        _ => Value::Null,
    }
}

fn opt_text(v: Option<&String>) -> Value {
    v.map_or(Value::Null, |s| Value::String(s.clone()))
}

fn word_value(row: &AnalyzedWord, column: &str) -> Value {
    match column {
        "doc" => Value::Int(row.doc as i64),
        "window" => Value::Int(row.window as i64),
        "sentence" => opt_int(row.sentence),
        "word" => Value::Int(row.word as i64),
        "text" => Value::String(row.text.clone()),
        "start" => opt_int(row.start),
        "end" => opt_int(row.end),
        "turn" => opt_int(row.turn),
        "speaker" => opt_text(row.speaker.as_ref()),
        "pos" => opt_text(row.pos.as_ref()),
        "morph" => opt_text(row.morph.as_ref()),
        "lemma" => opt_text(row.lemma.as_ref()),
        "head" => opt_int(row.head),
        "deprel" => opt_text(row.deprel.as_ref()),
        "model_alias" => Value::String(row.model_alias.clone()),
        "model_id" => Value::String(row.model_id.clone()),
        _ => Value::Null,
    }
}

fn sentence_value(row: &AnalyzedSentence, column: &str) -> Value {
    match column {
        "doc" => Value::Int(row.doc as i64),
        "window" => Value::Int(row.window as i64),
        "sentence" => Value::Int(row.sentence as i64),
        "text" => Value::String(row.text.clone()),
        "start" => opt_int(row.start),
        "end" => opt_int(row.end),
        "turn" => opt_int(row.turn),
        "speaker" => opt_text(row.speaker.as_ref()),
        "sentiment" => opt_text(row.sentiment.as_ref()),
        "acts" => Value::List(row.acts.iter().map(|a| Value::String(a.clone())).collect()),
        "act_scores" => Value::Map(
            row.act_scores
                .iter()
                .map(|(act, p)| (act.clone(), Value::Float(*p)))
                .collect(),
        ),
        "whole" => Value::Bool(row.whole),
        "model_alias" => Value::String(row.model_alias.clone()),
        "model_id" => Value::String(row.model_id.clone()),
        _ => Value::Null,
    }
}

/// Build the result batch: one column per requested yield, in yield order,
/// typed by the output schema.
fn build_batch<R>(
    rows: &[R],
    yield_items: &[(String, Option<String>)],
    schema: &SchemaRef,
    value: impl Fn(&R, &str) -> Value,
) -> DFResult<RecordBatch> {
    let mut columns = Vec::with_capacity(yield_items.len());
    for (i, (name, _alias)) in yield_items.iter().enumerate() {
        let values: Vec<Value> = rows.iter().map(|r| value(r, name)).collect();
        let field = schema.fields().get(i).map_or_else(
            || Field::new(name, DataType::Utf8, true),
            |f| f.as_ref().clone(),
        );
        columns.push(build_typed_column(
            "uni.nlp",
            name,
            values.iter().map(|v| (!v.is_null()).then_some(v)),
            rows.len(),
            &field,
        )?);
    }
    if columns.is_empty() {
        return RecordBatch::try_new_with_options(
            schema.clone(),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
    }
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// An extraction error as a DataFusion error. Malformed input and refused
/// options are typed `UniError::InvalidArgument`, kept as the source so the
/// caller gets that variant; a missing runtime or a model failure is text.
fn to_df_error(proc_name: &str, err: NlpExtractError) -> DataFusionError {
    let message = format!("{proc_name}: {err}");
    let typed = match err {
        NlpExtractError::InvalidOption { context, detail } => {
            uni_common::UniError::InvalidArgument {
                arg: context,
                message: detail,
            }
        }
        NlpExtractError::InvalidArgument(detail) => uni_common::UniError::InvalidArgument {
            arg: proc_name.to_owned(),
            message: detail,
        },
        NlpExtractError::NotConfigured | NlpExtractError::Model(_) => {
            return DataFusionError::Execution(message);
        }
    };
    crate::typed_error::df_error_with(message, typed)
}

async fn run(
    proc_name: &'static str,
    kind: ExtractKind,
    host: QueryProcedureHost,
    uni_args: Vec<Value>,
    yield_items: Vec<(String, Option<String>)>,
    schema: SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    let input_value = uni_args.first().cloned().unwrap_or(Value::Null);
    let options_value = uni_args.get(1).cloned().unwrap_or(Value::Null);
    let input = NlpInput::from_value(&input_value).map_err(|e| to_df_error(proc_name, e))?;
    let opts =
        ExtractOptions::from_value(&options_value, kind).map_err(|e| to_df_error(proc_name, e))?;
    let runtime = host
        .xervo_runtime()
        .cloned()
        .ok_or_else(|| to_df_error(proc_name, NlpExtractError::NotConfigured))?;
    let graph_schema = host.storage().schema_manager().schema();
    let rows = run_extract(&runtime, &graph_schema, &input, &opts, kind)
        .await
        .map_err(|e| to_df_error(proc_name, e))?;
    let batch = match rows {
        ExtractRows::Facts(rows) => build_batch(&rows, &yield_items, &schema, fact_value)?,
        ExtractRows::Entities(rows) => build_batch(&rows, &yield_items, &schema, entity_value)?,
    };
    Ok(Some(batch))
}

async fn run_analysis(
    proc_name: &'static str,
    kind: AnalyzeKind,
    host: QueryProcedureHost,
    uni_args: Vec<Value>,
    yield_items: Vec<(String, Option<String>)>,
    schema: SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    let input_value = uni_args.first().cloned().unwrap_or(Value::Null);
    let options_value = uni_args.get(1).cloned().unwrap_or(Value::Null);
    let input = NlpInput::from_value(&input_value).map_err(|e| to_df_error(proc_name, e))?;
    let opts = AnalyzeOptions::from_value(&options_value).map_err(|e| to_df_error(proc_name, e))?;
    let runtime = host
        .xervo_runtime()
        .cloned()
        .ok_or_else(|| to_df_error(proc_name, NlpExtractError::NotConfigured))?;
    let rows = run_analyze(&runtime, &input, &opts, kind)
        .await
        .map_err(|e| to_df_error(proc_name, e))?;
    let batch = match rows {
        AnalyzeRows::Words(rows) => build_batch(&rows, &yield_items, &schema, word_value)?,
        AnalyzeRows::Sentences(rows) => build_batch(&rows, &yield_items, &schema, sentence_value)?,
    };
    Ok(Some(batch))
}

#[derive(Debug)]
struct NlpExtractProc;

impl ProcedurePlugin for NlpExtractProc {
    fn signature(&self) -> &ProcedureSignature {
        extract_signature()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        run_search_procedure(
            "uni.nlp.extract",
            &ctx,
            args,
            extract_signature(),
            |host, uni_args, yield_items, schema| {
                run(
                    "uni.nlp.extract",
                    ExtractKind::Facts,
                    host,
                    uni_args,
                    yield_items,
                    schema,
                )
            },
        )
    }
}

#[derive(Debug)]
struct NlpEntitiesProc;

impl ProcedurePlugin for NlpEntitiesProc {
    fn signature(&self) -> &ProcedureSignature {
        entities_signature()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        run_search_procedure(
            "uni.nlp.entities",
            &ctx,
            args,
            entities_signature(),
            |host, uni_args, yield_items, schema| {
                run(
                    "uni.nlp.entities",
                    ExtractKind::Entities,
                    host,
                    uni_args,
                    yield_items,
                    schema,
                )
            },
        )
    }
}

#[derive(Debug)]
struct NlpWordsProc;

impl ProcedurePlugin for NlpWordsProc {
    fn signature(&self) -> &ProcedureSignature {
        words_signature()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        run_search_procedure(
            "uni.nlp.words",
            &ctx,
            args,
            words_signature(),
            |host, uni_args, yield_items, schema| {
                run_analysis(
                    "uni.nlp.words",
                    AnalyzeKind::Words,
                    host,
                    uni_args,
                    yield_items,
                    schema,
                )
            },
        )
    }
}

#[derive(Debug)]
struct NlpSentencesProc;

impl ProcedurePlugin for NlpSentencesProc {
    fn signature(&self) -> &ProcedureSignature {
        sentences_signature()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        run_search_procedure(
            "uni.nlp.sentences",
            &ctx,
            args,
            sentences_signature(),
            |host, uni_args, yield_items, schema| {
                run_analysis(
                    "uni.nlp.sentences",
                    AnalyzeKind::Sentences,
                    host,
                    uni_args,
                    yield_items,
                    schema,
                )
            },
        )
    }
}

/// Register the `uni.nlp.*` procedures into `r`.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if a qname is taken.
pub fn register_into(r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
    r.procedure(
        QName::new("uni", "nlp.extract"),
        extract_signature().clone(),
        Arc::new(NlpExtractProc),
    )?;
    r.procedure(
        QName::new("uni", "nlp.entities"),
        entities_signature().clone(),
        Arc::new(NlpEntitiesProc),
    )?;
    r.procedure(
        QName::new("uni", "nlp.words"),
        words_signature().clone(),
        Arc::new(NlpWordsProc),
    )?;
    r.procedure(
        QName::new("uni", "nlp.sentences"),
        sentences_signature().clone(),
        Arc::new(NlpSentencesProc),
    )?;
    Ok(())
}
