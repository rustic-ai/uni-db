// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.periodic.*` procedures — Cypher-facing wrappers over the
//! host's [`SchedulerControl`].
//!
//! These procedures translate Cypher `CALL` sites to method calls on
//! the host's [`uni_plugin::scheduler::SchedulerControl`] trait
//! object. The host (`uni-db`) constructs an `Arc<dyn SchedulerControl>`
//! pointing at its `SchedulerHost::scheduler()` and passes it to
//! [`register_into`] so the procedures' invocations land on the live
//! scheduler.
//!
//! ## Procedures
//!
//! - `uni.periodic.schedule(qname, kind, schedule_arg)` — register a
//!   job. `kind` is `"periodic"` (Periodic) | `"cron"` (Cron) |
//!   `"manual"` (Manual). `schedule_arg` is the interval in seconds for
//!   `periodic`, a cron expression of six fields, seconds first, for
//!   `cron`, and ignored for `manual`, which runs the job once.
//! - `uni.periodic.cancel(qname)` — cancel a job; yields `true` if the
//!   job was found.
//! - `uni.periodic.list()` — yield one row per known job with `qname`,
//!   `status`, `consecutive_failures`, and `last_error`: why the last run
//!   failed, null if it did not.
//! - `uni.periodic.submit(cypher)` — synchronously run one write-mode
//!   Cypher body through the scheduler.
//! - `uni.periodic.iterate(query, mutating_query, options_json)` — run
//!   the read-only driver `query`, then the mutating query once per batch
//!   of `batchSize` driver rows, each batch in its own transaction; see
//!   `iterate_invoke` for the options and binding rules.
//! - `uni.periodic.commit()` — sync sentinel; v1 no-op.

// Rust guideline compliant

use std::sync::OnceLock;
use std::sync::{Arc, Weak};
use std::time::Duration;

use std::collections::HashMap;

use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_common::Value;
use uni_common::cypher_text::quote_identifier;
use uni_common::options::{OptionError, OptionErrorKind, OptionMap};
use uni_plugin::adapter_common::batch_builder::{batch_into_stream, blocking_batch_stream};
use uni_plugin::scheduler::{CallerContext, SchedulerControl};
use uni_plugin::traits::background::Schedule;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName};

/// The six `uni.periodic.*` procedures, dispatched through a single
/// [`ProcedurePlugin`] impl.
///
/// Per-variant `ProcedureSignature`s are constructed lazily and cached
/// in process-global `OnceLock`s so the trait's `signature()` accessor
/// can hand out a stable reference.
#[derive(Clone, Copy, Debug)]
pub enum PeriodicProc {
    /// `uni.periodic.schedule(qname, kind, schedule_arg)`.
    Schedule,
    /// `uni.periodic.cancel(qname)`.
    Cancel,
    /// `uni.periodic.list()`.
    List,
    /// `uni.periodic.submit(cypher)`.
    Submit,
    /// `uni.periodic.iterate(query, mutating_query, options_json)`.
    Iterate,
    /// `uni.periodic.commit()`.
    Commit,
}

/// Concrete [`ProcedurePlugin`] that pairs a [`PeriodicProc`] variant
/// with the live [`SchedulerControl`] handle.
#[derive(Debug)]
pub struct PeriodicProcPlugin {
    proc: PeriodicProc,
    /// Weak, because the plugin registry owns this procedure and the scheduler's
    /// job host leads back to the registry through the storage manager. An `Arc`
    /// kept both, the storage manager's caches included, for every database
    /// opened and shut down (#371).
    scheduler: Weak<dyn SchedulerControl>,
}

impl PeriodicProc {
    /// Every periodic procedure, in registration order.
    pub const ALL: &'static [Self] = &[
        Self::Schedule,
        Self::Cancel,
        Self::List,
        Self::Submit,
        Self::Iterate,
        Self::Commit,
    ];

    /// Qualified procedure name.
    #[must_use]
    pub fn qname(&self) -> QName {
        let local = match self {
            Self::Schedule => "periodic.schedule",
            Self::Cancel => "periodic.cancel",
            Self::List => "periodic.list",
            Self::Submit => "periodic.submit",
            Self::Iterate => "periodic.iterate",
            Self::Commit => "periodic.commit",
        };
        QName::new("uni", local)
    }

    fn build_signature(&self) -> ProcedureSignature {
        match self {
            Self::Schedule => ProcedureSignature {
                args: vec![
                    NamedArgType {
                        name: smol_str::SmolStr::new("qname"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "Fully-qualified job id (e.g. `uni.system.ttl_sweep`).".to_owned(),
                    },
                    NamedArgType {
                        name: smol_str::SmolStr::new("kind"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "`\"periodic\"`, `\"cron\"`, or `\"manual\"`.".to_owned(),
                    },
                    NamedArgType {
                        name: smol_str::SmolStr::new("schedule_arg"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "Interval seconds for `periodic`, a cron expression of six fields \
                              (seconds first) for `cron`, ignored for `manual`, which runs the \
                              job once."
                            .to_owned(),
                    },
                ],
                yields: vec![Field::new("registered", DataType::Boolean, false)],
                reads: uni_plugin::traits::procedure::GraphReads::Nothing,
                mode: ProcedureMode::Write,
                side_effects: uni_plugin::SideEffects::Writes,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "Register a background job to fire on the given schedule.".to_owned(),
            },
            Self::Cancel => ProcedureSignature {
                args: vec![NamedArgType {
                    name: smol_str::SmolStr::new("qname"),
                    names: uni_plugin::traits::procedure::ArgNames::Nothing,
                    ty: ArgType::Primitive(DataType::Utf8),
                    default: None,
                    doc: "Fully-qualified job id to cancel.".to_owned(),
                }],
                yields: vec![Field::new("cancelled", DataType::Boolean, false)],
                reads: uni_plugin::traits::procedure::GraphReads::Nothing,
                mode: ProcedureMode::Write,
                side_effects: uni_plugin::SideEffects::Writes,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "Cancel a previously-scheduled job.".to_owned(),
            },
            Self::List => ProcedureSignature {
                args: vec![],
                yields: vec![
                    Field::new("qname", DataType::Utf8, false),
                    Field::new("status", DataType::Utf8, false),
                    Field::new("consecutive_failures", DataType::Int64, false),
                    Field::new("last_error", DataType::Utf8, true),
                ],
                reads: uni_plugin::traits::procedure::GraphReads::Nothing,
                mode: ProcedureMode::Read,
                side_effects: uni_plugin::SideEffects::ReadOnly,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "List every known background job with its current status.".to_owned(),
            },
            Self::Submit => ProcedureSignature {
                args: vec![NamedArgType {
                    name: smol_str::SmolStr::new("cypher"),
                    names: uni_plugin::traits::procedure::ArgNames::Nothing,
                    ty: ArgType::Primitive(DataType::Utf8),
                    default: None,
                    doc: "Write-mode Cypher body to run once, as soon as possible.".to_owned(),
                }],
                yields: vec![Field::new("submitted", DataType::Boolean, false)],
                reads: uni_plugin::traits::procedure::GraphReads::Unlisted,
                mode: ProcedureMode::Write,
                side_effects: uni_plugin::SideEffects::Writes,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "Submit a one-shot Cypher body for synchronous write-mode execution."
                    .to_owned(),
            },
            Self::Iterate => ProcedureSignature {
                args: vec![
                    NamedArgType {
                        name: smol_str::SmolStr::new("query"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "Read-only driver Cypher query; its rows feed the batches.".to_owned(),
                    },
                    NamedArgType {
                        name: smol_str::SmolStr::new("mutating_query"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "Write Cypher run once per batch, in its own transaction, with each \
                              driver column bound as a variable of the same name (one row per \
                              driver row) and the batch as `$_batch`."
                            .to_owned(),
                    },
                    NamedArgType {
                        name: smol_str::SmolStr::new("options_json"),
                        names: uni_plugin::traits::procedure::ArgNames::Nothing,
                        ty: ArgType::Primitive(DataType::Utf8),
                        default: None,
                        doc: "JSON object: `batchSize` (positive integer, default 1000), `params` \
                              (map passed to both queries), `parallel` (only `false`). Any other \
                              key is refused."
                            .to_owned(),
                    },
                ],
                yields: vec![
                    Field::new("batches", DataType::Int64, false),
                    Field::new("total", DataType::Int64, false),
                ],
                reads: uni_plugin::traits::procedure::GraphReads::Unlisted,
                mode: ProcedureMode::Write,
                side_effects: uni_plugin::SideEffects::Writes,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "Run a read-only driver query and apply a write query to its rows in \
                       batches, one transaction per batch."
                    .to_owned(),
            },
            Self::Commit => ProcedureSignature {
                args: vec![],
                yields: vec![Field::new("committed", DataType::Boolean, false)],
                reads: uni_plugin::traits::procedure::GraphReads::Nothing,
                mode: ProcedureMode::Read,
                side_effects: uni_plugin::SideEffects::ReadOnly,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: "Force the scheduler persistence backend to flush its checkpoint buffer."
                    .to_owned(),
            },
        }
    }

    fn signature_cached(&self) -> &'static ProcedureSignature {
        // One `OnceLock` per variant so each can hand back a `'static`
        // reference without re-allocating on every call.
        static SCHEDULE: OnceLock<ProcedureSignature> = OnceLock::new();
        static CANCEL: OnceLock<ProcedureSignature> = OnceLock::new();
        static LIST: OnceLock<ProcedureSignature> = OnceLock::new();
        static SUBMIT: OnceLock<ProcedureSignature> = OnceLock::new();
        static ITERATE: OnceLock<ProcedureSignature> = OnceLock::new();
        static COMMIT: OnceLock<ProcedureSignature> = OnceLock::new();
        match self {
            Self::Schedule => SCHEDULE.get_or_init(|| self.build_signature()),
            Self::Cancel => CANCEL.get_or_init(|| self.build_signature()),
            Self::List => LIST.get_or_init(|| self.build_signature()),
            Self::Submit => SUBMIT.get_or_init(|| self.build_signature()),
            Self::Iterate => ITERATE.get_or_init(|| self.build_signature()),
            Self::Commit => COMMIT.get_or_init(|| self.build_signature()),
        }
    }
}

impl PeriodicProcPlugin {
    /// Construct with a variant and a handle to the live scheduler, which the
    /// caller keeps alive for as long as the procedure is to work.
    #[must_use]
    pub fn new(proc: PeriodicProc, scheduler: &Arc<dyn SchedulerControl>) -> Self {
        Self {
            proc,
            scheduler: Arc::downgrade(scheduler),
        }
    }
}

impl ProcedurePlugin for PeriodicProcPlugin {
    fn signature(&self) -> &ProcedureSignature {
        self.proc.signature_cached()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        // Every statement these procedures run is the caller's: it runs
        // under the caller's principal, session plugins and deadline, so an
        // authorization policy judges the caller (they used to run as an
        // anonymous session, so a caller denied a write could make it here).
        let caller = CallerContext::from_procedure(&ctx);
        let scheduler = self
            .scheduler
            .upgrade()
            .ok_or_else(|| FnError::new(0xB3E, "uni.periodic: the database is closed"))?;
        match self.proc {
            PeriodicProc::Schedule => schedule_invoke(&*scheduler, args),
            PeriodicProc::Cancel => cancel_invoke(&*scheduler, args),
            PeriodicProc::List => list_invoke(&*scheduler),
            PeriodicProc::Submit => submit_invoke(scheduler, caller, args),
            PeriodicProc::Iterate => iterate_invoke(scheduler, caller, args),
            PeriodicProc::Commit => commit_invoke(&*scheduler),
        }
    }
}

/// Register `uni.periodic.*` procedures into `r`.
///
/// Pass `scheduler` so the procedures' `invoke()` bodies can reach the
/// live scheduler. They do not keep it alive.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if any qname is
/// already taken.
pub fn register_into(
    r: &mut PluginRegistrar<'_>,
    scheduler: &Arc<dyn SchedulerControl>,
) -> Result<(), PluginError> {
    for proc in PeriodicProc::ALL {
        r.procedure(
            proc.qname(),
            proc.signature_cached().clone(),
            Arc::new(PeriodicProcPlugin::new(*proc, scheduler)),
        )?;
    }
    Ok(())
}

fn schedule_invoke(
    scheduler: &dyn SchedulerControl,
    args: &[ColumnarValue],
) -> Result<SendableRecordBatchStream, FnError> {
    let qname_str = extract_utf8(args, 0, "qname")?;
    let kind = extract_utf8(args, 1, "kind")?;
    let schedule_arg = extract_utf8(args, 2, "schedule_arg")?;

    let id = QName::parse(&qname_str).map_err(|e| {
        FnError::new(
            0xB30,
            format!("uni.periodic.schedule: bad qname `{qname_str}`: {e}"),
        )
    })?;

    let schedule = match kind.as_str() {
        "manual" => Schedule::Manual,
        "periodic" => {
            let secs: u64 = schedule_arg.parse().map_err(|e| {
                FnError::new(
                    0xB31,
                    format!("uni.periodic.schedule: bad interval_secs `{schedule_arg}`: {e}"),
                )
            })?;
            Schedule::Periodic(Duration::from_secs(secs))
        }
        "cron" => {
            // Validate the expression now so a malformed schedule
            // is caught at registration rather than at first tick.
            let _: cron::Schedule = schedule_arg.parse().map_err(|e| {
                FnError::new(
                    0xB33,
                    format!("uni.periodic.schedule: bad cron expression `{schedule_arg}`: {e}"),
                )
            })?;
            Schedule::Cron(smol_str::SmolStr::new(&schedule_arg))
        }
        other => {
            return Err(FnError::new(
                0xB32,
                format!(
                    "uni.periodic.schedule: unknown kind `{other}` (expected `manual`, `periodic`, or `cron`)"
                ),
            ));
        }
    };

    // #233: reporting `registered: true` unconditionally hid a failed
    // persist, so the caller was told the job was registered and it vanished
    // at the next restart.
    scheduler.add_scheduled_job(id, schedule)?;

    single_bool("registered", true)
}

fn cancel_invoke(
    scheduler: &dyn SchedulerControl,
    args: &[ColumnarValue],
) -> Result<SendableRecordBatchStream, FnError> {
    let qname_str = extract_utf8(args, 0, "qname")?;
    let id = QName::parse(&qname_str).map_err(|e| {
        // Renumbered from 0xB33 (which now exclusively means "bad
        // cron expression" in schedule_invoke) to 0xB37.
        FnError::new(
            0xB37,
            format!("uni.periodic.cancel: bad qname `{qname_str}`: {e}"),
        )
    })?;
    // #233: a persistence failure used to be invisible here, so `cancelled`
    // read `true` while the job resurrected on the next restart.
    let cancelled = scheduler.cancel(&id)?;
    single_bool("cancelled", cancelled)
}

fn list_invoke(scheduler: &dyn SchedulerControl) -> Result<SendableRecordBatchStream, FnError> {
    let records = scheduler.list();
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("qname", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("consecutive_failures", DataType::Int64, false),
        Field::new("last_error", DataType::Utf8, true),
    ]));
    let qnames: Vec<String> = records.iter().map(|r| r.id.to_string()).collect();
    let statuses: Vec<String> = records.iter().map(|r| format!("{:?}", r.status)).collect();
    // Int64: Cypher integers are 64-bit, and the procedure-output decoder
    // refuses UInt32, so a UInt32 column made every `CALL uni.periodic.list()`
    // fail.
    let failures: Vec<i64> = records
        .iter()
        .map(|r| i64::from(r.consecutive_failures))
        .collect();
    let errors: Vec<Option<String>> = records
        .iter()
        .map(|r| scheduler.last_error(&r.id))
        .collect();
    let cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from(qnames)),
        Arc::new(StringArray::from(statuses)),
        Arc::new(Int64Array::from(failures)),
        Arc::new(StringArray::from(errors)),
    ];
    let batch = RecordBatch::try_new(schema, cols).map_err(|e| {
        FnError::new(
            0xB34,
            format!("uni.periodic.list: failed to build batch: {e}"),
        )
    })?;
    Ok(batch_into_stream(batch))
}

fn submit_invoke(
    scheduler: Arc<dyn SchedulerControl>,
    caller: CallerContext,
    args: &[ColumnarValue],
) -> Result<SendableRecordBatchStream, FnError> {
    let cypher = extract_utf8(args, 0, "cypher")?;
    let schema = bool_schema("submitted");
    Ok(blocking_batch_stream(Arc::clone(&schema), move || {
        scheduler.submit_cypher(&caller, &cypher)?;
        bool_batch(schema, true)
    }))
}

/// Default number of driver rows per batch.
pub const ITERATE_DEFAULT_BATCH_SIZE: u64 = 1000;

/// The parameter a batch's rows are bound to.
const BATCH_PARAM: &str = "_batch";

/// The parameter that holds a batch's rows as [`BatchPlan`] reads them, when
/// a driver column holds graph elements.
const BATCH_ROWS_PARAM: &str = "_batch_rows";

/// The options of `uni.periodic.iterate`.
#[derive(Debug, Clone, PartialEq)]
struct IterateOptions {
    batch_size: usize,
    params: HashMap<String, Value>,
}

/// Reads the `options_json` argument of `uni.periodic.iterate`.
///
/// Every key is consumed or refused: `batchSize` (a positive integer),
/// `params` (a map, none named `_batch` or `_batch_rows`), `parallel` (only `false`: batches
/// run one after another, each in its own transaction, and concurrent
/// batches over one driver result are not implemented).
fn parse_iterate_options(options_json: &str) -> Result<IterateOptions, OptionError> {
    const CONTEXT: &str = "uni.periodic.iterate";
    let json: serde_json::Value = serde_json::from_str(options_json).map_err(|e| {
        OptionError::new(
            CONTEXT,
            None,
            OptionErrorKind::NotAMap,
            format!(
                "options_json is not valid JSON ({e}); pass a JSON object such as \
                 '{{\"batchSize\": 1000}}', or '{{}}' for the defaults"
            ),
        )
    })?;
    let mut opts = OptionMap::from_json(CONTEXT, &json)?;
    let batch_size = opts
        .take_in::<u64, _>("batchSize", 1..)?
        .unwrap_or(ITERATE_DEFAULT_BATCH_SIZE);
    let batch_size = usize::try_from(batch_size)
        .map_err(|_| opts.invalid("batchSize", "is larger than this platform can address"))?;
    let params = opts
        .take::<HashMap<String, Value>>("params")?
        .unwrap_or_default();
    for reserved in [BATCH_PARAM, BATCH_ROWS_PARAM] {
        if params.contains_key(reserved) {
            return Err(opts.invalid(
                "params",
                format!(
                    "may not name the parameter `{reserved}`, which holds each batch's rows; \
                     rename it"
                ),
            ));
        }
    }
    if opts.take::<bool>("parallel")? == Some(true) {
        return Err(opts.invalid(
            "parallel",
            "cannot be true: parallel batches are not supported, batches run one after \
             another, each in its own transaction; omit `parallel` or pass `false`",
        ));
    }
    opts.finish()?;
    Ok(IterateOptions { batch_size, params })
}

/// What the driver's rows hold in one column.
#[derive(Debug, Clone, PartialEq)]
enum DriverColumn {
    /// Anything but the two below, passed to the batch as it is.
    Value,
    /// Nodes or nulls, with the labels all of the nodes have.
    Nodes(Vec<String>),
    /// Relationships or nulls, with the types they have.
    Relationships(Vec<String>),
    /// What another column's property of that name holds; not bound.
    Property,
}

impl DriverColumn {
    /// Whether a batch matches what the column holds by id.
    fn holds_elements(&self) -> bool {
        matches!(self, Self::Nodes(_) | Self::Relationships(_))
    }

    /// Classifies the column `index` of `rows`.
    ///
    /// Elements that are in no storage (`uni.create.vNode`) are values.
    fn of(rows: &[Vec<Value>], index: usize) -> Self {
        let mut found: Option<DriverColumn> = None;
        for row in rows {
            found = match (row.get(index), found) {
                (None | Some(Value::Null), found) => found,
                (Some(Value::Node(node)), None) if !node.vid.is_ephemeral() => {
                    Some(DriverColumn::Nodes(node.labels.clone()))
                }
                (Some(Value::Node(node)), Some(DriverColumn::Nodes(mut labels)))
                    if !node.vid.is_ephemeral() =>
                {
                    labels.retain(|label| node.labels.contains(label));
                    Some(DriverColumn::Nodes(labels))
                }
                (Some(Value::Edge(edge)), None) if !edge.eid.is_ephemeral() => {
                    Some(DriverColumn::Relationships(vec![edge.edge_type.clone()]))
                }
                (Some(Value::Edge(edge)), Some(DriverColumn::Relationships(mut types)))
                    if !edge.eid.is_ephemeral() =>
                {
                    if !types.contains(&edge.edge_type) {
                        types.push(edge.edge_type.clone());
                    }
                    Some(DriverColumn::Relationships(types))
                }
                _ => return DriverColumn::Value,
            };
        }
        found.unwrap_or(DriverColumn::Value)
    }
}

/// Whether column `index` holds, in every row, the property its name reads as
/// of another column: `n.id` beside `n`.
///
/// It is not bound then. The mutating query reads `n.id` from `n`, and a
/// variable `` `n.id` `` beside `n` is refused.
fn is_property_of_another(names: &[String], rows: &[Vec<Value>], index: usize) -> bool {
    names.iter().enumerate().any(|(owner, name)| {
        let Some(property) = names[index]
            .strip_prefix(name.as_str())
            .and_then(|rest| rest.strip_prefix('.'))
        else {
            return false;
        };
        rows.iter().all(|row| {
            let (Some(owner), Some(value)) = (row.get(owner), row.get(index)) else {
                return false;
            };
            let properties = match owner {
                Value::Node(node) => &node.properties,
                Value::Edge(edge) => &edge.properties,
                Value::Map(map) => map,
                Value::Null => return *value == Value::Null,
                _ => return false,
            };
            properties.get(property).unwrap_or(&Value::Null) == value
        })
    })
}

/// How a batch binds the driver's columns.
///
/// A parameter holds values, never elements of the graph, so a batch matches
/// the nodes and relationships of its rows again by id. What it then writes
/// to is what is stored, and an authorization policy judges the match by the
/// labels and types it names, like any other.
#[derive(Debug)]
struct BatchPlan {
    columns: Vec<DriverColumn>,
    statement: String,
}

impl BatchPlan {
    /// Plans the batches of `rows`, whose columns are `names`.
    ///
    /// `judged` says whether a policy judges the statement. Only then are the
    /// nodes matched by label: an id alone is looked up in an index, and a
    /// label's table has none for it, so each batch scans the label.
    fn new(names: &[String], rows: &[Vec<Value>], mutating_query: &str, judged: bool) -> Self {
        let columns: Vec<DriverColumn> = (0..names.len())
            .map(|index| match DriverColumn::of(rows, index) {
                _ if is_property_of_another(names, rows, index) => DriverColumn::Property,
                DriverColumn::Nodes(_) if !judged => DriverColumn::Nodes(Vec::new()),
                column => column,
            })
            .collect();
        let statement = if !columns.iter().any(DriverColumn::holds_elements) {
            let bound: Vec<&String> = names
                .iter()
                .zip(&columns)
                .filter(|(_, column)| **column == DriverColumn::Value)
                .map(|(name, _)| name)
                .collect();
            batch_statement(&bound, mutating_query)
        } else {
            matching_batch_statement(names, &columns, mutating_query)
        };
        Self { columns, statement }
    }

    /// Whether the statement reads [`BATCH_ROWS_PARAM`].
    fn matches_elements(&self) -> bool {
        self.columns.iter().any(DriverColumn::holds_elements)
    }

    /// The rows of `chunk` as [`matching_batch_statement`] reads them.
    fn rows(&self, chunk: &[Vec<Value>]) -> Value {
        // The bits of an id, as `id()` gives them.
        let id = |bits: u64| Value::Int(bits as i64);
        let row = |values: &Vec<Value>| {
            let mut fields = HashMap::new();
            for (index, value) in values.iter().enumerate() {
                let held = match (&self.columns[index], value) {
                    (DriverColumn::Nodes(_), Value::Node(node)) => id(node.vid.as_u64()),
                    (DriverColumn::Relationships(_), Value::Edge(edge)) => {
                        fields.insert(format!("s{index}"), id(edge.src.as_u64()));
                        id(edge.eid.as_u64())
                    }
                    _ => value.clone(),
                };
                fields.insert(format!("c{index}"), held);
            }
            Value::Map(fields)
        };
        Value::List(chunk.iter().map(row).collect())
    }
}

/// The statement one batch runs when no driver column holds elements:
/// `mutating_query` behind a prefix that unwinds `$_batch` and binds every
/// driver column by its name.
fn batch_statement(columns: &[&String], mutating_query: &str) -> String {
    let bindings: Vec<String> = columns
        .iter()
        .map(|c| {
            let q = quote_identifier(c);
            format!("{BATCH_PARAM}.{q} AS {q}")
        })
        .collect();
    format!(
        "UNWIND ${BATCH_PARAM} AS {BATCH_PARAM} WITH {} {mutating_query}",
        bindings.join(", ")
    )
}

/// As [`batch_statement`], with the elements of `$_batch_rows` matched by id.
///
/// The match is optional, so a row is run for every driver row; an element
/// that an earlier batch or another writer deleted is null.
fn matching_batch_statement(
    names: &[String],
    columns: &[DriverColumn],
    mutating_query: &str,
) -> String {
    let mut matches = String::new();
    let mut bindings = Vec::with_capacity(names.len());
    for (index, (name, column)) in names.iter().zip(columns).enumerate() {
        let alias = quote_identifier(name);
        let joined = |names: &[String], separator: &str| {
            let quoted: Vec<String> = names.iter().map(|n| quote_identifier(n)).collect();
            quoted.join(separator)
        };
        match column {
            DriverColumn::Property => continue,
            DriverColumn::Value => {
                bindings.push(format!("{BATCH_PARAM}.c{index} AS {alias}"));
                continue;
            }
            DriverColumn::Nodes(labels) => {
                let labels = match labels.as_slice() {
                    [] => String::new(),
                    labels => format!(":{}", joined(labels, ":")),
                };
                matches.push_str(&format!(
                    "OPTIONAL MATCH (_m{index}{labels}) WHERE id(_m{index}) = \
                     {BATCH_PARAM}.c{index} "
                ));
            }
            // From its source, matched first, so that only the relationships
            // of the batch's sources are read.
            DriverColumn::Relationships(types) => {
                let types = joined(types, "|");
                matches.push_str(&format!(
                    "OPTIONAL MATCH (_s{index}) WHERE id(_s{index}) = {BATCH_PARAM}.s{index} \
                     OPTIONAL MATCH (_s{index})-[_m{index}:{types}]->() \
                     WHERE id(_m{index}) = {BATCH_PARAM}.c{index} "
                ));
            }
        }
        bindings.push(format!("_m{index} AS {alias}"));
    }
    format!(
        "UNWIND ${BATCH_ROWS_PARAM} AS {BATCH_PARAM} {matches}WITH {} {mutating_query}",
        bindings.join(", ")
    )
}

/// `uni.periodic.iterate(query, mutating_query, options_json)`.
///
/// Runs the read-only driver `query` once (with `params`), reading its whole
/// result before any batch runs, so batches never change what the driver
/// sees. Then, for each run of `batchSize` driver rows, runs
/// `mutating_query` in its own transaction, committed before the next batch
/// starts. Each driver column is bound in the mutating query as a variable
/// of the same name, one row per driver row (the statement is prefixed with
/// `UNWIND $_batch AS _batch WITH _batch.col AS col, ...`), and the batch
/// itself is the parameter `$_batch`, a list of maps from column name to
/// value; `params` are passed too. A column of nodes or relationships is
/// matched again by id in the batch's transaction: it has the properties
/// stored by then, and is null when it is gone. Under an authorization
/// policy the match names the labels all nodes of the column have, so it is
/// judged by them (and finds no node that has lost one).
/// Elements inside a list or map stay values, which nothing can write to.
/// The batches run outside the calling statement's transaction: a caller's
/// rollback does not undo them.
///
/// Yields one row: `batches` (committed batches) and `total` (driver rows).
///
/// # Errors
///
/// An invalid option is refused before anything runs. A failing driver
/// query runs no batch. A failing batch is rolled back and stops the run;
/// the error names it and how many batches committed before it, and those
/// stay committed. No batch begins after the calling statement was cancelled
/// or ran out of time.
fn iterate_invoke(
    scheduler: Arc<dyn SchedulerControl>,
    caller: CallerContext,
    args: &[ColumnarValue],
) -> Result<SendableRecordBatchStream, FnError> {
    let query = extract_utf8(args, 0, "query")?;
    let mutating_query = extract_utf8(args, 1, "mutating_query")?;
    let options_json = extract_utf8(args, 2, "options_json")?;
    let options = parse_iterate_options(&options_json)
        .map_err(|e| FnError::new(0xB38, e.to_string()).with_cause(e))?;
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("batches", DataType::Int64, false),
        Field::new("total", DataType::Int64, false),
    ]));
    Ok(blocking_batch_stream(Arc::clone(&schema), move || {
        iterate(
            &*scheduler,
            &caller,
            &query,
            &mutating_query,
            &options,
            schema,
        )
    }))
}

/// The work of [`iterate_invoke`], on a thread that may wait.
fn iterate(
    scheduler: &dyn SchedulerControl,
    caller: &CallerContext,
    query: &str,
    mutating_query: &str,
    options: &IterateOptions,
    schema: SchemaRef,
) -> Result<RecordBatch, FnError> {
    let driver = scheduler
        .query_rows(caller, query, &options.params)
        .map_err(|e| {
            FnError::new(
                0xB39,
                format!(
                    "uni.periodic.iterate: driver query failed, no batch ran: {}",
                    e.message
                ),
            )
            .with_cause(e)
        })?;
    let total = driver.rows.len();
    let plan = BatchPlan::new(
        &driver.columns,
        &driver.rows,
        mutating_query,
        scheduler.has_authz_policy(),
    );
    let batch_count = total.div_ceil(options.batch_size);
    let mut committed = 0usize;
    for (index, chunk) in driver.rows.chunks(options.batch_size).enumerate() {
        let batch: Vec<Value> = chunk
            .iter()
            .map(|row| {
                Value::Map(
                    driver
                        .columns
                        .iter()
                        .cloned()
                        .zip(row.iter().cloned())
                        .collect(),
                )
            })
            .collect();
        let mut params = options.params.clone();
        params.insert(BATCH_PARAM.to_owned(), Value::List(batch));
        if plan.matches_elements() {
            params.insert(BATCH_ROWS_PARAM.to_owned(), plan.rows(chunk));
        }
        uni_common::statement_limits::check()
            .map_err(|e| FnError::new(0xB3A, e.to_string()).with_cause(e))
            .and_then(|()| scheduler.submit_cypher_with_params(caller, &plan.statement, &params))
            .map_err(|e| {
                // A typed error reaches the caller as its own variant, which
                // cannot say how far the run got; the log does.
                tracing::warn!(
                    batch = index + 1,
                    batches = batch_count,
                    committed,
                    error = %e,
                    "uni.periodic.iterate: a batch failed and was rolled back; earlier batches \
                     stay committed and later ones did not run"
                );
                FnError::new(
                    0xB3A,
                    format!(
                        "uni.periodic.iterate: batch {} of {batch_count} failed and was rolled \
                         back after {committed} batch(es) committed ({} of {total} driver rows); \
                         later batches did not run: {}",
                        index + 1,
                        (committed * options.batch_size).min(total),
                        e.message
                    ),
                )
                .with_cause(e)
            })?;
        committed += 1;
    }

    let as_i64 = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
    let cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(vec![as_i64(committed)])),
        Arc::new(Int64Array::from(vec![as_i64(total)])),
    ];
    RecordBatch::try_new(schema, cols)
        .map_err(|e| FnError::new(0xB36, format!("uni.periodic.iterate: build batch: {e}")))
}

fn commit_invoke(scheduler: &dyn SchedulerControl) -> Result<SendableRecordBatchStream, FnError> {
    // Drive the persistence backend's checkpoint flush. For backends
    // that write through every event (the system-label backend), this
    // is a cheap confirmation; buffered backends override the default
    // and synchronously fsync.
    scheduler.flush_checkpoint()?;
    single_bool("committed", true)
}

fn extract_utf8(args: &[ColumnarValue], idx: usize, field: &str) -> Result<String, FnError> {
    super::extract_utf8_arg(args, idx, "uni.periodic.*", field)
}

fn single_bool(name: &str, value: bool) -> Result<SendableRecordBatchStream, FnError> {
    Ok(batch_into_stream(bool_batch(bool_schema(name), value)?))
}

fn bool_schema(name: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        name,
        DataType::Boolean,
        false,
    )]))
}

fn bool_batch(schema: SchemaRef, value: bool) -> Result<RecordBatch, FnError> {
    let arr = Arc::new(BooleanArray::from(vec![value])) as Arc<dyn Array>;
    RecordBatch::try_new(schema, vec![arr])
        .map_err(|e| FnError::new(0xB35, format!("uni.periodic.*: failed to build batch: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::scalar::ScalarValue;
    use parking_lot::Mutex;
    use uni_plugin::scheduler::SchedulerJobRecord;

    /// A minimal `SchedulerControl` impl that records calls into a
    /// vector — used to verify the procedure dispatchers call through
    /// without invoking the host scheduler driver.
    #[derive(Debug, Default)]
    struct RecordingScheduler {
        added: Mutex<Vec<(QName, Schedule)>>,
        cancelled: Mutex<Vec<QName>>,
        list_records: Mutex<Vec<SchedulerJobRecord>>,
        submitted_cyphers: Mutex<Vec<String>>,
        callers: Mutex<Vec<Option<String>>>,
        flush_calls: std::sync::atomic::AtomicUsize,
    }

    impl SchedulerControl for RecordingScheduler {
        fn add_scheduled_job(&self, id: QName, schedule: Schedule) -> Result<(), FnError> {
            self.added.lock().push((id, schedule));
            Ok(())
        }

        fn cancel(&self, id: &QName) -> Result<bool, FnError> {
            self.cancelled.lock().push(id.clone());
            Ok(true)
        }

        fn list(&self) -> Vec<SchedulerJobRecord> {
            self.list_records.lock().clone()
        }

        fn submit_cypher(&self, caller: &CallerContext, cypher: &str) -> Result<(), FnError> {
            self.submitted_cyphers.lock().push(cypher.to_owned());
            self.callers
                .lock()
                .push(caller.principal.as_ref().map(|p| p.id.clone()));
            Ok(())
        }

        fn flush_checkpoint(&self) -> Result<(), FnError> {
            self.flush_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    fn utf8(s: &str) -> ColumnarValue {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(s.to_owned())))
    }

    /// Calls `p` and reads its rows, which is when it runs its statements.
    async fn call(
        p: &PeriodicProcPlugin,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<Vec<RecordBatch>, datafusion::error::DataFusionError> {
        use futures::TryStreamExt;
        p.invoke(ctx, args).expect("invoke").try_collect().await
    }

    fn plugin(proc: PeriodicProc, rec: Arc<RecordingScheduler>) -> PeriodicProcPlugin {
        PeriodicProcPlugin::new(proc, &(rec as Arc<dyn SchedulerControl>))
    }

    #[tokio::test]
    async fn schedule_periodic_dispatches_to_scheduler() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Schedule, rec.clone());
        let args = vec![utf8("myorg.ticker"), utf8("periodic"), utf8("30")];
        let _ = p
            .invoke(ProcedureContext::default(), &args)
            .expect("invoke");
        let added = rec.added.lock();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].0.to_string(), "myorg.ticker");
        assert!(matches!(added[0].1, Schedule::Periodic(d) if d == Duration::from_secs(30)));
    }

    #[tokio::test]
    async fn schedule_cron_dispatches_to_scheduler() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Schedule, rec.clone());
        // 6-field cron: sec min hour dom mon dow — every 5 minutes.
        let args = vec![utf8("myorg.cron_job"), utf8("cron"), utf8("0 */5 * * * *")];
        let _ = p
            .invoke(ProcedureContext::default(), &args)
            .expect("invoke");
        let added = rec.added.lock();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].0.to_string(), "myorg.cron_job");
        assert!(matches!(&added[0].1, Schedule::Cron(s) if s.as_str() == "0 */5 * * * *"));
    }

    #[tokio::test]
    async fn schedule_cron_rejects_bad_expression() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Schedule, rec.clone());
        let args = vec![utf8("myorg.bad_cron"), utf8("cron"), utf8("not a cron")];
        match p.invoke(ProcedureContext::default(), &args) {
            Ok(_) => panic!("malformed cron must error"),
            Err(e) => assert!(e.message.contains("bad cron expression")),
        }
        assert!(rec.added.lock().is_empty());
    }

    #[tokio::test]
    async fn cancel_dispatches_to_scheduler() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Cancel, rec.clone());
        let args = vec![utf8("myorg.ticker")];
        let _ = p
            .invoke(ProcedureContext::default(), &args)
            .expect("invoke");
        let cancelled = rec.cancelled.lock();
        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].to_string(), "myorg.ticker");
    }

    #[test]
    fn schedule_signature_declares_write_mode() {
        let s = PeriodicProc::Schedule.build_signature();
        assert_eq!(s.mode, ProcedureMode::Write);
        assert_eq!(s.args.len(), 3);
    }

    #[test]
    fn list_signature_is_read_mode_with_three_yields() {
        let s = PeriodicProc::List.build_signature();
        assert_eq!(s.mode, ProcedureMode::Read);
        let names: Vec<&str> = s.yields.iter().map(|f| f.name().as_str()).collect();
        let expected = ["qname", "status", "consecutive_failures", "last_error"];
        assert_eq!(names, expected);
    }

    #[tokio::test]
    async fn submit_dispatches_cypher_to_scheduler() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Submit, rec.clone());
        let args = vec![utf8("CREATE (:Job {at: datetime()})")];
        let rows = call(&p, ProcedureContext::default(), &args)
            .await
            .expect("submit");
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let cy = rec.submitted_cyphers.lock();
        assert_eq!(cy.len(), 1);
        assert!(cy[0].contains("CREATE (:Job"));
    }

    /// Both procedures hand every statement they run the caller's principal.
    #[tokio::test]
    async fn submit_and_iterate_run_as_the_caller() {
        let principal = uni_plugin::traits::connector::Principal {
            id: "alice".to_owned(),
            groups: vec![],
            capabilities: uni_plugin::CapabilitySet::default(),
        };
        let rec = Arc::new(RecordingScheduler::default());
        let p = PeriodicProcPlugin::new(
            PeriodicProc::Submit,
            &(rec.clone() as Arc<dyn SchedulerControl>),
        );
        call(
            &p,
            ProcedureContext::default().with_principal(&principal),
            &[utf8("CREATE (:Job)")],
        )
        .await
        .expect("submit");
        assert_eq!(*rec.callers.lock(), vec![Some("alice".to_owned())]);

        let it = Arc::new(IteratingScheduler {
            driver_rows: (1..=3).collect(),
            ..Default::default()
        });
        let p = PeriodicProcPlugin::new(
            PeriodicProc::Iterate,
            &(it.clone() as Arc<dyn SchedulerControl>),
        );
        call(
            &p,
            ProcedureContext::default().with_principal(&principal),
            &iterate_args(r#"{"batchSize": 2}"#),
        )
        .await
        .expect("iterate");
        assert_eq!(
            *it.callers.lock(),
            vec![Some("alice".to_owned()); 3],
            "the driver and both batches"
        );
    }

    /// `query_rows` answers with `driver_rows` (one `id` column); a
    /// submitted statement whose `$_batch` has `fail_batch_len` rows fails.
    #[derive(Debug, Default)]
    struct IteratingScheduler {
        driver_rows: Vec<i64>,
        fail_batch_len: Option<usize>,
        queried: Mutex<Vec<(String, HashMap<String, Value>)>>,
        batches: Mutex<Vec<(String, HashMap<String, Value>)>>,
        callers: Mutex<Vec<Option<String>>>,
    }

    impl SchedulerControl for IteratingScheduler {
        fn add_scheduled_job(&self, _: QName, _: Schedule) -> Result<(), FnError> {
            Ok(())
        }
        fn cancel(&self, _: &QName) -> Result<bool, FnError> {
            Ok(false)
        }
        fn list(&self) -> Vec<SchedulerJobRecord> {
            Vec::new()
        }
        fn query_rows(
            &self,
            caller: &CallerContext,
            cypher: &str,
            params: &HashMap<String, Value>,
        ) -> Result<uni_plugin::scheduler::QueryRows, FnError> {
            self.callers
                .lock()
                .push(caller.principal.as_ref().map(|p| p.id.clone()));
            self.queried
                .lock()
                .push((cypher.to_owned(), params.clone()));
            Ok(uni_plugin::scheduler::QueryRows {
                columns: vec!["id".to_owned()],
                rows: self
                    .driver_rows
                    .iter()
                    .map(|i| vec![Value::Int(*i)])
                    .collect(),
            })
        }
        fn submit_cypher_with_params(
            &self,
            caller: &CallerContext,
            cypher: &str,
            params: &HashMap<String, Value>,
        ) -> Result<(), FnError> {
            self.callers
                .lock()
                .push(caller.principal.as_ref().map(|p| p.id.clone()));
            let len = match params.get("_batch") {
                Some(Value::List(rows)) => rows.len(),
                _ => 0,
            };
            if self.fail_batch_len == Some(len) {
                return Err(FnError::new(1, "boom"));
            }
            self.batches
                .lock()
                .push((cypher.to_owned(), params.clone()));
            Ok(())
        }
    }

    fn iterate_args(options: &str) -> Vec<ColumnarValue> {
        vec![
            utf8("MATCH (n) RETURN n.id AS id"),
            utf8("CREATE (:Seen {id: id})"),
            utf8(options),
        ]
    }

    #[tokio::test]
    async fn iterate_runs_the_driver_then_one_statement_per_batch() {
        let rec = Arc::new(IteratingScheduler {
            driver_rows: (1..=5).collect(),
            ..Default::default()
        });
        let p = PeriodicProcPlugin::new(
            PeriodicProc::Iterate,
            &(rec.clone() as Arc<dyn SchedulerControl>),
        );
        call(
            &p,
            ProcedureContext::default(),
            &iterate_args(r#"{"batchSize": 2, "params": {"k": 7}}"#),
        )
        .await
        .expect("iterate");
        let queried = rec.queried.lock();
        assert_eq!(queried.len(), 1);
        assert_eq!(queried[0].0, "MATCH (n) RETURN n.id AS id");
        assert_eq!(queried[0].1.get("k"), Some(&Value::Int(7)));
        let batches = rec.batches.lock();
        let sizes: Vec<usize> = batches
            .iter()
            .map(|(_, p)| match p.get("_batch") {
                Some(Value::List(rows)) => rows.len(),
                other => panic!("no _batch: {other:?}"),
            })
            .collect();
        assert_eq!(sizes, vec![2, 2, 1]);
        assert_eq!(
            batches[0].0,
            "UNWIND $_batch AS _batch WITH _batch.`id` AS `id` CREATE (:Seen {id: id})"
        );
        assert!(
            batches
                .iter()
                .all(|(_, p)| p.get("k") == Some(&Value::Int(7)))
        );
    }

    #[tokio::test]
    async fn iterate_stops_at_a_failing_batch() {
        let rec = Arc::new(IteratingScheduler {
            driver_rows: (1..=5).collect(),
            fail_batch_len: Some(1),
            ..Default::default()
        });
        let p = PeriodicProcPlugin::new(
            PeriodicProc::Iterate,
            &(rec.clone() as Arc<dyn SchedulerControl>),
        );
        let message = call(
            &p,
            ProcedureContext::default(),
            &iterate_args(r#"{"batchSize": 2}"#),
        )
        .await
        .expect_err("a failing batch must fail the call")
        .to_string();
        assert!(message.contains("batch 3 of 3"), "{message}");
        assert!(message.contains("after 2 batch(es) committed"), "{message}");
        assert_eq!(rec.batches.lock().len(), 2);
    }

    #[test]
    fn iterate_options_are_read_strictly() {
        let ok = parse_iterate_options(r#"{"batchSize": 3, "parallel": false}"#).expect("ok");
        assert_eq!(ok.batch_size, 3);
        assert_eq!(
            parse_iterate_options("{}").expect("ok").batch_size,
            ITERATE_DEFAULT_BATCH_SIZE as usize
        );
        assert_eq!(
            parse_iterate_options("null").expect("ok").batch_size,
            ITERATE_DEFAULT_BATCH_SIZE as usize
        );
        for (bad, kind) in [
            (r#"{"batchsize": 3}"#, OptionErrorKind::Unknown),
            (r#"{"batchSize": 0}"#, OptionErrorKind::OutOfRange),
            (r#"{"batchSize": 1.5}"#, OptionErrorKind::WrongType),
            (r#"{"params": [1]}"#, OptionErrorKind::WrongType),
            (r#"{"params": {"_batch": 1}}"#, OptionErrorKind::Invalid),
            (
                r#"{"params": {"_batch_rows": 1}}"#,
                OptionErrorKind::Invalid,
            ),
            (r#"{"parallel": true}"#, OptionErrorKind::Invalid),
            (r#"{"parallel": "yes"}"#, OptionErrorKind::WrongType),
            ("[1]", OptionErrorKind::NotAMap),
            ("{", OptionErrorKind::NotAMap),
        ] {
            let err = parse_iterate_options(bad).expect_err(bad);
            assert_eq!(err.kind(), kind, "{bad}: {err}");
        }
    }

    #[test]
    fn batch_statement_quotes_column_names() {
        assert_eq!(
            batch_statement(&[&"n.id".to_owned(), &"a`b".to_owned()], "RETURN 1"),
            "UNWIND $_batch AS _batch WITH _batch.`n.id` AS `n.id`, _batch.`a``b` AS `a``b` RETURN 1"
        );
    }

    #[test]
    fn a_property_beside_its_owner_is_not_bound() {
        let names = ["n", "n.id", "n.x"].map(str::to_owned);
        let map = |id: i64| Value::Map(HashMap::from([("id".to_owned(), Value::Int(id))]));
        let statement =
            |rows: &[Vec<Value>]| BatchPlan::new(&names, rows, "RETURN 1", false).statement;
        let same = vec![map(1), Value::Int(1), Value::Null];
        assert_eq!(
            statement(&[same.clone(), vec![Value::Null, Value::Null, Value::Null]]),
            "UNWIND $_batch AS _batch WITH _batch.`n` AS `n` RETURN 1"
        );
        // Another value is no property of `n`, and stays for the planner to refuse.
        assert_eq!(
            statement(&[same, vec![map(2), Value::Int(3), Value::Null]]),
            "UNWIND $_batch AS _batch WITH _batch.`n` AS `n`, _batch.`n.id` AS `n.id` RETURN 1"
        );
    }

    #[test]
    fn a_batch_matches_the_elements_of_its_rows() {
        use uni_common::core::id::{Eid, Vid};
        let node = |vid: Vid, labels: &[&str]| {
            Value::Node(uni_common::Node {
                vid,
                labels: labels.iter().map(|l| (*l).to_owned()).collect(),
                properties: HashMap::new(),
            })
        };
        let edge = Value::Edge(uni_common::Edge {
            eid: Eid::new(9),
            edge_type: "a`b".to_owned(),
            src: Vid::new(1),
            dst: Vid::new(2),
            properties: HashMap::new(),
        });
        let names = ["n".to_owned(), "r".to_owned(), "x".to_owned()];
        let rows = vec![
            vec![node(Vid::new(1), &["A", "B"]), edge, Value::Int(5)],
            vec![node(Vid::new(2), &["B"]), Value::Null, Value::Null],
        ];
        let plan = BatchPlan::new(&names, &rows, "RETURN 1", true);
        assert_eq!(
            plan.statement,
            "UNWIND $_batch_rows AS _batch \
             OPTIONAL MATCH (_m0:`B`) WHERE id(_m0) = _batch.c0 \
             OPTIONAL MATCH (_s1) WHERE id(_s1) = _batch.s1 \
             OPTIONAL MATCH (_s1)-[_m1:`a``b`]->() WHERE id(_m1) = _batch.c1 \
             WITH _m0 AS `n`, _m1 AS `r`, _batch.c2 AS `x` RETURN 1"
        );
        let fields = |entries: &[(&str, i64)]| -> HashMap<String, Value> {
            entries
                .iter()
                .map(|(k, v)| ((*k).to_owned(), Value::Int(*v)))
                .collect()
        };
        let mut second = fields(&[("c0", 2)]);
        second.insert("c1".to_owned(), Value::Null);
        second.insert("c2".to_owned(), Value::Null);
        assert_eq!(
            plan.rows(&rows),
            Value::List(vec![
                Value::Map(fields(&[("c0", 1), ("c1", 9), ("s1", 1), ("c2", 5)])),
                Value::Map(second),
            ])
        );
        let unjudged = BatchPlan::new(&names, &rows, "RETURN 1", false);
        assert!(unjudged.statement.contains("OPTIONAL MATCH (_m0) WHERE"));

        // A column that is not elements throughout, or holds virtual ones, is
        // passed as it is.
        for odd in [Value::Int(3), node(Vid::ephemeral(1), &["B"])] {
            let rows = vec![vec![node(Vid::new(1), &["B"])], vec![odd]];
            let plan = BatchPlan::new(&names[..1], &rows, "RETURN 1", true);
            assert!(!plan.matches_elements());
        }
    }

    #[tokio::test]
    async fn commit_dispatches_flush_checkpoint() {
        let rec = Arc::new(RecordingScheduler::default());
        let p = plugin(PeriodicProc::Commit, rec.clone());
        let _ = p.invoke(ProcedureContext::default(), &[]).expect("invoke");
        // Commit must drive the persistence backend's checkpoint flush
        // exactly once and must not touch the dispatch surfaces.
        assert_eq!(rec.flush_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(rec.submitted_cyphers.lock().is_empty());
        assert!(rec.added.lock().is_empty());
    }

    #[test]
    fn submit_signature_takes_one_cypher_arg() {
        let s = PeriodicProc::Submit.build_signature();
        assert_eq!(s.args.len(), 1);
        assert_eq!(s.args[0].name.as_str(), "cypher");
        assert_eq!(s.mode, ProcedureMode::Write);
    }

    #[test]
    fn iterate_signature_takes_three_args() {
        let s = PeriodicProc::Iterate.build_signature();
        assert_eq!(s.args.len(), 3);
        assert_eq!(s.yields.len(), 2);
        assert_eq!(s.mode, ProcedureMode::Write);
    }

    #[test]
    fn commit_signature_is_read_mode_no_args() {
        let s = PeriodicProc::Commit.build_signature();
        assert_eq!(s.args.len(), 0);
        assert_eq!(s.mode, ProcedureMode::Read);
    }
}
