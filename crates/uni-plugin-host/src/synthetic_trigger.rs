// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Synthetic trigger plugin for declared-trigger action execution (WS-A).
//!
//! `uni.plugin.declareTrigger('qname', '<event_filter>', '<body>')`
//! records a declaration; on `CustomPlugin::reactivate_into_registry`
//! (restart) and at declare time the host's [`CypherTriggerSynthesizer`]
//! is called for each `trigger`-kind record, returning a
//! [`SyntheticTriggerPlugin`] that registers into `PluginRegistry::triggers()`
//! (NOT as a callable procedure). The commit-path [`crate::triggers::TriggerRouter`]
//! then fires it on matching mutations.
//!
//! # v1 scope (load-bearing safety)
//!
//! Only [`TriggerPhase::AfterCommit`] + [`FireMode::Async`] are
//! supported. A before-commit synchronous WRITE action is unsafe
//! (orphaned side effects if the outer tx aborts, writer-lock deadlock,
//! isolation paradox), so the event-filter parser rejects a `[SYNC]`
//! mode marker at declare time. The action body runs via the
//! write-enabled `QueryProcedureHost::execute_inner_query` reached by
//! downcasting the [`TriggerContext`]'s host handle.
//!
//! # Re-entrancy (WS-A R1)
//!
//! `fire` refuses to run once the host's
//! [`QueryProcedureHost::trigger_depth`] reaches
//! [`QueryProcedureHost::MAX_TRIGGER_DEPTH`], so a self-referential
//! trigger (an action that writes a row re-firing the same trigger)
//! terminates instead of driving an unbounded async write storm.

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{Array, Int64Array, StringArray, UInt8Array};
use smol_str::SmolStr;
use tracing::warn;
use uni_plugin::FnError;
use uni_plugin::traits::trigger::{
    FireMode, MutationBatch, TriggerContext, TriggerEventMask, TriggerOutcome, TriggerPhase,
    TriggerPlugin, TriggerSubscription,
};
use uni_plugin_custom::{DeclaredPlugin, TriggerBodySynthesizer};
use uni_query::query::executor::procedure_host::QueryProcedureHost;

/// A trigger whose `fire()` runs a stored Cypher action body through the
/// host's write-enabled `execute_inner_query`.
///
/// Lives in `uni-plugin-host` (not `uni-plugin-custom`) because the
/// implementation downcasts the trigger context's host to
/// `uni_query::QueryProcedureHost` — `uni-plugin-custom` does not depend
/// on `uni-query`.
pub struct SyntheticTriggerPlugin {
    qname: String,
    body: String,
    subscription: TriggerSubscription,
}

impl std::fmt::Debug for SyntheticTriggerPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyntheticTriggerPlugin")
            .field("qname", &self.qname)
            .field("body", &self.body)
            .finish_non_exhaustive()
    }
}

/// Outcome of parsing a declared trigger's `event_filter` string.
#[derive(Debug)]
struct ParsedFilter {
    events: TriggerEventMask,
    labels: Option<Vec<SmolStr>>,
    edge_types: Option<Vec<SmolStr>>,
    predicate_source: Option<String>,
}

impl SyntheticTriggerPlugin {
    /// Construct from a declared-trigger record.
    ///
    /// Reads the `event_filter` out of `decl.signature_json` (persisted
    /// by the `declareTrigger` meta-procedure), parses it into a
    /// [`TriggerSubscription`] pinned to `AfterCommit` + `Async`, and
    /// uses `decl.body` as the Cypher action.
    ///
    /// # Errors
    ///
    /// Returns an error string when the signature JSON is malformed or has
    /// no `event_filter`, or the filter does not parse
    /// (`parse_event_filter`).
    pub fn from_declaration(decl: &DeclaredPlugin) -> Result<Self, String> {
        let sig_meta: serde_json::Value = serde_json::from_str(&decl.signature_json)
            .map_err(|e| format!("signature_json parse: {e}"))?;
        let event_filter = sig_meta
            .get("event_filter")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                format!(
                    "declared trigger `{}` has no event_filter in its signature",
                    decl.qname
                )
            })?;
        let parsed = parse_event_filter(event_filter, &decl.qname)?;
        let subscription = TriggerSubscription {
            // v1 pins phase + fire mode — before-commit synchronous
            // WRITE actions are unsafe (see module docs).
            phase: TriggerPhase::AfterCommit,
            events: parsed.events,
            labels: parsed.labels,
            edge_types: parsed.edge_types,
            properties: None,
            predicate_source: parsed.predicate_source,
            fire_mode: FireMode::Async,
            // The first docs line is the router's stable trigger name
            // (`subscription_name`), so lead with the qname.
            docs: format!(
                "{}\nDeclared trigger action (event_filter: `{event_filter}`).",
                decl.qname
            ),
        };
        Ok(Self {
            qname: decl.qname.clone(),
            body: decl.body.clone(),
            subscription,
        })
    }
}

impl TriggerPlugin for SyntheticTriggerPlugin {
    fn subscription(&self) -> &TriggerSubscription {
        &self.subscription
    }

    fn fire(
        &self,
        ctx: TriggerContext<'_>,
        events: &MutationBatch,
    ) -> Result<TriggerOutcome, FnError> {
        let host = ctx
            .host()
            .ok_or_else(|| {
                FnError::new(
                    0xD10,
                    format!("declared trigger `{}`: missing host context", self.qname),
                )
            })?
            .as_any()
            .downcast_ref::<QueryProcedureHost>()
            .ok_or_else(|| {
                FnError::new(
                    0xD11,
                    format!(
                        "declared trigger `{}`: host is not a QueryProcedureHost",
                        self.qname
                    ),
                )
            })?;

        // WS-A R1 — re-entrancy depth guard. Refuse to run the action
        // once the chain has recursed past the cap, so a self-referential
        // trigger (action writes a row that re-fires this trigger)
        // terminates instead of an unbounded async write storm. Log +
        // drop (Continue) rather than error — an error here is only
        // logged by the async dispatcher anyway.
        if host.trigger_depth() >= QueryProcedureHost::MAX_TRIGGER_DEPTH {
            warn!(
                trigger = %self.qname,
                depth = host.trigger_depth(),
                cap = QueryProcedureHost::MAX_TRIGGER_DEPTH,
                "declared trigger re-entrancy cap hit; dropping fire"
            );
            return Ok(TriggerOutcome::Continue);
        }

        // Run the action body once per event row, binding the row's
        // event columns as `$`-params so the body can reference
        // `$vid` / `$label` / `$event_kind` (unused params are ignored).
        let batch = &events.events;
        let row_count = batch.num_rows();
        let vid_col = batch
            .column_by_name("vid_or_eid")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
        let label_col = batch
            .column_by_name("label")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>());
        let kind_col = batch
            .column_by_name("event_kind")
            .and_then(|c| c.as_any().downcast_ref::<UInt8Array>());

        // No rows: nothing to do (the router only calls `fire` with a
        // non-empty filtered batch, but stay defensive).
        for row in 0..row_count {
            let mut params = uni_common::Params::new();
            if let Some(c) = vid_col
                && !c.is_null(row)
            {
                params.insert("vid".to_owned(), uni_common::Value::Int(c.value(row)));
            }
            if let Some(c) = label_col
                && !c.is_null(row)
            {
                params.insert(
                    "label".to_owned(),
                    uni_common::Value::String(c.value(row).to_owned()),
                );
            }
            if let Some(c) = kind_col
                && !c.is_null(row)
            {
                params.insert(
                    "event_kind".to_owned(),
                    uni_common::Value::Int(i64::from(c.value(row))),
                );
            }

            let body = self.body.clone();
            let host_clone = host.clone();
            let qname = self.qname.clone();

            // Bridge the sync `fire()` to async `execute_inner_query`
            // via `block_in_place` + `Handle::current().block_on(...)`,
            // mirroring `SyntheticProcedurePlugin::invoke`. Requires a
            // multi-thread tokio runtime (Uni's default). The action
            // runs in Write mode so `CREATE` / `SET` / `MERGE` land and
            // commit through the outer writer.
            tokio::task::block_in_place(|| {
                // It runs for no one, whoever committed.
                tokio::runtime::Handle::current().block_on(uni_query::scoped_with_principal(
                    Arc::new(uni_plugin::traits::connector::Principal::unattended()),
                    async move {
                        host_clone
                            .execute_inner_query(
                                &body,
                                &params,
                                uni_plugin::traits::procedure::ProcedureMode::Write,
                            )
                            .await
                    },
                ))
            })
            .map_err(|e| {
                uni_query::typed_error::fn_error_with(
                    0xD12,
                    format!("declared trigger `{qname}` action: {e}"),
                    e,
                )
            })?;
        }

        Ok(TriggerOutcome::Continue)
    }
}

/// Parse a declared trigger's `event_filter` string into a
/// [`ParsedFilter`].
///
/// # Grammar (v1)
///
/// ```text
/// filter := verbs? on_clause? when_clause? mode_clause?
/// verbs  := VERB ('|' VERB)*                  (VERB = CREATE|UPDATE|DELETE)
/// on_clause   := 'ON' (':' Label | '-[:' Type ']-' | Label)
/// when_clause := 'WHEN' <predicate…>          (raw Cypher boolean expr)
/// mode_clause := '[' 'ASYNC' ']'
/// ```
///
/// Keywords are case-insensitive; the label / edge type / predicate keep
/// their original casing. `INSERT` is a synonym of `CREATE`, `SET` of
/// `UPDATE` and `REMOVE` of `DELETE`. With no verbs every verb matches, so
/// the empty filter matches every node and edge create, update and delete.
/// An `ON :Label` restricts to node events; an `ON -[:Type]-` restricts to
/// edge events; no `ON` means both node and edge events.
///
/// # Errors
///
/// Returns an error naming the offending part for: a word in the verb list
/// that is not a verb (or an empty one, `CREATE|`); an `ON` with no target, or
/// a target naming no label or edge type; a `WHEN` with no predicate; the
/// `[SYNC]` marker (v1 runs declared actions asynchronously after commit) or
/// any other bracketed marker outside the predicate.
fn parse_event_filter(raw: &str, qname: &str) -> Result<ParsedFilter, String> {
    let trimmed = raw.trim();
    let refuse = |why: String| {
        format!(
            "event filter `{raw}` of trigger `{qname}`: {why}. The filter is \
             `[VERB('|'VERB)*] [ON :Label | ON -[:Type]-] [WHEN <predicate>] [[ASYNC]]`, \
             VERB one of CREATE, UPDATE, DELETE"
        )
    };

    let mut rest = trimmed.to_owned();

    // 1. Strip a trailing `[ASYNC]` mode marker; refuse `[SYNC]` and any
    //    other bracketed marker that is not part of a WHEN predicate.
    if let Some(open) = rest.rfind('[') {
        let tail = rest[open..].trim();
        let inside_predicate = find_keyword(&rest, "WHEN").is_some_and(|w| w < open);
        if tail.ends_with(']') {
            let mode = tail
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim()
                .to_ascii_uppercase();
            match mode.as_str() {
                "SYNC" => {
                    return Err(
                        "synchronous declared-trigger actions are not yet supported \
                         (drop the `[SYNC]` marker; declared triggers fire \
                         asynchronously after commit)"
                            .to_owned(),
                    );
                }
                "ASYNC" => {
                    rest.truncate(open);
                }
                // A list or index inside the WHEN predicate, or the
                // `[:Type]` of an `ON [:Type]` target.
                _ if inside_predicate || mode.starts_with(':') => {}
                _ => {
                    return Err(refuse(format!(
                        "`{tail}` is not a mode marker (the only one is `[ASYNC]`)"
                    )));
                }
            }
        }
    }
    let rest = rest.trim().to_owned();

    // 2. Split off an optional `WHEN <predicate>` clause.
    let (events_and_on, predicate_source) = match find_keyword(&rest, "WHEN") {
        Some(idx) => {
            let before = rest[..idx].trim().to_owned();
            let after = rest[idx + "WHEN".len()..].trim().to_owned();
            if after.is_empty() {
                return Err(refuse(
                    "`WHEN` has no predicate; write one after it, or drop `WHEN`".to_owned(),
                ));
            }
            (before, Some(after))
        }
        None => (rest, None),
    };

    // 3. Split off an optional `ON <target>` clause.
    let (verbs_part, on_target) = match find_keyword(&events_and_on, "ON") {
        Some(idx) => {
            let before = events_and_on[..idx].trim().to_owned();
            let after = events_and_on[idx + "ON".len()..].trim().to_owned();
            (before, Some(after))
        }
        None => (events_and_on, None),
    };

    // 4. Resolve node vs edge scope from the ON target.
    let named = |name: &str, what: &str| -> Result<SmolStr, String> {
        if name.is_empty() || name.chars().any(char::is_whitespace) {
            Err(refuse(format!(
                "`ON {}` names no {what}",
                on_target.as_deref().unwrap_or_default()
            )))
        } else if name.contains(['(', ')', '{', '}', '[', ']', '<', '>', ',']) {
            Err(refuse(format!(
                "`ON {}` is not one {what}. A declared trigger takes no property list; \
                 to fire when `x` changes, compare it in `WHEN old.x <> n.x`",
                on_target.as_deref().unwrap_or_default()
            )))
        } else {
            Ok(SmolStr::new(name))
        }
    };
    let (labels, edge_types, node_scoped, edge_scoped) = match on_target.as_deref() {
        None => (None, None, true, true),
        Some("") => {
            return Err(refuse(
                "`ON` has no target; write `ON :Label` or `ON -[:Type]-`, or drop `ON`".to_owned(),
            ));
        }
        Some(t) if t.starts_with(':') => {
            let label = named(t.trim_start_matches(':').trim(), "label")?;
            (Some(vec![label]), None, true, false)
        }
        Some(t) if t.contains("-[:") || t.starts_with("[:") || t.starts_with("-[") => {
            // The type between `-[:` and `]`; what is left of any other text
            // is not a name, and refused as one.
            let inner = t
                .strip_suffix("->")
                .or_else(|| t.strip_suffix('-'))
                .unwrap_or(t)
                .trim_end();
            let etype = inner
                .strip_suffix(']')
                .unwrap_or(inner)
                .trim_start_matches('-')
                .trim_start_matches('[')
                .trim_start_matches(':')
                .trim();
            let etype = named(etype, "edge type")?;
            (None, Some(vec![etype]), false, true)
        }
        // Bare identifier after ON — a node label.
        Some(t) => (Some(vec![named(t, "label")?]), None, true, false),
    };

    // 5. Fold the verbs into an event mask; no verbs means every verb.
    let verbs: Vec<&str> = if verbs_part.is_empty() {
        vec!["CREATE", "UPDATE", "DELETE"]
    } else {
        verbs_part.split('|').map(str::trim).collect()
    };
    let mut mask = TriggerEventMask::default();
    for verb in verbs {
        let (node_bit, edge_bit) = match verb.to_ascii_uppercase().as_str() {
            "CREATE" | "INSERT" => (TriggerEventMask::NODE_CREATE, TriggerEventMask::EDGE_CREATE),
            "UPDATE" | "SET" => (TriggerEventMask::NODE_UPDATE, TriggerEventMask::EDGE_UPDATE),
            "DELETE" | "REMOVE" => (TriggerEventMask::NODE_DELETE, TriggerEventMask::EDGE_DELETE),
            "" => {
                return Err(refuse(
                    "the verb list has an empty entry (a stray `|`)".to_owned(),
                ));
            }
            _ => {
                return Err(refuse(format!(
                    "`{verb}` is not a verb; use CREATE, UPDATE or DELETE (or omit the \
                     verbs to match all three)"
                )));
            }
        };
        if node_scoped {
            mask = mask.union(node_bit);
        }
        if edge_scoped {
            mask = mask.union(edge_bit);
        }
    }

    Ok(ParsedFilter {
        events: mask,
        labels,
        edge_types,
        predicate_source,
    })
}

/// The mask of every node and edge CREATE / UPDATE / DELETE (the empty
/// filter's meaning).
#[cfg(test)]
fn fallback_all_events() -> ParsedFilter {
    let events = TriggerEventMask::NODE_CREATE
        .union(TriggerEventMask::NODE_UPDATE)
        .union(TriggerEventMask::NODE_DELETE)
        .union(TriggerEventMask::EDGE_CREATE)
        .union(TriggerEventMask::EDGE_UPDATE)
        .union(TriggerEventMask::EDGE_DELETE);
    ParsedFilter {
        events,
        labels: None,
        edge_types: None,
        predicate_source: None,
    }
}

/// Find the byte index of a whole-word, case-insensitive keyword in
/// `haystack`, bounded by whitespace (or string ends). Returns the index
/// of the first match, or `None`.
fn find_keyword(haystack: &str, keyword: &str) -> Option<usize> {
    let upper = haystack.to_ascii_uppercase();
    let kw = keyword.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = upper[search_from..].find(&kw) {
        let idx = search_from + rel;
        let before_ok = idx == 0 || bytes[idx - 1].is_ascii_whitespace();
        let after = idx + kw.len();
        let after_ok = after >= bytes.len() || bytes[after].is_ascii_whitespace();
        if before_ok && after_ok {
            return Some(idx);
        }
        search_from = idx + kw.len();
        if search_from >= bytes.len() {
            break;
        }
    }
    None
}

/// Host-side [`TriggerBodySynthesizer`] implementation.
///
/// Constructs a [`SyntheticTriggerPlugin`] from each declared trigger
/// record. Installed on the host's [`uni_plugin_custom::CustomPlugin`]
/// via [`uni_plugin_custom::CustomPlugin::with_trigger_synthesizer`]
/// during `Uni::build`.
///
/// A `WHEN` predicate is checked against the plugin registry the declaration
/// procedure passes and against the `db.functions()` registry handed to
/// [`Self::with_custom_functions`], the same functions the commit path
/// compiles it against.
#[derive(Debug, Default)]
pub struct CypherTriggerSynthesizer {
    custom_functions: Option<Arc<std::sync::RwLock<uni_query::CustomFunctionRegistry>>>,
}

impl CypherTriggerSynthesizer {
    /// Construct, with no custom functions: a `WHEN` predicate calling one
    /// is refused as calling an unknown function.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Check `WHEN` predicates against the database's `db.functions()`
    /// registry too.
    #[must_use]
    pub fn with_custom_functions(
        mut self,
        custom: Arc<std::sync::RwLock<uni_query::CustomFunctionRegistry>>,
    ) -> Self {
        self.custom_functions = Some(custom);
        self
    }
}

impl TriggerBodySynthesizer for CypherTriggerSynthesizer {
    fn synthesize(&self, decl: &DeclaredPlugin) -> Result<Arc<dyn TriggerPlugin>, String> {
        let plugin = SyntheticTriggerPlugin::from_declaration(decl)?;
        Ok(Arc::new(plugin))
    }

    /// Compiles the declaration's `WHEN` predicate against `registry` and the
    /// custom functions as the commit path will
    /// ([`crate::triggers::check_predicate`]).
    fn check(
        &self,
        decl: &DeclaredPlugin,
        registry: &uni_plugin::PluginRegistry,
    ) -> Result<(), String> {
        let plugin = SyntheticTriggerPlugin::from_declaration(decl)?;
        match plugin.subscription.predicate_source.as_deref() {
            Some(source) => {
                let empty = uni_query::CustomFunctionRegistry::new();
                let guard =
                    match &self.custom_functions {
                        Some(lock) => Some(lock.read().map_err(|_| {
                            "the custom function registry lock is poisoned".to_owned()
                        })?),
                        None => None,
                    };
                let custom = guard.as_deref().unwrap_or(&empty);
                crate::triggers::check_predicate(source, registry, custom)
                    .map_err(|e| format!("WHEN predicate `{source}` does not compile: {e}"))
            }
            None => Ok(()),
        }
    }

    fn admit(
        &self,
        decl: &DeclaredPlugin,
        ctx: &uni_plugin::traits::procedure::ProcedureContext<'_>,
        registry: &std::sync::Arc<uni_plugin::PluginRegistry>,
    ) -> Result<(), FnError> {
        use crate::synthetic_procedure::{admit_body, judge_of, refused};
        use uni_query::authz::{AuthzFields, AuthzVerb};

        let judge = judge_of(ctx, registry);
        let subscription = SyntheticTriggerPlugin::from_declaration(decl)
            .map_err(|message| {
                uni_query::typed_error::fn_error_with(
                    0xD13,
                    message.clone(),
                    uni_common::UniError::InvalidArgument {
                        arg: "event_filter".to_owned(),
                        message,
                    },
                )
            })?
            .subscription;
        // The action runs once per matching row with its id, so the filter
        // is a read of what it subscribes to.
        let mut fields = AuthzFields::default();
        fields.add_operation("read");
        match (&subscription.labels, &subscription.edge_types) {
            (None, None) => {
                fields.add_any_label();
                fields.add_any_rel_type();
            }
            (labels, edge_types) => {
                labels.iter().flatten().for_each(|l| fields.add_label(l));
                edge_types
                    .iter()
                    .flatten()
                    .for_each(|t| fields.add_rel_type(t));
            }
        }
        judge
            .request(
                AuthzVerb::Read,
                &format!("<trigger {}>", decl.qname),
                &fields,
            )
            .map_err(|e| refused(decl, e))?;
        // The action runs in `Write` mode (see `fire`).
        admit_body(
            decl,
            uni_plugin::traits::procedure::ProcedureMode::Write,
            &judge,
            uni_query::authz::Judge::unattended_statement,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decl_with_filter(event_filter: &str, body: &str) -> DeclaredPlugin {
        DeclaredPlugin {
            qname: "mycorp.audit".to_owned(),
            kind: "trigger".to_owned(),
            body: body.to_owned(),
            signature_json: serde_json::json!({
                "event_filter": event_filter,
                "body": body,
            })
            .to_string(),
            dependencies: vec![],
            declared_by: "alice".to_owned(),
            active: true,
        }
    }

    fn node_mask() -> u32 {
        TriggerEventMask::NODE_CREATE
            .union(TriggerEventMask::NODE_UPDATE)
            .union(TriggerEventMask::NODE_DELETE)
            .0
    }

    #[test]
    fn parses_create_on_label() {
        let p = parse_event_filter("CREATE ON :Person", "q").expect("parse");
        assert_eq!(p.events.0, TriggerEventMask::NODE_CREATE.0);
        assert_eq!(
            p.labels.as_deref().map(|v| v.to_vec()),
            Some(vec![SmolStr::new("Person")])
        );
        assert!(p.edge_types.is_none());
        assert!(p.predicate_source.is_none());
    }

    #[test]
    fn parses_multi_verb() {
        let p = parse_event_filter("CREATE|UPDATE ON :Person", "q").expect("parse");
        let expect = TriggerEventMask::NODE_CREATE
            .union(TriggerEventMask::NODE_UPDATE)
            .0;
        assert_eq!(p.events.0, expect);
    }

    #[test]
    fn parses_edge_pattern() {
        let p = parse_event_filter("CREATE ON -[:KNOWS]-", "q").expect("parse");
        assert_eq!(p.events.0, TriggerEventMask::EDGE_CREATE.0);
        assert_eq!(
            p.edge_types.as_deref().map(|v| v.to_vec()),
            Some(vec![SmolStr::new("KNOWS")])
        );
        assert!(p.labels.is_none());
    }

    #[test]
    fn parses_when_predicate() {
        let p = parse_event_filter("CREATE ON :Person WHEN n.age > 18", "q").expect("parse");
        assert_eq!(p.predicate_source.as_deref(), Some("n.age > 18"));
        assert_eq!(
            p.labels.as_deref().map(|v| v.to_vec()),
            Some(vec![SmolStr::new("Person")])
        );
    }

    #[test]
    fn no_on_clause_matches_node_and_edge() {
        let p = parse_event_filter("CREATE", "q").expect("parse");
        assert!(p.events.contains(TriggerEventMask::NODE_CREATE));
        assert!(p.events.contains(TriggerEventMask::EDGE_CREATE));
    }

    #[test]
    fn async_marker_accepted_and_stripped() {
        let p = parse_event_filter("CREATE ON :Person [ASYNC]", "q").expect("parse");
        assert_eq!(p.events.0, TriggerEventMask::NODE_CREATE.0);
    }

    #[test]
    fn sync_marker_rejected() {
        let err = parse_event_filter("CREATE ON :Person [SYNC]", "q").expect_err("must reject");
        assert!(err.contains("synchronous"), "got: {err}");
    }

    #[test]
    fn empty_filter_matches_every_event() {
        let p = parse_event_filter("", "q").expect("parse");
        assert_eq!(p.events.0, fallback_all_events().events.0);
        assert!(p.labels.is_none());
    }

    #[test]
    fn omitted_verbs_match_every_verb_in_scope() {
        let p = parse_event_filter("ON :Person WHEN n.age > 1", "q").expect("parse");
        assert_eq!(p.events.0, node_mask());
        assert_eq!(
            p.labels.as_deref().map(|v| v.to_vec()),
            Some(vec![SmolStr::new("Person")])
        );
        assert_eq!(p.predicate_source.as_deref(), Some("n.age > 1"));
    }

    #[test]
    fn unrecognized_verb_is_refused() {
        // A misspelt verb used to fall back to every event in scope.
        for (filter, needle) in [
            ("FROBNICATE ON :Person", "`FROBNICATE` is not a verb"),
            ("CREATE|FROB", "`FROB` is not a verb"),
            ("CREATE|", "empty entry"),
        ] {
            let err = parse_event_filter(filter, "q").expect_err(filter);
            assert!(
                err.contains(needle) && err.contains("`q`"),
                "{filter}: {err}"
            );
        }
    }

    #[test]
    fn empty_clauses_are_refused() {
        for (filter, needle) in [
            ("CREATE ON :Person WHEN", "`WHEN` has no predicate"),
            ("CREATE ON", "`ON` has no target"),
            ("CREATE ON :", "names no label"),
            ("CREATE ON -[:]-", "names no edge type"),
            ("CREATE ON :Per son", "names no label"),
            ("CREATE ON :Person [LATER]", "not a mode marker"),
        ] {
            let err = parse_event_filter(filter, "q").expect_err(filter);
            assert!(err.contains(needle), "{filter}: {err}");
        }
    }

    #[test]
    fn brackets_inside_a_predicate_or_a_type_target_are_kept() {
        let p = parse_event_filter("CREATE ON :Person WHEN n.tags[0] = 'a'", "q").expect("parse");
        assert_eq!(p.predicate_source.as_deref(), Some("n.tags[0] = 'a'"));
        let p = parse_event_filter("CREATE ON [:KNOWS]", "q").expect("parse");
        assert_eq!(
            p.edge_types.as_deref().map(|v| v.to_vec()),
            Some(vec![SmolStr::new("KNOWS")])
        );
    }

    #[test]
    fn from_declaration_pins_phase_and_mode() {
        let decl = decl_with_filter("CREATE ON :Person", "CREATE (:AuditLog)");
        let plugin = SyntheticTriggerPlugin::from_declaration(&decl).expect("synthesize");
        assert_eq!(plugin.subscription().phase, TriggerPhase::AfterCommit);
        assert_eq!(plugin.subscription().fire_mode, FireMode::Async);
        assert_eq!(plugin.body, "CREATE (:AuditLog)");
    }

    #[test]
    fn from_declaration_rejects_sync() {
        let decl = decl_with_filter("CREATE ON :Person [SYNC]", "CREATE (:AuditLog)");
        assert!(SyntheticTriggerPlugin::from_declaration(&decl).is_err());
    }

    #[test]
    fn synthesizer_round_trips() {
        let synth = CypherTriggerSynthesizer::new();
        let decl = decl_with_filter("CREATE ON :Person", "CREATE (:AuditLog)");
        let plugin = synth.synthesize(&decl).expect("synthesize");
        assert_eq!(plugin.subscription().phase, TriggerPhase::AfterCommit);
    }
}
