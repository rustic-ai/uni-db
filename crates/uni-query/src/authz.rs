// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a statement does, and whether a principal may do it.
//!
//! [`statement_access`] derives the [`AuthzVerb`]s of a statement from its
//! AST. It is the one classification every decision reads: the requests made
//! to the [`AuthzPolicy`] chain ([`Judge`]), the read-only check
//! ([`crate::validate_read_only_with`]), the administrative routing
//! ([`crate::is_admin_statement`]) and the bound on a declared procedure's
//! body. Its matches over `Clause` and `SchemaCommand` have no wildcard arm,
//! so a new statement kind does not compile until its verb is decided here.
//!
//! | Verb | Statements |
//! |---|---|
//! | `read` | `MATCH`, `SHOW …`, a `Read` procedure |
//! | `write` | `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `FOREACH`, `COPY … FROM`, `CHECKPOINT`, a `Write` procedure |
//! | `schema` | every `CREATE` / `ALTER` / `DROP` of a label, edge type, index or constraint, a `Schema` procedure |
//! | `dbms` | `VACUUM`, `BACKUP`, `COPY`, a `Dbms` procedure |
//!
//! A statement that does several of these needs every verb. Two rules shorten
//! the set: a write covers what the same statement reads (`MATCH … SET` needs
//! only `write`, whose request names what is matched too), and a statement
//! that does none of these (`RETURN 1`) is a `read`.
//!
//! `COPY` and `BACKUP` read or write files with the process's own rights, so
//! they need `dbms` beside `read` (`COPY … TO`, `BACKUP`) or `write`
//! (`COPY … FROM`). `EXPLAIN` needs what the statement it plans needs.
//!
//! Beside the verb a request names the labels and edge types the statement
//! touches ([`AuthzFields`]), wherever it names them: in a pattern, as the
//! argument of a procedure ([`ArgNames`]), as the index or constraint it
//! drops. A pattern with no label touches every label, and the request says so
//! ([`ANY`]). A label known only at run time is judged when the call that
//! uses it runs ([`Judge::call`]).
//!
//! [`AuthzPolicy`]: uni_plugin::traits::connector::AuthzPolicy

// Rust guideline compliant

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use uni_common::core::names::{self, NameKind};
use uni_common::core::schema::{self, Schema};
use uni_common::{UniError, Value};
use uni_cypher::ast::{
    BinaryOp, CallKind, Clause, ConstraintTarget, Expr, NodePattern, PathPattern, Pattern,
    PatternElement, Query, RelationshipPattern, RemoveItem, ReturnItem, SchemaCommand, SetItem,
};
use uni_cypher::visit::{
    Visitor, walk_clause, walk_expr, walk_node_pattern, walk_query, walk_relationship_pattern,
    walk_remove_item, walk_return_items, walk_schema_command, walk_set_item, walk_sort_items,
};
use uni_plugin::PluginRegistry;
use uni_plugin::traits::algorithm::GraphProjectionSpec;
use uni_plugin::traits::connector::{Action, Decision, Principal, Resource};
use uni_plugin::traits::procedure::{ArgNames, GraphReads, ProcedureMode};

use crate::query::deep_stack;
use crate::query::df_udfs_plugin::{
    PluginContext, resolve_plugin, user_algorithm_in, user_procedure_in,
};
use crate::query::executor::procedure::{builtin_procedure_args, builtin_procedure_mode};
use crate::query::scope::{self, VariableInfo, VariableType};

/// An action an `AuthzPolicy` is asked to allow, weakest first.
///
/// # Examples
///
/// ```
/// use uni_query::authz::AuthzVerb;
///
/// assert_eq!(AuthzVerb::Schema.as_str(), "schema");
/// assert!(AuthzVerb::Write < AuthzVerb::Dbms);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AuthzVerb {
    /// Reads graph data or metadata.
    Read,
    /// Writes graph data.
    Write,
    /// Changes the schema: labels, edge types, indexes, constraints.
    Schema,
    /// Acts on the database as a whole, or on files outside it.
    Dbms,
}

impl AuthzVerb {
    /// Every verb, weakest first.
    pub const ALL: [Self; 4] = [Self::Read, Self::Write, Self::Schema, Self::Dbms];

    /// The verb as `Action::verb` spells it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Schema => "schema",
            Self::Dbms => "dbms",
        }
    }

    /// The verb a call to a procedure declared with `mode` needs.
    ///
    /// A mode added later counts as [`Self::Dbms`].
    #[must_use]
    pub fn of_mode(mode: ProcedureMode) -> Self {
        match mode {
            ProcedureMode::Read => Self::Read,
            ProcedureMode::Write => Self::Write,
            ProcedureMode::Schema => Self::Schema,
            _ => Self::Dbms,
        }
    }
}

impl std::fmt::Display for AuthzVerb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The verbs a statement needs, every one of which must be allowed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatementAccess(u8);

impl StatementAccess {
    /// Adds `verb`.
    pub fn insert(&mut self, verb: AuthzVerb) {
        self.0 |= 1 << verb as u8;
    }

    /// Whether the statement needs `verb`.
    #[must_use]
    pub fn contains(self, verb: AuthzVerb) -> bool {
        self.0 & (1 << verb as u8) != 0
    }

    /// The verbs, weakest first.
    pub fn verbs(self) -> impl Iterator<Item = AuthzVerb> {
        AuthzVerb::ALL
            .into_iter()
            .filter(move |v| self.contains(*v))
    }

    /// Whether the statement only reads.
    #[must_use]
    pub fn is_read_only(self) -> bool {
        self.strongest() == AuthzVerb::Read
    }

    /// The most privileged verb.
    #[must_use]
    pub fn strongest(self) -> AuthzVerb {
        self.verbs().last().unwrap_or(AuthzVerb::Read)
    }

    /// Drops a `read` a `write` covers, and makes an empty set a `read`.
    fn normalized(mut self) -> Self {
        if self.contains(AuthzVerb::Write) {
            self.0 &= !(1 << AuthzVerb::Read as u8);
        }
        if self.0 == 0 {
            self.insert(AuthzVerb::Read);
        }
        self
    }
}

impl std::fmt::Display for StatementAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, verb) in self.verbs().enumerate() {
            if i > 0 {
                f.write_str(" + ")?;
            }
            f.write_str(verb.as_str())?;
        }
        Ok(())
    }
}

/// The verbs `query` needs (see the [module documentation](self)).
///
/// The walk reaches every depth: `CALL { … }` and `FOREACH` bodies, `UNION`
/// arms, expression subqueries, `EXPLAIN` and time travel. A procedure counts
/// as its declared mode: an executor built-in's from
/// [`crate::BUILTIN_PROCEDURES`], any other's from `registered_mode`. A
/// name neither knows counts as a read; it names nothing that could run.
///
/// # Examples
///
/// ```
/// use uni_query::authz::{AuthzVerb, statement_access};
///
/// let q = uni_cypher::parse(
///     "CREATE (:A) WITH 1 AS x CALL uni.schema.createLabel('B', {}) RETURN x",
/// )
/// .unwrap();
/// let verbs: Vec<_> = statement_access(&q, &|_| None).verbs().collect();
/// assert_eq!(verbs, [AuthzVerb::Write, AuthzVerb::Schema]);
/// ```
#[must_use]
pub fn statement_access(
    query: &Query,
    registered_mode: &dyn Fn(&str) -> Option<ProcedureMode>,
) -> StatementAccess {
    walk_access(query, registered_mode).access()
}

/// What [`walk_access`] found.
pub(crate) struct AccessWalk<'a> {
    registered_mode: &'a dyn Fn(&str) -> Option<ProcedureMode>,
    /// Needed by the clauses and schema commands.
    own: StatementAccess,
    /// Needed by the procedures called.
    pub(crate) procedures: StatementAccess,
    /// The first thing found that is not a read, for the read-only refusal.
    pub(crate) first_effect: Option<String>,
}

impl AccessWalk<'_> {
    /// The verbs of the whole statement.
    pub(crate) fn access(&self) -> StatementAccess {
        StatementAccess(self.own.0 | self.procedures.0).normalized()
    }

    /// Whether only the procedures called do anything but read.
    pub(crate) fn only_procedures_act(&self) -> bool {
        self.own.is_read_only()
    }

    fn effect(&mut self, describe: impl FnOnce() -> String) {
        if self.first_effect.is_none() {
            self.first_effect = Some(describe());
        }
    }
}

/// Walks `query`, collecting the verbs its parts need.
pub(crate) fn walk_access<'a>(
    query: &Query,
    registered_mode: &'a dyn Fn(&str) -> Option<ProcedureMode>,
) -> AccessWalk<'a> {
    let mut walk = AccessWalk {
        registered_mode,
        own: StatementAccess::default(),
        procedures: StatementAccess::default(),
        first_effect: None,
    };
    walk.visit_query(query);
    walk
}

impl Visitor for AccessWalk<'_> {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_clause(&mut self, clause: &Clause) {
        match clause {
            Clause::Match(_) => self.own.insert(AuthzVerb::Read),
            // These read nothing themselves; the walk below enters the
            // queries and expressions they hold.
            Clause::With(_) | Clause::WithRecursive(_) | Clause::Unwind(_) | Clause::Return(_) => {}
            Clause::Create(_)
            | Clause::Merge(_)
            | Clause::Set(_)
            | Clause::Remove(_)
            | Clause::Delete(_)
            | Clause::Foreach(_) => {
                self.own.insert(AuthzVerb::Write);
                self.effect(|| {
                    "Write clauses (CREATE, MERGE, DELETE, SET, REMOVE, FOREACH) are not \
                     allowed in a read-only context"
                        .to_owned()
                });
            }
            Clause::Call(call) => match &call.kind {
                CallKind::Procedure { procedure, .. } => {
                    let mode = builtin_procedure_mode(procedure)
                        .or_else(|| (self.registered_mode)(procedure))
                        .unwrap_or(ProcedureMode::Read);
                    let verb = AuthzVerb::of_mode(mode);
                    self.procedures.insert(verb);
                    if verb != AuthzVerb::Read {
                        self.effect(|| {
                            format!(
                                "Write procedure CALL {procedure}(...) is not allowed in a \
                                 read-only context"
                            )
                        });
                    }
                }
                CallKind::Subquery(_) => {}
            },
        }
        walk_clause(self, clause);
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_schema_command(&mut self, command: &SchemaCommand) {
        for verb in command_verbs(command) {
            self.own.insert(*verb);
            if *verb != AuthzVerb::Read {
                self.effect(|| {
                    "Mutating schema commands are not allowed in read-only context".to_owned()
                });
            }
        }
        walk_schema_command(self, command);
    }

    fn visit_expr(&mut self, expr: &Expr) {
        // The pattern of a comprehension is matched without a `MATCH`.
        if matches!(expr, Expr::PatternComprehension { .. }) {
            self.own.insert(AuthzVerb::Read);
        }
        walk_expr(self, expr);
    }
}

/// The verbs a schema or administrative command needs.
#[deny(clippy::wildcard_enum_match_arm)]
fn command_verbs(command: &SchemaCommand) -> &'static [AuthzVerb] {
    match command {
        SchemaCommand::ShowConstraints(_)
        | SchemaCommand::ShowIndexes(_)
        | SchemaCommand::ShowDatabase
        | SchemaCommand::ShowConfig
        | SchemaCommand::ShowStatistics => &[AuthzVerb::Read],
        SchemaCommand::CreateVectorIndex(_)
        | SchemaCommand::CreateFullTextIndex(_)
        | SchemaCommand::CreateScalarIndex(_)
        | SchemaCommand::CreateJsonFtsIndex(_)
        | SchemaCommand::CreateInvertedIndex(_)
        | SchemaCommand::DropIndex(_)
        | SchemaCommand::CreateConstraint(_)
        | SchemaCommand::DropConstraint(_)
        | SchemaCommand::CreateLabel(_)
        | SchemaCommand::CreateEdgeType(_)
        | SchemaCommand::AlterLabel(_)
        | SchemaCommand::AlterEdgeType(_)
        | SchemaCommand::DropLabel(_)
        | SchemaCommand::DropEdgeType(_) => &[AuthzVerb::Schema],
        // Persists rows already written, as `Session::flush` does.
        SchemaCommand::Checkpoint => &[AuthzVerb::Write],
        SchemaCommand::Vacuum => &[AuthzVerb::Dbms],
        // Rows leave the database for a path the statement names.
        SchemaCommand::Backup { .. } | SchemaCommand::CopyTo(_) => {
            &[AuthzVerb::Read, AuthzVerb::Dbms]
        }
        // A file the statement names is read with the process's rights.
        SchemaCommand::CopyFrom(_) => &[AuthzVerb::Write, AuthzVerb::Dbms],
    }
}

/// The label and edge type that stand for "any" in [`Resource::labels`] and
/// [`Resource::rel_types`].
///
/// A statement that names none reads whatever is there, so its request names
/// this and every label (edge type) of the catalog. A policy that lists what
/// a principal may touch refuses it as a name it does not list; one that
/// lists what a principal may not touch finds that name.
pub const ANY: &str = "*";

/// The structured [`Resource`] fields of one authorization request: labels,
/// relationship types, property keys and operations.
///
/// Property keys cover inline pattern map literals only (a refinement, not a
/// security boundary on its own).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuthzFields {
    labels: BTreeSet<String>,
    rel_types: BTreeSet<String>,
    properties: BTreeSet<String>,
    operations: BTreeSet<String>,
    /// Reads or writes vertices no label narrows.
    any_label: bool,
    /// Reads or writes edges no type narrows.
    any_rel_type: bool,
}

impl AuthzFields {
    /// Adds one vertex label.
    pub fn add_label(&mut self, label: &str) {
        self.labels.insert(label.to_owned());
    }

    /// Adds one relationship type.
    pub fn add_rel_type(&mut self, rel_type: &str) {
        self.rel_types.insert(rel_type.to_owned());
    }

    /// Marks vertices of any label as touched.
    pub fn add_any_label(&mut self) {
        self.any_label = true;
    }

    /// Marks edges of any type as touched.
    pub fn add_any_rel_type(&mut self) {
        self.any_rel_type = true;
    }

    /// Adds the keys of `expr` when it is an inline map literal.
    pub fn add_map_keys(&mut self, expr: Option<&Expr>) {
        if let Some(Expr::Map(entries)) = expr {
            self.properties
                .extend(entries.iter().map(|(k, _)| k.clone()));
        }
    }

    /// Adds one operation (`"read"`, `"write"`, …).
    pub fn add_operation(&mut self, operation: &str) {
        self.operations.insert(operation.to_owned());
    }

    /// The labels named.
    pub(crate) fn labels(&self) -> impl Iterator<Item = &str> {
        self.labels.iter().map(String::as_str)
    }

    /// The relationship types named.
    pub(crate) fn rel_types(&self) -> impl Iterator<Item = &str> {
        self.rel_types.iter().map(String::as_str)
    }

    /// Adds everything `other` names.
    pub fn merge(&mut self, other: &Self) {
        self.labels.extend(other.labels.iter().cloned());
        self.rel_types.extend(other.rel_types.iter().cloned());
        self.properties.extend(other.properties.iter().cloned());
        self.operations.extend(other.operations.iter().cloned());
        self.any_label |= other.any_label;
        self.any_rel_type |= other.any_rel_type;
    }

    /// Whether a label or edge type, or any of them, is touched.
    fn names_graph_data(&self) -> bool {
        self.any_label || self.any_rel_type || !self.labels.is_empty() || !self.rel_types.is_empty()
    }

    /// The [`Resource`] of a request at `path`, with "any" spelled out as
    /// [`ANY`] and every name in `schema`.
    ///
    /// Names are given as the statement writes them: the engine looks them up
    /// exactly so ([`Schema::resolve_label`]), and `(:secret)` reads nothing
    /// of the label `Secret`.
    fn resource(&self, path: &str, schema: Option<&Schema>) -> Resource {
        let mut labels = self.labels.clone();
        let mut rel_types = self.rel_types.clone();
        if self.any_label {
            labels.insert(ANY.to_owned());
            labels.extend(schema.into_iter().flat_map(|s| s.labels.keys().cloned()));
        }
        if self.any_rel_type {
            rel_types.insert(ANY.to_owned());
            if let Some(schema) = schema {
                rel_types.extend(schema.edge_types.keys().cloned());
                rel_types.extend(schema.schemaless_registry.all_names().map(str::to_owned));
            }
        }
        Resource {
            path: path.to_owned(),
            labels: labels.into_iter().collect(),
            rel_types: rel_types.into_iter().collect(),
            properties: self.properties.iter().cloned().collect(),
            operations: self.operations.iter().cloned().collect(),
        }
    }
}

/// What a walk over the text of a statement found that it names.
///
/// The text does not always show everything: a label can be computed, a stored
/// projection holds what it was built from, a `ReplacementScanProvider` can
/// give an unknown procedure name a meaning, and a procedure can run
/// statements of its own ([`GraphReads::Unlisted`]). The walk notes that
/// something is missing, and the names cannot be taken out without saying who
/// answers for it: [`Self::rest_judged_as_it_runs`] or [`Self::or_everything`].
#[must_use = "dropping it loses whether the walk saw everything"]
#[derive(Clone, Debug, Default)]
pub struct NamedInText {
    fields: AuthzFields,
    /// Something named or read does not show in the text.
    incomplete: bool,
}

impl NamedInText {
    /// The names found, to add ones known otherwise.
    pub fn found_mut(&mut self) -> &mut AuthzFields {
        &mut self.fields
    }

    /// Adds what `other` found, and that it missed something if it did.
    pub fn merge(&mut self, other: &Self) {
        self.fields.merge(&other.fields);
        self.incomplete |= other.incomplete;
    }

    /// Whether the text shows everything the statement names and reads.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        !self.incomplete
    }

    /// The names found, for a statement that runs as the caller judged: each
    /// call that names more is judged for the same caller when it runs
    /// ([`Judge::call`]).
    #[must_use]
    pub fn rest_judged_as_it_runs(self) -> AuthzFields {
        self.fields
    }

    /// The names found, or every label and edge type besides when something is
    /// missing: for what is kept, or runs later for someone else, so that
    /// nothing judges the rest for this caller.
    #[must_use]
    pub fn or_everything(mut self) -> AuthzFields {
        self.fields.any_label |= self.incomplete;
        self.fields.any_rel_type |= self.incomplete;
        self.fields
    }
}

/// The value of an argument written as a constant (a literal, or a list or
/// map of them); `None` for one known only when the statement runs.
#[must_use]
pub fn constant_value(expr: &Expr) -> Option<Value> {
    match expr {
        Expr::Literal(literal) => Some(literal.to_value()),
        Expr::List(items) => items
            .iter()
            .map(constant_value)
            .collect::<Option<Vec<_>>>()
            .map(Value::List),
        Expr::Map(entries) => entries
            .iter()
            .map(|(k, v)| Some((k.clone(), constant_value(v)?)))
            .collect::<Option<std::collections::HashMap<_, _>>>()
            .map(Value::Map),
        _ => None,
    }
}

/// What a stored projection was built from, by its name.
pub type StoredProjection<'a> = &'a dyn Fn(&str) -> Option<AuthzFields>;

/// What the authorization of a statement covered of a procedure it calls.
///
/// The planner records it with the call, and [`Judge::call`] judges the rest
/// when the call runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallJudged {
    /// The statement names the procedure that runs. `constant[i]` says
    /// whether argument `i` was a constant in its text: what those name, and
    /// what an argument left out stands for, was judged with the statement.
    WithStatement {
        /// Per argument, as written.
        constant: Vec<bool>,
    },
    /// The statement names another procedure, which a
    /// `ReplacementScanProvider` replaced while the statement was planned:
    /// nothing the call names was judged.
    Rerouted,
}

impl CallJudged {
    /// The record of a call written with `arguments` under the name of the
    /// procedure that runs.
    #[must_use]
    pub fn with_statement(arguments: &[Expr]) -> Self {
        Self::WithStatement {
            constant: arguments
                .iter()
                .map(|a| constant_value(a).is_some())
                .collect(),
        }
    }
}

/// Makes the policy requests of the statements one caller runs.
///
/// Holds what a request is resolved against: the caller's principal, the
/// policies of the instance registry and of the caller's session, the
/// declarations of the procedures the caller can call, and the catalog.
#[derive(Clone, Debug)]
pub struct Judge {
    plugins: PluginContext,
    schema: Option<Arc<Schema>>,
}

impl Judge {
    /// A judge for the caller `plugins` describes, over the catalog `schema`.
    ///
    /// Without a catalog a request for "any" label holds [`ANY`] alone, and a
    /// dropped index or constraint may be on any label or edge type.
    #[must_use]
    pub fn new(plugins: PluginContext, schema: Option<Arc<Schema>>) -> Self {
        Self { plugins, schema }
    }

    /// The registries whose policies are asked: the instance's, then the
    /// session's. Each may refuse; neither can allow what the other refuses.
    fn registries(&self) -> impl Iterator<Item = &PluginRegistry> {
        [&self.plugins.instance, &self.plugins.session]
            .into_iter()
            .filter_map(Option::as_deref)
    }

    /// Whether any policy is registered; without one nothing is judged.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.registries().any(|r| !r.authz_policies().is_empty())
    }

    /// The declared mode of a registered procedure.
    #[must_use]
    pub fn procedure_mode(&self, name: &str) -> Option<ProcedureMode> {
        self.plugins.procedure_mode(name)
    }

    /// The verbs `query` needs ([`statement_access`]).
    #[must_use]
    pub fn access(&self, query: &Query) -> StatementAccess {
        statement_access(query, &|name| self.procedure_mode(name))
    }

    /// Asks every policy whether the caller may `verb` what `fields` names;
    /// `path` is the resource path.
    ///
    /// # Errors
    ///
    /// [`UniError::AuthorizationDenied`] when a policy denies the request or
    /// fails to evaluate it.
    pub fn request(
        &self,
        verb: AuthzVerb,
        path: &str,
        fields: &AuthzFields,
    ) -> Result<(), UniError> {
        if !self.is_active() {
            return Ok(());
        }
        let anonymous = Principal::anonymous();
        let principal = self.plugins.principal.as_deref().unwrap_or(&anonymous);
        let action = Action {
            verb: verb.as_str().to_owned(),
        };
        let resource = fields.resource(path, self.schema.as_deref());
        for registry in self.registries() {
            for policy in registry.authz_policies().iter() {
                match policy.check(principal, &action, &resource) {
                    Ok(Decision::Allow) => {}
                    Ok(Decision::Deny { reason }) => {
                        return Err(UniError::AuthorizationDenied { reason });
                    }
                    Err(e) => return Err(UniError::AuthorizationDenied { reason: e.0 }),
                }
            }
        }
        Ok(())
    }

    /// Which names of the catalog a hint may show the caller: all of them when
    /// no policy is registered.
    ///
    /// A name is shown to those who may read what it names: "did you mean
    /// `Secret`?" would tell a caller barred from it that there is one.
    #[must_use]
    pub fn may_show(&self) -> names::MayShow {
        if !self.is_active() {
            return names::MayShow::all();
        }
        let judge = self.clone();
        names::MayShow::only(move |kind, name| {
            let mut fields = AuthzFields::default();
            match kind {
                NameKind::Label => fields.add_label(name),
                NameKind::EdgeType => fields.add_rel_type(name),
            }
            fields.add_operation(AuthzVerb::Read.as_str());
            judge
                .request(AuthzVerb::Read, "<name-hint>", &fields)
                .is_ok()
        })
    }

    /// Authorizes running `query`, whose text is `path`: one request per verb
    /// it needs, each naming all the statement touches.
    ///
    /// # Errors
    ///
    /// [`UniError::AuthorizationDenied`] for the first request a policy
    /// refuses.
    pub fn statement(&self, path: &str, query: &Query) -> Result<(), UniError> {
        if !self.is_active() {
            return Ok(());
        }
        // The walks recurse as deep as the statement does.
        deep_stack::run(deep_stack::bytes_for_statement(path), || {
            self.request_each(path, query, &self.fields_of(query).rest_judged_as_it_runs())
        })
    }

    /// Authorizes keeping `query` to run later without the caller, such as the
    /// action of a trigger, which runs when anyone commits and for no
    /// principal. As [`Self::statement`], except that a statement whose text
    /// does not show all it names needs every label and edge type.
    ///
    /// # Errors
    ///
    /// As [`Self::statement`].
    pub fn unattended_statement(&self, path: &str, query: &Query) -> Result<(), UniError> {
        if !self.is_active() {
            return Ok(());
        }
        deep_stack::run(deep_stack::bytes_for_statement(path), || {
            self.request_each(path, query, &self.fields_of(query).or_everything())
        })
    }

    /// One request per verb `query` needs, each naming `fields`.
    fn request_each(
        &self,
        path: &str,
        query: &Query,
        fields: &AuthzFields,
    ) -> Result<(), UniError> {
        self.access(query)
            .verbs()
            .try_for_each(|verb| self.request(verb, path, fields))
    }

    /// What `query` names at any depth, operations included.
    pub fn fields_of(&self, query: &Query) -> NamedInText {
        let mut named = NamedInText::default();
        self.walk(&mut named).visit_query(query);
        named
    }

    /// Adds what a pattern matched outside a `MATCH` clause reads (a Locy
    /// rule body, a `CALIBRATE`), with the conditions over it. `bound` are the
    /// variables something already judged binds, and to what: one that is no
    /// node (relationship) of the graph does not tell what a pattern for it
    /// matches.
    pub fn add_match(
        &self,
        named: &mut NamedInText,
        pattern: &Pattern,
        conditions: &[&Expr],
        bound: &[VariableInfo],
    ) {
        let mut walk = self.walk(named);
        walk.scope.extend(bound.iter().cloned());
        walk.matched(pattern, conditions);
        for condition in conditions {
            walk.visit_expr(condition);
        }
    }

    /// Adds what the subqueries and patterns inside `expr` read, with `bound`
    /// already bound.
    pub fn add_expr(&self, named: &mut NamedInText, expr: &Expr, bound: &[VariableInfo]) {
        let mut walk = self.walk(named);
        walk.scope.extend(bound.iter().cloned());
        walk.visit_expr(expr);
    }

    /// Judges a procedure call as it runs, with its arguments evaluated.
    ///
    /// `judged` says what of the call was judged with the statement. A call
    /// that names a label by a parameter, a variable or an expression, uses a
    /// stored projection, or was rerouted to `name`, is judged here, before
    /// the procedure is invoked. `stored` gives what a stored projection was
    /// built from.
    ///
    /// # Errors
    ///
    /// [`UniError::AuthorizationDenied`] when a policy refuses the call, and
    /// [`UniError::Query`] for a rerouted call of a procedure that does not
    /// only read: the statement was admitted as a read. Checked when the call
    /// runs because a cached plan outlives the declaration it was made from.
    pub fn call(
        &self,
        name: &str,
        judged: &CallJudged,
        values: &[Value],
        stored: StoredProjection<'_>,
    ) -> Result<(), UniError> {
        let mode = self.mode_of(name);
        if *judged == CallJudged::Rerouted && mode != ProcedureMode::Read {
            return Err(UniError::Query {
                message: format!(
                    "a ReplacementScanProvider rerouted a call to `{name}`, whose mode is \
                     {mode:?}; only a `Read` procedure can replace an unknown name"
                ),
                query: None,
            });
        }
        if !self.is_active() {
            return Ok(());
        }
        if let CallJudged::WithStatement { constant } = judged {
            let known: Vec<Option<Value>> = values
                .iter()
                .enumerate()
                .map(|(i, v)| constant.get(i).copied().unwrap_or(false).then(|| v.clone()))
                .collect();
            let shown = self.add_call(&mut AuthzFields::default(), name, &known, None);
            if shown.arguments_known {
                return Ok(());
            }
        }
        let values: Vec<Option<Value>> = values.iter().cloned().map(Some).collect();
        self.request_call(name, mode, &values, Some(stored))
    }

    /// The labels and edge types a call of `name` with `values` names in its
    /// arguments, when the procedure only reads.
    pub(crate) fn read_by_call(&self, name: &str, values: &[Value]) -> AuthzFields {
        let mut fields = AuthzFields::default();
        if self.mode_of(name) == ProcedureMode::Read {
            let values: Vec<Option<Value>> = values.iter().cloned().map(Some).collect();
            // For hints alone: the call was judged, and what does not show in
            // its arguments is no name the caller wrote.
            let _ = self.add_call(&mut fields, name, &values, None);
        }
        fields
    }

    /// Judges a call the planner reroutes to `name`, by what its constant
    /// arguments name.
    ///
    /// [`Self::call`] judges it again, whole, when it runs. This is for a
    /// statement that is planned and not run (`EXPLAIN`), so an argument not
    /// known here reads nothing.
    ///
    /// # Errors
    ///
    /// [`UniError::AuthorizationDenied`] when a policy refuses the call.
    pub fn rerouted(&self, name: &str, arguments: &[Expr]) -> Result<(), UniError> {
        if !self.is_active() {
            return Ok(());
        }
        let known: Vec<Option<Value>> = arguments.iter().map(constant_value).collect();
        self.request_call(name, self.mode_of(name), &known, None)
    }

    /// Asks for a call of `name` with `args`, when it names graph data.
    fn request_call(
        &self,
        name: &str,
        mode: ProcedureMode,
        args: &[Option<Value>],
        stored: Option<StoredProjection<'_>>,
    ) -> Result<(), UniError> {
        let running = stored.is_some();
        let mut fields = AuthzFields::default();
        let shown = self.add_call(&mut fields, name, args, stored);
        // Nothing judges a running call after this.
        if running && !shown.arguments_known {
            fields.add_any_label();
            fields.add_any_rel_type();
        }
        if !fields.names_graph_data() {
            return Ok(());
        }
        fields.add_operation("call");
        self.request(AuthzVerb::of_mode(mode), &format!("CALL {name}"), &fields)
    }

    /// The mode of the procedure `name` runs; one nothing declares reads.
    fn mode_of(&self, name: &str) -> ProcedureMode {
        builtin_procedure_mode(name)
            .or_else(|| self.procedure_mode(name))
            .unwrap_or(ProcedureMode::Read)
    }

    /// Adds what a call of `name` reads and names, and returns how much of it
    /// that is. An argument is `None` when it is not known yet, and `stored`
    /// when what a stored projection holds is not.
    fn add_call(
        &self,
        fields: &mut AuthzFields,
        name: &str,
        args: &[Option<Value>],
        stored: Option<StoredProjection<'_>>,
    ) -> CallShown {
        let mut call = CallWalk {
            judge: self,
            fields,
            schema: self.schema.as_deref(),
            stored,
            shown: CallShown {
                arguments_known: true,
                all_listed: true,
            },
        };
        if let Some(names) = builtin_procedure_args(name) {
            call.arguments(names.iter().copied(), args, GraphReads::Named);
        } else if let Some(entry) = resolve_plugin(
            self.plugins.session.clone(),
            self.plugins.instance.clone(),
            |r| user_procedure_in(r, name),
        ) {
            let signature = &entry.signature;
            call.arguments(
                signature.args.iter().map(|a| a.names),
                args,
                signature.reads,
            );
        } else if resolve_plugin(
            self.plugins.session.clone(),
            self.plugins.instance.clone(),
            |r| user_algorithm_in(r, name),
        )
        .is_some()
        {
            call.algorithm(args);
        } else {
            // Fails when it runs, unless a `ReplacementScanProvider` reroutes
            // it to a procedure that reads whatever that one reads.
            call.shown.all_listed = false;
        }
        call.shown
    }

    fn walk<'a>(&'a self, named: &'a mut NamedInText) -> FieldWalk<'a> {
        FieldWalk {
            judge: self,
            fields: &mut named.fields,
            incomplete: &mut named.incomplete,
            scope: Vec::new(),
            misused: None,
            given: HashSet::new(),
        }
    }
}

/// How much of what a call reads [`Judge::add_call`] could tell.
#[must_use = "a call that is not fully shown must be judged again or refused"]
#[derive(Clone, Copy, Debug)]
struct CallShown {
    /// Every argument that names something was known, and so was what a
    /// stored projection holds.
    arguments_known: bool,
    /// The signature lists all the procedure reads: it is no unknown name and
    /// runs no statement of its own.
    all_listed: bool,
}

/// Collects what the arguments of one procedure call name.
struct CallWalk<'a> {
    judge: &'a Judge,
    fields: &'a mut AuthzFields,
    schema: Option<&'a Schema>,
    stored: Option<StoredProjection<'a>>,
    shown: CallShown,
}

/// The names an argument gives.
#[derive(Default)]
struct Names {
    listed: Vec<String>,
    /// It is `null`, empty, or holds something that is no name: a procedure
    /// may take it for every one.
    every: bool,
}

impl CallWalk<'_> {
    /// Adds what `args` name, given what the signature says of each.
    ///
    /// An argument left out is `null`: for a label or edge type, every one.
    fn arguments(
        &mut self,
        names: impl Iterator<Item = ArgNames>,
        args: &[Option<Value>],
        reads: GraphReads,
    ) {
        const OMITTED: Option<Value> = Some(Value::Null);
        let (mut labels, mut rel_types, mut graph_ref) = (false, false, false);
        // The first argument is not known yet, and may be a graphRef map.
        let mut may_be_graph_ref = false;
        for (i, names) in names.enumerate() {
            let arg = args.get(i).unwrap_or(&OMITTED);
            match names {
                ArgNames::Nothing => {}
                ArgNames::Labels => {
                    labels = true;
                    // The `(graphRef, config)` form of a positional signature.
                    if matches!(arg, Some(Value::Map(_))) {
                        graph_ref = true;
                        self.graph_ref(arg.as_ref());
                    } else {
                        may_be_graph_ref |= arg.is_none();
                        self.labels(arg.as_ref());
                    }
                }
                ArgNames::EdgeTypes => {
                    rel_types = true;
                    // A map here is the configuration that follows a graphRef,
                    // not edge types; the call is judged when it runs.
                    let config = may_be_graph_ref && matches!(arg, Some(Value::Map(_)));
                    if !graph_ref && !config {
                        self.rel_types(arg.as_ref());
                    }
                }
                ArgNames::GraphRef => {
                    (labels, rel_types) = (true, true);
                    self.graph_ref(arg.as_ref());
                }
                ArgNames::Index => {
                    if let Some(name) = self.name(arg.as_ref()) {
                        add_index(self.fields, self.schema, &name);
                    }
                }
                ArgNames::Constraint => {
                    if let Some(name) = self.name(arg.as_ref()) {
                        add_constraint(self.fields, self.schema, &name);
                    }
                }
                ArgNames::Projection => self.projection(arg.as_ref()),
            }
        }
        match reads {
            GraphReads::Nothing | GraphReads::Named => {}
            GraphReads::Unlisted => self.shown.all_listed = false,
            GraphReads::Everything => {
                self.fields.any_label |= !labels;
                self.fields.any_rel_type |= !rel_types;
            }
        }
    }

    /// Adds what an algorithm provider projects: its trailing projection map,
    /// or the whole graph when its last argument is none.
    fn algorithm(&mut self, args: &[Option<Value>]) {
        if args.iter().any(Option::is_none) {
            self.shown.arguments_known = false;
            return;
        }
        let is_config = |v: &&Value| {
            matches!(v, Value::Map(m) if GraphProjectionSpec::CONFIG_KEYS
                .iter()
                .any(|k| m.contains_key(*k)))
        };
        let args: Vec<&Value> = args.iter().flatten().collect();
        // A provider that takes its configuration by position may take one
        // that is not the last argument; a guest takes the last or none.
        for config in args.iter().copied().filter(is_config) {
            self.graph_ref(Some(config));
        }
        if !args.last().is_some_and(is_config) {
            self.graph_ref(Some(&Value::Null));
        }
    }

    /// The names in `value`: a string or a list of them. `None` when it is
    /// not known yet.
    fn names(&mut self, value: Option<&Value>) -> Option<Names> {
        let Some(value) = value else {
            self.shown.arguments_known = false;
            return None;
        };
        let mut names = Names::default();
        match value {
            Value::String(name) => names.listed.push(name.clone()),
            Value::List(items) => {
                for item in items {
                    match item {
                        Value::String(name) => names.listed.push(name.clone()),
                        _ => names.every = true,
                    }
                }
            }
            _ => {}
        }
        names.every |= names.listed.is_empty();
        Some(names)
    }

    /// The one name in `value`. `None` when it is not known yet, and when it
    /// is no name, which then stands for every label and edge type.
    fn name(&mut self, value: Option<&Value>) -> Option<String> {
        let mut names = self.names(value)?;
        if names.every || names.listed.len() > 1 {
            self.fields.add_any_label();
            self.fields.add_any_rel_type();
            return None;
        }
        names.listed.pop()
    }

    fn labels(&mut self, value: Option<&Value>) {
        if let Some(names) = self.names(value) {
            self.fields.any_label |= names.every;
            self.fields.labels.extend(names.listed);
        }
    }

    fn rel_types(&mut self, value: Option<&Value>) {
        if let Some(names) = self.names(value) {
            self.fields.any_rel_type |= names.every;
            self.fields.rel_types.extend(names.listed);
        }
    }

    fn projection(&mut self, value: Option<&Value>) {
        let Some(name) = self.name(value) else {
            return;
        };
        match self.stored {
            // One that is not there reads nothing; the procedure judges the
            // one it takes, should it appear by then
            // (`QueryProcedureHost::stored_projection`).
            Some(stored) => {
                if let Some(built_from) = stored(&name) {
                    self.fields.merge(&built_from);
                }
            }
            None => self.shown.arguments_known = false,
        }
    }

    /// Adds what a query of a projection map names. It is judged as a
    /// statement of the caller's when it runs, where one that does not parse
    /// fails.
    fn inner_query(&mut self, text: &Value) {
        let named = text.as_str().and_then(|text| {
            deep_stack::run(deep_stack::bytes_for_statement(text), || {
                let query = uni_cypher::parse(text).ok()?;
                Some(self.judge.fields_of(&query))
            })
        });
        let Some(named) = named else {
            self.shown.all_listed = false;
            return;
        };
        self.shown.all_listed &= named.is_complete();
        let named = named.rest_judged_as_it_runs();
        // Its operations are its own, not the call's.
        self.fields.labels.extend(named.labels);
        self.fields.rel_types.extend(named.rel_types);
        self.fields.any_label |= named.any_label;
        self.fields.any_rel_type |= named.any_rel_type;
    }

    /// Adds what a projection map selects.
    fn graph_ref(&mut self, value: Option<&Value>) {
        let map = match value {
            None => {
                self.shown.arguments_known = false;
                return;
            }
            Some(Value::Map(map)) => map,
            Some(_) => {
                self.fields.any_label = true;
                self.fields.any_rel_type = true;
                return;
            }
        };
        let given = |key: &str| map.get(key).filter(|v| !v.is_null());
        if let Some(Value::Map(scopes)) = given("scopes") {
            for scope in scopes.values() {
                self.graph_ref(Some(scope));
            }
        }
        let queries = [given("nodeQuery"), given("edgeQuery")];
        if queries.iter().any(Option::is_some) {
            for query in queries.into_iter().flatten() {
                self.inner_query(query);
            }
            return;
        }
        if let Some(name) = given("name") {
            self.projection(Some(name));
            return;
        }
        let null = Value::Null;
        self.labels(Some(given("nodeLabels").unwrap_or(&null)));
        self.rel_types(Some(
            given("edgeTypes")
                .or_else(|| given("relationshipTypes"))
                .unwrap_or(&null),
        ));
    }
}

/// Adds what the index `name` is on: a label or an edge type. One the catalog
/// does not hold may be on any by the time it is looked up.
fn add_index(fields: &mut AuthzFields, schema: Option<&Schema>, name: &str) {
    let Some((schema, index)) =
        schema.and_then(|s| Some((s, s.indexes.iter().find(|i| i.name() == name)?)))
    else {
        fields.add_any_label();
        fields.add_any_rel_type();
        return;
    };
    let on = index.label();
    let is_type = schema.resolve_edge_type(on).is_some();
    if is_type {
        fields.add_rel_type(on);
    }
    if !is_type || schema.resolve_label(on).is_some() {
        fields.add_label(on);
    }
}

/// Adds what the constraint `name` is on, as [`add_index`].
fn add_constraint(fields: &mut AuthzFields, schema: Option<&Schema>, name: &str) {
    match schema.and_then(|s| s.constraints.iter().find(|c| c.name == name)) {
        Some(constraint) => add_target(fields, &constraint.target),
        None => {
            fields.add_any_label();
            fields.add_any_rel_type();
        }
    }
}

fn add_target(fields: &mut AuthzFields, target: &schema::ConstraintTarget) {
    match target {
        schema::ConstraintTarget::Label(label) => fields.add_label(label),
        schema::ConstraintTarget::EdgeType(rel_type) => fields.add_rel_type(rel_type),
        // A kind of target added later is not known to be harmless.
        _ => {
            fields.add_any_label();
            fields.add_any_rel_type();
        }
    }
}

/// Binds the variables of `pattern` in `scope`, the names
/// [`Judge::add_match`] and [`Judge::add_expr`] take as bound.
pub fn bind_pattern(scope: &mut Vec<VariableInfo>, pattern: &Pattern) {
    scope::bind_pattern(scope, pattern);
}

/// Accumulates [`AuthzFields`] over the AST.
///
/// A node or relationship pattern that names no label (type) reads any,
/// unless its variable is bound already to a node (relationship) of the
/// graph: what bound it was judged. A name bound to anything else, or to a
/// value of unknown type, is no such evidence, and neither is a write to it:
/// both count as any label and type.
///
/// So the walk follows variable scope, as the planner resolves it: `WITH`
/// binds what it projects, before its `WHERE` and `ORDER BY`; a `CALL { }`
/// body sees what its leading `WITH` imports; a subquery expression sees what
/// surrounds it; a comprehension's variable hides an outer one.
struct FieldWalk<'a> {
    judge: &'a Judge,
    fields: &'a mut AuthzFields,
    /// [`NamedInText::incomplete`].
    incomplete: &'a mut bool,
    /// What each name in scope is bound to, by the planner's own rules
    /// ([`crate::query::scope`]).
    scope: Vec<VariableInfo>,
    /// The first pattern variable bound already to a value no pattern for it
    /// can stand for (see [`misused_binding`]).
    misused: Option<Misused>,
    /// The names in scope the statement did not bind itself.
    given: HashSet<String>,
}

/// A variable a statement cannot use as it does.
#[derive(Debug)]
pub(crate) enum Misused {
    /// A pattern variable that names a value of the wrong kind.
    Kind {
        /// The variable.
        name: String,
        /// What it is bound to.
        bound: VariableType,
        /// What the pattern uses it as.
        used_as: VariableType,
    },
    /// A relationship variable that names two relationships of one pattern,
    /// which are never the same.
    Repeated(String),
    /// A name spelled like a column that holds an element's identity
    /// (`` `n._vid` ``), which would stand for that of `n`.
    Reserved(String),
}

/// The first variable of `query`, at any depth, that a pattern uses as a node
/// or relationship although it is known to hold something else, that names
/// two relationships of one pattern, or that is named like an element's
/// identity.
///
/// The clauses of a statement are checked as they are planned. The body of a
/// subquery expression is planned when it runs, over the rows it runs for, so
/// without this such a body was not refused when no row reached it. `scope`
/// is what surrounds the query. A name whose type is not known is not
/// reported; its value is checked when the pattern is matched.
pub(crate) fn misused_binding(query: &Query, scope: &[VariableInfo]) -> Option<Misused> {
    let judge = Judge::new(PluginContext::default(), None);
    let mut named = NamedInText::default();
    let mut walk = judge.walk(&mut named);
    walk.scope.extend(scope.iter().cloned());
    walk.given = scope.iter().map(|info| info.name.clone()).collect();
    walk.visit_query(query);
    walk.misused
}

impl FieldWalk<'_> {
    /// Runs `f` and forgets the variables it bound.
    fn scoped(&mut self, f: impl FnOnce(&mut Self)) {
        let saved = self.scope.clone();
        f(self);
        self.scope = saved;
    }

    /// Adds what matching `pattern` reads, then binds its variables.
    /// `conditions` are the predicates every match must satisfy.
    fn matched(&mut self, pattern: &Pattern, conditions: &[&Expr]) {
        // Labels a variable has elsewhere in the clause narrow it here too.
        let mut labelled = HashSet::new();
        for condition in conditions {
            narrowed_by(condition, &mut labelled);
        }
        for path in &pattern.paths {
            labelled_in(path, &mut labelled);
        }
        for path in &pattern.paths {
            self.matched_path(path, &labelled);
        }
        let mut relationships = HashSet::new();
        for element in pattern.paths.iter().flat_map(|path| &path.elements) {
            if let PatternElement::Relationship(rel) = element
                && let Some(name) = &rel.variable
                && !relationships.insert(name)
                && self.misused.is_none()
            {
                self.misused = Some(Misused::Repeated(name.clone()));
            }
        }
        scope::bind_pattern(&mut self.scope, pattern);
    }

    /// Notes a variable of a pattern element that is bound to a value the
    /// pattern can never match (see [`misused_binding`]).
    fn check_binding(&mut self, name: Option<&str>, used_as: VariableType) {
        let Some(bound) = name.and_then(|name| scope::find_var_in_scope(&self.scope, name)) else {
            return;
        };
        if self.misused.is_none() && bound.var_type.never_matches(used_as) {
            self.misused = Some(Misused::Kind {
                name: bound.name.clone(),
                bound: bound.var_type,
                used_as,
            });
        }
    }

    /// Notes a name in scope the statement gave that is spelled like an
    /// identity column (see [`Misused::Reserved`]).
    fn check_names(&mut self) {
        if self.misused.is_none()
            && let Some(info) = self.scope.iter().find(|info| {
                names::as_written(&info.name).contains("._") && !self.given.contains(&info.name)
            })
        {
            self.misused = Some(Misused::Reserved(info.name.clone()));
        }
    }

    fn matched_path(&mut self, path: &PathPattern, labelled: &HashSet<String>) {
        // An unanchored path search visits vertices the pattern does not name.
        if path.shortest_path_mode.is_some() {
            self.fields.any_label = true;
        }
        for element in &path.elements {
            match element {
                PatternElement::Node(node) => {
                    self.named_node(node);
                    let name = node.variable.as_deref();
                    self.check_binding(name, VariableType::Node);
                    let known = name.is_some_and(|v| labelled.contains(v))
                        || scope::is_bound_to(&self.scope, name, VariableType::Node);
                    self.fields.any_label |= node.labels.is_empty() && !known;
                }
                PatternElement::Relationship(rel) => {
                    self.named_relationship(rel);
                    let name = rel.variable.as_deref();
                    let used_as = scope::edge_binding_type(rel.range.is_some());
                    self.check_binding(name, used_as);
                    let known = scope::is_bound_to(&self.scope, name, used_as);
                    self.fields.any_rel_type |= rel.types.is_empty() && !known;
                    // A variable-length step passes through vertices the
                    // pattern says nothing about.
                    self.fields.any_label |= rel
                        .range
                        .as_ref()
                        .is_some_and(|r| (r.min, r.max) != (Some(1), Some(1)));
                }
                PatternElement::Parenthesized { pattern, .. } => {
                    self.matched_path(pattern, labelled);
                }
            }
        }
    }

    /// Adds the labels and inline properties of a node, and what they hold.
    fn named_node(&mut self, node: &NodePattern) {
        self.fields
            .labels
            .extend(node.labels.names().iter().cloned());
        self.fields.add_map_keys(node.properties.as_ref());
        walk_node_pattern(self, node);
    }

    fn named_relationship(&mut self, rel: &RelationshipPattern) {
        self.fields
            .rel_types
            .extend(rel.types.names().iter().cloned());
        self.fields.add_map_keys(rel.properties.as_ref());
        walk_relationship_pattern(self, rel);
    }

    /// Walks a projection: `items` in the scope that enters it, then `after`
    /// (what sorts and filters its rows) in the one it leaves.
    ///
    /// `after` may also read a name the projection drops. A pattern there
    /// that names one is counted as unbound, as the planner may match it so.
    fn project(&mut self, items: &[ReturnItem], after: impl FnOnce(&mut Self)) {
        walk_return_items(self, items);
        self.scope = scope::projected_scope(items, &self.scope);
        after(self);
    }

    /// Counts a write to what `target` evaluates to.
    ///
    /// A node or relationship the statement matched or created was judged
    /// then. Anything else is refused where it runs unless it is one, and
    /// that one can have any label or type.
    fn written(&mut self, target: &Expr) {
        let known = matches!(
            scope::infer_with_output_type(target, &self.scope),
            VariableType::Node
                | VariableType::Edge
                | VariableType::Path
                | VariableType::NodeList
                | VariableType::EdgeList
                | VariableType::Null
        );
        if !known {
            self.fields.add_any_label();
            self.fields.add_any_rel_type();
        }
    }

    fn written_variable(&mut self, name: &str) {
        self.written(&Expr::Variable(name.to_owned()));
    }

    /// Counts the property `target` (`n.x`) as written.
    fn written_property(&mut self, target: &Expr) {
        match target {
            Expr::Property(base, _) => self.written(base),
            Expr::ArrayIndex { array, .. } => self.written(array),
            other => self.written(other),
        }
    }

    /// Runs `f` with the variable of a loop over `list` bound.
    fn each_of(&mut self, list: &Expr, variable: &str, f: impl FnOnce(&mut Self)) {
        self.scoped(|walk| {
            let element = scope::infer_unwind_output_type(list, &walk.scope);
            scope::rebind(&mut walk.scope, variable, element);
            walk.check_names();
            f(walk);
        });
    }

    /// Walks the body of a `CALL { }` in a scope of its own and binds what
    /// it returns.
    ///
    /// Each arm of the body sees the names its leading `WITH` imports, and
    /// nothing else of what surrounds it.
    fn call_body(&mut self, body: &Query) {
        let outer = self.scope.clone();
        let returned = self.body_arm(body, &outer);
        self.scope = outer;
        for info in returned {
            if !scope::is_var_in_scope(&self.scope, &info.name) {
                self.scope.push(info);
            }
        }
    }

    /// Walks one arm of a `CALL { }` body: the names it returns, and what
    /// each is bound to.
    fn body_arm(&mut self, query: &Query, outer: &[VariableInfo]) -> Vec<VariableInfo> {
        match query {
            Query::Single(statement) => {
                self.scope = match statement.clauses.first() {
                    Some(Clause::With(_)) => outer.to_vec(),
                    _ => Vec::new(),
                };
                self.visit_query(query);
                match statement.clauses.last() {
                    // `RETURN` left the projected names in scope.
                    Some(Clause::Return(_)) => std::mem::take(&mut self.scope),
                    _ => Vec::new(),
                }
            }
            Query::Union { left, right, .. } => {
                let mut returned = self.body_arm(left, outer);
                let other = self.body_arm(right, outer);
                // The arms return the same names, which hold a value of either.
                for info in &mut returned {
                    info.var_type = scope::find_var_in_scope(&other, &info.name)
                        .map_or(VariableType::Imported, |o| info.var_type.joined(o.var_type));
                }
                returned
            }
            Query::Explain(inner) | Query::TimeTravel { query: inner, .. } => {
                self.body_arm(inner, outer)
            }
            Query::Schema(_) => {
                self.visit_query(query);
                Vec::new()
            }
        }
    }
}

/// Adds the variables `condition` requires to have a label.
///
/// Only a conjunct narrows: `n:Doc OR n.x = 1` matches vertices of any label.
fn narrowed_by(condition: &Expr, labelled: &mut HashSet<String>) {
    match condition {
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            narrowed_by(left, labelled);
            narrowed_by(right, labelled);
        }
        Expr::LabelCheck { expr, labels } if !labels.is_empty() => {
            if let Expr::Variable(name) = expr.as_ref() {
                labelled.insert(name.clone());
            }
        }
        _ => {}
    }
}

/// Adds the variables `path` gives a label.
fn labelled_in(path: &PathPattern, labelled: &mut HashSet<String>) {
    for element in &path.elements {
        match element {
            PatternElement::Node(node) => {
                if let (Some(name), false) = (&node.variable, node.labels.is_empty()) {
                    labelled.insert(name.clone());
                }
                if let (Some(name), Some(condition)) = (&node.variable, &node.where_clause) {
                    let mut own = HashSet::new();
                    narrowed_by(condition, &mut own);
                    if own.contains(name) {
                        labelled.insert(name.clone());
                    }
                }
            }
            PatternElement::Relationship(_) => {}
            PatternElement::Parenthesized { pattern, .. } => labelled_in(pattern, labelled),
        }
    }
}

impl Visitor for FieldWalk<'_> {
    fn visit_query(&mut self, query: &Query) {
        if let Query::Union { left, right, .. } = query {
            self.scoped(|w| w.visit_query(left));
            self.visit_query(right);
        } else {
            walk_query(self, query);
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_clause(&mut self, clause: &Clause) {
        let ops: &[&str] = match clause {
            Clause::Match(_)
            | Clause::With(_)
            | Clause::WithRecursive(_)
            | Clause::Unwind(_)
            | Clause::Return(_) => &["read"],
            // A FOREACH body is update clauses only, so the clause is always
            // a write; the walk below adds what the body itself does.
            Clause::Create(_)
            | Clause::Merge(_)
            | Clause::Set(_)
            | Clause::Remove(_)
            | Clause::Foreach(_) => &["write"],
            Clause::Delete(_) => &["delete", "write"],
            Clause::Call(_) => &["call"],
        };
        for op in ops {
            self.fields.add_operation(op);
        }
        match clause {
            Clause::Match(m) => {
                let conditions: Vec<&Expr> = m.where_clause.iter().collect();
                self.matched(&m.pattern, &conditions);
                if let Some(condition) = &m.where_clause {
                    self.visit_expr(condition);
                }
            }
            Clause::Merge(m) => {
                self.matched(&m.pattern, &[]);
                for item in m.on_match.iter().chain(&m.on_create) {
                    self.visit_set_item(item);
                }
            }
            // Creates what it names; an unlabelled vertex reads none. One
            // that is bound already is attached to, not created.
            Clause::Create(c) => {
                walk_clause(self, clause);
                for path in &c.pattern.paths {
                    for element in &path.elements {
                        if let PatternElement::Node(NodePattern {
                            variable: Some(name),
                            ..
                        }) = element
                            && scope::is_var_in_scope(&self.scope, name)
                        {
                            self.written_variable(name);
                        }
                    }
                }
                scope::bind_pattern(&mut self.scope, &c.pattern);
            }
            Clause::With(w) => self.project(&w.items, |walk| {
                walk_sort_items(walk, w.order_by.as_deref());
                for expr in w.skip.iter().chain(&w.limit).chain(&w.where_clause) {
                    walk.visit_expr(expr);
                }
            }),
            Clause::Return(r) => self.project(&r.items, |walk| {
                walk_sort_items(walk, r.order_by.as_deref());
                for expr in r.skip.iter().chain(&r.limit) {
                    walk.visit_expr(expr);
                }
            }),
            Clause::WithRecursive(w) => {
                self.scoped(|walk| walk.visit_query(&w.query));
                // The rows of the recursion, whatever they hold.
                scope::rebind(&mut self.scope, &w.name, VariableType::Imported);
                self.project(&w.items, |_| {});
                scope::rebind(&mut self.scope, &w.name, VariableType::Imported);
            }
            Clause::Unwind(u) => {
                self.visit_expr(&u.expr);
                let element = scope::infer_unwind_output_type(&u.expr, &self.scope);
                scope::rebind(&mut self.scope, &u.variable, element);
            }
            Clause::Set(_) | Clause::Remove(_) => walk_clause(self, clause),
            Clause::Delete(d) => {
                // The relationships of the vertex go with it, of any type.
                self.fields.any_rel_type |= d.detach;
                walk_clause(self, clause);
                for item in &d.items {
                    self.written(item);
                }
            }
            Clause::Foreach(f) => {
                self.visit_expr(&f.expr);
                self.each_of(&f.expr, &f.variable, |walk| {
                    for inner in &f.body {
                        walk.visit_clause(inner);
                    }
                });
            }
            Clause::Call(call) => {
                match &call.kind {
                    CallKind::Procedure {
                        procedure,
                        arguments,
                    } => {
                        let args: Vec<Option<Value>> =
                            arguments.iter().map(constant_value).collect();
                        let shown = self.judge.add_call(self.fields, procedure, &args, None);
                        *self.incomplete |= !(shown.arguments_known && shown.all_listed);
                        for argument in arguments {
                            self.visit_expr(argument);
                        }
                        for item in &call.yield_items {
                            scope::rebind(
                                &mut self.scope,
                                item.alias.as_ref().unwrap_or(&item.name),
                                scope::yield_type(procedure, &item.name),
                            );
                        }
                    }
                    CallKind::Subquery(body) => self.call_body(body),
                }
                if let Some(condition) = &call.where_clause {
                    self.visit_expr(condition);
                }
            }
        }
        self.check_names();
    }

    fn visit_node_pattern(&mut self, node: &NodePattern) {
        self.named_node(node);
    }

    fn visit_relationship_pattern(&mut self, rel: &RelationshipPattern) {
        self.named_relationship(rel);
    }

    fn visit_set_item(&mut self, item: &SetItem) {
        match item {
            SetItem::Property { expr, .. } => self.written_property(expr),
            SetItem::Labels { variable, labels } => {
                self.fields.labels.extend(labels.iter().cloned());
                self.written_variable(variable);
            }
            SetItem::Variable { variable, .. } | SetItem::VariablePlus { variable, .. } => {
                self.written_variable(variable);
            }
        }
        walk_set_item(self, item);
    }

    fn visit_remove_item(&mut self, item: &RemoveItem) {
        match item {
            RemoveItem::Property(expr) => self.written_property(expr),
            RemoveItem::Labels { variable, labels } => {
                self.fields.labels.extend(labels.iter().cloned());
                self.written_variable(variable);
            }
        }
        walk_remove_item(self, item);
    }

    fn visit_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::LabelCheck { labels, .. } => {
                self.fields.labels.extend(labels.iter().cloned());
                walk_expr(self, expr);
            }
            Expr::Exists { .. } | Expr::CountSubquery(_) | Expr::CollectSubquery(_) => {
                self.scoped(|walk| walk_expr(walk, expr));
            }
            Expr::PatternComprehension {
                pattern,
                where_clause,
                map_expr,
                ..
            } => self.scoped(|walk| {
                let conditions: Vec<&Expr> = where_clause.iter().map(AsRef::as_ref).collect();
                walk.matched(pattern, &conditions);
                for e in conditions {
                    walk.visit_expr(e);
                }
                walk.visit_expr(map_expr);
            }),
            Expr::ListComprehension {
                variable,
                list,
                where_clause,
                map_expr,
            } => {
                self.visit_expr(list);
                self.each_of(list, variable, |walk| {
                    for e in where_clause.iter().chain([map_expr]) {
                        walk.visit_expr(e);
                    }
                });
            }
            Expr::Quantifier {
                variable,
                list,
                predicate,
                ..
            } => {
                self.visit_expr(list);
                self.each_of(list, variable, |walk| walk.visit_expr(predicate));
            }
            Expr::Reduce {
                accumulator,
                init,
                variable,
                list,
                expr,
            } => {
                self.visit_expr(init);
                self.visit_expr(list);
                self.each_of(list, variable, |walk| {
                    // Holds what the expression made of it before.
                    scope::rebind(&mut walk.scope, accumulator, VariableType::Imported);
                    walk.visit_expr(expr);
                });
            }
            _ => walk_expr(self, expr),
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_schema_command(&mut self, command: &SchemaCommand) {
        self.fields.add_operation("schema");
        for verb in command_verbs(command) {
            self.fields.add_operation(verb.as_str());
        }
        let schema = self.judge.schema.as_deref();
        let fields = &mut *self.fields;
        match command {
            SchemaCommand::CreateVectorIndex(c) => fields.add_label(&c.label),
            SchemaCommand::CreateFullTextIndex(c) => fields.add_label(&c.label),
            SchemaCommand::CreateScalarIndex(c) => fields.add_label(&c.label),
            SchemaCommand::CreateJsonFtsIndex(c) => fields.add_label(&c.label),
            SchemaCommand::CreateInvertedIndex(c) => fields.add_label(&c.label),
            SchemaCommand::CreateConstraint(c) if c.on_relationship => {
                fields.add_rel_type(&c.label);
            }
            SchemaCommand::CreateConstraint(c) => fields.add_label(&c.label),
            SchemaCommand::CreateLabel(c) => fields.add_label(&c.name),
            SchemaCommand::AlterLabel(c) => fields.add_label(&c.name),
            SchemaCommand::DropLabel(c) => fields.add_label(&c.name),
            SchemaCommand::CreateEdgeType(c) => {
                fields.add_rel_type(&c.name);
                for label in c.src_labels.iter().chain(&c.dst_labels) {
                    fields.add_label(label);
                }
            }
            SchemaCommand::AlterEdgeType(c) => fields.add_rel_type(&c.name),
            SchemaCommand::DropEdgeType(c) => fields.add_rel_type(&c.name),
            SchemaCommand::ShowConstraints(c) => match &c.target {
                Some(ConstraintTarget::Label(label)) => fields.add_label(label),
                Some(ConstraintTarget::EdgeType(rel_type)) => fields.add_rel_type(rel_type),
                None => {}
            },
            // The target is an edge type if the catalog has one of that name,
            // else a label; without a catalog a policy sees it as both.
            SchemaCommand::CopyTo(uni_cypher::ast::CopyToCommand { label, .. })
            | SchemaCommand::CopyFrom(uni_cypher::ast::CopyFromCommand { label, .. }) => {
                let is_type = schema.map(|s| s.edge_type_id_unified(label).is_some());
                if is_type != Some(true) {
                    fields.add_label(label);
                }
                if is_type != Some(false) {
                    fields.add_rel_type(label);
                }
            }
            // Dropped by name: the catalog says what it is on.
            SchemaCommand::DropIndex(c) => add_index(fields, schema, &c.name),
            SchemaCommand::DropConstraint(c) => add_constraint(fields, schema, &c.name),
            // Every row, or the row count of every label and edge type.
            SchemaCommand::Backup { .. } | SchemaCommand::ShowStatistics => {
                fields.add_any_label();
                fields.add_any_rel_type();
            }
            // Names of the catalog, and work that delivers no row.
            SchemaCommand::ShowIndexes(_)
            | SchemaCommand::ShowDatabase
            | SchemaCommand::ShowConfig
            | SchemaCommand::Vacuum
            | SchemaCommand::Checkpoint => {}
        }
        walk_schema_command(self, command);
    }
}

/// Checks that `query`, the body of a procedure declared with `mode`, does
/// nothing the mode does not cover.
///
/// A call to the procedure is authorized under its mode, so a body that did
/// more would run it under a weaker verb. Modes are ranked as
/// [`AuthzVerb`]: a `Schema` procedure may also write, a `Write` one read.
///
/// # Errors
///
/// [`UniError::ReadOnly`] naming what a `Read` body may not do, and
/// [`UniError::InvalidArgument`] for a body stronger than another mode.
pub fn check_body_within_mode(
    query: &Query,
    mode: ProcedureMode,
    registered_mode: &dyn Fn(&str) -> Option<ProcedureMode>,
) -> Result<(), UniError> {
    let walk = walk_access(query, registered_mode);
    let needed = walk.access().strongest();
    let allowed = AuthzVerb::of_mode(mode);
    if needed <= allowed {
        return Ok(());
    }
    if allowed == AuthzVerb::Read {
        return Err(UniError::ReadOnly {
            operation: walk.first_effect.unwrap_or_else(|| needed.to_string()),
        });
    }
    Err(UniError::InvalidArgument {
        arg: "body".to_owned(),
        message: format!(
            "the statement needs `{needed}` rights, but its declared mode covers `{allowed}` at \
             most; declare it with mode {}",
            needed.as_str().to_ascii_uppercase()
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verbs(cypher: &str) -> Vec<&'static str> {
        let q = uni_cypher::parse(cypher).unwrap_or_else(|e| panic!("{cypher}: {e}"));
        let mode = |name: &str| match name {
            "my.write" => Some(ProcedureMode::Write),
            "my.schema" => Some(ProcedureMode::Schema),
            "my.admin" => Some(ProcedureMode::Dbms),
            _ => None,
        };
        statement_access(&q, &mode)
            .verbs()
            .map(AuthzVerb::as_str)
            .collect()
    }

    #[test]
    fn verbs_come_from_what_the_statement_does() {
        for (cypher, expected) in [
            ("RETURN 1", &["read"][..]),
            ("MATCH (n) SET n.x = 1", &["write"]),
            ("RETURN [(a)-->(b) | a.x] AS xs", &["read"]),
            ("CALL my.write()", &["write"]),
            ("CALL my.unknown()", &["read"]),
            ("MATCH (n) CALL my.schema()", &["read", "schema"]),
            ("CREATE (n) WITH n CALL my.admin()", &["write", "dbms"]),
            (
                "CALL { CALL my.schema() } WITH 1 AS x CALL my.admin()",
                &["schema", "dbms"],
            ),
            (
                "CALL my.schema() YIELD a WHERE EXISTS { MATCH (n) } RETURN a",
                &["read", "schema"],
            ),
            ("EXPLAIN MATCH (n) DELETE n", &["write"]),
            ("EXPLAIN DROP LABEL L", &["schema"]),
        ] {
            assert_eq!(verbs(cypher), expected, "{cypher}");
        }
    }

    /// The classifier this replaced read the first 32 bytes of the text and
    /// panicked when they ended inside a multi-byte character. The sweep puts
    /// one across every offset near there.
    #[test]
    fn verbs_do_not_depend_on_byte_offsets() {
        for pad in 0..40 {
            let cypher = format!("CREATE (:T)-[:`{}Î`]->(:T)", "x".repeat(pad));
            assert_eq!(verbs(&cypher), ["write"], "pad={pad}");
        }
    }

    /// Non-ASCII, whitespace and length do not change the verb.
    #[test]
    fn verbs_recognise_commands_however_they_are_written() {
        assert_eq!(verbs("  CREATE INDEX idx FOR (t:T) ON (t.x)"), ["schema"]);
        assert_eq!(verbs("DROP CONSTRAINT c"), ["schema"]);
        assert_eq!(verbs("CREATE (:`Café` {n: 'Ünter'})"), ["write"]);
        assert_eq!(verbs("CREATE (:T)"), ["write"]);
        assert!(uni_cypher::parse("").is_err(), "no statement, no verb");
    }

    /// The two exhaustive classifications of a command agree.
    #[test]
    fn read_commands_match_the_ast_classification() {
        for cypher in ["SHOW INDEXES", "SHOW CONFIG", "VACUUM", "COPY L TO 'f'"] {
            let Query::Schema(command) = uni_cypher::parse(cypher).unwrap() else {
                panic!("{cypher} is not a command");
            };
            assert_eq!(
                command_verbs(&command) == [AuthzVerb::Read],
                command.is_read_only(),
                "{cypher}"
            );
        }
    }

    #[test]
    fn a_body_is_bounded_by_its_mode() {
        let none = |_: &str| None;
        for (cypher, mode, ok) in [
            ("MATCH (n) RETURN n", ProcedureMode::Read, true),
            ("CREATE (n)", ProcedureMode::Read, false),
            ("CREATE (n)", ProcedureMode::Write, true),
            ("DROP LABEL L", ProcedureMode::Write, false),
            ("DROP LABEL L", ProcedureMode::Schema, true),
            ("CREATE (n)", ProcedureMode::Schema, true),
            ("COPY L TO 'f'", ProcedureMode::Schema, false),
            ("VACUUM", ProcedureMode::Dbms, true),
        ] {
            let q = uni_cypher::parse(cypher).expect("parse");
            assert_eq!(
                check_body_within_mode(&q, mode, &none).is_ok(),
                ok,
                "{cypher} in {mode:?}"
            );
        }
    }

    #[test]
    fn fields_name_what_the_statement_touches() {
        let judge = Judge::new(PluginContext::default(), None);
        let fields = |cypher: &str| judge.fields_of(&uni_cypher::parse(cypher).unwrap()).fields;
        for cypher in [
            "MATCH (n) SET n:Secret",
            "MATCH (n) REMOVE n:Secret",
            "MATCH (n) WHERE n:Secret RETURN n",
            "COPY Secret TO 'f.csv'",
            "CREATE INDEX i FOR (n:Secret) ON (n.x)",
            "ALTER LABEL Secret DROP PROPERTY x",
            "DROP LABEL Secret",
        ] {
            assert!(fields(cypher).labels.contains("Secret"), "{cypher}");
        }
        for cypher in ["DROP EDGE TYPE HID", "COPY HID FROM 'f.csv'"] {
            assert!(fields(cypher).rel_types.contains("HID"), "{cypher}");
        }
    }

    /// Which unlabelled patterns read any label, and which are bound.
    #[test]
    fn an_unlabelled_pattern_names_every_label() {
        let judge = Judge::new(PluginContext::default(), None);
        for (cypher, any_label, any_rel_type) in [
            ("MATCH (n) RETURN n", true, false),
            ("MATCH (a:A) RETURN a", false, false),
            ("MATCH (a:A)-[:R]->(b:B) RETURN a", false, false),
            ("MATCH (a:A)-->(b:B) RETURN a", false, true),
            ("MATCH (a:A)-[:R]->(b) RETURN a", true, false),
            ("MATCH (a:A)-[:R*2]->(b:B) RETURN a", true, false),
            ("MATCH (a:A) MATCH (a)-[:R]->(b:B) RETURN a", false, false),
            ("MATCH (a)-[:R]->(b:B), (a:A) RETURN a", false, false),
            (
                "MATCH (a:A) WITH a AS b MATCH (b)-[:R]->(:B) RETURN b",
                false,
                false,
            ),
            ("MATCH (a:A) WITH 1 AS x MATCH (a) RETURN a", true, false),
            ("MATCH (a:A) WITH * MATCH (a) RETURN a", false, false),
            (
                "MATCH (a:A) CALL { WITH a MATCH (a) RETURN 1 AS x } RETURN x",
                false,
                false,
            ),
            (
                "MATCH (a:A) CALL { MATCH (a) RETURN 1 AS x } RETURN x",
                true,
                false,
            ),
            (
                "CALL { MATCH (a:A) RETURN a } MATCH (a) RETURN a",
                false,
                false,
            ),
            ("MATCH (a:A) RETURN a UNION MATCH (a) RETURN a", true, false),
            (
                "MATCH (a:A) WHERE EXISTS { MATCH (a) } RETURN a",
                false,
                false,
            ),
            ("MATCH (n) WHERE n:A AND n.x = 1 RETURN n", false, false),
            ("MATCH (n) WHERE n:A OR n.x = 1 RETURN n", true, false),
            ("MATCH (n) WHERE NOT n:A RETURN n", true, false),
            (
                "MATCH p = shortestPath((a:A)-[:R*]->(b:B)) RETURN p",
                true,
                false,
            ),
            ("CREATE (n)", false, false),
            ("MERGE (n)", true, false),
            ("MATCH (a:A) DELETE a", false, false),
            ("MATCH (a:A) DETACH DELETE a", false, true),
            (
                "MATCH (a:A) RETURN [(a)-[:R]->(b) | b.x] AS xs",
                true,
                false,
            ),
            ("RETURN 1", false, false),
        ] {
            let named = judge.fields_of(&uni_cypher::parse(cypher).expect(cypher));
            assert!(named.is_complete(), "{cypher}");
            let fields = named.fields;
            assert_eq!(
                (fields.any_label, fields.any_rel_type),
                (any_label, any_rel_type),
                "{cypher}"
            );
        }
    }

    /// A walk says when it did not see everything, and what is taken from it
    /// for good then names every label and edge type.
    #[test]
    fn an_incomplete_walk_cannot_pass_for_a_complete_one() {
        let judge = Judge::new(PluginContext::default(), None);
        for cypher in [
            "CALL unknown.name('Doc')",
            "MATCH (a:A) WHERE EXISTS { CALL unknown.name() } RETURN a",
            "CALL { CALL unknown.name() YIELD x RETURN x } RETURN x",
            "CALL uni.schema.dropLabel($l)",
            "CALL uni.schema.dropLabel('A' + 'B')",
        ] {
            let query = uni_cypher::parse(cypher).expect(cypher);
            let named = judge.fields_of(&query);
            assert!(!named.is_complete(), "{cypher}");
            let kept = named.or_everything();
            assert!(kept.any_label && kept.any_rel_type, "{cypher}");
        }
        let known = "CALL uni.schema.dropLabel('A')";
        let kept = judge
            .fields_of(&uni_cypher::parse(known).unwrap())
            .or_everything();
        assert!(kept.labels.contains("A") && !kept.any_label, "{kept:?}");
    }

    /// What does not resolve to a name stands for every one, not for none.
    #[test]
    fn what_is_no_name_stands_for_every_one() {
        let judge = Judge::new(PluginContext::default(), None);
        for cypher in [
            "DROP INDEX gone",
            "DROP CONSTRAINT gone",
            "CALL uni.schema.dropIndex('gone')",
            "CALL uni.schema.dropIndex(1)",
            "CALL uni.schema.dropIndex(['a', 'b'])",
            "CALL uni.schema.dropConstraint('gone')",
            "CALL uni.schema.dropConstraint(null)",
        ] {
            let fields = judge
                .fields_of(&uni_cypher::parse(cypher).expect(cypher))
                .fields;
            assert!(fields.any_label && fields.any_rel_type, "{cypher}");
        }
        for cypher in [
            "CALL uni.schema.dropLabel(['A', 1])",
            "CALL uni.schema.dropLabel([])",
            "CALL uni.schema.dropLabel(1)",
        ] {
            let fields = judge
                .fields_of(&uni_cypher::parse(cypher).expect(cypher))
                .fields;
            assert!(fields.any_label, "{cypher}");
        }
    }

    /// "Any" is spelled out with the catalog's names.
    #[test]
    fn any_label_is_requested_as_a_marker_and_every_name() {
        let mut fields = AuthzFields::default();
        fields.add_label("A");
        fields.add_any_label();
        assert_eq!(fields.resource("p", None).labels, ["*", "A"]);
        assert!(fields.resource("p", None).rel_types.is_empty());
    }
}
