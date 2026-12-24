// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Authorization of Locy programs against the registered `AuthzPolicy` chain.
//!
//! Cypher authorizes each statement before it runs. Locy did not: no entry
//! point consulted a policy, so a principal a policy refused could still
//! read through a rule, write through a Cypher command or a `DERIVE`, and
//! run an administrative procedure (`tx.locy("CALL uni.admin.…")`).
//!
//! A program is authorized as a whole, before any of it runs, so a refusal
//! leaves nothing half done. It makes one request per verb it needs, with the
//! program text as the resource path (Cypher uses the statement text):
//!
//! - `read` for everything it evaluates — rule bodies, goal queries,
//!   `EXPLAIN RULE` / `ABDUCE`, `CALIBRATE` / `VALIDATE`, read-only Cypher
//!   commands — when it has any;
//! - for each command that does more, one request per other verb Cypher would
//!   ask of that statement ([`uni_query::authz::statement_access`]): `write`
//!   for a Cypher write and for a `DERIVE`, `schema` for DDL, `dbms` for an
//!   administrative statement or procedure. The mutations of an `ASSUME`
//!   block count, as a Cypher write does whether or not its transaction
//!   commits.
//!
//! Each request carries the structured fields (labels, relationship types,
//! properties, operations) of the parts it covers. A `DERIVE` request names
//! what the equivalent Cypher write would: the patterns the rule matches —
//! through every rule it reaches by `IS`, since those bind what it writes —
//! as well as what it creates. A rule it cannot resolve refuses the program
//! rather than send a request that names nothing.

use std::collections::HashSet;

use uni_common::{Result, UniError};
use uni_cypher::ast::{Expr, Query, Statement};
use uni_cypher::locy_ast::{DeriveClause, LocyExpr, RuleCondition, RuleOutput};
use uni_locy::CompiledProgram;
use uni_locy::binding_plan::ColumnKind;
use uni_locy::types::{CompiledClause, CompiledCommand, Stratum};
use uni_query::PluginContext;
use uni_query::authz::{AuthzVerb, Judge, NamedInText, bind_pattern};
use uni_query::{VariableInfo, VariableType};

use crate::api::UniInner;
use crate::api::statement_stack::stack_for_locy;

/// Authorizes running `compiled`, whose source text is `program`, for
/// the principal of `plugins` (anonymous when it has none).
///
/// A no-op when no policy is registered.
///
/// # Errors
///
/// [`uni_common::UniError::AuthorizationDenied`] for the first request a
/// policy refuses.
pub(crate) fn authorize_locy_program(
    db: &UniInner,
    plugins: &PluginContext,
    program: &str,
    compiled: &CompiledProgram,
) -> Result<()> {
    let judge = db.judge(plugins.clone());
    if !judge.is_active() {
        return Ok(());
    }
    // The walks recurse as deep as the program's statements do.
    uni_query::deep_stack::run(stack_for_locy(program), || {
        let mut requests = Requests {
            judge: &judge,
            reads_anything: false,
            reads: NamedInText::default(),
            others: Vec::new(),
        };
        requests.add_strata(&compiled.strata);
        requests.add_commands(&compiled.commands, &[compiled])?;

        // The statements of the program run for the same principal, so a call
        // that names more than the text shows is judged when it runs.
        if requests.reads_anything {
            requests.reads.found_mut().add_operation("read");
            judge.request(
                AuthzVerb::Read,
                program,
                &requests.reads.rest_judged_as_it_runs(),
            )?;
        }
        for (verb, named) in requests.others {
            judge.request(verb, program, &named.rest_judged_as_it_runs())?;
        }
        Ok(())
    })
}

/// Authorizes `tx.apply` replaying `queries`, the statements of a
/// `DerivedFactSet`, for the principal of `plugins`, before any of them runs.
///
/// The set is plain data: it may come from another principal's session, or
/// be built by hand. So its statements are authorized where they execute, as
/// Cypher authorizes them, under the path `<locy-apply>` the replay runs them
/// with.
///
/// # Errors
///
/// [`uni_common::UniError::AuthorizationDenied`] for the first statement a
/// policy refuses.
pub(crate) fn authorize_replay(
    db: &UniInner,
    plugins: &PluginContext,
    queries: &[Query],
) -> Result<()> {
    let judge = db.judge(plugins.clone());
    queries
        .iter()
        .try_for_each(|query| judge.statement("<locy-apply>", query))
}

/// The authorization requests a program needs, gathered before any is made.
struct Requests<'a> {
    judge: &'a Judge,
    /// Whether the program evaluates anything (a rule or a reading command).
    reads_anything: bool,
    /// What the `read` request names.
    reads: NamedInText,
    /// The requests of the commands that do more than read, in program order.
    others: Vec<(AuthzVerb, NamedInText)>,
}

impl Requests<'_> {
    fn add_strata(&mut self, strata: &[Stratum]) {
        for rule in strata.iter().flat_map(|s| &s.rules) {
            self.reads_anything = true;
            for clause in &rule.clauses {
                add_clause(self.judge, &mut self.reads, clause);
            }
        }
    }

    /// Adds `commands`, compiled within `scopes` — the program that holds
    /// them, then each program enclosing it, innermost first.
    ///
    /// # Errors
    ///
    /// [`UniError::AuthorizationDenied`] for a `DERIVE` whose rules cannot be
    /// resolved ([`add_derived`]).
    fn add_commands(
        &mut self,
        commands: &[CompiledCommand],
        scopes: &[&CompiledProgram],
    ) -> Result<()> {
        for command in commands {
            match command {
                CompiledCommand::Cypher(query) => self.add_statement(query),
                CompiledCommand::DeriveCommand(derive) => {
                    // Evaluates the rule, then writes what it derives.
                    self.reads_anything = true;
                    let mut fields = NamedInText::default();
                    fields.found_mut().add_operation("read");
                    fields.found_mut().add_operation("write");
                    add_derived(
                        self.judge,
                        &mut fields,
                        scopes,
                        &derive.rule_name.to_string(),
                    )?;
                    if let Some(condition) = &derive.where_expr {
                        self.judge.add_expr(&mut fields, condition, &[]);
                    }
                    self.others.push((AuthzVerb::Write, fields));
                }
                CompiledCommand::Assume(assume) => {
                    let mutations = Query::Single(Statement {
                        clauses: assume.mutations.clone(),
                    });
                    self.add_statement(&mutations);
                    self.add_strata(&assume.body_program.strata);
                    let mut inner = vec![&assume.body_program];
                    inner.extend_from_slice(scopes);
                    self.add_commands(&assume.body_commands, &inner)?;
                }
                CompiledCommand::Calibrate(c) => {
                    self.add_labelled_rows(&c.pattern, c.where_expr.as_ref(), &c.target_expr);
                }
                CompiledCommand::Validate(v) => {
                    self.add_labelled_rows(&v.pattern, v.where_expr.as_ref(), &v.target_expr);
                }
                CompiledCommand::GoalQuery(q) => {
                    self.reads_anything = true;
                    if let Some(condition) = &q.where_expr {
                        self.judge.add_expr(&mut self.reads, condition, &[]);
                    }
                    if let Some(returned) = &q.return_clause {
                        // As the `RETURN` of a statement.
                        self.reads
                            .merge(&self.judge.fields_of(&Query::Single(Statement {
                                clauses: vec![uni_cypher::ast::Clause::Return(returned.clone())],
                            })));
                    }
                }
                CompiledCommand::Abduce(uni_cypher::locy_ast::AbduceQuery {
                    where_expr, ..
                })
                | CompiledCommand::ExplainRule(uni_cypher::locy_ast::ExplainRule {
                    where_expr,
                    ..
                }) => {
                    self.reads_anything = true;
                    if let Some(condition) = where_expr {
                        self.judge.add_expr(&mut self.reads, condition, &[]);
                    }
                }
            }
        }
        Ok(())
    }

    /// Adds a Cypher statement the program runs: into the `read` request for
    /// what it reads, and a request of its own for each other verb it needs.
    fn add_statement(&mut self, query: &Query) {
        let fields = self.judge.fields_of(query);
        for verb in self.judge.access(query).verbs() {
            if verb == AuthzVerb::Read {
                self.reads_anything = true;
                self.reads.merge(&fields);
            } else {
                self.others.push((verb, fields.clone()));
            }
        }
    }

    /// Adds the rows a `CALIBRATE` or `VALIDATE` matches.
    fn add_labelled_rows(
        &mut self,
        pattern: &uni_cypher::ast::Pattern,
        condition: Option<&Expr>,
        target: &Expr,
    ) {
        self.reads_anything = true;
        let conditions: Vec<&Expr> = condition.into_iter().collect();
        self.judge
            .add_match(&mut self.reads, pattern, &conditions, &[]);
        self.judge.add_expr(&mut self.reads, target, &{
            let mut bound = Vec::new();
            bind_pattern(&mut bound, pattern);
            bound
        });
    }
}

/// Adds what a `DERIVE` of the rule `name` touches: the patterns it and every
/// rule it reaches by `IS` match, as the `MATCH` of a Cypher write counts in
/// that write's request, and the labels, relationship types and inline
/// property keys it creates — `MERGED_WITH` for `DERIVE MERGE`.
///
/// A rule is looked up in each of `scopes` in turn.
///
/// # Errors
///
/// [`UniError::AuthorizationDenied`] when a rule cannot be resolved: a request
/// that named nothing would let a label-keyed policy allow the write.
fn add_derived(
    judge: &Judge,
    named: &mut NamedInText,
    scopes: &[&CompiledProgram],
    name: &str,
) -> Result<()> {
    let mut seen = HashSet::new();
    let mut pending = vec![name.to_owned()];
    while let Some(name) = pending.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let rule = scopes
            .iter()
            .find_map(|p| p.rule_catalog.get(&name))
            .ok_or_else(|| UniError::AuthorizationDenied {
                reason: format!("cannot authorize DERIVE: rule '{name}' is not resolvable"),
            })?;
        for clause in &rule.clauses {
            add_clause(judge, named, clause);
            for cond in &clause.where_conditions {
                if let RuleCondition::IsReference(r) = cond {
                    pending.push(r.rule_name.to_string());
                }
            }
            let fields = named.found_mut();
            match &clause.output {
                RuleOutput::Derive(DeriveClause::Patterns(patterns)) => {
                    for p in patterns {
                        for node in [&p.source, &p.target] {
                            for label in &node.labels {
                                fields.add_label(label);
                            }
                            fields.add_map_keys(node.properties.as_ref());
                        }
                        fields.add_rel_type(&p.edge.edge_type);
                        fields.add_map_keys(p.edge.properties.as_ref());
                    }
                }
                RuleOutput::Derive(DeriveClause::Merge(..)) => fields.add_rel_type("MERGED_WITH"),
                RuleOutput::Yield(_) => {}
            }
        }
    }
    Ok(())
}

/// Adds what one rule clause reads: its pattern, and what the subqueries in
/// its conditions and outputs match.
///
/// A variable a positive `IS` reference binds to a node takes the rows of a
/// rule, which is judged for itself, so an unlabelled pattern for it reads no
/// label of its own. Whether it is a node is what the compiler found the
/// rule's column to hold; a column of anything else is no such evidence.
fn add_clause(judge: &Judge, named: &mut NamedInText, clause: &CompiledClause) {
    let bound = referenced_elements(clause);
    let mut conditions: Vec<&Expr> = Vec::new();
    for condition in &clause.where_conditions {
        match condition {
            RuleCondition::IsReference(_) => {}
            RuleCondition::Expression(expr) => conditions.push(expr),
            RuleCondition::Generator(g) => conditions.extend(&g.args),
        }
    }
    judge.add_match(named, &clause.match_pattern, &conditions, &bound);

    let mut bound = bound;
    bind_pattern(&mut bound, &clause.match_pattern);
    let mut outputs: Vec<&Expr> = Vec::new();
    for along in &clause.along {
        along_exprs(&along.expr, &mut outputs);
    }
    outputs.extend(clause.fold.iter().map(|f| &f.aggregate));
    outputs.extend(clause.require.iter().chain(&clause.having));
    outputs.extend(
        clause
            .best_by
            .iter()
            .flat_map(|b| &b.items)
            .map(|i| &i.expr),
    );
    outputs.extend(
        clause
            .model_invocations
            .iter()
            .flat_map(|m| &m.feature_exprs),
    );
    if let RuleOutput::Yield(y) = &clause.output {
        outputs.extend(y.items.iter().map(|i| &i.expr));
    }
    for expr in outputs {
        judge.add_expr(named, expr, &bound);
    }
}

/// Adds the Cypher expressions inside a Locy expression.
fn along_exprs<'a>(expr: &'a LocyExpr, out: &mut Vec<&'a Expr>) {
    match expr {
        LocyExpr::PrevRef(_) => {}
        LocyExpr::Cypher(expr) => out.push(expr),
        LocyExpr::BinaryOp { left, right, .. } => {
            along_exprs(left, out);
            along_exprs(right, out);
        }
        LocyExpr::UnaryOp(_, inner) => along_exprs(inner, out),
    }
}

/// The variables the positive `IS` references of `clause` bind to nodes and
/// relationships.
fn referenced_elements(clause: &CompiledClause) -> Vec<VariableInfo> {
    let mut bound = Vec::new();
    for reference in clause.binding.plan().iter().flat_map(|plan| &plan.refs) {
        if reference.negated {
            continue;
        }
        for position in &reference.positions {
            let var_type = match position.kind {
                ColumnKind::Node => VariableType::Node,
                ColumnKind::Edge => VariableType::Edge,
                ColumnKind::Scalar => continue,
            };
            bound.push(VariableInfo::new(position.variable.clone(), var_type));
        }
    }
    bound
}
