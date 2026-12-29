// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The value of an expression for one row.
//!
//! [`eval`] walks an expression over a [`RowEnv`], which says what the names
//! in it stand for. Rule evaluation, procedure arguments, `UNWIND`, window
//! functions and declared functions each have a [`RowEnv`] and no walk of
//! their own. The write clauses walk by themselves, as they wait for storage
//! and run subqueries; they answer each node with the functions of [`node`],
//! as [`eval`] does.
//!
//! A value that exists is borrowed, never copied to be looked at.

// Rust guideline compliant

use std::borrow::Cow;
use std::collections::HashMap;

use anyhow::Result;
use uni_common::{UniError, Value};
use uni_cypher::ast::{Expr, MapProjectionItem};

use crate::expr_eval::{self, eval_binary_op, eval_in_op, eval_unary_op};

/// What the names in an expression stand for.
pub trait RowEnv {
    /// The value of the variable `name`.
    ///
    /// # Errors
    ///
    /// If there is no such variable and the row should have one.
    fn variable(&self, name: &str) -> Result<Cow<'_, Value>>;

    /// The value of the parameter `name`.
    ///
    /// # Errors
    ///
    /// If it was not supplied: a write would store the null.
    fn parameter(&self, name: &str) -> Result<Cow<'_, Value>>;

    /// `variable.property`, where the row has a column of its own for it.
    ///
    /// # Errors
    ///
    /// If the column does not decode.
    fn column(&self, _variable: &str, _property: &str) -> Result<Option<Cow<'_, Value>>> {
        Ok(None)
    }

    /// Whether an integer may stand for a node whose properties are not here,
    /// so that a property and a function of it are null and not an error.
    fn has_bare_ids(&self) -> bool {
        false
    }

    /// The name of the relationship type `id`.
    fn edge_type_name(&self, _id: u32) -> Option<String> {
        None
    }

    /// A function this place answers before the built-in ones.
    fn own_function(&self, _name: &str, _args: &[&Value]) -> Option<Result<Value>> {
        None
    }

    /// A function that is not built in.
    fn other_function(&self, _name: &str, _args: &[&Value]) -> Option<Result<Value>> {
        None
    }
}

/// An expression that needs more than a row: a pattern, a subquery, a window.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{what} cannot be evaluated here")]
pub struct Unsupported {
    what: String,
}

fn unsupported(what: &str) -> anyhow::Error {
    anyhow::Error::new(Unsupported {
        what: what.to_owned(),
    })
}

/// A parameter nobody supplied, as a typed error.
#[must_use]
pub fn missing_parameter(name: &str) -> anyhow::Error {
    anyhow::Error::new(UniError::ParameterMissing {
        names: vec![name.to_owned()],
    })
}

/// A loop variable of a comprehension, a quantifier or `reduce`.
///
/// It is linked to those around it: a copy of the row for each element would
/// copy all of the row.
struct Local<'a> {
    name: &'a str,
    value: &'a Value,
    outer: Option<&'a Local<'a>>,
}

/// The loop variables, innermost first, and then the row.
#[derive(Clone, Copy)]
struct Scope<'a> {
    env: &'a (dyn RowEnv + 'a),
    local: Option<&'a Local<'a>>,
}

impl<'a> Scope<'a> {
    fn bind(&self, name: &'a str, value: &'a Value) -> Local<'a> {
        Local {
            name,
            value,
            outer: self.local,
        }
    }

    fn with<'b>(&self, local: &'b Local<'b>) -> Scope<'b>
    where
        'a: 'b,
    {
        Scope {
            env: self.env,
            local: Some(local),
        }
    }

    fn local(&self, name: &str) -> Option<&'a Value> {
        std::iter::successors(self.local, |local| local.outer)
            .find(|local| local.name == name)
            .map(|local| local.value)
    }

    fn variable(&self, name: &str) -> Result<Cow<'a, Value>> {
        match self.local(name) {
            Some(value) => Ok(Cow::Borrowed(value)),
            None => self.env.variable(name),
        }
    }
}

/// The value of `expr` for the row of `env`, borrowed where it exists.
///
/// # Examples
///
/// ```
/// use std::borrow::Cow;
/// use uni_common::Value;
/// use uni_query_functions::row_eval::{RowEnv, eval, missing_parameter};
///
/// struct Answer(Value);
///
/// impl RowEnv for Answer {
///     fn variable(&self, _: &str) -> anyhow::Result<Cow<'_, Value>> {
///         Ok(Cow::Borrowed(&self.0))
///     }
///     fn parameter(&self, name: &str) -> anyhow::Result<Cow<'_, Value>> {
///         Err(missing_parameter(name))
///     }
/// }
///
/// let expr = uni_cypher::parse_expression("size([x IN [1, 2] | x + n])")?;
/// assert_eq!(*eval(&expr, &Answer(Value::Int(1)))?, Value::Int(2));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Errors
///
/// Those of the operators and functions in `expr`, those of `env`, and
/// [`Unsupported`] for an expression that needs more than a row.
pub fn eval<'a>(expr: &'a Expr, env: &'a (dyn RowEnv + 'a)) -> Result<Cow<'a, Value>> {
    walk(expr, Scope { env, local: None })
}

#[deny(clippy::wildcard_enum_match_arm)]
fn walk<'a>(expr: &'a Expr, scope: Scope<'a>) -> Result<Cow<'a, Value>> {
    let made = |value: Value| Ok(Cow::Owned(value));
    match expr {
        Expr::Literal(literal) => made(literal.to_value()),
        Expr::Variable(name) => scope.variable(name),
        Expr::Parameter(name) => scope.env.parameter(name),
        Expr::Property(base, name) => {
            if let Expr::Variable(variable) = &**base
                && scope.local(variable).is_none()
                && let Some(value) = scope.env.column(variable, name)?
            {
                return Ok(value);
            }
            let base = walk(base, scope)?;
            if matches!(&*base, Value::Int(_)) && scope.env.has_bare_ids() {
                return made(Value::Null);
            }
            Ok(node::property(&base, name)?.unwrap_or(Cow::Owned(Value::Null)))
        }
        Expr::ArrayIndex { array, index } => {
            let container = walk(array, scope)?;
            let index = walk(index, scope)?;
            Ok(node::index(&container, &index)?.unwrap_or(Cow::Owned(Value::Null)))
        }
        Expr::ArraySlice { array, start, end } => {
            let container = walk(array, scope)?;
            let bound =
                |bound: &'a Option<Box<Expr>>| bound.as_deref().map(|e| walk(e, scope)).transpose();
            let (start, end) = (bound(start)?, bound(end)?);
            made(node::slice(&container, start.as_deref(), end.as_deref())?)
        }
        Expr::List(items) => made(Value::List(
            items
                .iter()
                .map(|item| walk(item, scope).map(Cow::into_owned))
                .collect::<Result<_>>()?,
        )),
        Expr::Map(entries) => made(Value::Map(
            entries
                .iter()
                .map(|(key, value)| Ok((key.clone(), walk(value, scope)?.into_owned())))
                .collect::<Result<_>>()?,
        )),
        Expr::BinaryOp { left, op, right } => {
            node::check_operands(*op, left, right)?;
            let l = walk(left, scope)?;
            if let Some(decided) = node::decided(*op, &l) {
                return made(decided);
            }
            made(eval_binary_op(&l, op, &*walk(right, scope)?)?)
        }
        Expr::UnaryOp { op, expr } => {
            node::check_operand(*op, expr)?;
            made(eval_unary_op(op, &*walk(expr, scope)?)?)
        }
        Expr::IsNull(expr) => made(Value::Bool(walk(expr, scope)?.is_null())),
        Expr::IsNotNull(expr) => made(Value::Bool(!walk(expr, scope)?.is_null())),
        Expr::In { expr, list } => {
            let item = walk(expr, scope)?;
            made(eval_in_op(&item, &*walk(list, scope)?)?)
        }
        Expr::Case {
            expr,
            when_then,
            else_expr,
        } => {
            let operand = expr.as_deref().map(|e| walk(e, scope)).transpose()?;
            for (when, then) in when_then {
                if node::is_chosen(operand.as_deref(), &*walk(when, scope)?)? {
                    return walk(then, scope);
                }
            }
            else_expr
                .as_deref()
                .map_or(made(Value::Null), |e| walk(e, scope))
        }
        Expr::FunctionCall {
            name,
            args,
            distinct: _,
            window_spec,
        } => {
            if window_spec.is_some() {
                return Err(unsupported(&format!("the window function {name}()")));
            }
            call(name, args, scope)
        }
        Expr::Quantifier {
            quantifier,
            variable,
            list,
            predicate,
        } => {
            let list = walk(list, scope)?;
            let Some(items) = node::elements(&list, "a quantifier")? else {
                return made(Value::Null);
            };
            let mut tally = node::Tally::default();
            for item in items.iter() {
                let local = scope.bind(variable, item);
                tally.add(&*walk(predicate, scope.with(&local))?)?;
                if let Some(decided) = tally.decided(*quantifier) {
                    return made(Value::Bool(decided));
                }
            }
            made(tally.answer(*quantifier))
        }
        Expr::ListComprehension {
            variable,
            list,
            where_clause,
            map_expr,
        } => {
            let list = walk(list, scope)?;
            let Some(items) = node::elements(&list, "a list comprehension")? else {
                return made(Value::Null);
            };
            let mut results = Vec::new();
            for item in items.iter() {
                let local = scope.bind(variable, item);
                let inner = scope.with(&local);
                if let Some(condition) = where_clause
                    && !node::holds(&*walk(condition, inner)?)?
                {
                    continue;
                }
                results.push(walk(map_expr, inner)?.into_owned());
            }
            made(Value::List(results))
        }
        Expr::Reduce {
            accumulator,
            init,
            variable,
            list,
            expr,
        } => {
            let mut total = walk(init, scope)?.into_owned();
            let list = walk(list, scope)?;
            let Some(items) = node::elements(&list, "reduce()")? else {
                return made(Value::Null);
            };
            for (step, item) in items.iter().enumerate() {
                node::check_step(step, &total)?;
                let next = {
                    let total = scope.bind(accumulator, &total);
                    let scope = scope.with(&total);
                    let element = scope.bind(variable, item);
                    walk(expr, scope.with(&element))?.into_owned()
                };
                total = next;
            }
            made(total)
        }
        Expr::MapProjection { base, items } => {
            let base = walk(base, scope)?;
            if node::is_absent(&base) {
                return made(Value::Null);
            }
            let mut map = HashMap::new();
            for item in items {
                match item {
                    MapProjectionItem::Property(name) => {
                        let value = node::property(&base, name)?;
                        map.insert(name.clone(), value.map_or(Value::Null, Cow::into_owned));
                    }
                    MapProjectionItem::AllProperties => map.extend(node::properties(&base)?),
                    MapProjectionItem::LiteralEntry(key, value) => {
                        map.insert(key.clone(), walk(value, scope)?.into_owned());
                    }
                    MapProjectionItem::Variable(name) => {
                        map.insert(name.clone(), scope.variable(name)?.into_owned());
                    }
                }
            }
            made(Value::Map(map))
        }
        Expr::LabelCheck { expr, labels } => {
            let entity = walk(expr, scope)?;
            made(node::has_labels(&entity, labels, |id| {
                scope.env.edge_type_name(id)
            }))
        }
        Expr::Wildcard => Err(unsupported("`*`")),
        Expr::Exists { .. } => Err(unsupported("EXISTS")),
        Expr::CountSubquery(_) => Err(unsupported("a COUNT subquery")),
        Expr::CollectSubquery(_) => Err(unsupported("a COLLECT subquery")),
        Expr::PatternComprehension { .. } => Err(unsupported("a pattern comprehension")),
        Expr::ValidAt { .. } => Err(unsupported("VALID_AT")),
        Expr::IsUnique(_) => Err(unsupported("IS UNIQUE")),
    }
}

fn call<'a>(name: &'a str, args: &'a [Expr], scope: Scope<'a>) -> Result<Cow<'a, Value>> {
    crate::functions::check_arity(name, args.len())?;
    // The arguments after the first known one are not evaluated.
    if name.eq_ignore_ascii_case("coalesce") {
        for arg in args {
            let value = walk(arg, scope)?;
            if !value.is_null() {
                return Ok(value);
            }
        }
        return Ok(Cow::Owned(Value::Null));
    }
    let args = args
        .iter()
        .map(|arg| walk(arg, scope))
        .collect::<Result<Vec<_>>>()?;
    let args: Vec<&Value> = args.iter().map(|arg| &**arg).collect();
    if let [Value::Int(_)] = args[..]
        && scope.env.has_bare_ids()
        && crate::functions::is_of_an_element(name)
    {
        return Ok(Cow::Owned(Value::Null));
    }
    if let Some(answer) = scope.env.own_function(name, &args) {
        return answer.map(Cow::Owned);
    }
    if let Some(type_name) = node::type_by_id(name, &args, |id| scope.env.edge_type_name(id)) {
        return Ok(Cow::Owned(type_name));
    }
    let other = |name: &str, args: &[&Value]| scope.env.other_function(name, args);
    expr_eval::eval_scalar_function_with(name, &args, None, &other).map(Cow::Owned)
}

/// The value of one node of an expression, given those of its children.
pub mod node {
    use std::borrow::Cow;
    use std::collections::HashMap;

    use anyhow::{Result, anyhow, bail};
    use uni_common::core::id::Vid;
    use uni_common::core::schema::is_reserved_property_name;
    use uni_common::semantics::{self, NotBoolean};
    use uni_common::value::{EdgeTypeRef, entity_property_container, is_absent_entity_map};
    use uni_common::{TemporalValue, Value, statement_limits};
    use uni_cypher::ast::{BinaryOp, CypherLiteral, Expr, Quantifier, UnaryOp};

    use crate::datetime::{
        eval_duration_accessor, eval_temporal_accessor, eval_temporal_accessor_value,
        is_duration_accessor, is_duration_string, is_temporal_accessor, is_temporal_string,
    };

    /// The part of `whole` that `pick` selects, borrowed if `whole` is.
    fn part<'a>(
        whole: &Cow<'a, Value>,
        pick: impl for<'v> FnOnce(&'v Value) -> Option<&'v Value>,
    ) -> Option<Cow<'a, Value>> {
        match whole {
            Cow::Borrowed(value) => pick(value).map(Cow::Borrowed),
            Cow::Owned(value) => pick(value).cloned().map(Cow::Owned),
        }
    }

    /// The property `name` that `value` carries.
    fn own_property<'v>(value: &'v Value, name: &str) -> Option<&'v Value> {
        match value {
            Value::Node(node) => node.properties.get(name),
            Value::Edge(edge) => edge.properties.get(name),
            Value::Map(map) => map.get(name),
            _ => None,
        }
    }

    /// The field `name` that `entity` has as a node or a relationship, under
    /// the names a read answers to.
    fn system_field(entity: &Value, name: &str) -> Option<Value> {
        let id = |id: u64| Value::Int(id as i64);
        match entity {
            Value::Node(node) => match name {
                "_vid" | "_id" => Some(id(node.vid.as_u64())),
                "_labels" => Some(Value::List(
                    node.labels.iter().cloned().map(Value::String).collect(),
                )),
                _ => None,
            },
            Value::Edge(edge) => match name {
                "_eid" | "_id" => Some(id(edge.eid.as_u64())),
                "_type" | "_type_name" => Some(Value::String(edge.edge_type.clone())),
                "_src" | "_src_vid" => Some(id(edge.src.as_u64())),
                "_dst" | "_dst_vid" => Some(id(edge.dst.as_u64())),
                _ => None,
            },
            _ => None,
        }
    }

    /// `base.name`; `None` if `base` is a node or a relationship that does not
    /// carry the property. Storage may have it.
    ///
    /// # Errors
    ///
    /// If a value of the type of `base` has no properties.
    pub fn property<'a>(base: &Cow<'a, Value>, name: &str) -> Result<Option<Cow<'a, Value>>> {
        if let Some(field) = system_field(base, name) {
            return Ok(Some(Cow::Owned(field)));
        }
        if let Some(value) = part(base, |value| own_property(value, name)) {
            return Ok(Some(value));
        }
        let component = match &**base {
            Value::Node(_) | Value::Edge(_) => return Ok(None),
            // A map is the value its writer gave it: a key it lacks is null,
            // whatever its other keys spell.
            Value::Map(_) | Value::Null => Value::Null,
            Value::Temporal(TemporalValue::Duration { .. }) if is_duration_accessor(name) => {
                eval_duration_accessor(&base.to_string(), name)?
            }
            Value::Temporal(time)
                if !matches!(time, TemporalValue::Duration { .. })
                    && is_temporal_accessor(name) =>
            {
                eval_temporal_accessor_value(base, name)?
            }
            // A time stored as text.
            Value::String(s) if is_temporal_string(s) && is_temporal_accessor(name) => {
                eval_temporal_accessor(s, name)?
            }
            Value::String(s) if is_duration_string(s) && is_duration_accessor(name) => {
                eval_duration_accessor(s, name)?
            }
            other => bail!("Cannot access property '{name}' on {other:?}"),
        };
        Ok(Some(Cow::Owned(component)))
    }

    /// `container[index]`; `None` as [`property`].
    ///
    /// # Errors
    ///
    /// If `container` has no elements, and if `index` is not of the type its
    /// elements are found by.
    pub fn index<'a>(container: &Cow<'a, Value>, index: &Value) -> Result<Option<Cow<'a, Value>>> {
        let null = Ok(Some(Cow::Owned(Value::Null)));
        match &**container {
            Value::List(items) => Ok(match element(items.len(), index)? {
                Some(at) => part(container, |v| v.as_array()?.get(at)),
                None => Some(Cow::Owned(Value::Null)),
            }),
            // It indexes like the list of floats it was written as.
            Value::Vector(items) => Ok(Some(Cow::Owned(
                element(items.len(), index)?
                    .map_or(Value::Null, |at| Value::Float(f64::from(items[at]))),
            ))),
            Value::Null => null,
            Value::Map(_) | Value::Node(_) | Value::Edge(_) => match index {
                Value::Null => null,
                Value::String(name) => property(container, name),
                other => {
                    let kind = match &**container {
                        Value::Node(_) => "Node",
                        Value::Edge(_) => "Relationship",
                        _ => "Map",
                    };
                    bail!("TypeError: {kind} index must be a string, got: {other:?}")
                }
            },
            other => Err(anyhow!(
                "TypeError: InvalidArgumentType - cannot index into {other:?}"
            )),
        }
    }

    /// Where the element `index` of `len` is; `None` if there is none.
    fn element(len: usize, index: &Value) -> Result<Option<usize>> {
        match index {
            Value::Null => Ok(None),
            Value::Int(i) => {
                let at = if *i < 0 { len as i64 + i } else { *i };
                Ok(usize::try_from(at).ok().filter(|at| *at < len))
            }
            other => Err(anyhow!(
                "TypeError: InvalidArgumentType - list index must be an integer, got: {other:?}"
            )),
        }
    }

    /// `container[start..end]`. A bound that is null makes it null.
    ///
    /// # Errors
    ///
    /// If `container` is no list, and for a bound that is no integer.
    pub fn slice(container: &Value, start: Option<&Value>, end: Option<&Value>) -> Result<Value> {
        let Some(items) = elements(container, "a slice")? else {
            return Ok(Value::Null);
        };
        let len = items.len();
        let bound = |bound: Option<&Value>, open: usize| match bound {
            None => Ok(Some(open)),
            Some(Value::Null) => Ok(None),
            Some(Value::Int(i)) if *i < 0 => {
                let back = usize::try_from(i.unsigned_abs()).unwrap_or(usize::MAX);
                Ok(Some(len.saturating_sub(back)))
            }
            Some(Value::Int(i)) => Ok(Some(usize::try_from(*i).unwrap_or(usize::MAX).min(len))),
            Some(other) => Err(anyhow!(
                "TypeError: a list slice bound must be an integer, got {other:?}"
            )),
        };
        let (Some(start), Some(end)) = (bound(start, 0)?, bound(end, len)?) else {
            return Ok(Value::Null);
        };
        Ok(Value::List(
            items.get(start..end).unwrap_or_default().to_vec(),
        ))
    }

    /// Whether `value` is null, or stands for an entity an `OPTIONAL MATCH` did
    /// not find: a map of an entity's fields with a null id.
    #[must_use]
    pub fn is_absent(value: &Value) -> bool {
        match value {
            Value::Null => true,
            Value::Map(map) => is_absent_entity_map(map),
            _ => false,
        }
    }

    /// The node that `relationship` starts at, if `start`, or ends at; `None`
    /// for null.
    ///
    /// # Errors
    ///
    /// For a value that is no relationship, or one that does not say.
    pub fn endpoint(relationship: &Value, start: bool) -> Result<Option<Vid>> {
        if is_absent(relationship) {
            return Ok(None);
        }
        let function = if start { "startNode" } else { "endNode" };
        let Some((source, target)) = relationship.edge_endpoints() else {
            bail!(
                "TypeError: InvalidArgumentValue - {function}() requires a relationship \
                 argument, got {}",
                relationship.type_name()
            );
        };
        match if start { source } else { target } {
            Some(vid) => Ok(Some(vid)),
            None => bail!("{function}(): the relationship was read without its nodes"),
        }
    }

    /// The elements of a list, or of a vector; `None` for null.
    ///
    /// # Errors
    ///
    /// If `list` is anything else; `of` says what asked.
    pub fn elements<'v>(list: &'v Value, of: &str) -> Result<Option<Cow<'v, [Value]>>> {
        match list {
            Value::List(items) => Ok(Some(Cow::Borrowed(items.as_slice()))),
            Value::Vector(items) => Ok(Some(
                items.iter().map(|x| Value::Float(f64::from(*x))).collect(),
            )),
            Value::Null => Ok(None),
            other => Err(anyhow!(
                "TypeError: InvalidArgumentType - {of} takes a list, got {}",
                other.type_name()
            )),
        }
    }

    /// Whether a condition keeps its row or element: null does not.
    ///
    /// # Errors
    ///
    /// For a value that is neither a boolean nor null.
    pub fn holds(condition: &Value) -> Result<bool, NotBoolean> {
        Ok(semantics::truth(condition)? == Some(true))
    }

    /// Whether `when` chooses its branch of a `CASE`: by being equal to the
    /// operand, or by being true if there is none.
    ///
    /// # Errors
    ///
    /// For a condition that is neither a boolean nor null.
    pub fn is_chosen(operand: Option<&Value>, when: &Value) -> Result<bool, NotBoolean> {
        match operand {
            Some(operand) => Ok(semantics::equals(operand, when) == Some(true)),
            None => holds(when),
        }
    }

    /// Whether `expr` is a number, string, list or map literal, which
    /// openCypher refuses as an operand of `AND`, `OR`, `XOR` and `NOT`
    /// whatever the other operand is (TCK Boolean1 to Boolean4).
    #[must_use]
    pub fn is_non_boolean_literal(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Literal(
                CypherLiteral::Integer(_) | CypherLiteral::Float(_) | CypherLiteral::String(_)
            ) | Expr::List(_)
                | Expr::Map(_)
        )
    }

    pub(super) fn check_operands(op: BinaryOp, left: &Expr, right: &Expr) -> Result<()> {
        if matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::Xor)
            && (is_non_boolean_literal(left) || is_non_boolean_literal(right))
        {
            bail!("SyntaxError: InvalidArgumentType - {op} requires boolean arguments");
        }
        Ok(())
    }

    pub(super) fn check_operand(op: UnaryOp, operand: &Expr) -> Result<()> {
        if op == UnaryOp::Not && is_non_boolean_literal(operand) {
            bail!("SyntaxError: InvalidArgumentType - NOT requires a boolean argument");
        }
        Ok(())
    }

    /// The value of `left op _`, where `left` alone decides it.
    #[must_use]
    pub fn decided(op: BinaryOp, left: &Value) -> Option<Value> {
        match (op, left) {
            (BinaryOp::And, Value::Bool(false)) | (BinaryOp::Or, Value::Bool(true)) => {
                Some(left.clone())
            }
            _ => None,
        }
    }

    /// The elements a quantifier's predicate was true, false and null for.
    #[derive(Debug, Default, Clone, Copy)]
    pub struct Tally {
        yes: usize,
        no: usize,
        unknown: usize,
    }

    impl Tally {
        /// Counts an element, given the predicate's value for it.
        ///
        /// # Errors
        ///
        /// For a value that is neither a boolean nor null.
        pub fn add(&mut self, predicate: &Value) -> Result<(), NotBoolean> {
            match semantics::truth(predicate)? {
                Some(true) => self.yes += 1,
                Some(false) => self.no += 1,
                None => self.unknown += 1,
            }
            Ok(())
        }

        /// The answer, if no further element can change it.
        #[must_use]
        pub fn decided(&self, quantifier: Quantifier) -> Option<bool> {
            match quantifier {
                Quantifier::Any => (self.yes > 0).then_some(true),
                Quantifier::All => (self.no > 0).then_some(false),
                Quantifier::None => (self.yes > 0).then_some(false),
                Quantifier::Single => (self.yes > 1).then_some(false),
            }
        }

        /// The answer once every element is counted: null where an element
        /// that is null could have changed it (TCK Quantifier1 to 4).
        #[must_use]
        pub fn answer(&self, quantifier: Quantifier) -> Value {
            if let Some(decided) = self.decided(quantifier) {
                return Value::Bool(decided);
            }
            if self.unknown > 0 {
                return Value::Null;
            }
            Value::Bool(match quantifier {
                Quantifier::Any => false,
                Quantifier::All | Quantifier::None => true,
                Quantifier::Single => self.yes == 1,
            })
        }
    }

    /// Called before each step of a `reduce`, whose value so far is `total`.
    ///
    /// # Errors
    ///
    /// If the statement is out of time, and if `total` is nested too deep. The
    /// second walks all of it, so not at every step.
    pub fn check_step(step: usize, total: &Value) -> Result<()> {
        statement_limits::check()?;
        if step % 64 == 63 {
            total.check_depth()?;
        }
        Ok(())
    }

    /// The properties `base{.*}` selects: none of a null.
    ///
    /// # Errors
    ///
    /// If a value of the type of `base` has no properties.
    pub fn properties(base: &Value) -> Result<HashMap<String, Value>> {
        let properties = match base {
            // An entity's own map of them round-trips raw `Bytes`, which its
            // columns beside it do not.
            Value::Map(map) => entity_property_container(map).unwrap_or(map),
            Value::Node(node) => &node.properties,
            Value::Edge(edge) => &edge.properties,
            Value::Null => return Ok(HashMap::new()),
            other => bail!(
                "TypeError: InvalidArgumentType - a map projection takes a map, a node or a relationship, got {}",
                other.type_name()
            ),
        };
        Ok(properties
            .iter()
            .filter(|(name, _)| !is_reserved_property_name(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect())
    }

    /// `entity:A:B`: whether a node has all of `labels`, or a relationship the
    /// one type. A type may be carried by its id, which `type_name` names.
    pub fn has_labels(
        entity: &Value,
        labels: &[String],
        type_name: impl FnOnce(u32) -> Option<String>,
    ) -> Value {
        if is_absent(entity) {
            return Value::Null;
        }
        if let Some(own) = entity.entity_labels() {
            return Value::Bool(labels.iter().all(|label| own.contains(label)));
        }
        let name = match entity.edge_type_ref() {
            Some(EdgeTypeRef::Name(name)) => Some(name),
            Some(EdgeTypeRef::Id(id)) => type_name(id),
            None => None,
        };
        // A relationship has exactly one type.
        Value::Bool(match (name, labels) {
            (Some(name), [label]) => name == *label,
            _ => false,
        })
    }

    /// `type(r)` for a relationship that carries its type's id.
    pub fn type_by_id(
        function: &str,
        args: &[&Value],
        type_name: impl FnOnce(u32) -> Option<String>,
    ) -> Option<Value> {
        let [relationship] = args else { return None };
        if !function.eq_ignore_ascii_case("type") {
            return None;
        }
        match relationship.edge_type_ref()? {
            EdgeTypeRef::Name(_) => None,
            EdgeTypeRef::Id(id) => type_name(id).map(Value::String),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;

    /// `x` is 1, `t` is a text, `u` is unknown, `n` a node with `p` = 3.
    struct Row;

    impl RowEnv for Row {
        fn variable(&self, name: &str) -> Result<Cow<'_, Value>> {
            Ok(Cow::Owned(match name {
                "x" => Value::Int(1),
                "t" => Value::String("true".into()),
                "u" => Value::Null,
                "least" => Value::Int(i64::MIN),
                "v" => Value::Vector(vec![1.0, 2.0]),
                "n" => Value::Node(uni_common::Node {
                    vid: uni_common::core::id::Vid::new(7),
                    labels: vec!["A".into()],
                    properties: HashMap::from([("p".to_owned(), Value::Int(3))]),
                }),
                _ => bail!("no variable {name}"),
            }))
        }
        fn parameter(&self, name: &str) -> Result<Cow<'_, Value>> {
            Err(missing_parameter(name))
        }
        fn column(&self, variable: &str, property: &str) -> Result<Option<Cow<'_, Value>>> {
            Ok((variable == "x" && property == "own").then_some(Cow::Owned(Value::Int(9))))
        }
    }

    fn value(text: &str) -> Result<Value> {
        let expr = uni_cypher::parse_expression(text).unwrap();
        eval(&expr, &Row).map(Cow::into_owned)
    }

    #[track_caller]
    fn equal(text: &str, want: &str) {
        assert_eq!(value(text).unwrap(), value(want).unwrap(), "{text}");
    }

    #[test]
    fn a_condition_is_a_boolean_or_null() {
        for text in [
            "CASE WHEN t THEN 1 END",
            "CASE WHEN x THEN 1 END",
            "[y IN [1] WHERE t | y]",
            "any(y IN [1] WHERE t)",
            "t AND true",
            "t OR false",
            "t XOR true",
            "NOT t",
            "false AND 'text'",
        ] {
            assert!(value(text).is_err(), "{text}");
        }
        equal("CASE WHEN u THEN 1 ELSE 2 END", "2");
        equal("[y IN [1] WHERE u | y]", "[]");
        equal("false AND t", "false");
    }

    #[test]
    fn a_simple_case_compares_as_equals_does() {
        equal("CASE 1 WHEN 1.0 THEN 'one' END", "'one'");
        equal("CASE u WHEN null THEN 'null' ELSE 'other' END", "'other'");
        equal("CASE [1, null] WHEN [1, null] THEN 1 ELSE 2 END", "2");
    }

    #[test]
    fn a_quantifier_has_three_answers() {
        for (text, want) in [
            ("any(y IN [1, null] WHERE y = 1)", "true"),
            ("any(y IN [2, null] WHERE y = 1)", "null"),
            ("any(y IN [] WHERE y = 1)", "false"),
            ("all(y IN [2, null] WHERE y = 1)", "false"),
            ("all(y IN [1, null] WHERE y = 1)", "null"),
            ("all(y IN [] WHERE y = 1)", "true"),
            ("none(y IN [1, null] WHERE y = 1)", "false"),
            ("none(y IN [2, null] WHERE y = 1)", "null"),
            ("single(y IN [1, 1, null] WHERE y = 1)", "false"),
            ("single(y IN [1, null] WHERE y = 1)", "null"),
            ("single(y IN [1, 2] WHERE y = 1)", "true"),
            ("single(y IN u WHERE y = 1)", "null"),
        ] {
            equal(text, want);
        }
    }

    #[test]
    fn a_part_of_a_list_is_found_by_an_integer() {
        equal("[1, 2, 3][-1]", "3");
        equal("[1, 2, 3][-4]", "null");
        equal("[1, 2, 3][u]", "null");
        equal("[1, 2, 3][1..]", "[2, 3]");
        equal("[1, 2, 3][-2..-1]", "[2]");
        equal("[1, 2, 3][2..1]", "[]");
        equal("[1, 2, 3][least .. 9]", "[1, 2, 3]");
        equal("[1, 2, 3][u..]", "null");
        equal("v[1]", "2.0");
        equal("v[0..1]", "[1.0]");
        for text in ["[1][1.0]", "[1]['0']", "[1][0..'1']", "x[0]", "{a: 1}[0]"] {
            assert!(value(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_property_is_of_something_that_has_properties() {
        equal("n.p", "3");
        equal("n['p']", "3");
        equal("n.q", "null");
        equal("n._vid", "7");
        equal("{a: 1}.b", "null");
        equal("u.p", "null");
        equal("x.own", "9");
        equal("[x IN [{own: 4}] | x.own][0]", "4");
        equal("date('2026-12-24').year", "2026");
        assert!(value("x.p").is_err());
        assert!(value("date('2026-12-24').p").is_err());
    }

    #[test]
    fn a_loop_variable_hides_the_row() {
        equal("[x IN [5] | x + 1]", "[6]");
        equal("reduce(s = 0, y IN [1, 2, 3] | s + y * x)", "6");
        equal("reduce(s = 0, y IN u | s + y)", "null");
        equal("[y IN [1, 2] | [z IN [10] | z + y][0]]", "[11, 12]");
    }

    #[test]
    fn a_projection_answers_for_each_name() {
        equal("n{.p, .q, x, two: 2}", "{p: 3, q: null, x: 1, two: 2}");
        equal("n{.*}", "{p: 3}");
        assert!(value("x{.*}").is_err());
    }

    #[test]
    fn labels_are_checked_on_a_node() {
        equal("n:A", "true");
        equal("n:A:B", "false");
        equal("u:A", "null");
    }

    #[test]
    fn a_path_is_no_map() {
        for function in ["nodes", "relationships", "length", "size"] {
            assert!(value(&format!("{function}({{nodes: []}})")).is_err());
            equal(&format!("{function}(u)"), "null");
        }
    }

    #[test]
    fn a_call_is_refused_for_its_name_or_its_arguments() {
        for text in [
            "md5('a')",
            "repeat('a', 2)",
            "size()",
            "left('a')",
            "count(x)",
        ] {
            assert!(value(text).is_err(), "{text}");
        }
        equal("coalesce(u, 1, 1 / 0)", "1");
        equal("abs(-2)", "2");
    }

    #[test]
    fn an_overflow_is_an_error() {
        for text in ["-least", "least - 1", "abs(least)"] {
            assert!(value(text).is_err(), "{text}");
        }
    }

    #[test]
    fn what_needs_more_than_a_row_is_refused_by_type() {
        let err = value("COUNT { MATCH (m) RETURN m }").unwrap_err();
        assert!(err.is::<Unsupported>(), "{err}");
        let err = value("$missing").unwrap_err();
        assert!(matches!(
            err.downcast_ref::<UniError>(),
            Some(UniError::ParameterMissing { .. })
        ));
    }
}
