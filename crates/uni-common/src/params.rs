// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Query parameters that are cheap to hand on.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use crate::{UniError, Value};

/// [`Params::check_depth`] for parameters held in some other form.
///
/// # Errors
///
/// [`UniError::InvalidArgument`] naming the parameter.
pub fn check_param_depth<'a, N: std::fmt::Display>(
    params: impl IntoIterator<Item = (N, &'a Value)>,
) -> Result<(), UniError> {
    for (name, value) in params {
        value.check_depth().map_err(|e| match e {
            UniError::InvalidArgument { message, .. } => UniError::InvalidArgument {
                arg: format!("${name}"),
                message,
            },
            other => other,
        })?;
    }
    Ok(())
}

/// The parameters of a statement, shared by everything that runs on its behalf.
///
/// A statement's plan nodes, sub-plans and per-row evaluations each keep the
/// parameters. As a `HashMap<String, Value>` every one of them copied every
/// value, so a long `$rows` was copied once per plan node and once per outer
/// row of a subquery (#370). A clone of `Params` copies a pointer, and
/// [`Params::insert`] copies the name table but never another value.
///
/// # Examples
///
/// ```
/// use uni_common::{Params, Value};
///
/// let outer: Params = [("rows".to_string(), Value::List(vec![Value::Int(1)]))].into();
/// let mut inner = outer.clone();
/// inner.insert("i", Value::Int(7));
/// assert_eq!(inner.get("i"), Some(&Value::Int(7)));
/// assert_eq!(outer.get("i"), None);
/// assert!(std::ptr::eq(outer.get("rows").unwrap(), inner.get("rows").unwrap()));
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Params(Arc<HashMap<String, Arc<Value>>>);

impl Params {
    /// No parameters.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The value bound to `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.0.get(name).map(|value| &**value)
    }

    /// Whether `name` is bound.
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    /// Binds `name`, replacing what it was bound to. Clones made earlier keep
    /// their own binding.
    pub fn insert(&mut self, name: impl Into<String>, value: Value) {
        Arc::make_mut(&mut self.0).insert(name.into(), Arc::new(value));
    }

    /// Binds everything `other` binds, sharing its values.
    pub fn extend_shared(&mut self, other: &Params) {
        if other.is_empty() {
            return;
        }
        Arc::make_mut(&mut self.0).extend(other.0.iter().map(|(k, v)| (k.clone(), v.clone())));
    }

    /// Keeps the bindings whose name `keep` accepts, sharing their values.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::{Params, Value};
    ///
    /// let outer: Params = [("n.g".to_string(), Value::Int(1))].into();
    /// let mut inner = outer.clone();
    /// inner.retain(|name| !name.starts_with("n."));
    /// assert!(inner.is_empty());
    /// assert_eq!(outer.get("n.g"), Some(&Value::Int(1)));
    /// ```
    pub fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        if self.0.keys().any(|name| !keep(name)) {
            Arc::make_mut(&mut self.0).retain(|name, _| keep(name));
        }
    }

    /// Refuses a value nested past [`MAX_VALUE_DEPTH`](crate::MAX_VALUE_DEPTH).
    ///
    /// # Errors
    ///
    /// [`UniError::InvalidArgument`] naming the parameter.
    pub fn check_depth(&self) -> Result<(), UniError> {
        check_param_depth(self.iter())
    }

    /// The names bound, in no particular order.
    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// The bindings, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Value)> {
        self.0.iter().map(|(name, value)| (name, &**value))
    }

    /// How many names are bound.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no name is bound.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The bindings as an owned map: a copy of every value.
    #[must_use]
    pub fn to_map(&self) -> HashMap<String, Value> {
        self.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

impl Extend<(String, Value)> for Params {
    fn extend<I: IntoIterator<Item = (String, Value)>>(&mut self, bindings: I) {
        let mut bindings = bindings.into_iter().peekable();
        if bindings.peek().is_some() {
            Arc::make_mut(&mut self.0).extend(bindings.map(|(k, v)| (k, Arc::new(v))));
        }
    }
}

impl FromIterator<(String, Value)> for Params {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(bindings: I) -> Self {
        let mut params = Self::new();
        params.extend(bindings);
        params
    }
}

/// The parameters a caller of the API binds.
///
/// A node, relationship or path among them becomes the map of its fields
/// ([`Value::detached`]): the caller made the value, or kept it from an
/// earlier result, so it says nothing about what the graph holds now or what
/// the caller may touch. Values the engine passes on itself go through
/// [`Extend`] and [`FromIterator`], which keep them as they are.
impl From<HashMap<String, Value>> for Params {
    fn from(bindings: HashMap<String, Value>) -> Self {
        bindings
            .into_iter()
            .map(|(name, value)| (name, value.detached()))
            .collect()
    }
}

impl<const N: usize> From<[(String, Value); N]> for Params {
    fn from(bindings: [(String, Value); N]) -> Self {
        bindings.into_iter().collect()
    }
}
