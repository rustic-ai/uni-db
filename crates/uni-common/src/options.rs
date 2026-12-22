// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Strict option-map reading: every key is consumed by name or refused.
//!
//! Procedures, DDL `OPTIONS {..}` clauses, `WITH {..}` clauses and Python
//! keyword dictionaries hand the engine an open map of options. Reading one
//! with `map.get("k")` drops every key nobody asked for, turns a value of the
//! wrong type into "absent" (and so into the default), and sends an unknown
//! enum value down a `_ =>` default arm. Each of those accepts an input and
//! then ignores it.
//!
//! [`OptionMap`] replaces that pattern. Each `take*` call consumes one key,
//! converts it strictly (no lossy coercion, no fallback to a default on a type
//! error) and records the key as accepted. [`OptionMap::finish`] then refuses
//! every key that was not taken, naming it and listing the keys that were
//! accepted on the path the parser actually ran. Because the accepted list is
//! the set of keys read, it cannot drift from the readers, and a key that is
//! valid only in another mode (a different `method`, say) is refused when the
//! parser runs a mode that does not read it.
//!
//! Every refusal is an [`OptionError`]. Its `Display` starts with
//! [`INVALID_OPTION_TAG`], and it converts into
//! [`UniError::InvalidArgument`]. A layer that wraps it keeps it as the
//! error's source (see [`crate::CarriedError`]), and the API recovers the
//! variant from there ([`UniError::recover`]). The Python bindings raise
//! `UniInvalidArgumentError` for that variant.
//!
//! # Map types
//!
//! - Cypher values: [`OptionMap::from_value`] (a `Value::Map` or `Value::Null`)
//!   and [`OptionMap::from_map`] (a `HashMap<String, Value>`, as DDL ASTs
//!   carry them). [`OptionMap::from_owned`] takes ownership instead.
//! - JSON: [`OptionMap::from_json`] and [`OptionMap::from_json_map`].
//! - Python dictionaries: convert them to [`Value`] first (the bindings'
//!   `py_object_to_value`), then use [`OptionMap::from_map`] or
//!   [`OptionMap::from_owned`], so Python and Cypher share one parser.
//!
//! # Null
//!
//! A key whose value is `null` reads as absent: `take` returns `None` and the
//! key counts as accepted. A `null` under a key that is never taken is still
//! refused by [`OptionMap::finish`]: the key itself is unknown.
//!
//! # Examples
//!
//! ```
//! use std::collections::HashMap;
//! use uni_common::Value;
//! use uni_common::options::OptionMap;
//!
//! let given: HashMap<String, Value> = [
//!     ("metric".to_owned(), Value::String("l2".into())),
//!     ("m".to_owned(), Value::Int(16)),
//! ]
//! .into_iter()
//! .collect();
//!
//! let mut opts = OptionMap::from_map("VECTOR index", &given);
//! let metric = opts.take_enum("metric", &["cosine", "l2", "dot"])?.unwrap_or("cosine");
//! let m = opts.take::<u32>("m")?.unwrap_or(16);
//! opts.finish()?;
//! assert_eq!((metric, m), ("l2", 16));
//! # Ok::<(), uni_common::options::OptionError>(())
//! ```

// Rust guideline compliant

use std::backtrace::Backtrace;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::{Bound, RangeBounds};

use crate::api::error::{INVALID_OPTION_TAG, UniError};
use crate::value::Value;

/// What an [`OptionError`] refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OptionErrorKind {
    /// The options argument is neither a map nor `null`.
    NotAMap,
    /// A key no reader on the path taken asked for, and no other mode reads.
    Unknown,
    /// A key that another mode reads, but the mode the parser ran does not.
    NotApplicable,
    /// A value of the wrong type (a float where an integer is required, say).
    WrongType,
    /// A value of the right type outside the accepted range (a negative
    /// number where a non-negative one is required, a non-finite float).
    OutOfRange,
    /// A string outside an enumerated set of accepted values.
    UnknownValue,
    /// A required key is absent or `null`.
    Missing,
    /// A value the caller's own validation refused.
    Invalid,
}

/// A refused option: unknown, inapplicable, mistyped, out of range or missing.
///
/// `Display` reads `InvalidOption: <context>: <detail>`, for example
/// `InvalidOption: uni.search: unknown option 'methd'; accepted: method, k`.
/// The prefix is [`INVALID_OPTION_TAG`] and is stable. Convert into
/// [`UniError::InvalidArgument`] with `From`/`?`.
pub struct OptionError {
    // Boxed so `Result<_, OptionError>` stays one pointer wide on the Err side.
    inner: Box<OptionErrorInner>,
}

struct OptionErrorInner {
    context: String,
    key: Option<String>,
    kind: OptionErrorKind,
    detail: String,
    backtrace: Backtrace,
}

impl OptionError {
    /// Creates an error for `key` (if any) of the option map named `context`.
    ///
    /// `detail` is the full human sentence after the context, such as
    /// `option 'k' must be positive`. Prefer [`OptionMap::invalid`], which
    /// formats the key with its nested prefix.
    #[must_use]
    pub fn new(
        context: impl Into<String>,
        key: Option<&str>,
        kind: OptionErrorKind,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            inner: Box::new(OptionErrorInner {
                context: context.into(),
                key: key.map(str::to_owned),
                kind,
                detail: detail.into(),
                backtrace: Backtrace::capture(),
            }),
        }
    }

    /// The name of the option map, such as `uni.search` or `VECTOR index`.
    #[must_use]
    pub fn context(&self) -> &str {
        &self.inner.context
    }

    /// The offending key, with its nested prefix (`schema.labels`), if one key
    /// is to blame. [`OptionErrorKind::NotAMap`] has none; for leftover keys it
    /// is the first one in sorted order.
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        self.inner.key.as_deref()
    }

    /// What was refused.
    #[must_use]
    pub fn kind(&self) -> OptionErrorKind {
        self.inner.kind
    }

    /// The message after the context: what is wrong and what is accepted.
    #[must_use]
    pub fn detail(&self) -> &str {
        &self.inner.detail
    }

    /// Where the error was created (captured only when backtraces are enabled).
    #[must_use]
    pub fn backtrace(&self) -> &Backtrace {
        &self.inner.backtrace
    }
}

impl fmt::Debug for OptionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OptionError")
            .field("context", &self.inner.context)
            .field("key", &self.inner.key)
            .field("kind", &self.inner.kind)
            .field("detail", &self.inner.detail)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for OptionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{INVALID_OPTION_TAG}{}: {}",
            self.inner.context, self.inner.detail
        )
    }
}

impl std::error::Error for OptionError {}

impl From<OptionError> for UniError {
    fn from(err: OptionError) -> Self {
        UniError::InvalidArgument {
            arg: err.inner.context,
            message: err.inner.detail,
        }
    }
}

mod sealed {
    /// Seals [`super::FromOption`]: only this module's conversions exist.
    pub trait Sealed {}

    /// Why a value did not convert: its kind and the expected shape.
    #[derive(Debug)]
    pub struct Mismatch {
        pub(super) kind: super::OptionErrorKind,
        pub(super) expected: String,
    }
}

use sealed::Mismatch;

impl Mismatch {
    fn wrong_type(expected: impl Into<String>) -> Self {
        Self {
            kind: OptionErrorKind::WrongType,
            expected: expected.into(),
        }
    }

    fn out_of_range(expected: impl Into<String>) -> Self {
        Self {
            kind: OptionErrorKind::OutOfRange,
            expected: expected.into(),
        }
    }
}

/// A type an option value converts into strictly.
///
/// Implemented for `bool`, `String`, the integer types, `f64`, `f32`,
/// `Vec<T>` of any of them, `HashMap<String, Value>` (a map whose keys are
/// data, not option names) and [`Value`] itself. The conversions refuse
/// rather than coerce:
///
/// - integers accept only `Int` (a float, even `2.0`, is refused) and must fit
///   the target type (a negative value for an unsigned type is refused);
/// - `f64` accepts `Float` and `Int`; the float must be finite and the
///   integer exactly representable (magnitude at most 2^53);
/// - `f32` additionally requires the value to be within `f32` range;
/// - `bool` and `String` accept only their own variant;
/// - `Vec<T>` accepts a list (or a `Vector` of floats) whose every element
///   converts.
///
/// The trait is sealed; parse other shapes with [`OptionMap::take_value`] and
/// [`OptionMap::read`].
pub trait FromOption: Sized + sealed::Sealed {
    /// The expected shape, as a noun phrase: `an integer`, `a list of strings`.
    #[doc(hidden)]
    fn expected() -> Cow<'static, str>;

    /// Converts `value`, which is never `Value::Null`.
    #[doc(hidden)]
    fn from_option(value: &Value) -> Result<Self, Mismatch>;
}

impl sealed::Sealed for bool {}
impl FromOption for bool {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a boolean")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        match value {
            Value::Bool(b) => Ok(*b),
            _ => Err(Mismatch::wrong_type(Self::expected())),
        }
    }
}

impl sealed::Sealed for String {}
impl FromOption for String {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a string")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        match value {
            Value::String(s) => Ok(s.clone()),
            _ => Err(Mismatch::wrong_type(Self::expected())),
        }
    }
}

macro_rules! signed_option {
    ($($t:ty),*) => {$(
        impl sealed::Sealed for $t {}
        impl FromOption for $t {
            fn expected() -> Cow<'static, str> {
                Cow::Borrowed("an integer")
            }

            fn from_option(value: &Value) -> Result<Self, Mismatch> {
                match value {
                    Value::Int(i) => <$t>::try_from(*i).map_err(|_| {
                        Mismatch::out_of_range(format!(
                            "an integer between {} and {}",
                            <$t>::MIN,
                            <$t>::MAX
                        ))
                    }),
                    _ => Err(Mismatch::wrong_type(Self::expected())),
                }
            }
        }
    )*};
}

macro_rules! unsigned_option {
    ($($t:ty),*) => {$(
        impl sealed::Sealed for $t {}
        impl FromOption for $t {
            fn expected() -> Cow<'static, str> {
                Cow::Borrowed("a non-negative integer")
            }

            fn from_option(value: &Value) -> Result<Self, Mismatch> {
                match value {
                    Value::Int(i) if *i < 0 => Err(Mismatch::out_of_range(Self::expected())),
                    Value::Int(i) => <$t>::try_from(*i).map_err(|_| {
                        Mismatch::out_of_range(format!("an integer between 0 and {}", <$t>::MAX))
                    }),
                    _ => Err(Mismatch::wrong_type(Self::expected())),
                }
            }
        }
    )*};
}

signed_option!(i64, i32, i16, i8);
unsigned_option!(u64, u32, u16, u8, usize);

/// The largest integer magnitude an `f64` represents exactly.
const F64_EXACT_INT: i64 = 1 << 53;

impl sealed::Sealed for f64 {}
impl FromOption for f64 {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a number")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        match value {
            Value::Float(f) if f.is_finite() => Ok(*f),
            Value::Float(_) => Err(Mismatch::out_of_range("a finite number")),
            Value::Int(i) if i.unsigned_abs() <= F64_EXACT_INT.unsigned_abs() => {
                // Exact: the magnitude is within the f64 integer range.
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "magnitude checked to be at most 2^53, so the cast is exact"
                )]
                Ok(*i as f64)
            }
            Value::Int(_) => Err(Mismatch::out_of_range(
                "a number exactly representable as a float (integer magnitude at most 2^53)",
            )),
            _ => Err(Mismatch::wrong_type(Self::expected())),
        }
    }
}

impl sealed::Sealed for f32 {}
impl FromOption for f32 {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a number")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        let f = f64::from_option(value)?;
        if f.abs() > f64::from(f32::MAX) {
            return Err(Mismatch::out_of_range(format!(
                "a number between {} and {}",
                f32::MIN,
                f32::MAX
            )));
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "range checked above; only precision below f32 resolution is lost"
        )]
        Ok(f as f32)
    }
}

impl sealed::Sealed for Value {}
impl FromOption for Value {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a value")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        Ok(value.clone())
    }
}

impl sealed::Sealed for HashMap<String, Value> {}
impl FromOption for HashMap<String, Value> {
    fn expected() -> Cow<'static, str> {
        Cow::Borrowed("a map")
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        match value {
            Value::Map(m) => Ok(m.clone()),
            _ => Err(Mismatch::wrong_type(Self::expected())),
        }
    }
}

impl<T: FromOption> sealed::Sealed for Vec<T> {}
impl<T: FromOption> FromOption for Vec<T> {
    fn expected() -> Cow<'static, str> {
        let inner = T::expected();
        // "a non-negative integer" -> "non-negative integers",
        // "a list of strings" -> "lists of strings".
        let noun = inner
            .strip_prefix("an ")
            .or_else(|| inner.strip_prefix("a "))
            .unwrap_or(&inner);
        let plural = match noun.split_once(" of ") {
            Some((head, tail)) => format!("{head}s of {tail}"),
            None => format!("{noun}s"),
        };
        Cow::Owned(format!("a list of {plural}"))
    }

    fn from_option(value: &Value) -> Result<Self, Mismatch> {
        let convert = |items: &mut dyn Iterator<Item = Value>| -> Result<Self, Mismatch> {
            items
                .enumerate()
                .map(|(i, item)| {
                    if item.is_null() {
                        return Err(Mismatch::wrong_type(format!(
                            "{} (element {i} is null)",
                            Self::expected()
                        )));
                    }
                    T::from_option(&item).map_err(|m| Mismatch {
                        kind: m.kind,
                        expected: format!(
                            "{} (element {i} is {}, which is not {})",
                            Self::expected(),
                            describe(&item),
                            m.expected
                        ),
                    })
                })
                .collect()
        };
        match value {
            Value::List(items) => convert(&mut items.iter().cloned()),
            Value::Vector(v) => convert(&mut v.iter().map(|x| Value::Float(f64::from(*x)))),
            _ => Err(Mismatch::wrong_type(Self::expected())),
        }
    }
}

/// A short description of `value` for an error message: `an integer -3`.
fn describe(value: &Value) -> String {
    const MAX: usize = 40;
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(b) => format!("a boolean {b}"),
        Value::Int(i) => format!("an integer {i}"),
        Value::Float(f) => format!("a float {f}"),
        Value::String(s) if s.chars().count() > MAX => {
            let head: String = s.chars().take(MAX).collect();
            format!("a string '{head}...'")
        }
        Value::String(s) => format!("a string '{s}'"),
        Value::Bytes(_) => "bytes".to_owned(),
        Value::List(_) => "a list".to_owned(),
        Value::Map(_) => "a map".to_owned(),
        Value::Node(_) => "a node".to_owned(),
        Value::Edge(_) => "a relationship".to_owned(),
        Value::Path(_) => "a path".to_owned(),
        Value::Vector(_) => "a vector".to_owned(),
        Value::SparseVector { .. } => "a sparse vector".to_owned(),
        Value::BinaryVector(_) => "a binary vector".to_owned(),
        Value::Temporal(_) => "a temporal value".to_owned(),
    }
}

/// `'a', 'b', 'c'`.
fn quoted_list<S: AsRef<str>>(items: &[S]) -> String {
    items
        .iter()
        .map(|s| format!("'{}'", s.as_ref()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// An option map read strictly: each key is taken by name, and
/// [`OptionMap::finish`] refuses the keys nobody took.
///
/// See the [module documentation](self) for the contract. Always end a
/// successful parse with [`OptionMap::finish`]; `check_source_patterns.py`'s
/// `consumed-inputs` rule checks that registered parsers do. A nested map read
/// with [`OptionMap::take_map`] or [`OptionMap::sub_map`] is its own
/// `OptionMap` and needs its own `finish`.
///
/// There is deliberately no `Drop` check for a missing `finish`: a parse that
/// fails part-way returns early and drops the map, and that must not panic.
#[derive(Debug)]
pub struct OptionMap<'a> {
    context: String,
    prefix: String,
    entries: BTreeMap<String, Cow<'a, Value>>,
    accepted: Vec<String>,
    mode: Option<String>,
    other_modes: Vec<(String, String)>,
}

impl<'a> OptionMap<'a> {
    fn with_entries(context: String, entries: BTreeMap<String, Cow<'a, Value>>) -> Self {
        Self {
            context,
            prefix: String::new(),
            entries,
            accepted: Vec::new(),
            mode: None,
            other_modes: Vec::new(),
        }
    }

    /// Reads `value` as the option map named `context`.
    ///
    /// `context` names what the options configure (`uni.search`,
    /// `VECTOR index`, `COPY`); it leads every error message and must not
    /// contain `": "`. `Value::Null` is an empty map.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::NotAMap`] when `value` is neither a map nor `null`.
    pub fn from_value(context: impl Into<String>, value: &'a Value) -> Result<Self, OptionError> {
        let context = context.into();
        match value {
            Value::Null => Ok(Self::with_entries(context, BTreeMap::new())),
            Value::Map(m) => Ok(Self::from_map(context, m)),
            other => {
                let detail = format!("options must be a map, got {}", describe(other));
                Err(OptionError::new(
                    context,
                    None,
                    OptionErrorKind::NotAMap,
                    detail,
                ))
            }
        }
    }

    /// Reads a borrowed map as the option map named `context`.
    #[must_use]
    pub fn from_map(context: impl Into<String>, map: &'a HashMap<String, Value>) -> Self {
        let entries = map
            .iter()
            .map(|(k, v)| (k.clone(), Cow::Borrowed(v)))
            .collect();
        Self::with_entries(context.into(), entries)
    }

    /// Reads an owned map as the option map named `context`.
    #[must_use]
    pub fn from_owned(
        context: impl Into<String>,
        map: HashMap<String, Value>,
    ) -> OptionMap<'static> {
        let entries = map.into_iter().map(|(k, v)| (k, Cow::Owned(v))).collect();
        OptionMap::with_entries(context.into(), entries)
    }

    /// Reads a JSON value as the option map named `context`.
    ///
    /// JSON `null` is an empty map. Numbers convert to `Int` when they are
    /// integers and to `Float` otherwise.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::NotAMap`] when `value` is neither an object nor
    /// `null`; [`OptionErrorKind::OutOfRange`] for an integer outside the
    /// `i64` range (it would otherwise lose precision as a float).
    pub fn from_json(
        context: impl Into<String>,
        value: &serde_json::Value,
    ) -> Result<OptionMap<'static>, OptionError> {
        let context = context.into();
        match value {
            serde_json::Value::Null => Ok(OptionMap::with_entries(context, BTreeMap::new())),
            serde_json::Value::Object(m) => OptionMap::from_json_map(context, m),
            other => {
                let shown = match other {
                    serde_json::Value::Bool(_) => "a boolean",
                    serde_json::Value::Number(_) => "a number",
                    serde_json::Value::String(_) => "a string",
                    _ => "a list",
                };
                Err(OptionError::new(
                    context,
                    None,
                    OptionErrorKind::NotAMap,
                    format!("options must be a map, got {shown}"),
                ))
            }
        }
    }

    /// Reads JSON key/value pairs (a `serde_json::Map` or a
    /// `HashMap<String, serde_json::Value>`) as the option map named `context`.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::OutOfRange`] for an integer outside the `i64` range.
    pub fn from_json_map<'j, I>(
        context: impl Into<String>,
        pairs: I,
    ) -> Result<OptionMap<'static>, OptionError>
    where
        I: IntoIterator<Item = (&'j String, &'j serde_json::Value)>,
    {
        let context = context.into();
        let mut entries = BTreeMap::new();
        for (key, value) in pairs {
            let converted = json_to_value(value).map_err(|path| {
                let at = if path.is_empty() {
                    String::new()
                } else {
                    format!(" (at {path})")
                };
                OptionError::new(
                    context.clone(),
                    Some(key),
                    OptionErrorKind::OutOfRange,
                    format!("option '{key}' holds an integer outside the 64-bit signed range{at}"),
                )
            })?;
            entries.insert(key.clone(), Cow::Owned(converted));
        }
        Ok(OptionMap::with_entries(context, entries))
    }

    /// Names the mode the parser runs (`method 'rrf'`), for messages.
    ///
    /// [`OptionMap::finish`] then says `accepted for method 'rrf': ..`.
    #[must_use]
    pub fn with_mode(mut self, mode: impl Into<String>) -> Self {
        self.set_mode(mode);
        self
    }

    /// Names the mode the parser runs, once it is known (after reading the
    /// key that selects it).
    pub fn set_mode(&mut self, mode: impl Into<String>) {
        self.mode = Some(mode.into());
    }

    /// Declares `key` valid in another mode, described by `applies_to`
    /// (`uni.nlp.extract`, `method 'weighted'`).
    ///
    /// When the key is given but not taken, [`OptionMap::finish`] reports
    /// "option 'key' applies only to <applies_to>" instead of "unknown".
    #[must_use]
    pub fn with_other_mode_key(mut self, key: &str, applies_to: impl Into<String>) -> Self {
        self.other_modes.push((key.to_owned(), applies_to.into()));
        self
    }

    /// Declares `key` valid in another mode, once the parser knows which mode
    /// it runs: the `&mut` form of [`OptionMap::with_other_mode_key`].
    ///
    /// A key the running mode takes anyway is unaffected.
    pub fn note_other_mode_key(&mut self, key: &str, applies_to: impl Into<String>) {
        self.other_modes.push((key.to_owned(), applies_to.into()));
    }

    /// The keys not taken yet, sorted.
    ///
    /// For a map whose keys are data (a map keyed by property name): read the
    /// keys here, then take each one.
    #[must_use]
    pub fn remaining_keys(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    /// The name of the map, as given to the constructor.
    #[must_use]
    pub fn context(&self) -> &str {
        &self.context
    }

    /// The keys accepted so far (taken, present or not), in reading order.
    #[must_use]
    pub fn accepted(&self) -> &[String] {
        &self.accepted
    }

    fn display_key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    fn accept(&mut self, key: &str) {
        let shown = self.display_key(key);
        if !self.accepted.contains(&shown) {
            self.accepted.push(shown);
        }
    }

    fn error(&self, key: &str, kind: OptionErrorKind, detail: String) -> OptionError {
        OptionError::new(
            self.context.clone(),
            Some(&self.display_key(key)),
            kind,
            detail,
        )
    }

    fn mismatch(&self, key: &str, value: &Value, m: Mismatch) -> OptionError {
        let detail = format!(
            "option '{}' must be {}, got {}",
            self.display_key(key),
            m.expected,
            describe(value)
        );
        self.error(key, m.kind, detail)
    }

    /// An [`OptionErrorKind::Invalid`] error for `key`: `option 'key' <reason>`.
    ///
    /// Use it for refusals the typed readers cannot express (a duplicate list
    /// entry, an empty name).
    #[must_use]
    pub fn invalid(&self, key: &str, reason: impl fmt::Display) -> OptionError {
        let detail = format!("option '{}' {reason}", self.display_key(key));
        self.error(key, OptionErrorKind::Invalid, detail)
    }

    /// Takes `key`, returning its value unconverted; `null` reads as absent.
    ///
    /// For values the typed readers do not cover (a string-or-map union, a
    /// list of maps). Convert parts with [`OptionMap::read`] and refuse with
    /// [`OptionMap::invalid`] so messages stay uniform.
    pub fn take_value(&mut self, key: &str) -> Option<Cow<'a, Value>> {
        self.accept(key);
        self.entries.remove(key).filter(|v| !v.is_null())
    }

    /// Takes `key` and converts it to `T`; absent or `null` is `Ok(None)`.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::WrongType`] or [`OptionErrorKind::OutOfRange`] when
    /// the value does not convert (see [`FromOption`]).
    pub fn take<T: FromOption>(&mut self, key: &str) -> Result<Option<T>, OptionError> {
        match self.take_value(key) {
            None => Ok(None),
            Some(v) => T::from_option(&v)
                .map(Some)
                .map_err(|m| self.mismatch(key, &v, m)),
        }
    }

    /// Takes `key` as `T`, or `default` when absent or `null`.
    ///
    /// # Errors
    ///
    /// As [`OptionMap::take`].
    pub fn take_or<T: FromOption>(&mut self, key: &str, default: T) -> Result<T, OptionError> {
        Ok(self.take(key)?.unwrap_or(default))
    }

    /// Takes `key` as `T`, refusing a value outside `range`.
    ///
    /// # Errors
    ///
    /// As [`OptionMap::take`], and [`OptionErrorKind::OutOfRange`] when the
    /// value is outside `range` (`1..` for "positive", say).
    pub fn take_in<T, R>(&mut self, key: &str, range: R) -> Result<Option<T>, OptionError>
    where
        T: FromOption + PartialOrd + fmt::Display,
        R: RangeBounds<T>,
    {
        let Some(v) = self.take::<T>(key)? else {
            return Ok(None);
        };
        if range.contains(&v) {
            return Ok(Some(v));
        }
        let lo = match range.start_bound() {
            Bound::Included(b) => Some(format!("at least {b}")),
            Bound::Excluded(b) => Some(format!("greater than {b}")),
            Bound::Unbounded => None,
        };
        let hi = match range.end_bound() {
            Bound::Included(b) => Some(format!("at most {b}")),
            Bound::Excluded(b) => Some(format!("less than {b}")),
            Bound::Unbounded => None,
        };
        let want = match (lo, hi) {
            (Some(l), Some(h)) => format!("{l} and {h}"),
            (Some(x), None) | (None, Some(x)) => x,
            (None, None) => unreachable!("an unbounded range contains every value"),
        };
        let detail = format!("option '{}' must be {want}, got {v}", self.display_key(key));
        Err(self.error(key, OptionErrorKind::OutOfRange, detail))
    }

    /// Takes `key` as `T`; absent or `null` is refused.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::Missing`] when absent or `null` (the message lists
    /// the keys still unread, which often holds the misspelling), otherwise as
    /// [`OptionMap::take`].
    pub fn require<T: FromOption>(&mut self, key: &str) -> Result<T, OptionError> {
        match self.take::<T>(key)? {
            Some(v) => Ok(v),
            None => {
                let mut detail = format!("option '{}' is required", self.display_key(key));
                if !self.entries.is_empty() {
                    let given: Vec<String> =
                        self.entries.keys().map(|k| self.display_key(k)).collect();
                    detail.push_str(&format!(" (also given: {})", quoted_list(&given)));
                }
                Err(self.error(key, OptionErrorKind::Missing, detail))
            }
        }
    }

    /// Takes `key` as one of the strings in `allowed`, matched exactly.
    ///
    /// Returns the matching entry of `allowed`, so the caller can `match` on
    /// `'static` strings. List every accepted spelling, aliases included:
    /// there is no case folding and no fallback.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::UnknownValue`] for a string outside `allowed`, and
    /// [`OptionErrorKind::WrongType`] for a non-string; both list `allowed`.
    pub fn take_enum(
        &mut self,
        key: &str,
        allowed: &[&'static str],
    ) -> Result<Option<&'static str>, OptionError> {
        let Some(v) = self.take_value(key) else {
            return Ok(None);
        };
        let one_of = quoted_list(allowed);
        match v.as_ref() {
            Value::String(s) => match allowed.iter().find(|a| **a == s.as_str()) {
                Some(hit) => Ok(Some(*hit)),
                None => {
                    let detail = format!(
                        "option '{}' must be one of {one_of}, got '{s}'",
                        self.display_key(key)
                    );
                    Err(self.error(key, OptionErrorKind::UnknownValue, detail))
                }
            },
            other => {
                let detail = format!(
                    "option '{}' must be one of {one_of}, got {}",
                    self.display_key(key),
                    describe(other)
                );
                Err(self.error(key, OptionErrorKind::WrongType, detail))
            }
        }
    }

    /// Takes `key` as a nested option map, whose keys read as `key.inner`.
    ///
    /// The nested map is checked by its own [`OptionMap::finish`].
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::WrongType`] when the value is not a map.
    pub fn take_map(&mut self, key: &str) -> Result<Option<OptionMap<'a>>, OptionError> {
        match self.take_value(key) {
            None => Ok(None),
            Some(v) => self.sub_map(key, v).map(Some),
        }
    }

    /// Reads `value`, taken from `key`, as a nested option map.
    ///
    /// For a key whose value is a string-or-map union: take it with
    /// [`OptionMap::take_value`], handle the string, and pass a map here.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::WrongType`] when `value` is not a map.
    pub fn sub_map(&self, key: &str, value: Cow<'a, Value>) -> Result<OptionMap<'a>, OptionError> {
        let entries: BTreeMap<String, Cow<'a, Value>> = match value {
            Cow::Borrowed(Value::Map(m)) => m
                .iter()
                .map(|(k, v)| (k.clone(), Cow::Borrowed(v)))
                .collect(),
            Cow::Owned(Value::Map(m)) => m.into_iter().map(|(k, v)| (k, Cow::Owned(v))).collect(),
            other => {
                let detail = format!(
                    "option '{}' must be a map, got {}",
                    self.display_key(key),
                    describe(&other)
                );
                return Err(self.error(key, OptionErrorKind::WrongType, detail));
            }
        };
        let mut nested = OptionMap::with_entries(self.context.clone(), entries);
        nested.prefix = format!("{}.", self.display_key(key));
        Ok(nested)
    }

    /// Converts `value`, a part of option `key` (a list element, a value in a
    /// data-keyed map), to `T`, naming `key` on failure.
    ///
    /// `key` may describe the part: `rel_offsets.lives_in`.
    ///
    /// # Errors
    ///
    /// As [`OptionMap::take`]; a `null` value is [`OptionErrorKind::WrongType`].
    pub fn read<T: FromOption>(&self, key: &str, value: &Value) -> Result<T, OptionError> {
        if value.is_null() {
            let detail = format!(
                "option '{}' must be {}, got null",
                self.display_key(key),
                T::expected()
            );
            return Err(self.error(key, OptionErrorKind::WrongType, detail));
        }
        T::from_option(value).map_err(|m| self.mismatch(key, value, m))
    }

    /// Refuses every key that was not taken; call it once parsing succeeded.
    ///
    /// # Errors
    ///
    /// [`OptionErrorKind::Unknown`] when a leftover key no mode reads, else
    /// [`OptionErrorKind::NotApplicable`] when every leftover key belongs to
    /// another mode (see [`OptionMap::with_other_mode_key`]). The message
    /// names each leftover key and lists the keys accepted on this path.
    pub fn finish(self) -> Result<(), OptionError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let mut unknown = Vec::new();
        let mut elsewhere: Vec<(String, &str)> = Vec::new();
        for key in self.entries.keys() {
            match self.other_modes.iter().find(|(k, _)| k == key) {
                Some((_, applies)) => elsewhere.push((self.display_key(key), applies)),
                None => unknown.push(self.display_key(key)),
            }
        }
        let mut parts = Vec::new();
        if !unknown.is_empty() {
            let noun = if unknown.len() == 1 {
                "option"
            } else {
                "options"
            };
            parts.push(format!("unknown {noun} {}", quoted_list(&unknown)));
        }
        for (key, applies) in &elsewhere {
            parts.push(format!("option '{key}' applies only to {applies}"));
        }
        let scope = self
            .mode
            .as_deref()
            .map_or_else(String::new, |m| format!(" for {m}"));
        let accepted = if self.accepted.is_empty() {
            format!("no options are accepted{scope}")
        } else {
            format!("accepted{scope}: {}", self.accepted.join(", "))
        };
        let (kind, first) = match unknown.first() {
            Some(k) => (OptionErrorKind::Unknown, k.clone()),
            None => (OptionErrorKind::NotApplicable, elsewhere[0].0.clone()),
        };
        let detail = format!("{}; {accepted}", parts.join("; "));
        Err(OptionError::new(self.context, Some(&first), kind, detail))
    }
}

/// Converts JSON to a [`Value`]; `Err` carries the path of an integer outside
/// the `i64` range (empty for the value itself).
fn json_to_value(value: &serde_json::Value) -> Result<Value, String> {
    Ok(match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if n.is_u64() {
                return Err(String::new());
            } else {
                // Neither i64 nor u64: serde_json holds it as a finite f64.
                Value::Float(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(items) => Value::List(
            items
                .iter()
                .enumerate()
                .map(|(i, item)| json_to_value(item).map_err(|p| join_path(&format!("[{i}]"), &p)))
                .collect::<Result<_, _>>()?,
        ),
        serde_json::Value::Object(m) => Value::Map(
            m.iter()
                .map(|(k, v)| {
                    json_to_value(v)
                        .map(|v| (k.clone(), v))
                        .map_err(|p| join_path(&format!(".{k}"), &p))
                })
                .collect::<Result<_, _>>()?,
        ),
    })
}

fn join_path(head: &str, tail: &str) -> String {
    format!("{head}{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, Value)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    fn s(v: &str) -> Value {
        Value::String(v.to_owned())
    }

    fn err_of<T: fmt::Debug>(r: Result<T, OptionError>) -> OptionError {
        r.expect_err("expected an OptionError")
    }

    #[test]
    fn from_value_accepts_map_and_null_and_refuses_the_rest() {
        let m = Value::Map(map(&[("a", Value::Int(1))]));
        let mut o = OptionMap::from_value("ctx", &m).unwrap();
        assert_eq!(o.take::<i64>("a").unwrap(), Some(1));
        o.finish().unwrap();

        OptionMap::from_value("ctx", &Value::Null)
            .unwrap()
            .finish()
            .unwrap();

        let list = Value::List(vec![]);
        let e = err_of(OptionMap::from_value("uni.search", &list));
        assert_eq!(e.kind(), OptionErrorKind::NotAMap);
        assert_eq!(e.key(), None);
        assert_eq!(
            e.to_string(),
            "InvalidOption: uni.search: options must be a map, got a list"
        );
    }

    #[test]
    fn finish_refuses_leftovers_and_lists_the_accepted_keys() {
        let m = map(&[
            ("methd", s("rrf")),
            ("k", Value::Int(3)),
            ("zz", Value::Null),
        ]);
        let mut o = OptionMap::from_map("uni.search", &m);
        assert_eq!(o.take::<i64>("k").unwrap(), Some(3));
        assert_eq!(o.take_enum("method", &["rrf", "weighted"]).unwrap(), None);
        let e = err_of(o.finish());
        assert_eq!(e.kind(), OptionErrorKind::Unknown);
        assert_eq!(e.key(), Some("methd"));
        // A null value under an unknown key is still an unknown key.
        assert_eq!(
            e.detail(),
            "unknown options 'methd', 'zz'; accepted: k, method"
        );
        assert!(e.to_string().starts_with(INVALID_OPTION_TAG));
    }

    #[test]
    fn finish_with_nothing_accepted_says_so() {
        let m = map(&[("x", Value::Int(1))]);
        let e = err_of(OptionMap::from_map("COPY parquet", &m).finish());
        assert_eq!(e.detail(), "unknown option 'x'; no options are accepted");
    }

    #[test]
    fn finish_names_the_mode_and_keys_of_other_modes() {
        let m = map(&[("alpha", Value::Float(0.5)), ("method", s("rrf"))]);
        let mut o =
            OptionMap::from_map("uni.search", &m).with_other_mode_key("alpha", "method 'weighted'");
        let method = o.take_enum("method", &["rrf", "weighted"]).unwrap();
        o.set_mode(format!("method '{}'", method.unwrap()));
        o.take::<i64>("rrf_k").unwrap();
        let e = err_of(o.finish());
        assert_eq!(e.kind(), OptionErrorKind::NotApplicable);
        assert_eq!(e.key(), Some("alpha"));
        assert_eq!(
            e.detail(),
            "option 'alpha' applies only to method 'weighted'; accepted for method 'rrf': \
             method, rrf_k"
        );
    }

    #[test]
    fn unknown_wins_over_not_applicable() {
        let m = map(&[("alpha", Value::Float(0.5)), ("bogus", Value::Int(1))]);
        let o = OptionMap::from_map("ctx", &m).with_other_mode_key("alpha", "mode b");
        let e = err_of(o.finish());
        assert_eq!(e.kind(), OptionErrorKind::Unknown);
        assert_eq!(
            e.detail(),
            "unknown option 'bogus'; option 'alpha' applies only to mode b; no options are \
             accepted"
        );
    }

    #[test]
    fn null_reads_as_absent() {
        let m = map(&[("a", Value::Null)]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(o.take::<i64>("a").unwrap(), None);
        assert_eq!(o.accepted(), ["a".to_owned()]);
        o.finish().unwrap();
    }

    #[test]
    fn integers_refuse_floats_and_out_of_range_values() {
        let m = map(&[
            ("f", Value::Float(2.0)),
            ("neg", Value::Int(-1)),
            ("big", Value::Int(i64::from(u32::MAX) + 1)),
            ("s", s("3")),
            ("ok", Value::Int(7)),
            ("i32", Value::Int(i64::from(i32::MIN) - 1)),
        ]);
        let mut o = OptionMap::from_map("ctx", &m);
        let e = err_of(o.take::<u64>("f"));
        assert_eq!(e.kind(), OptionErrorKind::WrongType);
        assert_eq!(
            e.detail(),
            "option 'f' must be a non-negative integer, got a float 2"
        );
        let e = err_of(o.take::<usize>("neg"));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert_eq!(
            e.detail(),
            "option 'neg' must be a non-negative integer, got an integer -1"
        );
        let e = err_of(o.take::<u32>("big"));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert!(e.detail().contains("between 0 and 4294967295"), "{e}");
        let e = err_of(o.take::<i64>("s"));
        assert_eq!(e.kind(), OptionErrorKind::WrongType);
        assert_eq!(
            e.detail(),
            "option 's' must be an integer, got a string '3'"
        );
        let e = err_of(o.take::<i32>("i32"));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert_eq!(o.take::<u8>("ok").unwrap(), Some(7));
        o.finish().unwrap();
    }

    #[test]
    fn floats_accept_exact_integers_and_refuse_lossy_or_non_finite() {
        let m = map(&[
            ("i", Value::Int(3)),
            ("f", Value::Float(0.25)),
            ("nan", Value::Float(f64::NAN)),
            ("inf", Value::Float(f64::INFINITY)),
            ("huge_int", Value::Int((1 << 53) + 1)),
            ("over_f32", Value::Float(1e39)),
            ("b", Value::Bool(true)),
        ]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(o.take::<f64>("i").unwrap(), Some(3.0));
        assert_eq!(o.take::<f32>("f").unwrap(), Some(0.25));
        assert_eq!(
            err_of(o.take::<f64>("nan")).kind(),
            OptionErrorKind::OutOfRange
        );
        let e = err_of(o.take::<f64>("inf"));
        assert_eq!(
            e.detail(),
            "option 'inf' must be a finite number, got a float inf"
        );
        assert_eq!(
            err_of(o.take::<f64>("huge_int")).kind(),
            OptionErrorKind::OutOfRange
        );
        let e = err_of(o.take::<f32>("over_f32"));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert_eq!(
            err_of(o.take::<f64>("b")).kind(),
            OptionErrorKind::WrongType
        );
        o.finish().unwrap();
    }

    #[test]
    fn bool_and_string_accept_only_their_variant() {
        let m = map(&[
            ("b", Value::Bool(false)),
            ("b_str", s("false")),
            ("b_int", Value::Int(0)),
            ("s", s("x")),
            ("s_int", Value::Int(1)),
        ]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(o.take::<bool>("b").unwrap(), Some(false));
        let e = err_of(o.take::<bool>("b_str"));
        assert_eq!(
            e.detail(),
            "option 'b_str' must be a boolean, got a string 'false'"
        );
        assert_eq!(
            err_of(o.take::<bool>("b_int")).kind(),
            OptionErrorKind::WrongType
        );
        assert_eq!(o.take::<String>("s").unwrap().as_deref(), Some("x"));
        assert_eq!(
            err_of(o.take::<String>("s_int")).kind(),
            OptionErrorKind::WrongType
        );
        o.finish().unwrap();
    }

    #[test]
    fn lists_convert_every_element_or_refuse() {
        let m = map(&[
            ("l", Value::List(vec![s("a"), s("b")])),
            ("bad", Value::List(vec![Value::Int(1), s("x")])),
            ("vec", Value::Vector(vec![0.5, 1.5])),
            ("holes", Value::List(vec![Value::Int(1), Value::Null])),
            ("scalar", Value::Int(1)),
        ]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(
            o.take::<Vec<String>>("l").unwrap(),
            Some(vec!["a".to_owned(), "b".to_owned()])
        );
        let e = err_of(o.take::<Vec<i64>>("bad"));
        assert_eq!(e.kind(), OptionErrorKind::WrongType);
        assert_eq!(
            e.detail(),
            "option 'bad' must be a list of integers (element 1 is a string 'x', which is not \
             an integer), got a list"
        );
        assert_eq!(o.take::<Vec<f32>>("vec").unwrap(), Some(vec![0.5, 1.5]));
        assert!(
            err_of(o.take::<Vec<i64>>("holes"))
                .detail()
                .contains("element 1 is null")
        );
        let e = err_of(o.take::<Vec<String>>("scalar"));
        assert_eq!(
            e.detail(),
            "option 'scalar' must be a list of strings, got an integer 1"
        );
        o.finish().unwrap();
    }

    #[test]
    fn list_expected_phrases_read_naturally() {
        assert_eq!(<Vec<u32>>::expected(), "a list of non-negative integers");
        assert_eq!(<Vec<Vec<String>>>::expected(), "a list of lists of strings");
        assert_eq!(<Vec<f64>>::expected(), "a list of numbers");
    }

    #[test]
    fn take_enum_matches_exactly_and_lists_the_values() {
        let m = map(&[("t", s("hnsw")), ("bad", s("HNSW")), ("int", Value::Int(1))]);
        let mut o = OptionMap::from_map("VECTOR index", &m);
        let allowed = &["hnsw", "ivf_pq", "flat"];
        assert_eq!(o.take_enum("t", allowed).unwrap(), Some("hnsw"));
        let e = err_of(o.take_enum("bad", allowed));
        assert_eq!(e.kind(), OptionErrorKind::UnknownValue);
        assert_eq!(
            e.to_string(),
            "InvalidOption: VECTOR index: option 'bad' must be one of 'hnsw', 'ivf_pq', 'flat', \
             got 'HNSW'"
        );
        let e = err_of(o.take_enum("int", allowed));
        assert_eq!(e.kind(), OptionErrorKind::WrongType);
        assert_eq!(o.take_enum("absent", allowed).unwrap(), None);
        o.finish().unwrap();
    }

    #[test]
    fn take_in_refuses_values_outside_the_range() {
        let m = map(&[
            ("zero", Value::Int(0)),
            ("one", Value::Int(1)),
            ("frac", Value::Float(1.5)),
            ("excl", Value::Int(10)),
        ]);
        let mut o = OptionMap::from_map("ctx", &m);
        let e = err_of(o.take_in::<usize, _>("zero", 1..));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert_eq!(e.detail(), "option 'zero' must be at least 1, got 0");
        assert_eq!(o.take_in::<usize, _>("one", 1..).unwrap(), Some(1));
        let e = err_of(o.take_in::<f64, _>("frac", 0.0..=1.0));
        assert_eq!(
            e.detail(),
            "option 'frac' must be at least 0 and at most 1, got 1.5"
        );
        let e = err_of(o.take_in::<i64, _>("excl", ..10));
        assert_eq!(e.detail(), "option 'excl' must be less than 10, got 10");
        assert_eq!(o.take_in::<i64, _>("absent", 1..).unwrap(), None);
        o.finish().unwrap();
    }

    #[test]
    fn take_or_and_require() {
        let m = map(&[("a", Value::Int(2)), ("lable", s("x"))]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(o.take_or::<i64>("a", 9).unwrap(), 2);
        assert_eq!(o.take_or::<i64>("b", 9).unwrap(), 9);
        let e = err_of(o.require::<String>("label"));
        assert_eq!(e.kind(), OptionErrorKind::Missing);
        assert_eq!(e.key(), Some("label"));
        assert_eq!(
            e.detail(),
            "option 'label' is required (also given: 'lable')"
        );

        let m = map(&[("label", s("x"))]);
        let mut o = OptionMap::from_map("ctx", &m);
        assert_eq!(o.require::<String>("label").unwrap(), "x");
        o.finish().unwrap();
    }

    #[test]
    fn nested_maps_prefix_their_keys_and_finish_on_their_own() {
        let m = map(&[(
            "schema",
            Value::Map(map(&[("lables", Value::List(vec![]))])),
        )]);
        let mut o = OptionMap::from_map("uni.nlp.extract", &m);
        let mut inner = o.take_map("schema").unwrap().unwrap();
        assert_eq!(inner.take::<Vec<String>>("labels").unwrap(), None);
        let e = err_of(inner.finish());
        assert_eq!(e.key(), Some("schema.lables"));
        assert_eq!(
            e.detail(),
            "unknown option 'schema.lables'; accepted: schema.labels"
        );
        o.finish().unwrap();

        let m = map(&[("schema", s("graph"))]);
        let mut o = OptionMap::from_map("ctx", &m);
        let e = err_of(o.take_map("schema"));
        assert_eq!(
            e.detail(),
            "option 'schema' must be a map, got a string 'graph'"
        );
    }

    #[test]
    fn sub_map_reads_owned_and_borrowed_values() {
        let owned = OptionMap::from_owned(
            "ctx",
            map(&[("s", Value::Map(map(&[("x", Value::Int(1))])))]),
        );
        let mut owned = owned;
        let v = owned.take_value("s").unwrap();
        let mut inner = owned.sub_map("s", v).unwrap();
        assert_eq!(inner.take::<i64>("x").unwrap(), Some(1));
        inner.finish().unwrap();
        owned.finish().unwrap();
    }

    #[test]
    fn read_converts_parts_and_names_them() {
        let empty = HashMap::new();
        let o = OptionMap::from_map("ctx", &empty);
        assert_eq!(
            o.read::<f32>("rel_offsets.x", &Value::Float(0.5)).unwrap(),
            0.5
        );
        let e = err_of(o.read::<f32>("rel_offsets.x", &s("high")));
        assert_eq!(
            e.detail(),
            "option 'rel_offsets.x' must be a number, got a string 'high'"
        );
        let e = err_of(o.read::<f32>("rel_offsets.x", &Value::Null));
        assert_eq!(
            e.detail(),
            "option 'rel_offsets.x' must be a number, got null"
        );
    }

    #[test]
    fn invalid_formats_a_custom_refusal() {
        let empty = HashMap::new();
        let o = OptionMap::from_map("ctx", &empty);
        let e = o.invalid("relations", "lists 'r' twice");
        assert_eq!(e.kind(), OptionErrorKind::Invalid);
        assert_eq!(
            e.to_string(),
            "InvalidOption: ctx: option 'relations' lists 'r' twice"
        );
    }

    #[test]
    fn json_maps_convert_strictly() {
        let v: serde_json::Value = serde_json::json!({
            "type": "hnsw",
            "m": 16,
            "nested": {"xs": [1, 2.5]},
        });
        let mut o = OptionMap::from_json("index", &v).unwrap();
        assert_eq!(o.take::<String>("type").unwrap().as_deref(), Some("hnsw"));
        assert_eq!(o.take::<u32>("m").unwrap(), Some(16));
        let mut nested = o.take_map("nested").unwrap().unwrap();
        assert_eq!(nested.take::<Vec<f64>>("xs").unwrap(), Some(vec![1.0, 2.5]));
        nested.finish().unwrap();
        o.finish().unwrap();

        let big: serde_json::Value = serde_json::json!({"n": {"deep": [u64::MAX]}});
        let e = err_of(OptionMap::from_json("index", &big));
        assert_eq!(e.kind(), OptionErrorKind::OutOfRange);
        assert_eq!(
            e.detail(),
            "option 'n' holds an integer outside the 64-bit signed range (at .deep[0])"
        );

        let e = err_of(OptionMap::from_json("index", &serde_json::json!("x")));
        assert_eq!(e.kind(), OptionErrorKind::NotAMap);
        OptionMap::from_json("index", &serde_json::Value::Null)
            .unwrap()
            .finish()
            .unwrap();

        let hm: HashMap<String, serde_json::Value> = [("k".to_owned(), serde_json::json!(true))]
            .into_iter()
            .collect();
        let mut o = OptionMap::from_json_map("py index", &hm).unwrap();
        assert_eq!(o.take::<bool>("k").unwrap(), Some(true));
        o.finish().unwrap();
    }

    #[test]
    fn converts_into_invalid_argument_and_is_recovered_from_a_source_chain() {
        let m = map(&[("x", Value::Int(1))]);
        let e = err_of(OptionMap::from_map("uni.search", &m).finish());
        let wrapped = anyhow::Error::new(err_of(OptionMap::from_map("uni.search", &m).finish()))
            .context("Execution error");
        let uni: UniError = e.into();
        match &uni {
            UniError::InvalidArgument { arg, message } => {
                assert_eq!(arg, "uni.search");
                assert_eq!(message, "unknown option 'x'; no options are accepted");
            }
            other => panic!("expected InvalidArgument, got {other:?}"),
        }
        let recovered = UniError::recover_anyhow(&wrapped).expect("option error in the chain");
        assert_eq!(recovered.to_string(), uni.to_string());
        assert!(UniError::recover_anyhow(&anyhow::anyhow!("plain failure")).is_none());
    }
}
