// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Typed errors across the engine's text boundaries.
//!
//! Some layers between an error and the caller can only carry text: a
//! DataFusion `Execution` error, a plugin `FnError` built
//! from a message, a `format!` adding context. An engine error that crossed
//! one of them used to reach the API as a string, and the API parsed some
//! variants back out of it by their display text while every other variant
//! became `UniError::Query`.
//!
//! The rule now: a layer that adds text keeps the error it wraps as the
//! source of what it returns ([`CarriedError`], `DataFusionError::External`,
//! `anyhow` context, `FnError::with_cause`), and the API takes the variant
//! from the source chain ([`UniError::recover`]). [`carry`] is the one
//! decision point: it wraps a typed error and leaves any other as text, so
//! messages of untyped errors do not change.

// Rust guideline compliant

use std::error::Error;
use std::fmt;

use crate::api::error::UniError;
use crate::datetime::TemporalRangeError;
use crate::options::OptionError;

/// A message that keeps the typed error it was built from as its source.
///
/// `Display` is the message alone (which already quotes the source's text
/// where the layer that built it wanted it to); `source()` is the wrapped
/// error, so [`UniError::recover`] finds the typed error behind it.
pub struct CarriedError {
    message: String,
    source: Box<dyn Error + Send + Sync + 'static>,
}

impl CarriedError {
    /// Wraps `source` under `message`.
    #[must_use]
    pub fn new(
        message: impl Into<String>,
        source: impl Into<Box<dyn Error + Send + Sync + 'static>>,
    ) -> Self {
        Self {
            message: message.into(),
            source: source.into(),
        }
    }

    /// The message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Debug for CarriedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CarriedError")
            .field("message", &self.message)
            .field("source", &self.source)
            .finish()
    }
}

impl fmt::Display for CarriedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for CarriedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.source)
    }
}

/// An `anyhow::Error` as a `std::error::Error` whose source is the error the
/// anyhow holds (its outermost context or its object), so a source-chain walk
/// reaches every layer.
struct AnyhowSource(anyhow::Error);

impl fmt::Debug for AnyhowSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for AnyhowSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for AnyhowSource {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        let inner: &(dyn Error + Send + Sync + 'static) = self.0.as_ref();
        Some(inner)
    }
}

/// What [`carry`] made of a message and the error behind it.
#[derive(Debug)]
pub enum Carried {
    /// The error holds a typed engine error: carry it under the message.
    Typed(CarriedError),
    /// It holds none: the message alone, as before.
    Text(String),
}

impl Carried {
    /// The carried error as an `anyhow::Error`: the [`CarriedError`] itself
    /// when typed, the plain message otherwise.
    #[must_use]
    pub fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::Typed(e) => anyhow::Error::new(e),
            Self::Text(m) => anyhow::Error::msg(m),
        }
    }
}

/// `error` as a boxed `std::error::Error`, when its type is one this crate
/// knows: `anyhow::Error`, [`UniError`], [`OptionError`],
/// [`TemporalRangeError`], `std::io::Error`, a [`CarriedError`], or an already
/// boxed error. `Err(error)` otherwise.
///
/// Crates with error types of their own (DataFusion, plugin `FnError`) try
/// those first and fall back to this.
///
/// # Errors
///
/// Returns `error` back when its type is none of the above.
pub fn into_error_box<E>(error: E) -> Result<Box<dyn Error + Send + Sync + 'static>, E>
where
    E: Send + Sync + 'static,
{
    let any: Box<dyn std::any::Any + Send + Sync> = Box::new(error);
    let any = match any.downcast::<anyhow::Error>() {
        // Not `anyhow::Error`'s own `Into<Box<dyn Error>>`: the box it
        // returns forwards `source()` past the wrapped error, which would
        // hide a typed error that is the anyhow's own object.
        Ok(e) => return Ok(Box::new(AnyhowSource(*e))),
        Err(any) => any,
    };
    let any = match any.downcast::<UniError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<OptionError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<TemporalRangeError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<CarriedError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<std::io::Error>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<Box<dyn Error + Send + Sync + 'static>>() {
        Ok(e) => return Ok(*e),
        Err(any) => any,
    };
    match any.downcast::<E>() {
        Ok(e) => Err(*e),
        Err(_) => unreachable!("the box holds an E"),
    }
}

/// Carries `error` under `message` when it holds a typed engine error
/// ([`UniError::recover`] finds one), and returns the message alone when it
/// does not or when its type is unknown here (see [`into_error_box`]).
///
/// # Examples
///
/// ```
/// use uni_common::{Carried, UniError, carry};
///
/// let inner = UniError::AuthorizationDenied { reason: "no".into() };
/// let Carried::Typed(err) = carry(format!("batch 1: {inner}"), inner) else {
///     panic!("typed")
/// };
/// assert!(matches!(
///     UniError::recover(&err),
///     Some(UniError::AuthorizationDenied { reason }) if reason == "no"
/// ));
/// assert!(matches!(carry("plain", "text".to_string()), Carried::Text(m) if m == "plain"));
/// ```
pub fn carry<E>(message: impl Into<String>, error: E) -> Carried
where
    E: Send + Sync + 'static,
{
    match into_error_box(error) {
        Ok(boxed) => carry_boxed(message, boxed),
        Err(_) => Carried::Text(message.into()),
    }
}

/// [`carry`] for an error already boxed.
pub fn carry_boxed(
    message: impl Into<String>,
    error: Box<dyn Error + Send + Sync + 'static>,
) -> Carried {
    if UniError::is_recoverable(&*error) {
        Carried::Typed(CarriedError::new(message, error))
    } else {
        Carried::Text(message.into())
    }
}
