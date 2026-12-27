// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Typed engine errors across the query layer's text boundaries.
//!
//! The query layer adds context to errors in many places (`Procedure 'x':
//! ...`, `Subquery execution failed: ...`) and turns them into DataFusion
//! errors to cross an operator. Doing either with `format!` alone kept only
//! the text, and the API recovered some variants by parsing it. These
//! helpers keep the error as the source whenever it carries a typed engine
//! error ([`uni_common::carry`]), and change nothing for any other error:
//! the message is the same as before.
//!
//! On top of `uni_common::into_error_box` they know this layer's error
//! types: DataFusion's, Arrow's and the plugin `FnError`.

// Rust guideline compliant

use std::error::Error;

use datafusion::error::DataFusionError;
use uni_common::{Carried, UniError};

/// `error` boxed as a `std::error::Error`, when its type is known here or
/// to `uni_common::into_error_box`.
///
/// # Errors
///
/// Returns `error` back when its type is unknown.
pub fn into_error_box<E>(error: E) -> Result<Box<dyn Error + Send + Sync + 'static>, E>
where
    E: Send + Sync + 'static,
{
    let any: Box<dyn std::any::Any + Send + Sync> = Box::new(error);
    let any = match any.downcast::<DataFusionError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<uni_plugin::FnError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<arrow::error::ArrowError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    let any = match any.downcast::<uni_locy::LocyError>() {
        Ok(e) => return Ok(e),
        Err(any) => any,
    };
    match any.downcast::<E>() {
        Ok(e) => uni_common::into_error_box(*e),
        Err(_) => unreachable!("the box holds an E"),
    }
}

/// [`uni_common::carry`] for the error types this layer knows too.
pub fn carry<E>(message: impl Into<String>, error: E) -> Carried
where
    E: Send + Sync + 'static,
{
    match into_error_box(error) {
        Ok(boxed) => uni_common::carry_boxed(message, boxed),
        Err(_) => Carried::Text(message.into()),
    }
}

/// The typed engine error behind `error`, if it has one
/// ([`UniError::recover`]).
pub fn recover<E>(error: &E) -> Option<UniError>
where
    E: 'static,
{
    let any: &dyn std::any::Any = error;
    if let Some(e) = any.downcast_ref::<anyhow::Error>() {
        return UniError::recover_anyhow(e);
    }
    if let Some(e) = any.downcast_ref::<UniError>() {
        return UniError::recover(e);
    }
    if let Some(e) = any.downcast_ref::<DataFusionError>() {
        return UniError::recover(e);
    }
    if let Some(e) = any.downcast_ref::<uni_plugin::FnError>() {
        return UniError::recover(e);
    }
    if let Some(e) = any.downcast_ref::<uni_locy::LocyError>() {
        return UniError::recover(e);
    }
    if let Some(e) = any.downcast_ref::<uni_common::CarriedError>() {
        return UniError::recover(e);
    }
    if let Some(e) = any.downcast_ref::<Box<dyn Error + Send + Sync + 'static>>() {
        return UniError::recover(&**e);
    }
    None
}

/// `message` as a DataFusion error, keeping `error` as its source when it
/// carries a typed engine error (`DataFusionError::External`); otherwise
/// `DataFusionError::Execution(message)`, as before.
pub fn df_error_with<E>(message: impl Into<String>, error: E) -> DataFusionError
where
    E: Send + Sync + 'static,
{
    match carry(message, error) {
        Carried::Typed(c) => DataFusionError::External(Box::new(c)),
        Carried::Text(m) => DataFusionError::Execution(m),
    }
}

/// [`df_error_with`] with the error's own text as the message.
pub fn df_error<E>(error: E) -> DataFusionError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    let message = error.to_string();
    df_error_with(message, error)
}

/// `message` as an `anyhow::Error`, keeping `error` as its source when it
/// carries a typed engine error; otherwise the message alone, as
/// `anyhow!(message)` built it.
pub fn anyhow_with<E>(message: impl Into<String>, error: E) -> anyhow::Error
where
    E: Send + Sync + 'static,
{
    carry(message, error).into_anyhow()
}

/// `message` as a plugin `FnError` with `code`, keeping `error` as its cause
/// when it carries a typed engine error.
pub fn fn_error_with<E>(code: u32, message: impl Into<String>, error: E) -> uni_plugin::FnError
where
    E: Send + Sync + 'static,
{
    match carry(message, error) {
        Carried::Typed(c) => uni_plugin::FnError::new(code, c.message().to_owned()).with_cause(c),
        Carried::Text(m) => uni_plugin::FnError::new(code, m),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn denied() -> UniError {
        UniError::AuthorizationDenied {
            reason: "no".into(),
        }
    }

    fn is_denied(e: Option<UniError>) -> bool {
        matches!(e, Some(UniError::AuthorizationDenied { reason }) if reason == "no")
    }

    /// Every wrapper the query layer puts around an error keeps the variant.
    #[test]
    fn typed_error_survives_every_wrapper() {
        // anyhow, with context.
        let a = anyhow::Error::new(denied()).context("outer");
        assert!(is_denied(recover(&a)));
        // A plugin error with a cause, inside a DataFusion error, shared,
        // with context, inside an Arrow error, inside anyhow.
        let fn_err = uni_plugin::FnError::new(0x100, "plugin").with_cause(denied());
        let df = df_error_with("Procedure 'p': plugin", fn_err);
        let shared = DataFusionError::Shared(std::sync::Arc::new(df)).context("ctx");
        let arrow = arrow::error::ArrowError::ExternalError(Box::new(shared));
        let outer = anyhow::Error::new(DataFusionError::ArrowError(Box::new(arrow), None));
        assert!(is_denied(recover(&outer)));
        // A Locy error.
        let locy = uni_locy::LocyError::executor("executor", anyhow::Error::new(denied()));
        assert!(is_denied(recover(&locy)));
    }

    /// An untyped error keeps its text and gains no source.
    #[test]
    fn untyped_error_keeps_its_message() {
        let df = df_error_with("ctx: boom", anyhow::anyhow!("boom"));
        assert!(matches!(&df, DataFusionError::Execution(m) if m == "ctx: boom"));
        let df = df_error("plain text");
        assert!(matches!(&df, DataFusionError::Execution(m) if m == "plain text"));
        // `Query` is the generic bucket: not taken as a typed error.
        let q = UniError::Query {
            message: "q".into(),
            query: None,
        };
        assert!(matches!(df_error(q), DataFusionError::Execution(_)));
    }

    /// An option refusal comes back as `InvalidArgument`.
    #[test]
    fn option_error_is_invalid_argument() {
        let given = [("methd".to_owned(), uni_common::Value::Int(1))]
            .into_iter()
            .collect();
        let err = uni_common::options::OptionMap::from_map("uni.search", &given)
            .finish()
            .unwrap_err();
        let fn_err = fn_error_with(0x820, err.to_string(), err);
        assert!(matches!(
            recover(&fn_err),
            Some(UniError::InvalidArgument { arg, .. }) if arg == "uni.search"
        ));
    }
}
