use std::time::Duration;

use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum LocyError {
    #[error("max iterations ({max}) exceeded for stratum {stratum_id} (rules: {rules})")]
    MaxIterationsExceeded {
        max: usize,
        stratum_id: usize,
        rules: String,
    },

    #[error("evaluation timeout: {elapsed:?} exceeded limit of {limit:?}")]
    Timeout { elapsed: Duration, limit: Duration },

    #[error("MSUM negative value in rule '{rule}', fold '{fold}': {value}")]
    MsumNegativeValue {
        rule: String,
        fold: String,
        value: f64,
    },

    #[error("executor error: {message}")]
    ExecutorError { message: String },

    #[error("evaluation error: {message}")]
    EvaluationError { message: String },

    #[error("type error: {message}")]
    TypeError { message: String },

    #[error("savepoint failed: {message}")]
    SavepointFailed { message: String },

    #[error("query resolution error: {message}")]
    QueryResolutionError { message: String },

    #[error("abduction error: {message}")]
    AbductionError { message: String },

    /// A model a rule invokes declares `CALIBRATION <method>` (not `none`)
    /// that the classifier registered under its name does not serve. Raised
    /// by [`crate::check_declared_calibrations`] before any rule runs.
    #[error(
        "{}",
        uni_common::model_calibration_not_registered_message(model, declared, registered)
    )]
    ModelCalibrationNotRegistered {
        /// The `CREATE MODEL` name.
        model: String,
        /// The declared method, as written (`platt_scaling`, `conformal(0.1)`).
        declared: String,
        /// What the registry holds under the name instead.
        registered: String,
    },

    /// An evaluation the program needed was cut short (its budget ran out,
    /// or a recursive stratum hit `max_iterations`) and partial results
    /// were not allowed: a re-derivation after a write, or a hypothetical
    /// state's. Surfaces as `UniError::LocyIncomplete`, as the program's own
    /// cut-short run does.
    #[error("Locy evaluation incomplete: {detail}")]
    Incomplete {
        detail: Box<uni_common::LocyIncomplete>,
    },

    /// A typed engine error raised under the program (a command's
    /// statement, a rule body's query, a write), kept as its source so the
    /// caller gets its `UniError` variant. Built by [`LocyError::executor`];
    /// an error without a typed engine error behind it stays
    /// [`LocyError::ExecutorError`].
    #[error("executor error: {0}")]
    Engine(#[source] EngineError),
}

impl LocyError {
    /// An executor failure reported as `message`, raised by `cause`.
    ///
    /// [`LocyError::Engine`] when `cause` carries a typed engine error
    /// (`uni_common::carry`), [`LocyError::ExecutorError`] with `message`
    /// otherwise.
    #[must_use]
    pub fn executor<E>(message: impl Into<String>, cause: E) -> Self
    where
        E: Send + Sync + 'static,
    {
        match uni_common::carry(message, cause) {
            uni_common::Carried::Typed(c) => Self::Engine(EngineError(std::sync::Arc::new(c))),
            uni_common::Carried::Text(message) => Self::ExecutorError { message },
        }
    }

    /// An evaluation failure reported as `message`, raised by `cause`:
    /// [`LocyError::Engine`] when `cause` carries a typed engine error,
    /// [`LocyError::EvaluationError`] with `message` otherwise.
    #[must_use]
    pub fn evaluation<E>(message: impl Into<String>, cause: E) -> Self
    where
        E: Send + Sync + 'static,
    {
        match uni_common::carry(message, cause) {
            uni_common::Carried::Typed(c) => Self::Engine(EngineError(std::sync::Arc::new(c))),
            uni_common::Carried::Text(message) => Self::EvaluationError { message },
        }
    }

    /// [`Self::executor`] for an error already boxed (a DataFusion error, a
    /// plugin error).
    #[must_use]
    pub fn executor_boxed(
        message: impl Into<String>,
        cause: Box<dyn std::error::Error + Send + Sync + 'static>,
    ) -> Self {
        match uni_common::carry_boxed(message, cause) {
            uni_common::Carried::Typed(c) => Self::Engine(EngineError(std::sync::Arc::new(c))),
            uni_common::Carried::Text(message) => Self::ExecutorError { message },
        }
    }
}

/// The typed engine error behind a [`LocyError::Engine`].
///
/// Shared, so [`LocyError`] stays `Clone`; two are equal when they are the
/// same error or read the same.
#[derive(Clone, Debug)]
pub struct EngineError(std::sync::Arc<uni_common::CarriedError>);

impl EngineError {
    /// The carried error; `uni_common::UniError::recover` takes its variant.
    #[must_use]
    pub fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        &*self.0
    }
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&*self.0, f)
    }
}

impl std::error::Error for EngineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.0)
    }
}

impl PartialEq for EngineError {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0) || self.0.to_string() == other.0.to_string()
    }
}
