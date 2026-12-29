// Rust guideline compliant
//! Shared decoding / conversion helpers for declared scalar functions
//! and aggregates.
//!
//! `uni.plugin.declareFunction` ([`crate::scalar`]),
//! `declareAggregate` ([`crate::aggregate`]), the registry-installation
//! paths in [`crate::lib`], and the expression interpreter
//! ([`crate::eval`]) all share the same Arrow-row decoder,
//! type-name parser, qname splitters, and error mappers.
//! They live here so there is a single source of truth.

use arrow_array::ArrayRef;
use arrow_schema::DataType;
use uni_common::Value;
use uni_plugin::{FnError, PluginError, QName};

use crate::CustomError;
use crate::eval::EvalError;

/// Parse a declared return-type string into an Arrow [`DataType`].
///
/// Accepts the canonical Cypher type names plus their common aliases.
/// Returns `None` for unrecognized names.
#[must_use]
pub(crate) fn type_str_to_arrow(s: &str) -> Option<DataType> {
    match s.to_ascii_lowercase().as_str() {
        "string" | "utf8" | "str" => Some(DataType::Utf8),
        "int" | "integer" | "int64" | "i64" => Some(DataType::Int64),
        "float" | "double" | "float64" | "f64" => Some(DataType::Float64),
        "bool" | "boolean" => Some(DataType::Boolean),
        _ => None,
    }
}

/// Derive the synthetic plugin id from a declared qname.
///
/// Uses the first dotted segment as the plugin id so the registrar's
/// `validate_qname` accepts the declared qname (e.g. `mycorp.fullName`
/// registers under plugin id `mycorp`). Qnames without a `.` fall back
/// to [`crate::CustomPlugin::ID`].
#[must_use]
pub(crate) fn declared_plugin_id(qname: &str) -> String {
    qname
        .split_once('.')
        .map(|(ns, _)| ns.to_owned())
        .unwrap_or_else(|| crate::CustomPlugin::ID.to_owned())
}

/// Return the local part of a declared qname (everything after the
/// first `.`), or the whole string if it has no `.`.
#[must_use]
pub(crate) fn local_part(qname: &str) -> &str {
    qname.split_once('.').map(|(_, l)| l).unwrap_or(qname)
}

/// The name under which a declaration of `qname` is in the registry.
///
/// Its first segment is the plugin id, which the registrar requires to be the
/// namespace, and the rest is in lower case, which is how a call that is not
/// found as written is looked up. Everything that installs, finds or removes a
/// declaration takes the name from here: a drop that split the name at its last
/// dot left `acme.geo.dbl` callable.
pub(crate) fn installed_name(qname: &str) -> QName {
    QName::new(
        declared_plugin_id(qname),
        local_part(qname).to_ascii_lowercase(),
    )
}

/// Map a registrar [`PluginError`] into a [`CustomError`], folding a
/// duplicate registration into [`CustomError::NativeShadow`] for the
/// given qname.
#[must_use]
pub(crate) fn map_plugin_error(e: PluginError, qname: &str) -> CustomError {
    match e {
        PluginError::DuplicateRegistration(_) => CustomError::NativeShadow(qname.to_owned()),
        other => CustomError::Registration(other.to_string()),
    }
}

/// Map an [`EvalError`] from the expression interpreter into a
/// [`FnError`] with a stable code.
#[must_use]
pub(crate) fn eval_err_to_fn(e: EvalError) -> FnError {
    let message = e.to_string();
    match e {
        EvalError::UnboundParameter(_) => FnError::new(0xB10, message),
        EvalError::Unsupported(_) => FnError::new(0xB11, message),
        EvalError::Evaluation(cause) => FnError::new(0xB12, message).with_cause(cause),
    }
}

/// The value in `row` of an argument column.
///
/// # Errors
///
/// As [`uni_plugin::convert::array_value`].
pub(crate) fn array_value_at(arr: &ArrayRef, row: usize) -> Result<Value, FnError> {
    uni_plugin::convert::array_value(arr, row)
}
