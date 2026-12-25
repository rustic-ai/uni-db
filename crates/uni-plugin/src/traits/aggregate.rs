//! Cypher aggregate plugin functions.
//!
//! Aggregates accumulate state across many input rows and produce a single
//! result. The trait splits the user-facing signature ([`AggregatePluginFn`])
//! from the per-group state machine ([`PluginAccumulator`]), matching
//! DataFusion's `AggregateUDFImpl` / `Accumulator` split so plugin
//! aggregates can run inside DataFusion's partial-aggregation flow.

use arrow_array::ArrayRef;
use arrow_schema::Field;
use datafusion::logical_expr::Volatility;
use datafusion::scalar::ScalarValue;

use crate::errors::FnError;
use crate::traits::scalar::{ArgType, NullHandling};

/// A Cypher aggregate function plugin.
pub trait AggregatePluginFn: Send + Sync {
    /// Static signature.
    fn signature(&self) -> &AggSignature;

    /// Construct a fresh per-group accumulator.
    fn create_accumulator(&self) -> Box<dyn PluginAccumulator>;
}

/// Per-group state machine for an aggregate function.
///
/// One `PluginAccumulator` instance is created per group. The host calls
/// `update_rows` repeatedly with the group's rows, then `evaluate` for the
/// final value. For distributed aggregation, the host calls `state` on
/// partial accumulators and `merge_batch` on the final accumulator.
pub trait PluginAccumulator: Send {
    /// Ingest a batch of input rows into the accumulator.
    ///
    /// `values[i]` is the `i`-th argument's column, all of equal length.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the input cannot be accumulated (type
    /// mismatch, resource exhaustion).
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError>;

    /// Ingest `rows` input rows whose argument columns are `values`.
    ///
    /// The host calls this, not [`Self::update_batch`]: an aggregate declared
    /// without arguments gets an empty `values` and can learn how many rows
    /// its group holds only from `rows`. Every `values[i]` has `rows`
    /// elements.
    ///
    /// The default forwards to [`Self::update_batch`] when there is at least
    /// one argument column, and refuses a non-empty batch without columns: an
    /// accumulator that implements only `update_batch` cannot count rows it
    /// is not shown, and folding none of them would return a wrong answer
    /// silently. An accumulator for a zero-argument aggregate overrides this.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the input cannot be accumulated, or (default)
    /// [`FnError::CODE_TYPE_COERCION`] for a non-empty batch without columns.
    fn update_rows(&mut self, values: &[ArrayRef], rows: usize) -> Result<(), FnError> {
        if values.is_empty() && rows > 0 {
            return Err(FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!(
                    "a zero-argument aggregate received {rows} row(s), but its accumulator \
                     implements only `update_batch`, which cannot see a row count; implement \
                     `PluginAccumulator::update_rows`"
                ),
            ));
        }
        self.update_batch(values)
    }

    /// Merge per-partition partial states into this accumulator.
    ///
    /// `states[i]` is the `i`-th state field across partial accumulators.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the merge cannot proceed.
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError>;

    /// Return the current accumulator state as scalar values, for transport
    /// across the partial / final aggregation boundary.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the state cannot be serialized.
    fn state(&self) -> Result<Vec<ScalarValue>, FnError>;

    /// Produce the final aggregate value.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the final value cannot be computed (e.g.,
    /// undefined for empty input and the aggregate forbids it).
    fn evaluate(&self) -> Result<ScalarValue, FnError>;

    /// Approximate in-memory size, in bytes — used for memory accounting.
    fn size(&self) -> usize;
}

/// Static signature of an aggregate function plugin.
#[derive(Clone, Debug)]
pub struct AggSignature {
    /// Argument types, in declaration order.
    pub args: Vec<ArgType>,
    /// Final return type.
    pub returns: ArgType,
    /// Schema of the per-partition partial state.
    pub state_fields: Vec<Field>,
    /// DataFusion volatility.
    pub volatility: Volatility,
    /// `true` if [`PluginAccumulator::state`] and
    /// [`PluginAccumulator::merge_batch`] work (the common case). A `false`
    /// aggregate cannot be spilled to disk: a query whose groups pass its
    /// memory limit fails with the memory limit error, which names the
    /// aggregate.
    pub supports_partial: bool,
    /// What a `NULL` argument does: under [`NullHandling::PropagateNulls`] the
    /// accumulator is not shown the row, as Cypher's own aggregates ignore
    /// `NULL`.
    pub null_handling: NullHandling,
}

impl AggSignature {
    /// Convenience constructor for partial-aggregation-capable signatures
    /// that skip rows with a `NULL` argument.
    #[must_use]
    pub fn new(
        args: Vec<ArgType>,
        returns: ArgType,
        state_fields: Vec<Field>,
        volatility: Volatility,
    ) -> Self {
        Self {
            args,
            returns,
            state_fields,
            volatility,
            supports_partial: true,
            null_handling: NullHandling::PropagateNulls,
        }
    }
}
