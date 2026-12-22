//! Built-in DataFusion optimizer rules (M5h).
//!
//! [`PushdownNegotiationRule`] lets storage backends / catalog tables that
//! opt into the [`uni_plugin::traits::pushdown`] marker traits negotiate
//! filter pushdown with DataFusion's logical optimizer. It is a *logical*
//! rule, and uni plans Cypher and Locy into its own logical plan, so it is
//! not registered with the plugin registry (which refuses logical rules).
//! Use it in your own DataFusion `SessionContext` over a
//! [`PushdownAwareTable`].
//
// Rust guideline compliant

pub mod pushdown_negotiation;

pub use pushdown_negotiation::{
    PushdownAwareTable, PushdownMarkers, PushdownNegotiationProvider, PushdownNegotiationRule,
};
