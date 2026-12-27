//! Optimizer-rule plugins.

use std::sync::Arc;

use datafusion::optimizer::OptimizerRule;
use datafusion::physical_optimizer::PhysicalOptimizerRule;

/// Phase at which an optimizer rule runs.
///
/// Only [`OptimizerPhase::Physical`] is accepted: the registrar refuses
/// `Logical` and `Both`, because uni plans Cypher and Locy into its own
/// logical plan and never builds a DataFusion logical plan for a logical
/// rule to rewrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OptimizerPhase {
    /// Logical optimizer. Refused at registration.
    Logical,
    /// Physical optimizer: the rule rewrites the finished physical plan.
    Physical,
    /// Both phases. Refused at registration.
    Both,
}

/// A registered optimizer-rule provider.
///
/// A provider declares [`OptimizerPhase::Physical`] and returns its
/// [`PhysicalOptimizerRule`] from [`physical_rule`](Self::physical_rule).
/// The host runs every registered rule on each finished physical plan
/// (Cypher statements and sub-plans, Locy clause bodies, PROFILE; EXPLAIN
/// builds no physical plan), in ascending
/// [`precedence`](Self::precedence), before deadline guards and fetch
/// pushdown. A rule that changes the plan's column names or types (or, when
/// its `schema_check()` is true, the schema at all) fails the query.
pub trait OptimizerRuleProvider: Send + Sync {
    /// A DataFusion logical `OptimizerRule`.
    ///
    /// Never run: logical-phase providers are refused at registration. The
    /// default returns a no-op rule.
    #[deprecated(
        since = "7.0.0",
        note = "logical optimizer rules are refused at registration; implement physical_rule; removed in 8.0.0"
    )]
    fn rule(&self) -> Arc<dyn OptimizerRule + Send + Sync> {
        Arc::new(NoopOptimizerRule)
    }

    /// The DataFusion physical [`PhysicalOptimizerRule`] to apply.
    ///
    /// A provider must return `Some(...)`; `None` is refused at
    /// registration.
    fn physical_rule(&self) -> Option<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        None
    }

    /// Phase the rule runs at.
    fn phase(&self) -> OptimizerPhase;

    /// Ordering: rules with a lower precedence run first; equal precedences
    /// run in registration order.
    fn precedence(&self) -> i32 {
        0
    }
}

/// No-op logical `OptimizerRule` used as the default for
/// [`OptimizerRuleProvider::rule`].
///
/// Returned by the trait's default `rule()` implementation so that
/// physical-only providers do not have to construct a sentinel
/// themselves. The rule is `Bottom-Up` and never transforms the plan.
#[derive(Debug, Default)]
pub struct NoopOptimizerRule;

impl OptimizerRule for NoopOptimizerRule {
    fn name(&self) -> &str {
        "uni_noop_optimizer_rule"
    }

    fn apply_order(&self) -> Option<datafusion::optimizer::ApplyOrder> {
        Some(datafusion::optimizer::ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
        _config: &dyn datafusion::optimizer::OptimizerConfig,
    ) -> Result<
        datafusion::common::tree_node::Transformed<datafusion::logical_expr::LogicalPlan>,
        datafusion::error::DataFusionError,
    > {
        Ok(datafusion::common::tree_node::Transformed::no(plan))
    }
}
