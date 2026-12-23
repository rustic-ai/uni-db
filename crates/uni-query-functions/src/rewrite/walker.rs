use crate::rewrite::calls::{map_calls_in_expr, map_calls_in_query};
/// Expression tree walker for applying rewrite rules
use crate::rewrite::context::RewriteContext;
use crate::rewrite::error::RewriteError;
use crate::rewrite::registry::RewriteRegistry;
use uni_cypher::ast::{Expr, Query};

/// Walks expression trees and applies rewrite rules
pub struct ExpressionWalker<'a> {
    registry: &'a RewriteRegistry,
    context: RewriteContext,
}

impl<'a> ExpressionWalker<'a> {
    /// Create a new expression walker
    pub fn new(registry: &'a RewriteRegistry, context: RewriteContext) -> Self {
        Self { registry, context }
    }

    /// Get the rewrite context (for accessing statistics)
    pub fn context(&self) -> &RewriteContext {
        &self.context
    }

    /// Get a mutable reference to the rewrite context
    pub fn context_mut(&mut self) -> &mut RewriteContext {
        &mut self.context
    }

    /// Take ownership of the context (for retrieving statistics)
    pub fn into_context(self) -> RewriteContext {
        self.context
    }

    /// Rewrite every function call of a query, in every clause and subquery.
    pub fn rewrite_query(&mut self, mut query: Query) -> Query {
        map_calls_in_query(&mut query, &mut |call| Ok(self.rewrite_call(call)))
            .expect("the rule-driven rewrite does not fail");
        query
    }

    /// Rewrite every function call of an expression.
    pub fn rewrite_expr(&mut self, mut expr: Expr) -> Expr {
        map_calls_in_expr(&mut expr, &mut |call| Ok(self.rewrite_call(call)))
            .expect("the rule-driven rewrite does not fail");
        expr
    }

    /// Apply the rule for a function call, whose arguments are already rewritten.
    fn rewrite_call(&mut self, call: Expr) -> Expr {
        let Expr::FunctionCall {
            name,
            args: rewritten_args,
            distinct,
            window_spec,
        } = call
        else {
            return call;
        };

        // Record that we visited this function
        self.context.stats.record_visit();

        // Helper to construct fallback function call
        let make_fallback = |name, args| Expr::FunctionCall {
            name,
            args,
            distinct,
            window_spec: window_spec.clone(),
        };

        // Check if we have a rewrite rule for this function
        let Some(rule) = self.registry.get_rule(&name) else {
            return make_fallback(name, rewritten_args);
        };

        // Validate arguments
        if let Err(e) = rule.validate_args(&rewritten_args) {
            self.context.stats.record_failure(&name, e);
            if self.context.config.verbose_logging {
                tracing::debug!(
                    "Rewrite validation failed for {}: {:?}",
                    name,
                    self.context.stats.errors.last()
                );
            }
            return make_fallback(name, rewritten_args);
        }

        // Check if rule is applicable in current context
        if !rule.is_applicable(&self.context) {
            let error = RewriteError::NotApplicable {
                reason: "Context requirements not met".to_string(),
            };
            self.context.stats.record_failure(&name, error);
            if self.context.config.verbose_logging {
                tracing::debug!("Rewrite not applicable for {}", name);
            }
            return make_fallback(name, rewritten_args);
        }

        // Apply rewrite
        match rule.rewrite(rewritten_args.clone(), &self.context) {
            Ok(rewritten_expr) => {
                self.context.stats.record_success(&name);
                if self.context.config.verbose_logging {
                    tracing::debug!("Rewrote function call: {} -> {:?}", name, rewritten_expr);
                } else {
                    tracing::info!("Rewrote function: {}", name);
                }
                rewritten_expr
            }
            Err(e) => {
                self.context.stats.record_failure(&name, e);
                if self.context.config.verbose_logging {
                    tracing::debug!(
                        "Rewrite failed for {}: {:?}",
                        name,
                        self.context.stats.errors.last()
                    );
                }
                make_fallback(name, rewritten_args)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rewrite::context::RewriteConfig;
    use uni_cypher::ast::CypherLiteral;

    #[test]
    fn test_walker_visits_nested_expressions() {
        let registry = RewriteRegistry::new();
        let config = RewriteConfig::default();
        let mut walker = ExpressionWalker::new(&registry, RewriteContext::with_config(config));

        // Nested expression with function calls
        let expr = Expr::BinaryOp {
            left: Box::new(Expr::FunctionCall {
                name: "func1".into(),
                args: vec![Expr::Literal(CypherLiteral::Integer(1))],
                distinct: false,
                window_spec: None,
            }),
            op: uni_cypher::ast::BinaryOp::And,
            right: Box::new(Expr::FunctionCall {
                name: "func2".into(),
                args: vec![Expr::Literal(CypherLiteral::Integer(2))],
                distinct: false,
                window_spec: None,
            }),
        };

        let _ = walker.rewrite_expr(expr);

        // Both function calls should have been visited
        assert_eq!(walker.context().stats.functions_visited, 2);
    }

    #[test]
    fn test_walker_fallback_without_rules() {
        let registry = RewriteRegistry::new();
        let config = RewriteConfig::default();
        let mut walker = ExpressionWalker::new(&registry, RewriteContext::with_config(config));

        let original = Expr::FunctionCall {
            name: "unknown".into(),
            args: vec![Expr::Literal(CypherLiteral::Integer(1))],
            distinct: false,
            window_spec: None,
        };

        let rewritten = walker.rewrite_expr(original.clone());

        // Should return unchanged (but with potentially rewritten arguments)
        assert!(matches!(rewritten, Expr::FunctionCall { name, .. } if name == "unknown"));
        assert_eq!(walker.context().stats.functions_visited, 1);
    }
}
