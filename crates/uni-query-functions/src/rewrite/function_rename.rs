//! Function-call name substitution.
//!
//! The planner applies `ReplacementScanProvider` function rewrites with it, as
//! an AST pass before logical planning.

// Rust guideline compliant

use anyhow::Result;
use uni_cypher::ast::{Expr, Query};

use super::calls::map_calls_in_query;

/// Walk `query`, calling `rename` on every [`Expr::FunctionCall`] name
/// (post-order: arguments are visited first). When `rename` returns
/// `Some(new_name)`, the call's `name` is replaced. When it returns
/// `None`, the original name is kept.
///
/// # Errors
///
/// The first error `rename` returns.
pub fn rewrite_function_calls_in_query<F>(mut query: Query, rename: &mut F) -> Result<Query>
where
    F: FnMut(&str) -> Result<Option<String>>,
{
    map_calls_in_query(&mut query, &mut |mut call| {
        if let Expr::FunctionCall { name, .. } = &mut call
            && let Some(new_name) = rename(name)?
        {
            *name = new_name;
        }
        Ok(call)
    })?;
    Ok(query)
}
