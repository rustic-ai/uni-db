// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The names an expression of a Locy clause reads, and what it needs of a row.
//!
//! The compiler replaces names too, so how it is done lives in
//! [`uni_locy::scoped_names`].

use uni_cypher::ast::Expr;

pub(crate) use uni_locy::scoped_names::{OuterNames, replace_outer_names};

/// Whether `expr` reads only columns that hold what they show.
///
/// That is no node (`is_node` tells which names are), no part of a value and no
/// scope of its own: an expression that needs nothing but the row's columns.
pub(crate) fn reads_plain_columns(expr: &Expr, is_node: &dyn Fn(&str) -> bool) -> bool {
    match expr {
        Expr::Variable(name) => !is_node(name),
        Expr::Property(..)
        | Expr::ListComprehension { .. }
        | Expr::Quantifier { .. }
        | Expr::Reduce { .. }
        | Expr::PatternComprehension { .. }
        | Expr::MapProjection { .. }
        | Expr::Exists { .. }
        | Expr::CountSubquery(_)
        | Expr::CollectSubquery(_) => false,
        other => {
            let mut plain = true;
            other.for_each_child(&mut |child| {
                plain = plain && reads_plain_columns(child, is_node);
            });
            plain
        }
    }
}
