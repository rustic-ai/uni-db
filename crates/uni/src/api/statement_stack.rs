// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Runs a statement with the stack its plan needs.
//!
//! Every entry point that plans or runs a statement goes through
//! [`on_statement_stack`]: see [`uni_query::deep_stack`] for why.

// Rust guideline compliant

use std::future::Future;

use futures::future::Either;
use uni_query::deep_stack::{OnStack, bytes_for};

/// Text shorter than this cannot chain enough to need extra stack.
const SHORT: usize = 256;

/// The extra stack `cypher` needs; 0 for all but very deep statements.
pub(crate) fn stack_for(cypher: &str) -> usize {
    if cypher.len() < SHORT {
        0
    } else {
        bytes_for(uni_cypher::statement_depth(cypher))
    }
}

/// [`stack_for`] a Locy program.
pub(crate) fn stack_for_locy(program: &str) -> usize {
    if program.len() < SHORT {
        0
    } else {
        bytes_for(uni_cypher::locy_statement_depth(program))
    }
}

/// `work`, polled and dropped with `bytes` of stack.
pub(crate) fn on_stack<F: Future>(bytes: usize, work: F) -> Either<F, OnStack<F>> {
    match bytes {
        0 => Either::Left(work),
        bytes => Either::Right(OnStack::new(work, bytes)),
    }
}

/// `work`, which plans or runs `cypher`, with the stack that takes.
pub(crate) fn on_statement_stack<F: Future>(cypher: &str, work: F) -> Either<F, OnStack<F>> {
    on_stack(stack_for(cypher), work)
}
