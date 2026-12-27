// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Fault-model state machine (RFC 2026-12-19, §6.1; defect class K1).
//!
//! # What it checks
//!
//! The existing crash and failpoint suites each assert what the *failing*
//! operation returns. None runs "fail, then an unrelated success, then crash
//! or reopen", which is the shape of every K1 defect: an error path that undid
//! the bookkeeping of a failed operation but not its effects (#366's WAL
//! batch restored into the retry buffer; `uni.schema.createLabel` declaring
//! the label before failing). This driver runs seeded random sequences of
//! writes, DDL, forks, flushes, compactions, armed failpoints, WAL I/O faults,
//! real crashes and reopens, and checks the engine against a model that only
//! ever applies operations the engine acknowledged. See [`driver`] for the
//! invariant.
//!
//! # Layout
//!
//! - [`registry`]: the checked-in list of every `fail_point!` name, and the
//!   test that keeps it complete. Compiled in every configuration.
//! - [`ops`]: operations and the seeded generator.
//! - [`model`]: the model state and how an acknowledged op changes it.
//! - [`child`]: the child process that runs one epoch and logs outcomes.
//! - [`driver`]: the parent that runs epochs, checks, and reports.
//!
//! # CI
//!
//! - Every merge (`ci.yml`, `failpoints` job): the `pr_seed_*` tests, fixed seeds,
//!   about 200 steps in all.
//! - Nightly (`nightly.yml`, `fault-model` job): [`soak_nightly`], random
//!   seeds, `#[ignore]`d here and selected by that lane.
//!
//! # Reproducing a failure
//!
//! Every report names its seed. `replay_fault_model(seed)` (with
//! `FAULT_MODEL_STEPS` if the run used another budget) re-runs it;
//! `FAULT_MODEL_MINIMIZE=<class substring>` on [`minimize_seed`] shrinks it.

// Rust guideline compliant

// The binary allows `clippy::all` for its older groups; this one is new code
// and is held to the lints.
#![warn(clippy::all)]

pub mod registry;

#[cfg(all(unix, feature = "failpoints"))]
pub mod child;
#[cfg(all(unix, feature = "failpoints"))]
pub mod driver;
#[cfg(all(unix, feature = "failpoints"))]
pub mod model;
#[cfg(all(unix, feature = "failpoints"))]
pub mod ops;

#[cfg(all(unix, feature = "failpoints"))]
pub use driver::replay_fault_model;

#[cfg(all(unix, feature = "failpoints"))]
mod tests;
