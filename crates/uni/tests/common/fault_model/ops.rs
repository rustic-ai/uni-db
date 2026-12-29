// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Operations and the seeded generator that draws them.
//!
//! # Why operations do not depend on the model
//!
//! An epoch runs in a child process, which does not have the model. So every
//! operation names its target by value (a label from [`LABELS`], a key in
//! `0..KEYS`, a fork from `0..FORKS`) and never "an existing row". An
//! operation on something absent is legal and has a defined effect (a `SET`
//! that matches nothing changes nothing; a write to a fork that does not exist
//! is refused by the driver before it reaches the engine). The model
//! interprets every operation; it never needs to steer one.
//!
//! The generator is a pure function of `(seed, steps)`, which is what makes
//! [`super::driver::replay_fault_model`] exact.

// Rust guideline compliant

use proptest::prelude::RngCore;
use proptest::test_runner::{RngAlgorithm, TestRng};
use serde::{Deserialize, Serialize};

use super::registry::{FailpointKind, registry};

/// Labels the operations touch. `A` is declared by the preamble; `B` and `C`
/// start schemaless and may be declared later by DDL.
pub const LABELS: &[&str] = &["A", "B", "C"];

/// Properties a DDL `AddProperty` may declare, besides the row properties.
pub const EXTRA_PROPS: &[&str] = &["p1", "p2"];

/// Every property the model tracks in a label's declaration.
pub const PROP_UNIVERSE: &[&str] = &["k", "v", "uid", "p1", "p2"];

/// Distinct `k` values. Small, so `SET`, `DELETE` and `MERGE` hit rows.
pub const KEYS: u64 = 4;

/// Fork slots: forks are named `f0`, `f1`.
pub const FORKS: u64 = 2;

/// A seed with this bit set also draws [`Op::Relabel`], in place of some
/// [`Op::Set`]. Without it a seed gives the operations it gave before relabels
/// existed, which the pinned seeds of `super::tests` were chosen for.
pub const RELABELS: u64 = 1 << 63;

/// Name of fork slot `i`.
pub fn fork_name(i: u8) -> String {
    format!("f{i}")
}

/// Name the driver gives the index on `label.prop`.
pub fn index_name(label: &str, prop: &str) -> String {
    format!("fm_{label}_{prop}")
}

/// Where a data operation runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Side {
    /// The primary.
    Primary,
    /// Fork slot `i`.
    Fork(u8),
}

/// How a database is (re)opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mode {
    /// A writable handle.
    ReadWrite,
    /// `UniBuilder::read_only`.
    ReadOnly,
}

/// What an armed failpoint does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FpAction {
    /// `return`: the enclosing function fails (error-kind failpoints only).
    Return,
    /// A callback that aborts the process: a crash at that seam.
    Abort,
}

/// The WAL directory an [`Op::IoFault`] replaces with a regular file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WalDir {
    /// `<db>/wal`.
    Primary,
    /// `<db>/storage/wal_forks/<id of fork slot i>`.
    Fork(u8),
}

/// One step of a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// `CREATE (:label {uid, k, v})`.
    Create {
        side: Side,
        label: String,
        uid: i64,
        k: i64,
        v: i64,
    },
    /// `MATCH (n:label {k}) SET n.v = v`.
    Set {
        side: Side,
        label: String,
        k: i64,
        v: i64,
    },
    /// `MATCH (n:label {k}) DETACH DELETE n`.
    Delete { side: Side, label: String, k: i64 },
    /// `MERGE (n:label {k})`, setting `v` either way and `uid` on create.
    Merge {
        side: Side,
        label: String,
        uid: i64,
        k: i64,
        v: i64,
    },
    /// `MATCH (n:label {k}) REMOVE n:label SET n:to`, and `n.v = v` with a `v`.
    Relabel {
        side: Side,
        label: String,
        k: i64,
        to: String,
        v: Option<i64>,
    },
    /// `uni.schema.createLabel`; `valid: false` adds an index with no
    /// property, which the procedure refuses.
    CreateLabel { label: String, valid: bool },
    /// `SchemaBuilder` adding a nullable `Int64` property.
    AddProperty { label: String, prop: String },
    /// `CREATE INDEX fm_<label>_<prop> ...`.
    CreateIndex { label: String, prop: String },
    /// `session.fork(name).new_()`.
    ForkCreate { fork: u8 },
    /// `Uni::flush` or the fork session's `flush`.
    Flush { side: Side },
    /// `db.compaction().compact(label)`.
    Compact { label: String },
    /// Arms a failpoint in the current process, for the rest of its epoch.
    ArmFailpoint {
        name: String,
        action: FpAction,
        once: bool,
    },
    /// Runs `op` while `dir` is a regular file, as the #366 repro does.
    IoFault { dir: WalDir, op: Box<Op> },
    /// Reads the whole state and checks it against the model.
    Query,
    /// `std::process::abort()`.
    Crash,
    /// `Uni::shutdown`.
    Shutdown,
    /// Opens the database in a fresh process. Starts every epoch.
    Reopen(Mode),
}

impl Op {
    /// Whether this op ends an epoch (its process exits after it).
    pub fn ends_epoch(&self) -> bool {
        matches!(self, Op::Crash | Op::Shutdown)
    }

    /// The single-line form used in traces.
    pub fn render(&self) -> String {
        let side = |s: &Side| match s {
            Side::Primary => String::new(),
            Side::Fork(f) => format!("ForkWrite[{}] ", fork_name(*f)),
        };
        match self {
            Op::Create {
                side: s,
                label,
                uid,
                k,
                v,
            } => {
                format!("{}Create(:{label} uid={uid} k={k} v={v})", side(s))
            }
            Op::Set {
                side: s,
                label,
                k,
                v,
            } => format!("{}Set(:{label} k={k} v:={v})", side(s)),
            Op::Delete { side: s, label, k } => format!("{}Delete(:{label} k={k})", side(s)),
            Op::Merge {
                side: s,
                label,
                uid,
                k,
                v,
            } => {
                format!("{}Merge(:{label} k={k} v={v} uid-on-create={uid})", side(s))
            }
            Op::Relabel {
                side: s,
                label,
                k,
                to,
                v,
            } => {
                let write = v.map_or(String::new(), |v| format!(" v:={v}"));
                format!("{}Relabel(:{label} k={k} -> :{to}{write})", side(s))
            }
            Op::CreateLabel { label, valid } => format!(
                "Ddl(CreateLabel {label} {})",
                if *valid { "valid" } else { "INVALID" }
            ),
            Op::AddProperty { label, prop } => format!("Ddl(AddProperty {label}.{prop})"),
            Op::CreateIndex { label, prop } => format!("Ddl(CreateIndex {label}.{prop})"),
            Op::ForkCreate { fork } => format!("ForkCreate({})", fork_name(*fork)),
            Op::Flush {
                side: Side::Primary,
            } => "Flush".into(),
            Op::Flush {
                side: Side::Fork(f),
            } => format!("Flush[{}]", fork_name(*f)),
            Op::Compact { label } => format!("Compact({label})"),
            Op::ArmFailpoint { name, action, once } => format!(
                "ArmFailpoint({name}, {action:?}{})",
                if *once { ", once" } else { "" }
            ),
            Op::IoFault { dir, op } => {
                let d = match dir {
                    WalDir::Primary => "wal".to_string(),
                    WalDir::Fork(f) => format!("wal_forks/<{}>", fork_name(*f)),
                };
                format!("IoFault({d} is a file) {{ {} }}", op.render())
            }
            Op::Query => "Query".into(),
            Op::Crash => "Crash".into(),
            Op::Shutdown => "Shutdown".into(),
            Op::Reopen(m) => format!("Reopen({m:?})"),
        }
    }
}

/// Expands a seed into the 32 bytes `RngAlgorithm::ChaCha` requires.
///
/// SplitMix64, as `metamorphic::dqp::stateful` does, so adjacent seeds give
/// uncorrelated sequences.
fn seed_bytes(seed: u64) -> [u8; 32] {
    let mut state = seed;
    let mut out = [0u8; 32];
    for chunk in out.as_chunks_mut::<8>().0 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        chunk.copy_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    out
}

struct Gen {
    rng: TestRng,
    ops: Vec<Op>,
    /// Whether an error-returning failpoint is armed in the current epoch.
    /// At most one is, so an "injected" error is attributable to it.
    return_armed: bool,
    /// Whether the seed has [`RELABELS`].
    relabels: bool,
}

impl Gen {
    fn below(&mut self, n: u64) -> u64 {
        self.rng.next_u64() % n
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn label(&mut self) -> String {
        LABELS[self.below(LABELS.len() as u64) as usize].to_string()
    }

    fn side(&mut self) -> Side {
        if self.chance(30) {
            Side::Fork(self.below(FORKS) as u8)
        } else {
            Side::Primary
        }
    }

    fn uid(&self) -> i64 {
        // The step index: unique per run, so a replayed write is visible as a
        // duplicate uid rather than an indistinguishable second row.
        self.ops.len() as i64
    }

    fn write(&mut self, side: Side) -> Op {
        let label = self.label();
        let k = self.below(KEYS) as i64;
        let v = self.below(100) as i64;
        let uid = self.uid();
        match self.below(100) {
            0..=54 => Op::Create {
                side,
                label,
                uid,
                k,
                v,
            },
            // Decided by values already drawn, so the rest of the run is that
            // of the seed without the bit.
            55..=74 if self.relabels && v % 2 == 0 => Op::Relabel {
                side,
                label,
                k,
                to: LABELS[uid as usize % LABELS.len()].to_string(),
                v: (v % 4 == 0).then_some(v),
            },
            55..=74 => Op::Set { side, label, k, v },
            75..=86 => Op::Delete { side, label, k },
            _ => Op::Merge {
                side,
                label,
                uid,
                k,
                v,
            },
        }
    }

    fn arm(&mut self) -> Op {
        let fps = registry();
        let fp = &fps[self.below(fps.len() as u64) as usize];
        let action = if fp.kind == FailpointKind::Error && !self.return_armed && self.chance(70) {
            self.return_armed = true;
            FpAction::Return
        } else {
            FpAction::Abort
        };
        let once = self.chance(60);
        Op::ArmFailpoint {
            name: fp.name.clone(),
            action,
            once,
        }
    }

    fn reopen(&mut self, mode: Mode) {
        self.return_armed = false;
        self.ops.push(Op::Reopen(mode));
    }

    /// One read-write step.
    fn rw_step(&mut self) {
        let op = match self.below(100) {
            0..=36 => {
                let s = self.side();
                self.write(s)
            }
            37..=40 => Op::CreateLabel {
                label: self.label(),
                valid: self.chance(50),
            },
            41..=43 => Op::AddProperty {
                label: self.label(),
                prop: EXTRA_PROPS[self.below(EXTRA_PROPS.len() as u64) as usize].into(),
            },
            44..=46 => Op::CreateIndex {
                label: self.label(),
                prop: if self.chance(50) { "k" } else { "v" }.into(),
            },
            47..=50 => Op::ForkCreate {
                fork: self.below(FORKS) as u8,
            },
            51..=56 => {
                let side = if self.chance(75) {
                    Side::Primary
                } else {
                    Side::Fork(self.below(FORKS) as u8)
                };
                Op::Flush { side }
            }
            57..=58 => Op::Compact {
                label: self.label(),
            },
            59..=63 => self.arm(),
            64..=70 => {
                let (dir, side) = if self.chance(60) {
                    (WalDir::Primary, Side::Primary)
                } else {
                    let f = self.below(FORKS) as u8;
                    (WalDir::Fork(f), Side::Fork(f))
                };
                let op = Box::new(self.write(side));
                Op::IoFault { dir, op }
            }
            71..=81 => Op::Query,
            82..=85 => {
                self.ops.push(Op::Crash);
                self.after_epoch();
                return;
            }
            86..=88 => {
                self.ops.push(Op::Shutdown);
                self.after_epoch();
                return;
            }
            _ => {
                let s = self.side();
                self.write(s)
            }
        };
        self.ops.push(op);
    }

    /// The next epoch after a `Crash` or `Shutdown`.
    ///
    /// One in five is read-only: a reopen, a read, a write that must be
    /// refused, and a close. The reopen's own check is the "a read-only view
    /// equals the read-write one" invariant, since the model is the
    /// read-write view.
    fn after_epoch(&mut self) {
        if self.chance(20) {
            self.reopen(Mode::ReadOnly);
            let s = self.side();
            let w = self.write(s);
            self.ops.push(w);
            self.ops.push(Op::Query);
            let end = if self.chance(50) {
                Op::Shutdown
            } else {
                Op::Crash
            };
            self.ops.push(end);
        }
        self.reopen(Mode::ReadWrite);
    }
}

/// The operations of run `seed`: a preamble, about `steps` drawn steps, and a
/// closing sequence that ends every run with a read-write and a read-only
/// reopen.
pub fn generate(seed: u64, steps: usize) -> Vec<Op> {
    let mut g = Gen {
        rng: TestRng::from_seed(RngAlgorithm::ChaCha, &seed_bytes(seed)),
        ops: Vec::with_capacity(steps + 16),
        return_armed: false,
        relabels: seed & RELABELS != 0,
    };
    g.reopen(Mode::ReadWrite);
    g.ops.push(Op::CreateLabel {
        label: "A".into(),
        valid: true,
    });
    while g.ops.len() < steps {
        g.rw_step();
    }
    if !g.ops.last().is_some_and(|o| matches!(o, Op::Reopen(_))) {
        g.ops.push(Op::Shutdown);
        g.reopen(Mode::ReadWrite);
    }
    g.ops.extend([
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadOnly),
        Op::Query,
        Op::Shutdown,
    ]);
    g.ops
}
