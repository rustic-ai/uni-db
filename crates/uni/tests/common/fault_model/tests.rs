// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The fault model's CI entry points.

// Rust guideline compliant

use super::driver::{RunReport, minimize, print_coverage, run_ops, run_seed};
use super::ops::{FpAction, Mode, Op, RELABELS, Side, WalDir, generate};

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| {
        let v = v.trim();
        match v.strip_prefix("0x") {
            Some(h) => u64::from_str_radix(h, 16).ok(),
            None => v.parse().ok(),
        }
    })
}

/// Runs one fixed PR seed and fails on any divergence, printing the report.
fn pr_seed(seed: u64, steps: usize) {
    let r = run_seed(seed, steps);
    println!("{}", r.render());
    print_coverage(&[&r]);
    assert!(
        r.clean(),
        "fault model seed {seed:#x} ({steps} steps) diverged:\n{}",
        r.render()
    );
}

// ---------------------------------------------------------------------------
// PR set: fixed seeds and traces, about 200 steps in all.
//
// Each failed at 984c1b691 and holds with the K1 fixes; they are how the fixes
// are shown to work, so none is `#[ignore]`d.
//   - `pr_seed_wal_ghost_primary`, `pr_trace_366_primary`: #366, primary WAL.
//   - `pr_seed_wal_ghost_fork`, `pr_trace_366_fork`: #366, fork WAL.
//   - `pr_seed_create_label_ghost`, `pr_trace_create_label_ghost`,
//     `pr_trace_create_label_ghost_residue_nulls_rows`: the
//     `uni.schema.createLabel` catalog ghost (RFC 2026-12-19, section 2, K1).
//   - `pr_trace_crash_in_add_property_then_declaration_reads`: an orphan label
//     table left by a crash inside a declaration (catalog draft).
//   - `pr_trace_open_with_wal_path_a_regular_file_is_refused`: a WAL that is
//     not a directory read as empty (silent loss).
//   - `pr_trace_fork_keeps_*`, `pr_trace_first_flush_*`: fork post-declaration
//     migration and first-flush crash recovery.
// `pr_seed_clean` held at 984c1b691 and must keep holding.
//
// Each seed was chosen because, at 984c1b691, its only divergences were the
// class named in the test (the driver resynchronizes after a divergence and
// keeps checking, so a second defect in the same run would have been reported).
// ---------------------------------------------------------------------------

/// #366 on primary, found by the generator: a write refused by a WAL I/O
/// fault reappears after a later commit and a crash.
#[test]
fn pr_seed_wal_ghost_primary() {
    pr_seed(4004, 30);
}

/// #366 on a fork, found by the generator: the fork WAL replays a refused
/// fork write.
#[test]
fn pr_seed_wal_ghost_fork() {
    pr_seed(4020, 50);
}

/// The createLabel catalog ghost, found by the generator.
#[test]
fn pr_seed_create_label_ghost() {
    pr_seed(4005, 55);
}

/// The createLabel ghost's storage residue (found at seeds 5050 and 5097):
/// the refused declaration does not survive the reopen, but the backfill it
/// ran before failing does, and once the label is declared another way its
/// rows read back with every property NULL. A fix that only restores the
/// catalog leaves this failing.
#[test]
fn pr_trace_create_label_ghost_residue_nulls_rows() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        c("B", 1, 0, 1),
        Op::Flush {
            side: Side::Primary,
        },
        Op::CreateLabel {
            label: "B".into(),
            valid: false,
        },
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::AddProperty {
            label: "B".into(),
            prop: "p1".into(),
        },
        Op::Query,
        Op::Shutdown,
    ]);
}

/// A seed with writes, DDL, forks, failpoints and crashes that holds at HEAD.
#[test]
fn pr_seed_clean() {
    pr_seed(4000, 45);
}

fn ia(uid: i64) -> Op {
    c("A", uid, uid, uid)
}

/// #366's own repro, primary: refused by a WAL fault, then an unrelated
/// commit, then a crash. Live reads are right; the reopen shows the ghost.
#[test]
fn pr_trace_366_primary() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        Op::CreateLabel {
            label: "A".into(),
            valid: true,
        },
        ia(1),
        Op::Flush {
            side: Side::Primary,
        },
        Op::IoFault {
            dir: WalDir::Primary,
            op: Box::new(ia(2)),
        },
        ia(3),
        Op::Query,
        Op::Crash,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// #366 on a fork: the same shape through the fork WAL. A graceful shutdown
/// is enough to show it (RFC 2026-12-19, section 2).
#[test]
fn pr_trace_366_fork() {
    let fw = |uid| Op::Create {
        side: Side::Fork(0),
        label: "A".into(),
        uid,
        k: uid,
        v: uid,
    };
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        Op::CreateLabel {
            label: "A".into(),
            valid: true,
        },
        ia(1),
        Op::ForkCreate { fork: 0 },
        fw(2),
        Op::IoFault {
            dir: WalDir::Fork(0),
            op: Box::new(fw(3)),
        },
        fw(4),
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// The createLabel ghost: the procedure refuses an index with no property,
/// yet the label stays declared, live and after a reopen.
#[test]
fn pr_trace_create_label_ghost() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        Op::CreateLabel {
            label: "B".into(),
            valid: false,
        },
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// Random seeds, for the nightly lane.
///
/// `FAULT_MODEL_SEED` (default: from the clock, printed), `FAULT_MODEL_RUNS`
/// (default 20) and `FAULT_MODEL_STEPS` (default 200). Every run's report is
/// printed with its seed, so a failure replays with `replay_fault_model`.
/// Every second run has [`RELABELS`], and so draws relabels too.
#[test]
#[ignore = "nightly: long randomized fault-model runs (nightly.yml fault-model lane)"]
fn soak_nightly() {
    let base = env_u64("FAULT_MODEL_SEED").unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    });
    let runs = env_u64("FAULT_MODEL_RUNS").unwrap_or(20);
    let steps = env_u64("FAULT_MODEL_STEPS").unwrap_or(200) as usize;
    println!("fault model soak: base seed {base:#x}, {runs} runs x {steps} steps");
    let reports: Vec<RunReport> = (0..runs)
        .map(|i| {
            // The first run keeps the bit as given, so one printed seed
            // replays with `FAULT_MODEL_RUNS=1`.
            let relabels = if i % 2 == 1 { RELABELS } else { 0 };
            run_seed(base.wrapping_add(i) ^ relabels, steps)
        })
        .collect();
    let mut failed = Vec::new();
    for r in &reports {
        println!("{}", r.render());
        if !r.clean() {
            failed.push(format!(
                "{:#x}: {}",
                r.seed.unwrap_or_default(),
                r.divergences
                    .iter()
                    .map(|d| d.class.as_str())
                    .collect::<Vec<_>>()
                    .join("; ")
            ));
        }
    }
    print_coverage(&reports.iter().collect::<Vec<_>>());
    assert!(
        failed.is_empty(),
        "diverging seeds:\n  {}",
        failed.join("\n  ")
    );
}

/// Shrinks a diverging seed's trace: `FAULT_MODEL_SEED`, `FAULT_MODEL_STEPS`
/// and `FAULT_MODEL_MINIMIZE` (a substring of the divergence class to keep).
/// Does nothing without them.
#[test]
#[ignore = "on demand: shrinks a diverging fault-model seed (investigation tool)"]
fn minimize_seed() {
    let (Some(seed), Ok(class)) = (
        env_u64("FAULT_MODEL_SEED"),
        std::env::var("FAULT_MODEL_MINIMIZE"),
    ) else {
        return;
    };
    let steps =
        env_u64("FAULT_MODEL_STEPS").unwrap_or(super::driver::DEFAULT_STEPS as u64) as usize;
    let small = minimize(&generate(seed, steps), &class);
    let r = super::driver::run_ops(&small);
    println!("minimized seed {seed:#x} to {} ops:", small.len());
    for (i, op) in small.iter().enumerate() {
        println!("  {i:>4}  {}{}", op.render(), r.outcome(i));
    }
    println!("{}", r.render());
}

/// Runs an explicit trace and fails with its report on any divergence.
fn trace(ops: Vec<Op>) {
    let r = run_ops(&ops);
    println!("{}", r.render());
    assert!(r.clean(), "trace diverged:\n{}", r.render());
}

fn c(label: &str, uid: i64, k: i64, v: i64) -> Op {
    Op::Create {
        side: Side::Primary,
        label: label.into(),
        uid,
        k,
        v,
    }
}

/// Engine bug the driver found (seeds 1002, 1005, 1031 and others), now
/// fixed: a fork created while a label is schemaless lost its rows of that
/// label at its next open once primary declared it. The fork must keep the
/// view it was created with. See `UniInner::at_fork`'s post-fork label
/// migration; `fork::fork_post_fork_declaration` pins it outside the model.
#[test]
fn pr_trace_fork_keeps_schemaless_rows_after_primary_declares_label() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        c("C", 1, 0, 3),
        Op::ForkCreate { fork: 1 },
        Op::Query,
        Op::CreateLabel {
            label: "C".into(),
            valid: true,
        },
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// The same, seen first through a read-only reopen: the fork was never opened
/// writable after primary's declaration, so nothing has backfilled it yet.
#[test]
fn pr_trace_fork_keeps_schemaless_rows_read_only_reopen() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        c("C", 1, 0, 3),
        Op::ForkCreate { fork: 1 },
        Op::Create {
            side: Side::Fork(1),
            label: "C".into(),
            uid: 2,
            k: 1,
            v: 4,
        },
        Op::CreateLabel {
            label: "C".into(),
            valid: true,
        },
        Op::Shutdown,
        Op::Reopen(Mode::ReadOnly),
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// Engine bug the driver found (seeds 1039, 3083), now fixed: a crash at
/// `flush::before-manifest` during a store's first flush, after it committed
/// tables, left it unopenable ("WAL segments and 1 table(s) but no snapshot
/// manifest"), a gap in the #275 fix. The open now discards the unpublished
/// tables and replays the WAL, which still holds every commit.
#[test]
fn pr_trace_first_flush_crash_after_table_commits_recovers() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        c("C", 1, 0, 41),
        Op::ArmFailpoint {
            name: "flush::before-manifest".into(),
            action: FpAction::Abort,
            once: true,
        },
        Op::AddProperty {
            label: "C".into(),
            prop: "p1".into(),
        },
        Op::Crash,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
}

/// Engine bug found by the driver (seed 4063, minimized): `AddProperty` on a
/// schemaless label with rows, interrupted by a crash at
/// `schema::save::before-put`, leaves storage that a later declaration of the
/// label cannot read ("expected Int64 but found LargeBinary"). A valid
/// `createLabel` after the reopen is enough; no refused DDL is involved.
///
/// Fixed by the catalog draft: a new label's backfill runs only after its
/// catalog save, so the crash leaves no orphan label table for the later
/// declaration to misread.
#[test]
fn pr_trace_crash_in_add_property_then_declaration_reads() {
    trace(vec![
        Op::Reopen(Mode::ReadWrite),
        Op::ArmFailpoint {
            name: "schema::save::before-put".into(),
            action: FpAction::Abort,
            once: true,
        },
        c("B", 1, 0, 44),
        Op::AddProperty {
            label: "B".into(),
            prop: "p2".into(),
        },
        Op::Crash,
        Op::Reopen(Mode::ReadWrite),
        Op::CreateLabel {
            label: "B".into(),
            valid: true,
        },
        Op::Query,
        Op::Shutdown,
    ]);
}

/// Opens a store whose `<db>/wal` is a regular file holding nothing, after a
/// crash left an acknowledged commit only in the WAL. The open must either
/// fail or show the commit; succeeding without it is silent data loss, which
/// is what it did while `LocalFileSystem::list` on a file read as an empty
/// log. A WAL that is not a directory cannot show the commit, so the open must
/// refuse it, naming the WAL (`WriteAheadLog::check_log_directory`).
#[test]
fn pr_trace_open_with_wal_path_a_regular_file_is_refused() {
    use super::child::{ENTRY, Entry, EpochPlan};
    // `corrupt: false` is the control: the same crash, the WAL intact.
    for (mode, corrupt) in [
        (Mode::ReadWrite, false),
        (Mode::ReadWrite, true),
        (Mode::ReadOnly, true),
    ] {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let db = tmp.path().join("db");
        let run = |n: usize, ops: Vec<Op>| -> Vec<Entry> {
            let plan = EpochPlan {
                log: tmp.path().join(format!("e{n}.log")),
                fired: tmp.path().join(format!("e{n}.fired")),
                ops: ops.into_iter().enumerate().collect(),
            };
            let p = tmp.path().join(format!("e{n}.json"));
            std::fs::write(&p, serde_json::to_vec(&plan).expect("plan")).expect("write plan");
            crate::crash_harness::run_child_outcome(
                ENTRY,
                &p.to_string_lossy(),
                &db,
                std::time::Duration::from_secs(120),
            );
            std::fs::read_to_string(&plan.log)
                .unwrap_or_default()
                .lines()
                .map(|l| serde_json::from_str(l).expect("log line"))
                .collect()
        };
        run(
            0,
            vec![
                Op::Reopen(Mode::ReadWrite),
                Op::CreateLabel {
                    label: "A".into(),
                    valid: true,
                },
                Op::Flush {
                    side: Side::Primary,
                },
                c("A", 1, 1, 1),
                Op::Crash,
            ],
        );
        if corrupt {
            std::fs::rename(db.join("wal"), db.join("wal.saved")).expect("move wal");
            std::fs::File::create_new(db.join("wal")).expect("wal as a file");
        }
        let log = run(1, vec![Op::Reopen(mode), Op::Shutdown]);
        let open = log
            .iter()
            .find(|e| e.step == 0 && e.end)
            .expect("reopen logged");
        if let Some(e) = &open.err {
            assert!(corrupt, "control open failed: {e}");
            assert!(
                e.contains("not a directory"),
                "{mode:?} open refused, but not for the WAL directory: {e}"
            );
            continue; // refused loudly: the required outcome
        }
        assert!(
            !corrupt,
            "{mode:?} open succeeded with `<db>/wal` a regular file; it must refuse"
        );
        let rows = open
            .dump
            .as_ref()
            .map(|d| d.primary.clone())
            .unwrap_or_default();
        assert_eq!(
            rows.get("A").cloned().unwrap_or_default(),
            vec![(Some(1), Some(1), Some(1))],
            "{mode:?} open (WAL path a regular file: {corrupt}) succeeded without the acknowledged row"
        );
    }
}

/// `Relabel` of the row with `k` from `A` to `B`.
fn a_to_b(side: Side, k: i64, v: Option<i64>) -> Op {
    Op::Relabel {
        side,
        label: "A".into(),
        k,
        to: "B".into(),
        v,
    }
}

/// Two rows of `A`, flushed, with `A` and `B` declared.
fn two_rows_of_a() -> Vec<Op> {
    let declare = |label: &str| Op::CreateLabel {
        label: label.into(),
        valid: true,
    };
    vec![
        Op::Reopen(Mode::ReadWrite),
        declare("A"),
        declare("B"),
        ia(1),
        ia(2),
        Op::Flush {
            side: Side::Primary,
        },
    ]
}

/// A move and a property write in one flush window: the flush left the row live
/// under the old label, there and after a compaction and a reopen.
#[test]
fn pr_trace_relabel_with_a_property_write() {
    let mut ops = two_rows_of_a();
    ops.extend([
        a_to_b(Side::Primary, 1, Some(9)),
        Op::Query,
        Op::Flush {
            side: Side::Primary,
        },
        Op::Query,
        Op::Compact { label: "A".into() },
        Op::Query,
        Op::Crash,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
        Op::Reopen(Mode::ReadOnly),
        Op::Shutdown,
    ]);
    trace(ops);
}

/// The same, flushed after the log was replayed.
#[test]
fn pr_trace_relabel_with_a_property_write_replayed() {
    let mut ops = two_rows_of_a();
    ops.extend([
        a_to_b(Side::Primary, 1, Some(9)),
        Op::Crash,
        Op::Reopen(Mode::ReadWrite),
        Op::Flush {
            side: Side::Primary,
        },
        Op::Query,
        Op::Shutdown,
    ]);
    trace(ops);
}

/// The same on a fork, over a row it inherited.
#[test]
fn pr_trace_relabel_with_a_property_write_on_a_fork() {
    let mut ops = two_rows_of_a();
    ops.extend([
        Op::ForkCreate { fork: 0 },
        a_to_b(Side::Fork(0), 1, Some(9)),
        Op::Query,
        Op::Flush {
            side: Side::Fork(0),
        },
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
    trace(ops);
}

/// The control: a move alone, there and back, in windows of their own.
#[test]
fn pr_trace_relabel_alone() {
    let flush = || Op::Flush {
        side: Side::Primary,
    };
    let mut ops = two_rows_of_a();
    ops.extend([
        a_to_b(Side::Primary, 1, None),
        flush(),
        Op::Query,
        Op::Relabel {
            side: Side::Primary,
            label: "B".into(),
            k: 1,
            to: "A".into(),
            v: None,
        },
        flush(),
        Op::Query,
        Op::Shutdown,
        Op::Reopen(Mode::ReadWrite),
        Op::Shutdown,
    ]);
    trace(ops);
}

/// A run with relabels among writes, DDL, forks, failpoints and crashes.
#[test]
fn pr_seed_relabels() {
    pr_seed(RELABELS | 4000, 45);
}
