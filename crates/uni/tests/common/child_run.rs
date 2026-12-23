// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Runs one test of this binary in a child process, with a time and memory cap.
//!
//! For defects whose symptom is a hang, a stack overflow or memory running
//! out: in the child each is an observation, in this process it would take the
//! whole run (or the machine) down with it.

// Rust guideline compliant

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const CHILD_ENV: &str = "UNI_CHILD_RUN";

/// How a child process ended.
#[derive(Debug)]
pub(crate) enum ChildEnd {
    /// Exited 0.
    Passed,
    /// Exited non-zero or by signal; the status and the tail of its output.
    Failed(String),
    /// Killed at the timeout.
    TimedOut,
}

/// Whether this process is the child [`run_in_child`] spawned.
pub(crate) fn is_child() -> bool {
    std::env::var_os(CHILD_ENV).is_some()
}

/// Runs the test named `test` (its module path in this binary) in a child
/// whose address space is limited to `max_vm_mb`.
///
/// # Panics
///
/// Panics if the child cannot be spawned or did not run exactly that test.
pub(crate) fn run_in_child(test: &str, timeout: Duration, max_vm_mb: u64) -> ChildEnd {
    let dir = tempfile::tempdir().expect("tempdir");
    let log = dir.path().join("out");
    let out = std::fs::File::create(&log).expect("log file");
    let exe = std::env::current_exe().expect("current exe");
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(format!(
            "ulimit -c 0; ulimit -v {}; exec \"$0\" --exact \"$1\" --nocapture",
            max_vm_mb * 1024
        ))
        .arg(exe)
        .arg(test)
        .env(CHILD_ENV, "1")
        // The tail of the output must be the panic, not its backtrace.
        .env_remove("RUST_BACKTRACE")
        .stdin(Stdio::null())
        .stdout(out.try_clone().expect("clone log"))
        .stderr(out)
        .spawn()
        .expect("spawn child");
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait().expect("wait") {
            let text =
                String::from_utf8_lossy(&std::fs::read(&log).unwrap_or_default()).to_string();
            assert!(
                text.contains("running 1 test"),
                "child did not run {test}: {text}"
            );
            if status.success() {
                return ChildEnd::Passed;
            }
            let lines: Vec<&str> = text.lines().collect();
            let tail = lines[lines.len().saturating_sub(12)..].join("\n");
            return ChildEnd::Failed(format!("{status}\n{tail}"));
        }
        if start.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            return ChildEnd::TimedOut;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
