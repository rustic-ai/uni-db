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
    let mut command = if cfg!(windows) {
        let mut command = Command::new(exe);
        command.args(["--exact", test, "--nocapture"]);
        command
    } else {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(format!(
                "ulimit -c 0; ulimit -v {}; exec \"$0\" --exact \"$1\" --nocapture",
                max_vm_mb * 1024
            ))
            .arg(exe)
            .arg(test);
        command
    };
    let mut child = command
        .env(CHILD_ENV, "1")
        // The tail of the output must be the panic, not its backtrace.
        .env_remove("RUST_BACKTRACE")
        .stdin(Stdio::null())
        .stdout(out.try_clone().expect("clone log"))
        .stderr(out)
        .spawn()
        .expect("spawn child");
    #[cfg(windows)]
    let _job = limit::memory(&child, max_vm_mb);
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

/// What `ulimit -v` does elsewhere.
#[cfg(windows)]
mod limit {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::process::Child;

    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_PROCESS_MEMORY,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };

    /// Lets `child` commit `max_mb` MiB at most, while the job is held.
    pub(super) fn memory(child: &Child, max_mb: u64) -> OwnedHandle {
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY;
        limits.ProcessMemoryLimit = usize::try_from(max_mb << 20).expect("fits in memory");
        // SAFETY: a job without a name or attributes; the handle is checked
        // before it is owned, and owned once.
        let job = unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            assert!(!job.is_null(), "{}", std::io::Error::last_os_error());
            OwnedHandle::from_raw_handle(job)
        };
        // SAFETY: both handles are open, and the pointer is to a structure of
        // the kind and size that the call is told.
        let limited = unsafe {
            SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                u32::try_from(size_of_val(&limits)).expect("a small structure"),
            ) != 0
                && AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) != 0
        };
        assert!(limited, "{}", std::io::Error::last_os_error());
        job
    }
}
