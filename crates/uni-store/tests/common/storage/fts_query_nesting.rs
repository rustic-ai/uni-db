// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The nesting limit of a full-text query, on input that used to overflow the
//! stack. Each shape runs in a child process, since an overflow aborts it.

// Rust guideline compliant

use std::process::Stdio;

use uni_store::backend::fts_query::parse_fts_query;

/// This binary, to run the test `name` alone, for 120 seconds at most.
///
/// Where there is no shell the test runner's own limit has to do.
fn alone(name: &str) -> std::process::Command {
    let exe = std::env::current_exe().expect("current exe");
    if cfg!(not(unix)) {
        let mut command = std::process::Command::new(exe);
        command.args(["--exact", name, "--nocapture"]);
        return command;
    }
    let mut command = std::process::Command::new("sh");
    command
        .arg("-c")
        .arg("ulimit -c 0; exec timeout 120 \"$0\" --exact \"$1\" --nocapture")
        .arg(exe)
        .arg(name);
    command
}

/// Parentheses and negations nested 100,000 deep are refused.
#[test]
fn deeply_nested_query_is_refused() {
    const CHILD_ENV: &str = "UNI_TEST_CHILD";
    const NAME: &str = "storage::fts_query_nesting::deeply_nested_query_is_refused";
    if let Some(shape) = std::env::var_os(CHILD_ENV) {
        let n = 100_000;
        let q = if shape == "parens" {
            format!("{}a{}", "(".repeat(n), ")".repeat(n))
        } else if shape == "not" {
            format!("b {}a", "NOT ".repeat(n))
        } else {
            format!("b {}a{}", "-(c ".repeat(n), ")".repeat(n))
        };
        let err = parse_fts_query(&q).expect_err("refused").to_string();
        assert!(
            err.contains("64 levels"),
            "{}",
            &err[err.len().saturating_sub(200)..]
        );
        assert!(err.len() < 1_000, "the error repeats the whole query");
        return;
    }
    let mut failed = Vec::new();
    for shape in ["parens", "not", "minus"] {
        let out = alone(NAME)
            .env(CHILD_ENV, shape)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("running 1 test"),
            "child ran nothing: {stdout}"
        );
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            failed.push(format!(
                "{shape}: {}: {}",
                out.status,
                &err[err.floor_char_boundary(err.len().saturating_sub(300))..]
            ));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
