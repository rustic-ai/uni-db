// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The nesting guard counts what the parser recurses into, and nothing else.
//!
//! It must refuse every way of nesting before the parser starts, since the
//! parser recurses per level and an overflow aborts the process. And it must
//! not count names: `case`, `end`, `list` and `map` are all legal property
//! names, and `end`, `list` and `map` legal variables.

// Rust guideline compliant

use std::process::Stdio;

use uni_cypher::{parse, parse_locy};

const CHILD_ENV: &str = "UNI_CYPHER_CHILD_RUN";

/// Each nests once per repetition of its first part.
const NESTS: &[(&str, &str, &str, &str)] = &[
    ("RETURN ", "{k: ", "1", "}"),
    ("RETURN ", "{end: ", "1", "}"),
    ("RETURN ", "{case: ", "1", "}"),
    ("RETURN ", "{`end`: ", "1", "}"),
    ("RETURN ", "n{end: ", "1", "}"),
    ("RETURN ", "end(", "1", ")"),
    ("RETURN ", "CASE WHEN true THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN n.end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN n:end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN n:A|end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN $end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN a + end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN NOT end THEN ", "1", " END"),
    ("RETURN ", "CASE WHEN a /* ) */ + end THEN ", "1", " END"),
    ("RETURN ", "[1..CASE WHEN a THEN ", "1", " END]"),
    ("RETURN ", "[x IN l | CASE WHEN a THEN ", "1", " END]"),
    ("CREATE LABEL L (p ", "LIST<", "INT", ">)"),
    ("CREATE LABEL L (p ", "MAP<STRING, ", "INT", ">)"),
    ("CREATE LABEL L (p ", "list<map<STRING,  ", "INT", ">>)"),
];

fn refusal(result: Result<(), String>) -> bool {
    result.is_err_and(|e| e.contains("NestingTooDeep"))
}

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

/// Every form is refused at 50,000 levels, in a child on a small stack.
#[test]
fn every_way_to_nest_is_refused_before_parsing() {
    if std::env::var_os(CHILD_ENV).is_none() {
        let out =
            alone("nesting_guard_names_and_types::every_way_to_nest_is_refused_before_parsing")
                .env(CHILD_ENV, "1")
                .stdin(Stdio::null())
                .output()
                .expect("spawn");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "{}: {}",
            out.status,
            err.lines().rev().take(8).collect::<Vec<_>>().join("\n")
        );
        return;
    }
    let assumes = ("", "ASSUME {} THEN ", "QUERY r", "");
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(move || {
            for (prefix, open, leaf, close) in NESTS.iter().chain([&assumes]) {
                eprintln!("{open}");
                let text = format!(
                    "{prefix}{}{leaf}{}",
                    open.repeat(50_000),
                    close.repeat(50_000)
                );
                let locy = parse_locy(&text).map(drop).map_err(|e| e.to_string());
                assert!(refusal(locy.clone()), "locy {open}: {locy:?}");
                if open != &assumes.1 {
                    let cypher = parse(&text).map(drop).map_err(|e| e.to_string());
                    assert!(refusal(cypher.clone()), "cypher {open}: {cypher:?}");
                }
            }
        })
        .expect("spawn")
        .join()
        .expect("no overflow");
}

/// Names and closed constructs do not add up, however many there are.
#[test]
fn names_and_siblings_are_not_nesting() {
    let many = |item: &str, separator: &str| vec![item; 400].join(separator);
    let cypher = [
        format!("MATCH (n) WHERE {} RETURN n", many("n.case = 1", " OR ")),
        format!("MATCH (n) WHERE {} RETURN n", many("n.end = 1", " OR ")),
        format!("MATCH (n) WHERE {} RETURN n", many("n:Case", " OR ")),
        format!("RETURN {}", many("$case", ", ")),
        format!("RETURN {}", many("{case: 1, end: 2}", ", ")),
        format!("RETURN {{{}}}", many("case: 1", ", ")),
        format!("RETURN {}", many("1 AS case", ", ")),
        format!("RETURN {}", many("CASE WHEN n.end THEN 1 END", ", ")),
        format!("RETURN {}", many("CASE n.x WHEN 1 THEN null END", " + ")),
        format!(
            "RETURN {}",
            many("CASE WHEN a THEN [end] ELSE (end) END", ", ")
        ),
        format!(
            "WITH 1 AS list WHERE {} RETURN list",
            many("list<x", " AND ")
        ),
        format!("WITH 1 AS map WHERE {} RETURN map", many("map<3", " AND ")),
        format!(
            "CREATE LABEL L ({})",
            many("p LIST<MAP<STRING, INT>>", ", ")
        ),
    ];
    for query in &cypher {
        // These are long, and the walkers recurse per operand of a chain.
        let query = query.clone();
        std::thread::Builder::new()
            .stack_size(256 << 20)
            .spawn(move || {
                if let Err(e) = parse(&query) {
                    panic!("{query:.80}: {e}");
                }
            })
            .expect("spawn")
            .join()
            .expect("parses");
    }
    let program = many(
        "ASSUME { CREATE (:A) } THEN ASSUME {} THEN MATCH (n) RETURN n",
        " ",
    );
    parse_locy(&program).expect("a long program is not a nested one");
}
