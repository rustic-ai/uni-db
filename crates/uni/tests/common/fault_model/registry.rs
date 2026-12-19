// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The failpoint registry: every `fail_point!` name in non-test code.
//!
//! The list lives in `failpoints.txt` beside this file, so the Python source
//! guard (`scripts/ci/check_source_patterns.py`) reads the same bytes as this
//! module. [`failpoint_registry_is_complete`] scans source the way
//! `plan_shape::gate` scans for operators and fails on a name that is in
//! source but not listed (a seam the fault model would never arm) or listed
//! but gone from source (a seam it would arm for nothing).
//!
//! # What "non-test code" means here
//!
//! Files under a `tests/`, `benches/`, `examples/` or `fuzz/` directory are
//! skipped, and so is everything in a file after its first `#[cfg(test)]`
//! module, which is where this workspace puts unit tests. A `fail_point!` on a
//! line that starts a `//` comment before it is prose, not a seam.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// The checked-in list, one `<name> <kind>` per line.
const REGISTRY_TEXT: &str = include_str!("failpoints.txt");

/// Source roots scanned for `fail_point!`.
const SCAN_ROOTS: &[&str] = &["crates", "bindings"];

/// Directory names whose contents are test or tool code, never production.
const SKIP_DIRS: &[&str] = &["tests", "benches", "examples", "fuzz", "target"];

/// What a failpoint can do when armed, read from its macro form.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FailpointKind {
    /// `fail_point!("name")`: only a callback or a panic acts there.
    Bare,
    /// A closure returning an error: `return` makes the operation fail.
    Error,
    /// A closure returning an ordinary value: `return` overrides a value.
    Value,
}

impl FailpointKind {
    /// Whether the macro form has a closure (all kinds but [`Self::Bare`]).
    pub fn has_closure(self) -> bool {
        !matches!(self, Self::Bare)
    }
}

/// One registered failpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failpoint {
    /// The name passed to `fail_point!`.
    pub name: String,
    /// The macro form, which decides the actions worth arming.
    pub kind: FailpointKind,
}

/// Parses `failpoints.txt`.
///
/// # Panics
///
/// On a malformed line, which is a broken checked-in file.
pub fn registry() -> Vec<Failpoint> {
    REGISTRY_TEXT
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| {
            let mut it = l.split_whitespace();
            let name = it.next().expect("name").to_string();
            let kind = match it.next() {
                Some("bare") => FailpointKind::Bare,
                Some("error") => FailpointKind::Error,
                Some("value") => FailpointKind::Value,
                other => panic!("failpoints.txt: bad kind {other:?} on line {l:?}"),
            };
            assert!(it.next().is_none(), "failpoints.txt: extra field on {l:?}");
            Failpoint { name, kind }
        })
        .collect()
}

fn repo_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is `crates/uni`.
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("repo root is two levels above crates/uni")
        .to_path_buf()
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            let skip = p
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| SKIP_DIRS.contains(&n));
            if !skip {
                rust_files(&p, out);
            }
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

/// Byte offset of the first `#[cfg(test)]` that introduces a `mod`, if any.
fn test_module_start(text: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(rel) = text[from..].find("#[cfg(test)]") {
        let at = from + rel;
        let rest = text[at + "#[cfg(test)]".len()..].trim_start();
        let rest = rest
            .strip_prefix("pub(crate)")
            .or_else(|| rest.strip_prefix("pub"))
            .unwrap_or(rest)
            .trim_start();
        if rest.starts_with("mod ") {
            return Some(at);
        }
        from = at + 1;
    }
    None
}

/// Every failpoint site in `text`: name and whether it has a closure.
///
/// Two forms declare a seam: the `fail_point!` macro, and a direct
/// `fail::eval("name", ..)` call, which always has a closure and is used where
/// the armed action is code of its own (a stall, an error after a side
/// effect). A scanner that knew only the macro left every `fail::eval` seam
/// out of the registry, so the fault model never armed it.
///
/// A hand-rolled scanner rather than a regex (no regex dev-dependency). A
/// formatting this does not parse shows up as a *missing* name, so it fails
/// the gate rather than exempting a seam.
pub fn sites_in(text: &str) -> Vec<(String, bool)> {
    const MARKERS: &[&str] = &["fail_point!", "fail::eval"];
    let end = test_module_start(text).unwrap_or(text.len());
    let mut found: Vec<(usize, String, bool)> = Vec::new();
    for marker in MARKERS {
        let mut from = 0;
        while let Some(rel) = text[from..end].find(marker) {
            let at = from + rel;
            from = at + marker.len();
            let line_start = text[..at].rfind('\n').map_or(0, |i| i + 1);
            if text[line_start..at].contains("//") {
                continue;
            }
            let rest = text[from..].trim_start();
            let Some(rest) = rest.strip_prefix('(') else {
                continue;
            };
            let rest = rest.trim_start();
            let Some(rest) = rest.strip_prefix('"') else {
                continue;
            };
            let Some(close) = rest.find('"') else {
                continue;
            };
            let name = rest[..close].to_string();
            let after = rest[close + 1..].trim_start();
            found.push((at, name, after.starts_with(',')));
        }
    }
    found.sort_by_key(|(at, _, _)| *at);
    found
        .into_iter()
        .map(|(_, name, closure)| (name, closure))
        .collect()
}

/// Every failpoint in non-test source under the repo: name to closure-ness.
///
/// A name used both with and without a closure maps to `None`.
pub fn failpoints_in_source() -> BTreeMap<String, Option<bool>> {
    let root = repo_root();
    let mut files = Vec::new();
    for r in SCAN_ROOTS {
        rust_files(&root.join(r), &mut files);
    }
    let mut found: BTreeMap<String, Option<bool>> = BTreeMap::new();
    for f in files {
        let Ok(text) = std::fs::read_to_string(&f) else {
            continue;
        };
        for (name, closure) in sites_in(&text) {
            found
                .entry(name)
                .and_modify(|c| {
                    if *c != Some(closure) {
                        *c = None;
                    }
                })
                .or_insert(Some(closure));
        }
    }
    found
}

/// The registry names every seam in source, and nothing else.
///
/// Runs without a database and without the `failpoints` feature, so it sits in
/// the ordinary test lane: a new `fail_point!` fails the PR that adds it until
/// it is listed, which is what puts it into the fault model's search space.
#[test]
fn failpoint_registry_is_complete() {
    let source = failpoints_in_source();
    let listed = registry();
    let listed_names: BTreeSet<&str> = listed.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        listed_names.len(),
        listed.len(),
        "failpoints.txt lists a name twice"
    );

    let mut problems = Vec::new();
    for (name, closure) in &source {
        match listed.iter().find(|f| &f.name == name) {
            None => problems.push(format!(
                "missing: `{name}` is in source, not in failpoints.txt"
            )),
            Some(f) => match closure {
                None => problems.push(format!(
                    "`{name}` is used both with and without a closure; give each form its own name"
                )),
                Some(c) if *c != f.kind.has_closure() => problems.push(format!(
                    "`{name}` is listed as {:?} but its macro {} a closure",
                    f.kind,
                    if *c { "has" } else { "has no" }
                )),
                Some(_) => {}
            },
        }
    }
    for f in &listed {
        if !source.contains_key(&f.name) {
            problems.push(format!(
                "stale: `{}` is listed but no longer in source",
                f.name
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "failpoint registry drift (crates/uni/tests/common/fault_model/failpoints.txt):\n  {}",
        problems.join("\n  ")
    );
    // Anti-vacuity: a scanner that found nothing would pass the loop above.
    assert!(
        source.len() >= 50,
        "only {} failpoints found in source; the scanner is broken",
        source.len()
    );
}

/// The scanner sees through formatting and skips prose and unit tests.
#[test]
fn failpoint_scanner_reads_every_form() {
    let text = r#"
fn a() { fail::fail_point!("x::bare"); }
fn b() { fail_point!(
    "x::closure",
    |_| Err(e)
); }
// fail_point!("x::in-comment");
fn d() { if fail::eval("x::eval", |_| ()).is_some() {} }
// if fail::eval("x::eval-in-comment", |_| ()).is_some() {}
#[cfg(test)]
mod tests { fn c() { fail_point!("x::in-test"); fail::eval("x::eval-in-test", |_| ()); } }
"#;
    assert_eq!(
        sites_in(text),
        vec![
            ("x::bare".to_string(), false),
            ("x::closure".to_string(), true),
            ("x::eval".to_string(), true)
        ]
    );
}
