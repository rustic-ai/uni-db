//! Doc-snippet parse harness.
//!
//! Extracts every fenced ```` ```cypher ```` / ```` ```locy ```` block (language
//! tag matched case-insensitively) from the documentation tree and asserts it
//! parses against the real pest grammar, through the same entry points the
//! engine calls first: [`uni_cypher::parse`] for Cypher (what `Session::query`
//! parses) and [`uni_cypher::parse_locy`] for Locy (what the Locy compiler
//! parses). Prose review cannot catch `--` used as a comment (the grammar's
//! `COMMENT` is `//` and `/* */` only, `cypher.pest:6-9`), an index declared as
//! `ON Label (prop)`, or a token the grammar has never had.
//!
//! # Statement splitting
//!
//! The grammar has no statement separator: `;` is not a token, and neither the
//! query API nor the CLI REPL (one line, one statement) accepts several
//! statements in one input. A block is therefore accepted when:
//!
//! 1. the whole block parses as one statement; or
//! 2. (Locy) a leading `MODULE` / `USE` prelude is lifted off and re-attached to
//!    each statement below; then
//! 3. the block splits on blank lines into at least one non-blank chunk, and
//!    every chunk parses whole, or (for a chunk of several one-line statements
//!    with no blank line between them) every non-blank line of it parses.
//!
//! A `;` is never treated as a separator, because no input path accepts it: a
//! block that uses one fails, as it would when pasted into `Session::query`.
//! Comment-only chunks are ignored.
//!
//! # Opting out
//!
//! The only opt-out is an HTML comment on the line before the opening fence
//! (blank lines between them are allowed), invisible in rendered output:
//!
//! ```text
//! <!-- doc-check: skip reason="shows the error a missing label raises" -->
//! ```
//!
//! The reason is mandatory and must be non-empty. Use it only for a snippet that
//! is meant not to parse: a deliberate counter-example, pseudo-syntax, or a
//! fragment with `...` placeholders. A marker without a reason, or in the older
//! `<!-- doctest: skip -->` form, is itself reported as a failure so every skip
//! carries its justification in the doc source.
//!
//! On failure the test prints `path:line: <parser error>` for every failing
//! block (the line is the opening fence), then the count.

use std::fs;
use std::path::{Path, PathBuf};

/// Documentation roots scanned for snippets, relative to the repo root.
const DOC_ROOTS: &[&str] = &["website/docs", "skills/uni-db", "docs"];

/// Prefix of the render-invisible opt-out marker on the line before a fence.
const SKIP_MARKER: &str = "<!-- doc-check: skip";

/// Earlier marker form, which carries no reason and is no longer accepted.
const LEGACY_SKIP_MARKER: &str = "<!-- doctest: skip -->";

#[derive(Debug)]
struct Snippet {
    file: PathBuf,
    /// 1-based line of the opening fence.
    line: usize,
    lang: Lang,
    body: String,
    /// Opt-out state from the marker above the fence.
    skip: Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lang {
    Cypher,
    Locy,
}

/// The opt-out state of a fence, read from the line above it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Skip {
    /// No marker: the block must parse.
    No,
    /// A well-formed marker with its reason.
    Justified(String),
    /// A marker that is malformed or has no reason; reported as a failure.
    Invalid(String),
}

/// Read the opt-out marker from the last non-blank line above a fence.
fn skip_marker(line: &str) -> Skip {
    let line = line.trim();
    if line == LEGACY_SKIP_MARKER {
        return Skip::Invalid(format!(
            "`{LEGACY_SKIP_MARKER}` has no reason; use `<!-- doc-check: skip reason=\"...\" -->`"
        ));
    }
    let Some(rest) = line.strip_prefix(SKIP_MARKER) else {
        return Skip::No;
    };
    let reason = rest
        .trim()
        .strip_suffix("-->")
        .map(str::trim)
        .and_then(|r| r.strip_prefix("reason=\""))
        .and_then(|r| r.strip_suffix('"'))
        .map(str::trim);
    match reason {
        Some(r) if !r.is_empty() => Skip::Justified(r.to_string()),
        _ => Skip::Invalid("doc-check skip marker needs a non-empty `reason=\"...\"`".to_string()),
    }
}

fn repo_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is `<root>/crates/uni-cypher`.
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("repo root above crates/uni-cypher")
        .to_path_buf()
}

fn collect_markdown(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_markdown(&path, out);
        } else if path.extension().is_some_and(|e| e == "md") {
            out.push(path);
        }
    }
}

/// Classify a fence info string, e.g. `Cypher title="x"` -> `Some(Cypher)`.
///
/// Returns `None` for languages we do not check.
fn classify(info: &str) -> Option<Lang> {
    // The language is the first whitespace-delimited token; mkdocs allows
    // trailing attributes such as `title=` and `linenums=`.
    let lang = info.split_whitespace().next()?;
    if lang.eq_ignore_ascii_case("cypher") {
        Some(Lang::Cypher)
    } else if lang.eq_ignore_ascii_case("locy") {
        Some(Lang::Locy)
    } else {
        None
    }
}

fn extract(path: &Path) -> Vec<Snippet> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let all: Vec<&str> = text.lines().collect();
    let mut snippets = Vec::new();
    let mut lines = text.lines().enumerate();

    while let Some((idx, line)) = lines.next() {
        let trimmed = line.trim_start();
        let Some(info) = trimmed.strip_prefix("```") else {
            continue;
        };
        // Opening fence. Consume through the closing fence regardless of
        // whether we intend to check this block, so nested prose containing
        // ``` cannot desynchronise the scanner.
        //
        // Scan back past blank lines for the skip marker, so it may sit above a
        // blank separator rather than jammed against the fence.
        let skip = all[..idx]
            .iter()
            .rev()
            .find(|l| !l.trim().is_empty())
            .map_or(Skip::No, |l| skip_marker(l));
        let lang = classify(info);
        let indent = line.len() - trimmed.len();
        let mut body = String::new();
        for (_, inner) in lines.by_ref() {
            if inner.trim_start().starts_with("```") {
                break;
            }
            // Strip the fence's own indentation so list-nested blocks parse.
            let stripped = if inner.len() >= indent && inner[..indent].trim().is_empty() {
                &inner[indent..]
            } else {
                inner
            };
            body.push_str(stripped);
            body.push('\n');
        }
        if let Some(lang) = lang {
            snippets.push(Snippet {
                file: path.to_path_buf(),
                line: idx + 1,
                lang,
                body,
                skip,
            });
        }
    }
    snippets
}

/// A host-language string literal holding an abbreviated fragment is not
/// checked. Fenced blocks get no such pass: they opt out with a marker.
fn is_elided(body: &str) -> bool {
    body.contains("...") || body.contains('…')
}

/// True if a chunk carries no statement — blank, or comments only.
///
/// `COMMENT` in `cypher.pest:6-9` is `//` and `/* */`; `locy.pest` inherits it
/// by grammar concatenation. A chunk of pure comments parses to nothing and
/// must not be reported as a failure.
fn is_blank(chunk: &str) -> bool {
    chunk.lines().all(|l| {
        let l = l.trim();
        l.is_empty() || l.starts_with("//") || l.starts_with("/*") || l.starts_with('*')
    })
}

/// Split a leading `MODULE x.y` / `USE a.b` prelude off a Locy snippet.
///
/// Returns `(prelude, remainder)`; the prelude is empty when the snippet does
/// not open with one. Comments and blank lines above the prelude are kept with
/// it so the remainder starts at the first real statement.
fn split_locy_prelude(body: &str) -> (String, &str) {
    let mut prelude = Vec::new();
    let mut consumed = 0usize;
    for line in body.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with("//") {
            consumed += line.len() + 1;
            continue;
        }
        let head = t
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        if head == "MODULE" || head == "USE" {
            prelude.push(t.to_string());
            consumed += line.len() + 1;
        } else {
            break;
        }
    }
    if prelude.is_empty() {
        return (String::new(), body);
    }
    (
        prelude.join("\n"),
        body[consumed.min(body.len())..].trim_start_matches('\n'),
    )
}

/// Documentation fences routinely hold several statements in one block,
/// separated by a blank line. `parse`/`parse_locy` accept a single query, so a
/// whole-fence parse is tried first and a blank-line split is the fallback.
fn parses(body: &str, lang: Lang) -> Result<(), String> {
    let parse_one = |s: &str| -> Result<(), String> {
        match lang {
            Lang::Cypher => uni_cypher::parse(s).map(|_| ()).map_err(|e| e.to_string()),
            Lang::Locy => uni_cypher::parse_locy(s)
                .map(|_| ())
                .map_err(|e| e.to_string()),
        }
    };

    if parse_one(body).is_ok() {
        return Ok(());
    }

    // `locy_query` (locy.pest:102) admits at most one `MODULE`/`USE` prelude
    // followed by a *single* query, but a documented module listing naturally
    // shows the prelude once and several rules under it. Lift the prelude off
    // and re-attach it to each statement when splitting below.
    let (prelude, body) = split_locy_prelude(body);
    let reattach = |chunk: &str| -> String {
        if prelude.is_empty() {
            chunk.to_string()
        } else {
            format!("{prelude}\n{chunk}")
        }
    };
    let parse_one = |s: &str| parse_one(&reattach(s));

    if !prelude.is_empty() && parse_one(body).is_ok() {
        return Ok(());
    }

    // Fall back to per-statement parsing, coarse split first: every non-blank
    // blank-line-separated chunk must parse. A chunk may itself hold several
    // statements with no blank line between them (`SHOW INDEXES` / `SHOW
    // CONSTRAINTS`, or a `CREATE LABEL` spanning two lines followed by a
    // `CREATE VECTOR INDEX`), so a chunk is accepted when its non-comment
    // lines partition into consecutive runs that each parse as one statement.
    //
    // Limitation: a broken multi-line statement whose pieces each happen to
    // parse standalone would slip through. The whole-body attempt runs first,
    // so this only ever sees blocks that already failed, and every line must
    // belong to a run that parses.
    let chunk_ok = |c: &str| -> bool {
        if parse_one(c).is_ok() {
            return true;
        }
        let lines: Vec<&str> = c.lines().filter(|l| !is_blank(l)).collect();
        // reachable[i]: lines[..i] partition into statements that parse.
        let mut reachable = vec![false; lines.len() + 1];
        reachable[0] = true;
        for end in 1..=lines.len() {
            reachable[end] = (0..end)
                .rev()
                .any(|start| reachable[start] && parse_one(&lines[start..end].join("\n")).is_ok());
        }
        reachable[lines.len()]
    };

    let chunks: Vec<&str> = body.split("\n\n").filter(|c| !is_blank(c)).collect();
    if !chunks.is_empty() && chunks.iter().all(|c| chunk_ok(c)) {
        return Ok(());
    }

    // Nothing parsed; surface the original whole-body error, which is the most
    // informative one for a reader fixing the doc.
    parse_one(body)
}

fn gather() -> Vec<Snippet> {
    let root = repo_root();
    let mut files = Vec::new();
    for rel in DOC_ROOTS {
        collect_markdown(&root.join(rel), &mut files);
    }
    files.sort();
    files.iter().flat_map(|f| extract(f)).collect()
}

/// Host languages whose fences may embed Cypher in a string literal.
const HOST_LANGS: &[&str] = &["rust", "python", "py", "javascript", "typescript"];

/// Keywords that mark a string literal as Cypher rather than prose.
const CYPHER_KEYWORDS: &[&str] = &[
    "MATCH ",
    "CREATE ",
    "MERGE ",
    "RETURN ",
    "UNWIND ",
    "DETACH DELETE",
];

/// Extract string literals from a host-language fence that look like Cypher.
///
/// Deliberately simple: it finds `"`-delimited runs (and Python `"""` blocks)
/// and keeps the ones containing a Cypher keyword. Cypher embedded this way is
/// a *runtime* failure when wrong — the doc block renders fine and the query
/// blows up at `execute()` — which is why it is worth checking separately from
/// the fenced snippets.
///
/// A Python f-string (`f"..."`) is a template, not the query: `{{` and `}}`
/// are literal braces and each `{expr}` is replaced at runtime. It is checked
/// after the same substitution, with every replacement field standing in as
/// the identifier `x`, which parses wherever an interpolated value, label or
/// property name can appear.
fn embedded_cypher(body: &str) -> Vec<String> {
    let mut found = Vec::new();
    let bytes: Vec<char> = body.chars().collect();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != '"' {
            i += 1;
            continue;
        }
        let mut is_fstring = is_fstring_prefix(&bytes, i);
        // Python triple-quoted block.
        let triple = bytes[i..].starts_with(&['"', '"', '"']);
        let delim_len = if triple { 3 } else { 1 };
        let start = i + delim_len;
        let mut j = start;
        let mut lit = String::new();
        while j < bytes.len() {
            if !triple && bytes[j] == '\\' {
                j += 2;
                lit.push(' ');
                continue;
            }
            let closes = if triple {
                bytes[j..].starts_with(&['"', '"', '"'])
            } else {
                bytes[j] == '"'
            };
            if closes {
                break;
            }
            // Rust and Python both allow a plain `"` literal to span newlines,
            // and multi-line embedded queries are the common case, so do not
            // stop at a line break — only the closing delimiter ends the run.
            lit.push(bytes[j]);
            j += 1;
        }
        i = j + delim_len;
        if is_fstring {
            lit = fill_fstring(&lit);
        }

        // Python/C-style adjacent string concatenation: `"CALL ... " "YIELD ..."`
        // is one query split across literals. Absorb following literals that are
        // separated only by whitespace, else each half is checked in isolation
        // and both fail spuriously.
        loop {
            let mut k = i;
            while k < bytes.len()
                && (bytes[k] == ' ' || bytes[k] == '\n' || bytes[k] == '\t' || bytes[k] == '\r')
            {
                k += 1;
            }
            if k + 1 < bytes.len() && matches!(bytes[k], 'f' | 'F') && bytes[k + 1] == '"' {
                k += 1;
                is_fstring = true;
            } else {
                is_fstring = false;
            }
            if k >= bytes.len() || bytes[k] != '"' {
                break;
            }
            let t2 = bytes[k..].starts_with(&['"', '"', '"']);
            let d2 = if t2 { 3 } else { 1 };
            let mut m = k + d2;
            let mut next = String::new();
            while m < bytes.len() {
                if !t2 && bytes[m] == '\\' {
                    m += 2;
                    next.push(' ');
                    continue;
                }
                let closes = if t2 {
                    bytes[m..].starts_with(&['"', '"', '"'])
                } else {
                    bytes[m] == '"'
                };
                if closes {
                    break;
                }
                next.push(bytes[m]);
                m += 1;
            }
            if is_fstring {
                next = fill_fstring(&next);
            }
            lit.push_str(&next);
            i = m + d2;
        }

        if CYPHER_KEYWORDS.iter().any(|k| lit.contains(k)) {
            found.push(lit);
        }
    }
    found
}

/// Whether the `"` at `quote` opens a Python f-string: it is preceded by a
/// string prefix (`f`, `rf`, `fr`, any case) that is not the tail of an
/// identifier.
fn is_fstring_prefix(chars: &[char], quote: usize) -> bool {
    let mut start = quote;
    while start > 0 && quote - start < 2 && matches!(chars[start - 1], 'f' | 'F' | 'r' | 'R') {
        start -= 1;
    }
    let prefix = &chars[start..quote];
    let standalone = start == 0 || !(chars[start - 1].is_alphanumeric() || chars[start - 1] == '_');
    standalone && prefix.iter().any(|c| matches!(c, 'f' | 'F'))
}

/// Render an f-string template as its runtime text: `{{`/`}}` become braces
/// and each replacement field `{...}` (nesting counted) becomes `x`.
fn fill_fstring(template: &str) -> String {
    let chars: Vec<char> = template.chars().collect();
    let mut out = String::with_capacity(template.len());
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '{' if chars.get(i + 1) == Some(&'{') => {
                out.push('{');
                i += 2;
            }
            '}' if chars.get(i + 1) == Some(&'}') => {
                out.push('}');
                i += 2;
            }
            '{' => {
                let mut depth = 0usize;
                while i < chars.len() {
                    match chars[i] {
                        '{' => depth += 1,
                        '}' => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    i += 1;
                }
                out.push('x');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

#[test]
fn fstring_templates_are_filled_before_parsing() {
    let body = r#"q = f"CREATE (:Drug {{id: '{c['id']}', n: {len(xs)}}})""#;
    assert_eq!(
        embedded_cypher(body),
        vec!["CREATE (:Drug {id: 'x', n: x})"]
    );
    // A plain literal keeps its braces, and an identifier ending in `f` is not
    // a prefix.
    let plain = r#"elf"MATCH (n {id: 1}) RETURN n""#;
    assert_eq!(embedded_cypher(plain), vec!["MATCH (n {id: 1}) RETURN n"]);
}

#[test]
fn embedded_cypher_literals_parse() {
    let root = repo_root();
    let mut files = Vec::new();
    for rel in DOC_ROOTS {
        collect_markdown(&root.join(rel), &mut files);
    }
    files.sort();

    let mut failures = Vec::new();
    let mut checked = 0usize;

    for path in &files {
        let Ok(text) = fs::read_to_string(path) else {
            continue;
        };
        let mut lang: Option<String> = None;
        let mut buf = String::new();
        let mut fence_line = 0usize;
        for (idx, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("```") {
                if lang.as_deref().is_some_and(|l| HOST_LANGS.contains(&l)) {
                    for lit in embedded_cypher(&buf) {
                        if is_elided(&lit) {
                            continue;
                        }
                        checked += 1;
                        // A host-language literal carries no language tag, so
                        // a Locy program (`locy_with("CREATE RULE ...")`) is
                        // indistinguishable from Cypher here. Accept either.
                        if parses(&lit, Lang::Locy).is_ok() {
                            continue;
                        }
                        if let Err(e) = parses(&lit, Lang::Cypher) {
                            let rel = path.strip_prefix(&root).unwrap_or(path);
                            failures.push(format!(
                                "{}:{} {}\n    | {}",
                                rel.display(),
                                fence_line,
                                e,
                                lit.lines().next().unwrap_or("").trim()
                            ));
                        }
                    }
                }
                lang = line
                    .trim_start()
                    .strip_prefix("```")
                    .map(|s| s.split_whitespace().next().unwrap_or("").to_string())
                    .filter(|s| !s.is_empty());
                buf.clear();
                fence_line = idx + 1;
            } else {
                buf.push_str(line);
                buf.push('\n');
            }
        }
    }

    eprintln!(
        "embedded cypher literals: {checked} checked, {} failed",
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} Cypher string literal(s) embedded in host-language doc blocks do not \
         parse — these fail at runtime, not render time:\n\n{}\n",
        failures.len(),
        failures.join("\n")
    );
}

/// One-line summary of a parse error: its first line, the pest
/// `= expected ...` line, and the offending source line, since the first line
/// of a pest error is only its location.
fn error_summary(err: &str) -> String {
    let mut lines = err.lines();
    let mut out = lines.next().unwrap_or("").trim().to_string();
    let rest: Vec<&str> = lines.map(str::trim).collect();
    if let Some(expected) = rest.iter().find(|l| l.starts_with("= ")) {
        out.push(' ');
        out.push_str(expected.trim_start_matches("= "));
    }
    // pest renders the source line as `<n> | <text>`.
    let source = rest.iter().find_map(|l| {
        let (num, text) = l.split_once(" | ")?;
        num.trim().parse::<usize>().ok().map(|_| text.trim())
    });
    if let Some(text) = source {
        out.push_str(" | at: ");
        out.push_str(text);
    }
    out
}

#[test]
fn skip_marker_requires_a_reason() {
    assert_eq!(
        skip_marker(r#"<!-- doc-check: skip reason="counter-example" -->"#),
        Skip::Justified("counter-example".to_string())
    );
    assert!(matches!(
        skip_marker(r#"<!-- doc-check: skip reason="  " -->"#),
        Skip::Invalid(_)
    ));
    assert!(matches!(
        skip_marker("<!-- doc-check: skip -->"),
        Skip::Invalid(_)
    ));
    assert!(matches!(
        skip_marker("<!-- doctest: skip -->"),
        Skip::Invalid(_)
    ));
    assert_eq!(skip_marker("Some prose."), Skip::No);
}

#[test]
fn fence_language_is_case_insensitive() {
    assert_eq!(classify("Cypher"), Some(Lang::Cypher));
    assert_eq!(classify("LOCY title=\"x\""), Some(Lang::Locy));
    assert_eq!(classify("python"), None);
    assert_eq!(classify(""), None);
}

#[test]
fn documented_snippets_parse() {
    let root = repo_root();
    let snippets = gather();
    assert!(
        !snippets.is_empty(),
        "harness found no snippets: the doc roots moved?"
    );

    let mut failures = Vec::new();
    let mut justified = Vec::new();
    let mut checked = 0usize;

    for s in &snippets {
        let rel = s.file.strip_prefix(&root).unwrap_or(&s.file);
        let at = format!("{}:{}", rel.display(), s.line);
        match &s.skip {
            Skip::Justified(reason) => {
                // Listed so a skip that has gone stale (the block parses now)
                // is visible in the log; not a failure, since a counter-example
                // may be valid syntax that fails later, at plan or run time.
                let stale = if parses(&s.body, s.lang).is_ok() {
                    " [parses now]"
                } else {
                    ""
                };
                justified.push(format!("{at}: skipped{stale}: {reason}"));
                continue;
            }
            Skip::Invalid(why) => {
                // Say whether the block parses, so the fix (delete the marker
                // or give it a reason) is evident from the report.
                let state = match parses(&s.body, s.lang) {
                    Ok(()) => "block parses, remove the marker".to_string(),
                    Err(e) => format!("block fails: {}", error_summary(&e)),
                };
                failures.push(format!("{at}: {why} ({state})"));
                continue;
            }
            Skip::No => {}
        }
        checked += 1;
        let Err(e) = parses(&s.body, s.lang) else {
            continue;
        };
        // A ```cypher fence holding Locy is a tagging bug, not a syntax bug:
        // the fix is to retag the fence, not to rewrite the code.
        if s.lang == Lang::Cypher && parses(&s.body, Lang::Locy).is_ok() {
            failures.push(format!(
                "{at}: fence is tagged `cypher` but holds Locy; retag it `locy`"
            ));
            continue;
        }
        failures.push(format!("{at}: [{:?}] {}", s.lang, error_summary(&e)));
    }

    eprintln!(
        "doc snippets: {} total, {} checked, {} skipped with a reason, {} failed",
        snippets.len(),
        checked,
        justified.len(),
        failures.len()
    );
    for j in &justified {
        eprintln!("  {j}");
    }

    assert!(
        failures.is_empty(),
        "{} documentation snippet(s) fail the parse check:\n\n{}\n\n{} failing block(s)\n",
        failures.len(),
        failures.join("\n"),
        failures.len(),
    );
}
