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
//! 1. the whole block parses as one complete statement; or
//! 2. (Locy) a leading `MODULE` / `USE` prelude is lifted off and re-attached to
//!    each statement below; then
//! 3. the block splits into complete statements: at blank lines, and within what
//!    lies between two of them only before a line that starts a DDL or `CALL`
//!    statement or, in Locy, a command such as `CREATE RULE` or `QUERY`.
//!
//! A statement is complete when it answers, writes or calls something. `MATCH
//! (n:Person) TIMESTAMP AS OF '..'` parses, but the engine refuses it, and as a part
//! of a block it is a piece of a broken statement: accepting it hid a clause
//! written before `RETURN`.
//!
//! A `;` is never treated as a separator, because no input path accepts it: a
//! block that uses one fails, as it would when pasted into `Session::query`.
//! Comment-only chunks are ignored.
//!
//! # Opting out
//!
//! The only opt-out is an HTML comment on the line before the opening fence
//! (blank lines and other comments between them are allowed), invisible in
//! rendered output. On a Python or Rust block it covers the literals in it:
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

use uni_cypher::ast::{Clause, Query};
use uni_cypher::locy_ast::LocyStatement;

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
        } else if path.extension().is_some_and(|e| e == "md")
            // A website build writes a page beside its notebook. It is not a
            // source, and holds the output of the cells.
            && !path.with_extension("ipynb").exists()
        {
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

/// Read the opt-out marker above a fence.
///
/// Blank lines and other one-line comments may stand between the two, such as the
/// `<!-- doc-run: .. -->` markers of the test that runs the examples.
fn skip_above(above: &[&str]) -> Skip {
    above
        .iter()
        .rev()
        .map(|line| line.trim())
        .take_while(|line| line.is_empty() || line.starts_with("<!--"))
        .map(skip_marker)
        .find(|skip| *skip != Skip::No)
        .unwrap_or(Skip::No)
}

/// A fenced block of any language.
#[derive(Debug)]
struct Fence {
    /// 1-based line of the opening fence.
    line: usize,
    /// What follows the opening backticks: the language and attributes.
    info: String,
    body: String,
    /// Opt-out state from the marker above the fence.
    skip: Skip,
}

fn fences(text: &str) -> Vec<Fence> {
    let all: Vec<&str> = text.lines().collect();
    let mut fences = Vec::new();
    let mut lines = text.lines().enumerate();

    while let Some((idx, line)) = lines.next() {
        let trimmed = line.trim_start();
        let Some(info) = trimmed.strip_prefix("```") else {
            continue;
        };
        // Opening fence. Consume through the closing fence regardless of
        // whether we intend to check this block, so nested prose containing
        // ``` cannot desynchronise the scanner.
        let indent = line.len() - trimmed.len();
        let mut body = String::new();
        for (_, inner) in lines.by_ref() {
            if inner.trim_start().starts_with("```") {
                break;
            }
            // Strip the fence's own indentation so list-nested blocks parse.
            let stripped = match inner.get(..indent) {
                Some(margin) if margin.trim().is_empty() => &inner[indent..],
                _ => inner,
            };
            body.push_str(stripped);
            body.push('\n');
        }
        fences.push(Fence {
            line: idx + 1,
            info: info.to_string(),
            body,
            skip: skip_above(&all[..idx]),
        });
    }
    fences
}

fn extract(path: &Path) -> Vec<Snippet> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    fences(&text)
        .into_iter()
        .filter_map(|fence| {
            Some(Snippet {
                file: path.to_path_buf(),
                line: fence.line,
                lang: classify(&fence.info)?,
                body: fence.body,
                skip: fence.skip,
            })
        })
        .collect()
}

/// What a `...` in a host-language literal may stand for.
///
/// Enough to complete an abbreviated clause, rule body, pattern or expression.
const ELISION_FILLS: &[&str] = &[
    "",
    "x",
    "(x)",
    "KEY x",
    "MATCH (x)",
    "MATCH (x) YIELD KEY x",
    "MATCH (x) RETURN x",
];

/// Most elisions of one literal that are filled independently of each other.
///
/// Three need `7^3 = 343` parses of a short text; a literal with more gets the
/// same fill for each.
const MAX_INDEPENDENT_FILLS: usize = 3;

/// Check a host-language literal, which may leave parts out as `...` or `…`.
///
/// An abbreviated literal is right if some filling parses: what it does spell out
/// (`DERIVE risk(x) :- ...`) must exist. Fenced blocks get no such pass: they opt
/// out with a marker.
///
/// A literal carries no language tag, so a Locy program (`locy_with("CREATE RULE
/// ...")`) cannot be told from Cypher and either is accepted.
///
/// # Errors
///
/// Returns the Cypher parser's message for the literal as written.
fn check_literal(literal: &str) -> Result<(), String> {
    let parses_as_either =
        |text: &str| parses(text, Lang::Locy).or_else(|_| parses(text, Lang::Cypher));

    let whole = parses_as_either(literal);
    let normalized = literal.replace('…', "...");
    let parts: Vec<&str> = normalized.split("...").collect();
    let elisions = parts.len() - 1;
    if whole.is_ok() || elisions == 0 {
        return whole;
    }

    let independent = elisions <= MAX_INDEPENDENT_FILLS;
    let base = ELISION_FILLS.len();
    let combinations = if independent {
        (0..elisions).fold(1, |n, _| n * base)
    } else {
        base
    };
    let filled = (0..combinations).any(|mut combination| {
        let mut text = parts[0].to_string();
        for part in &parts[1..] {
            text.push_str(ELISION_FILLS[combination % base]);
            text.push_str(part);
            if independent {
                combination /= base;
            }
        }
        parses_as_either(&text).is_ok()
    });
    if filled { Ok(()) } else { whole }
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

/// Whether a query answers, writes or calls something.
///
/// The parser accepts one that ends in `MATCH`, `UNWIND` or `WITH`; the planner
/// does not.
fn is_complete(query: &Query) -> bool {
    match query {
        Query::Schema(_) => true,
        Query::Explain(inner) | Query::TimeTravel { query: inner, .. } => is_complete(inner),
        Query::Union { left, right, .. } => is_complete(left) && is_complete(right),
        Query::Single(statement) => !matches!(
            statement.clauses.last(),
            None | Some(
                Clause::Match(_) | Clause::Unwind(_) | Clause::With(_) | Clause::WithRecursive(_)
            )
        ),
    }
}

/// Parse one statement, and refuse an incomplete one.
///
/// # Errors
///
/// Returns the parser's message, or says that the statement does nothing.
fn parse_statement(text: &str, lang: Lang) -> Result<(), String> {
    let complete = match lang {
        Lang::Cypher => is_complete(&uni_cypher::parse(text).map_err(|e| e.to_string())?),
        // Consecutive Cypher clauses are one Locy statement, so each is complete.
        Lang::Locy => uni_cypher::parse_locy(text)
            .map_err(|e| e.to_string())?
            .statements
            .iter()
            .all(|statement| match statement {
                LocyStatement::Cypher(query) => is_complete(query),
                _ => true,
            }),
    };
    if complete {
        Ok(())
    } else {
        Err("a statement ends without RETURN, a write or a CALL".to_string())
    }
}

/// Whether a line starts a statement before which a block may be split.
///
/// These are the DDL and `CALL` statements, and in Locy its own commands. Never a
/// clause such as `RETURN`, `WHERE` or `YIELD`, which continues the lines above.
/// The runner of the examples (`bindings/uni-db/tests/test_doc_examples.py`)
/// splits before the same Cypher lines.
fn starts_statement(line: &str, lang: Lang) -> bool {
    let upper = line.to_ascii_uppercase();
    let mut words = upper
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty());
    // A line that opens with `)` or `}` continues a statement.
    if !upper
        .trim_start()
        .starts_with(|c: char| c.is_ascii_alphabetic())
    {
        return false;
    }
    let first = words.next().unwrap_or("");
    let mut second = words.next().unwrap_or("");
    if first == "CREATE" && second == "OR" {
        second = words.nth(1).unwrap_or("");
    }
    let ddl = match first {
        "CREATE" => matches!(
            second,
            "VECTOR" | "FULLTEXT" | "JSON" | "INVERTED" | "INDEX" | "CONSTRAINT" | "LABEL" | "EDGE"
        ),
        "DROP" | "ALTER" | "SHOW" | "VACUUM" | "CHECKPOINT" | "BACKUP" | "COPY" | "CALL" => true,
        _ => false,
    };
    let command = lang == Lang::Locy
        && match first {
            "CREATE" => matches!(second, "RULE" | "MODEL"),
            "DERIVE" | "QUERY" | "ASSUME" | "ABDUCE" | "EXPLAIN" | "CALIBRATE" | "VALIDATE" => true,
            _ => false,
        };
    ddl || command
}

/// Check a documented block, which may hold several statements.
///
/// `parse` and `parse_locy` accept a single query, so the whole block is tried
/// first and its parts after that. The module documentation has the rules.
///
/// # Errors
///
/// Returns the parser's message for the whole block.
fn parses(body: &str, lang: Lang) -> Result<(), String> {
    let parse_one = |s: &str| parse_statement(s, lang);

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

    // Fall back to per-statement parsing: every chunk between blank lines must be
    // a complete statement, or lines that partition into consecutive runs, each a
    // complete statement and all but the first opened by `starts_statement`.
    let chunk_ok = |c: &str| -> bool {
        if parse_one(c).is_ok() {
            return true;
        }
        let lines: Vec<&str> = c.lines().filter(|l| !is_blank(l)).collect();
        // reachable[i]: lines[..i] partition into statements that parse.
        let mut reachable = vec![false; lines.len() + 1];
        reachable[0] = true;
        for end in 1..=lines.len() {
            reachable[end] = (0..end).rev().any(|start| {
                reachable[start]
                    && (start == 0 || starts_statement(lines[start], lang))
                    && parse_one(&lines[start..end].join("\n")).is_ok()
            });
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

/// Text that marks a string literal as Cypher or Locy rather than prose.
///
/// `:-` is no operator of either. It marks a rule written in another notation,
/// which is a mistake here (`DERIVE risk(x) :- ...`).
const CYPHER_KEYWORDS: &[&str] = &[
    "MATCH ",
    "CREATE ",
    "MERGE ",
    "RETURN ",
    "UNWIND ",
    "DETACH DELETE",
    "DERIVE ",
    "ASSUME ",
    "ABDUCE ",
    "QUERY ",
    ":-",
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
        let mut lit;
        (lit, i) = literal_at(&bytes, i);

        // Python/C-style adjacent string concatenation: `"CALL ... " "YIELD ..."`
        // is one query split across literals. Absorb following literals that are
        // separated only by whitespace, else each half is checked in isolation
        // and both fail spuriously.
        loop {
            let mut k = i;
            while matches!(bytes.get(k), Some(' ' | '\n' | '\t' | '\r')) {
                k += 1;
            }
            if matches!(bytes.get(k), Some('f' | 'F')) && bytes.get(k + 1) == Some(&'"') {
                k += 1;
            }
            if bytes.get(k) != Some(&'"') {
                break;
            }
            let (next, end) = literal_at(&bytes, k);
            lit.push_str(&next);
            i = end;
        }

        if CYPHER_KEYWORDS.iter().any(|k| lit.contains(k)) {
            found.push(lit);
        }
    }
    found
}

/// Read the literal whose opening `"` is at `quote`; answer with it and its end.
///
/// The end is the index after the closing delimiter. A Python `"""` literal and a
/// Rust raw one (`r#"..."#`) hold plain `"`. An escape becomes a space, except in a
/// Rust raw literal, which has none.
fn literal_at(chars: &[char], quote: usize) -> (String, usize) {
    let hashes = raw_hashes(chars, quote);
    let quotes = if hashes == 0 && chars[quote..].starts_with(&['"'; 3]) {
        3
    } else {
        1
    };
    let mut delimiter = vec!['"'; quotes];
    delimiter.extend(std::iter::repeat_n('#', hashes));

    let mut text = String::new();
    let mut at = quote + quotes;
    // Rust and Python both allow a plain `"` literal to span newlines, and
    // multi-line embedded queries are the common case, so a line break does not
    // end the run; only the closing delimiter does.
    while at < chars.len() && !chars[at..].starts_with(&delimiter) {
        if hashes == 0 && quotes == 1 && chars[at] == '\\' {
            text.push(' ');
            at += 2;
        } else {
            text.push(chars[at]);
            at += 1;
        }
    }
    if is_fstring_prefix(chars, quote) {
        text = fill_fstring(&text);
    }
    (text, at + delimiter.len())
}

/// Count the `#` of a Rust raw literal (`r##"`) before the `"` at `quote`.
///
/// Answers 0 when it opens another kind of literal.
fn raw_hashes(chars: &[char], quote: usize) -> usize {
    let hashes = chars[..quote]
        .iter()
        .rev()
        .take_while(|&&c| c == '#')
        .count();
    if chars[..quote - hashes].last() == Some(&'r') {
        hashes
    } else {
        0
    }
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
fn a_raw_literal_ends_at_its_own_delimiter() {
    let body = r###"q = r#"MATCH (n {s: "x"}) RETURN n"#; p = "MATCH (m) RETURN m""###;
    assert_eq!(
        embedded_cypher(body),
        vec![r#"MATCH (n {s: "x"}) RETURN n"#, "MATCH (m) RETURN m"]
    );
}

#[test]
fn abbreviated_literals_are_checked() {
    for right in [
        "CREATE ...",
        "CREATE RULE r AS ...",
        "CREATE RULE r AS … YIELD …",
        "MATCH (n) RETURN ...",
        "... ASSUME { CREATE (:Marker) } THEN { QUERY r }",
        "MATCH (n:Person) RETURN n",
    ] {
        assert_eq!(check_literal(right), Ok(()), "{right}");
    }
    for wrong in [
        "DERIVE similar_to(x, y) :- ...",
        "risk(x) :- ...",
        "MATCH (n) RETRUN ...",
        "MATCH (n) TIMESTAMP AS OF '...' RETURN n",
    ] {
        assert!(check_literal(wrong).is_err(), "{wrong}");
    }
    // A rule in another notation is found as a literal to check, too.
    assert_eq!(
        embedded_cypher(r#"tx.add_rule("risk(x) :- ...")"#),
        vec!["risk(x) :- ..."]
    );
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
        let rel = path.strip_prefix(&root).unwrap_or(path);
        for fence in fences(&text) {
            let lang = fence.info.split_whitespace().next().unwrap_or("");
            if !HOST_LANGS.contains(&lang) {
                continue;
            }
            let at = format!("{}:{}", rel.display(), fence.line);
            match &fence.skip {
                Skip::Justified(_) => continue,
                Skip::Invalid(why) => failures.push(format!("{at} {why}")),
                Skip::No => {}
            }
            for literal in embedded_cypher(&fence.body) {
                checked += 1;
                if let Err(e) = check_literal(&literal) {
                    let first = literal.trim().lines().next().unwrap_or("");
                    failures.push(format!("{at} {e}\n    | {first}"));
                }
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
fn a_skip_marker_is_found_above_other_comments() {
    let text = "<!-- doc-check: skip reason=\"a signature\" -->\n\
                <!-- doc-run: cypher -->\n\n```cypher\nCALL f(x [, y])\n```\n\n```locy\nx\n```\n";
    let skips: Vec<Skip> = fences(text).into_iter().map(|f| f.skip).collect();
    assert_eq!(
        skips,
        vec![Skip::Justified("a signature".to_string()), Skip::No]
    );
}

#[test]
fn fence_language_is_case_insensitive() {
    assert_eq!(classify("Cypher"), Some(Lang::Cypher));
    assert_eq!(classify("LOCY title=\"x\""), Some(Lang::Locy));
    assert_eq!(classify("python"), None);
    assert_eq!(classify(""), None);
}

#[test]
fn a_misplaced_time_travel_clause_is_an_error() {
    // Each line parses alone, so splitting before `RETURN` accepted the block.
    for block in [
        "MATCH (n:Person) TIMESTAMP AS OF '2026-01-01T00:00:00Z'\nRETURN n.name, n.age",
        "MATCH (n:Person) VERSION AS OF 'x'\nWHERE n.age > 1\nRETURN n",
        "MATCH (n:Person) TIMESTAMP AS OF '2026-01-01T00:00:00Z'\n\nRETURN n.name",
    ] {
        assert!(parses(block, Lang::Cypher).is_err(), "{block}");
    }
    let right = "MATCH (n:Person)\nRETURN n.name, n.age TIMESTAMP AS OF '2026-01-01T00:00:00Z'";
    assert_eq!(parses(right, Lang::Cypher), Ok(()));
}

#[test]
fn a_block_splits_only_into_complete_statements() {
    for right in [
        "CREATE LABEL A (n STRING)\nCREATE INDEX i FOR (a:A)\nON (a.n)\nSHOW INDEXES",
        "MATCH (n) RETURN n\nCALL uni.schema.labels()\nYIELD label\nRETURN label",
        "// First\nMATCH (n) RETURN n\n\n// Second\nMATCH (m)\nDELETE m",
    ] {
        assert_eq!(parses(right, Lang::Cypher), Ok(()), "{right}");
    }
    for wrong in [
        "CREATE LABEL A (n STRING)\nMATCH (n) RETURN n",
        "CREATE LABEL A (n STRING)\n\nMATCH (n:A)",
        "MATCH (n) RETURN n;\n\nMATCH (m) RETURN m",
        "MATCH (n:A)",
        "UNWIND [1] AS x\nCALL uni.schema.labels() YIELD label RETRUN label",
    ] {
        assert!(parses(wrong, Lang::Cypher).is_err(), "{wrong}");
    }
    let commands = "CREATE RULE r AS MATCH (n) YIELD KEY n\n\nQUERY r\nDERIVE r";
    assert_eq!(parses(commands, Lang::Locy), Ok(()));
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
