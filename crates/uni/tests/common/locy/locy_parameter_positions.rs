// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `$parameter` means its value in every position of every Locy command.
//!
//! openCypher keeps parameters and variables apart: `$x` is never the
//! variable `x` (openCypher 9 reference, "Parameters"). So a program that
//! reads a parameter answers as the program with the value written in its
//! place, whatever the parameter is called.
//!
//! `DERIVE`, `EXPLAIN RULE` and `ABDUCE` evaluated their conditions, `ALONG`
//! values and property maps without the parameters and failed; and every
//! command that evaluates in memory asked the row's columns first, so a
//! parameter named like a column silently read the column.
//!
//! Each position below runs three times (value written out, a parameter with
//! a name nothing else has, a parameter named like a column of the row) in a
//! transaction, in a session with `tx.apply`, and as a prepared program. The
//! expected answers are worked out from the graph.

// Rust guideline compliant

use anyhow::{Context, Result, bail};
use uni_common::Value;
use uni_db::Uni;
use uni_db::locy::{CommandResult, FactRow, LocyResult};
use uni_locy::Modification;

/// `a1 -E(5)-> b1` and `a2 -F(7)-> b2`.
const GRAPH: &str = "CREATE (:A {n: 'a1'})-[:E {w: 5}]->(:B {n: 'b1'}), \
     (:A {n: 'a2'})-[:F {w: 7}]->(:B {n: 'b2'})";

/// One fact per relationship of [`GRAPH`].
const Y: &str = "CREATE RULE y AS MATCH (a:A)-[e]->(b:B) YIELD KEY a, KEY b, e.w AS w\n";

/// One `X` per relationship of [`GRAPH`].
const R: &str = "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) DERIVE (a)-[:X]->(b)\n";

/// The relationships a program added to [`GRAPH`].
const ADDED: &str = "MATCH (x)-[r]->(y) WHERE NOT type(r) IN ['E', 'F'] \
     RETURN type(r) AS t, x.n AS x, y.n AS y, r.w AS w";

/// Where a program's parameter stands, marked `<p>` in `program`.
struct Position {
    name: &'static str,
    program: String,
    value: Value,
    /// A column of the row the parameter is evaluated beside.
    column: &'static str,
    /// The sorted lines of [`observe`].
    expected: &'static [&'static str],
}

/// How the parameter's value reaches the program.
#[derive(Debug, Clone, Copy)]
enum Spelling {
    WrittenOut,
    UnusedName,
    ColumnName,
}

#[derive(Debug, Clone, Copy)]
enum Mode {
    Transaction,
    Session,
    Prepared,
}

/// A position whose parameter is the text `value`.
fn position(
    name: &'static str,
    program: String,
    value: &str,
    column: &'static str,
    expected: &'static [&'static str],
) -> Position {
    Position {
        name,
        program,
        value: Value::from(value),
        column,
        expected,
    }
}

fn positions() -> Vec<Position> {
    vec![
        // The rule body, evaluated by the fixpoint.
        position(
            "rule WHERE",
            "CREATE RULE y AS MATCH (a:A)-[e]->(b:B) WHERE a.n = <p> YIELD KEY a, e.w AS w\n\
             QUERY y RETURN a.n AS n, w"
                .into(),
            "a1",
            "a",
            &["n=a1 w=5"],
        ),
        position(
            "rule YIELD",
            "CREATE RULE y AS MATCH (a:A)-[e]->(b:B) YIELD KEY a, <p> AS v\n\
             QUERY y RETURN a.n AS n, v"
                .into(),
            "P",
            "a",
            &["n=a1 v=P", "n=a2 v=P"],
        ),
        position(
            "rule ALONG",
            "CREATE RULE y AS MATCH (a:A)-[e]->(b:B) ALONG c = <p> YIELD KEY a, c AS v\n\
             QUERY y RETURN a.n AS n, v"
                .into(),
            "P",
            "a",
            &["n=a1 v=P", "n=a2 v=P"],
        ),
        // DERIVE.
        position(
            "DERIVE rule WHERE",
            "CREATE RULE r AS MATCH (a:A)-[e]->(b:B) WHERE a.n = <p> DERIVE (a)-[:X]->(b)\n\
             DERIVE r"
                .into(),
            "a1",
            "a",
            &["added a1-X->b1", "affected 1"],
        ),
        position(
            "DERIVE rule WHERE over a reference's variable",
            format!(
                "{Y}CREATE RULE r AS MATCH (a:A) WHERE a IS y TO q, q.n <> <p> \
                 DERIVE (a)-[:X]->(q)\nDERIVE r"
            ),
            "b1",
            "q",
            &["added a2-X->b2", "affected 1"],
        ),
        position(
            "DERIVE rule ALONG",
            "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) ALONG c = <p> \
             DERIVE (a)-[:X]->(NEW z:Z {n: c})\nDERIVE r"
                .into(),
            "P",
            "a",
            &["added a1-X->P", "affected 1"],
        ),
        position(
            "DERIVE NEW node map",
            "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) \
             DERIVE (a)-[:X]->(NEW z:Z {n: <p>})\nDERIVE r"
                .into(),
            "P",
            "b",
            &["added a1-X->P", "affected 1"],
        ),
        position(
            "DERIVE relationship map",
            "CREATE RULE r AS MATCH (a:A)-[e:E]->(b:B) DERIVE (a)-[:X {w: <p>}]->(b)\n\
             DERIVE r"
                .into(),
            "P",
            "b",
            &["added a1-X->b1 w=P", "affected 1"],
        ),
        position(
            "DERIVE WHERE",
            format!("{R}DERIVE r WHERE a.n = <p>"),
            "a1",
            "a",
            &["added a1-X->b1", "affected 1"],
        ),
        // QUERY.
        position(
            "QUERY WHERE",
            format!("{Y}QUERY y WHERE a.n = <p> RETURN w"),
            "a1",
            "a",
            &["w=5"],
        ),
        position(
            "QUERY RETURN",
            format!("{Y}QUERY y WHERE a.n = 'a1' RETURN <p> AS p"),
            "P",
            "a",
            &["p=P"],
        ),
        Position {
            name: "QUERY LIMIT",
            program: format!("{Y}QUERY y RETURN a.n AS n ORDER BY n LIMIT <p>"),
            value: Value::Int(1),
            column: "w",
            expected: &["n=a1"],
        },
        // EXPLAIN RULE.
        position(
            "EXPLAIN RULE WHERE",
            format!("{Y}EXPLAIN RULE y WHERE a.n = <p>"),
            "a1",
            "a",
            &["explains a1"],
        ),
        position(
            "EXPLAIN RULE, rule WHERE over a reference's variable",
            format!(
                "{Y}CREATE RULE t AS MATCH (a:A) WHERE a IS y TO q, q.n <> <p> YIELD KEY a\n\
                 EXPLAIN RULE t"
            ),
            "b1",
            "q",
            &["explains a2"],
        ),
        // ABDUCE.
        position(
            "ABDUCE WHERE",
            format!("{Y}ABDUCE NOT y WHERE a.n = <p>"),
            "a1",
            "a",
            &["removes E"],
        ),
        position(
            "ABDUCE, rule WHERE over a reference's variable",
            format!(
                "{Y}CREATE RULE t AS MATCH (a:A) WHERE a IS y TO q, q.n <> <p> YIELD KEY a\n\
                 ABDUCE NOT t"
            ),
            "b1",
            "q",
            &["removes F"],
        ),
        position(
            "ABDUCE, rule ALONG",
            "CREATE RULE t AS MATCH (a:A)-[e]->(b:B) ALONG c = <p> YIELD KEY a, c AS c\n\
             ABDUCE NOT t WHERE a.n = 'a1'"
                .into(),
            "P",
            "a",
            &["removes E"],
        ),
        position(
            "ABDUCE, rule YIELD",
            "CREATE RULE t AS MATCH (a:A)-[e]->(b:B) YIELD KEY a, <p> AS c\n\
             ABDUCE NOT t WHERE a.n = 'a1'"
                .into(),
            "P",
            "a",
            &["removes E"],
        ),
        // ASSUME: its mutation, and commands of its body.
        position(
            "ASSUME mutation",
            format!(
                "{Y}ASSUME {{ MATCH (a:A) WHERE a.n = <p> DETACH DELETE a }} \
                 THEN {{ QUERY y RETURN a.n AS n }}"
            ),
            "a1",
            "a",
            &["n=a2"],
        ),
        position(
            "ASSUME body QUERY",
            format!("{Y}ASSUME {{ CREATE (:Q) }} THEN {{ QUERY y WHERE a.n = <p> RETURN w }}"),
            "a1",
            "a",
            &["w=5"],
        ),
        position(
            "ASSUME body DERIVE",
            format!("{R}ASSUME {{ CREATE (:Q) }} THEN {{ DERIVE r WHERE a.n = <p> }}"),
            "a1",
            "a",
            &["affected 1"],
        ),
        position(
            "ASSUME body EXPLAIN RULE",
            format!("{Y}ASSUME {{ CREATE (:Q) }} THEN {{ EXPLAIN RULE y WHERE a.n = <p> }}"),
            "a1",
            "a",
            &["explains a1"],
        ),
        // Cypher commands.
        position(
            "Cypher read",
            format!("{Y}MATCH (a:A) WHERE a.n = <p> RETURN a.n AS n"),
            "a1",
            "a",
            &["n=a1"],
        ),
        position(
            "Cypher write",
            format!("{Y}MATCH (a:A) WHERE a.n = 'a1' CREATE (a)-[:X {{w: <p>}}]->(a)"),
            "P",
            "a",
            &["added a1-X->a1 w=P"],
        ),
    ]
}

/// `value` without the noise of its type.
fn text(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "null".to_string(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Int(i)) => i.to_string(),
        Some(other) => format!("{other:?}"),
    }
}

/// `row` as `column=value` cells, by column.
fn row_line(row: &FactRow) -> String {
    let mut cells: Vec<String> = row
        .iter()
        .map(|(column, value)| format!("{column}={}", text(Some(value))))
        .collect();
    cells.sort();
    cells.join(" ")
}

/// The property `n` of the node `value` is.
fn name_of(value: Option<&Value>) -> String {
    match value {
        Some(Value::Node(node)) => text(node.properties.get("n")),
        Some(Value::Map(map)) => text(map.get("n")),
        other => format!("not a node: {other:?}"),
    }
}

/// What `results` say: rows, affected counts, the subject of each explained
/// fact, and the type of each relationship ABDUCE proposes to remove.
fn observe(results: &[CommandResult], lines: &mut Vec<String>) -> Result<()> {
    for result in results {
        match result {
            CommandResult::Query(rows) | CommandResult::Cypher(rows) => {
                lines.extend(rows.iter().map(row_line));
            }
            CommandResult::Derive { affected } => lines.push(format!("affected {affected}")),
            CommandResult::Assume { results, .. } => observe(results, lines)?,
            CommandResult::Explain(root) => lines.extend(
                root.children
                    .iter()
                    .map(|fact| format!("explains {}", name_of(fact.bindings.get("a")))),
            ),
            CommandResult::Abduce(found) => {
                lines.extend(found.modifications.iter().filter_map(|candidate| {
                    match &candidate.modification {
                        Modification::RemoveEdge { edge_type, .. } => {
                            Some(format!("removes {edge_type}"))
                        }
                        _ => None,
                    }
                }))
            }
            other => bail!("unexpected result {other:?}"),
        }
    }
    Ok(())
}

/// Runs `position` and returns its sorted observations, those of the
/// relationships it added included.
async fn run(position: &Position, spelling: Spelling, mode: Mode) -> Result<Vec<String>> {
    let (written, parameter) = match (spelling, &position.value) {
        (Spelling::WrittenOut, Value::Int(i)) => (i.to_string(), None),
        (Spelling::WrittenOut, Value::String(s)) => (format!("'{s}'"), None),
        (Spelling::WrittenOut, other) => bail!("no literal for {other:?}"),
        (Spelling::UnusedName, _) => ("$nowhere_else".to_string(), Some("nowhere_else")),
        (Spelling::ColumnName, _) => (format!("${}", position.column), Some(position.column)),
    };
    let program = position.program.replace("<p>", &written);
    let params: Vec<(&str, Value)> = parameter
        .map(|name| (name, position.value.clone()))
        .into_iter()
        .collect();

    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let seed = session.tx().await?;
    seed.execute(GRAPH).await?;
    seed.commit().await?;

    let tx = session.tx().await?;
    let result: LocyResult = match mode {
        Mode::Transaction => {
            tx.locy_with(&program)
                .params(params.iter().cloned())
                .run()
                .await?
        }
        Mode::Session => {
            db.session()
                .locy_with(&program)
                .params(params.iter().cloned())
                .run()
                .await?
        }
        Mode::Prepared => {
            db.session()
                .prepare_locy(&program)
                .await?
                .execute(&params)
                .await?
        }
    };
    if let Some(derived) = result.derived_fact_set.clone() {
        tx.apply(derived).await.context("tx.apply")?;
    }
    tx.commit().await?;

    let mut lines = Vec::new();
    observe(&result.command_results, &mut lines)?;
    for row in session.query(ADDED).await?.rows() {
        let mut line = format!(
            "added {}-{}->{}",
            text(row.value("x")),
            text(row.value("t")),
            text(row.value("y"))
        );
        if !matches!(row.value("w"), None | Some(Value::Null)) {
            line.push_str(&format!(" w={}", text(row.value("w"))));
        }
        lines.push(line);
    }
    lines.sort();
    Ok(lines)
}

/// Holds every position, in every mode, to its expected answer.
async fn check(spelling: Spelling) -> Result<()> {
    let mut failures = Vec::new();
    for position in positions() {
        for mode in [Mode::Transaction, Mode::Session, Mode::Prepared] {
            match run(&position, spelling, mode).await {
                Ok(lines) if lines == position.expected => {}
                Ok(lines) => failures.push(format!(
                    "{} ({mode:?}): expected {:?}, got {lines:?}",
                    position.name, position.expected
                )),
                Err(e) => failures.push(format!("{} ({mode:?}): {e:#}", position.name)),
            }
        }
    }
    if !failures.is_empty() {
        bail!(
            "{spelling:?}: {} failures:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
    Ok(())
}

/// The control: the expected answers are those of the value written out.
#[tokio::test]
async fn a_value_written_out_is_read_in_every_position() -> Result<()> {
    check(Spelling::WrittenOut).await
}

#[tokio::test]
async fn a_parameter_is_read_in_every_position() -> Result<()> {
    check(Spelling::UnusedName).await
}

#[tokio::test]
async fn a_parameter_named_like_a_column_is_still_the_parameter() -> Result<()> {
    check(Spelling::ColumnName).await
}
