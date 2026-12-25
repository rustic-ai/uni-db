// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The order of `ORDER BY`, `min`, `max` and windows, and the answers of `<`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use super::*;

const TEXT: Owner = Owner("issue 378", "R2 text shaped like a date");
const ORDER: Owner = Owner("B2", "R2 order");
/// `[null, 0.0 / 0.0]` fails while its type is worked out.
const NULL_FIRST: Owner = Owner("unplanned", "a list literal with null before a float");
const MARKED: Owner = Owner("B2", "R2 maps with a marker key");

/// `(less, greater)` under orderability: OC9 pp. 29-31, ReturnOrderBy1
/// \[9\]-\[12\], Aggregation2 \[9\]-\[12\]. `n` is a node, `r` a relationship.
const ASCENDING: &[(&str, &str, Owner)] = &[
    // map < node < relationship < list < path < string < boolean < number <
    // NaN < null (ReturnOrderBy1 [11]).
    ("{a: 'map'}", "[]", ORDER),
    ("{a: 'map'}", "n", ORDER),
    ("n", "r", ORDER),
    ("r", "[1]", ORDER),
    ("['a']", "'a'", ORDER),
    ("'text'", "false", ORDER),
    ("false", "true", ORDER),
    ("true", "-1", ORDER),
    ("1.5", "0.0 / 0.0", ORDER),
    ("1.0 / 0.0", "0.0 / 0.0", ORDER),
    ("0.0 / 0.0", "null", ORDER),
    ("1", "null", ORDER),
    // Inside one kind: ReturnOrderBy1 [1]-[10].
    ("-1", "1.5", ORDER),
    ("9007199254740992.0", "9007199254740993", ORDER),
    ("'a'", "'aa'", ORDER),
    ("[]", "[1]", ORDER),
    ("[1]", "[2]", ORDER),
    ("['a']", "[1]", ORDER),
    ("[1]", "[1, null]", ORDER),
    ("[1, 'a']", "[1, null]", ORDER),
    ("[null, 1]", "[null, 2]", ORDER),
    ("date('2020-01-01')", "date('2020-01-02')", ORDER),
    // By instant, against the local parts.
    (
        "datetime('2020-01-01T11:00+02:00')",
        "datetime('2020-01-01T10:00Z')",
        ORDER,
    ),
    // A key does not make a map an entity.
    ("{_type: 'x'}", "n", MARKED),
    ("{_type: 'x'}", "[]", MARKED),
    // Text compares as text (Comparison3 [5]-[8]).
    ("'10'", "'9'", TEXT),
    ("'P1M'", "'P30D'", TEXT),
    ("'P30D'", "'P4D'", TEXT),
    ("'2020-01-01T09:00-05:00'", "'2020-01-01T10:00Z'", TEXT),
];

/// `(a < b, answer)`: Comparison2 \[3\]-\[6\], Comparison3, OC9 pp. 27-28.
const LESS: &[(&str, &str, Option<bool>, Owner)] = &[
    ("[1, 0]", "[1]", Some(false), ORDER),
    ("[1]", "[1, null]", Some(true), ORDER),
    ("[1, 2]", "[1, null]", None, ORDER),
    ("[1, 2]", "[3, null]", Some(true), ORDER),
    ("[null, 1]", "[null, 2]", None, ORDER),
    ("[1, 'a']", "[1, null]", None, ORDER),
    ("1", "'a'", None, ORDER),
    ("true", "1", None, ORDER),
    ("false", "true", Some(true), ORDER),
    ("0.0 / 0.0", "1", Some(false), ORDER),
    ("0.0 / 0.0", "'a'", None, ORDER),
    ("9007199254740992.0", "9007199254740993", Some(true), ORDER),
    ("'10'", "'9'", Some(true), TEXT),
    ("'09:30+05:00'", "'10:00+01:00'", Some(true), TEXT),
    ("'10:00Z'", "'11:00+05:00'", Some(true), TEXT),
    ("'P30D'", "'P4D'", Some(true), TEXT),
    (
        "date('2020-01-01')",
        "datetime('2020-01-02T00:00Z')",
        None,
        ORDER,
    ),
];

/// `owner` for a route of the Locy engine, unless its row waits on an issue.
fn locy_owner(owner: Owner) -> Owner {
    if owner.0 == TEXT.0 {
        owner
    } else {
        Owner("B3", owner.1)
    }
}

/// The rows of a query as one answer.
fn sorted(rows: std::result::Result<Vec<Value>, String>) -> Answer {
    rows.map(Value::List)
}

async fn check_order(sheet: &mut Sheet, db: &Uni, a: &str, b: &str, owner: Owner) -> Result<()> {
    let s = &db.session();
    let none = Params::new();
    let graph = "MATCH (n:One)-[r]->(:Two) ";
    let (less, greater) = {
        let q = |e: &str| format!("{graph}RETURN {e} AS v");
        (
            ask(s, &q(a), &none).await.map_err(anyhow::Error::msg)?,
            ask(s, &q(b), &none).await.map_err(anyhow::Error::msg)?,
        )
    };
    let entity = [a, b].iter().any(|e| ["n", "r"].contains(e));
    let up = Expect::Is(Value::List(vec![less.clone(), greater.clone()]));
    let down = Expect::Is(Value::List(vec![greater.clone(), less.clone()]));
    let (first, last) = (less.clone(), greater.clone());
    let min = Expect::Is(less.clone());
    // An aggregate ignores null (OC9 p. 34).
    let max = Expect::Is(if greater == Value::Null {
        less
    } else {
        greater
    });
    let case = format!("{a} before {b}");

    // Entities need the pattern that binds them.
    let bind = if entity { graph } else { "" };
    let mut sources = vec![
        // In both input orders, so that keeping the first is not the answer.
        ("literal", format!("{bind}UNWIND [{a}, {b}] AS x WITH x ")),
        (
            "literal reversed",
            format!("{bind}UNWIND [{b}, {a}] AS x WITH x "),
        ),
    ];
    if !entity {
        let params = Params::from([
            ("a".into(), eval(db, a).await?),
            ("b".into(), eval(db, b).await?),
        ]);
        // `V` has a column for any value, `W` is not declared.
        let undeclared = !needs_declaration(&first) && !needs_declaration(&last);
        for (label, carrier) in [("V", "declared"), ("W", "schemaless")] {
            commit(db, &format!("MATCH (v:{label}) DELETE v"), &none).await?;
            if label == "W" && !undeclared {
                continue;
            }
            commit(
                db,
                &format!("CREATE (:{label} {{k: 1, v: $b}}), (:{label} {{k: 1, v: $a}})"),
                &params,
            )
            .await?;
            sources.push((carrier, format!("MATCH (v:{label}) WITH v.v AS x ")));
        }
    }
    for (carrier, source) in sources {
        if skips(carrier) {
            continue;
        }
        let owner = if (carrier, a, b) == ("literal reversed", "0.0 / 0.0", "null") {
            NULL_FIRST
        } else {
            owner
        };
        for (engine, prefix) in [
            ("", ""),
            (
                "row plan ",
                "CALL uni.admin.compactionStatus() YIELD l1_runs ",
            ),
        ] {
            // A pattern after the call leaves the row executor.
            if entity && !engine.is_empty() {
                continue;
            }
            for (name, tail, expect) in [
                ("ORDER BY", "RETURN x ORDER BY x", &up),
                ("ORDER BY DESC", "RETURN x ORDER BY x DESC", &down),
            ] {
                let got = guarded(async {
                    sorted(column(s, &format!("{prefix}{source}{tail}"), &none).await)
                })
                .await;
                sheet.cell(
                    owner,
                    &case,
                    &format!("{engine}{name}"),
                    carrier,
                    expect,
                    &got,
                );
            }
            for (name, expect) in [("min", &min), ("max", &max)] {
                let got = ask(s, &format!("{prefix}{source}RETURN {name}(x) AS v"), &none).await;
                sheet.cell(
                    owner,
                    &case,
                    &format!("{engine}{name}"),
                    carrier,
                    expect,
                    &got,
                );
            }
        }
        let got = guarded(async {
            sorted(
                column(
                    s,
                    &format!(
                        "{source}WITH x, row_number() OVER (ORDER BY x) AS p RETURN x ORDER BY p"
                    ),
                    &none,
                )
                .await,
            )
        })
        .await;
        sheet.cell(owner, &case, "window", carrier, &up, &got);
    }
    if !entity {
        let program = "CREATE RULE vals AS MATCH (v:V) YIELD KEY v, v.v AS x\n\
                       QUERY vals RETURN x ORDER BY x";
        let got = guarded(async {
            let rows = locy(s, program, &none).await?;
            Ok(Value::List(
                rows.iter()
                    .map(|r| r.get("x").cloned().unwrap_or(Value::Null))
                    .collect(),
            ))
        })
        .await;
        let locy_row = locy_owner(owner);
        sheet.cell(locy_row, &case, "Locy ORDER BY", "declared", &up, &got);
        for (name, expect) in [("MIN", &min), ("MAX", &max)] {
            let program = format!(
                "CREATE RULE m AS MATCH (v:V) FOLD x = {name}(v.v) YIELD KEY v.k AS k, x\n\
                 QUERY m RETURN x AS v"
            );
            let got = locy_ask(s, &program, &none).await;
            sheet.cell(
                locy_row,
                &case,
                &format!("Locy {name}"),
                "declared",
                expect,
                &got,
            );
        }
    }
    Ok(())
}

async fn check_less(
    sheet: &mut Sheet,
    db: &Uni,
    a: &str,
    b: &str,
    answer: Option<bool>,
    owner: Owner,
) -> Result<()> {
    let s = &db.session();
    let none = Params::new();
    let given = Params::from([
        ("a".into(), eval(db, a).await?),
        ("b".into(), eval(db, b).await?),
    ]);
    commit(db, "MATCH (n:One) SET n.a = $a, n.b = $b", &given).await?;
    for (carrier, a, b, params) in [
        ("literal", a, b, &none),
        ("parameter", "$a", "$b", &given),
        ("schemaless", "n.a", "n.b", &none),
        ("schemaless against literal", "n.a", b, &none),
    ] {
        if skips(carrier) {
            continue;
        }
        // Each row under an operator and under its mirror image.
        for (op, expr, t) in [
            ("<", format!("{a} < {b}"), answer),
            (">", format!("{b} > {a}"), answer),
        ] {
            let case = format!("{} < {}", given_text(&given, "a"), given_text(&given, "b"));
            let expect = Expect::truth(t);
            let got = ask(s, &format!("MATCH (n:One) RETURN {expr} AS v"), params).await;
            sheet.cell(
                owner,
                &case,
                &format!("RETURN {op}"),
                carrier,
                &expect,
                &got,
            );
            let got = ask(
                s,
                &format!("MATCH (n:One) WHERE {expr} RETURN count(*) AS v"),
                params,
            )
            .await;
            sheet.cell(
                owner,
                &case,
                &format!("WHERE {op}"),
                carrier,
                &Expect::count(i64::from(t == Some(true))),
                &got,
            );
            let got = ask_after(
                s,
                &format!("MATCH (n:One) SET n.r = {expr}"),
                "MATCH (n:One) RETURN n.r AS v",
                params,
            )
            .await;
            sheet.cell(owner, &case, &format!("SET {op}"), carrier, &expect, &got);
            let program = format!(
                "CREATE RULE one AS MATCH (n:One) YIELD KEY n\nQUERY one RETURN {expr} AS v"
            );
            let got = locy_ask(s, &program, params).await;
            sheet.cell(
                locy_owner(owner),
                &case,
                &format!("Locy {op}"),
                carrier,
                &expect,
                &got,
            );
        }
    }
    Ok(())
}

/// The value of a parameter, for a case's name.
fn given_text(params: &Params, name: &str) -> String {
    canon(&params[name])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_engine_orders_values_alike() -> Result<()> {
    unflushed_and_flushed(run).await
}

async fn run() -> Result<Sheet> {
    let db = database().await?;
    db.schema()
        .label("V")
        .property_nullable("k", DataType::Int64)
        .property_nullable("v", DataType::CypherValue)
        .done()
        .apply()
        .await?;
    commit(&db, "CREATE (:One {i: 1})-[:R]->(:Two)", &Params::new()).await?;
    let mut sheet = Sheet::new("order");
    for (a, b, owner) in ASCENDING {
        check_order(&mut sheet, &db, a, b, *owner).await?;
    }
    for (a, b, answer, owner) in LESS {
        check_less(&mut sheet, &db, a, b, *answer, *owner).await?;
    }
    Ok(sheet)
}
