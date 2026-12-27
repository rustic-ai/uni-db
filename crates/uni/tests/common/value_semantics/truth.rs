// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Operands of every type where a condition stands.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni};

use super::*;

const LOGIC: Owner = Owner("B4b", "R3 conditions");

/// `(operand, truth)`; `Err` is a value that is no condition: Boolean1 \[8\],
/// Boolean2 \[8\], Boolean3 \[8\] and Boolean4 \[4\] refuse every other type.
const OPERANDS: &[(&str, std::result::Result<Option<bool>, ()>, DataType)] = &[
    ("true", Ok(Some(true)), DataType::Bool),
    ("false", Ok(Some(false)), DataType::Bool),
    ("null", Ok(None), DataType::Bool),
    ("0", Err(()), DataType::Int64),
    ("1", Err(()), DataType::Int64),
    ("1.5", Err(()), DataType::Float64),
    ("0.0 / 0.0", Err(()), DataType::Float64),
    ("''", Err(()), DataType::String),
    ("'yes'", Err(()), DataType::String),
    ("'true'", Err(()), DataType::String),
    ("[]", Err(()), DataType::CypherValue),
    ("[true]", Err(()), DataType::CypherValue),
    ("{}", Err(()), DataType::CypherValue),
    ("{x: 1}", Err(()), DataType::CypherValue),
    ("date('2020-01-01')", Err(()), DataType::Date),
    ("duration('P1D')", Err(()), DataType::Duration),
];

/// The operators with an operand that never decides alone, so that a wrong one
/// beside it is always an error; the table is OC9 p. 23.
const OPERATORS: &[(&str, fn(Option<bool>) -> Option<bool>)] = &[
    ("@ AND true", |t| t),
    ("true AND @", |t| t),
    ("@ OR false", |t| t),
    ("false OR @", |t| t),
    ("@ XOR true", |t| t.map(|t| !t)),
    ("NOT @", |t| t.map(|t| !t)),
    ("@ AND null", |t| t.filter(|t| !t)),
    ("null OR @", |t| t.filter(|t| *t)),
    ("null XOR @", |_| None),
];

async fn check(
    sheet: &mut Sheet,
    session: &Session,
    case: &str,
    operand: &str,
    carrier: &str,
    truth: std::result::Result<Option<bool>, ()>,
    params: &Params,
) {
    let expect = |answer: Option<Expect>| answer.unwrap_or(Expect::Error);
    let one = "MATCH (n:One) ";
    let row_plan = "CALL uni.admin.compactionStatus() YIELD l1_runs MATCH (n:One) ";
    for (template, answer) in OPERATORS {
        let expr = template.replace('@', operand);
        let want = expect(truth.ok().map(|t| Expect::truth(answer(t))));
        let mut put = |route: &str, answer: Answer| {
            let route = format!("{route} {template}");
            sheet.cell(LOGIC, case, &route, carrier, &want, &answer);
        };
        put(
            "RETURN",
            ask(session, &format!("{one}RETURN {expr} AS v"), params).await,
        );
        put(
            "SET",
            ask_after(
                session,
                &format!("{one}SET n.r = {expr}"),
                "MATCH (n:One) RETURN n.r AS v",
                params,
            )
            .await,
        );
        put(
            "Locy",
            locy_ask(
                session,
                &format!(
                    "CREATE RULE one AS MATCH (n:One) YIELD KEY n\nQUERY one RETURN {expr} AS v"
                ),
                params,
            )
            .await,
        );
    }

    // The operand itself is the condition: a filter keeps a row only for true,
    // and CASE takes its branch only then (OC9 p. 38).
    let kept = expect(
        truth
            .ok()
            .map(|t| Expect::count(i64::from(t == Some(true)))),
    );
    let branch = expect(
        truth
            .ok()
            .map(|t| Expect::count(i64::from(t == Some(true)))),
    );
    let when = format!("CASE WHEN {operand} THEN 1 ELSE 0 END");
    let tail = "RETURN count(*) AS v";
    let cells = [
        (
            "WHERE",
            &kept,
            ask(session, &format!("{one}WHERE {operand} {tail}"), params).await,
        ),
        (
            "WITH WHERE",
            &kept,
            ask(
                session,
                &format!("{one}WITH n WHERE {operand} {tail}"),
                params,
            )
            .await,
        ),
        (
            "row plan WHERE",
            &kept,
            ask(
                session,
                &format!("{row_plan}WHERE {operand} {tail}"),
                params,
            )
            .await,
        ),
        (
            "row plan WITH WHERE",
            &kept,
            ask(
                session,
                &format!("{row_plan}WITH n WHERE {operand} {tail}"),
                params,
            )
            .await,
        ),
        (
            "Locy rule WHERE",
            &kept,
            locy_count(
                session,
                &format!(
                    "CREATE RULE one AS MATCH (n:One) WHERE {operand} YIELD KEY n\n\
                     QUERY one RETURN n"
                ),
                params,
            )
            .await,
        ),
        (
            "list comprehension WHERE",
            &kept,
            ask(
                session,
                &format!("{one}RETURN size([y IN [1] WHERE {operand}]) AS v"),
                params,
            )
            .await,
        ),
        (
            "CASE in RETURN",
            &branch,
            ask(session, &format!("{one}RETURN {when} AS v"), params).await,
        ),
        (
            "CASE in SET",
            &branch,
            ask_after(
                session,
                &format!("{one}SET n.r = {when}"),
                "MATCH (n:One) RETURN n.r AS v",
                params,
            )
            .await,
        ),
        (
            "CASE in Locy",
            &branch,
            locy_ask(
                session,
                &format!(
                    "CREATE RULE one AS MATCH (n:One) YIELD KEY n\nQUERY one RETURN {when} AS v"
                ),
                params,
            )
            .await,
        ),
    ];
    for (route, want, got) in cells {
        sheet.cell(LOGIC, case, route, carrier, want, &got);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_booleans_and_null_are_conditions() -> Result<()> {
    unflushed_and_flushed(run).await
}

async fn run() -> Result<Sheet> {
    let mut sheet = Sheet::new("truth");
    let none = Params::new();
    let db = database().await?;
    let typed = database().await?;
    let mut label = typed.schema().label("One");
    for (i, (_, _, data_type)) in OPERANDS.iter().enumerate() {
        label = label.property_nullable(&format!("p{i}"), data_type.clone());
    }
    label.done().apply().await?;
    for db in [&db, &typed] {
        commit(db, "CREATE (:One)", &none).await?;
    }
    for (i, (operand, truth, _)) in OPERANDS.iter().enumerate() {
        let given = Params::from([("x".into(), eval(&db, operand).await?)]);
        for (db, takes_maps) in [(&db, false), (&typed, true)] {
            if needs_declaration(&given["x"]) && !takes_maps {
                continue;
            }
            commit(db, &format!("MATCH (n:One) SET n.p{i} = $x"), &given).await?;
        }
        let literal = format!("({operand})");
        let property = format!("n.p{i}");
        for (carrier, session, text, params) in [
            ("literal", db.session(), literal.as_str(), &none),
            ("parameter", db.session(), "$x", &given),
            ("schemaless", db.session(), property.as_str(), &none),
            ("declared", typed.session(), property.as_str(), &none),
        ] {
            if skips(carrier) || carrier == "schemaless" && needs_declaration(&given["x"]) {
                continue;
            }
            check(&mut sheet, &session, operand, text, carrier, *truth, params).await;
        }
    }
    Ok(sheet)
}
