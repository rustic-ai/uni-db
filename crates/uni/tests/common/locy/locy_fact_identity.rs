// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Equivalent values are one fact, on every path of the engine.
//!
//! `1` and `1.0` are one value in Cypher, and Locy facts, KEYs, joins, `IS NOT`,
//! FOLD groups, `BEST BY` and `PRIORITY` follow it. Which spelling a merged
//! fact shows depends on the values only, never on the order they were written
//! or read in, and a recursion ends though its facts hold NaN, `-0.0`, numbers
//! of both types or nested lists.
//!
//! The expected answers are written out: they are the documented semantics
//! (Locy language guide, "Which rows are one fact"), not another engine's
//! output.

// Rust guideline compliant

use std::time::Duration;

use anyhow::{Context as _, Result};
use uni_db::locy::{CommandResult, LocyConfig};
use uni_db::{Uni, Value};

async fn open(statements: &[&str]) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    for statement in statements {
        tx.execute(statement)
            .await
            .with_context(|| (*statement).to_string())?;
    }
    tx.commit().await?;
    Ok(db)
}

/// A value with its spelling: `1`, `1.0`, `-0.0` and `NaN` all differ.
fn spelled(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => format!("{f:?}"),
        Value::List(items) => {
            let items: Vec<String> = items.iter().map(spelled).collect();
            format!("[{}]", items.join(", "))
        }
        Value::Node(n) => match n.properties.get("name") {
            Some(Value::String(name)) => name.clone(),
            other => format!("a node named {other:?}"),
        },
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The rows of the program's last QUERY as `a|b|..`, sorted.
async fn rows(db: &Uni, program: &str, columns: &[&str]) -> Result<Vec<String>> {
    let result = db
        .session()
        .locy_with(program)
        .with_config(LocyConfig {
            timeout: Some(Duration::from_secs(60)),
            max_iterations: 50,
            ..Default::default()
        })
        .run()
        .await
        .with_context(|| program.to_string())?;
    let Some(CommandResult::Query(rows)) = result.command_results().last() else {
        anyhow::bail!("program has no QUERY: {program}");
    };
    let mut out: Vec<String> = rows
        .iter()
        .map(|row| {
            let cells: Vec<String> = columns
                .iter()
                .map(|c| row.get(*c).map_or("(none)".to_string(), spelled))
                .collect();
            cells.join("|")
        })
        .collect();
    out.sort();
    Ok(out)
}

/// `L` has 1, 2.0 and 3; `R` has 1.0, 2 and 4: two of each side are equal.
const SIDES: &str = "CREATE (g:G {name: 'g'}), (:L {v: 1}), (:L {v: 2.0}), (:L {v: 3}), \
     (:R {v: 1.0}), (:R {v: 2}), (:R {v: 4})";

const SIDE_RULES: &str = "CREATE RULE l AS MATCH (g:G), (n:L) YIELD KEY g, KEY n.v AS v\n\
     CREATE RULE r AS MATCH (g:G), (n:R) YIELD KEY g, KEY n.v AS v\n";

#[tokio::test]
async fn an_is_reference_joins_an_integer_with_the_equal_float() -> Result<()> {
    let db = open(&[SIDES]).await?;
    let program = format!(
        "{SIDE_RULES}CREATE RULE j AS MATCH (g:G) WHERE g IS l TO w, g IS r TO w \
         YIELD KEY g, KEY w\nQUERY j RETURN w"
    );
    assert_eq!(rows(&db, &program, &["w"]).await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn is_not_excludes_an_integer_for_the_equal_float() -> Result<()> {
    let db = open(&[SIDES]).await?;
    let program = format!(
        "{SIDE_RULES}CREATE RULE d AS MATCH (g:G) WHERE g IS l TO w, g IS NOT r TO w \
         YIELD KEY g, KEY w\nQUERY d RETURN w"
    );
    assert_eq!(rows(&db, &program, &["w"]).await?, ["3"]);
    Ok(())
}

#[tokio::test]
async fn a_probabilistic_is_not_finds_the_equal_float() -> Result<()> {
    let db = open(&[SIDES]).await?;
    let program = "CREATE RULE l AS MATCH (g:G), (n:L) YIELD KEY g, KEY n.v AS v\n\
         CREATE RULE r AS MATCH (g:G), (n:R) YIELD KEY g, KEY n.v AS v, 0.25 AS p PROB\n\
         CREATE RULE d AS MATCH (g:G) WHERE g IS l TO w, g IS NOT r TO w \
         YIELD KEY g, KEY w, 1.0 AS q PROB\nQUERY d RETURN w, q";
    assert_eq!(
        rows(&db, program, &["w", "q"]).await?,
        ["1|0.75", "2.0|0.75", "3|1.0"]
    );
    Ok(())
}

/// Every way a rule groups by KEY, over two spellings of one value. The rows
/// are written in both orders: neither the grouping nor the spelling shown may
/// change with it.
#[tokio::test]
async fn one_key_group_per_value_in_its_least_spelling() -> Result<()> {
    let cases: &[(&str, &str, &[&str], &[&str])] = &[
        (
            "a plain rule",
            "CREATE RULE f AS MATCH (n:N) YIELD KEY n.v AS v\nQUERY f RETURN v",
            &["v"],
            &["1", "2"],
        ),
        (
            "FOLD",
            "CREATE RULE f AS MATCH (n:N) FOLD c = COUNT(*), s = SUM(n.w) \
             YIELD KEY n.v AS v, c, s\nQUERY f RETURN v, c, s",
            &["v", "c", "s"],
            &["1|2|30", "2|1|5"],
        ),
        (
            "BEST BY",
            "CREATE RULE f AS MATCH (n:N) BEST BY n.w DESC YIELD KEY n.v AS v, n.w AS w\n\
             QUERY f RETURN w",
            &["w"],
            &["20", "5"],
        ),
        (
            "PRIORITY",
            "CREATE RULE f PRIORITY 1 AS MATCH (n:N) WHERE n.w = 10 \
             YIELD KEY n.v AS v, 'low' AS k\n\
             CREATE RULE f PRIORITY 2 AS MATCH (n:N) WHERE n.w <> 10 \
             YIELD KEY n.v AS v, 'high' AS k\nQUERY f RETURN k",
            &["k"],
            &["high", "high"],
        ),
        (
            "a value column",
            "CREATE RULE f AS MATCH (g:G), (n:N) YIELD KEY g, n.v AS v\nQUERY f RETURN v",
            &["v"],
            &["1", "2"],
        ),
        (
            "recursion",
            "CREATE RULE f AS MATCH (g:G), (n:N) YIELD KEY g, KEY n.v AS v\n\
             CREATE RULE f AS MATCH (g:G)-[:SELF]->(h:G) WHERE h IS f TO v YIELD KEY g, KEY v\n\
             QUERY f RETURN v",
            &["v"],
            &["1", "2"],
        ),
        (
            "a recursive FOLD",
            "CREATE RULE f AS MATCH (n:N) FOLD c = MCOUNT(n.w) YIELD KEY n.v AS v, c\n\
             CREATE RULE f AS MATCH (n:N)-[:NONE]->(m:N) WHERE m.v IS NOT NULL, m IS never TO v \
             FOLD c = MCOUNT(n.w) YIELD KEY v, c\n\
             CREATE RULE never AS MATCH (n:N) WHERE n.v > 100 YIELD KEY n, KEY n.v AS v\n\
             QUERY f RETURN v, c",
            &["v", "c"],
            &["1|2", "2|1"],
        ),
    ];
    let mut wrong = Vec::new();
    for order in [["1", "1.0"], ["1.0", "1"]] {
        let db = open(&[
            "CREATE (g:G {name: 'g'})-[:SELF]->(g)",
            &format!(
                "CREATE (:N {{v: {}, w: 10}}), (:N {{v: {}, w: 20}}), (:N {{v: 2, w: 5}})",
                order[0], order[1]
            ),
        ])
        .await?;
        for (what, program, columns, expected) in cases {
            match rows(&db, program, columns).await {
                Ok(got) if got == *expected => {}
                got => wrong.push(format!(
                    "{what}, written {order:?}: got {got:?}, want {expected:?}"
                )),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn a_query_groups_and_deduplicates_by_value() -> Result<()> {
    let db = open(&["CREATE (:N {v: 1}), (:N {v: 1.0}), (:N {v: [1]}), (:N {v: [1.0]})"]).await?;
    let rule = "CREATE RULE f AS MATCH (n:N) YIELD KEY n, n.v AS v\n";
    let grouped = rows(
        &db,
        &format!("{rule}QUERY f RETURN v, COUNT(*) AS c"),
        &["c"],
    )
    .await?;
    assert_eq!(grouped, ["2", "2"]);
    let distinct = rows(
        &db,
        &format!("{rule}QUERY f RETURN COUNT(DISTINCT v) AS c"),
        &["c"],
    )
    .await?;
    assert_eq!(distinct, ["2"]);
    Ok(())
}

/// Null and NaN are one KEY each, and join nothing, as `=` has it.
#[tokio::test]
async fn null_and_nan_are_facts_that_join_nothing() -> Result<()> {
    let db = open(&[
        "CREATE (g:G {name: 'g'})",
        "CREATE (:N {v: 0.0 / 0.0}), (:N {v: 0.0 / 0.0}), (:N), (:N)",
    ])
    .await?;
    let rule = "CREATE RULE f AS MATCH (g:G), (n:N) YIELD KEY g, KEY n.v AS v\n";
    assert_eq!(
        rows(&db, &format!("{rule}QUERY f RETURN v"), &["v"]).await?,
        ["NaN", "null"]
    );
    let joined = format!(
        "{rule}CREATE RULE f2 AS MATCH (g:G), (n:N) YIELD KEY g, KEY n.v AS v\n\
         CREATE RULE j AS MATCH (g:G) WHERE g IS f TO w, g IS f2 TO w YIELD KEY g, KEY w\n\
         QUERY j RETURN w"
    );
    assert!(rows(&db, &joined, &["w"]).await?.is_empty());
    // ... so a negated reference excludes nothing either.
    let negated = format!(
        "{rule}CREATE RULE f2 AS MATCH (g:G), (n:N) YIELD KEY g, KEY n.v AS v\n\
         CREATE RULE d AS MATCH (g:G) WHERE g IS f TO w, g IS NOT f2 TO w YIELD KEY g, KEY w\n\
         QUERY d RETURN w"
    );
    assert_eq!(rows(&db, &negated, &["w"]).await?, ["NaN", "null"]);
    Ok(())
}

/// Values carried around a cycle: the facts are finite in number, so the
/// recursion ends within a few rounds, with one fact per node and value.
#[tokio::test]
async fn a_recursion_over_awkward_values_converges() -> Result<()> {
    let cycle = "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), \
                 (a)-[:E]->(b), (b)-[:E]->(c), (c)-[:E]->(a)";
    let mut wrong = Vec::new();
    for (what, values, expected) in [
        ("NaN", vec!["0.0 / 0.0", "-(0.0 / 0.0)"], vec!["NaN"]),
        ("zeros", vec!["-0.0", "0.0"], vec!["0.0"]),
        ("zeros of both types", vec!["-0.0", "0"], vec!["0"]),
        ("mixed numbers", vec!["1.0", "1", "1.5"], vec!["1", "1.5"]),
        (
            "large numbers",
            vec!["9007199254740993", "9007199254740992.0"],
            vec!["9007199254740992.0", "9007199254740993"],
        ),
        (
            "infinity",
            vec!["1.0 / 0.0", "-1.0 / 0.0"],
            vec!["-inf", "inf"],
        ),
        (
            "nested lists",
            vec!["[[1.0], [0.0 / 0.0]]", "[[1], [0.0 / 0.0]]", "[[1]]"],
            vec!["[[1], [NaN]]", "[[1]]"],
        ),
    ] {
        let db = open(&[cycle, "CREATE (:S)"]).await?;
        // The seeds are literals of the program, as a graph stores no nested
        // list without a declaration.
        let mut program = String::new();
        for value in &values {
            program.push_str(&format!(
                "CREATE RULE r AS MATCH (n:N) WHERE n.name = 'a' YIELD KEY n, KEY {value} AS v\n"
            ));
        }
        program.push_str(
            "CREATE RULE r AS MATCH (n:N)-[:E]->(m:N) WHERE m IS r TO v YIELD KEY n, KEY v\n\
             QUERY r RETURN n, v",
        );
        let mut want: Vec<String> = ["a", "b", "c"]
            .iter()
            .flat_map(|n| expected.iter().map(move |v| format!("{n}|{v}")))
            .collect();
        want.sort();
        match rows(&db, &program, &["n", "v"]).await {
            Ok(got) if got == want => {}
            got => wrong.push(format!("{what}: got {got:?}, want {want:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A column one clause fills with integers and another with floats keeps both
/// as they are, through a chain of rules, whichever clause comes first.
#[tokio::test]
async fn clauses_of_two_number_types_keep_their_values() -> Result<()> {
    let db = open(&["CREATE (g:G {name: 'g'})"]).await?;
    for literals in [
        ["9007199254740993", "9007199254740992.0", "1.5"],
        ["1.5", "9007199254740992.0", "9007199254740993"],
    ] {
        let mut program = String::new();
        for literal in literals {
            program.push_str(&format!(
                "CREATE RULE a AS MATCH (g:G) YIELD KEY g, KEY {literal} AS v\n"
            ));
        }
        program.push_str(
            "CREATE RULE b AS MATCH (g:G) WHERE g IS a TO v YIELD KEY g, KEY v\n\
             CREATE RULE c AS MATCH (g:G) WHERE g IS b TO v YIELD KEY g, KEY v\n\
             QUERY c RETURN v",
        );
        assert_eq!(
            rows(&db, &program, &["v"]).await?,
            ["1.5", "9007199254740992.0", "9007199254740993"],
            "{literals:?}"
        );
    }
    Ok(())
}

/// A recursion that spells each fact anew (`w * 1.0`, a list of it) derives
/// nothing new, and each fact keeps the spelling it was first derived in.
#[tokio::test]
async fn a_recursion_that_respells_its_facts_converges() -> Result<()> {
    let db = open(
        &["CREATE (a:N {name: 'a', v: 1}), (b:N {name: 'b', v: 2}), \
                     (a)-[:E]->(b), (b)-[:E]->(a)"],
    )
    .await?;
    for (seed, step, expected) in [
        ("n.v", "v * 1.0", ["a|1", "a|2.0", "b|1.0", "b|2"]),
        (
            "[n.v]",
            "[v[0] * 1.0]",
            ["a|[1]", "a|[2.0]", "b|[1.0]", "b|[2]"],
        ),
    ] {
        let program = format!(
            "CREATE RULE r AS MATCH (n:N) YIELD KEY n, KEY {seed} AS v\n\
             CREATE RULE r AS MATCH (n:N)-[:E]->(m:N) WHERE m IS r TO v YIELD KEY n, KEY {step} AS v\n\
             QUERY r RETURN n, v"
        );
        assert_eq!(rows(&db, &program, &["n", "v"]).await?, expected, "{seed}");
    }
    Ok(())
}

/// Sums that reach infinity and NaN settle too.
#[tokio::test]
async fn a_recursive_sum_of_infinities_converges() -> Result<()> {
    let db = open(&[
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), \
                     (a)-[:E {w: 1.0 / 0.0}]->(b), (a)-[:E {w: -1.0 / 0.0}]->(b), \
                     (b)-[:E {w: 1.0 / 0.0}]->(c)",
    ])
    .await?;
    let program = "CREATE RULE t AS MATCH (n:N)-[e:E]->(m:N) FOLD s = MSUM(e.w) YIELD KEY n, s\n\
         CREATE RULE t AS MATCH (n:N)-[e:E]->(m:N) WHERE m IS t FOLD s = MSUM(s + e.w) \
         YIELD KEY n, s\nQUERY t RETURN n, s";
    assert_eq!(rows(&db, program, &["n", "s"]).await?, ["a|NaN", "b|inf"]);
    Ok(())
}

/// Only a recursion rounds: a rule evaluated once keeps what it derived.
#[tokio::test]
async fn a_rule_evaluated_once_compares_floats_exactly() -> Result<()> {
    let db = open(&["CREATE (:N {v: 1e-13}), (:N {v: 2e-13}), (:N {v: 0.3}), (:N {v: 0.1 + 0.2})"])
        .await?;
    let program = "CREATE RULE f AS MATCH (n:N) YIELD KEY n.v AS v\nQUERY f RETURN v";
    assert_eq!(rows(&db, program, &["v"]).await?.len(), 4);
    Ok(())
}

/// Every derivation of a merged fact is explained under that one fact.
#[tokio::test]
async fn explain_shows_both_derivations_of_a_merged_fact() -> Result<()> {
    for order in [["1", "1.0"], ["1.0", "1"]] {
        let db = open(&[&format!(
            "CREATE (:N {{v: {}}}), (:N {{v: {}}})",
            order[0], order[1]
        )])
        .await?;
        let result = db
            .session()
            .locy(
                "CREATE RULE f AS MATCH (n:N) YIELD KEY n.v AS v\n\
                 CREATE RULE r AS MATCH (m:N) WHERE m.v IS NOT NULL YIELD KEY m, m.v AS v\n\
                 EXPLAIN RULE f WHERE v = 1.0",
            )
            .await?;
        let Some(CommandResult::Explain(tree)) = result.command_results().last() else {
            anyhow::bail!("no EXPLAIN");
        };
        let shown: Vec<String> = tree
            .children
            .iter()
            .filter_map(|c| c.bindings.get("v").map(spelled))
            .collect();
        assert!(!shown.is_empty(), "no derivation of 1: {tree:?}");
        assert!(shown.iter().all(|v| v == "1"), "{order:?}: {shown:?}");
    }
    Ok(())
}
