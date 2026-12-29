// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Locy programs that gave a wrong answer, or failed inside the engine, where
//! the documentation promises one.
//!
//! - A semiring that computes exactly was asked for and only warned about.
//! - What follows a `FOLD` could read nothing but the plain columns of a group.
//! - `returned_rules` did not hold for the rules a goal had left out.
//! - A `PROB` fact derived twice without a `FOLD` was not reported.
//! - `BEST BY` of a `DERIVE` rule failed on a column of the engine's.
//! - Two Cypher commands in a row were one statement.
//! - `BEST BY`, `ALONG` and `FOLD` took a column of the same last name for the
//!   value that the rule names, and a `FOLD`'s columns were read in its order.
//! - `EXPLAIN RULE` showed the parts of a folded fact as facts, and the facts
//!   that share a KEY under each derivation that reads one of them.

use anyhow::{Result, ensure};
use uni_db::locy::{CommandResult, LocyConfig, LocyResult, ReturnedRules};
use uni_db::{Uni, Value};
use uni_locy::{DerivationNode, RuntimeWarningCode, SemiringKind};

async fn open(statement: &str) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(db)
}

/// `a -1-> b -7-> c`, `a -4-> c`.
async fn weighted() -> Result<Uni> {
    open(
        "CREATE (a:N {name: 'a', v: 1, xs: [1, 2]}), (b:N {name: 'b', v: 2, xs: [9]}), \
         (c:N {name: 'c', v: 3, xs: [9]}), \
         (a)-[:E {w: 1}]->(b), (a)-[:E {w: 4}]->(c), (b)-[:E {w: 7}]->(c)",
    )
    .await
}

/// `A -> D` over two paths that share `C -> D`.
async fn diamond() -> Result<Uni> {
    open(
        "CREATE (a:P {name: 'A'}), (b:P {name: 'B'}), (c:P {name: 'C'}), (d:P {name: 'D'}), \
         (a)-[:Q {p: 0.5}]->(b), (b)-[:Q {p: 0.4}]->(c), (c)-[:Q {p: 0.6}]->(d), \
         (a)-[:Q {p: 0.3}]->(c)",
    )
    .await
}

const REACH: &str = "CREATE RULE reach AS MATCH (a:P)-[e:Q]->(b:P) \
     FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob\n\
     CREATE RULE reach AS MATCH (a:P)-[e:Q]->(m:P) WHERE m IS reach TO b \
     FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob\n";

async fn run(db: &Uni, program: &str, config: LocyConfig) -> Result<LocyResult> {
    Ok(db
        .session()
        .locy_with(program)
        .with_config(config)
        .run()
        .await?)
}

/// The rows of the last `QUERY`, each as its `columns` joined by a space.
fn rows(result: &LocyResult, columns: &[&str]) -> Vec<String> {
    let mut rows: Vec<String> = result
        .command_results()
        .iter()
        .rev()
        .find_map(CommandResult::as_query)
        .expect("a QUERY result")
        .iter()
        .map(|row| {
            let cells: Vec<String> = columns.iter().map(|c| row[*c].to_string()).collect();
            cells.join(" ")
        })
        .collect();
    rows.sort();
    rows
}

fn number(value: &Value) -> f64 {
    match value {
        Value::Int(i) => *i as f64,
        Value::Float(f) => *f,
        other => panic!("not a number: {other:?}"),
    }
}

fn assert_close(got: f64, want: f64, what: &str) {
    assert!((got - want).abs() < 1e-9, "{what}: {got}, not {want}");
}

fn warns_of_sharing(result: &LocyResult, rule: &str) -> bool {
    result
        .warnings()
        .iter()
        .any(|w| w.code == RuntimeWarningCode::SharedProbabilisticDependency && w.rule_name == rule)
}

/// The one value `p` of a program's `QUERY`, and whether `rule` warned.
async fn probability(
    db: &Uni,
    program: &str,
    config: LocyConfig,
    rule: &str,
) -> Result<(f64, bool)> {
    let result = run(db, program, config).await?;
    let found = result
        .command_results()
        .iter()
        .find_map(CommandResult::as_query)
        .expect("a QUERY result");
    ensure!(found.len() == 1, "one row expected: {found:?}");
    Ok((number(&found[0]["p"]), warns_of_sharing(&result, rule)))
}

#[tokio::test]
async fn the_exact_semiring_alone_computes_exactly() -> Result<()> {
    let db = diamond().await?;
    let program =
        format!("{REACH}QUERY reach WHERE a.name = 'A' AND b.name = 'D' RETURN prob AS p");
    let exact = 0.6 * (1.0 - (1.0 - 0.5 * 0.4) * (1.0 - 0.3));
    let apart = 1.0 - (1.0 - 0.5 * 0.4 * 0.6) * (1.0 - 0.3 * 0.6);
    let default = LocyConfig::default();
    let semiring = LocyConfig {
        semiring: SemiringKind::BddExact,
        ..LocyConfig::default()
    };
    let flag = LocyConfig {
        exact_probability: true,
        ..LocyConfig::default()
    };
    for (config, want, warns) in [
        (default, apart, true),
        (semiring, exact, false),
        (flag, exact, false),
    ] {
        let what = format!("{:?}", config.semiring);
        let (p, warned) = probability(&db, &program, config, "reach").await?;
        assert_close(p, want, &what);
        assert_eq!(warned, warns, "{what}");
    }
    Ok(())
}

/// Runs each rule `r` and checks its rows, unflushed and flushed.
async fn answers(cases: &[(String, &[&str])], columns: &[&str], query: &str) -> Result<()> {
    let db = weighted().await?;
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (rules, want) in cases {
            let got = match db.session().locy(&format!("{rules}\n{query}")).await {
                Ok(result) => rows(&result, columns),
                Err(e) => vec![format!("error: {e}")],
            };
            if got != *want {
                wrong.push(format!(
                    "flushed={flushed} {rules}\n  {got:?}\n  not {want:?}"
                ));
            }
        }
    }
    ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test]
async fn a_condition_after_a_fold_reads_the_nodes_of_its_key() -> Result<()> {
    let conditions: [(&str, &[&str]); 9] = [
        ("a.v = 1", &["a 4"]),
        ("a.name = 'b'", &["b 7"]),
        ("t > a.v + 3", &["b 7"]),
        ("a.v = 1 OR t = 7", &["a 4", "b 7"]),
        ("'N' IN labels(a)", &["a 4", "b 7"]),
        // The output of the FOLD, below a scope of the expression's own.
        ("size([i IN [1, 4] WHERE i = t]) = 1", &["a 4"]),
        ("ANY(i IN a.xs WHERE i + 3 = t)", &["a 4"]),
        ("EXISTS { MATCH (q:N) WHERE q.v + 2 = t }", &["a 4"]),
        ("NOT EXISTS { MATCH (q:N) WHERE q.v + 2 = t }", &["b 7"]),
    ];
    let mut cases = Vec::new();
    for (condition, want) in conditions {
        for keyword in ["WHERE", "REQUIRE"] {
            cases.push((
                format!(
                    "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) FOLD t = MAX(e.w) \
                     {keyword} {condition} YIELD KEY a, t"
                ),
                want,
            ));
        }
    }
    answers(&cases, &["n", "t"], "QUERY r RETURN a.name AS n, t").await
}

#[tokio::test]
async fn a_condition_after_a_fold_reads_every_key_under_its_own_name() -> Result<()> {
    const BODY: &str = "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) FOLD t = MAX(e.w) ";
    let cases: [(String, &[&str]); 3] = [
        (
            format!("{BODY}WHERE a.v < b.v YIELD KEY a, KEY b, t"),
            &["a b 1", "a c 4", "b c 7"],
        ),
        (
            format!("{BODY}WHERE a.v + 1 < b.v YIELD KEY a, KEY b, t"),
            &["a c 4"],
        ),
        (
            format!(
                "{BODY}REQUIRE a.v < 2 YIELD KEY a, KEY b, t\n\
                 CREATE RULE r AS MATCH (a:N)-[e:E]->(m:N) WHERE m IS r TO b \
                 FOLD t = MAX(e.w) REQUIRE a.v < 2 YIELD KEY a, KEY b, t"
            )
            .replace("MAX", "MMAX"),
            &["a b 1", "a c 4"],
        ),
    ];
    answers(
        &cases,
        &["x", "y", "t"],
        "QUERY r RETURN a.name AS x, b.name AS y, t",
    )
    .await?;
    // Both names of a renamed KEY, and a variable in each kind of expression.
    let mut renamed: Vec<(String, &[&str])> = Vec::new();
    for condition in [
        "a.v = 1",
        "source.v = 1",
        "EXISTS { MATCH (q:N) WHERE q.v = a.v + 2 AND q.v + 1 = t }",
        // The property is read under a name of the subquery alone.
        "EXISTS { WITH source AS z MATCH (q:N) WHERE q.v = z.v + 2 }",
    ] {
        for keyword in ["WHERE", "REQUIRE"] {
            renamed.push((
                format!("{BODY}{keyword} {condition} YIELD KEY a AS source, t"),
                &["a 4"],
            ));
        }
    }
    renamed.push((
        format!("{BODY}YIELD KEY a AS source, t + a.v AS t"),
        &["a 5", "b 9"],
    ));
    answers(&renamed, &["n", "t"], "QUERY r RETURN source.name AS n, t").await
}

#[tokio::test]
async fn a_yield_after_a_fold_computes_with_its_outputs_at_any_depth() -> Result<()> {
    const BODY: &str = "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) FOLD t = MAX(e.w) YIELD KEY a, ";
    let values: [(&str, &[&str]); 4] = [
        ("[i IN [1, 2] | i + t]", &["a [5, 6]", "b [8, 9]"]),
        ("COUNT { MATCH (q:N) WHERE q.v + 3 < t }", &["a 0", "b 3"]),
        ("t + a.v", &["a 5", "b 9"]),
        ("reduce(s = 0, i IN [1, 2] | s + i * t)", &["a 12", "b 21"]),
    ];
    let mut cases: Vec<(String, &[&str])> = values
        .iter()
        .map(|(value, want)| (format!("{BODY}{value} AS n"), *want))
        .collect();
    // A computed column that another rule reads.
    cases.push((
        "CREATE RULE c AS MATCH (a:N)-[e:E]->(b:N) FOLD t = COUNT(*) YIELD KEY a, t + 1 AS n\n\
         CREATE RULE r AS MATCH (a:N) WHERE a IS c TO m YIELD KEY a, m AS n"
            .to_string(),
        &["a 3", "b 2"],
    ));
    answers(&cases, &["k", "n"], "QUERY r RETURN a.name AS k, n").await
}

#[tokio::test]
async fn a_condition_after_a_fold_on_a_relationship_key_is_refused_clearly() -> Result<()> {
    let db = weighted().await?;
    let program = "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) FOLD t = MAX(b.v) \
                   WHERE e.w > 2 YIELD KEY e, t\nQUERY r RETURN t";
    let error = db
        .session()
        .locy(program)
        .await
        .expect_err("only the identity of `e` is known after the FOLD")
        .to_string();
    assert!(error.contains("relationship KEY `e`"), "{error}");
    Ok(())
}

#[tokio::test]
async fn returned_rules_holds_for_rules_derived_on_the_first_read() -> Result<()> {
    let db = weighted().await?;
    let program = "CREATE RULE reach AS MATCH (a:N)-[:E]->(b:N) YIELD KEY a, KEY b\n\
                   CREATE RULE reach AS MATCH (a:N)-[:E]->(m:N) WHERE m IS reach TO b \
                   YIELD KEY a, KEY b\n\
                   QUERY reach WHERE a.name = 'a' RETURN b.name AS n";
    for (returned, want) in [
        (ReturnedRules::All, &["reach"][..]),
        (ReturnedRules::Nothing, &[]),
        (ReturnedRules::Only(vec!["other".into()]), &[]),
        (ReturnedRules::Only(vec!["reach".into()]), &["reach"]),
    ] {
        let config = LocyConfig {
            returned_rules: returned.clone(),
            ..LocyConfig::default()
        };
        let result = run(&db, program, config).await?;
        assert_eq!(rows(&result, &["n"]).len(), 2, "{returned:?}");
        let derived = result.derived_rules().await?;
        let names: Vec<String> = derived.keys().map(ToString::to_string).collect();
        assert_eq!(names, want, "{returned:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_prob_fact_derived_twice_without_a_fold_is_reported() -> Result<()> {
    const PROGRAM: &str = "CREATE RULE r AS MATCH (a:P)-[e:Q]->(b:P) \
                           YIELD KEY a, KEY b, e.p AS p PROB\nQUERY r RETURN p";
    let exact = LocyConfig {
        exact_probability: true,
        ..LocyConfig::default()
    };
    let twice = open("CREATE (a:P)-[:Q {p: 0.5}]->(b:P), (a)-[:Q {p: 0.5}]->(b)").await?;
    let (p, warned) = probability(&twice, PROGRAM, LocyConfig::default(), "r").await?;
    assert_close(p, 0.5, "default");
    assert!(warned, "the fact has two derivations and shows one");
    let (p, warned) = probability(&twice, PROGRAM, exact, "r").await?;
    assert_close(p, 0.75, "exact");
    assert!(!warned);

    let certain = open("CREATE (a:P)-[:Q {p: 1.0}]->(b:P), (a)-[:Q {p: 1.0}]->(b)").await?;
    let once = open("CREATE (:P)-[:Q {p: 0.5}]->(:P)").await?;
    for (db, want) in [(&certain, 1.0), (&once, 0.5)] {
        let (p, warned) = probability(db, PROGRAM, LocyConfig::default(), "r").await?;
        assert_close(p, want, "one value");
        assert!(!warned, "p = {want} is what the fact has");
    }
    Ok(())
}

#[tokio::test]
async fn best_by_of_a_derive_rule_is_refused_by_the_derive_command() -> Result<()> {
    let db = weighted().await?;
    for rule in [
        "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) BEST BY e.w DERIVE (a)-[:TOP]->(b)\n",
        "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) ALONG c = e.w BEST BY c \
         DERIVE (a)-[:TOP]->(b)\n",
    ] {
        // Defining it is no error: a store with it registered has to open.
        db.session()
            .locy(&format!(
                "{rule}CREATE RULE o AS MATCH (a:N) YIELD KEY a\nQUERY o RETURN a.name AS n"
            ))
            .await?;
        let tx = db.session().tx().await?;
        let error = tx
            .locy(&format!("{rule}DERIVE r"))
            .await
            .expect_err("a DERIVE has no KEY to rank under")
            .to_string();
        assert!(
            error.contains("BEST BY") && error.contains("declares no KEY"),
            "{rule}{error}"
        );
        tx.rollback();
    }
    Ok(())
}

/// The first column `n` of each Cypher result.
fn cypher_counts(results: &[CommandResult]) -> Vec<f64> {
    results
        .iter()
        .map(|result| match result {
            CommandResult::Cypher(rows) => number(&rows[0]["n"]),
            other => panic!("not a Cypher result: {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn two_cypher_commands_in_a_row_run_one_after_the_other() -> Result<()> {
    let db = weighted().await?;
    let two = "MATCH (a:N) RETURN count(a) AS n\nMATCH (:N {name: 'a'})-[e:E]->() \
               RETURN count(e) AS n";
    let result = db.session().locy(two).await?;
    assert_eq!(cypher_counts(result.command_results()), [3.0, 2.0]);

    let program = format!("ASSUME {{ CREATE (:N {{name: 'x'}}) }} THEN {{\n{two}\n}}");
    let result = db.session().locy(&program).await?;
    let [CommandResult::Assume { results, .. }] = result.command_results() else {
        panic!("one ASSUME expected: {:?}", result.command_results());
    };
    assert_eq!(cypher_counts(results), [4.0, 2.0]);
    Ok(())
}

// ── EXPLAIN RULE of a fact with a FOLD ─────────────────────────────────────

/// The tree of the program's one `EXPLAIN RULE`.
async fn explain(db: &Uni, program: &str) -> Result<DerivationNode> {
    let result = db.session().locy(program).await?;
    Ok(result
        .command_results()
        .iter()
        .find_map(CommandResult::as_explain)
        .expect("an EXPLAIN result")
        .clone())
}

/// `(clause, column)` of each node, sorted.
fn facts(nodes: &[DerivationNode], column: &str) -> Vec<(usize, f64)> {
    let mut facts: Vec<(usize, f64)> = nodes
        .iter()
        .map(|n| (n.clause_index, number(&n.bindings[column])))
        .collect();
    facts.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
    facts
}

/// Checks that every derivation in `nodes` reads one fact of `rule`, and
/// returns those facts.
fn facts_read(nodes: &[DerivationNode], rule: &str, column: &str) -> Vec<(usize, f64)> {
    let read: Vec<DerivationNode> = nodes
        .iter()
        .map(|n| {
            assert_eq!(n.children.len(), 1, "one fact read by {n:?}");
            assert_eq!(n.children[0].rule, rule);
            n.children[0].clone()
        })
        .collect();
    facts(&read, column)
}

#[tokio::test]
async fn explain_shows_a_folded_fact_under_each_of_its_derivations() -> Result<()> {
    let db = open(
        "CREATE (a:P {n: 'a'}), (d:D), (a)-[:A {w: 3}]->(d), (a)-[:A {w: 4}]->(d), \
         (:P {n: 'b'})-[:A {w: 5}]->(d)",
    )
    .await?;
    let rule = "CREATE RULE f AS MATCH (p:P)-[e:A]->(:D) FOLD t = SUM(e.w) YIELD KEY p, t\n";
    // The condition is about the fact, not about what a derivation added.
    let tree = explain(&db, &format!("{rule}EXPLAIN RULE f WHERE t > 5")).await?;
    assert_eq!(facts(&tree.children, "t"), [(0, 7.0), (0, 7.0)]);
    let mut added: Vec<&str> = tree
        .children
        .iter()
        .filter_map(|n| n.graph_fact.as_deref()?.split_once(" from "))
        .map(|(_, added)| added)
        .collect();
    added.sort_unstable();
    assert_eq!(added.len(), 2, "{tree:?}");
    assert!(
        added[0].contains('3') && added[1].contains('4'),
        "{added:?}"
    );

    // A KEY that the condition after the FOLD drops has no fact to explain.
    let kept = rule.replace("YIELD", "WHERE t > 5 YIELD");
    let tree = explain(&db, &format!("{kept}EXPLAIN RULE f")).await?;
    assert_eq!(facts(&tree.children, "t"), [(0, 7.0), (0, 7.0)]);

    // A column computed from the output is part of the fact, too.
    for (fold, fact) in [("SUM(e.w)", 8.0), ("COUNT(*)", 3.0)] {
        let computed = rule
            .replace("SUM(e.w)", fold)
            .replace("KEY p, t", "KEY p, t + 1 AS k");
        let tree = explain(&db, &format!("{computed}EXPLAIN RULE f WHERE p.n = 'a'")).await?;
        assert_eq!(facts(&tree.children, "k"), [(0, fact), (0, fact)], "{fold}");
    }

    // Two derivations that add the same are still two.
    for fold in ["MAX(1)", "COUNT(*)"] {
        let equal = rule.replace("SUM(e.w)", fold);
        let tree = explain(&db, &format!("{equal}EXPLAIN RULE f WHERE p.n = 'a'")).await?;
        assert_eq!(tree.children.len(), 2, "{fold}: {tree:?}");
    }
    Ok(())
}

#[tokio::test]
async fn explain_names_the_clause_of_each_part_of_a_folded_fact() -> Result<()> {
    let db = open("CREATE (a:P)-[:A]->(:D), (a)-[:I]->(:P)").await?;
    let tree = explain(
        &db,
        "CREATE RULE f AS MATCH (p:P)-[:A]->(:D) FOLD t = MNOR(0.5) YIELD KEY p, t\n\
         CREATE RULE f AS MATCH (p:P)-[:I]->(:P) FOLD t = MNOR(0.4) YIELD KEY p, t\n\
         EXPLAIN RULE f",
    )
    .await?;
    let shown = facts(&tree.children, "t");
    assert_eq!(shown.len(), 2, "{tree:?}");
    for (clause, (got, t)) in shown.into_iter().enumerate() {
        assert_eq!(got, clause);
        assert_close(t, 0.7, "the fact");
    }
    Ok(())
}

/// Two facts of `r` share the KEY `(a, d)`; each derivation reads one.
async fn explain_reads_one_fact(prob: &str) -> Result<()> {
    let db = open(
        "CREATE (:K {k: 1}), (:K {k: 2}), \
         (a:P {n: 'a'})-[:I]->(b:P {n: 'b'})-[:A]->(d:D), (b)-[:I]->(:P {n: 'c'})-[:A]->(d)",
    )
    .await?;
    let rules = format!(
        "CREATE RULE r AS MATCH (p:P)-[:A]->(d:D) YIELD KEY p, KEY d, 0.5 AS st{prob}\n\
         CREATE RULE r AS MATCH (p:P)-[:I]->(:P)-[:A]->(d:D) YIELD KEY p, KEY d, 0.4 AS st{prob}\n\
         CREATE RULE r AS MATCH (p:P)-[:I]->(:P)-[:I]->(:P)-[:A]->(d:D) \
         YIELD KEY p, KEY d, 0.3 AS st{prob}\n"
    );
    let tree = explain(
        &db,
        &format!(
            "{rules}CREATE RULE top AS MATCH (p:P) WHERE p IS r TO d \
             FOLD e = MNOR(st) YIELD KEY p, KEY d, e\n\
             EXPLAIN RULE top WHERE p.n = 'a'"
        ),
    )
    .await?;
    let derivations = facts(&tree.children, "e");
    assert_eq!(derivations.len(), 2, "{tree:?}");
    for (clause, e) in derivations {
        assert_eq!(clause, 0);
        assert_close(e, 1.0 - 0.6 * 0.7, "the fact");
    }
    assert_eq!(
        facts_read(&tree.children, "r", "st"),
        [(1, 0.4), (2, 0.3)],
        "{tree:?}"
    );

    // Where a fact is not expanded again, it still names its clause.
    let tree = explain(
        &db,
        &format!(
            "{rules}CREATE RULE top AS MATCH (k:K), (p:P {{n: 'a'}}) WHERE p IS r TO d \
             FOLD e = MNOR(st) YIELD KEY k, e\nEXPLAIN RULE top"
        ),
    )
    .await?;
    assert_eq!(
        facts_read(&tree.children, "r", "st"),
        [(1, 0.4), (1, 0.4), (2, 0.3), (2, 0.3)],
        "{tree:?}"
    );
    Ok(())
}

#[tokio::test]
async fn explain_shows_the_one_fact_a_derivation_reads() -> Result<()> {
    explain_reads_one_fact("").await
}

#[tokio::test]
async fn explain_shows_the_one_prob_fact_a_derivation_reads() -> Result<()> {
    explain_reads_one_fact(" PROB").await
}

#[tokio::test]
async fn explain_follows_a_folded_fact_into_a_recursion_with_along() -> Result<()> {
    let db = weighted().await?;
    let tree = explain(
        &db,
        "CREATE RULE cost AS MATCH (a:N)-[e:E]->(b:N) ALONG q = e.w YIELD KEY a, KEY b, q\n\
         CREATE RULE cost AS MATCH (a:N)-[e:E]->(m:N) WHERE m IS cost TO b \
         ALONG q = prev.q + e.w YIELD KEY a, KEY b, q\n\
         CREATE RULE tot AS MATCH (a:N) WHERE a IS cost TO b FOLD s = SUM(q) \
         YIELD KEY a, KEY b, s\n\
         EXPLAIN RULE tot WHERE a.name = 'a' AND b.name = 'c'",
    )
    .await?;
    assert_eq!(facts(&tree.children, "s"), [(0, 12.0), (0, 12.0)]);
    // The edge itself, and the path over `b`.
    assert_eq!(
        facts_read(&tree.children, "cost", "q"),
        [(0, 4.0), (1, 8.0)],
        "{tree:?}"
    );
    let path = tree
        .children
        .iter()
        .map(|n| &n.children[0])
        .find(|n| n.clause_index == 1)
        .expect("the recursive derivation");
    assert_close(number(&path.along_values["q"]), 8.0, "carried along");
    assert_eq!(facts(&path.children, "q"), [(0, 7.0)], "{path:?}");
    Ok(())
}

// ── What a name after the body stands for ──────────────────────────────────

/// Values on the relationships and on their ends that order differently:
/// `1 -E 1-> 10 -E 1-> 20`, `1 -F 5-> 20 -F 7-> 10`.
async fn routes() -> Result<Uni> {
    open(
        "CREATE (a:N {i: 1, c: 100}), (x:N {i: 10, c: 9}), (y:N {i: 20, c: 2}), \
         (a)-[:E {c: 1}]->(x), (x)-[:E {c: 1}]->(y), \
         (a)-[:F {c: 5}]->(y), (y)-[:F {c: 7}]->(x)",
    )
    .await
}

/// The rule `r` as one clause per type of relationship, each ending in `tail`.
fn two_clauses(tail: &str) -> String {
    format!(
        "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) {tail}\n\
         CREATE RULE r AS MATCH (a:N)-[e:F]->(b:N) {tail}"
    )
}

/// The numbers of the last `QUERY`, sorted.
fn numbers(result: &LocyResult, columns: usize) -> Vec<Vec<f64>> {
    let mut rows: Vec<Vec<f64>> = result
        .command_results()
        .iter()
        .rev()
        .find_map(CommandResult::as_query)
        .expect("a QUERY result")
        .iter()
        .map(|row| {
            (0..columns)
                .map(|i| number(&row[format!("c{i}").as_str()]))
                .collect()
        })
        .collect();
    rows.sort_by(|a, b| a.partial_cmp(b).expect("no NaN"));
    rows
}

/// One program, what its `QUERY` returns as `c0`, `c1`, .., and the rows.
struct Case {
    rules: String,
    returns: &'static str,
    want: Vec<Vec<f64>>,
}

fn case<const N: usize>(
    rules: impl Into<String>,
    returns: &'static str,
    want: &[[i32; N]],
) -> Case {
    Case {
        rules: rules.into(),
        returns,
        want: want
            .iter()
            .map(|row| row.iter().map(|v| f64::from(*v)).collect())
            .collect(),
    }
}

/// Runs each case on [`routes`], unflushed and flushed.
async fn answers_of(cases: &[Case]) -> Result<()> {
    let db = routes().await?;
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for Case {
            rules,
            returns,
            want,
        } in cases
        {
            let columns: Vec<String> = returns
                .split(' ')
                .enumerate()
                .map(|(i, column)| format!("{column} AS c{i}"))
                .collect();
            let program = format!("{rules}\nQUERY r RETURN {}", columns.join(", "));
            let got = match db.session().locy(&program).await {
                Ok(result) => {
                    let got = numbers(&result, columns.len());
                    if got == *want {
                        continue;
                    }
                    format!("{got:?}")
                }
                Err(e) => format!("error: {e}"),
            };
            wrong.push(format!(
                "flushed={flushed} {program}\n  {got}\n  not {want:?}"
            ));
        }
    }
    ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// The clauses are ranked together by the criterion as written. Taken by its
/// last name, `e.c` ranked by the column `b.c AS c`.
#[tokio::test]
async fn best_by_ranks_all_clauses_by_the_criterion_as_written() -> Result<()> {
    let near = [[1, 10], [10, 20], [20, 10]];
    let far = [[1, 20], [10, 20], [20, 10]];
    let mut cases = Vec::new();
    for (criterion, want) in [
        ("e.c ASC", near),
        ("e.c DESC", far),
        ("e.c * 2 + 1 ASC", near),
        ("0 - e.c ASC", far),
        // The first criterion decides nothing.
        ("a.c ASC, e.c ASC", near),
        ("b.i % 10 DESC, e.c DESC", far),
        // Nor does the second here.
        ("e.c ASC, b.c ASC", near),
    ] {
        for columns in [
            // A column of the same last name with another value, the criterion
            // itself, itself renamed, and none of them.
            "b.i AS i, b.c AS c",
            "b.i AS i, e.c AS c",
            "b.i AS i, e.c AS cost, b.c AS c",
            "b.i AS i",
        ] {
            cases.push(case(
                two_clauses(&format!("BEST BY {criterion} YIELD KEY a, {columns}")),
                "a.i i",
                &want,
            ));
        }
    }
    // The clauses yield different values under one name.
    let differ = |best_by: &str| {
        format!(
            "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) BEST BY {best_by} \
             YIELD KEY a, b.i AS i, b.c AS c\n\
             CREATE RULE r AS MATCH (a:N)-[e:F]->(b:N) BEST BY {best_by} \
             YIELD KEY a, b.i AS i, e.c AS c"
        )
    };
    cases.push(case(
        differ("e.c ASC"),
        "a.i i c",
        &[[1, 10, 9], [10, 20, 2], [20, 10, 7]],
    ));
    // The name of a column on its own is the column.
    cases.push(case(
        differ("c ASC"),
        "a.i i c",
        &[[1, 20, 5], [10, 20, 2], [20, 10, 7]],
    ));
    // An ALONG value that is not yielded.
    cases.push(case(
        two_clauses("ALONG d = e.c BEST BY d DESC YIELD KEY a, b.i AS i, b.c AS c"),
        "a.i i",
        &far,
    ));
    answers_of(&cases).await
}

/// A fact is what the rule yields: what it was ranked by makes no second one,
/// and nobody who reads the fact sees it.
#[tokio::test]
async fn a_criterion_that_is_not_yielded_is_no_part_of_the_fact() -> Result<()> {
    let hidden = two_clauses("BEST BY e.c DESC YIELD KEY a, b.i AS i").replace("RULE r", "RULE t");
    answers_of(&[
        // All four rows share the KEY and every column shown.
        case(
            two_clauses("BEST BY e.c ASC YIELD KEY 1 AS k, 2 AS two"),
            "k two",
            &[[1, 2]],
        ),
        // A later rule reads the fact by position and by name.
        case(
            format!("{hidden}\nCREATE RULE r AS MATCH (a:N) WHERE a IS t YIELD KEY a, i AS j"),
            "a.i j",
            &[[1, 20], [10, 20], [20, 10]],
        ),
        case(
            format!("{hidden}\nCREATE RULE r AS MATCH (a:N) WHERE (a, j) IS t YIELD KEY a, j"),
            "a.i j",
            &[[1, 20], [10, 20], [20, 10]],
        ),
        // The runner-up, where a negation removes the best: `1 -F-> 20`.
        case(
            format!(
                "CREATE RULE bad AS MATCH (n:N {{i: 20}}) YIELD KEY n\n\
                 CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) WHERE b IS NOT bad \
                 BEST BY e.c DESC YIELD KEY a, b.i AS i\n\
                 CREATE RULE r AS MATCH (a:N)-[e:F]->(b:N) WHERE b IS NOT bad \
                 BEST BY e.c DESC YIELD KEY a, b.i AS i"
            ),
            "a.i i",
            &[[1, 10], [20, 10]],
        ),
    ])
    .await?;

    let db = routes().await?;
    let rule = two_clauses("BEST BY e.c DESC YIELD KEY a, b.i AS i");
    let result = run(&db, &rule, LocyConfig::default()).await?;
    let derived = result.derived_rules().await?;
    let facts = &derived["r"];
    assert_eq!(facts.len(), 3, "{facts:?}");
    for fact in facts {
        let mut columns: Vec<&str> = fact.keys().map(String::as_str).collect();
        columns.sort_unstable();
        assert_eq!(columns, ["a", "i"]);
    }
    let tree = explain(&db, &format!("{rule}\nEXPLAIN RULE r WHERE a.i = 1")).await?;
    let shown = format!("{tree:?}");
    assert!(!shown.contains("__"), "an internal column: {shown}");
    Ok(())
}

/// However the rule is run: by a goal, registered, prepared, and without the
/// order that decides between equal rows.
#[tokio::test]
async fn a_criterion_that_is_not_yielded_ranks_on_every_route() -> Result<()> {
    let db = routes().await?;
    let rule = two_clauses("BEST BY e.c ASC YIELD KEY a, b.i AS i, b.c AS c");
    let query = "QUERY r WHERE a.i = 1 RETURN i AS c0, c AS c1";
    let want = [[10.0, 9.0]];
    let program = format!("{rule}\n{query}");
    for deterministic_best_by in [true, false] {
        let config = LocyConfig {
            deterministic_best_by,
            ..LocyConfig::default()
        };
        let result = run(&db, &program, config).await?;
        assert_eq!(numbers(&result, 2), want, "{deterministic_best_by}");
    }
    let session = db.session();
    let prepared = session.prepare_locy(&program).await?;
    for _ in 0..2 {
        assert_eq!(numbers(&prepared.execute(&[]).await?, 2), want, "prepared");
    }
    db.rules().register(&rule).await?;
    let result = db.session().locy(query).await?;
    assert_eq!(numbers(&result, 2), want, "registered");
    Ok(())
}

/// The cheapest walks over a cycle, whatever the cost is called, and ranked by
/// a value that only the recursion holds.
#[tokio::test]
async fn best_by_ranks_a_recursion_by_the_criterion_as_written() -> Result<()> {
    let walks = [
        [1, 10, 1],
        [1, 20, 2],
        [10, 10, 8],
        [10, 20, 1],
        [20, 10, 7],
        [20, 20, 8],
    ];
    // (criterion, YIELD, the cost column)
    let variants = [
        ("d ASC", "KEY a, KEY b, d, b.c AS c", "d"),
        ("d ASC", "KEY a, KEY b, d AS cost, b.c AS c", "cost"),
        // `d` is an ALONG value, and the name of another column.
        ("cost ASC", "KEY a, KEY b, d AS cost, b.c AS d", "cost"),
        ("d * 2 + 1 ASC", "KEY a, KEY b, d, b.c AS c", "d"),
        ("a.c ASC, d ASC", "KEY a, KEY b, d, a.c AS c", "d"),
    ];
    let mut cases = Vec::new();
    for (criterion, yields, cost) in variants {
        let rules = format!(
            "CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) ALONG d = e.c \
             BEST BY {criterion} YIELD {yields}\n\
             CREATE RULE r AS MATCH (a:N)-[e:E|F]->(m:N) WHERE m IS r TO b \
             ALONG d = prev.{cost} + e.c BEST BY {criterion} YIELD {yields}"
        );
        let returns = if cost == "d" {
            "a.i b.i d"
        } else {
            "a.i b.i cost"
        };
        cases.push(case(rules, returns, &walks));
    }
    // The same, folded: the walks that are not the cheapest are pruned.
    for (column, read) in [("m", "m"), ("m AS q", "q")] {
        cases.push(case(
            format!(
                "CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) ALONG d = e.c \
                 FOLD m = MIN(d) BEST BY m ASC YIELD KEY a, KEY b, {column}\n\
                 CREATE RULE r AS MATCH (a:N)-[e:E|F]->(k:N) WHERE k IS r TO b \
                 ALONG d = prev.{read} + e.c FOLD m = MIN(d) BEST BY m ASC \
                 YIELD KEY a, KEY b, {column}"
            ),
            if read == "m" {
                "a.i b.i m"
            } else {
                "a.i b.i q"
            },
            &walks,
        ));
    }
    // One row per KEY leaves BEST BY nothing to choose, and it must not take
    // rows from the count.
    for best_by in ["", "BEST BY n DESC "] {
        cases.push(case(
            format!(
                "CREATE RULE r AS MATCH (b:N {{i: 1}}) YIELD KEY b, 1 AS n\n\
                 CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) WHERE a IS r \
                 FOLD n = COUNT(e.c) {best_by}YIELD KEY b, n"
            ),
            "b.i n",
            &[[1, 1], [10, 2], [20, 2]],
        ));
    }
    answers_of(&cases).await
}

/// ALONG and FOLD names that also name another column.
#[tokio::test]
async fn an_inner_name_never_stands_for_a_column_of_the_same_name() -> Result<()> {
    const ALL: &str = "CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) ";
    let one = |tail: &str| format!("{ALL}{tail}");
    let mut cases = vec![
        case(
            one("ALONG c = e.c YIELD KEY a, KEY b, b.c AS c, c AS x"),
            "a.i b.i c x",
            &[[1, 10, 9, 1], [1, 20, 2, 5], [10, 20, 2, 1], [20, 10, 9, 7]],
        ),
        case(
            one("ALONG d = e.c YIELD KEY a, KEY b, d AS x, b.c AS d"),
            "a.i b.i x d",
            &[[1, 10, 1, 9], [1, 20, 5, 2], [10, 20, 1, 2], [20, 10, 7, 9]],
        ),
    ];
    for (tail, returns, want) in [
        // The KEY is not the values that are summed.
        (
            "FOLD c = SUM(e.c) YIELD KEY b.c AS c, c AS s",
            "c s",
            [[2, 6], [9, 8]],
        ),
        (
            "FOLD s = SUM(e.c) YIELD KEY b.c AS c, s",
            "c s",
            [[2, 6], [9, 8]],
        ),
        (
            "FOLD b = SUM(e.c) YIELD KEY b, b AS s",
            "b.i s",
            [[10, 8], [20, 6]],
        ),
        (
            "ALONG d = e.c FOLD d = SUM(d * 2) YIELD KEY b, d",
            "b.i d",
            [[10, 16], [20, 12]],
        ),
        (
            "FOLD t = SUM(e.c), u = SUM(b.c) YIELD KEY b, u AS t, t AS u",
            "b.i u",
            [[10, 8], [20, 6]],
        ),
        (
            "FOLD t = SUM(e.c) YIELD KEY b, t * 2 AS t",
            "b.i t",
            [[10, 16], [20, 12]],
        ),
    ] {
        cases.push(case(one(tail), returns, &want));
        cases.push(case(two_clauses(tail), returns, &want));
    }
    // A condition after the FOLD, on the KEY's value and on the FOLD's.
    for keyword in ["WHERE", "REQUIRE"] {
        cases.push(case(
            one(&format!(
                "FOLD c = SUM(e.c) {keyword} c > 6 YIELD KEY b.c AS k, c AS s"
            )),
            "k s",
            &[[9, 8]],
        ));
    }
    answers_of(&cases).await
}

/// A rule's facts have the columns it yields, in that order, whatever its FOLD
/// computes and in which order.
#[tokio::test]
async fn a_fact_with_a_fold_has_the_columns_as_yielded() -> Result<()> {
    const FROM_1: &str = "CREATE RULE t AS MATCH (a:N {i: 1})-[e:E]->(b:N) \
                          FOLD u = MAX(e.c), t = MAX(e.c + 100) YIELD ";
    let mut cases = Vec::new();
    for yields in ["KEY b, t, u", "KEY b, u, t", "t, u, KEY b"] {
        // Read by another rule.
        cases.push(case(
            format!(
                "{FROM_1}{yields}\nCREATE RULE r AS MATCH (b:N) WHERE b IS t \
                 YIELD KEY b, t AS x, u AS y"
            ),
            "b.i x y",
            &[[10, 101, 1]],
        ));
        // Read by itself.
        let step = "CREATE RULE r AS MATCH (m:N)-[e:E]->(b:N) WHERE m IS r \
                    FOLD u = MAX(u + e.c), t = MAX(t + e.c) YIELD ";
        cases.push(case(
            format!(
                "{}{yields}\n{step}{yields}",
                FROM_1.replace("RULE t", "RULE r")
            ),
            "b.i t u",
            &[[10, 101, 1], [20, 102, 2]],
        ));
    }
    // Seeded by a clause without FOLD.
    cases.push(case(
        "CREATE RULE r AS MATCH (a:N {i: 1})-[e:E]->(b:N) YIELD KEY b, 101 AS t, 1 AS u\n\
         CREATE RULE r AS MATCH (m:N)-[e:E]->(b:N) WHERE m IS r \
         FOLD u = MAX(u + e.c), t = MAX(t + e.c) YIELD KEY b, t, u",
        "b.i t u",
        &[[10, 101, 1], [20, 102, 2]],
    ));
    // One output under two names.
    cases.push(case(
        two_clauses("FOLD n = SUM(e.c) YIELD KEY b, n AS x, n AS y"),
        "b.i x y",
        &[[10, 8, 8], [20, 6, 6]],
    ));
    // An output that is not yielded: tested, seeded, in a recursion and read.
    let many = "FOLD n = COUNT(*), s = SUM(e.c) REQUIRE n > 1 YIELD KEY a, s";
    cases.push(case(
        format!("CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) {many}"),
        "a.i s",
        &[[1, 6]],
    ));
    cases.push(case(
        format!(
            "CREATE RULE t AS MATCH (a:N)-[e:E|F]->(b:N) {many}\n\
             CREATE RULE r AS MATCH (a:N) WHERE a IS t YIELD KEY a, s AS q"
        ),
        "a.i q",
        &[[1, 6]],
    ));
    cases.push(case(
        "CREATE RULE r AS MATCH (b:N) YIELD KEY b, 2 AS s\n\
         CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) FOLD n = COUNT(*), s = SUM(e.c) \
         YIELD KEY b, s",
        "b.i s",
        &[[1, 2], [10, 10], [20, 8]],
    ));
    cases.push(case(
        "CREATE RULE r AS MATCH (a:N {i: 1})-[e:E]->(b:N) \
         FOLD u = MAX(e.c), n = COUNT(e.c) YIELD KEY b, u\n\
         CREATE RULE r AS MATCH (m:N)-[e:E]->(b:N) WHERE m IS r \
         FOLD u = MAX(u + e.c), n = COUNT(e.c) YIELD KEY b, u",
        "b.i u",
        &[[10, 1], [20, 2]],
    ));
    // A count of rows that a clause seeds, or that the rule reads itself.
    for count in ["COUNT(*)", "COUNT()", "MCOUNT(*)"] {
        cases.push(case(
            format!(
                "CREATE RULE r AS MATCH (b:N) YIELD KEY b, 1 AS n\n\
                 CREATE RULE r AS MATCH (a:N)-[e:E|F]->(b:N) FOLD n = {count} YIELD KEY b, n"
            ),
            "b.i n",
            &[[1, 1], [10, 3], [20, 3]],
        ));
        cases.push(case(
            format!(
                "CREATE RULE r AS MATCH (a:N {{i: 1}})-[e:E]->(b:N) FOLD n = {count} \
                 YIELD KEY b, n\n\
                 CREATE RULE r AS MATCH (m:N)-[e:E]->(b:N) WHERE m IS r FOLD n = {count} \
                 YIELD KEY b, n"
            ),
            "b.i n",
            &[[10, 1], [20, 1]],
        ));
    }
    answers_of(&cases).await
}

/// What one evaluation of all clauses cannot answer is refused by name.
#[tokio::test]
async fn columns_that_the_clauses_cannot_share_are_refused() -> Result<()> {
    let db = routes().await?;
    let recursive = |head: &str, tail: &str| {
        format!(
            "CREATE RULE r {head}AS MATCH (a:N {{i: 1}})-[e:E]->(b:N) {tail}\n\
             CREATE RULE r {head}AS MATCH (m:N)-[e:E]->(b:N) WHERE m IS r {tail}"
        )
    };
    let refused = [
        (
            "the clauses compute different values",
            "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) FOLD t = SUM(e.c) \
             YIELD KEY b, t * 2 AS x\n\
             CREATE RULE r AS MATCH (a:N)-[e:F]->(b:N) FOLD t = SUM(e.c) \
             YIELD KEY b, t * 3 AS x"
                .to_string(),
            "a YIELD column after the FOLD",
        ),
        (
            "a clause seeds a computed column",
            "CREATE RULE r AS MATCH (b:N) YIELD KEY b, 1 AS x\n\
             CREATE RULE r AS MATCH (a:N)-[e:F]->(b:N) FOLD t = SUM(e.c) \
             YIELD KEY b, t * 3 AS x"
                .to_string(),
            "a YIELD column after the FOLD",
        ),
        (
            "PRIORITY in a recursion",
            recursive("PRIORITY 1 ", "YIELD KEY b"),
            "states PRIORITY",
        ),
        (
            "a computed column read before the recursion ends",
            recursive("", "FOLD u = MAX(e.c) YIELD KEY b, u + 1 AS v"),
            "computed after its FOLD",
        ),
        (
            "a criterion that computes with a probability not known yet",
            "CREATE RULE q AS MATCH (b:N) YIELD KEY b, 0.5 AS p PROB\n\
             CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) WHERE b IS q \
             BEST BY w * 2 DESC YIELD KEY a, 0.9 AS w PROB"
                .to_string(),
            "computes with the PROB column",
        ),
    ];
    for (what, program, want) in refused {
        match db.session().locy(&program).await {
            Ok(result) => panic!("{what}: accepted: {result:?}"),
            Err(e) => {
                let error = format!("{e:#}");
                assert!(error.contains(want), "{what}: {error}");
            }
        }
    }
    Ok(())
}

/// A referenced probability is multiplied into the PROB column after the body,
/// so the best row is known only then.
#[tokio::test]
async fn best_by_a_probability_ranks_with_the_referenced_factors() -> Result<()> {
    answers_of(&[case(
        "CREATE RULE q AS MATCH (b:N) \
         YIELD KEY b, CASE WHEN b.i = 10 THEN 0.1 ELSE 0.9 END AS p PROB\n\
         CREATE RULE r AS MATCH (a:N {i: 1})-[e:E|F]->(b:N) WHERE b IS q BEST BY w DESC \
         YIELD KEY a, b.i AS i, CASE WHEN b.i = 10 THEN 0.9 ELSE 0.8 END AS w PROB",
        "a.i i",
        &[[1, 20]],
    )])
    .await
}

/// The engine's own columns are no columns of a rule, also where it records how
/// each fact was derived.
#[tokio::test]
async fn provenance_reads_rules_with_columns_of_the_engine() -> Result<()> {
    let db = routes().await?;
    let along = "CREATE RULE r AS MATCH (a:N)-[e:E]->(b:N) ALONG d = e.c \
                 YIELD KEY a, KEY b, d, 0.5 AS p PROB\n\
                 CREATE RULE r AS MATCH (a:N {i: 1})-[e:E|F]->(m:N) WHERE m IS r TO b \
                 ALONG d = prev.d + e.c YIELD KEY a, KEY b, d, 0.5 AS p PROB";
    let priority = "CREATE RULE r PRIORITY 1 AS MATCH (a:N)-[e:E]->(b:N) \
                    YIELD KEY b, 0.5 AS p PROB\n\
                    CREATE RULE r PRIORITY 2 AS MATCH (a:N)-[e:F]->(b:N) \
                    YIELD KEY b, 0.7 AS p PROB";
    for exact_probability in [false, true] {
        let config = || LocyConfig {
            exact_probability,
            ..LocyConfig::default()
        };
        let program =
            format!("{along}\nQUERY r RETURN a.i AS c0, b.i AS c1, d AS c2\nEXPLAIN RULE r");
        let result = run(&db, &program, config()).await?;
        assert_eq!(
            numbers(&result, 3),
            [[1.0, 10.0, 1.0], [1.0, 20.0, 2.0], [10.0, 20.0, 1.0]]
        );
        let tree = result
            .command_results()
            .iter()
            .find_map(CommandResult::as_explain)
            .expect("an EXPLAIN result");
        assert_eq!(tree.children.len(), 3, "{tree:?}");

        let program = format!("{priority}\nQUERY r RETURN b.i AS c0, p AS c1\nEXPLAIN RULE r");
        let result = run(&db, &program, config()).await?;
        for (row, id) in numbers(&result, 2).iter().zip([10.0, 20.0]) {
            assert_eq!(row[0], id);
            assert_close(row[1], 0.7, "the clause of the higher PRIORITY");
        }
        let shown = format!("{:?}", result.command_results());
        assert!(!shown.contains("__priority"), "{shown}");
    }
    Ok(())
}
