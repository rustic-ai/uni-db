// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `ABDUCE` over labels and relationship types that declare rules.
//!
//! `ABDUCE` tries each candidate as a write in a copy of the state. Once
//! `NOT NULL` was enforced on relationships, the edge a positive `ABDUCE`
//! proposes, which has no properties, was refused, and the refusal ended the
//! statement. A required property nobody has chosen a value for is now part of
//! the answer, and an edit a constraint forbids is an answer that does not
//! hold. Writes that are not proposals stay strict.

use anyhow::{Result, bail};
use uni_common::UniError;
use uni_db::locy::CommandResult;
use uni_db::{DataType, Uni, Value};
use uni_locy::{AbductionResult, LocyResult, Modification};

/// `d1 -> p1` exists with `c = 0.5`; `d2` has no relationship.
const GRAPH: &str =
    "CREATE (d:D {n: 'd1'}), (:D {n: 'd2'}), (p:P {n: 'p1'}), (d)-[:B {c: 0.5}]->(p)";
const PAIRS: &str = "CREATE RULE pair AS MATCH (d:D)-[b:B]->(p:P) YIELD KEY d, KEY p, b.c AS c\n";
const ABDUCE_D2: &str = "ABDUCE pair WHERE d.n = 'd2'";
const COUNT: &str = "MATCH ()-[b:B]->() RETURN count(b) AS n";

/// How the relationship type `B` declares its property `c`.
#[derive(Clone, Copy, Debug)]
enum Declared {
    Nullable,
    NotNull,
    /// Declared once `B` holds rows, so stored nullable and enforced forward.
    NotNullLater,
    /// Nullable, with this constraint.
    With(&'static str),
}

async fn exec(db: &Uni, statement: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

async fn declare_c(db: &Uni, required: bool) -> Result<()> {
    let edge = db.schema().edge_type("B", &["D"], &["P"]);
    if required {
        edge.property("c", DataType::Float64).apply().await?;
    } else {
        edge.property_nullable("c", DataType::Float64)
            .apply()
            .await?;
    }
    Ok(())
}

async fn graph(declared: Declared) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("D")
        .property("n", DataType::String)
        .label("P")
        .property("n", DataType::String)
        .apply()
        .await?;
    match declared {
        Declared::NotNull => declare_c(&db, true).await?,
        Declared::NotNullLater => {
            db.schema().edge_type("B", &["D"], &["P"]).apply().await?;
        }
        Declared::Nullable | Declared::With(_) => declare_c(&db, false).await?,
    }
    exec(&db, GRAPH).await?;
    match declared {
        Declared::NotNullLater => declare_c(&db, true).await?,
        Declared::With(constraint) => {
            exec(
                &db,
                &format!("CREATE CONSTRAINT rule ON ()-[r:B]-() ASSERT {constraint}"),
            )
            .await?;
        }
        Declared::Nullable | Declared::NotNull => {}
    }
    Ok(db)
}

fn abduction(result: &LocyResult) -> Result<&AbductionResult> {
    for command in &result.command_results {
        match command {
            CommandResult::Abduce(found) => return Ok(found),
            CommandResult::Assume { results, .. } => {
                for inner in results {
                    if let CommandResult::Abduce(found) = inner {
                        return Ok(found);
                    }
                }
            }
            _ => {}
        }
    }
    bail!("no ABDUCE result in {:?}", result.command_results)
}

/// The properties of the one edge proposed, which must have validated.
fn proposed(found: &AbductionResult) -> Result<Vec<(String, Value)>> {
    let [only] = found.modifications.as_slice() else {
        bail!("expected one candidate, got {:?}", found.modifications);
    };
    let Modification::AddEdge { properties, .. } = &only.modification else {
        bail!("expected an added edge, got {:?}", only.modification);
    };
    if !only.validated {
        bail!("the candidate did not validate: {only:?}");
    }
    let mut properties: Vec<_> = properties.clone().into_iter().collect();
    properties.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(properties)
}

async fn edges(db: &Uni) -> Result<i64> {
    Ok(db.session().query(COUNT).await?.rows()[0].get::<i64>("n")?)
}

fn is_constraint<E>(error: &E) -> bool
where
    E: std::error::Error + 'static,
{
    matches!(UniError::recover(error), Some(UniError::Constraint { .. }))
}

/// Under every rule a relationship can be held to, the edge is proposed, and
/// the proposal names what a write of it has to supply.
#[tokio::test]
async fn an_edge_is_proposed_under_every_rule_of_its_type() -> Result<()> {
    let to_supply = vec![("c".to_string(), Value::Null)];
    for (declared, want) in [
        (Declared::Nullable, vec![]),
        (Declared::NotNull, to_supply.clone()),
        (Declared::NotNullLater, to_supply.clone()),
        (Declared::With("EXISTS(r.c)"), to_supply.clone()),
        (Declared::With("r.c > 0"), vec![]),
        (Declared::With("r.c IS UNIQUE"), vec![]),
    ] {
        let db = graph(declared).await?;
        let result = db.session().locy(&format!("{PAIRS}{ABDUCE_D2}")).await?;
        assert_eq!(proposed(abduction(&result)?)?, want, "{declared:?}");
        assert_eq!(edges(&db).await?, 1, "{declared:?}: a proposal was stored");
    }
    Ok(())
}

/// A property with a `DEFAULT` need not be supplied, and the trial has it.
#[tokio::test]
async fn a_default_is_not_left_to_supply() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    exec(&db, "CREATE LABEL D (n STRING)").await?;
    exec(&db, "CREATE LABEL P (n STRING)").await?;
    exec(
        &db,
        "CREATE EDGE TYPE B (c FLOAT NOT NULL DEFAULT 0.9, w FLOAT NOT NULL) FROM D TO P",
    )
    .await?;
    exec(&db, "CREATE (:D {n: 'd2'}), (:P {n: 'p1'})").await?;
    let program = "CREATE RULE strong AS MATCH (d:D)-[b:B]->(p:P) WHERE b.c > 0.8 \
                   YIELD KEY d, KEY p\n\
                   ABDUCE strong WHERE d.n = 'd2'";
    let result = db.session().locy(program).await?;
    assert_eq!(
        proposed(abduction(&result)?)?,
        vec![("w".to_string(), Value::Null)]
    );
    Ok(())
}

/// The program goes on after `ABDUCE`, in a transaction that can commit, and
/// writes in it are held to the rule again.
#[tokio::test]
async fn only_the_proposal_may_lack_a_value() -> Result<()> {
    let db = graph(Declared::NotNull).await?;
    let bare = "MATCH (d:D {n: 'd2'}), (p:P) CREATE (d)-[:B]->(p)";

    let tx = db.session().tx().await?;
    let result = tx.locy(&format!("{PAIRS}{ABDUCE_D2}")).await?;
    proposed(abduction(&result)?)?;
    tx.execute("CREATE (:D {n: 'd3'})").await?;
    tx.commit().await?;
    assert_eq!(edges(&db).await?, 1);

    let tx = db.session().tx().await?;
    tx.locy(&format!("{PAIRS}{ABDUCE_D2}")).await?;
    let refused = tx.execute(bare).await.unwrap_err();
    assert!(is_constraint(&refused), "{refused:?}");
    drop(tx);

    let assume = format!("{PAIRS}{ABDUCE_D2}\nASSUME {{ {bare} }} THEN {{ QUERY pair RETURN c }}");
    let refused = db.session().locy(&assume).await.unwrap_err();
    assert!(is_constraint(&refused), "ASSUME: {refused:?}");

    let derive = "CREATE RULE all_bound AS MATCH (d:D {n: 'd2'}), (p:P) DERIVE (d)-[:B]->(p)\n\
                  DERIVE all_bound";
    let tx = db.session().tx().await?;
    let refused = tx.locy(derive).await.unwrap_err();
    assert!(is_constraint(&refused), "DERIVE: {refused:?}");
    drop(tx);
    assert_eq!(edges(&db).await?, 1);
    Ok(())
}

/// Inside an `ASSUME` body the state is a copy already; the rule is the same.
#[tokio::test]
async fn an_abduce_in_an_assume_body_proposes_too() -> Result<()> {
    let db = graph(Declared::NotNull).await?;
    let program = format!("{PAIRS}ASSUME {{ CREATE (:D {{n: 'd9'}}) }} THEN {{ {ABDUCE_D2} }}");
    let result = db.session().locy(&program).await?;
    assert_eq!(
        proposed(abduction(&result)?)?,
        vec![("c".to_string(), Value::Null)]
    );
    Ok(())
}

/// Setting `c` to zero would end `strong`, but the type forbids zero: that
/// candidate does not hold, and the removal beside it still does.
async fn assert_only_the_removal_holds(db: &Uni, program: &str) -> Result<()> {
    let result = db.session().locy(program).await?;
    let found = abduction(&result)?;
    let holds = |wanted: fn(&Modification) -> bool| -> Vec<bool> {
        found
            .modifications
            .iter()
            .filter(|m| wanted(&m.modification))
            .map(|m| m.validated)
            .collect()
    };
    let changes = holds(|m| matches!(m, Modification::ChangeProperty { .. }));
    let removals = holds(|m| matches!(m, Modification::RemoveEdge { .. }));
    assert_eq!(changes, [false], "{:?}", found.modifications);
    assert_eq!(removals, [true], "{:?}", found.modifications);
    Ok(())
}

#[tokio::test]
async fn an_edit_a_constraint_forbids_does_not_hold() -> Result<()> {
    const STRONG: &str = "CREATE RULE strong AS MATCH (d:D)-[b:B]->(p:P) WHERE b.c > 0.1 \
                          YIELD KEY d, KEY p\n\
                          ABDUCE NOT strong WHERE d.n = 'd1'";
    let db = graph(Declared::With("r.c > 0")).await?;
    assert_only_the_removal_holds(&db, STRONG).await?;

    // Another edge already has the zero.
    let db = graph(Declared::With("r.c IS UNIQUE")).await?;
    exec(
        &db,
        "MATCH (d:D {n: 'd2'}), (p:P) CREATE (d)-[:B {c: 0.0}]->(p)",
    )
    .await?;
    assert_only_the_removal_holds(&db, STRONG).await?;

    // The same for a node's property.
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("D")
        .property("n", DataType::String)
        .property("c", DataType::Float64)
        .apply()
        .await?;
    exec(&db, "CREATE (:D {n: 'd1', c: 0.5})-[:B]->(:P {n: 'p1'})").await?;
    exec(&db, "CREATE CONSTRAINT rule ON (d:D) ASSERT d.c > 0").await?;
    assert_only_the_removal_holds(
        &db,
        "CREATE RULE strong AS MATCH (d:D)-[:B]->(p:P) WHERE d.c > 0.1 YIELD KEY d, KEY p\n\
         ABDUCE NOT strong WHERE d.n = 'd1'",
    )
    .await
}
