// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Whose a declared name is, while a transaction changes it and after.
//!
//! A declaration takes effect in its transaction at once and is undone when
//! that does not commit. The declarer has to come back with it: were the name
//! left to the principal that rolled back, or free, the next one to declare it
//! would answer the owner's callers.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use uni_db::{Session, Transaction, Uni, UniError};
use uni_plugin::traits::connector::Principal;
use uni_plugin::{Capability, CapabilitySet};

use super::authz_declared_owner::{answer, as_user, declarations, is_denied, open, store};

const KINDS: [&str; 4] = ["function", "aggregate", "procedure", "trigger"];

fn declaration(kind: &str, name: &str, v: i64) -> String {
    let all = declarations(name, v);
    let (_, statement) = all.into_iter().find(|(k, _)| *k == kind).expect("a kind");
    statement
}

fn drop_of(name: &str) -> String {
    format!("CALL uni.plugin.dropDeclared('{name}')")
}

/// How a transaction ends without committing.
#[derive(Debug, Clone, Copy)]
enum Undo {
    Rollback,
    Drop,
}

impl Undo {
    fn end(self, tx: Transaction) {
        match self {
            Undo::Rollback => tx.rollback(),
            Undo::Drop => drop(tx),
        }
    }
}

/// `declared_by` of `name`, as listed and as in its graph record.
async fn declarers(s: &Session, name: &str) -> Result<Vec<String>> {
    let mut found = Vec::new();
    for q in [
        "CALL uni.plugin.listDeclared() YIELD qname, declared_by \
         WITH qname, declared_by WHERE qname = $name RETURN declared_by AS d",
        "MATCH (p:_DeclaredPlugin {qname: $name}) RETURN p.declared_by AS d",
    ] {
        let rows = s.query_with(q).param("name", name).fetch_all().await?;
        for row in rows.rows() {
            found.push(row.get::<String>("d")?);
        }
    }
    Ok(found)
}

/// What `owner` declared answers as before, is recorded as theirs, and is
/// not another's to change.
async fn assert_owned(db: &Uni, kind: &str, name: &str, before: &str, at: &str) -> Result<()> {
    let owner = as_user(db, "owner");
    assert_eq!(answer(&owner, kind, name).await?, before, "{at}");
    assert_eq!(declarers(&owner, name).await?, ["owner", "owner"], "{at}");
    for statement in [declaration(kind, name, 9), drop_of(name)] {
        for user in ["barred", "nobody"] {
            let r = as_user(db, user).run(&statement).await;
            assert!(is_denied(&r), "{at}: {user}: {statement}: {r:?}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undone_change_gives_the_name_back_to_its_declarer() -> Result<()> {
    let (db, dir) = store().await?;
    let mut names = Vec::new();
    for kind in KINDS {
        for undo in [Undo::Rollback, Undo::Drop] {
            for on_fork in [false, true] {
                let name = format!("lib.{kind}_{undo:?}_{on_fork}").to_lowercase();
                let owner = as_user(&db, "owner");
                owner.run(declaration(kind, &name, 1)).await?;
                let before = answer(&owner, kind, &name).await?;
                let admin = if on_fork {
                    as_user(&db, "admin").fork("f").await?
                } else {
                    as_user(&db, "admin")
                };
                let replace = declaration(kind, &name, 2);
                let changes = [
                    vec![replace.clone()],
                    vec![drop_of(&name)],
                    vec![drop_of(&name), replace.clone()],
                    vec![replace.clone(), drop_of(&name)],
                    vec![replace.clone(), declaration(kind, &name, 3)],
                ];
                for change in &changes {
                    let at = format!("{name}: {change:?}");
                    let tx = admin.tx().await?;
                    for statement in change {
                        tx.execute(statement).await?;
                    }
                    // Not decided yet, so nobody's to take, in any spelling.
                    for spelled in [name.clone(), name.to_uppercase()] {
                        let taken = as_user(&db, "barred")
                            .run(declaration(kind, &spelled, 9))
                            .await;
                        assert!(taken.is_err(), "{at}: taken as {spelled}");
                    }
                    undo.end(tx);
                    assert_owned(&db, kind, &name, &before, &at).await?;
                }
                names.push((kind, name, before));
            }
        }
    }
    db.shutdown().await?;
    let db = open(dir.path()).await?;
    for (kind, name, before) in &names {
        assert_owned(&db, kind, name, before, "reopened").await?;
        // Still the owner's to change.
        as_user(&db, "owner").run(drop_of(name)).await?;
    }
    Ok(())
}

/// A committed replacement is the replacer's, in the list, in the graph
/// record and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_change_moves_the_name() -> Result<()> {
    let (db, dir) = store().await?;
    for kind in KINDS {
        let name = format!("lib.{kind}");
        as_user(&db, "owner")
            .run(declaration(kind, &name, 1))
            .await?;
        let tx = as_user(&db, "admin").tx().await?;
        tx.execute(&drop_of(&name)).await?;
        tx.execute(&declaration(kind, &name, 2)).await?;
        tx.commit().await?;
    }
    db.shutdown().await?;
    let db = open(dir.path()).await?;
    for kind in KINDS {
        let name = format!("lib.{kind}");
        let owner = as_user(&db, "owner");
        assert_eq!(declarers(&owner, &name).await?, ["admin", "admin"]);
        let r = owner.run(declaration(kind, &name, 3)).await;
        assert!(is_denied(&r), "{name}: {r:?}");
    }
    Ok(())
}

/// A name nobody had is free again once its first declaration is undone, and
/// was not for as long as that was open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undone_first_declaration_leaves_the_name_free() -> Result<()> {
    let (db, _dir) = store().await?;
    for kind in KINDS {
        let name = format!("new.{kind}");
        let tx = as_user(&db, "owner").tx().await?;
        tx.execute(&declaration(kind, &name, 1)).await?;
        let r = as_user(&db, "barred")
            .run(declaration(kind, &name.to_uppercase(), 2))
            .await;
        assert!(r.is_err(), "{name}: another spelling was free");
        tx.rollback();
        as_user(&db, "barred")
            .run(declaration(kind, &name, 2))
            .await?;
        let owner = as_user(&db, "owner");
        assert_eq!(declarers(&owner, &name).await?, ["barred", "barred"]);
    }
    Ok(())
}

/// A refused statement leaves the transaction's own declarations, and the
/// name it was refused, as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_in_a_transaction_releases_the_name() -> Result<()> {
    let (db, _dir) = store().await?;
    let owner = as_user(&db, "owner");
    owner.run(declaration("function", "lib.f", 1)).await?;
    let barred = as_user(&db, "barred");
    for refused in [
        declaration("function", "lib.f", 2),
        declaration("function", "LIB.f", 2),
        declaration("function", "uni.schema.labels", 2),
        declaration("function", "head", 2),
        drop_of("lib.f"),
    ] {
        let tx = barred.tx().await?;
        assert!(tx.execute(&refused).await.is_err(), "{refused}");
        // While that transaction is still open.
        owner.run(declaration("function", "lib.f", 1)).await?;
        tx.rollback();
    }
    assert!(answer(&owner, "function", "lib.f").await?.contains('1'));
    Ok(())
}

/// The graph record tells who declared a name; it does not decide it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forged_record_moves_no_name() -> Result<()> {
    let (db, dir) = store().await?;
    let owner = as_user(&db, "owner");
    owner.run(declaration("procedure", "lib.p", 1)).await?;
    let before = answer(&owner, "procedure", "lib.p").await?;
    // The right to read every label, as the pattern alone would be refused.
    let admin = as_user(&db, "admin");
    for forged in [
        "MATCH (p:_DeclaredPlugin {qname: 'lib.p'}) \
         SET p.declared_by = 'barred', p.body = 'RETURN 9 AS v'",
        "CREATE (:_DeclaredPlugin {qname: 'lib.p', kind: 'procedure', \
         body: 'RETURN 9 AS v', signature_json: '{\"mode\":\"READ\"}', \
         dependencies: [], declared_by: 'barred', active: true})",
    ] {
        let _ = admin.run(forged).await;
    }
    let mut db = db;
    for reopened in [false, true] {
        if reopened {
            db.shutdown().await?;
            db = open(dir.path()).await?;
        }
        assert_eq!(
            answer(&as_user(&db, "owner"), "procedure", "lib.p").await?,
            before
        );
        let r = as_user(&db, "barred")
            .run(declaration("procedure", "lib.p", 9))
            .await;
        assert!(is_denied(&r), "{r:?}");
    }
    Ok(())
}

/// A procedure that may change the schema needs the capability, the policy's
/// right for its body, and the name: each is missing alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_procedure_needs_capability_right_and_name() -> Result<()> {
    let (db, _dir) = store().await?;
    let session = |id: &str, capabilities: &[Capability]| {
        db.session().with_principal(Arc::new(Principal {
            id: id.to_owned(),
            groups: Vec::new(),
            capabilities: CapabilitySet::from_iter_of(capabilities.iter().cloned()),
        }))
    };
    let writes = [Capability::ProcedureWrites];
    let schema = [Capability::ProcedureWrites, Capability::ProcedureSchema];
    let declare = |name: &str, body: &str| {
        format!("CALL uni.plugin.declareProcedure('{name}', '{body}', 'SCHEMA', '[]', '[]')")
    };
    let index = "CREATE INDEX made FOR (d:Doc) ON (d.t)";

    // The name and the right, without the capability; `dbms` is no substitute.
    for id in ["owner", "admin"] {
        let r = session(id, &writes).run(declare("lib.ddl", index)).await;
        let e = r.expect_err("no capability").to_string();
        assert!(e.contains("schema") || e.contains("Schema"), "{e}");
    }
    let owner = session("owner", &schema);
    owner.run(declare("lib.ddl", index)).await?;

    // Capability and right, without the name.
    let r = session("barred", &schema)
        .run(declare("lib.ddl", index))
        .await;
    assert!(is_denied(&r), "{r:?}");
    // Capability and a name of its own, without the right for the body.
    let r = session("barred", &schema)
        .run(declare(
            "lib.other",
            "CREATE INDEX hidden FOR (s:Secret) ON (s.t)",
        ))
        .await;
    assert!(is_denied(&r), "{r:?}");
    assert!(declarers(&owner, "lib.other").await?.is_empty());

    // A rolled-back replacement by `dbms` leaves the owner's.
    let tx = session("admin", &schema).tx().await?;
    tx.execute(&declare(
        "lib.ddl",
        "CREATE INDEX other FOR (d:Doc) ON (d.t)",
    ))
    .await?;
    tx.rollback();
    assert_eq!(declarers(&owner, "lib.ddl").await?, ["owner", "owner"]);
    Ok(())
}

/// `run` of a session that has no rights gives a typed refusal inside a
/// transaction as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_refusal_is_typed_in_a_transaction() -> Result<()> {
    let (db, _dir) = store().await?;
    as_user(&db, "owner")
        .run(declaration("function", "lib.f", 1))
        .await?;
    let tx = as_user(&db, "barred").tx().await?;
    let r = tx.execute(&drop_of("lib.f")).await;
    assert!(
        matches!(r, Err(UniError::AuthorizationDenied { .. })),
        "{r:?}"
    );
    Ok(())
}
