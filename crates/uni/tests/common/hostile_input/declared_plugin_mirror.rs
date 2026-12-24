// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The graph record of a declared plugin: its text is data, and it exists
//! exactly when the declaration does.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use uni_db::{Session, Uni, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Keeps `barred` off `Secret`, and refuses the anonymous principal everything.
struct Policy;

impl AuthzPolicy for Policy {
    fn check(
        &self,
        principal: &Principal,
        _: &Action,
        resource: &Resource,
    ) -> std::result::Result<Decision, AuthzError> {
        let refused = match principal.id.as_str() {
            "barred" => resource.labels.iter().any(|l| l == "Secret"),
            "anonymous" => true,
            _ => false,
        };
        Ok(if refused {
            Decision::Deny {
                reason: "no".into(),
            }
        } else {
            Decision::Allow
        })
    }
}

fn install_policy(db: &Uni) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("mirror-policy"), &caps, db.plugin_registry());
    r.authz_policy(Arc::new(Policy))?;
    r.commit_to_registry()?;
    Ok(())
}

fn as_user(db: &Uni, id: &str) -> Session {
    db.session().with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::from_iter_of([Capability::ProcedureWrites]),
    }))
}

/// Declares `t.<name>` with `body` as a read procedure in `tx`.
async fn declare(tx: &uni_db::Transaction, name: &str, body: &str) -> Result<()> {
    tx.query_with(
        "CALL uni.plugin.declareProcedure($name, $body, 'READ', '[]', '[]') \
         YIELD registered RETURN registered",
    )
    .param("name", name)
    .param("body", body)
    .fetch_all()
    .await?;
    Ok(())
}

async fn mirrored(session: &Session) -> Result<Vec<(String, String)>> {
    let rows = session
        .query("MATCH (p:_DeclaredPlugin) RETURN p.qname AS q, p.body AS b ORDER BY q")
        .await?;
    rows.rows()
        .iter()
        .map(|r| Ok((r.get::<String>("q")?, r.get::<String>("b")?)))
        .collect()
}

async fn count(session: &Session, cypher: &str) -> Result<i64> {
    Ok(session.query(cypher).await?.rows()[0].get::<i64>("n")?)
}

const INJECTION: &str = r#"RETURN "\' WITH p MATCH (s:Secret) CREATE (:Doc {t: s.t}) //" AS v"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declared_body_is_stored_as_text_and_never_run() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Secret {t: 'classified'}), (:Doc {t: 'open'})")
        .await?;
    tx.commit().await?;

    let tx = as_user(&db, "barred").tx().await?;
    declare(&tx, "t.inj", INJECTION).await?;
    tx.commit().await?;

    let owner = as_user(&db, "owner");
    assert_eq!(
        count(&owner, "MATCH (d:Doc) RETURN count(d) AS n").await?,
        1,
        "the declared body ran inside the record's own statement"
    );
    assert_eq!(
        mirrored(&owner).await?,
        vec![("t.inj".to_owned(), INJECTION.to_owned())]
    );
    Ok(())
}

/// Every text field is data: quotes, backslashes and comments in each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_field_of_a_declaration_keeps_its_text() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let who = r"o'neil\' //";
    let tx = as_user(&db, who).tx().await?;
    declare(&tx, "t.a", "RETURN 1 AS v").await?;
    tx.query(
        r#"CALL uni.plugin.declareFunction('t.f', '$x + "\\\'" ', 'string', '["x"]', '["t.a"]')
           YIELD registered RETURN registered"#,
    )
    .await?;
    tx.commit().await?;
    let rows = db
        .session()
        .query(
            "MATCH (p:_DeclaredPlugin {qname: 't.f'}) \
             RETURN p.body AS b, p.declared_by AS d, p.dependencies AS deps, p.active AS a",
        )
        .await?;
    let row = &rows.rows()[0];
    assert_eq!(row.get::<String>("b")?, r#"$x + "\'" "#);
    assert_eq!(row.get::<String>("d")?, who);
    assert_eq!(
        row.value("deps"),
        Some(&Value::List(vec![Value::String("t.a".into())]))
    );
    assert!(row.get::<bool>("a")?);

    let tx = db.session().tx().await?;
    tx.execute("CALL uni.plugin.dropDeclared('t.f')").await?;
    tx.commit().await?;
    assert_eq!(
        count(
            &db.session(),
            "MATCH (p:_DeclaredPlugin {qname: 't.f'}) RETURN count(p) AS n"
        )
        .await?,
        0
    );
    Ok(())
}

/// The record is the database's own write: a policy that refuses the
/// anonymous principal must not separate it from the declaration.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_record_does_not_depend_on_the_policies() -> Result<()> {
    let db = Uni::temporary().build().await?;
    install_policy(&db)?;
    let tx = as_user(&db, "owner").tx().await?;
    declare(&tx, "t.p", "RETURN 1 AS v").await?;
    tx.commit().await?;
    assert_eq!(mirrored(&as_user(&db, "owner")).await?.len(), 1);
    Ok(())
}

/// ... nor on the runtime the caller happens to use.
#[tokio::test]
async fn the_record_is_written_on_a_current_thread_runtime() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let tx = as_user(&db, "owner").tx().await?;
    declare(&tx, "t.p", "RETURN 1 AS v").await?;
    tx.commit().await?;
    assert_eq!(mirrored(&db.session()).await?.len(), 1);
    Ok(())
}

async fn declared(db: &Uni) -> Result<i64> {
    count(
        &db.session(),
        "CALL uni.plugin.listDeclared() YIELD qname RETURN count(*) AS n",
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_declaration_leaves_nothing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path");
    {
        let db = Uni::open(path).build().await?;
        let tx = as_user(&db, "owner").tx().await?;
        declare(&tx, "t.p", "RETURN 1 AS v").await?;
        tx.execute("CALL t.p()").await?;
        tx.rollback();
        assert_eq!(declared(&db).await?, 0, "the declaration survived");
        assert!(mirrored(&db.session()).await?.is_empty(), "its record did");
        assert!(db.session().query("CALL t.p()").await.is_err());

        // Dropped without a commit, and refused at commit.
        let tx = as_user(&db, "owner").tx().await?;
        declare(&tx, "t.p", "RETURN 1 AS v").await?;
        drop(tx);
        assert_eq!(declared(&db).await?, 0, "a dropped transaction's did");
        db.shutdown().await?;
    }
    let db = Uni::open(path).build().await?;
    assert_eq!(declared(&db).await?, 0, "it came back at the next open");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_change_restores_the_declaration() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let owner = as_user(&db, "owner");
    let tx = owner.tx().await?;
    declare(&tx, "t.p", "RETURN 1 AS v").await?;
    tx.commit().await?;
    let answer = async || -> Result<String> {
        Ok(db.session().query("CALL t.p()").await?.rows()[0].get::<String>("row_json")?)
    };
    let before = answer().await?;

    let tx = owner.tx().await?;
    declare(&tx, "t.p", "RETURN 2 AS v").await?;
    tx.rollback();
    assert_eq!(answer().await?, before);

    let tx = owner.tx().await?;
    tx.execute("CALL uni.plugin.dropDeclared('t.p')").await?;
    tx.rollback();
    assert_eq!(answer().await?, before);
    assert_eq!(
        mirrored(&db.session()).await?,
        vec![("t.p".to_owned(), "RETURN 1 AS v".to_owned())]
    );
    Ok(())
}

/// Two open transactions: one name belongs to the first that changed it, two
/// names do not conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_transactions_declare_without_mixing() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let owner = as_user(&db, "owner");
    let other = as_user(&db, "other");
    let first = owner.tx().await?;
    let second = other.tx().await?;
    declare(&first, "t.a", "RETURN 1 AS v").await?;
    declare(&second, "t.b", "RETURN 2 AS v").await?;
    let third = as_user(&db, "third").tx().await?;
    let e = declare(&third, "t.a", "RETURN 3 AS v")
        .await
        .expect_err("a name another transaction is changing");
    drop(third);
    assert!(e.to_string().contains("t.a"), "{e}");
    first.commit().await?;
    second.commit().await?;
    assert_eq!(
        mirrored(&db.session()).await?,
        vec![
            ("t.a".to_owned(), "RETURN 1 AS v".to_owned()),
            ("t.b".to_owned(), "RETURN 2 AS v".to_owned())
        ]
    );

    // The name is free again, whichever way the first transaction ended.
    let tx = owner.tx().await?;
    declare(&tx, "t.a", "RETURN 3 AS v").await?;
    tx.commit().await?;
    assert_eq!(declared(&db).await?, 2);
    Ok(())
}

/// A declaration is the database's, so one made on a fork outlives the fork.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_on_a_fork_is_recorded_on_the_primary() -> Result<()> {
    let db = Uni::temporary().build().await?;
    let owner = as_user(&db, "owner");
    {
        let fork = owner.fork("f").await?;
        let tx = fork.tx().await?;
        declare(&tx, "t.p", "RETURN 1 AS v").await?;
        tx.commit().await?;
        let tx = fork.tx().await?;
        declare(&tx, "t.q", "RETURN 1 AS v").await?;
        tx.rollback();
    }
    assert_eq!(declared(&db).await?, 1);
    assert_eq!(
        mirrored(&db.session()).await?,
        vec![("t.p".to_owned(), "RETURN 1 AS v".to_owned())]
    );
    Ok(())
}

/// `strict_schema` holds for a caller's labels, not for the database's own.
#[tokio::test]
async fn a_strict_schema_does_not_lose_the_record() -> Result<()> {
    let db = Uni::in_memory()
        .config(uni_db::UniConfig {
            strict_schema: true,
            ..Default::default()
        })
        .build()
        .await?;
    let user = as_user(&db, "author");
    let tx = user.tx().await?;
    declare(&tx, "t.one", "RETURN 1 AS x").await?;
    tx.commit().await?;
    assert_eq!(mirrored(&user).await?.len(), 1);

    let tx = user.tx().await?;
    let refused = tx.execute("CREATE (:Undeclared {x: 1})").await;
    assert!(refused.is_err(), "the caller's own label is still refused");
    tx.rollback();
    let tx = user.tx().await?;
    let refused = tx.execute("CREATE (:_DeclaredPlugin {qname: 'x'})").await;
    assert!(refused.is_err(), "so is the database's, from a caller");
    Ok(())
}
