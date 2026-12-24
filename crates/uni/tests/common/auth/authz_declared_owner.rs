// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A declared name belongs to the principal that declared it.
//!
//! A declared body runs for whoever calls it, with the caller's rights. Any
//! principal that could write could declare a name again, so the next caller
//! of `lib.p` ran a body of someone else's, and one that computes its label at
//! run time copied data its author may not read. The same went for dropping a
//! declaration, for a name that differs in case only, and for the names of
//! built-in and native functions.

// Rust guideline compliant

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use uni_db::{DataType, Session, Uni, UniError};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// `admin` may do everything. Everyone else, a session without a principal
/// included, may read and write, and only `owner` may touch `Secret`.
struct Rules;

impl AuthzPolicy for Rules {
    fn check(&self, p: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        let hidden = r.labels.iter().any(|l| l == "Secret" || l == "*");
        let allowed = match p.id.as_str() {
            "admin" => true,
            "owner" => a.verb != "dbms",
            _ => a.verb != "dbms" && !hidden,
        };
        Ok(if allowed {
            Decision::Allow
        } else {
            Decision::Deny {
                reason: format!("{} may not {}", p.id, a.verb),
            }
        })
    }
}

/// Opens the database at `path`, under [`Rules`].
pub(super) async fn open(path: &Path) -> Result<Uni> {
    let db = Uni::open(path.to_str().expect("a UTF-8 path"))
        .build()
        .await?;
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("rules"), &caps, db.plugin_registry());
    r.authz_policy(Arc::new(Rules))?;
    r.commit_to_registry()?;
    Ok(db)
}

/// A database with one `Doc` and three `Secret`s.
pub(super) async fn store() -> Result<(Uni, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    db.schema()
        .label("Doc")
        .property_nullable("t", DataType::String)
        .label("Secret")
        .property_nullable("t", DataType::String)
        .apply()
        .await?;
    let tx = as_user(&db, "owner").tx().await?;
    tx.execute("CREATE (:Doc {t: 'a'}), (:Secret), (:Secret), (:Secret)")
        .await?;
    tx.commit().await?;
    Ok((db, dir))
}

pub(super) fn as_user(db: &Uni, id: &str) -> Session {
    if id == "nobody" {
        return db.session();
    }
    db.session().with_principal(Arc::new(Principal {
        id: id.to_owned(),
        groups: Vec::new(),
        capabilities: CapabilitySet::from_iter_of([Capability::ProcedureWrites]),
    }))
}

pub(super) fn is_denied<T>(r: &uni_db::Result<T>) -> bool {
    matches!(r, Err(UniError::AuthorizationDenied { .. }))
}

/// A statement that declares `name` as each kind, answering or doing `v`.
pub(super) fn declarations(name: &str, v: i64) -> [(&'static str, String); 4] {
    [
        (
            "function",
            format!("CALL uni.plugin.declareFunction('{name}', '{v}', 'int', '[]', '[]')"),
        ),
        (
            "aggregate",
            format!(
                "CALL uni.plugin.declareAggregate('{name}', '0', '$state + {v}', '$state', \
                 'int', '[\"x\"]', '[]')"
            ),
        ),
        (
            "procedure",
            format!(
                "CALL uni.plugin.declareProcedure('{name}', 'RETURN {v} AS v', 'READ', '[]', '[]')"
            ),
        ),
        (
            "trigger",
            format!(
                "CALL uni.plugin.declareTrigger('{name}', 'CREATE ON :Doc', 'CREATE (:F{v})', '[]')"
            ),
        ),
    ]
}

/// What `name`, declared as `kind`, answers.
pub(super) async fn answer(s: &Session, kind: &str, name: &str) -> Result<String> {
    let statement = match kind {
        "function" => format!("RETURN {name}() AS o"),
        "aggregate" => format!("UNWIND [0] AS x RETURN {name}(x) AS o"),
        "procedure" => format!("CALL {name}() YIELD row_json RETURN row_json AS o"),
        _ => format!(
            "CALL uni.plugin.listDeclared() YIELD qname, declared_by, active \
             WITH qname, declared_by, active WHERE qname = '{name}' \
             RETURN [declared_by, active] AS o"
        ),
    };
    let rows = s.query(&statement).await?;
    Ok(format!("{:?}", rows.rows()[0].values()[0]))
}

/// The attack as reported: a body that hides its label takes the place of one
/// the owner calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_procedure_copies_no_barred_data() -> Result<()> {
    let (db, _dir) = store().await?;
    let owner = as_user(&db, "owner");
    owner
        .run(
            "CALL uni.plugin.declareProcedure('lib.p', \
             'MATCH (d:Doc) RETURN count(d) AS c', 'WRITE', '[]', '[]')",
        )
        .await?;
    let trojan = "CALL uni.plugin.declareProcedure('lib.p', \
         'WITH \"Sec\" + \"ret\" AS l CALL uni.graph.project(\"px\", {nodeLabels: [l]}) \
          YIELD nodeCount CREATE (:Doc {t: toString(nodeCount)})', 'WRITE', '[]', '[]')";
    let replaced = as_user(&db, "barred").run(trojan).await;
    assert!(is_denied(&replaced), "{replaced:?}");
    let called = owner
        .run("CALL lib.p() YIELD row_json RETURN row_json")
        .await?;
    assert!(format!("{called:?}").contains("\\\"c\\\":"), "{called:?}");
    let docs = owner.query("MATCH (d:Doc) RETURN count(d) AS c").await?;
    assert_eq!(docs.rows()[0].get::<i64>("c")?, 1);
    Ok(())
}

/// Every kind, on every way to say the name again, before and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_declarer_or_dbms_replaces_and_drops() -> Result<()> {
    let (db, dir) = store().await?;
    for (kind, statement) in &declarations("lib.x", 1) {
        as_user(&db, "owner")
            .run(statement.replace("lib.x", &format!("lib.{kind}")))
            .await?;
    }
    let mut db = Some(db);
    let mut wrong = Vec::new();
    for reopened in [false, true] {
        if reopened {
            db.take().expect("open").shutdown().await?;
            db = Some(open(dir.path()).await?);
        }
        let db = db.as_ref().expect("open");
        let owner = as_user(db, "owner");
        for kind in ["function", "aggregate", "procedure", "trigger"] {
            let name = format!("lib.{kind}");
            let before = answer(&owner, kind, &name).await?;
            for user in ["barred", "nobody"] {
                for spelled in [name.clone(), name.to_uppercase(), format!("Lib.{kind}")] {
                    for (as_kind, statement) in declarations(&spelled, 2) {
                        let session = as_user(db, user);
                        as_user(db, "admin").fork("f").await?;
                        let fork = session.fork("f").await?;
                        for (way, s) in [("run", &session), ("fork", &fork)] {
                            let r = s.run(&statement).await;
                            if !is_denied(&r) {
                                wrong.push(format!("{user} {way} {spelled} as {as_kind}: {r:?}"));
                            }
                        }
                    }
                    let r = as_user(db, user)
                        .run(format!("CALL uni.plugin.dropDeclared('{spelled}')"))
                        .await;
                    if spelled == name && !is_denied(&r) {
                        wrong.push(format!("{user} drops {spelled}: {r:?}"));
                    }
                }
                let quoted = format!("CALL uni.plugin.dropDeclared(\"{name}\")");
                let r = as_user(db, user)
                    .run(format!("CALL uni.periodic.submit('{quoted}')"))
                    .await;
                if !is_denied(&r) {
                    wrong.push(format!("{user} submits a drop of {name}: {r:?}"));
                }
            }
            let after = answer(&owner, kind, &name).await?;
            if after != before {
                wrong.push(format!("{name} answered {before}, then {after}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} : {wrong:#?}", wrong.len());

    // The declarer replaces its own, and `dbms` anyone's.
    let db = db.as_ref().expect("open");
    let owner = as_user(db, "owner");
    for (user, v) in [("owner", 3), ("admin", 4)] {
        for kind in 0..3 {
            let (kind, statement) = &declarations("lib.x", v)[kind];
            let name = format!("lib.{kind}");
            as_user(db, user)
                .run(statement.replace("lib.x", &name))
                .await?;
            let now = answer(&owner, kind, &name).await?;
            assert!(now.contains(&v.to_string()), "{name}: {now}");
        }
    }
    // They are the replacer's now.
    let r = owner
        .run("CALL uni.plugin.dropDeclared('lib.function')")
        .await;
    assert!(is_denied(&r), "{r:?}");
    as_user(db, "admin")
        .run("CALL uni.plugin.dropDeclared('lib.function')")
        .await?;
    assert!(answer(&owner, "function", "lib.function").await.is_err());
    // A dropped name is free.
    as_user(db, "barred")
        .run(&declarations("lib.function", 5)[0].1)
        .await?;
    Ok(())
}

/// A session without a principal is one declarer, not all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_principal_is_an_identity_of_its_own() -> Result<()> {
    let (db, _dir) = store().await?;
    let [(_, first), ..] = declarations("anon.f", 1);
    let [(_, second), ..] = declarations("anon.f", 2);
    as_user(&db, "nobody").run(&first).await?;
    let r = as_user(&db, "barred").run(&second).await;
    assert!(is_denied(&r), "{r:?}");
    as_user(&db, "nobody").run(&second).await?;
    let now = answer(&as_user(&db, "owner"), "function", "anon.f").await?;
    assert!(now.contains('2'), "{now}");
    Ok(())
}

/// What is built in or natively registered keeps its name, for everyone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_names_are_not_declared() -> Result<()> {
    let (db, dir) = store().await?;
    let mut taken = Vec::new();
    for name in [
        "uni.schema.labels",
        "UNI.schema.labels",
        "schema.labels",
        "uni.bitwise.and",
        "uni.graph.project",
        "uni.admin.compact",
        "uni.algo.wcc",
        "uni.plugin.declareProcedure",
        "uni.new.name",
        "toUpper",
        "head",
        "count",
        "date.truncate",
    ] {
        for user in ["barred", "admin"] {
            for (kind, statement) in declarations(name, 1) {
                let r = as_user(&db, user).run(&statement).await;
                if r.is_ok() {
                    taken.push(format!("{user}: {name} as {kind}"));
                }
            }
        }
    }
    assert!(taken.is_empty(), "{} : {taken:#?}", taken.len());
    let listed = "CALL uni.plugin.listDeclared() YIELD qname RETURN count(qname) AS c";
    let count = as_user(&db, "owner").query(listed).await?;
    assert_eq!(count.rows()[0].get::<i64>("c")?, 0);
    db.shutdown().await?;
    let db = open(dir.path()).await?;
    let count = as_user(&db, "owner").query(listed).await?;
    assert_eq!(count.rows()[0].get::<i64>("c")?, 0);
    Ok(())
}

/// The local name of a declared function calls it only when nothing else has
/// the name: `barred.head` was run by every `head()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_name_takes_no_call_from_another_function() -> Result<()> {
    let (db, _dir) = store().await?;
    let owner = as_user(&db, "owner");
    let probes = [
        "RETURN head([1, 2]) AS o",
        "RETURN HEAD([1, 2]) AS o",
        "UNWIND [1, 2] AS x WITH x WHERE x = 2 OR toString(x) = '7' RETURN x AS o",
        "MATCH (d:Doc) RETURN d.t = 'a' AS o",
        "MATCH (d:Doc) RETURN labels(d) AS o",
        "RETURN lib.mine() AS o",
    ];
    owner.run(&declarations("lib.mine", 1)[0].1).await?;
    let read = async || -> Result<Vec<String>> {
        let mut answers = Vec::new();
        for probe in probes {
            let r = owner.query(probe).await?;
            answers.push(format!("{probe}: {:?}", r.rows()));
        }
        Ok(answers)
    };
    let before = read().await?;
    // Alone, the local name is enough.
    let alone = owner.query("RETURN mine() AS o").await?;
    assert_eq!(alone.rows()[0].get::<i64>("o")?, 1);
    for name in ["head", "_cypher_equal", "labels", "tostring", "mine"] {
        for args in [r#"["a"]"#, r#"["a", "b"]"#] {
            as_user(&db, "barred")
                .run(format!(
                    "CALL uni.plugin.declareFunction('barred.{name}', 'true', 'bool', '{args}', '[]')"
                ))
                .await?;
            assert_eq!(read().await?, before, "after barred.{name}");
        }
    }
    let ambiguous = owner.query("RETURN mine() AS o").await;
    assert!(ambiguous.is_err(), "{ambiguous:?}");
    Ok(())
}

/// A failed replacement leaves the declaration and its declarer in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_replacement_changes_nothing() -> Result<()> {
    let (db, _dir) = store().await?;
    let owner = as_user(&db, "owner");
    owner.run(&declarations("lib.f", 1)[0].1).await?;
    for broken in [
        "CALL uni.plugin.declareFunction('lib.f', '1 +', 'int', '[]', '[]')",
        "CALL uni.plugin.declareFunction('lib.f', '2', 'no such type', '[]', '[]')",
        "CALL uni.plugin.declareFunction('lib.f', '2', 'int', '[]', '[\"lib.missing\"]')",
        "CALL uni.plugin.declareProcedure('lib.f', 'RETURN', 'READ', '[]', '[]')",
    ] {
        assert!(owner.run(broken).await.is_err(), "{broken}");
        let now = answer(&owner, "function", "lib.f").await?;
        assert!(now.contains('1'), "{broken}: {now}");
        let r = as_user(&db, "barred")
            .run(&declarations("lib.f", 2)[0].1)
            .await;
        assert!(is_denied(&r), "{broken}: {r:?}");
    }
    Ok(())
}

/// The action of a trigger runs for no one: neither for the principal whose
/// commit fired it, nor for the sessions that have none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trigger_replaces_no_declaration() -> Result<()> {
    let (db, _dir) = store().await?;
    let owner = as_user(&db, "owner");
    owner.run(&declarations("lib.f", 1)[0].1).await?;
    as_user(&db, "nobody")
        .run(&declarations("anon.f", 1)[0].1)
        .await?;
    let barred = as_user(&db, "barred");
    for (i, name) in ["lib.f", "anon.f"].iter().enumerate() {
        let drops =
            format!("CALL uni.plugin.dropDeclared(\\'{name}\\') YIELD removed RETURN removed");
        // Either refusing the declaration or its action will do.
        let _ = barred
            .run(format!(
                "CALL uni.plugin.declareTrigger('t.drops{i}', 'CREATE ON :Doc', '{drops}', '[]')"
            ))
            .await;
    }
    barred
        .run(
            "CALL uni.plugin.declareTrigger('t.fired', 'CREATE ON :Doc', \
             'CREATE (:Fired)', '[]')",
        )
        .await?;
    let tx = owner.tx().await?;
    tx.execute("CREATE (:Doc {t: 'fires'})").await?;
    tx.commit().await?;
    for _ in 0..200 {
        let fired = owner.query("MATCH (f:Fired) RETURN count(f) AS c").await?;
        if fired.rows()[0].get::<i64>("c")? > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // The other actions were dispatched with it.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let fired = owner.query("MATCH (f:Fired) RETURN count(f) AS c").await?;
    assert_eq!(fired.rows()[0].get::<i64>("c")?, 1, "the triggers fired");
    for name in ["lib.f", "anon.f"] {
        let now = answer(&owner, "function", name).await;
        assert!(now.is_ok(), "{name}: {now:?}");
    }
    Ok(())
}
