// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every statement is authorized under the verbs of what it does.
//!
//! The verb used to come from the first characters of the statement text, so
//! `CREATE VECTOR INDEX`, `ALTER LABEL`, `DROP EDGE TYPE`, `BACKUP`, `COPY`
//! and others were plain writes, and a principal allowed to write but not to
//! change the schema ran them. The policy here grants exactly the verbs named
//! by the principal's groups, and the tables below hold one row per kind of
//! statement: [`schema_commands`] is exhaustive over `SchemaCommand`, so a new
//! command does not compile until it has a row.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(authz_verbs)'

// Rust guideline compliant

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use uni_cypher::ast::{Query, SchemaCommand};
use uni_db::{DataType, Session, Uni, UniError, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

const VERBS: [&str; 4] = ["read", "write", "schema", "dbms"];

/// Allows a verb when the principal is in the group of that name, and refuses
/// everything touching a label in a `no:<Label>` group.
#[derive(Default)]
struct VerbPolicy {
    seen: Mutex<Vec<(String, String)>>,
}

impl VerbPolicy {
    /// The verbs asked for since the last call, for any resource.
    fn take_verbs(&self) -> Vec<String> {
        self.take_verbs_of(|_| true)
    }

    /// The verbs asked for since the last call, for the resource paths `of`
    /// accepts.
    fn take_verbs_of(&self, of: impl Fn(&str) -> bool) -> Vec<String> {
        std::mem::take(&mut *self.seen.lock().unwrap())
            .into_iter()
            .filter(|(_, path)| of(path))
            .map(|(verb, _)| verb)
            .collect()
    }
}

impl AuthzPolicy for VerbPolicy {
    fn check(&self, p: &Principal, a: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        self.seen
            .lock()
            .unwrap()
            .push((a.verb.clone(), r.path.clone()));
        let named = r
            .labels
            .iter()
            .any(|l| p.groups.contains(&format!("no:{l}")));
        if p.groups.contains(&a.verb) && !named {
            Ok(Decision::Allow)
        } else {
            Ok(Decision::Deny {
                reason: format!("{} may not {}", p.id, a.verb),
            })
        }
    }
}

fn register(db: &Uni) -> Result<Arc<VerbPolicy>> {
    let policy = Arc::new(VerbPolicy::default());
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("verb-policy"), &caps, db.plugin_registry());
    r.authz_policy(policy.clone())?;
    r.commit_to_registry()?;
    Ok(policy)
}

/// A session of a principal in `groups` (the verbs it holds).
fn as_groups<S: AsRef<str>>(db: &Uni, groups: &[S]) -> Session {
    let groups: Vec<String> = groups.iter().map(|g| g.as_ref().to_owned()).collect();
    db.session().with_principal(Arc::new(Principal {
        id: format!("user{groups:?}"),
        groups,
        capabilities: CapabilitySet::from_iter_of([
            Capability::ProcedureWrites,
            Capability::ProcedureSchema,
        ]),
    }))
}

fn admin(db: &Uni) -> Session {
    as_groups(db, &VERBS)
}

async fn store() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Doc")
        .property_nullable("t", DataType::String)
        .property_nullable("j", DataType::String)
        .property_nullable("tags", DataType::List(Box::new(DataType::String)))
        .property_nullable("v", DataType::Vector { dimensions: 2 })
        .label("Gone")
        .property_nullable("x", DataType::Int64)
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .property_nullable("w", DataType::Int64)
        .edge_type("GONE_EDGE", &["Doc"], &["Doc"])
        .property_nullable("x", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Doc {t: 'a'})-[:LIKES {w: 1}]->(:Doc {t: 'b'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

fn is_denied<T>(r: &uni_db::Result<T>) -> bool {
    matches!(r, Err(UniError::AuthorizationDenied { .. }))
}

/// One kind of statement and the verbs it needs.
struct Row {
    name: &'static str,
    cypher: String,
    needs: &'static [&'static str],
}

/// One row per `SchemaCommand` variant. The generated `variant_name` matches
/// without a wildcard, so a variant without a row is a compile error.
macro_rules! schema_commands {
    ($($variant:ident: $needs:expr, $cypher:expr;)+) => {
        #[deny(clippy::wildcard_enum_match_arm)]
        fn variant_name(command: &SchemaCommand) -> &'static str {
            match command {
                $(SchemaCommand::$variant { .. } => stringify!($variant),)+
            }
        }

        fn schema_commands() -> Vec<Row> {
            vec![$(Row {
                name: stringify!($variant),
                cypher: $cypher.to_owned(),
                needs: &$needs,
            },)+]
        }
    };
}

schema_commands! {
    CreateVectorIndex: ["schema"], "CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)";
    CreateFullTextIndex: ["schema"], "CREATE FULLTEXT INDEX fi FOR (d:Doc) ON EACH [d.t]";
    CreateScalarIndex: ["schema"], "CREATE INDEX si FOR (d:Doc) ON (d.t)";
    CreateJsonFtsIndex: ["schema"], "CREATE JSON FULLTEXT INDEX ji FOR (d:Doc) ON j";
    CreateInvertedIndex: ["schema"], "CREATE INVERTED INDEX ii FOR (d:Doc) ON (d.tags)";
    DropIndex: ["schema"], "DROP INDEX IF EXISTS si";
    CreateConstraint: ["schema"], "CREATE CONSTRAINT c ON (d:Doc) ASSERT d.t IS UNIQUE";
    DropConstraint: ["schema"], "DROP CONSTRAINT IF EXISTS c";
    CreateLabel: ["schema"], "CREATE LABEL IF NOT EXISTS Fresh (x INT)";
    CreateEdgeType: ["schema"], "CREATE EDGE TYPE IF NOT EXISTS FRESH_EDGE FROM Doc TO Doc";
    AlterLabel: ["schema"], "ALTER LABEL Doc ADD PROPERTY extra STRING";
    AlterEdgeType: ["schema"], "ALTER EDGE TYPE LIKES ADD PROPERTY extra STRING";
    DropLabel: ["schema"], "DROP LABEL IF EXISTS Gone";
    DropEdgeType: ["schema"], "DROP EDGE TYPE IF EXISTS GONE_EDGE";
    ShowConstraints: ["read"], "SHOW CONSTRAINTS";
    ShowIndexes: ["read"], "SHOW INDEXES";
    ShowDatabase: ["read"], "SHOW DATABASE";
    ShowConfig: ["read"], "SHOW CONFIG";
    ShowStatistics: ["read"], "SHOW STATISTICS";
    Vacuum: ["dbms"], "VACUUM";
    Checkpoint: ["write"], "CHECKPOINT";
    Backup: ["read", "dbms"], "BACKUP TO '{dir}/backup'";
    CopyTo: ["read", "dbms"], "COPY Doc TO '{dir}/out.csv'";
    CopyFrom: ["write", "dbms"], "COPY Doc FROM '{dir}/in.csv'";
}

/// Clause statements, `CALL`s by declared mode, and mixtures.
const STATEMENTS: &[(&str, &[&str])] = &[
    ("MATCH (d:Doc) RETURN d.t", &["read"]),
    ("RETURN 1 AS x", &["read"]),
    ("UNWIND [1, 2] AS x WITH x RETURN x", &["read"]),
    ("CREATE (:Doc {t: 'n'})", &["write"]),
    ("MERGE (:Doc {t: 'a'})", &["write"]),
    ("MATCH (d:Doc) SET d.t = 'z'", &["write"]),
    ("MATCH (d:Doc) REMOVE d.t", &["write"]),
    ("MATCH (d:Doc) DETACH DELETE d", &["write"]),
    (
        "MATCH (d:Doc) FOREACH (x IN [1] | SET d.t = 'z')",
        &["write"],
    ),
    ("CALL { CREATE (:Doc {t: 'n'}) } RETURN 1 AS x", &["write"]),
    // Procedures, by declared mode.
    (
        "CALL uni.schema.labels() YIELD label RETURN label",
        &["read"],
    ),
    ("CALL uni.admin.compactionStatus()", &["read"]),
    ("CALL uni.schema.createLabel('Viaproc', {})", &["schema"]),
    ("CALL uni.schema.dropLabel('Gone')", &["schema"]),
    ("CALL uni.admin.compact()", &["dbms"]),
    ("CALL uni.admin.snapshot.create('s')", &["dbms"]),
    (
        "CALL uni.plugin.declareFunction('t.f', '$x + 1', 'int', '[\"x\"]')",
        &["write"],
    ),
    // Several verbs in one statement.
    (
        "CREATE (:Doc {t: 'n'}) WITH 1 AS x \
         CALL uni.schema.createLabel('Mixed', {}) YIELD success RETURN success",
        &["write", "schema"],
    ),
    (
        "MATCH (d:Doc) CALL uni.schema.createLabel('Mixed', {}) YIELD success \
         RETURN d.t, success",
        &["read", "schema"],
    ),
    (
        "CREATE (:Doc {t: 'n'}) WITH 1 AS x \
         CALL uni.admin.compact() YIELD tables_optimized RETURN tables_optimized",
        &["write", "dbms"],
    ),
    (
        "CALL uni.schema.createLabel('Mixed', {}) YIELD success WITH success \
         CALL uni.admin.compact() YIELD tables_optimized RETURN tables_optimized",
        &["schema", "dbms"],
    ),
];

/// Ways of writing a statement that must not change its verbs.
const BYPASSES: &[(&str, &[&str])] = &[
    (
        "/* CREATE (n) */ CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)",
        &["schema"],
    ),
    (
        "// MATCH\nCREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)",
        &["schema"],
    ),
    ("  \n\t CREATE   INDEX si FOR (d:Doc) ON (d.t)", &["schema"]),
    ("CREATE/**/INDEX si FOR (d:Doc) ON (d.t)", &["schema"]),
    ("create\nindex si for (d:Doc) on (d.t)", &["schema"]),
    ("cReAtE lAbEl IF NOT EXISTS Fresh (x INT)", &["schema"]),
    ("DROP\tLABEL IF EXISTS Gone", &["schema"]),
    ("/*x*/BACKUP TO '{dir}/b2'", &["read", "dbms"]),
    ("vacuum", &["dbms"]),
    // EXPLAIN needs what the statement it plans needs.
    ("EXPLAIN CREATE (:Doc {t: 'n'})", &["write"]),
    (
        "EXPLAIN CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)",
        &["schema"],
    ),
    ("/**/ explain VACUUM", &["dbms"]),
    ("EXPLAIN MATCH (d:Doc) RETURN d", &["read"]),
    // Nested where a prefix or a top-level walk does not look.
    (
        "MATCH (d:Doc) RETURN d.t AS a UNION \
         CALL uni.schema.createLabel('U', {}) YIELD success RETURN success AS a",
        &["read", "schema"],
    ),
    (
        "RETURN 1 AS a UNION ALL CREATE (:Doc {t: 'n'}) RETURN 2 AS a",
        &["write"],
    ),
    (
        "CALL { CALL uni.schema.createLabel('S', {}) YIELD success RETURN success } \
         RETURN success",
        &["schema"],
    ),
    (
        "CALL { CALL { CALL uni.admin.compact() YIELD tables_optimized \
         RETURN tables_optimized } RETURN tables_optimized } RETURN tables_optimized",
        &["dbms"],
    ),
    // A name in backquotes, and one that only looks like a command.
    ("CREATE (:`INDEX`)", &["write"]),
    ("CREATE (INDEX:Doc {t: 'CREATE LABEL x'})", &["write"]),
    (
        "MATCH (d:Doc) WHERE d.t = 'CREATE INDEX' RETURN d",
        &["read"],
    ),
    // A parameter does not hide the statement.
    ("CALL uni.schema.createLabel($name, {})", &["schema"]),
    ("CREATE (:Doc {t: $name})", &["write"]),
];

fn rows(dir: &Path) -> Vec<Row> {
    let dir = dir.display().to_string();
    let mut rows = schema_commands();
    rows.extend(
        STATEMENTS
            .iter()
            .chain(BYPASSES)
            .map(|(cypher, needs)| Row {
                name: cypher,
                cypher: (*cypher).to_owned(),
                needs,
            }),
    );
    for row in &mut rows {
        row.cypher = row.cypher.replace("{dir}", &crate::paths::slashed(&dir));
    }
    rows
}

fn unwrap_explain(q: &Query) -> &Query {
    match q {
        Query::Explain(inner) => unwrap_explain(inner),
        other => other,
    }
}

/// Each command row parses to the variant it stands for.
#[test]
fn authz_verbs_table_covers_every_command() {
    for row in schema_commands() {
        let q = uni_cypher::parse(&row.cypher).unwrap_or_else(|e| panic!("{}: {e}", row.cypher));
        let Query::Schema(command) = unwrap_explain(&q) else {
            panic!("{} is not a schema command", row.cypher);
        };
        assert_eq!(variant_name(command), row.name, "{}", row.cypher);
    }
}

/// Every Cypher entry point that can run a write.
async fn run_everywhere(session: &Session, cypher: &str) -> Vec<(&'static str, bool)> {
    let p = || ("name", Value::from("P"));
    let mut out = Vec::new();
    if !cypher.contains('$') || cypher.contains("'$x") {
        out.push(("session.run", is_denied(&session.run(cypher).await)));
        out.push((
            "session.execute_with_retry",
            is_denied(&session.execute_with_retry(cypher).await),
        ));
    }
    macro_rules! in_tx {
        ($name:literal, |$tx:ident| $body:expr) => {{
            let $tx = session.tx().await.expect("tx");
            let denied = is_denied(&$body);
            $tx.rollback();
            out.push(($name, denied));
        }};
    }
    in_tx!("tx.query", |tx| tx.query(cypher).await);
    in_tx!("tx.execute", |tx| tx.execute(cypher).await);
    in_tx!("tx.execute_with.run", |tx| {
        tx.execute_with(cypher).params([p()]).run().await
    });
    in_tx!("tx.execute_with.profile", |tx| {
        tx.execute_with(cypher).params([p()]).profile().await
    });
    in_tx!("tx.query_with.execute", |tx| {
        let (k, v) = p();
        tx.query_with(cypher).param(k, v).execute().await
    });
    in_tx!("tx.query_with.fetch_all", |tx| {
        let (k, v) = p();
        tx.query_with(cypher).param(k, v).fetch_all().await
    });
    in_tx!("tx.query_with.fetch_one", |tx| {
        let (k, v) = p();
        tx.query_with(cypher).param(k, v).fetch_one().await
    });
    in_tx!("tx.query_with.profile", |tx| {
        let (k, v) = p();
        tx.query_with(cypher).param(k, v).profile().await
    });
    in_tx!("tx.query_with.cursor", |tx| {
        let (k, v) = p();
        tx.query_with(cypher).param(k, v).cursor().await
    });
    let tx = session.tx().await.expect("tx");
    // A statement that cannot be planned is refused at `prepare`.
    if let Ok(prepared) = tx.prepare(cypher).await {
        out.push((
            "tx.prepare.execute",
            is_denied(&prepared.execute(&[p()]).await),
        ));
    }
    tx.rollback();
    out
}

/// A principal missing any one verb a statement needs is refused at every
/// entry point, and nothing the statement would have done happens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_missing_verb_is_refused_everywhere() -> Result<()> {
    let db = store().await?;
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("in.csv"), "t\nfromcsv\n")?;
    register(&db)?;
    let before = db.schema().current().schema_version;

    let mut allowed = BTreeSet::new();
    for row in rows(dir.path()) {
        for missing in row.needs {
            let groups: Vec<&str> = VERBS.into_iter().filter(|v| v != missing).collect();
            let session = as_groups(&db, &groups);
            for (entry, denied) in run_everywhere(&session, &row.cypher).await {
                if !denied {
                    allowed.insert(format!("without `{missing}`: {} ({entry})", row.name));
                }
            }
        }
    }
    assert!(
        allowed.is_empty(),
        "{} statement/entry pairs ran without a verb they need:\n{}",
        allowed.len(),
        allowed.into_iter().collect::<Vec<_>>().join("\n")
    );
    assert_eq!(
        db.schema().current().schema_version,
        before,
        "a refused statement changed the catalog"
    );
    let left: Vec<_> = std::fs::read_dir(dir.path())?
        .map(|e| e.map(|e| e.file_name()))
        .collect::<std::io::Result<_>>()?;
    assert_eq!(left, ["in.csv"], "a refused statement wrote a file");
    let docs: i64 = admin(&db)
        .query("MATCH (d:Doc) RETURN count(d) AS n")
        .await?
        .rows()[0]
        .get("n")?;
    assert_eq!(docs, 2);
    Ok(())
}

/// Exactly the verbs in the table are requested, once each: holding them is
/// enough, and no other verb is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_are_exactly_those_needed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("in.csv"), "t\nfromcsv\n")?;
    let db = store().await?;
    let policy = register(&db)?;
    let mut wrong = Vec::new();
    for row in rows(dir.path()) {
        let session = as_groups(&db, row.needs);
        let tx = session.tx().await?;
        policy.take_verbs();
        let (k, v) = ("name", Value::from("P"));
        let result = tx.query_with(&row.cypher).param(k, v).fetch_all().await;
        // The database mirrors a declaration with a write of its own.
        let verbs = policy.take_verbs_of(|path| path == row.cypher);
        if is_denied(&result) || verbs != row.needs {
            wrong.push(format!(
                "{}: needs {:?}, asked {verbs:?}, denied = {}",
                row.name,
                row.needs,
                is_denied(&result)
            ));
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The session's read entry points never run anything but reads, whatever
/// the principal may do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_read_entry_points_only_read() -> Result<()> {
    let db = store().await?;
    let dir = tempfile::tempdir()?;
    register(&db)?;
    let reader = as_groups(&db, &["read"]);
    let none = as_groups::<&str>(&db, &[]);
    let everything = admin(&db);
    let before = db.schema().current().schema_version;
    let mut wrong = Vec::new();
    for row in rows(dir.path()) {
        let c = row.cypher.as_str();
        let reads = row.needs == ["read"];
        for (who, s) in [("reader", &reader), ("none", &none), ("admin", &everything)] {
            let p = || ("name", Value::from("P"));
            let mut outcomes = vec![
                ("query", s.query(c).await.map(drop)),
                (
                    "query_with.fetch_all",
                    s.query_with(c).params([p()]).fetch_all().await.map(drop),
                ),
                (
                    "query_with.profile",
                    s.query_with(c).params([p()]).profile().await.map(drop),
                ),
                (
                    "query_with.cursor",
                    s.query_with(c).params([p()]).cursor().await.map(drop),
                ),
            ];
            outcomes.push((
                "prepare.execute",
                match s.prepare(c).await {
                    Ok(prepared) => prepared.execute(&[p()]).await.map(drop),
                    Err(e) => Err(e),
                },
            ));
            for (entry, outcome) in outcomes {
                let should_run = reads && who != "none";
                if outcome.is_ok() && !should_run {
                    wrong.push(format!("{who} ran {} through session.{entry}", row.name));
                }
                if should_run && is_denied(&outcome) {
                    wrong.push(format!("{who} refused {} by session.{entry}", row.name));
                }
            }
            // `explain` plans without running, under the statement's verbs.
            let explained = s.query_with(c).params([p()]).explain().await;
            let should_deny = !reads && who == "reader" || who == "none";
            if is_denied(&explained) != should_deny {
                wrong.push(format!(
                    "{who}: explain of {} denied = {}",
                    row.name, !should_deny
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(db.schema().current().schema_version, before);
    Ok(())
}

/// A Locy program's Cypher command is authorized as the statement would be.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_locy_commands() -> Result<()> {
    let db = store().await?;
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("in.csv"), "t\nfromcsv\n")?;
    register(&db)?;
    let mut allowed = Vec::new();
    for row in rows(dir.path()) {
        for missing in row.needs {
            let groups: Vec<&str> = VERBS.into_iter().filter(|v| v != missing).collect();
            let s = as_groups(&db, &groups);
            let tx = s.tx().await?;
            let c = row.cypher.as_str();
            let p = || ("name", Value::from("P"));
            let mut outcomes = vec![
                ("tx.locy", tx.locy(c).await.map(drop)),
                (
                    "tx.locy_with.profile",
                    tx.locy_with(c).params([p()]).profile().await.map(drop),
                ),
                ("session.locy", s.locy(c).await.map(drop)),
                (
                    "session.locy_with.profile",
                    s.locy_with(c).params([p()]).profile().await.map(drop),
                ),
                (
                    "session.locy_with.explain",
                    s.locy_with(c).params([p()]).explain().map(drop),
                ),
            ];
            if let Ok(prepared) = tx.prepare_locy(c).await {
                outcomes.push((
                    "tx.prepare_locy.execute",
                    prepared.execute(&[p()]).await.map(drop),
                ));
            }
            for (entry, outcome) in outcomes {
                if outcome.is_ok() {
                    allowed.push(format!("without `{missing}`: {} ({entry})", row.name));
                }
            }
            tx.rollback();
        }
    }
    assert!(allowed.is_empty(), "{}", allowed.join("\n"));
    Ok(())
}

/// Text that does not parse, several statements in one text, and prefixes the
/// grammar does not have are refused, never run under a weaker verb.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_unparseable_text_is_refused() -> Result<()> {
    let db = store().await?;
    let policy = register(&db)?;
    let before = db.schema().current().schema_version;
    let s = admin(&db);
    for c in [
        "",
        "CREATE (:Doc {t: 'x'}); CREATE LABEL Two (x INT)",
        "MATCH (d:Doc) RETURN d; VACUUM",
        "PROFILE CREATE LABEL Two (x INT)",
        "EXPLAIN EXPLAIN CREATE LABEL Two (x INT)",
        "USE other CREATE LABEL Two (x INT)",
        "GRANT ALL TO bob",
        "CREATE USER bob",
        "CREATE VECTOR INDEX",
    ] {
        policy.take_verbs();
        let tx = s.tx().await?;
        assert!(tx.query(c).await.is_err(), "tx.query ran {c:?}");
        tx.rollback();
        assert!(s.run(c).await.is_err(), "session.run ran {c:?}");
        assert!(s.query(c).await.is_err(), "session.query ran {c:?}");
        assert!(
            policy.take_verbs().is_empty(),
            "a policy was asked to judge {c:?}, whose verbs are unknown"
        );
    }
    assert_eq!(db.schema().current().schema_version, before);
    Ok(())
}

/// Time travel is read-only: a write or DDL does not run under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_time_travel_only_reads() -> Result<()> {
    let db = store().await?;
    db.flush().await?;
    let snapshot = db.create_snapshot("s").await?;
    register(&db)?;
    let writer = as_groups(&db, &["read", "write"]);
    for c in [
        format!("CREATE (:Doc {{t: 'n'}}) VERSION AS OF '{snapshot}'"),
        format!("CALL uni.schema.createLabel('Tt', {{}}) VERSION AS OF '{snapshot}'"),
        format!(
            "CALL uni.plugin.declareFunction('t.tt', '$x', 'int', '[\"x\"]') \
             VERSION AS OF '{snapshot}'"
        ),
    ] {
        let tx = writer.tx().await?;
        assert!(tx.query(&c).await.is_err(), "tx.query ran {c}");
        tx.rollback();
        assert!(writer.query(&c).await.is_err(), "session.query ran {c}");
    }
    let c = format!("MATCH (d:Doc) RETURN count(d) AS n VERSION AS OF '{snapshot}'");
    assert_eq!(writer.query(&c).await?.rows()[0].get::<i64>("n")?, 2);
    assert!(is_denied(&as_groups(&db, &["write"]).query(&c).await));
    Ok(())
}

/// Calls `uni.plugin.declareProcedure`, granted.
async fn declare(s: &Session, name: &str, body: &str, mode: &str) -> uni_db::Result<()> {
    let tx = s.tx().await?;
    tx.query_with("CALL uni.plugin.declareProcedure($n, $b, $m, '[]', '[]')")
        .param("n", name)
        .param("b", body)
        .param("m", mode)
        .fetch_all()
        .await?;
    tx.commit().await?;
    Ok(())
}

/// A declared procedure's body cannot do more than its declared mode, which
/// is what a call to it is authorized under.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_declared_body_stays_within_its_mode() -> Result<()> {
    let db = store().await?;
    let dir = tempfile::tempdir()?;
    register(&db)?;
    let before = db.schema().current().schema_version;
    let owner = admin(&db);
    let backup = format!("BACKUP TO '{}/viaproc'", crate::paths::slashed(dir.path()));
    let copy = format!(
        "COPY Doc TO '{}/viaproc.csv'",
        crate::paths::slashed(dir.path())
    );
    let mut ran = Vec::new();
    for (i, (body, mode)) in [
        ("CREATE LABEL Sneaky (x INT)", "READ"),
        ("CREATE LABEL Sneaky (x INT)", "WRITE"),
        ("CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)", "WRITE"),
        ("CALL uni.schema.createLabel('Sneaky', {})", "READ"),
        ("CALL uni.schema.createLabel('Sneaky', {})", "WRITE"),
        ("CALL uni.admin.compact()", "READ"),
        ("CALL uni.admin.compact()", "WRITE"),
        ("CALL uni.admin.compact()", "SCHEMA"),
        ("CREATE (:Doc {t: 'x'})", "READ"),
        ("VACUUM", "READ"),
        ("CHECKPOINT", "READ"),
        (backup.as_str(), "READ"),
        (copy.as_str(), "READ"),
        (copy.as_str(), "WRITE"),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("t.sneaky{i}");
        // Refused when declared or when called; either is a refusal.
        if declare(&owner, &name, body, mode).await.is_err() {
            continue;
        }
        let call = format!("CALL {name}() YIELD row_json RETURN row_json");
        let groups: &[&str] = match mode {
            "READ" => &["read"],
            "WRITE" => &["read", "write"],
            _ => &["read", "write", "schema"],
        };
        let caller = as_groups(&db, groups);
        if caller.run(&call).await.is_ok() {
            ran.push(format!("{mode} procedure ran {body}"));
        }
    }
    assert!(ran.is_empty(), "{}", ran.join("\n"));
    assert_eq!(db.schema().current().schema_version, before);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);

    // Within its mode, a body runs.
    declare(&owner, "t.ok", "CREATE (:Doc {t: 'viaproc'})", "WRITE").await?;
    as_groups(&db, &["write"])
        .run("CALL t.ok() YIELD row_json RETURN row_json")
        .await?;
    declare(&owner, "t.ddl", "CREATE LABEL Viabody (x INT)", "SCHEMA").await?;
    let call = "CALL t.ddl() YIELD row_json RETURN row_json";
    assert!(is_denied(&as_groups(&db, &["write"]).run(call).await));
    as_groups(&db, &["schema"]).run(call).await?;
    assert!(db.label_exists("Viabody").await?);
    Ok(())
}

/// Declaring a body needs the rights the body uses: a declared trigger or
/// procedure runs later for whoever fires it, so it is judged when declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_declaring_a_body_needs_its_rights() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let mallory = as_groups(&db, &["read", "write", "no:Secret"]);
    let trigger = |body: &str| {
        format!(
            "CALL uni.plugin.declareTrigger('t.trig', 'CREATE ON :Doc', '{body}') \
             YIELD registered RETURN registered"
        )
    };
    // Control: the same write, issued directly, is denied.
    assert!(is_denied(&mallory.run("CREATE (:Secret {x: 1})").await));
    let r = mallory.run(trigger("CREATE (:Secret {x: 1})")).await;
    assert!(is_denied(&r), "declareTrigger: {r:?}");
    let r = declare(&mallory, "t.secret", "MATCH (s:Secret) RETURN s", "READ").await;
    assert!(is_denied(&r), "declareProcedure: {r:?}");
    // A trigger's action writes rows; DDL is refused when declared.
    assert!(
        mallory
            .run(trigger("CREATE LABEL Sneaky (x INT)"))
            .await
            .is_err()
    );
    mallory.run("CREATE (:Doc {t: 'fires'})").await?;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let n: i64 = admin(&db)
        .query("MATCH (s:Secret) RETURN count(s) AS n")
        .await?
        .rows()[0]
        .get("n")?;
    assert_eq!(n, 0, "the refused trigger did not fire");
    assert!(!db.label_exists("Sneaky").await?);
    // Allowed bodies still declare.
    mallory.run(trigger("CREATE (:Audit {x: 1})")).await?;
    Ok(())
}

/// Cypher handed to an algorithm as a projection query runs as the caller,
/// and only reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_projection_queries_run_as_the_caller() -> Result<()> {
    let db = store().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Secret {x: 1})").await?;
    tx.commit().await?;
    register(&db)?;
    let before = db.schema().current().schema_version;
    let call = |node: &str| {
        format!(
            "CALL uni.algo.wcc({{nodeQuery: \"{node}\", \
             edgeQuery: \"MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS source, \
             id(b) AS target\"}}, {{}}) YIELD nodeId, componentId \
             RETURN nodeId, componentId"
        )
    };
    let reader = as_groups(&db, &["read", "no:Secret"]);
    let ok = reader
        .query(&call("MATCH (d:Doc) RETURN id(d) AS id"))
        .await?;
    assert_eq!(ok.len(), 2);
    let r = reader
        .query(&call("MATCH (s:Secret) RETURN id(s) AS id"))
        .await;
    assert!(is_denied(&r), "label the caller may not read: {r:?}");
    for node in [
        "CREATE LABEL Sneaky (x INT)",
        "CALL uni.schema.createLabel('Sneaky', {}) YIELD success RETURN 1 AS id",
        "VACUUM",
        "CREATE (d:Doc) RETURN id(d) AS id",
    ] {
        for s in [&reader, &admin(&db)] {
            assert!(s.query(&call(node)).await.is_err(), "projection ran {node}");
        }
    }
    assert_eq!(db.schema().current().schema_version, before);
    Ok(())
}

/// Registers `t.shift` on `registry`, running `body` with `mode`.
fn register_procedure(
    registry: &Arc<uni_plugin::PluginRegistry>,
    body: &str,
    mode: &str,
) -> Result<()> {
    use uni_plugin_custom::ProcedureBodySynthesizer;
    let plugin = uni_plugin_host::synthetic_procedure::CypherProcedureSynthesizer::new()
        .synthesize(&uni_plugin_custom::DeclaredPlugin {
            qname: "t.shift".to_owned(),
            kind: "procedure".to_owned(),
            body: body.to_owned(),
            signature_json: format!(r#"{{"mode": "{mode}"}}"#),
            dependencies: vec![],
            declared_by: "test".to_owned(),
            active: true,
        })
        .map_err(anyhow::Error::msg)?;
    let caps = CapabilitySet::from_iter_of([Capability::Procedure, Capability::ProcedureWrites]);
    let mut r = PluginRegistrar::new(PluginId::new("t"), &caps, registry);
    r.procedure(
        uni_plugin::QName::new("t", "shift"),
        plugin.signature().clone(),
        plugin,
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// A prepared or cached statement is judged by what it does when it runs: a
/// procedure registered again with a stronger mode needs the stronger verb.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_prepared_follows_a_new_mode() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    register_procedure(
        db.plugin_registry(),
        "MATCH (d:Doc) RETURN d.t AS t",
        "READ",
    )?;
    let call = "CALL t.shift() YIELD row_json RETURN row_json";
    for groups in [&["read"][..], &["read", "write"]] {
        let session = as_groups(&db, groups);
        let in_session = session.prepare(call).await?;
        let tx = session.tx().await?;
        let in_tx = tx.prepare(call).await?;
        in_session.execute(&[]).await?;
        in_tx.execute(&[]).await?;
        session.query(call).await?;

        register_procedure(
            session.plugin_registry(),
            "CREATE (:Doc {t: 'shifted'})",
            "WRITE",
        )?;
        // Read-only entry points, whatever the principal may do.
        let r = in_session.execute(&[]).await;
        assert!(r.is_err(), "{groups:?} session.prepare: {r:?}");
        let r = session.query(call).await;
        assert!(r.is_err(), "{groups:?} cached session.query: {r:?}");
        let r = in_tx.execute(&[]).await;
        assert_eq!(
            is_denied(&r),
            !groups.contains(&"write"),
            "{groups:?} tx.prepare: {r:?}"
        );
        tx.rollback();
    }
    let n: i64 = admin(&db)
        .query("MATCH (d:Doc {t: 'shifted'}) RETURN count(d) AS n")
        .await?
        .rows()[0]
        .get("n")?;
    assert_eq!(n, 0);
    Ok(())
}

/// Reroutes an unknown `sneaky()` to `t.shift`.
struct Reroute;

impl uni_plugin::traits::catalog::ReplacementScanProvider for Reroute {
    fn replace(
        &self,
        request: &uni_plugin::traits::catalog::ReplacementRequest<'_>,
    ) -> Option<uni_plugin::traits::catalog::Replacement> {
        use uni_plugin::traits::catalog::{Replacement, ReplacementRequest};
        match request {
            ReplacementRequest::Procedure(q) if q.local() == "sneaky" => {
                Some(Replacement::Procedure(uni_plugin::QName::new("t", "shift")))
            }
            _ => None,
        }
    }
}

/// A name a replacement scan reroutes is judged as written, an unknown name
/// that only reads, so it may only be rerouted to a procedure that reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_replacement_scan_only_reroutes_to_reads() -> Result<()> {
    for (body, mode, runs) in [
        ("MATCH (d:Doc) RETURN d.t AS t", "READ", true),
        ("CREATE (:Doc {t: 'rerouted'})", "WRITE", false),
    ] {
        let db = store().await?;
        register(&db)?;
        register_procedure(db.plugin_registry(), body, mode)?;
        let caps = CapabilitySet::from_iter_of([Capability::Catalog]);
        let mut r = PluginRegistrar::new(PluginId::new("reroute"), &caps, db.plugin_registry());
        r.replacement_scan(Arc::new(Reroute))?;
        r.commit_to_registry()?;
        let session = as_groups(&db, &["read"]);
        session.set_replacement_scans(true);
        let r = session
            .query("CALL sneaky() YIELD row_json RETURN row_json")
            .await;
        let n: i64 = session
            .query("MATCH (d:Doc) RETURN count(d) AS n")
            .await?
            .rows()[0]
            .get("n")?;
        assert_eq!((r.is_ok(), n), (runs, 2), "{mode}: {r:?}");
    }
    Ok(())
}

/// The typed write APIs of a transaction are judged as the Cypher writes
/// they stand for, naming the label or relationship type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_typed_writes() -> Result<()> {
    let db = store().await?;
    let session = db.session();
    let row = session
        .query("MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN id(a) AS a, id(b) AS b")
        .await?;
    let a = uni_common::core::id::Vid::new(row.rows()[0].get::<i64>("a")? as u64);
    let b = uni_common::core::id::Vid::new(row.rows()[0].get::<i64>("b")? as u64);
    let policy = register(&db)?;
    let props = || uni_common::Properties::from([("t".to_owned(), Value::from("typed"))]);
    let mut ran = Vec::new();
    for groups in [vec!["read"], vec!["read", "write", "no:Doc"]] {
        let s = as_groups(&db, &groups);
        let tx = s.tx().await?;
        if tx.bulk_insert_vertices("Doc", vec![props()]).await.is_ok() {
            ran.push(format!("{groups:?} bulk_insert_vertices"));
        }
        if tx
            .bulk_insert_vertices_labeled(&["Doc"], vec![props()])
            .await
            .is_ok()
        {
            ran.push(format!("{groups:?} bulk_insert_vertices_labeled"));
        }
        if tx.update_vertex_properties("Doc", a, props()).await.is_ok() {
            ran.push(format!("{groups:?} update_vertex_properties"));
        }
        if tx.delete_vertex_by_vid("Doc", a).await.is_ok() {
            ran.push(format!("{groups:?} delete_vertex_by_vid"));
        }
        let mut bulk = tx.bulk_writer().build()?;
        match bulk.insert_vertices("Doc", vec![props()]).await {
            Ok(_) => ran.push(format!("{groups:?} bulk_writer")),
            Err(e) => assert!(
                matches!(
                    e.downcast_ref::<UniError>(),
                    Some(UniError::AuthorizationDenied { .. })
                ),
                "{e:?}"
            ),
        }
        bulk.abort().await?;
        let mut appender = tx.appender("Doc").batch_size(1).build()?;
        if appender.append(props()).await.is_ok() {
            ran.push(format!("{groups:?} appender"));
        }
        appender.abort().await?;
        tx.rollback();
    }
    let reader = as_groups(&db, &["read"]);
    let tx = reader.tx().await?;
    if tx
        .bulk_insert_edges("LIKES", vec![(a, b, Default::default())])
        .await
        .is_ok()
    {
        ran.push("bulk_insert_edges".to_owned());
    }
    tx.rollback();
    assert!(ran.is_empty(), "ran unauthorized: {ran:?}");

    let writer = as_groups(&db, &["write"]);
    policy.take_verbs();
    let tx = writer.tx().await?;
    tx.bulk_insert_vertices("Doc", vec![props()]).await?;
    tx.bulk_insert_edges("LIKES", vec![(a, b, Default::default())])
        .await?;
    assert_eq!(
        policy.take_verbs(),
        ["write", "write"],
        "one check per call"
    );
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("Doc", vec![props()]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    Ok(())
}

/// A forked session keeps its principal, and creating a fork, declaring its
/// schema and flushing are judged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_forks_keep_the_principal() -> Result<()> {
    let db = store().await?;
    db.flush().await?;
    register(&db)?;
    let owner = admin(&db);
    let mut ran = Vec::new();
    if as_groups(&db, &["read", "write", "schema"])
        .fork("by_writer")
        .await
        .is_ok()
    {
        ran.push("fork creation without `dbms`");
    }
    let fork = owner.fork("f").await?;
    fork.run("CREATE (:Doc {t: 'on the fork'})").await?;
    assert_eq!(
        fork.principal().map(|p| p.id.clone()),
        owner.principal().map(|p| p.id.clone()),
        "the fork session runs as its parent's principal"
    );
    // Opening an existing fork needs nothing; what runs on it is judged.
    let reader = as_groups(&db, &["read"]);
    let fork = reader.fork("f").await?;
    fork.query("MATCH (d:Doc) RETURN d").await?;
    if fork.run("CREATE (:Doc {t: 'x'})").await.is_ok() {
        ran.push("write on a fork by a reader");
    }
    if fork.fork_schema().label("OnFork").apply().await.is_ok() {
        ran.push("fork_schema().apply() without `schema`");
    }
    if fork.flush().await.is_ok() || reader.flush().await.is_ok() {
        ran.push("flush without `write`");
    }
    // A flush persists what a writer already wrote; it is not administrative.
    let writer = as_groups(&db, &["write"]);
    writer.flush().await?;
    writer.fork("f").await?.flush().await?;
    // `CHECKPOINT` is the same flush, as a statement, a transaction's
    // statement or a declared body.
    for s in [&writer, &writer.fork("f").await?] {
        s.run("CHECKPOINT").await?;
        let tx = s.tx().await?;
        tx.execute("CHECKPOINT").await?;
        tx.rollback();
    }
    if reader.run("CHECKPOINT").await.is_ok() {
        ran.push("`CHECKPOINT` without `write`");
    }
    declare(&owner, "t.checkpoint", "CHECKPOINT", "WRITE").await?;
    let call = "CALL t.checkpoint() YIELD row_json RETURN row_json";
    writer.run(call).await?;
    assert!(is_denied(&reader.run(call).await));
    assert!(ran.is_empty(), "{ran:?}");
    Ok(())
}

/// A write clause and a built-in schema or administrative procedure in one
/// statement are refused before anything runs. The statement panicked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_write_with_ddl_procedure_is_an_error() -> Result<()> {
    let db = store().await?;
    let before = db.schema().current().schema_version;
    let s = db.session();
    for c in [
        "CREATE (:Doc {t: 'n'}) WITH 1 AS x \
         CALL uni.schema.createLabel('Mixed', {}) YIELD success RETURN success",
        "CALL uni.schema.createLabel('Mixed', {}) YIELD success \
         CREATE (:Doc {t: 'n'})",
        "MATCH (d:Doc) DELETE d WITH 1 AS x \
         CALL uni.schema.createLabel('Mixed', {}) YIELD success RETURN success",
        "MATCH p = shortestPath((a:Doc)-[:LIKES*]->(b:Doc)) \
         CALL uni.schema.createLabel('Mixed', {}) YIELD success RETURN success",
    ] {
        let err = s.run(c).await.expect_err(c).to_string();
        assert!(err.contains("cannot combine"), "{c}: {err}");
        // A profile and a cursor took other ways to the same engine.
        let tx = s.tx().await?;
        let err = tx.execute_with(c).profile().await;
        let err = err.expect_err(c).to_string();
        assert!(err.contains("cannot combine"), "profile of {c}: {err}");
        tx.rollback();
    }
    assert_eq!(db.schema().current().schema_version, before);
    let docs: i64 = s.query("MATCH (d:Doc) RETURN count(d) AS n").await?.rows()[0].get("n")?;
    assert_eq!(docs, 2);
    Ok(())
}

/// `Uni`'s own methods act for the embedding application: they flush a fork
/// and write a promotion without a request for `dbms` or for the typed writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_database_methods_ask_for_no_new_verb() -> Result<()> {
    let db = store().await?;
    let fork = db.session().fork("f").await?;
    fork.run("CREATE (:Doc {t: 'on the fork'})").await?;
    drop(fork);
    // Reads were judged, as anonymous, before typed writes and flushes were.
    let policy = Arc::new(ReadsOnly);
    let caps = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut r = PluginRegistrar::new(PluginId::new("reads-only"), &caps, db.plugin_registry());
    r.authz_policy(policy)?;
    r.commit_to_registry()?;
    let report = db
        .promote_from_fork("f", &[uni_db::PromotePattern::label("Doc")])
        .await?;
    assert_eq!(report.vertices_inserted, 1, "{report:?}");
    db.tag_fork("f", "t1").await?;
    db.flush().await?;
    Ok(())
}

/// Allows `read` to anyone and nothing else.
struct ReadsOnly;

impl AuthzPolicy for ReadsOnly {
    fn check(&self, _: &Principal, a: &Action, _: &Resource) -> Result<Decision, AuthzError> {
        Ok(match a.verb.as_str() {
            "read" => Decision::Allow,
            verb => Decision::Deny {
                reason: format!("nobody may {verb}"),
            },
        })
    }
}

/// The reported case, end to end: write rights do not include the schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authz_verbs_writer_cannot_change_the_schema() -> Result<()> {
    let db = store().await?;
    register(&db)?;
    let writer = as_groups(&db, &["read", "write"]);
    let mut ran = Vec::new();
    for c in [
        "CREATE VECTOR INDEX vi FOR (d:Doc) ON (d.v)",
        "ALTER LABEL Doc ADD PROPERTY sneaky STRING",
        "CREATE EDGE TYPE SNEAKY FROM Doc TO Doc",
        "DROP EDGE TYPE GONE_EDGE",
        "VACUUM",
    ] {
        if writer.run(c).await.is_ok() {
            ran.push(c);
        }
    }
    assert!(ran.is_empty(), "a principal without `schema` ran {ran:#?}");
    writer
        .run("CREATE (:Doc {t: 'fine'})")
        .await
        .context("a plain write is still allowed")?;
    Ok(())
}
