// Rust guideline compliant
//! Two names never stand for one thing.
//!
//! Names travel through the engine as parts of longer texts: a table, an
//! index, a column, a location, a key. A name that holds what separates the
//! parts must not be taken for another, or for two.

use uni_db::api::schema::{IndexType, ScalarType};
use uni_db::{DataType, Uni};

/// The rows of `statement`, each as text, sorted.
async fn rows(session: &uni_db::Session, statement: &str) -> anyhow::Result<Vec<String>> {
    let result = session.query(statement).await?;
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect();
    rows.sort();
    Ok(rows)
}

async fn count(session: &uni_db::Session, statement: &str) -> anyhow::Result<i64> {
    let result = session.query(statement).await?;
    Ok(result.rows()[0].get::<i64>("c")?)
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// A table was looked for under the percent-encoded name and stored under the
/// name as given: after a reopen the label read as empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_label_reads_the_same_after_a_reopen() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for url in [false, true] {
        for name in [
            "Caf\u{e9}",
            "a|b",
            "a:b",
            "a`b",
            "a%2Fb",
            "a%b",
            "a#b",
            "a?b",
            "A.B",
            "a*b",
            "a~b",
            "a..b",
            "a,b",
            "a b",
            " ",
            "a/b",
            "/",
            "a\\b",
            "a\tb\n",
            "a\u{1}b",
            "x-a-20-b",
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("db");
            let uri = if url {
                format!("file://{}", path.display())
            } else {
                path.display().to_string()
            };
            let label = quoted(name);
            let edge = quoted(&format!("{name}T"));
            let nodes = format!("MATCH (n:{label}) RETURN count(n) AS c");
            let steps = format!("MATCH (:{label})-[r:{edge}]->(:{label}) RETURN count(r) AS c");

            let db = Uni::open(&uri).build().await?;
            db.schema()
                .label(name)
                .property_nullable("id", DataType::Int64)
                .apply()
                .await?;
            db.session()
                .run(&format!(
                    "CREATE (:{label} {{id: 1}})-[:{edge}]->(:{label} {{id: 2}})"
                ))
                .await?;
            db.flush().await?;
            db.shutdown().await?;

            let db = Uni::open(&uri).build().await?;
            let session = db.session();
            for (statement, expected) in [(&nodes, 2), (&steps, 1)] {
                let got = count(&session, statement).await;
                if !matches!(got, Ok(n) if n == expected) {
                    wrong.push(format!("url={url} {statement}: {got:?}"));
                }
            }
            let written: anyhow::Result<i64> = async {
                let fork = session.fork("f").await?;
                db.tag_fork("f", "t").await?;
                assert_eq!(db.list_fork_tags("f").await?, ["t"]);
                db.untag_fork("f", "t").await?;
                fork.run(&format!("CREATE (:{label} {{id: 3}})")).await?;
                fork.flush().await?;
                count(&fork, &nodes).await
            }
            .await;
            if !matches!(written, Ok(3)) {
                wrong.push(format!("url={url} {name} in a fork: {written:?}"));
            }
            let got = count(&session, &nodes).await;
            if !matches!(got, Ok(2)) {
                wrong.push(format!("url={url} {name} beside the fork: {got:?}"));
            }
            if let Err(error) = db.drop_fork("f").await {
                wrong.push(format!("url={url} {name}: {error}"));
            }
            db.shutdown().await?;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// In a URL, `#` and `?` end the path, so both labels were stored in one table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn labels_at_a_url_have_tables_of_their_own() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = format!("file://{}", dir.path().join("db").display());
    let names = ["a#b", "a#c", "a?b", "a?c", "a", "a%23b"];
    let db = Uni::open(&uri).build().await?;
    let mut schema = db.schema();
    for name in names {
        schema = schema
            .label(name)
            .property_nullable("name", DataType::String)
            .index("name", IndexType::Scalar(ScalarType::BTree))
            .done();
    }
    schema.apply().await?;
    for name in names {
        db.session()
            .run(&format!("CREATE (:{} {{name: '{name}'}})", quoted(name)))
            .await?;
    }
    db.flush().await?;
    db.shutdown().await?;
    let db = Uni::open(&uri).build().await?;
    let mut wrong = Vec::new();
    for name in names {
        let statement = format!("MATCH (n:{}) RETURN n.name", quoted(name));
        let got = rows(&db.session(), &statement).await?;
        if got != [format!("[String({name:?})]")] {
            wrong.push(format!("{name}: {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An administrative call has the statement run row by row, where rows are
/// compared by a key made of their values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_values_have_different_row_keys() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session.run("CREATE (:P {id: 1})").await?;
    let call = "CALL uni.admin.compactionStatus() YIELD l1_runs";
    let mut wrong = Vec::new();
    for (pair, distinct) in [
        ("['a,s:b'], ['a', 'b']", 2),
        ("['a,s:1:b'], ['a', 'b']", 2),
        ("['x'], ['x']", 1),
        ("{a: '1,b:s:2'}, {a: '1', b: '2'}", 2),
        ("{`a:s:1,b`: '2'}, {a: '1', b: '2'}", 2),
        ("{a: 1, b: 2}, {b: 2, a: 1}", 1),
    ] {
        let unwind = format!("UNWIND [{pair}] AS v MATCH (p:P) {call}");
        for statement in [
            format!("{unwind} RETURN DISTINCT v"),
            format!("{unwind} RETURN v, count(*) AS c"),
        ] {
            let got = rows(&session, &statement).await?;
            if got.len() != distinct {
                wrong.push(format!("{statement}: {got:?}"));
            }
        }
        let statement = format!("{unwind} RETURN count(DISTINCT v) AS c");
        let got = count(&session, &statement).await?;
        if got != distinct as i64 {
            wrong.push(format!("{statement}: {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `idx_A_B_c_..` is the name made up for the index on `A(B_c)` and on
/// `A_B(c)`; the second replaced the first in the catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_does_not_replace_another_of_its_name() -> anyhow::Result<()> {
    let inverted = |label: &str, property: &str| {
        IndexType::Inverted(uni_common::core::schema::InvertedIndexConfig {
            name: String::new(),
            label: label.to_owned(),
            property: property.to_owned(),
            normalize: true,
            max_terms_per_doc: 100,
            metadata: Default::default(),
        })
    };
    let kinds: [(&str, Box<dyn Fn(&str, &str) -> IndexType>); 3] = [
        ("full-text", Box::new(|_, _| IndexType::FullText)),
        ("inverted", Box::new(inverted)),
        (
            "scalar",
            Box::new(|_, _| IndexType::Scalar(ScalarType::BTree)),
        ),
    ];
    let mut wrong = Vec::new();
    for (kind, index) in kinds {
        let column = if kind == "inverted" {
            DataType::List(Box::new(DataType::String))
        } else {
            DataType::String
        };
        let db = Uni::temporary().build().await?;
        for (label, property) in [("A", "B_c"), ("A_B", "c")] {
            db.schema()
                .label(label)
                .property_nullable(property, column.clone())
                .apply()
                .await?;
        }
        let declare = |label: &'static str, property: &'static str| {
            let index = index(label, property);
            let schema = db.schema();
            async move { schema.label(label).index(property, index).apply().await }
        };
        declare("A", "B_c").await?;
        if let Err(error) = declare("A", "B_c").await {
            wrong.push(format!("{kind}: declared again: {error}"));
        }
        match declare("A_B", "c").await {
            Ok(()) => wrong.push(format!("{kind}: the second index was accepted")),
            Err(error) if error.to_string().contains("already exists") => {}
            Err(error) => wrong.push(format!("{kind}: {error}")),
        }
        let held: Vec<String> = db
            .schema()
            .current()
            .indexes
            .iter()
            .map(|index| index.label().to_owned())
            .collect();
        if held != ["A"] {
            wrong.push(format!("{kind}: the catalog holds indexes on {held:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The edge was committed and every flush after it failed; later, a type of
/// such a name was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_edge_type_may_have_any_name() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for name in ["a b", "a/b", "a\\b", " ", "a\tb", "a?b"] {
        let dir = tempfile::tempdir()?;
        let db = Uni::open(dir.path().display().to_string()).build().await?;
        let session = db.session();
        session.run("CREATE (:P {id: 1}), (:P {id: 2})").await?;
        for statement in [
            format!("CREATE (:P)-[:`{name}`]->(:P)"),
            format!("MATCH (a:P {{id: 1}}), (b:P {{id: 2}}) CREATE (a)-[:`{name}`]->(b)"),
            format!("MATCH (a:P {{id: 2}}), (b:P {{id: 1}}) MERGE (a)-[:`{name}`]->(b)"),
            format!("MERGE (:P {{id: 3}})-[:`{name}`]->(:P {{id: 4}})"),
        ] {
            if let Err(error) = session.run(&statement).await {
                wrong.push(format!("{statement}: {error}"));
            }
        }
        db.flush().await?;
        session
            .run(&format!(
                "MATCH (:P {{id: 1}})-[r:`{name}`]->(:P {{id: 2}}) DELETE r"
            ))
            .await?;
        db.flush().await?;
        db.shutdown().await?;
        let db = Uni::open(dir.path().display().to_string()).build().await?;
        let session = db.session();
        let types = format!("MATCH ()-[r:`{name}`]->() RETURN type(r) AS t, count(r) AS c");
        let got = rows(&session, &types).await?;
        if got != [format!("[String({name:?}), Int(3)]")] {
            wrong.push(format!("{name:?}: {got:?}"));
        }
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Everything that is stored by the name of a label keeps labels apart whose
/// files could be confused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn indexes_of_a_label_of_any_name_are_its_own() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().display().to_string();
    let names = ["a b", "x-a-20-b", "a/b", "a", "a?b", "a\\b"];
    let inverted = |label: &str| {
        IndexType::Inverted(uni_common::core::schema::InvertedIndexConfig {
            name: format!("inv {label}"),
            label: label.to_owned(),
            property: "tags".to_owned(),
            normalize: true,
            max_terms_per_doc: 100,
            metadata: Default::default(),
        })
    };
    let mut db = Uni::open(&uri).build().await?;
    let mut schema = db.schema();
    for name in names {
        schema = schema
            .label(name)
            .property_nullable("name", DataType::String)
            .property_nullable("tags", DataType::List(Box::new(DataType::String)))
            .index("name", IndexType::Scalar(ScalarType::BTree))
            .index("tags", inverted(name))
            .done();
    }
    schema.apply().await?;
    for (i, name) in names.iter().enumerate() {
        db.session()
            .run(&format!(
                "CREATE CONSTRAINT `one {i}` ON (n:{}) ASSERT n.name IS UNIQUE",
                quoted(name)
            ))
            .await?;
    }
    for reopened in [false, true] {
        if reopened {
            db.shutdown().await?;
            db = Uni::open(&uri).build().await?;
        }
        for name in names {
            let label = quoted(name);
            let key = name.replace('\\', "\\\\");
            db.session()
                .run(&format!(
                    "CREATE (:{label} {{name: '{key} {reopened}', tags: ['{key}', 'all']}})"
                ))
                .await?;
        }
        db.flush().await?;
        for name in names {
            db.compaction().compact(name).await?;
        }
        let mut wrong = Vec::new();
        for name in names {
            let label = quoted(name);
            let key = name.replace('\\', "\\\\");
            let n = 1 + i64::from(reopened);
            for (statement, expected) in [
                (format!("MATCH (n:{label}) RETURN count(n) AS c"), n),
                (
                    format!("MATCH (n:{label}) WHERE n.name = '{key} false' RETURN count(n) AS c"),
                    1,
                ),
                (
                    format!(
                        "MATCH (n:{label}) WHERE ANY(t IN n.tags WHERE t IN ['all']) \
                         RETURN count(n) AS c"
                    ),
                    n,
                ),
            ] {
                let got = count(&db.session(), &statement).await;
                if !matches!(got, Ok(c) if c == expected) {
                    wrong.push(format!("{statement}: {got:?}, expected {expected}"));
                }
            }
            let again = format!("CREATE (:{label} {{name: '{key} false'}})");
            if db.session().run(&again).await.is_ok() {
                wrong.push(format!("accepted: {again}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "reopened={reopened}\n{}",
            wrong.join("\n")
        );
    }
    Ok(())
}

/// Until the file of a table with a `?` was escaped it had the table's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_called_by_its_plain_name_is_still_read() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().display().to_string();
    let nodes = "MATCH (n:`a?b`) RETURN count(n) AS c";
    let edges = "MATCH ()-[r:`a?b`]->() RETURN count(r) AS c";
    let db = Uni::open(&uri).build().await?;
    db.schema().label("a?b").apply().await?;
    db.session()
        .run("CREATE (:`a?b`)-[:`a?b`]->(:`a?b`)")
        .await?;
    db.flush().await?;
    db.shutdown().await?;
    let mut renamed = 0;
    for entry in std::fs::read_dir(dir.path().join("storage"))? {
        let path = entry?.path();
        let file = path.file_name().unwrap().to_string_lossy().into_owned();
        if let Some(rest) = file.strip_prefix("x-") {
            std::fs::rename(&path, path.with_file_name(rest.replace("-3f-", "?")))?;
            renamed += 1;
        }
    }
    assert!(renamed >= 3, "{renamed} tables");
    for n in 1..=2 {
        let db = Uni::open(&uri).build().await?;
        let session = db.session();
        assert_eq!(count(&session, nodes).await?, 2 * n);
        assert_eq!(count(&session, edges).await?, n);
        session.run("CREATE (:`a?b`)-[:`a?b`]->(:`a?b`)").await?;
        db.flush().await?;
        assert_eq!(count(&session, nodes).await?, 2 * n + 2);
        db.shutdown().await?;
    }
    Ok(())
}

/// Refused when it is declared or written, not at the flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_too_long_for_a_file_is_refused() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let long = " ".repeat(100);
    assert!(db.schema().label(&long).apply().await.is_err());
    let create = format!("CREATE (:P)-[:`{long}`]->(:P)");
    let error = db.session().run(&create).await.unwrap_err();
    assert!(error.to_string().contains("too long"), "{error}");
    db.flush().await?;
    Ok(())
}

/// The property `b.c` of `a` and the property `c` of `` `a.b` `` are both the
/// column `a.b.c`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_reads_as_a_property_is_refused() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session
        .run("CREATE (:P {id: 1, `b.c`: 'p'})-[:T {id: 7}]->(:Q {id: 2, c: 'q'})")
        .await?;
    let mut wrong = Vec::new();
    for statement in [
        "MATCH (a:P), (`a.b`:Q) RETURN a.`b.c` AS x, `a.b`.c AS y",
        "MATCH (`a.b`:Q), (a:P) RETURN a.`b.c` AS x, `a.b`.c AS y",
        "MATCH (a:P) WITH a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P) WITH a, 5 AS `a.id` WHERE `a.id` = 5 RETURN a.id AS x",
        "MATCH (a:P) UNWIND [5] AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH ()-[r:T]->() WITH r, 5 AS `r.id` RETURN r.id AS x, `r.id` AS y",
        "MATCH (a:P) WITH a CALL { RETURN 5 AS `a.id` } RETURN a.id AS x, `a.id` AS y",
        "WITH {id: 1} AS a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "UNWIND [{id: 1}] AS a WITH a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P), (b:Q) WITH a, b.id AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P), (b:Q) WITH b AS a, a.id AS `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P), (b:Q) WITH a, b, a.id AS `a.id` WITH b AS a, `a.id` RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P) CALL { WITH a RETURN 5 AS `a.id` } RETURN a.id AS x, `a.id` AS y",
        "MATCH (a:P) CALL { WITH a MATCH (b:Q) WITH b AS a RETURN a.id } RETURN a.id AS x",
    ] {
        match rows(&session, statement).await {
            Ok(got) => wrong.push(format!("{statement}: {got:?}")),
            Err(error) if error.to_string().contains("property of `") => {}
            Err(error) => wrong.push(format!("{statement}: {error}")),
        }
    }
    // Where only one of the two is bound, or the names merely look alike.
    for (statement, expected) in [
        ("MATCH (a:P) RETURN a.id AS `a.id`", "[Int(1)]"),
        ("MATCH (a:P) WITH a.id AS `a.id` RETURN `a.id`", "[Int(1)]"),
        (
            "MATCH (a:P) WITH a.id AS `a.id`, 3 AS b RETURN `a.id` + b",
            "[Int(4)]",
        ),
        (
            "MATCH (a:P), (`ab.c`:Q) RETURN a.id, `ab.c`.id",
            "[Int(1), Int(2)]",
        ),
        (
            "MATCH (a:P) CALL { WITH a MATCH (a)-->(b) RETURN a.id, b.id AS c } RETURN a.id, c",
            "[Int(1), Int(2)]",
        ),
        (
            "MATCH (`a.b`:P) RETURN `a.b`.id, `a.b`.`b.c`",
            "[Int(1), String(\"p\")]",
        ),
    ] {
        match rows(&session, statement).await {
            Ok(got) if got == [expected] => {}
            got => wrong.push(format!("{statement}: {got:?}, expected {expected}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `` a.id AS `a.id` `` beside `a` holds what the property does, so it is let
/// in, and stays what it was: every statement answers as with the alias `k`,
/// or is refused because it writes the property.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_property_may_be_carried_under_its_own_name() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    let with = "MATCH (a:P)-[r:T]->(b:Q) WITH a, b, r, a.id AS KEY, r.id AS EDGE";
    for rest in [
        "RETURN KEY, EDGE",
        "RETURN a.id AS x, KEY, r.id AS y, EDGE",
        "WHERE KEY = 1 RETURN KEY",
        "ORDER BY KEY RETURN a, KEY",
        "WITH a, KEY RETURN a.id AS x, KEY",
        "WITH KEY RETURN KEY",
        "WITH * RETURN a.id AS x, KEY",
        "WITH a, KEY, count(b) AS n RETURN a.id AS x, KEY, n",
        "WITH DISTINCT a, KEY RETURN a.id AS x, KEY",
        "MATCH (a)-->(c) RETURN c.id AS x, KEY",
        "OPTIONAL MATCH (a)<--(c) RETURN c, a.id AS x, KEY",
        "CALL { WITH a RETURN a.id AS n } RETURN n, KEY",
        "UNWIND [1, 2] AS n RETURN n + KEY AS s",
        "RETURN [x IN [1] | x + KEY] AS l, EXISTS { MATCH (a) WHERE a.id = KEY } AS e",
        "RETURN collect(KEY) AS l, sum(KEY) AS s",
        "SET b.id = 8 RETURN a.id AS x, KEY, b.id AS y",
        "SET a.other = 8 RETURN a.id AS x, KEY",
        "SET a.id = 9 RETURN a.id AS x, KEY",
        "SET a.id = 9 WITH a, KEY RETURN a.id AS x, KEY",
        "SET a.id = 9 WITH KEY RETURN KEY",
        "SET a += {id: 9} RETURN a.id AS x, KEY",
        "SET a = {id: 9} RETURN a.id AS x, KEY",
        "SET a.id = KEY + 1 SET a.copy = KEY RETURN a.id AS x, a.copy AS y, KEY",
        "MATCH (c:P) SET c.id = 9 RETURN a.id AS x, KEY",
        "REMOVE a.id RETURN a.id AS x, KEY",
        "SET r.id = 9 RETURN r.id AS x, EDGE",
        "REMOVE r.id RETURN r.id AS x, EDGE",
        "MERGE (c:P {id: 1}) ON MATCH SET c.id = 9 RETURN KEY",
        "FOREACH (x IN [1] | SET a.id = 9) RETURN a.id AS x, KEY",
        "CREATE (c:R {id: KEY}) RETURN c.id AS x, KEY",
        "DELETE r RETURN KEY, EDGE",
        "DETACH DELETE a RETURN KEY",
        "CALL { WITH a SET a.id = 9 RETURN 1 AS n } RETURN a.id AS x, KEY",
        "MATCH (a) SET a:New RETURN a.id AS x, KEY",
        "SET a.b = 9, b.id = 3 RETURN KEY",
    ] {
        let mut answers = Vec::new();
        for (key, edge) in [("k", "e"), ("`a.id`", "`r.id`")] {
            let db = Uni::temporary().build().await?;
            db.session()
                .run("CREATE (:P {id: 1})-[:T {id: 7}]->(:Q {id: 2})")
                .await?;
            db.flush().await?;
            let statement = format!("{with} {rest}")
                .replace("KEY", key)
                .replace("EDGE", edge);
            let tx = db.session().tx().await?;
            answers.push(match tx.query(&statement).await {
                Ok(result) => result
                    .rows()
                    .iter()
                    .map(|row| format!("{:?}", row.values()))
                    .collect::<Vec<_>>(),
                Err(error) => vec![error.to_string()],
            });
        }
        let writes = [
            "SET a.id", "SET r.id", "SET b.id", "SET c.id", "SET a +", "SET a =", "b.id =",
        ]
        .iter()
        .any(|write| rest.contains(write))
            || rest.starts_with("REMOVE");
        let refused = answers[1].iter().any(|a| a.contains("property of `"));
        if refused != writes {
            wrong.push(format!("{rest}: refused is {refused}: {:?}", answers[1]));
        } else if !refused && answers[0] != answers[1] {
            wrong.push(format!(
                "{rest}: {:?}, expected {:?}",
                answers[1], answers[0]
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Forms in common use beside the refused ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_property_is_returned_under_its_own_name() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session.run("CREATE (:P {id: 1})").await?;
    for (statement, columns) in [
        ("MATCH (a:P) RETURN a, a.id", vec!["a", "a.id"]),
        ("MATCH (a:P) RETURN a, a.id AS `a.id`", vec!["a", "a.id"]),
        (
            "MATCH (a:P) WITH a, a.id AS id RETURN a.id, id",
            vec!["a.id", "id"],
        ),
        (
            "MATCH (a:P) WITH a.id AS `a.id` RETURN `a.id`",
            vec!["a.id"],
        ),
        (
            "MATCH (a:P) WITH a, a.id AS `a.id` RETURN `a.id`",
            vec!["a.id"],
        ),
        (
            "MATCH (a:P) CALL { WITH a RETURN a.id } RETURN a.id",
            vec!["a.id"],
        ),
        (
            "MATCH (a:P) CALL { WITH a RETURN a.id AS i } RETURN a.id, i",
            vec!["a.id", "i"],
        ),
        (
            "CALL { MATCH (a:P) RETURN a.id } RETURN `a.id`",
            vec!["a.id"],
        ),
    ] {
        let result = session.query(statement).await?;
        assert_eq!(result.columns(), columns, "{statement}");
        for column in columns.iter().filter(|c| **c != "a") {
            assert_eq!(result.rows()[0].get::<i64>(column)?, 1, "{statement}");
        }
    }
    Ok(())
}

/// The driver's column `n.id` is what `n.id` reads from its column `n`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn iterate_takes_an_element_beside_its_property() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session
        .run("UNWIND range(1, 5) AS i CREATE (:P {id: i})")
        .await?;
    session
        .run(
            "CALL uni.periodic.iterate('MATCH (n:P) RETURN n, n.id', \
             'SET n.copy = n.id * 2', '{\"batchSize\": 2}') YIELD total RETURN total",
        )
        .await?;
    let sum = "MATCH (n:P) WHERE n.copy = 2 * n.id RETURN count(n) AS c";
    assert_eq!(count(&session, sum).await?, 5);
    Ok(())
}

/// The index on `doc.x.y` holds nothing about the key `x.y` of `doc`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_with_a_dot_is_no_path_of_an_index() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("D")
        .property_nullable("id", DataType::Int64)
        .property_nullable("doc", DataType::CypherValue)
        .apply()
        .await?;
    let session = db.session();
    session
        .run("CREATE JSON FULLTEXT INDEX docs FOR (n:D) ON doc")
        .await?;
    session
        .run(
            "CREATE (:D {id: 1, doc: {`x.y`: 'alpha', x: {y: 'beta'}}}), \
                    (:D {id: 2, doc: {`x.y`: 'beta', x: {y: 'alpha'}}})",
        )
        .await?;
    db.flush().await?;
    let mut wrong = Vec::new();
    for (statement, expected) in [
        (
            "MATCH (n:D) WHERE n.doc.`x.y` CONTAINS 'alpha' RETURN n.id",
            "[Int(1)]",
        ),
        (
            "MATCH (n:D) WHERE n.doc.x.y CONTAINS 'alpha' RETURN n.id",
            "[Int(2)]",
        ),
        (
            "MATCH (n:D) WHERE n.doc['x.y'] = 'alpha' RETURN n.id",
            "[Int(1)]",
        ),
        (
            "MATCH (n:D) WHERE n.doc.x.y = 'alpha' RETURN n.id",
            "[Int(2)]",
        ),
    ] {
        match rows(&session, statement).await {
            Ok(got) if got == [expected] => {}
            got => wrong.push(format!("{statement}: {got:?}, expected {expected}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
