// Rust guideline compliant
//! Two names never stand for one thing.
//!
//! Names travel through the engine as parts of longer texts: a table, an
//! index, a column, a location, a key. A name that holds what separates the
//! parts must not be taken for another, or for two.

use uni_db::api::schema::{IndexType, ScalarType};
use uni_db::{DataType, Uni};
use uni_store::backend::StorageBackend;
use uni_store::backend::lance::LanceDbBackend;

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
                crate::paths::file_uri(&path)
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
    let uri = crate::paths::file_uri(dir.path().join("db"));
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
///
/// Not on Windows, where no file can have that name.
#[cfg(not(windows))]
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
    // The tables of the store, each with its file.
    let tables = || -> anyhow::Result<Vec<(String, std::path::PathBuf)>> {
        let mut tables = Vec::new();
        for entry in std::fs::read_dir(dir.path().join("storage"))? {
            let path = entry?.path();
            if path.extension().is_some_and(|suffix| suffix == "lance") {
                let file = path.file_stem().unwrap().to_string_lossy();
                let table = uni_store::backend::table_names::table_of_file(&file);
                tables.push((table.into_owned(), path.clone()));
            }
        }
        tables.sort();
        Ok(tables)
    };
    let mut plain = Vec::new();
    let mut renamed = 0;
    for (table, path) in tables()? {
        let old = path.with_file_name(format!("{table}.lance"));
        if old != path {
            std::fs::rename(&path, &old)?;
            renamed += 1;
        }
        plain.push((table, old));
    }
    assert!(renamed >= 3, "{renamed} tables");
    // The version of the label's table, opened beside the engine.
    let version = || async {
        let storage = dir.path().join("storage");
        let backend = LanceDbBackend::connect(storage.to_str().unwrap(), None).await?;
        backend.get_table_version("vertices_a?b").await
    };
    let mut stored = version().await?;
    for n in 1..=2 {
        let db = Uni::open(&uri).build().await?;
        let session = db.session();
        assert_eq!(count(&session, nodes).await?, 2 * n);
        assert_eq!(count(&session, edges).await?, n);
        session.run("CREATE (:`a?b`)-[:`a?b`]->(:`a?b`)").await?;
        db.flush().await?;
        assert_eq!(count(&session, nodes).await?, 2 * n + 2);
        db.shutdown().await?;
        let now = tables()?;
        for (table, file) in &plain {
            let files: Vec<_> = now.iter().filter(|(name, _)| name == table).collect();
            assert_eq!(files, [&(table.clone(), file.clone())], "opened {n} times");
        }
        let written = version().await?;
        assert!(written > stored, "nothing was written to the old file");
        stored = written;
    }
    Ok(())
}

/// Checks that `session` has `rows` vertices and relationships of each name.
async fn check_long_names(
    session: &uni_db::Session,
    names: &[String],
    rows: i64,
    at: &str,
) -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for name in names {
        let quoted = quoted(name);
        for statement in [
            format!("MATCH (n:{quoted}) RETURN count(n) AS c"),
            format!("MATCH ()-[r:{quoted}]->() RETURN count(r) AS c"),
            format!(
                "MATCH (n:{quoted}) WHERE ANY(t IN n.{quoted} WHERE t IN ['all']) \
                 RETURN count(n) AS c"
            ),
        ] {
            let got = count(session, &statement).await;
            if !matches!(got, Ok(c) if c == rows) {
                let short: String = name.chars().take(3).collect();
                wrong.push(format!(
                    "{at}: {} bytes of {short:?}: {got:?}, expected {rows}: {}",
                    name.len(),
                    statement.replace(name.as_str(), "..")
                ));
            }
        }
    }
    anyhow::ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A name of 218 to 235 bytes was accepted, and every flush after a write of it
/// failed: its file had no room for the mark. Longer ones were refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_of_any_length_is_stored() -> anyhow::Result<()> {
    let mut names: Vec<String> = [
        // Around what stays readable, what fits with a mark, what fits without
        // one, what an earlier release could store, and what a file name holds.
        99, 100, 101, 163, 164, 165, 182, 183, 200, 201, 217, 218, 235, 236, 255, 256, 1_000,
    ]
    .iter()
    .zip(["X", "x"].iter().cycle())
    .map(|(len, unit)| unit.repeat(*len))
    .collect();
    // One byte below the limit of each kind of table, at it, and one above:
    // `adjacency_`, `deltas_` and `vertices_`, with a mark and without one.
    for len in (167..=174).chain(185..=190) {
        names.push("X".repeat(len));
        names.push("x".repeat(len));
    }
    for len in [190, 191, 192] {
        names.push(format!("X{}", "x".repeat(len - 1)));
    }
    // The same limits in characters of two bytes. Percent-encoded they have six,
    // and with 37 or 38 the first files would be too long.
    for units in [35, 36, 37, 38, 39, 83, 84, 85, 87, 88, 90, 91, 92] {
        names.push("\u{e9}".repeat(units));
    }
    for units in [25, 34, 50, 60, 67, 78, 86, 128] {
        names.push("\u{e9}".repeat(units));
        names.push("\u{65e5}".repeat(units));
        names.push(" ".repeat(units));
    }
    // Alike but for the end, which is cut, and for case.
    for end in ["a", "A", "b"] {
        names.push(format!("{}{end}", "\u{1f600}".repeat(70)));
    }

    let dir = tempfile::tempdir()?;
    let uri = dir.path().display().to_string();
    let db = Uni::open(&uri).build().await?;
    let mut schema = db.schema();
    for (i, name) in names.iter().enumerate() {
        schema = schema
            .label(name)
            .property_nullable(name, DataType::List(Box::new(DataType::String)))
            .index(
                name,
                IndexType::Inverted(uni_common::core::schema::InvertedIndexConfig {
                    name: format!("inv_{i}"),
                    label: name.clone(),
                    property: name.clone(),
                    normalize: true,
                    max_terms_per_doc: 100,
                    metadata: Default::default(),
                }),
            )
            .done();
        // The others are written undeclared.
        if i % 2 == 0 {
            schema = schema
                .edge_type(name, &[name.as_str()], &[name.as_str()])
                .done();
        }
    }
    schema.apply().await?;
    let write = |session: uni_db::Session, names: Vec<String>| async move {
        let tx = session.tx().await?;
        for name in &names {
            let name = quoted(name);
            tx.execute(&format!(
                "CREATE (a:{name} {{{name}: ['all']}})-[:{name}]->(a)"
            ))
            .await?;
        }
        tx.commit().await?;
        anyhow::Ok(())
    };

    write(db.session(), names.clone()).await?;
    db.flush().await?;
    check_long_names(&db.session(), &names, 1, "flushed").await?;
    let snapshot = db.create_snapshot("one").await?;
    db.shutdown().await?;
    let mut cut = 0;
    for entry in std::fs::read_dir(dir.path().join("storage"))? {
        let name = entry?.file_name();
        assert!(name.len() <= 215, "{name:?}");
        // No name here has a `%`: it would be the directory of another path.
        assert!(!name.to_string_lossy().contains('%'), "{name:?}");
        cut += usize::from(name.to_string_lossy().starts_with('h'));
    }
    assert!(cut > 20, "{cut} files with a cut name");

    let db = Uni::open(&uri).build().await?;
    check_long_names(&db.session(), &names, 1, "reopened").await?;
    write(db.session(), names.clone()).await?;
    db.flush().await?;
    for name in &names {
        db.compaction().compact(name).await?;
    }
    check_long_names(&db.session(), &names, 2, "compacted").await?;
    db.restore_snapshot(&snapshot).await?;
    check_long_names(&db.session(), &names, 1, "restored").await?;
    db.shutdown().await?;

    let db = Uni::open(&uri).build().await?;
    check_long_names(&db.session(), &names, 1, "reopened after the restore").await?;
    let fork = db.session().fork("f").await?;
    write(fork.clone(), names.clone()).await?;
    fork.flush().await?;
    check_long_names(&fork, &names, 2, "fork").await?;
    drop(fork);
    db.tag_fork("f", "kept").await?;
    assert_eq!(db.list_fork_tags("f").await?, ["kept"]);
    db.untag_fork("f", "kept").await?;
    // The longest tag, as the error gives it, and one byte more or less.
    let error = db.tag_fork("f", &"t".repeat(200)).await.unwrap_err();
    let error = error.to_string();
    let (_, longest) = error.rsplit_once("too long here: use at most ").unwrap();
    let longest: usize = longest.trim().parse()?;
    assert!(longest >= 64, "{longest}");
    for len in [longest - 1, longest] {
        let tag = "t".repeat(len);
        db.tag_fork("f", &tag).await?;
        assert_eq!(db.list_fork_tags("f").await?, [tag.as_str()]);
        db.untag_fork("f", &tag).await?;
    }
    db.tag_fork("f", &"t".repeat(longest + 1))
        .await
        .unwrap_err();
    // It was written, and no tag of the table could be listed after that.
    let error = db.tag_fork("f", "Caf\u{e9}").await.unwrap_err();
    assert!(error.to_string().contains("ASCII"), "{error}");
    assert_eq!(db.list_fork_tags("f").await?, Vec::<String>::new());
    db.shutdown().await?;

    let db = Uni::open(&uri).build().await?;
    check_long_names(&db.session(), &names, 1, "beside the fork").await?;
    let fork = db.session().fork("f").await?;
    check_long_names(&fork, &names, 2, "fork reopened").await?;
    drop(fork);
    db.drop_fork("f").await?;
    db.shutdown().await?;
    Ok(())
}

/// A tag or branch was first written into a percent-encoded copy of the path:
/// beside the table, beside the whole store if its own path has such a
/// character, and nowhere if the encoded name was too long for a file. Earlier
/// releases called a table's file by the table's name, however long that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tags_and_branches_stay_in_the_directory_of_their_table() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("Donn\u{e9}es");
    let storage = root.join("storage");
    let uri = root.display().to_string();
    // The last fills a file name as it is: `adjacency_{name}_fwd.lance`.
    let names = [
        "Caf\u{e9}",
        // No file on Windows has a `|`.
        if cfg!(windows) { "a^b~c" } else { "a|b~c" },
        &"\u{e9}".repeat(40),
        &"\u{e9}".repeat(117),
    ]
    .map(str::to_owned);
    let check = |session: uni_db::Session, rows: i64| {
        let names = names.clone();
        async move {
            for name in &names {
                let name = quoted(name);
                for statement in [
                    format!("MATCH (n:{name}) RETURN count(n) AS c"),
                    format!("MATCH ()-[r:{name}]->() RETURN count(r) AS c"),
                ] {
                    assert_eq!(count(&session, &statement).await?, rows, "{statement}");
                }
            }
            anyhow::Ok(())
        }
    };
    let write = |session: uni_db::Session| {
        let names = names.clone();
        async move {
            for name in names.iter().map(|name| quoted(name)) {
                session
                    .run(format!("CREATE (a:{name})-[:{name}]->(a)"))
                    .await?;
            }
            anyhow::Ok(())
        }
    };
    // What lies beside the store and beside its tables.
    let beside = || -> anyhow::Result<Vec<String>> {
        let mut found = Vec::new();
        for at in [dir.path(), storage.as_path()] {
            for entry in std::fs::read_dir(at)? {
                found.push(entry?.file_name().to_string_lossy().into_owned());
            }
        }
        found.retain(|name| name.contains('%'));
        Ok(found)
    };

    let db = Uni::open(&uri).build().await?;
    let mut schema = db.schema();
    for name in &names {
        schema = schema.label(name).done();
        schema = schema
            .edge_type(name, &[name.as_str()], &[name.as_str()])
            .done();
    }
    schema.apply().await?;
    write(db.session()).await?;
    db.flush().await?;
    db.shutdown().await?;
    // As an earlier release called them. The files of a long name are cut, so
    // each table is asked for its file.
    let stored = uni_store::backend::table_names::StoredNames::default();
    let mut renamed = 0;
    for name in &names {
        for table in [
            format!("vertices_{name}"),
            format!("deltas_{name}_fwd"),
            format!("deltas_{name}_bwd"),
            format!("adjacency_{name}_fwd"),
            format!("adjacency_{name}_bwd"),
        ] {
            let marked = storage.join(format!("{}.lance", stored.table(&table)));
            if marked.exists() {
                std::fs::rename(marked, storage.join(format!("{table}.lance")))?;
                renamed += 1;
            }
        }
    }
    assert!(renamed >= 3 * names.len(), "{renamed} tables");

    let db = Uni::open(&uri).build().await?;
    check(db.session(), 1).await?;
    let snapshot = db.create_snapshot("one").await?;
    write(db.session()).await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    write(fork.clone()).await?;
    fork.flush().await?;
    check(fork.clone(), 3).await?;
    let child = fork.fork("child").await?;
    write(child.clone()).await?;
    child.flush().await?;
    check(child.clone(), 4).await?;
    drop((fork, child));
    db.tag_fork("f", "kept").await?;
    assert_eq!(db.list_fork_tags("f").await?, ["kept"]);
    assert_eq!(beside()?, Vec::<String>::new());
    db.untag_fork("f", "kept").await?;
    db.drop_fork_cascade("f").await?;
    check(db.session(), 2).await?;
    db.restore_snapshot(&snapshot).await?;
    check(db.session(), 1).await?;
    db.shutdown().await?;

    let db = Uni::open(&uri).build().await?;
    check(db.session(), 1).await?;
    assert_eq!(beside()?, Vec::<String>::new());
    db.shutdown().await?;
    Ok(())
}

/// The indexes of these labels were looked for under a percent-encoded name,
/// and stayed after a restore that undid them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_removes_the_indexes_of_a_label_of_any_name() -> anyhow::Result<()> {
    let names = ["Plain", "Caf\u{e9}", "A|b", "A~b", "A%b", "A#b", "a?b"];
    let dir = tempfile::tempdir()?;
    // The versions of the datasets under the directories of indexes.
    let versions = || {
        let mut dirs: Vec<_> = uni_store::backend::table_names::INDEX_ROOTS
            .map(|root| dir.path().join("storage").join(root))
            .into();
        let mut found = Vec::new();
        while let Some(at) = dirs.pop() {
            for entry in std::fs::read_dir(at).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|suffix| suffix == "manifest") {
                    found.push(path.display().to_string());
                }
            }
        }
        found
    };
    let db = Uni::open(dir.path().display().to_string()).build().await?;
    db.session().run("CREATE (:Before)").await?;
    db.flush().await?;
    let snapshot = db.create_snapshot("before").await?;
    assert_eq!(versions(), Vec::<String>::new(), "premise");
    for round in 1..=2 {
        for name in names {
            db.schema().label(name).apply().await?;
            let create = format!("CREATE (:{})", quoted(name));
            db.session().run(create).await?;
        }
        db.flush().await?;
        assert!(versions().len() >= names.len(), "premise, round {round}");
        for name in names {
            let nodes = format!("MATCH (n:{}) RETURN count(n) AS c", quoted(name));
            assert_eq!(count(&db.session(), &nodes).await?, 1, "{name}, {round}");
        }
        db.restore_snapshot(&snapshot).await?;
        assert_eq!(versions(), Vec::<String>::new(), "restored, round {round}");
    }
    db.shutdown().await?;
    Ok(())
}

/// The property `b.c` of `a` and the property `c` of `` `a.b` `` were both the
/// column `a.b.c`; then, having both was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_reads_as_a_property_is_no_property() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    db.schema().label("Known").apply().await?;
    let session = db.session();
    session
        .run("CREATE (:P {id: 1, `b.c`: 'p'})-[:T {id: 7}]->(:Q {id: 2, c: 'q'})")
        .await?;
    let mut wrong = Vec::new();
    for (statement, expected) in [
        (
            "MATCH (a:P), (`a.b`:Q) RETURN a.`b.c` AS x, `a.b`.c AS y",
            "[String(\"p\"), String(\"q\")]",
        ),
        (
            "MATCH (`a.b`:Q), (a:P) RETURN a.`b.c` AS x, `a.b`.c AS y",
            "[String(\"p\"), String(\"q\")]",
        ),
        (
            "MATCH (a:P)-[`a.r`:T]->(`a.b`) RETURN a.id, `a.r`.id, `a.b`.id",
            "[Int(1), Int(7), Int(2)]",
        ),
        (
            "MATCH (a:P) WITH a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "MATCH (a:P) WITH a, 5 AS `a.id` WHERE `a.id` = 5 RETURN a.id AS x",
            "[Int(1)]",
        ),
        (
            "MATCH (a:P) UNWIND [5] AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "MATCH ()-[r:T]->() WITH r, 5 AS `r.id` RETURN r.id AS x, `r.id` AS y",
            "[Int(7), Int(5)]",
        ),
        (
            "MATCH (a:P) WITH a CALL { RETURN 5 AS `a.id` } RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "WITH {id: 1} AS a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "UNWIND [{id: 1}] AS a WITH a, 5 AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "MATCH (a:P), (b:Q) WITH a, b.id AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(2)]",
        ),
        (
            "MATCH (a:P), (b:Q) WITH b AS a, a.id AS `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(2), Int(1)]",
        ),
        (
            "MATCH (a:P), (b:Q) WITH a, b, a.id AS `a.id` WITH b AS a, `a.id` RETURN a.id AS x, `a.id` AS y",
            "[Int(2), Int(1)]",
        ),
        (
            "MATCH (a:P) CALL { WITH a RETURN 5 AS `a.id` } RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(5)]",
        ),
        (
            "MATCH (a:P) CALL { WITH a MATCH (b:Q) WITH b AS a RETURN a.id } RETURN a.id AS x, `a.id` AS y",
            "[Int(1), Int(2)]",
        ),
        (
            "MATCH (a:P) CALL { WITH a RETURN a.id UNION RETURN 1 AS `a.id` } RETURN `a.id` AS y",
            "[Int(1)]",
        ),
        (
            "MATCH (a:P) RETURN a.id UNION RETURN 1 AS `a.id`",
            "[Int(1)]",
        ),
        // Every place a variable can stand in.
        (
            "MATCH (a:P) WITH a, [1, 2] AS `a.l` \
             RETURN [`a.x` IN `a.l` WHERE `a.x` > a.id | `a.x`] AS x, \
                    any(`a.x` IN `a.l` WHERE `a.x` = 2) AS y, \
                    reduce(`a.s` = 0, `a.x` IN `a.l` | `a.s` + `a.x`) AS z",
            "[List([Int(2)]), Bool(true), Int(3)]",
        ),
        (
            "MATCH (a:P) WITH a, 5 AS `a.id` WITH a {`a.id`, .id} AS m RETURN m.`a.id`, m.id",
            "[Int(5), Int(1)]",
        ),
        (
            "MATCH `a.p` = (a:P)-[:T]->(`a.b`) RETURN length(`a.p`) AS x, \
             [(a)-[`a.r`]->(`a.c`) | `a.c`.id + `a.r`.id] AS y",
            "[Int(1), List([Int(9)])]",
        ),
        (
            "MATCH (a:P) WITH a, 5 AS `a.id` ORDER BY `a.id` \
             RETURN `a.id`, count(a.id) AS n, sum(`a.id`) AS s ORDER BY `a.id`",
            "[Int(5), Int(1), Int(5)]",
        ),
        (
            "MATCH (a:P) WITH a, 5 AS `a.id` \
             RETURN EXISTS { MATCH (a) WHERE a.id < `a.id` } AS x, \
                    COUNT { MATCH (a)-->(`a.b`) WHERE `a.b`.id < `a.id` } AS y",
            "[Bool(true), Int(1)]",
        ),
        (
            "CALL uni.schema.labels() YIELD label AS `a.id` WITH `a.id` WHERE `a.id` = 'Known' \
             RETURN `a.id`",
            "[String(\"Known\")]",
        ),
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
    // The two may stand side by side, but no result has two columns of one name.
    for statement in [
        "MATCH (a:P) WITH a, 5 AS `a.id` RETURN a.id, `a.id`",
        "MATCH (a:P) WITH a, 5 AS `a.id` RETURN `a.id`, a.id",
        "MATCH (a:P) RETURN a.id, 5 AS `a.id`",
        "MATCH (a:P) WITH a, 5 AS `a.id` RETURN *, a.id",
        "MATCH (a:P) CALL { WITH a RETURN a.id, 5 AS `a.id` } RETURN 1 AS x",
        "RETURN 1 AS `a.id`, 2 AS `a.id`",
    ] {
        match rows(&session, statement).await {
            Err(error) if error.to_string().contains("Duplicate column name 'a.id'") => {}
            got => wrong.push(format!("{statement}: {got:?}, expected a refusal")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A statement that a procedure runs has its columns as they are written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_of_a_procedure_may_use_a_name_with_a_dot() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session
        .run("CREATE (:P {id: 1})-[:T]->(:Q {id: 2})")
        .await?;
    session
        .run(
            "CALL uni.plugin.declareProcedure('my.dots', \
             'MATCH (a:P) WITH a, 5 AS `a.id` RETURN a.id AS k, `a.id`', 'READ', '[]', '[]')",
        )
        .await?;
    let row = session
        .query("MATCH (a:P) CALL my.dots() YIELD row_json AS `a.id` RETURN a.id AS x, `a.id` AS y")
        .await?;
    assert_eq!(row.rows()[0].get::<i64>("x")?, 1);
    let json: serde_json::Value = serde_json::from_str(&row.rows()[0].get::<String>("y")?)?;
    assert_eq!(json, serde_json::json!({"k": 1, "a.id": 5}));

    session
        .run(
            "CALL uni.periodic.iterate('MATCH (a:P) RETURN a.id AS `a.id`', \
             'CREATE (:Made {id: `a.id`})', '{\"batchSize\": 2}') YIELD batches RETURN batches",
        )
        .await?;
    assert_eq!(
        rows(&session, "MATCH (n:Made) RETURN n.id").await?,
        ["[Int(1)]"]
    );

    let reached = "WITH RECURSIVE `r.s` AS (MATCH (`a.b`:P) RETURN `a.b` \
                   UNION MATCH (`a.b`)-[:T]->(c) WHERE `a.b` IN `r.s` RETURN c) \
                   MATCH (n) WHERE n IN `r.s` RETURN count(n) AS n";
    assert_eq!(rows(&session, reached).await?, ["[Int(2)]"]);
    Ok(())
}

/// Rules pass columns on by the names of variables, so a Locy program keeps
/// them as written and cannot tell the two apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_refuses_a_name_that_reads_as_a_property() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session
        .run("CREATE (:P {id: 1, `b.c`: 'p'})-[:T]->(:Q {id: 2, c: 'q'})")
        .await?;
    let refused = session
        .locy("CREATE RULE r AS MATCH (a:P)-[:T]->(`a.b`:Q) YIELD KEY a, `a.b`.c AS c")
        .await
        .map(drop)
        .unwrap_err()
        .to_string();
    assert!(refused.contains("property of `a`"), "{refused}");
    let result = session
        .locy(
            "CREATE RULE r AS MATCH (`a.b`:P)-[:T]->(b:Q) YIELD KEY `a.b`.id AS `k.id`, b.id AS n \
             QUERY r WHERE `k.id` = 1 RETURN `k.id`, n",
        )
        .await?;
    let text = format!("{:?}", result.into_inner().rows());
    assert!(text.contains("\"k.id\": Int(1)"), "{text}");
    Ok(())
}

/// Nobody sees what a plan calls such a variable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_variable_with_a_dot_is_shown_as_it_is_written() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    let session = db.session();
    session.run("CREATE (:P {id: 1})").await?;
    let query = "MATCH (`a.b`:P) WITH *, 1 AS `c.d` RETURN *";
    assert_eq!(session.query(query).await?.columns(), ["a.b", "c.d"]);
    let mut cursor = session.query_with(query).cursor().await?;
    assert_eq!(cursor.columns(), ["a.b", "c.d"]);
    let batch = cursor.next_batch().await.unwrap()?;
    assert_eq!(batch[0].get::<i64>("c.d")?, 1);
    let mut texts = vec![session.query_with(query).explain().await?.plan_text];
    let (result, profile) = session.query_with(query).profile().await?;
    assert_eq!(result.columns(), ["a.b", "c.d"]);
    texts.push(format!("{profile:?}"));
    texts.push(format!(
        "{:?}",
        session.query(&format!("EXPLAIN {query}")).await?
    ));
    assert!(texts[0].contains("a.b"), "{}", texts[0]);
    for wrong in [
        "MATCH (`a.b`:P) RETURN `a.c`",
        "MATCH (`a.b`:P) WITH `a.b`, 1 AS `a.b` RETURN 1",
        "MATCH (`a.b`:P) MATCH ()-[`a.b`]->() RETURN 1",
        "MATCH (`a.b`:P) RETURN `a.b` + date()",
        "MATCH (`a.b`:P) CREATE (`a.b`:Q)",
    ] {
        let error = match session.query(wrong).await {
            Ok(_) => session.run(wrong).await.unwrap_err(),
            Err(error) => error,
        };
        texts.push(error.to_string());
    }
    for text in texts {
        assert!(
            !text.contains('\u{1}') && !text.contains("\\u{1}"),
            "{text}"
        );
    }
    Ok(())
}

/// `` `a.id` `` beside `a` is a variable like any other: every statement answers
/// as with the alias `k`.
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
        if answers[0] != answers[1] {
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

/// Names that hold what the engine itself puts around a name, or that are its
/// own: of a table, of a direction, of a copy written during a replacement.
const LIKE_THE_ENGINES_OWN: [&str; 14] = [
    "X",
    "X_staging",
    "X_staging_staging",
    "staging",
    "_staging",
    "X_fwd",
    "X_bwd_staging",
    "X_L0",
    "vertices",
    "edges",
    "vertices_X",
    "deltas_X_fwd",
    "main",
    // The control: nothing of the engine's.
    "X_other",
];

/// Declares each of [`LIKE_THE_ENGINES_OWN`] and gives the `i`th `i + 1`
/// vertices, each at the end of a relationship of a type of the same name.
async fn names_like_the_engines_own(path: &std::path::Path) -> anyhow::Result<Uni> {
    let db = Uni::open(path.display().to_string()).build().await?;
    for name in LIKE_THE_ENGINES_OWN {
        db.schema()
            .label(name)
            .property_nullable("id", DataType::Int64)
            .property_nullable("m", DataType::Int64)
            .apply()
            .await?;
    }
    let session = db.session();
    for (i, name) in LIKE_THE_ENGINES_OWN.iter().enumerate() {
        let name = quoted(name);
        session
            .run(&format!(
                "UNWIND range(0, {i}) AS id \
                 CREATE (:Hub)-[:{name}]->(:{name} {{id: id, m: 0}})"
            ))
            .await?;
    }
    db.flush().await?;
    Ok(db)
}

/// The names of [`LIKE_THE_ENGINES_OWN`] whose vertices or relationships are
/// not those [`names_like_the_engines_own`] wrote; vertex 0 has `m`.
async fn wrong_of_the_engines_own(session: &uni_db::Session, of: &str, m: i64) -> Vec<String> {
    let mut wrong = Vec::new();
    for (i, name) in LIKE_THE_ENGINES_OWN.iter().enumerate() {
        let want = i as i64 + 1;
        let name = quoted(name);
        for (statement, want) in [
            (format!("MATCH (n:{name}) RETURN count(n) AS c"), want),
            (format!("MATCH (n:{name}) RETURN sum(n.m) AS c"), m),
            (
                format!("MATCH (:Hub)-[r:{name}]->(:{name}) RETURN count(r) AS c"),
                want,
            ),
        ] {
            let got = count(session, &statement).await;
            if !matches!(got, Ok(n) if n == want) {
                wrong.push(format!("{of}: {statement}: {got:?}, want {want}"));
            }
        }
    }
    wrong
}

/// The table of `X_staging` was taken for a copy of the table of `X` that a
/// crash had left, and that of `staging` for one of the table of all vertices;
/// every open deleted them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_like_the_engines_own_reads_the_same_after_a_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = names_like_the_engines_own(dir.path()).await?;
    let mut wrong = wrong_of_the_engines_own(&db.session(), "flushed", 0).await;
    db.shutdown().await?;
    for round in ["reopened", "reopened again"] {
        let db = Uni::open(dir.path().display().to_string()).build().await?;
        wrong.extend(wrong_of_the_engines_own(&db.session(), round, 0).await);
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A compaction of `X` wrote its result in place of the table of `X_staging`
/// first, and deleted that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_like_the_engines_own_outlives_every_compaction() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = names_like_the_engines_own(dir.path()).await?;
    let session = db.session();
    let fork = session.fork("f").await?;
    for name in LIKE_THE_ENGINES_OWN {
        let name = quoted(name);
        session
            .run(&format!("MATCH (n:{name} {{id: 0}}) SET n.m = 1"))
            .await?;
    }
    db.flush().await?;
    let mut wrong = Vec::new();
    // The pass that writes each table anew. `db.compaction().compact(name)`
    // merges the files of a table and replaces none.
    let stats = db.storage().compact().await?;
    if stats.semantic_passes < LIKE_THE_ENGINES_OWN.len() {
        wrong.push(format!(
            "premise: {} tables of {} written anew",
            stats.semantic_passes,
            LIKE_THE_ENGINES_OWN.len()
        ));
    }
    for name in LIKE_THE_ENGINES_OWN {
        if let Err(error) = db.compaction().compact(name).await {
            wrong.push(format!("compaction of {name}: {error}"));
        }
    }
    wrong.extend(wrong_of_the_engines_own(&session, "compacted", 1).await);
    wrong.extend(wrong_of_the_engines_own(&fork, "fork", 0).await);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The storage engine keeps indexes of its own under names that start with
/// `__lance`. One of the user's by such a name was accepted, and every flush of
/// the label failed from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_named_like_the_storage_engines_own_is_refused() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for name in ["__lance_frag_reuse", "__lance_mem_wal"] {
        for statement in [
            format!("CREATE INDEX {name} FOR (n:D) ON (n.k)"),
            format!("CREATE FULLTEXT INDEX {name} FOR (n:D) ON EACH [n.body]"),
            format!("CREATE INVERTED INDEX {name} FOR (n:D) ON (n.tags)"),
            format!("CREATE VECTOR INDEX {name} FOR (n:D) ON (n.emb) OPTIONS {{type: 'flat'}}"),
            format!("CREATE JSON FULLTEXT INDEX {name} FOR (n:D) ON doc"),
        ] {
            let db = Uni::temporary().build().await?;
            db.schema()
                .label("D")
                .property_nullable("k", DataType::Int64)
                .property_nullable("body", DataType::String)
                .property_nullable("tags", DataType::List(Box::new(DataType::String)))
                .property_nullable("emb", DataType::Vector { dimensions: 2 })
                .property_nullable("doc", DataType::CypherValue)
                .apply()
                .await?;
            let session = db.session();
            let create = "CREATE (:D {k: 1, body: 'a', tags: ['a'], emb: [1.0, 0.0], \
                          doc: {a: 'a'}})";
            session.run(create).await?;
            db.flush().await?;

            match session.run(&statement).await {
                Ok(_) => wrong.push(format!("{statement}: accepted")),
                Err(error) if error.to_string().contains(name) => {}
                Err(error) => wrong.push(format!("{statement}: {error}")),
            }
            // The control: the same statement with a name of the user's.
            let control = statement.replace(name, "lance_mine");
            if let Err(error) = session.run(&control).await {
                wrong.push(format!("{control}: {error}"));
            }
            let schema = db.schema().current();
            let held: Vec<&str> = schema.indexes.iter().map(|index| index.name()).collect();
            if held != ["lance_mine"] {
                wrong.push(format!("{statement}: the catalog holds {held:?}"));
            }
            session.run(create).await?;
            if let Err(error) = db.flush().await {
                wrong.push(format!("{statement}: the next flush: {error}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
