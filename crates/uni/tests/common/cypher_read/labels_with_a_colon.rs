// Rust guideline compliant
//! A colon in a quoted label is part of its name.
//!
//! The labels of a schemaless scan travelled as one text joined with colons.
//! `` (n:`A:B`) `` therefore read the vertices that have the labels `A` and `B`,
//! and none that have the label `A:B`. An empty name read every vertex. What a
//! policy makes of it is in `authz_name_scopes`.

use uni_db::{DataType, Uni};

async fn ids(db: &Uni, statement: &str) -> anyhow::Result<Vec<i64>> {
    let result = db.session().query(statement).await?;
    let mut ids: Vec<i64> = result
        .rows()
        .iter()
        .map(|row| row.get::<i64>("id"))
        .collect::<Result<_, _>>()?;
    ids.sort_unstable();
    Ok(ids)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_colon_in_a_label_is_part_of_its_name() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for declared in [false, true] {
        let db = Uni::temporary().build().await?;
        if declared {
            db.schema()
                .label("A:B")
                .property_nullable("id", DataType::Int64)
                .apply()
                .await?;
        }
        let session = db.session();
        session
            .run(
                "CREATE (:`A:B` {id: 1}), (:A {id: 2}), (:B {id: 3}), (:A:B {id: 4}), \
                 (:`A:B`:A {id: 5}), (:`A:` {id: 6})",
            )
            .await?;
        // Unflushed, flushed, and flushed with unflushed changes of labels.
        for step in 0..3 {
            let mut expected = vec![
                ("MATCH (n:`A:B`) RETURN n.id AS id", vec![1, 5]),
                ("MATCH (n) WHERE n:`A:B` RETURN n.id AS id", vec![1, 5]),
                ("MATCH (n:A:B) RETURN n.id AS id", vec![4]),
                ("MATCH (n:B:A) RETURN n.id AS id", vec![4]),
                ("MATCH (n:`A:B`:A) RETURN n.id AS id", vec![5]),
                ("MATCH (n:`A:`) RETURN n.id AS id", vec![6]),
                ("MATCH (n:`A:A`) RETURN n.id AS id", vec![]),
                ("MATCH (n:`:`) RETURN n.id AS id", vec![]),
                ("MATCH (n:`A:B` {id: 5}) RETURN n.id AS id", vec![5]),
                ("MATCH (n:`A:B`) WHERE n.id = 1 RETURN n.id AS id", vec![1]),
                ("MATCH (n:`A:B`) RETURN count(n) AS id", vec![2]),
            ];
            if step == 1 {
                db.flush().await?;
            }
            if step == 2 {
                session.run("MATCH (n:`A:B`:A) REMOVE n:`A:B`").await?;
                session
                    .run("MATCH (n:B) WHERE n.id = 3 SET n:`A:B`")
                    .await?;
                expected = vec![
                    ("MATCH (n:`A:B`) RETURN n.id AS id", vec![1, 3]),
                    ("MATCH (n:`A:B`:B) RETURN n.id AS id", vec![3]),
                    ("MATCH (n:A:B) RETURN n.id AS id", vec![4]),
                    ("MATCH (n:`A:B`) WHERE n.id = 3 RETURN n.id AS id", vec![3]),
                ];
            }
            for (statement, want) in expected {
                let got = ids(&db, statement).await;
                if !matches!(&got, Ok(got) if *got == want) {
                    wrong.push(format!(
                        "declared {declared}, step {step}: {statement}: {got:?}, not {want:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}
