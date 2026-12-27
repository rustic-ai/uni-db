//! Deterministic seed graph for the metamorphic oracles.
//!
//! [`build_seed`] builds a small, fixed-schema in-memory database. The schema
//! deliberately includes **nullable** properties carrying **real NULLs**: the
//! TLP `WHERE p IS NULL` partition (three-valued logic) is the whole point of
//! the oracle, and it is only exercised when comparisons can actually evaluate
//! to NULL.
//!
//! The graph is rebuilt fresh for every metamorphic comparison so that the
//! sub-queries of one comparison run against identical state (stable node/edge
//! ids — see `diff`) and so cases never leak into each other.
//!
//! # Shape
//!
//! - `Person { name (NOT NULL), age?, score?, city? }` — 12 rows, with `age`
//!   NULL on 2, `score` NULL on 3, `city` NULL on 2; `age = 30` repeats four
//!   times and `score = 0.5` repeats, so bags carry multiplicity > 1.
//! - `Company { name (NOT NULL), founded? }` — 4 rows, `founded` NULL on 1.
//! - `(:Person)-[:WORKS_AT]->(:Company)` — 10 edges; two Persons are edge-less
//!   so relationship patterns drop them (exercised, not a bug).
//! - `Pad` — [`PAD_NODES`] property-less nodes no generated query names. They
//!   exist so that every `age` value is also a **live VID**: a VID-vs-integer
//!   confusion (an integer column joined against `_vid`, issue #300's kind
//!   axis) then binds a real node and returns rows instead of hiding behind
//!   an empty result. The fixture test asserts the collision exists.

use uni_db::{DataType, Uni};

/// Boundary value for `age` reused by generated predicates (`age > 30` etc.).
///
/// Several Persons sit exactly on it so off-by-one partitioning (`<` vs `<=`)
/// is caught.
pub const AGE_BOUNDARY: i64 = 30;

/// Property-less `Pad` nodes created after the Persons and Companies.
///
/// With 16 labelled nodes first, VIDs `0..16 + PAD_NODES` are live, which
/// covers the largest present `age` (65) with a few to spare.
pub const PAD_NODES: i64 = 54;

/// Write statements seeding the fixed graph, executed in one transaction.
///
/// Omitting a nullable property in `CREATE` leaves it genuinely NULL — that is
/// how the `IS NULL` partition gets non-empty input.
pub const SEED_STATEMENTS: &[&str] = &[
    // Persons: 12 rows, mixing present and NULL nullable props plus duplicates.
    "CREATE (:Person {name: 'p1', age: 30, score: 0.5, city: 'NYC'})",
    "CREATE (:Person {name: 'p2', age: 25, score: 0.0, city: 'SF'})",
    "CREATE (:Person {name: 'p3', age: 30, score: 0.5, city: 'NYC'})",
    "CREATE (:Person {name: 'p4', age: 40, city: 'SF'})", // score NULL
    "CREATE (:Person {name: 'p5', score: 0.9, city: 'NYC'})", // age NULL
    "CREATE (:Person {name: 'p6', age: 18, score: 0.2})", // city NULL
    "CREATE (:Person {name: 'p7', age: 50, score: 1.0, city: 'SF'})",
    "CREATE (:Person {name: 'p8'})", // age, score, city all NULL
    "CREATE (:Person {name: 'p9', age: 30, score: 0.7, city: 'LA'})",
    "CREATE (:Person {name: 'p10', age: 22, score: 0.5, city: 'NYC'})",
    "CREATE (:Person {name: 'p11', age: 65, city: 'SF'})", // score NULL
    "CREATE (:Person {name: 'p12', age: 30, score: 0.5, city: 'NYC'})",
    // Companies: 4 rows, one with NULL `founded`.
    "CREATE (:Company {name: 'c1', founded: 1999})",
    "CREATE (:Company {name: 'c2', founded: 2010})",
    "CREATE (:Company {name: 'c3'})", // founded NULL
    "CREATE (:Company {name: 'c4', founded: 1999})",
    // WORKS_AT edges: 10. Persons p8 and p12 are intentionally edge-less.
    "MATCH (p:Person {name: 'p1'}), (c:Company {name: 'c1'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p2'}), (c:Company {name: 'c2'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p3'}), (c:Company {name: 'c1'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p4'}), (c:Company {name: 'c3'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p5'}), (c:Company {name: 'c2'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p6'}), (c:Company {name: 'c1'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p7'}), (c:Company {name: 'c4'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p9'}), (c:Company {name: 'c2'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p10'}), (c:Company {name: 'c1'}) CREATE (p)-[:WORKS_AT]->(c)",
    "MATCH (p:Person {name: 'p11'}), (c:Company {name: 'c4'}) CREATE (p)-[:WORKS_AT]->(c)",
];

/// Builds the deterministic seed database.
///
/// # Errors
///
/// Returns any error from database construction, schema application, or the seed
/// writes.
pub async fn build_seed() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    apply_seed_schema(&db).await?;
    let session = db.session();
    let tx = session.tx().await?;
    for stmt in SEED_STATEMENTS {
        tx.execute(stmt).await?;
    }
    tx.execute(&format!("UNWIND range(1, {PAD_NODES}) AS i CREATE (:Pad)"))
        .await?;
    tx.commit().await?;
    Ok(db)
}

/// Declares the seed graph's schema on `db`; [`build_seed`] then writes
/// [`SEED_STATEMENTS`] and the [`PAD_NODES`] pads.
///
/// Public so a harness that needs the seed graph in another kind of database
/// (on disk, split across a flush) builds the same graph.
///
/// # Errors
///
/// Returns any error from schema application.
pub async fn apply_seed_schema(db: &Uni) -> anyhow::Result<()> {
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .property_nullable("age", DataType::Int)
        .property_nullable("score", DataType::Float)
        .property_nullable("city", DataType::String)
        .done()
        .label("Company")
        .property("name", DataType::String)
        .property_nullable("founded", DataType::Int)
        .done()
        .edge_type("WORKS_AT", &["Person"], &["Company"])
        .apply()
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::build_seed;

    async fn scalar_count(db: &uni_db::Uni, query: &str) -> anyhow::Result<i64> {
        let r = db.session().query(query).await?;
        Ok(r.rows()[0].get::<i64>("c")?)
    }

    #[tokio::test]
    async fn seed_has_expected_cardinalities_and_real_nulls() -> anyhow::Result<()> {
        let db = build_seed().await?;
        assert_eq!(
            scalar_count(&db, "MATCH (p:Person) RETURN count(p) AS c").await?,
            12,
            "12 persons"
        );
        assert_eq!(
            scalar_count(&db, "MATCH (c:Company) RETURN count(c) AS c").await?,
            4,
            "4 companies"
        );
        assert_eq!(
            scalar_count(
                &db,
                "MATCH (:Person)-[r:WORKS_AT]->(:Company) RETURN count(r) AS c"
            )
            .await?,
            10,
            "10 WORKS_AT edges"
        );
        // The reason the fixture exists: nullable props must carry real NULLs so
        // the TLP `IS NULL` partition is non-vacuous.
        assert_eq!(
            scalar_count(
                &db,
                "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
            )
            .await?,
            2,
            "age NULL on 2 persons"
        );
        assert_eq!(
            scalar_count(
                &db,
                "MATCH (p:Person) WHERE p.score IS NULL RETURN count(p) AS c"
            )
            .await?,
            3,
            "score NULL on 3 persons"
        );
        assert_eq!(
            scalar_count(
                &db,
                "MATCH (p:Person) WHERE p.city IS NULL RETURN count(p) AS c"
            )
            .await?,
            2,
            "city NULL on 2 persons"
        );
        // Every one of the 7 distinct present ages (18, 22, 25, 30, 40, 50,
        // 65) is also the VID of a live node, so a VID-vs-integer confusion
        // returns rows rather than nothing.
        assert_eq!(
            scalar_count(
                &db,
                "MATCH (p:Person), (n) WHERE id(n) = p.age RETURN count(DISTINCT p.age) AS c"
            )
            .await?,
            7,
            "every present age must collide with a live VID"
        );
        Ok(())
    }
}
