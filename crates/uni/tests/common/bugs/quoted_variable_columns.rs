// Rust guideline compliant
//! The backticks a variable is written in are no part of its name.

use uni_db::Uni;

#[tokio::test]
async fn a_returned_variable_names_its_column() -> anyhow::Result<()> {
    let session = Uni::temporary().build().await?.session();
    for (statement, column) in [
        ("WITH 1 AS `my var` RETURN `my var`", "my var"),
        ("WITH 1 AS `a``b` RETURN `a``b`", "a`b"),
        ("WITH 1 AS a RETURN `a`", "a"),
        (
            "CALL { WITH 1 AS `my var` RETURN `my var` } RETURN `my var` AS v",
            "v",
        ),
        (
            "WITH 1 AS `my var` RETURN `my var` UNION RETURN 1 AS `my var`",
            "my var",
        ),
        (
            "WITH 1 AS `my var` RETURN `my var` ORDER BY `my var`",
            "my var",
        ),
        ("WITH 1 AS `my var` RETURN DISTINCT `my var`", "my var"),
    ] {
        let result = session.query(statement).await?;
        assert_eq!(result.columns(), [column], "{statement}");
        assert_eq!(result.rows()[0].get::<i64>(column)?, 1, "{statement}");
    }
    Ok(())
}
