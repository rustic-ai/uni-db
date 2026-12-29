# APIs & Tooling

Uni provides first-class Rust and Python APIs, plus a CLI for exploration and scripting.

## What It Provides

- Rust async API (`uni_db` crate).
- Python sync and async APIs (`uni_db` module).
- [Pydantic OGM](../guides/pydantic-ogm.md) (`uni_pydantic` package): nodes and relationships as Python classes.
- CLI with the commands `repl`, `query`, `import`, `snapshot`, `fork check` (are the files of every fork there?) and `plugin install` (does a plugin load with these grants?). See the [CLI reference](../getting-started/cli-reference.md).

## Example

=== "Rust"
    ```rust
    use uni_db::Uni;

    #[tokio::main]
    async fn main() -> uni_db::Result<()> {
        let db = Uni::open("./my_db").build().await?;
        let session = db.session();
        let rows = session.query("MATCH (n) RETURN count(n)").await?;
        println!("{:?}", rows);
        Ok(())
    }
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()
    rows = session.query("MATCH (n) RETURN count(n) AS nodes")
    print(rows[0]["nodes"])
    ```

=== "Python (async)"
    <!-- doc-run: fresh -->
    ```python
    import asyncio

    import uni_db

    async def main():
        db = await uni_db.AsyncUni.open("./my_db")
        session = db.session()
        rows = await session.query("MATCH (n) RETURN count(n) AS nodes")
        print(rows[0]["nodes"])
        await db.shutdown()

    asyncio.run(main())
    ```

=== "CLI"
    ```bash
    uni query "MATCH (n) RETURN count(n) AS nodes" --path ./my_db
    ```

The full lists are in the [Rust API](../reference/rust-api.md) and [Python API](../reference/python-api.md) references.

## Use Cases

- Rust services and embedded apps.
- Python data pipelines and notebooks.
- Interactive exploration via `uni repl`.

## When To Use

Use the Rust API for low-latency services and the Python API for analytics or ML workflows. The CLI is great for quick inspection and demos.
