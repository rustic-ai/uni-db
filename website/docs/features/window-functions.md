# Window Functions

Uni supports Cypher window queries with `OVER (...)` clauses for both manual window functions (like `ROW_NUMBER`) and aggregate windows (like `SUM OVER`). These are useful for ranking, running totals, and partitioned analytics directly in graph queries.

## What It Provides

- Window specifications with `PARTITION BY` and `ORDER BY`.
- Manual window functions: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `NTILE`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`.
- Aggregate window functions: `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` with `OVER`.
- Any expression as argument, partition key or order key, and windows inside larger expressions.
- Windows in the items and the `ORDER BY` of `RETURN` and `WITH`; anywhere else they are refused with `SyntaxError: InvalidWindowFunction`.

## Example: Manual Window Function

The Python examples on this page are one program: the first stores the purchases and prices that all of them read.

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, ROW_NUMBER() OVER (PARTITION BY p.userId ORDER BY p.timestamp) AS rn"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()
    with session.tx() as tx:
        tx.execute("""
            UNWIND [['u1', 1, 10.0], ['u1', 2, 25.0], ['u1', 3, 5.0], ['u2', 1, 40.0]] AS p
            CREATE (:Purchase {userId: p[0], timestamp: p[1], amount: p[2]})
        """)
        tx.execute("""
            UNWIND [['ACME', 1, 100.0], ['ACME', 2, 104.0], ['ACME', 3, 101.0]] AS p
            CREATE (:Price {symbol: p[0], ts: p[1], value: p[2]})
        """)
        tx.commit()

    rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, ROW_NUMBER() OVER (PARTITION BY p.userId ORDER BY p.timestamp) AS rn"
    )
    print(rows)
    ```

## Example: LAG/LEAD for Change Tracking

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(
        "MATCH (p:Price) RETURN p.symbol, p.ts, p.value, LAG(p.value) OVER (PARTITION BY p.symbol ORDER BY p.ts) AS prev_value"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    rows = session.query(
        "MATCH (p:Price) RETURN p.symbol, p.ts, p.value, LAG(p.value) OVER (PARTITION BY p.symbol ORDER BY p.ts) AS prev_value"
    )
    print(rows)
    ```

## Example: Aggregate Window Function

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, SUM(p.amount) OVER (PARTITION BY p.userId ORDER BY p.timestamp) AS running_total"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, SUM(p.amount) OVER (PARTITION BY p.userId ORDER BY p.timestamp) AS running_total"
    )
    print(rows)
    ```

## Example: Partition Totals Without Ordering

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, COUNT(*) OVER (PARTITION BY p.userId) AS user_count"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    rows = session.query(
        "MATCH (p:Purchase) RETURN p.userId, p.amount, COUNT(*) OVER (PARTITION BY p.userId) AS user_count"
    )
    print(rows)
    ```

## Frames: Which Rows a Function Reads

The rows a function reads depend on the function and on `ORDER BY`. There is no frame clause: `ROWS BETWEEN` and `RANGE BETWEEN` are syntax errors.

| Function | With `ORDER BY` | Without |
|---|---|---|
| `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` | From the start of the partition to the current row, rows with an equal order key included: a running total | The whole partition |
| `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, `NTILE` | The whole partition | The whole partition |
| `LAG`, `LEAD` | The row the given number of places before or after | |

So `LAST_VALUE` returns the last value of the partition on every row, not the current one, and `NTH_VALUE` has a value on the first row already:

```python
rows = session.query("""
    UNWIND [1, 2, 3] AS x
    RETURN x,
           SUM(x) OVER (ORDER BY x) AS running,
           LAST_VALUE(x) OVER (ORDER BY x) AS last,
           NTH_VALUE(x, 2) OVER (ORDER BY x) AS second
""")
print([(r["x"], r["running"], r["last"], r["second"]) for r in rows])
# [(1, 1, 3, 2), (2, 3, 3, 2), (3, 6, 3, 2)]
```

For the value of the current row, use the expression itself; for a sum over the last few rows, add up `LAG`s.

## Use Cases

- Per-user ranking or top-N within partitions.
- Running totals and cumulative metrics.
- Sessionization or time-ordered analytics.

## When To Use

Use window functions when you need per-partition analytics within the same query result. The [Cypher guide](../guides/cypher-querying.md#window-functions) lists every function with its arguments.
