# Transactions & Consistency

Uni provides ACID transactions with Serializable Snapshot Isolation (SSI). Reads see a consistent snapshot, and writes are applied atomically on commit. Concurrent read-write transactions run optimistically: Uni detects conflicting write sets (including write skew) at commit time and aborts the loser with a serialization conflict instead of silently overwriting, so the committed history is always serializable.

## What It Provides

- Serializable Snapshot Isolation with optimistic concurrency control.
- Concurrent read-write transactions with write-skew prevention.
- `UniError::SerializationConflict` raised on a conflicting commit, with automatic abort + retry helpers.
- WAL-backed durability for committed changes.
- `CommitResult` type returned on successful commit with metadata.
- [Row locks](#row-locks-with-for-update) (`FOR UPDATE`) for hot rows.

## Example

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let tx = session.tx().await?;
    tx.execute("CREATE (:User {email: 'a@b.com'})").await?;
    tx.commit().await?;
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()
    tx = session.tx()
    tx.execute("CREATE (:User {email: 'a@b.com'})")
    tx.commit()
    ```

## When a Statement Fails

A statement that fails inside a transaction leaves the transaction unable to commit, also if you catch the error. `commit()` then raises `UniError::TransactionRollbackOnly` (Python `UniTransactionRollbackOnlyError`) and rolls it back. Begin a new one:

```python
db.schema().label("Account").property("id", "int64").property("balance", "int64").apply()

tx = session.tx()
tx.execute("CREATE (:Account {id: 1, balance: 100})")
try:
    tx.execute("CREATE (:Account {id: 2})")  # balance is required
except uni_db.UniConstraintError as error:
    print(error)
try:
    tx.commit()
except uni_db.UniTransactionRollbackOnlyError:
    print("rolled back")  # neither account is stored
```

Constraints are checked when a statement ends, on the rows it leaves: `CREATE (a:Account {id: 2}) SET a.balance = 0` is fine, although the node had no balance for a moment. See [Constraints](schema-indexing.md#constraints).

## Use Cases

- Multi-step writes that must commit atomically.
- Consistent reads during complex queries.
- Predictable concurrency without distributed locking — conflicting writers abort and retry (see [Retrying](#retrying-a-conflict)) instead of taking locks.

## When To Use

Use transactions for any workflow where partial writes are unacceptable or where multiple updates must be consistent.

## Concurrency, Conflicts, and Retries

SSI is on by default (`UniConfig.ssi_enabled = true`). Under SSI, concurrent read-write transactions execute against their own snapshot and are validated at commit. If two transactions write conflicting data (or create a write skew), one commits and the other aborts with `UniError::SerializationConflict`.

- **Retry helpers.** `transact_with_retry` runs a transaction body again when it fails with a retriable error, and `execute_with_retry` does so for one statement. In Rust they are methods of `Session`, in Python functions of the module `uni_db`. See [Retrying a Conflict](#retrying-a-conflict).
- **`ssi_enabled` toggle.** Setting `UniConfig.ssi_enabled = false` reverts to the last-write-wins (LWW) behavior without conflict validation, where concurrent writers silently overwrite each other rather than aborting. Only a vertex deleted while it [gets a relationship](../concepts/concurrency.md#deleting-a-vertex-while-it-gets-a-relationship) still aborts the later commit, as does a conflict with a bulk load. Leave it on unless you specifically need the old semantics.
- **`commit_timeout`.** `UniConfig.commit_timeout` (default 5s) bounds how long a commit waits for the writer's flush lock (another commit in progress) before failing with the retriable `CommitTimeout`. Once the lock is held, the commit's own work is not time-bounded.
- **Cancellation.** `Transaction::cancel()` cancels work already in flight in the transaction — `execute`, `query`, `apply`, and Locy evaluated against the transaction — which fails with `UniError::Cancelled` (`UniCancelledError` in Python). The transaction's token is a child of the session's token at the time the transaction was opened, so `Session::cancel()` cascades to the transactions already open on it. `Transaction::cancellation_token()` hands out a clone for an external timeout task. Unlike `Session::cancel()`, which cancels its token and installs a fresh one, `Transaction::cancel()` cancels the transaction's token in place and never replaces it, so a clone taken after the fact still reads cancelled.

## Retrying a Conflict

These errors mean that another transaction was in the way and a new attempt can succeed. `UniError::is_retriable()` is true for them, and Python has them as the tuple `uni_db.RETRIABLE_EXCEPTIONS`:

| Rust | Python | Cause |
|---|---|---|
| `SerializationConflict`, `TransactionConflict` | `UniTransactionConflictError` | Another transaction changed what this one read or wrote |
| `ConstraintConflict` | `UniConstraintConflictError` | Another transaction committed the same unique key |
| `CommitTimeout` | `UniCommitTimeoutError` | The commit waited longer than `commit_timeout` |
| `LockTimeout` | `UniLockTimeoutError` | A `FOR UPDATE` row lock was not free in time |
| `StoreRestored` | `UniStoreRestoredError` | A snapshot was restored meanwhile |

A plain `Timeout` of a statement and `TransactionExpired` are not in the list: the same work would run out of time again.

The helpers make up to 5 attempts and wait between them, 200 µs at first and doubling up to 50 ms, with a random part of half. Each attempt runs the body in a new transaction, so it must read again what it depends on, and must not have effects outside the database.

=== "Rust"
    ```rust
    use uni_db::{RetryOptions, Uni};

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    // Conflicting writers abort + retry transparently instead of locking.
    session
        .execute_with_retry("MATCH (c:Counter {id: 'x'}) SET c.n = c.n + 1")
        .await?;

    // Or wrap a multi-step transaction:
    session
        .transact_with_retry(RetryOptions::default(), |tx| {
            Box::pin(async move {
                tx.execute("MATCH (a:Account {id: 1}) SET a.balance = a.balance - 10").await?;
                tx.execute("MATCH (b:Account {id: 2}) SET b.balance = b.balance + 10").await?;
                Ok(())
            })
        })
        .await?;
    ```

=== "Python"
    ```python
    with session.tx() as tx:
        tx.execute("CREATE (:Account {id: 1, balance: 100}), (:Account {id: 2, balance: 0})")
        tx.execute("CREATE (:Counter {id: 'x', n: 0})")
        tx.commit()

    # One statement:
    uni_db.execute_with_retry(session, "MATCH (c:Counter {id: 'x'}) SET c.n = c.n + 1")

    # Several, as one transaction. The helper commits when the function returns.
    def transfer(tx):
        tx.execute("MATCH (a:Account {id: 1}) SET a.balance = a.balance - 10")
        tx.execute("MATCH (b:Account {id: 2}) SET b.balance = b.balance + 10")

    uni_db.transact_with_retry(session, transfer)
    ```

    `max_attempts`, `base_backoff`, `max_backoff` (seconds) and `jitter` are keyword arguments of both. For an `AsyncSession` there are `async_execute_with_retry` and `async_transact_with_retry`.

## Row Locks with `FOR UPDATE`

When many writers change the same few rows, most attempts conflict and the retries cost more than waiting would. `FOR UPDATE` after a `MATCH` locks the matched rows until the transaction ends, so the next writer waits for its turn and then reads the new value:

```python
with session.tx() as tx:
    tx.execute("MATCH (c:Counter {id: 'x'}) FOR UPDATE SET c.n = c.n + 1")
    tx.commit()
```

A lock that is not free in time fails with the retriable `LockTimeout`. With `ssi_enabled = false` the clause does nothing. See also [Concurrency](../concepts/concurrency.md#for-update-row-locks).

## Scratch transactions — throwaway write isolation

`Session::scratch()` opens a **write-isolated, transient** transaction for speculation you intend to throw away — a "what if I applied these writes?" that never touches durable state. It is the cheap sibling of a [fork](forks.md): a private L0 buffer layered over a pinned base with an in-memory id allocator, so it gives full **read-your-writes** (including edge traversal over what you just wrote) while its writes stay invisible to every other session.

Two properties make it disposable by design:

- **`commit()` is refused.** A scratch transaction cannot be committed — all of its writes are discarded when it drops. There is no way to accidentally persist speculation.
- **It never advances the global id allocator.** Because it allocates ids in-memory over a pinned snapshot, opening thousands of scratch transactions in a loop leaves the durable database — its versions, its id high-water mark — completely unmoved.

It costs about **~1 ms** (a pinned snapshot) versus roughly ~10 ms for a full Lance-branch fork, and does no branch / registry / WAL work. That makes thousands of speculative *open → write → read → discard* rollouts affordable — the intended use is per-iteration speculation in search, planning, and simulation loops.

Choose by what the rollout needs:

| Need | Use |
|---|---|
| Speculate with **writes**, then discard | `Session::scratch()` |
| **Read-only** snapshot rollout | `Session::pin_to_version(snapshot_id)` (in-memory pin, ~1 ms — no branch) |
| **Keep / promote** the result | A real [fork](forks.md) |
