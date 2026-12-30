# Operations

Running a store in production: what survives a crash, backup and restore, moving a store, disk space, limits and monitoring. Before you install a new release, read [Upgrading](upgrading.md); for permissions and credentials, [Security](security.md).

The examples use a store in the directory `store`:

```python
import uni_db

db = uni_db.Uni.open("store")
db.schema().label("Item").property("k", "int").done().apply()

session = db.session()
with session.tx() as tx:
    tx.execute("UNWIND range(1, 2000) AS i CREATE (:Item {k: i})")
    tx.commit()
```

## One writer

A store has one writable handle at a time, and any number of read-only ones. A second writable open fails with `StoreLocked` (`UniStoreLockedError`), which names the process and host that hold the store. So:

- **Share one `Uni` in a process**, and give each task its own session.
- **Run command-line tools that write while the application is stopped.** Reports can use a read-only handle beside it.
- **Close with `shutdown()`.** It flushes and gives the store back at once.
- **Use `Uni.open_existing(path)`** in jobs that must not create a store by mistake. `Uni.open` creates one where there is none.

After a crash nothing needs unlocking: the operating system frees a local store, and the lease on an object store lapses after about 35 seconds. See [Concurrency](../features/storage-cloud.md#concurrency).

## What survives a crash

A commit is written to the write-ahead log before `commit()` returns. On a local store the log file and its directory are synced to disk first, so a crash of the process or the machine keeps every commit that returned. The next writable open replays the log. An open transaction is lost.

| Setting | Effect on durability |
|---|---|
| Default | Every commit that returned survives. |
| `wal_enabled: False` | Commits since the last flush are lost in a crash. Only for data you can load again. |
| Hybrid store | A commit is on the local disk at once and in the object store after the next flush: every 5 seconds, or 10,000 changes, by default. Losing the local disk loses that window. |
| `Uni.temporary()`, `Uni.in_memory()` | Nothing survives the handle. |

If the log's last segment was cut off by the crash, the next writable open sets it aside and goes on. A damaged file is an error that names the file; restore a backup rather than delete it.

## Back up

```python
result = session.run("BACKUP TO 'backups/day1'")
print(result[0].to_dict())  # status, snapshot_id, objects and bytes
```

Or from the command line, while no other process has the store open for writing:

```bash
uni query "BACKUP TO 'backups/day1'" --path store
```

- **You can take it while the application writes.** The backup holds whole commits only: all that returned before the statement started, and perhaps some made while it ran.
- **It is a store of its own.** It has the tables, indexes, schema, Locy rules, declared plugins and snapshots.
- **Forks are not included.** To keep them, copy the directory of a closed store; see [Moving a store that has forks](#moving-a-store-that-has-forks) for what that copy needs.
- **The destination must be empty.** Use a new name each time. A second backup to the same place is refused.
- **It needs a writable handle** and `session.run`, not `session.query`.
- **It can go to an object store**: `BACKUP TO 's3://bucket/backups/day1'`. See [BACKUP](cypher-querying.md#backup) for the credentials it uses.
- **It copies everything**, each time, so allow as much space as the store takes. Delete old backups yourself.

An interrupted backup refuses to open and says so. Delete it and take another.

### Check the backup

A backup you have not opened is not one you can rely on. Open it read-only and count:

```python
backup = uni_db.UniBuilder.open("backups/day1").read_only().build()
print(backup.session().query("MATCH (n:Item) RETURN count(n) AS n")[0]["n"])
backup.shutdown()
```

### Restore a backup into service

Work on a copy, so that the backup stays as it is:

```python
import shutil

db.shutdown()
shutil.move("store", "store.broken")
shutil.copytree("backups/day1", "store")

db = uni_db.Uni.open("store")
session = db.session()
print(session.query("MATCH (n:Item) RETURN count(n) AS n")[0]["n"])
```

Delete `store.broken` once the restored store works. Commits made after the backup are not in it.

To go back to an earlier state **of the same store**, no backup is needed: create a named snapshot before a risky change and restore it. A snapshot lives inside the store and is lost with it, so it does not replace a backup. See [Snapshots & Time Travel](../features/snapshots-time-travel.md).

## Moving a store that has forks

A store without forks can be moved or copied freely while it is closed. A fork reads the files it inherited at the path the store had when the fork was made, so with forks:

1. Close every handle and move the directory:

    ```bash
    mv /srv/data/store /mnt/big/store
    ```

2. Leave a symbolic link at the old path, with an absolute target:

    ```bash
    ln -s /mnt/big/store /srv/data/store
    ```

3. Check the forks. The command exits with 0 only if every one is `sound`:

    ```bash
    uni fork check --path /mnt/big/store
    ```

Without the link the forks are reported as `moved`, and reading one fails with `ForkDamaged`; the primary graph reads as before. Adding the link later repairs that. In a container, mount the store at the path it has outside.

If you cannot keep the path, [promote](../features/forks.md#promote) what you need and drop the forks before the move. Copies made with a file tool have the same limit: their forks go on reading the files of the original.

## Disk space

An update writes new files, and old ones are removed only by compaction, which runs in the background. It keeps versions younger than 7 days, for readers and forks that may still use them. So a store that is updated often is larger than its data, and a compaction makes it larger at first.

To give space back now, shorten the time and compact twice. The second pass removes what the first one replaced:

```python
db.shutdown()
db = (
    uni_db.UniBuilder.open("store")
    .config({"compaction": {"version_retention": 0}})
    .build()
)
session = db.session()
session.run("CALL uni.admin.compact()")
session.run("CALL uni.admin.compact()")
```

Do this while no read-only handle is in use: it may still read a version that is removed.

What holds space after that:

- **Named snapshots** keep the files they need. List them with `db.list_snapshots()` and delete old ones with `db.delete_snapshot(id)`.
- **Forks** keep the files they inherited, and are not compacted themselves. Drop those you no longer need, or give them a [time to live](../features/forks.md#lifecycle-admin).
- **Backups** inside the same file system.

`VACUUM` flushes and folds changes; it does not remove old files.

## Limits

| Limit | Default | Setting |
|---|---|---|
| Time of one statement | 30 s | `query_timeout` |
| Time a commit waits for its turn | 5 s | `commit_timeout` |
| Memory of one query | 1 GiB | `max_query_memory` |
| Memory of one transaction | 1 GiB | `max_transaction_memory` |
| Unfolded flushes before writes are slowed, and then held | 16, 32 | `throttle.soft_limit`, `throttle.hard_limit` |
| Number of forks | none | `max_forks` |
| Storage caches | 1 GiB metadata, 6 GiB index | see [Performance Tuning](performance-tuning.md#cache-configuration) |

The caches are upper bounds, filled as data is read. On a small machine or in a container set them explicitly. A statement over a limit fails with an error that names it; the store stays usable. All settings are in [Configuration](../reference/configuration.md).

## Monitoring

`db.metrics()` returns the current figures of a handle:

```python
m = db.metrics()
print("commits", m.total_commits, "queries", m.total_queries)
print("unfolded flushes", m.l1_run_count, "writes held", m.writes_stalled)
print("log", m.wal_size_bytes, "bytes")
```

What to watch:

| Figure | Meaning |
|---|---|
| `writes_stalled`, `write_throttle_pressure` | Flushes come faster than compaction folds them. Writes are being slowed or held. |
| `l1_run_count` | Stays below 8 when compaction keeps up. |
| `l0_estimated_size_bytes`, `wal_size_bytes` | Changes not flushed yet. Growth without end means that flushes fail. |
| `uptime_secs`, `active_sessions` | Unexpected restarts, and sessions that are never closed. |

The state of compaction:

```python
status = session.query("CALL uni.admin.compactionStatus()")
print(status[0].to_dict())
```

A Rust application can also install a recorder for the [`metrics`](https://docs.rs/metrics) crate. Alert on `uni_flush_failures_total`, `uni_index_status_write_failures_total`, `uni_cdc_stream_halted_total` and `uni_write_stalled_total`; `uni_query_duration_seconds` and `uni_wal_flush_duration_seconds` show latency.

Failures of background work reach no caller, only the log. Log messages go through `tracing`: a Rust application installs a subscriber, and the command-line tool prints them as `RUST_LOG` says, for example `RUST_LOG=warn`. The Python package prints none, so watch `db.metrics()` there.

## Routine

- **Every day:** a backup to another disk or an object store, and one opened to check it.
- **After every deployment:** `db.metrics()`, and the log where you have one.
- **Every month:** `uni fork check`, old forks, old snapshots and old backups.
- **Before an upgrade:** [Upgrading](upgrading.md).

```python
db.shutdown()
```
