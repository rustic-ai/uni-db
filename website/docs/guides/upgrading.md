# Upgrading

How to move a store to a new release. The steps are for a store in a local directory; [stores in an object store](#stores-in-an-object-store) have a section of their own.

You can skip releases: a store written by 5.x opens with the newest 7.0.x directly. Read what each release changed in between, because your **code** needs it. The [release notes](../release-notes.md) page links to them.

!!! warning "There is no way back without a backup"
    A writable open by any 7.0.x release changes the store so that 6.0.0 and older can no longer open it, even if you write nothing. They fail with ``missing field `lance_version` ``. Only a copy made before that open brings the old release back.

| The store was last written by | Before the upgrade | After the first open |
|---|---|---|
| 5.x | [Back up](#1-back-up) by copying the directory, [check the forks](#2-check-the-forks), read [what changed in 6.0](#from-5x) | [Apply your schema once](#4-apply-your-schema-once), [check the data](#5-check-the-data) |
| 6.x | Back up, check the forks | Apply your schema once, check the data |
| 7.0.x | Back up | [Check the data](#5-check-the-data) |

Install the new release in a new environment and keep the old one until you are sure: going back needs it. 7.0.0 and later need Python 3.12; on 3.10 and 3.11, `pip` keeps installing 6.0.0. For Rust the minimum is 1.97.

## 1. Back up

Close every handle to the store (`db.shutdown()`), then copy the whole directory:

<!-- doc-run: setup
import uni_db
old = uni_db.Uni.open("graph")
old.schema().label("Paper").property("title", "string").property_nullable("year", "int").done().apply()
s = old.session()
with s.tx() as tx:
    tx.execute("CREATE (:Paper {title: 'A', year: 2020}), (:Paper {title: 'B', year: 2021})")
    tx.commit()
fork = s.fork("draft").build()
with fork.tx() as tx:
    tx.execute("CREATE (:Paper {title: 'C', year: 2022})")
    tx.commit()
fork.flush()
del fork, s
old.shutdown()
-->
```python
import shutil

shutil.copytree("graph", "graph.before-upgrade", symlinks=True)
```

`cp -a graph graph.before-upgrade` does the same.

- **Do not use the `BACKUP` statement of 5.x.** It reports success, but the backup opens empty. From 6.0.0 on `BACKUP` makes a store you can open, but it leaves out the forks.
- **The forks of the copy read the files of the original.** A fork refers to its files by the path the store had. To go back, put the copy at the original path; see [Going back](#going-back).

## 2. Check the forks

Skip this step if the store has no forks. With the **new** release, before the first writable open:

```bash
uni fork check --path ./graph
```

```python
import uni_db

db = uni_db.UniBuilder.open("graph").read_only().build()
for fork in db.check_forks():
    print(fork.name, fork.state, [t.table for t in fork.tables if t.state != "sound"])
db.shutdown()
```

Neither changes the store; the old release can still open it afterwards. The command exits with 0 only if every fork is sound.

| State | What to do before you go on |
|---|---|
| `sound` | Nothing. |
| `at_risk` | Nothing, if you go on with step 3: the first writable open protects the files. This is the usual answer for a store made by 5.x or 6.x and opened by a relative path. Check again after step 3: every fork should be `sound`. |
| `damaged` | Files the fork needs are gone. Compaction in releases before 7.0.0 could delete them. Save what still reads, then drop the fork. |
| `moved`, `copied` | See [Moving a store that has forks](operations.md#moving-a-store-that-has-forks). |

## 3. Open the store once

Open it writable with the new release and close it again:

```python
db = uni_db.Uni.open("graph")
print(db.session().query("MATCH (n) RETURN count(n) AS nodes")[0]["nodes"])
db.shutdown()
```

The first writable open repairs the store before it serves, so it takes longer than later ones. It does the following:

- it replays commits that the old release had not flushed;
- it protects the files that forks read from being cleaned up;
- it builds vector indexes that releases before 7.0.0 recorded and never built;
- it takes nodes out of labels they have left, builds the inverted and sparse indexes again if the store ever had a fork, and registers nodes from old bulk loads.

Each repair logs one line at level `INFO`. The Python package prints no log; to see the lines, do the first open with the command-line tool of the new release:

```bash
RUST_LOG=uni_store=info uni query "RETURN 1" --path ./graph
```

A read-only open repairs nothing. If an older release writes to the store later, the next open does the repairs again.

A stored background job whose time has passed may run right after this open. Remove such jobs with the old release if you do not want that.

## 4. Apply your schema once

Releases before 7.0.0 recorded a `NOT NULL` declared over existing rows as an ordinary optional property. The new release cannot tell which ones were meant; the first open logs one warning with the candidates. Run the same schema code as always, once:

```python
db = uni_db.Uni.open("graph")
(
    db.schema()
    .label("Paper")
    .property("title", "string")
    .property_nullable("year", "int")
    .property("venue", "string")
    .done()
    .apply()
)
```

`.property()` and `.vector()` declare a **required** value, `.property_nullable()` an optional one. From here on every write is held to that, also an update of an old row that never had the value. Find those rows:

```python
session = db.session()
missing = session.query("MATCH (p:Paper) WHERE p.venue IS NULL RETURN count(p) AS n")[0]["n"]
print(missing, "papers have no venue")
```

Fill them now, or in each update with `SET p.year = 2024, p.venue = coalesce(p.venue, 'unknown')`:

```python
with session.tx() as tx:
    tx.execute("MATCH (p:Paper) WHERE p.venue IS NULL SET p.venue = 'unknown'")
    tx.commit()
```

If the value is really optional, change your schema code to `.property_nullable()`.

## 5. Check the data

Some wrong values were stored by earlier releases and look like any other value, so no release can repair them. What to look for depends on where you come from:

| From | What to check | Details |
|---|---|---|
| 6.x and older | Text loaded through `UNWIND`: `'123'` was stored as a number, `'true'` as a boolean | [Strings stored as other types](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md#strings-stored-as-other-types), with a query |
| 4.0.0 to 6.0.0 | Lists of about 1 KB or more stored from a `CALL { }` | [Lists returned by a subquery](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md#lists-returned-by-a-subquery) |
| 6.x and older | Labels whose names differ only in case, and duplicates under `UNIQUE` or `NODE KEY` | [Names that differ only in case](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md#names-that-differ-only-in-case) |
| 6.x and older | Labels whose properties were renamed or dropped: a renamed one can be unreadable until you rename it back and again | [Data loss and durability](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md#data-loss-and-durability) |
| 7.0.1 and older | Stored results of `uni.algo.pagerank`, `closeness`, `louvain` and others; values computed from path lengths or subqueries; relationships that a Locy `DERIVE` wrote | [Data written by earlier releases](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.2.md#data-written-by-earlier-releases), with queries |

Then run your application's tests against the upgraded store. From 6.x or older, read [what to check first](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_7.0.0.md#upgrading-what-to-check-first) in the 7.0.0 notes: most code that breaks, breaks on a point of that list.

```python
db.shutdown()
```

## Going back

Close every handle, move the upgraded store away and put the copy at the **original path**, so that its forks find their files:

```bash
mv graph graph.upgraded
cp -a graph.before-upgrade graph
```

Then open `graph` with the old release. What was written after the upgrade is only in `graph.upgraded`.

From 7.0.2 back to 7.0.1 no copy is needed: 7.0.1 opens a store that 7.0.2 has opened. What it writes there is not repaired until 7.0.2 opens the store again.

## What cannot be undone

- A writable open by 7.0.x, for releases before 7.0.0. Only the backup helps.
- A `DROP PROPERTY`. From 7.0.0 on it removes the stored values; before, it changed the schema only.
- A node that was changed or deleted by mistake through a label it had left. The first open corrects the labels, not such a write.

## From 5.x

6.0.0 changed how a store is opened. In addition to the steps above:

- **One writable handle per store.** A second one, in the same process or another, fails with `StoreLocked`. Open it with `read_only()`, or share one `Uni`. See [Concurrency](../features/storage-cloud.md#concurrency).
- **Remote stores under a prefix are refused** until their catalog is copied; the steps are under [Stores written before 6.0](../features/storage-cloud.md#stores-written-before-60).
- **Azure locations** are written `az://container/path`.
- **`remote_storage` is deprecated.** Use `cloud_storage`, `storage_options` and `hybrid`.

See the [6.0.0 notes](https://github.com/rustic-ai/uni-db/blob/main/docs/release_notes/RELEASE_NOTES_6.0.0.md) for the rest. Coming from 1.1 or older, some Python packages have other names; see [the change of the packages](https://github.com/rustic-ai/uni-db/blob/main/docs/migrations/0.9.0-wheel-matrix-collapse.md).

## Stores in an object store

The steps are the same, with two differences:

- **Back up** by copying every object under the store's prefix with your provider's tool, after a clean `shutdown()`. For a hybrid store, copy the local directory as well. From 6.0.0 on, `BACKUP TO 's3://bucket/backups/before-upgrade'` also works; it leaves out the forks.
- **Stop every writer first**, on every host. Upgrade read-only processes together with the writer: once the new release has opened the store, older ones cannot open it.

## Next Steps

- [Operations](operations.md): backups, disk space, monitoring.
- [Release notes](../release-notes.md): what each version changed.
