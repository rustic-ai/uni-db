# uni-db 6.0.0

**Tag:** `v6.0.0`, 2026-11-24. Changes since [5.3.0](RELEASE_NOTES_5.3.0.md).

Written afterwards from the commit history and the notes kept during development: this release was published
without notes of its own. The [7.0.0 notes](RELEASE_NOTES_7.0.0.md) list some of these changes a second time.

6.0.0 gives every store one writer at a time and makes stores on S3, GCS and Azure safe to use: each keeps all its
files under its own prefix, takes credentials, and can be backed up. Scalar indexes work on dates, times,
intervals, points and the keys of typed maps.

## Upgrading: what to check first

- **Take a copy of the store before the first open.** `BACKUP` of 5.x cannot be used for it: its result does not
  open as a store with the data.
- **A store has one writable handle at a time.** A second writable open waits a few seconds and fails with
  `UniError::StoreLocked` (`UniStoreLockedError`). Share one handle, or open the others read-only.
- **Remote stores under a prefix are refused** (`s3://bucket/prefix`). Earlier releases wrote their catalog,
  snapshot pointer and log to the bucket's root, so that two stores in one bucket overwrote each other. The error
  names the files; the steps are under "Stores written before 6.0" on the Storage & Cloud page of the website.
  Local stores and stores at a bucket's root open unchanged.
- **Azure locations are `az://container/path`.**
- **`remote_storage` is deprecated.** Use `cloud_storage`, `storage_option(s)` and `hybrid`.
- **An object store must support conditional writes.** One without them is refused, unless it is opened with
  `WriteLease::Unenforced`.

## Breaking changes

- **One writer per store** (#348). A local store is held by an OS lock on `writer.lock`, an object store by a lease
  that lapses 30 s after its last renewal. A handle that lost its lease stops writing with
  `UniError::WriterFenced`. Read-only handles write nothing: creating, dropping or tagging a fork and promoting
  through one fail with `ReadOnly`.
- **A hybrid store refuses a stale local log** with `UniError::StaleWal` (`UniStaleWalError`). A host that came back
  after another had taken over replayed its old commits over newer data. `set_aside_stale_wal()` moves the log away
  and opens the store.
- **`shutdown()` returns the error of a failed final flush**, which was only logged (#354). In Python it raises.
- **Scalar indexes that could not serve a query are refused**, with the index kind that fits: on lists, vectors,
  `DURATION`, whole `JSON` and whole `MAP` properties (#356). So is an index whose name another index holds, and an
  unknown key in the `OPTIONS` of a full-text, inverted or JSON full-text index.
- **Dropping a label or relationship type is refused** while data still carries it.
- **Dropping a tagged fork is refused** with `ForkTagged`; it left the fork half dropped. Untag first.
- **`a - b` on two dates or datetimes is the duration from `b` to `a`**; the sign was reversed.
- **`uni.fts.query` reads `AND`, `OR`, `NOT`, `-term`, quoted phrases and parentheses.** A blank query matches
  nothing; a malformed or all-negated one is an error.
- **`PromoteReport.vertices_skipped_no_uid` is removed**; it was always 0.

## Features

- **Object stores.** One set of options (environment, URI, typed configuration, raw options, in rising precedence)
  configures all access. Named AWS profiles work, single sign-on and assumed roles included. The command-line tool
  takes URIs in `--path`, and `--storage-option KEY=VALUE` (#349, #350).
- **`BACKUP` makes a store that opens**: tables, indexes, schema, rules, log and declared plugins, without forks. It
  copied no tables to an object store and still reported success, and a local backup did not open.
  `BACKUP TO .. WITH {..}` takes options for the destination.
- **A flush becomes visible all at once.** Each snapshot manifest names the version of every table, and reads see
  those versions. A crash in the middle of a flush leaves nothing half visible.
- **Scalar indexes on more types**, built on hidden key columns: `DATETIME`, `TIME`, `BTIC` with the `btic_*`
  predicates, the keys of a typed map (`ON (n.m.k)`), and points for `point.withinBBox` and `distance(..) < r`. An
  index of such a type that an earlier release recorded as failed is built at the next writable open.
- **Inverted indexes serve `ANY(x IN n.p WHERE x IN $list)`**, with `CREATE INVERTED INDEX .. OPTIONS
  {normalize, max_terms_per_doc}`. JSON full-text indexes are searched by `uni.fts.query` and speed up `CONTAINS`.
- **Window functions work in `WITH`**, over the groups of an aggregating clause too.

## Fixes

- **Storage:**
    - ids are never used again after a hybrid store lost its local directory;
    - a lost `latest` pointer is recovered from the newest manifest;
    - credentials of a closed database are no longer kept in the process;
    - a flush to a slow object store that makes progress is no longer given up, and checks only the tables it writes
      (#355);
    - an updated vertex keeps its `created_at`, and `updated_at()` is no longer earlier than `created_at()`;
    - compaction of a label with a JSON full-text or MUVERA index no longer hangs, and creating such an index no longer
      drops the label's other indexes until the next flush.
- **Schema:** a `DEFAULT` applies to new rows on every write path; `SHOW INDEXES` names every kind of index;
  `DROP INDEX IF EXISTS` succeeds when there is none.
- **Cypher and functions:** the clock is read once per statement; `pow` takes integers; `uni.bitwise.shiftLeft` and
  `shiftRight` can be called; `similar_to` scores sparse vectors and lists of vectors.
- **Search:** unflushed rows are read with the index's own analyzer; an updated vertex leaves its old terms in inverted
  and sparse indexes.
- **Locy:** `USE` finds registered modules, across a restart too; `DERIVE (NEW x:L {..})` stores the properties;
  `REQUIRE` in a recursive rule follows the direction of the aggregate; `CALIBRATE` passes features under their input
  names; programs read `$session.<key>`; `rules().remove()` is refused while another rule needs the rule.
- **Forks:** tags belong to one fork; the diff reports edited rows as `changed`; a promote no longer duplicates
  vertices that primary has not flushed; an unknown fork name is `ForkNotFound` and no longer creates one.
- **OGM:** `Vector[N] | None` is optional; `SparseVector[N]` is stored as a sparse vector; an edge can be created
  between nodes added in the same transaction; a rollback after a successful commit keeps the nodes.
- **Command line:** `uni import <name>` runs the importer it names.

## Security

- `url` 2.5.9 (RUSTSEC-2026-0592) and `parquet` 58.4.2 (RUSTSEC-2026-0595).
- Printing a `CloudStorageConfig` leaves out its secrets.
