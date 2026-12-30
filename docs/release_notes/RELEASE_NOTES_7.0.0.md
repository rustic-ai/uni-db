# uni-db 7.0.0

Changes since [6.0.0](RELEASE_NOTES_6.0.0.md). Some entries were already part of 6.0.0, which was published without notes: the
sign of `a - b` on dates, indexes on more types, the inverted and JSON full-text prefilters, and window functions in `WITH`.

7.0.0 changes what happens to inputs that were accepted and then ignored. Many used to be parsed and
dropped: misspelled option keys, edge constraints, `NOT NULL` on edges or over existing
rows, Locy clauses and plugin manifest fields. They now take effect or fail with an error that names
them. Errors keep their type from where they are raised to the Rust or Python caller, and a read that
fails is an error instead of an empty answer. The release also fixes many cases of lost data and wrong
answers, two of which stored values that this release cannot repair. It closes gaps in authorization,
plugin permissions and the handling of untrusted input; see [Security](#security). Read the next section
before upgrading; most code that breaks, breaks there. In each section the changes that touch most users
come first.

## Upgrading: what to check first

- **Take a backup. There is no way back without one.** After any writable open by 7.0.0, even one that writes nothing, 6.0.0 and older cannot open the store (``missing field `lance_version` ``). See [Storage, sessions and configuration](#storage-sessions-and-configuration).
- **If a store has forks, run `uni fork check --path P` of 7.0.0 before the first writable open.** It changes nothing. Compaction in earlier releases could delete files that forks still read; see [Data loss and durability](#data-loss-and-durability).
- **A vector index that cannot be built is an error**, and cosine and dot searches can return different, correct rows. The first writable open builds vector indexes that earlier releases never built, so it can take longer once. See [Search and vector indexes](#search-and-vector-indexes).
- **`NOT NULL` is enforced on relationships and over existing rows.** A write that leaves a declared `NOT NULL` property without a value fails with `UniError::Constraint` (Python `UniConstraintError`), also on an edge type and also when the property was declared after rows existed. The schema builder's `.property(...)` declares `NOT NULL`. Declare optional properties with `.property_nullable(...)`, give them a `DEFAULT`, or supply the value.
- **Updating an old row can fail.** An update of a row stored before a `NOT NULL` declaration must supply the value in the same statement, for example `SET p.name = 'b', p.age = coalesce(p.age, 0)`.
- **Re-apply your schema once.** Earlier releases recorded a `NOT NULL` declared over existing rows as plain nullable. 7.0.0 cannot tell which properties those were; the first open logs one warning listing the candidates. Run the schema builder's `apply()` or `load_schema` again to record and enforce them.
- **Case matters in labels and relationship types.** `MATCH (n:paper)` no longer finds `Paper` vertices. Look for names that differ only in case, in your queries and in your stores. See [Names that differ only in case](#names-that-differ-only-in-case).
- **Cypher refuses what it used to guess.** Unknown functions, a wrong number of arguments, a number where a text function takes text, and a condition that is no boolean are errors. Text that looks like a date, a duration or JSON is text. Run your statements against a copy of the data, or through `EXPLAIN`, which reports what is refused at planning. See [Cypher](#cypher).
- **Catch the specific error class.** Constraint violations, refused options, policy denials and other typed errors that arrived as `UniError::Query` / `UniQueryError` now arrive as their own variant or class. `UniConstraintError` and `UniInvalidArgumentError` are not subclasses of `UniQueryError`; all of them are subclasses of `UniError`.
- **Unknown or mistyped options are errors.** Option maps of the search, algorithm and schema procedures, `CREATE INDEX ... OPTIONS`, `COPY ... WITH`, storage options, temporal and point constructor maps and the Python config dicts refuse keys they do not read. The error is usually `UniError::InvalidArgument` (`UniInvalidArgumentError`) and lists the accepted keys. Fix the spelling or remove the key.
- **`UNIQUE` and `NODE KEY` hold for every value type and on every path.** Keys that were dates, times, datetimes, bytes, lists, points or durations were accepted a second time once the first was flushed; edge keys were accepted again once compaction had merged the first edge. Both are refused now, so a load that passed can fail. Two keys collide exactly when Cypher's `=` holds: `1` and `1.0` do, and `0.0` and `-0.0`; `1` and `'1'`, `'a'` and `'A'`, and two Unicode forms of one text do not. `null` never collides under `UNIQUE`, nor does NaN or a list containing either; two rows with an explicit `null` could be refused. `NODE KEY` still requires a non-null value. Existing duplicates stay; find them before you rely on the constraint.
- **Check text that was loaded through `UNWIND`.** Every release up to 6.0.0 turned some strings into numbers, booleans or lists when a statement bound them to a variable: `UNWIND $codes AS c CREATE (:A {code: c})` stored `'123'` as `123`, `'true'` as `true` and `'1e5'` as `100000.0`, and dropped `'null'`. 7.0.0 stores the string, but it cannot repair what is already stored. See [Strings stored as other types](#strings-stored-as-other-types) for what was affected and a query that finds such values.
- **Python 3.12 is the oldest version supported.** On 3.10 and 3.11, `pip` keeps installing 6.0.0. Upgrade Python first.
- **Python: cursors return `Row`, and dates and durations come back exactly.** Code that takes durations with months must handle `uni_db.CalendarDuration`; `duration('P1M')` was `timedelta(days=30)`. See [Python bindings](#python-bindings).
- **A transaction is held to every statement in it.** A prepared statement, Locy program or write cursor that fails after writing, or is dropped part way, makes the transaction rollback-only, and one run after the transaction ended is an error. Code that ignored such a failure and committed now gets `UniError::TransactionRollbackOnly`. The same holds for a bulk load whose insert failed part way (`UniError::BulkLoadFailed`).
- **Retry the new conflicts.** Deleting a vertex while another transaction relates it, a bulk load beside a transaction on one key or vertex, and statements that run during a snapshot restore or a property rename fail with retriable errors (`SerializationConflict`, `ConstraintConflict`, `StoreRestored`). Both sides used to succeed, sometimes with a wrong result. See [Transactions](#transactions).
- **Check labels and relationship types whose properties you renamed or dropped.** Releases up to 6.0.0 changed the schema only. A flushed label is unreadable after a rename (`column types must match schema types`): rename the property back to its first name, which repairs it, and then rename it again. That is refused, with the number of rows, when rows written since the rename carry the property under both names. Values a drop left behind are not told apart from other undeclared values and stay; remove them with `SET n.x = null` if you do not want them. See [Data loss and durability](#data-loss-and-durability).
- **Pass ids, not node objects.** A statement that took a node, or a map with `_vid`, as a parameter and wrote to it is refused. See [Cypher](#cypher).
- **Multi-property scalar indexes are refused.** `CREATE INDEX ... ON (n.a, n.b)` fails. Such an index never built and never served a query. Declare one index per property.
- **`uni.search` with a precomputed vector.** A `query_text` that nothing reads is refused. Pass `null` as the text, or configure a full-text arm.
- **Check lists that were stored from a subquery.** Releases 4.0.0 to 6.0.0 stored a wrong value in place of a list of about 1 KB or more that `CALL { }` returned from `collect()` (#372). The list was never stored and cannot be recovered. See [Lists returned by a subquery](#lists-returned-by-a-subquery).
- **Counts over `JSON` and undeclared properties can drop.** A null counted as a value once it was flushed, in every release up to 6.0.0. See [Values and types](#values-and-types).
- **`SET n:Label` holds the vertex to the label's constraints**: `UNIQUE`, `NODE KEY`, `EXISTS`, `CHECK` and `NOT NULL`. It checked nothing. Set the properties the label requires in the same `SET` clause or before it. Since [7.0.1](RELEASE_NOTES_7.0.1.md) constraints are checked when the statement ends, so a later clause of the statement can set them too.
- **Constraint messages name the constraint, the value and the holder**, in one wording on every path. Match on `UniError::Constraint`, not on the text.
- **uni-pydantic declares and enforces more.** `sync_schema()` raises on failure, `unique=True` is a real constraint, stored rows that do not fit their model raise, and `commit()` is one transaction.
- **Bulk loads fill auto-embedded columns.** Loading into a label with an `embedding` index config needs an embedding runtime, or a vector in every row.
- **Storage failures surface.** Opens, snapshot listings, fork creation, promotes, commits and queries that used to go on with an empty answer when a read failed now return the error. Retry once the store answers.
- **Review your `AuthzPolicy`.** Schema statements other than plain index, label and constraint ones, `BACKUP`, `COPY` and `VACUUM` used to be authorized as `write`. They now need `schema` or `dbms`, so a principal that only has `write` is refused. Grant the verb to principals that need it. See [Security](#security).
- **`uni.periodic.iterate` runs its driver query.** The mutating query now runs once per batch of driver rows, with the driver's columns bound as variables; it used to run once. Use `uni.periodic.submit` for a single write.
- **Plugins are checked at install.** Native plugins with a wrong ABI range, a missing dependency, a duplicate id or a manifest that disagrees with what they register are refused, and values that do not fit a declared type exactly are errors instead of being truncated.
- **Give long-running plugins more time.** A call into a Python, Rhai, WASM or Extism plugin is stopped after 30 seconds unless the load sets another limit. See [Plugins](#plugins).
- **Plugin functions and aggregates in Rhai and Python no longer see nulls** unless they declare `null_handling` as `user_handled`, and a call with the wrong number of arguments is refused. See [Plugins](#plugins).
- **Rewrite plugin grants and manifests.** `Network` and `Filesystem` patterns have a new, stricter syntax, an empty list no longer means everything, and quotas the host grants bind every plugin; see [Plugins](#plugins).
- **Decode a trigger's `old_value` with the CypherValue codec.** It was JSON. See [Plugins](#plugins).
- **Very deep statements are refused.** The limits are 2,500 clauses and 4,096 chained operators; see [Cypher](#cypher).
- **Rust 1.97 is the minimum** (it was 1.96).

## Breaking changes

### Cypher

- **Labels and relationship types are matched exactly**, on every route: Cypher, Locy, DDL, `COPY`, bulk loads, search and algorithm procedures, forks, promote and authorization policies. Some routes ignored case. `MERGE (:person {...})` no longer matches a `Person` vertex; it creates a `person` one. A read that names an unknown spelling of a known name gets a warning (`QueryWarning::NameInOtherCase`, Python code `name_in_other_case`), and an error about an unknown name asks "did you mean `Paper`?". See [Names that differ only in case](#names-that-differ-only-in-case).
- **Unknown functions are refused before the statement runs**, with `SyntaxError: UnknownFunction` (`UniError::Parse`, `UniParseError`), everywhere: projections, `CREATE` / `MERGE` / `SET` values, `FOREACH` lists and `CALL` arguments. A query over no rows used to succeed. Fix the name or register the function.
- **A built-in function refuses arguments it does not take**, with `SyntaxError: InvalidNumberOfArguments`: `toUpper(s, 'b')`, `trim(s, 'x')`, `abs(n, 1)`. The extra ones were ignored. Remove them.
- **A condition has to be a boolean or null.** `'true' AND x`, `NOT 1`, `CASE WHEN 'yes' THEN ..` and `[x IN xs WHERE x.name]` are type errors; the texts `'true'` and `'false'` counted as booleans, and other values as false or null, or dropped the row in a statement that writes or calls a procedure (`WHERE n.name`). Write the comparison you mean, or `toBoolean(x)`. The error is raised for a row that has such a value.
- **Text functions take text.** `trim(5)`, `toUpper(n.year)` or `replace(1, '1', '2')` is an error; some plans turned the number into text first. Write `toUpper(toString(n.year))`.
- **Text that looks like a date or a duration is text** (#378). `'2020-01-01' + 'P1D'` is `'2020-01-01P1D'`, `date('2020-01-01') + 'P1D'` joins two texts as well, `'P1D' * 2` and `'2020-01-02' - '2020-01-01'` are errors, and `'10' < '9'` is true, as is `'P30D' < 'P4D'`. Ordering, `min` and `max` follow. Convert first: `date('2020-01-01') + duration('P1D')`. One exception: `datetime()` and `localdatetime()` return a datetime outside 1677 to 2262 as text, so any text that spells such a datetime, your own included, is ordered against such text and datetimes of its type (`<`, `ORDER BY`), moved by a duration and subtracted as that datetime; `=` compares the characters. `'1600-01-01T00:00Z'` is one; `'1600-01-01'`, with no time, is text.
- **A string that looks like JSON is a string everywhere.** `UNWIND ['1', 2] AS x RETURN x` returned the integer 1 and `reverse('[1,2]')` the list `[2, 1]`; they return `'1'` and `']2,1['`. Text that starts with `{`, `[` or `"` is no longer read as a map, list or unquoted string by functions, comparisons, `ORDER BY` or `DISTINCT`. Pass a list or a map where you mean one. See [Strings stored as other types](#strings-stored-as-other-types).
- **Functions that openCypher and the documentation do not have are unknown.** `md5()`, `repeat()`, `concat()`, `date_trunc()`, `array_append()` and others worked in a `RETURN` or a `WHERE`, and nowhere else. Register a function of your own, or declare one with `uni.plugin.declareFunction`.
- **Equal values are equal everywhere**, as openCypher defines it, whether they are stored, computed, flushed or in a statement that writes. What answers differently:
  - A `datetime` or `time` with an offset is equal to the same instant with another, also inside a list or a map. `DISTINCT`, grouping, `UNION`, `PARTITION BY` and `count(DISTINCT x)` return one row for the two, with the first one seen, where they returned one for each.
  - A node or a relationship is one value whatever its row read of it, and a path is its nodes and relationships in order. `UNWIND [1, 2] AS i MATCH (n {id: 7}) SET n.v = i WITH DISTINCT n` returned the node twice, as it was after each update. Of the rows that are now one, the first is kept.
  - `null` in a list or a map makes `=` null instead of true or false: `[null] = [null]`. `[null, 1] < [null, 2]` is null.
  - A `CASE x WHEN y` and `IN` compare lists and maps by their values: `CASE [1, 2] WHEN [1.0, 2]` matches.
  - Maps compare with `<`, and two equal durations satisfy `<=` and `>=`. Both gave null.
  - A date is not equal to its text, and does not compare with it. Some plans read the text as a date. Write `date('2020-01-01')`.
  - An undeclared property that is no number is not equal to one: false, where it was null.
- **`RETURN` or `WITH DISTINCT ... ORDER BY` a value that is not projected is refused** with `UndefinedVariable`. Project the value you sort by.
- **Temporal constructor maps refuse keys they do not read, wrong types and incomplete combinations**: `date({year: 2020, mnth: 3})`, `date({year: 2020, day: 5})`, `time({hour: 1, second: 5})`, or two date forms in one map. The error is `InvalidArgument`. Supply the larger components and one date form.
- **`ORDER BY` after an aggregation reads only aliases, grouping keys and aggregates.** `MATCH (n) RETURN n.g AS g, count(*) ORDER BY n.i` failed with a schema error, or gave an arbitrary order in a statement that calls an administrative procedure. It is refused with `SyntaxError: UndefinedVariable`, for `WITH` too. Sort by an aggregate, such as `min(n.i)`, that the clause also returns.
- **Only a vertex or relationship of the graph can be written to.** `SET`, `REMOVE`, `DELETE` and the endpoints of `CREATE` and `MERGE` refuse a map, an id and a parameter with a type error, also a map with `_vid` and `_labels` and a node object passed back as a parameter. Match the element first: `MATCH (n:Doc) WHERE id(n) = $id SET n.t = 'x'`.
- **The items of one `SET` read the values from before the clause.** In `SET n.a = 1, n.b = n.a`, `n.b` gets the old `n.a`. A map item (`n += {..}` or `n = {..}`) is seen by the items after it. To read a new value, write a second `SET`.
- **A `CREATE` or `MERGE` whose endpoint is null is refused** with a type error, also when the null comes from an `OPTIONAL MATCH` that found nothing. `OPTIONAL MATCH (a:A {k: 1}) CREATE (a)-[:T]->(:B)` used to create an empty node in place of `a`. Leave such rows out: `WITH a WHERE a IS NOT NULL CREATE ...`.
- **`length()` and `size()` of a map are errors**; they counted the keys. Use `size(keys(m))`. `nodes()` and `relationships()` take a path only, and no longer a map that has the keys of one. `length()` still takes a path, a text or a list.
- **`min`, `max` and the `ORDER BY` of a window order all values as `ORDER BY` does**, in statements that write or call a procedure too: maps, lists, text, booleans, dates, numbers. A window took the encoded bytes of an undeclared property, so negative numbers came after positive ones.
- **`left()`, `right()` and `substring()` refuse a negative or null count, length or start**, unless the text is null, which gives null. `left('abc', -1)` gave `'ab'`.
- **A returned variable written in backticks names its column without them.** ``RETURN `my var` `` gave the column `` `my var` ``, and in a `CALL { }` the variable was not known under its name outside. Read the column as `my var`.
- **`a - b` on two dates or two datetimes is the duration from `b` to `a`**, `duration.between(b, a)`; the sign was reversed.
- **The schema procedures return lists.** `properties` of `uni.schema.indexes` and `uni.schema.constraints`, and `sourceLabels` / `targetLabels` of `uni.schema.edgeTypes`, are lists of strings; they were the lists' JSON text. Drop any JSON parsing of them. `row_json` of a declared procedure is still text.
- **A `datetime` or `localdatetime` a declared property cannot hold is refused when it is written.** A `DATETIME` or `TIMESTAMP` property ranges from 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z. A value outside committed and was lost: a nullable property read NULL, and a required one failed the flush and could leave its label unreadable after a reopen. Every write, a `DEFAULT`, `COPY`, promote and a declaration over existing values now give a type error naming the property, the value and the range. An undeclared property still keeps such a value as text. `DATE` holds any year. A datetime outside the range compares with one inside by their instants (`<`, `>` and the like); it gave NULL. A store with such a commit in its write-ahead log opens, with NULL in place of the value and a warning in the log (`uni_wal_replay_datetimes_nulled_total` counts them).
- **`datetime.fromepoch()` and `datetime.fromepochmillis()` outside that range return the instant as text**, as `datetime()` does; they returned 1970-01-01.
- **The temporal functions read one set of forms and refuse the rest.** An offset that contradicts the zone beside it (`2020-07-01T12:00+05:00[Europe/Paris]`), a leap second, text after the value, a local time its zone skips, and a duration with a designator and no part (`P`, `P1DT`) are errors; some of them were read as another value. `datetime('12:00')` has no date and is an error, not today. `duration(1.5)` is an error; it was read as microseconds.
- **Durations and dates out of range are errors.** A duration whose months or days exceed 32 bits, or a date shifted out of range, panicked or gave the wrong date. So are a sum, product or quotient of durations out of range and a duration divided by zero; they wrapped or were clamped.
- **Integer overflow is an error in `abs(x)`, `-x` and `x / -1` too**, for the smallest integer; it wrapped around or panicked.
- **A null list on the right of `IN` gives null** on every route, and `lpad()` and `rpad()` refuse a negative length and one that is no integer.
- **`YIELD` of a name the procedure does not declare is a syntax error**; it returned a NULL column. The search procedures still accept any name for the node.
- **`exists()` takes a property only.** `exists(n.prop)` now works and means `n.prop IS NOT NULL`; any other argument is a parse error. Write `EXISTS { (a)-->(b) }` for a pattern.
- **A pattern variable already bound to something else is an error** where the type is known (`UNWIND ['x'] AS n MATCH (n)`: `VariableTypeConflict`), and one bound to `null` matches nothing. Both matched as if the variable were free.
- **A relationship variable used twice in one `MATCH` is an error**, also when an earlier clause bound it.
- **A node, relationship or path passed as a parameter is a map of its fields.** `$n.name` and `$n._vid` read as before; `labels($n)`, `id($n)` and a pattern do not take it.
- **A loop body beside an aggregate may read only grouping keys**, and the names bound inside the expression. `MATCH (n) RETURN size([x IN collect(n.i) WHERE x > n.i]), n.g` failed with a schema error, or answered `0` in a statement that calls an administrative procedure. It is refused with `SyntaxError: AmbiguousAggregationExpression`, as are a `reduce`, a quantifier and a pattern comprehension that do the same, in `ORDER BY` too. Make `n.i` a grouping key, or compute the value in a `WITH` before. A body in `ORDER BY` can now read an alias of the clause.
- **A window function where none can be computed is refused before the statement runs**, with `SyntaxError: InvalidWindowFunction`: outside `RETURN` and `WITH`, in `WHERE`, `SKIP` or `LIMIT`, inside an aggregate or another window, and in the body of a comprehension. Compute it in a `WITH` and use its alias. The offset and default of `lag()` and `lead()`, the count of `ntile()` and the position of `nth_value()` cannot differ between rows (`NonConstantExpression`).
- **The arguments of a window function are checked like all others.** `sum(n.i + 1) OVER ()` past the largest integer is an error, where it wrapped around. The offset of `lag()` and `lead()` must be a non-negative integer.
- **`SKIP` and `LIMIT` compute as every other expression does**: `LIMIT 7 / 2` is 3, and `LIMIT 1 % 0` an error.
- **`count()` needs an argument.** Write `count(*)`.
- **A missing `$k` in `LIMIT $k` or `SKIP $k` is `UniError::ParameterMissing`** (`UniParameterMissingError`), as for any other parameter; it was a syntax error.
- **`PROFILE` reports unmeasured values as `None`.** `actual_rows` and `time_ms` are optional, and `time_ms` is the operator's own compute time without its children's or, for a write, the time it waited. In Python the two keys may be `None`. A full sort (one without `LIMIT`) and hash, cross and nested-loop joins have no `time_ms`, because the measured figure is known to be wrong. Handle `None`; it used to read as 0.
- **`EXPLAIN` refuses what running refuses at planning**, such as an unknown function or an argument type a plugin never accepts. It now builds the physical plan, though the printed plan is still the logical one.
- **`COPY ... WITH` refuses** unknown keys, CSV options on Parquet, `src_col` / `dst_col` where they mean nothing, a string `header`, and a delimiter of more than one character. Nothing is read or written.
- **`COPY ... FROM` refuses a file with a column of a reserved name** (`_score`, `_uid`, `__key_x`) with `UniError::InvalidIdentifier`; it left the column out without a word. The columns an export writes (`_vid`; `_eid`, `_src`, `_dst` for relationships) and the ones `src_col` and `dst_col` name are accepted as before. Rename or remove the column.
- **`BACKUP TO <local path> WITH {..}` is refused**; the options were dropped. Remove them.
- **`uni.periodic.iterate`** yields integer `batches` and `total`, and refuses unknown options, a non-positive `batchSize`, `parallel: true`, options that are not a JSON object, and a driver query that writes. A failing batch stops the run and earlier batches stay committed. A driver column of nodes or relationships is matched again by id in each batch, so it has what is stored by then and is null when the element is gone; return elements as columns, since nothing can write to one inside a list or map. A typed error is returned as the statement's own; the batch number and committed count are then in the log.
- **Large `range()` results need the budget for them.** An element counts as 32 bytes against `max_query_memory`, so `range(1, 40000000)` needs more than the default of 1 GiB. Raise the limit, or `UNWIND` the range, which builds no list.
- **Statements deeper than 2,500 clauses or 4,096 chained operators are refused** with a syntax error (`UniError::Parse`). Pattern hops and MATCH paths count as clauses, a UNION branch as two; list items and `CREATE` do not count. Statements near these sizes used to overflow the stack (#374). Replace a long `OR` chain with `IN $list`, and split a long statement.
- **A colon in a quoted label is part of its name.** ``MATCH (n:`A:B`)`` read the vertices that have the labels `A` and `B`, and none labelled `A:B`; ``MATCH (n:``)`` read every vertex. Each matches the label of that name only. Write `(n:A:B)` for vertices that have both labels.
- **A subquery that fails inside a write clause is an error.** `CREATE (:A {v: EXISTS { ... }})` stored `false` when the subquery could not be planned or run. The statement fails with the subquery's error now.
- **`n IN ['7']` no longer matches the node with the id 7** in statements that write. `n IN [7]` does, on every route.
- **`point()` refuses** unknown keys, `height`, mixed coordinate forms, and a `crs` or `srid` that does not name the system the coordinates build.
- **A point of another coordinate system than its property is refused** (`InvalidPropertyType`). A 3-D point in a `POINT` property lost its `z` at the flush, and a cartesian point in a `GEOPOINT` property became `null`. Declare `POINT3D`, or `CypherValue` for points of several systems. Rows already stored read as before.
- **`Session::query` refuses a write inside `FOREACH`**, as it refuses any other write. Use a transaction.
- **`f(DISTINCT x)` on a scalar function, `REMOVE n:A|B`, and `WHERE` inside a `CREATE` or `MERGE` pattern are refused**; each was ignored or misread.
- **A variable may be named like a property of another one**: `` `a.id` `` beside `a`, as in ``WITH a, 5 AS `a.id` ``. Both were the column `a.id`, and one silently had the value of the other. A `RETURN` of both needs an alias: ``RETURN a.id, `a.id` `` would have two columns of one name and is refused (`ColumnNameConflict`), as is ``RETURN a.id, 5 AS `a.id` ``. In a Locy rule such a pair is refused with a `VariableTypeConflict`; choose another name there.
- **Column names that contain `._` are reserved**, as in ``RETURN 1 AS `n._vid` ``. Choose another name. Property names are not: a property `` `a._vid` `` could be read as the id of an element, so that an `OPTIONAL MATCH` lost a match or a list in it came back as something else. It is now a property like any other, on every route, also where it is already stored. It still cannot be declared, since a declared name has no dot.
- **Every write to a catalog (virtual) node or edge, or to one made by `uni.create.vNode` or `vEdge`, is an error.** `SET n = map`, `SET n += map`, `REMOVE n.p` and `DELETE` could be accepted, and had no effect. So could a `CREATE` or `MERGE` of a relationship to such a node, and a write that names a label or edge type a plugin serves (a catalog, or for a label a replacement scan) before any query has read it. No route takes such a name any more, whatever `set_replacement_scans` is: Cypher (also in a `FOREACH` or `CALL` body, and for `SET n:Label`, also when it matches no row), the bulk inserts, the bulk writer and the appender, `COPY FROM`, fork promote, Locy `DERIVE` and `Transaction::apply`, and every declaration (Cypher DDL, `uni.schema.*`, the schema builders, a schema file). The error is `UniError::InvalidArgument` (`UniInvalidArgumentError` in Python). The reverse is refused, too: registering a catalog that resolves a label or edge type the database, or an open fork of it, declares fails with `PluginError::NameDeclared`. Rename one of the two. A cached or prepared statement is planned again, and a prepared Locy program compiled again, once a plugin is registered or removed; it used to go on writing to, and reading from, the graph under a name that had become a catalog's.
- **A table of a plugin catalog cannot have a column with `._` in its name**, as it cannot have one that starts with `_`.
- **Whitespace in the first hop of a pattern expression is accepted, as in `MATCH`.** `WHERE (a: Person)-->(b)` and `WHERE (a)-[r: T]->(b)` were syntax errors. `(a: Person)--(b)` was read as a subtraction and is now the pattern, so in `RETURN` it is refused like any other pattern expression there.
- **`VALID_AT` binds before `AND`, `OR` and `XOR`.** `e VALID_AT t AND x` is `(e VALID_AT t) AND x`; it was read as `e VALID_AT (t AND x)`. To pass a boolean expression as the time, put it in parentheses.
- **A variable-length pattern over a declared type with a lower bound above 65,534 hops is refused.** An upper bound above it is lowered to 65,534, with a warning if that cut off paths; such bounds used to wrap around and give wrong rows.
- **`uni.math.round(x, precision)` refuses a fractional `precision`**; it was truncated.

### Schema and constraints

- **Edge `NOT NULL` is enforced** on every write path: Cypher, `COPY FROM`, `bulk_insert_edges`, the bulk writer (with `validate_constraints` on, the default), forks and promote. It was recorded and ignored, and the next flush failed. Supply the value or declare the property nullable.
- **`NOT NULL` over existing rows is enforced on new writes**, on labels and edge types. The existing rows keep reading `null`. Introspection (`PropertyInfo.nullable`, `uni.schema.labelInfo`) reports `nullable = false` for such a property.
- **Constraint violations are `UniError::Constraint`** (`UniConstraintError`) on every path, Cypher included. Code that matched `UniError::Query` must change.
- **Declaring a constraint checks existing rows**, flushed and unflushed, however it is declared. A violated declaration is refused, names a violating row and records nothing. Fix the rows, then declare.
- **Multi-property scalar indexes are refused.** One recorded by an older catalog loads as `FAILED` and is not retried. Declare one index per property.
- **A transaction open while a constraint or `NOT NULL` is declared is held to it at commit.** Its commit can now fail with `UniError::Constraint`.
- **Declaring a property first stored nullable as `NOT NULL` now takes effect**; it was a silent no-op. The reverse, re-declaring a required property nullable, is refused; use a new property name.
- **Edge `EXISTS` and `CHECK` constraints are enforced** on every write path, and the bulk writer enforces edge `UNIQUE` and `NODE KEY`. Writes that break them fail. Fix the data or drop the constraint.
- **Constraints that cannot be enforced are refused**: on an undeclared label, edge type or property, and a `CHECK` other than `property <op> literal`. Declare the target first; split a compound `CHECK`.
- **`CHECK` compares NaN as a query does**: only `<>` holds, so `CHECK (x >= 5)` refuses NaN. NaN used to count as equal to every number and passed `>=`, `<=` and `=`. Write `null` for a missing number, or drop the constraint. Stored rows are not checked again. `<`, `<=`, `>` and `>=` now work on booleans.
- **`ALTER ... RENAME PROPERTY` and `DROP PROPERTY` change the rows, and can be refused.** They return `UniError::PropertyChangeBlocked` (`UniPropertyChangeBlockedError`), naming what is in the way, while an index, constraint or generated column uses the property, while the database has a fork, while a node with the label has another label that declares the property, while a row has a value under the new name, or while the transaction itself has changed the labels of such a node. Drop or change those first. A label and a relationship type with the same name share their properties, so a change of either changes the rows of both. They rewrite the rows of the label or type, and end every other statement, transaction and bulk load that began before with `UniError::StoreRestored`, which is retriable. A statement that times out or is canceled after it began to change the rows does not stop the change, which ends in the background: check the schema before you run it again. The time it takes grows with the rows of the label or type.
- **`DROP LABEL` and `DROP EDGE TYPE` are refused while data carries them**; the error gives the count. Delete the rows first.
- **Scalar indexes no predicate could use are refused** with the index kind that fits: lists, vectors, whole `JSON` or `MAP` columns and `DURATION`.
- **An index name names one index, of whatever kind.** Declaring an index under a name another index holds, on another label, property or of another kind, is refused; it used to replace that index in the catalog. Names made up for you count too: `fts_A_B_c` belongs to `A(B_c)` and to `A_B(c)`. Drop the other index first, or give one a name of its own. Declaring the same index again is still fine.
- **Indexes are checked before anything is recorded.** `SchemaBuilder::apply`, `uni.schema.createIndex` and `createLabel` refuse the whole call (`UniError::Schema`) for a vector index on a property that is not `VECTOR(N)`, a metric or algorithm with no index, `sub_vectors` that do not divide the dimension, or an invalid analyzer. The labels used to stay declared and the index read `ONLINE` with nothing built.
- **A vector needs a dimension.** `uni.schema.createLabel` refuses a `VECTOR` without `N` or with 0, and so does a vector index over such a property. An index stored with dimension 0 does not rebuild until the property is declared with one.
- **Partial indexes (`CREATE INDEX ... WHERE`) are refused**; a full index used to be built. Drop the `WHERE`.
- **Scalar index `OPTIONS` are read.** `type` takes `btree`, `hash`, `bitmap` or `label_list`; any other key or value is refused. Every index used to be a BTree whatever the options said.
- **Schema procedure config maps refuse unknown keys** at any depth, options of another index type, and `dimensions` on a vector index (the property type gives it).
- **Constraint names.** An unnamed constraint is named after its rule (`Person_email_unique`, `..._node_key`, `..._exists`, `..._check`) instead of `auto_constraint` or `Person_unique_email`. Stored names are kept. `IF NOT EXISTS` and `IF EXISTS` are honoured; re-declaring a rule in Cypher without `IF NOT EXISTS` is an error.
- **`UNIQUE` in `CREATE EDGE TYPE` and `ALTER ... ADD PROPERTY` declares the constraint**; it was dropped.
- **`bulk_insert_vertices_labeled` checks every label's constraints**, not only the first label's. Supply the values each label requires.
- **`UniBuilder::schema_file` is applied at `build()`**; it was never read. The build fails when the file is unreadable, a declaration is refused or the handle is read-only.
- **`load_schema` and `schema_file` refuse unknown JSON keys**, naming the path. Errors, an unreadable file included, are `UniError::InvalidArgument`.
- **DDL on a forked session is refused.** Cypher and index DDL there wrote the fork's view over primary's catalog. Declare indexes and constraints on primary; add fork-local labels with `Session::fork_schema()`.
- **`_gen_...`, `__fde_...`, `__key_...` and `__jfts_...` are refused as property names on every write**, also when an index of the label has a column of that name (`UniError::InvalidIdentifier`). The engine computes these columns. A value given for one of the first two replaced the computed one, and one given for the others was never read. Leave the name out of the write. Rows that hold such columns are read and updated as before, and the next write of a row computes them again. An update drops a value stored under such a name that no index has. `SET m = n` copies what `properties(n)` shows, which never included them.
- **An expression index is refused when its expression cannot be stored exactly**, for example one that holds a subquery. Its text used to be stored changed, and later writes failed or indexed another value.
- **The column of an expression index follows its properties on every write route.** `REMOVE` of the property left the old value, and a bulk insert, the bulk writer, the appender, `COPY ... FROM`, a promoted fork and `SET n:Label` computed none. A value that does not fit the column, which holds text, is now refused on these routes as it was by `CREATE`. Queries were and are correct, because they compute the expression; none reads the index yet, so it costs writes and saves nothing. Rows older than the index get their value when they are next written.
- **Expression indexes that differ only in the case of quoted text have a column each**, such as `replace(n.s, 'a(', '')` and `replace(n.s, 'A(', '')`. They shared the column of the first. Indexes of a 6.x database keep their columns, and repeating their declaration changes nothing. To give the second of two such indexes its own column, drop it and create it again; until then, repeating its declaration under the same name is refused, except with `IF NOT EXISTS`.
- **The variable in an index's `ON (...)` must be the `FOR` variable**; another one is a syntax error.
- **Invalid CRDT payloads are refused on write, and fail on read.** `UniConfig::crdt_decode_mode` is `Strict` by default; `Lenient` logs a stored value that does not decode and returns it unchanged.

### Python bindings

- **`uni-db`, its GPU and ONNX variants and `uni-pydantic` need Python 3.12 or newer.** The wheels are built for the stable ABI of 3.12 (`cp312-abi3`). 3.10 no longer gets security fixes, and fixed versions of development tools no longer run on it.
- **Dates, times and durations come back exactly.** Nanoseconds were dropped, a month counted as 30 days, and a zone became its offset. A value Python's own type holds is still of that type; a finer one is of a subclass of it, so `isinstance`, comparison and arithmetic go on working:
  - `uni_db.DateTime` and `uni_db.Time` add `nanosecond` (0 to 999, past `microsecond`) to `datetime` and `time`.
  - `uni_db.Duration` is a `timedelta` with `nanoseconds` that remembers in `parts` how the duration was written: `PT24H` equals `timedelta(days=1)` in Python and is still not `P1D` when it goes back to the database.
  - `uni_db.CalendarDuration`, for a duration with months, and `uni_db.WideDate`, for a year before 1 or after 9999, are types of their own, since no `timedelta` or `date` can stand for them. `duration('P1M')` was `timedelta(days=30)`: code that takes durations with months must handle a `CalendarDuration`.
  - `plain_datetime + duration` is Python's own sum and drops the nanoseconds of the `Duration`; `duration + plain_datetime` keeps them. See [Dates, times and durations](https://rustic-ai.github.io/uni-db/reference/python-api/#dates-times-and-durations).
- **Cursors return `Row`, not `dict`.** Indexing, `get`, `in` and `len` work as before. Call `row.to_dict()` where you need `items()`, `keys()` or `values()`.
- **Engine errors that were a bare `UniError` have their own class**, all subclasses of `UniError`: `UniTransactionRollbackOnlyError`, `UniGraphComputeIncompleteError`, `UniTriggerRejectedError`, `UniAuthenticationError`, `UniAuthorizationDeniedError`, `UniEphemeralWriteError`, `UniForkNameInvalidError`, `UniBulkLoadBlockedByTriggerError`, `UniBulkLoadUnsupportedError` and `UniForkWritesNotYetSupportedError`. A fork drop that times out raises `UniTimeoutError`.
- **A `datetime` in a named zone comes back in that `zoneinfo.ZoneInfo`**, not in its offset, and is stored under the zone's name, `Europe/Paris`, where the abbreviation `CEST` was stored. One with a fixed offset is stored without a name. A zone with rules but no name, or one the database does not know, raises `ValueError`.
- **`timedelta` is accepted as a parameter and property value.** Minus an hour is stored as `PT-1H`.
- **A `datetime` outside 1677-09-21 to 2262-04-11 raises `OverflowError`**; it wrapped around, so the year 2300 was stored as 1715. A UTC offset with a fraction of a second raises `ValueError`; it was truncated, which moved the instant.
- **A number the engine cannot hold exactly is refused.** An `int` beyond 64 bits raises `OverflowError`; a `Decimal`, `Fraction` or other number with no exact 64-bit float raises `ValueError`. Both were rounded to a float. Pass `float(x)` or `str(x)`.
- **Invalid timeouts raise `ValueError`.** A negative, NaN, infinite or too large timeout, interval or TTL raised a `PanicException`, which `except Exception` does not catch.
- **`explain()` forwards bound parameters and the Locy config**; it dropped them.
- **Index config dicts raise `ValueError`** for an unknown key or full-text tokenizer.
- **`Session.pin_to_timestamp` refuses NaN and infinity** with `ValueError`; they meant 1970.
- **A session hook's `after_query` or `after_commit` that raises is called once**, and what it raised goes to `sys.unraisablehook`. It was called again without its second argument, and the exception was dropped.
- **Type stubs match the runtime.** A type checker may report `LocyConfig.classifier_aliases` (a method), `fetch_one()` (`Row | None`), `LocyResult.incomplete` (`dict | None`) and `apply_with` (not awaitable).
- **Plugin `grants` raise `ValueError`** for an unknown name; it was dropped.
- **`Xervo.generate` refuses message keys** other than `role` and `content`.
- **`PromoteReport.vertices_skipped_no_uid` is removed**; it was always 0.
- **`python -m uni_db recommend` names only published wheels**: `uni-db-cuda` on Linux x86_64 only.

### Storage, sessions and configuration

- **New tables of many names have a hash in their file name.** `Paper` and `paper` are two labels, and would share a directory on a file system that ignores case, the default on macOS and Windows. Only `Paper` (labels), `KNOWS` (relationship types) and `title` (indexed properties) are file names as they are; `ResearchPaper` is stored as `c<hash>-vertices_ResearchPaper.lance`. Tables and indexes already stored keep their files. 6.0.0 cannot read the new ones, and scripts that open a table by its path must look for the end of the name.
- **6.0.0 cannot read `JSON` values nested four levels or more that 7.0.0 wrote.** Their stored form changed. 7.0.0 reads both forms, and a value stored by either has the same groups, constraint keys and content UID.
- **Relationship types and declared labels may have any name**, also one with spaces, `/`, `\`, `?` or control characters. Declaring one was refused, and writing a relationship of such a type was accepted and made every flush after it fail. Their tables are stored under escaped file names; nothing already stored is renamed. An earlier release cannot read these tables. They may have any length too: more than 255 bytes was refused, and a file has only the first 100 bytes of a long name, behind a hash. A label or type with a `?` whose table an earlier release wrote keeps its file, and a store opened by URL still cannot be forked while it has one.
- **An open whose storage reads fail now fails.** When the snapshot manifests cannot be listed, or the stored vertices' labels cannot be read, `build()` returns the error; the store used to open at version 0, or with label filters that let every vertex through. Retry once the store answers.
- **`shutdown()` returns a failed final flush** instead of logging it. Python raises it; a `with` block that is already raising issues a `RuntimeWarning`.
- **Session template timeouts apply on every path.** `query_timeout` and `transaction_timeout` were read by `query_with` and `tx_with` only. A short template timeout can now raise `UniError::Timeout` elsewhere.
- **Unknown storage options fail the open.** Use a key the store's provider or the table format reads, or `lance.<key>` to pass one through unchecked. Storage options on a local path are refused.
- **`cache_size` is enforced.** It is a byte budget for cached adjacency, shared with forks and pinned views, and a byte bound for the property cache. A larger working set is rebuilt from storage, with the same results. If `adjacency_cache_warms` keeps rising, raise `cache_size`.
- **`max_frontier_size` is honoured, with its default of 1,000,000.** Traversal stopped at 500,000. Set `500_000` to keep that limit and its memory use.
- **`Uni::create` and `Uni::open_existing` ask the store whether it holds a database.** `open_existing` on an empty directory or bucket prefix fails with `NotFound`; `create` over an existing remote store fails.
- **`strict_schema` is checked before a row is buffered**, for batch inserts and edges too. It was checked after, by the per-row vertex path only.
- **`compaction.worker_threads` other than 1 is refused** at build. Remove the setting.
- **`restore_snapshot` ends what began before it.** A statement, a cursor, a transaction or a bulk load that began before a restore fails with `UniError::StoreRestored` (`UniStoreRestoredError`), which is retriable; it could read rows from before the restore and relationships from after it, or be stored over the restored data. What begins during the restore waits for it. A restore refused because of an open transaction, a publishing bulk load or a failed flush returns `UniError::RestoreBlocked` (`UniRestoreBlockedError`), and one that fails part way leaves the handle refusing reads as well as writes until it is reopened. A restore whose caller times out, cancels or drops the future after it began to replace the data goes on to its end in the background.
- **A commit fails when a trigger or CDC needs the stored state of what it writes and that cannot be read.** The update was announced as a create. Retry the transaction.
- **`list_snapshots()` and `uni.admin.snapshot.list` fail when a snapshot's manifest cannot be read.** The snapshot was left out of the list. Delete or repair the named manifest.
- **Dropping a tagged fork fails with `ForkTagged`** (`UniForkTaggedError`). Untag it first.
- **`tag_fork`, `promote_from_fork` and the diff functions return `ForkNotFound`** for an unknown name; they created the fork. `tag_fork` fails on a fork with nothing written.
- **A fork tag has ASCII letters, digits, `.`, `-` and `_` only**, and must fit a file name; 64 bytes always do. Others fail with `InvalidArgument`. A tag with another letter could be written, and then no tag of the table could be listed or removed.
- **`promote_from_fork` stops when it cannot check what primary already holds.** It returns `UniError::ForkLifecycle` with stage `promote_lookup` (`UniForkLifecycleError`), keeps the cause as its source, and changes nothing on primary. It used to insert the rows, possibly as duplicates, or skip a delete, commit, and count them as unverified. Run the promote again once the cause is gone. `PromoteReport` loses `vertices_inserted_unverified`, `edges_inserted_unverified` and `vertices_deletes_unverified`, in Rust and Python; delete the checks that read them.
- **Creating a fork fails when an earlier background flush has failed.** The fork was created without that flush's committed rows. The error names the cause; reopen the database to replay a failed flush.
- **Local paths are made absolute and symbolic links are followed at open.** `uri()` still returns the path as given. A store opened by a relative path stopped working, or wrote elsewhere, when the process changed its working directory.
- **A fork reads its files at the path the store had when it was made.** Keep that path, leave a symbolic link at the old one, or promote and drop the forks before you move a store. Copy a store with `BACKUP`, which leaves the forks out.
- **A fork whose inherited files are not where it looks for them fails with `UniError::ForkDamaged`** (`UniForkDamagedError`), which names the tables. It was an internal error with a path in it.
- After a release before 7.0.0 created or dropped forks in a store, open it with 7.0.0 once, writable, before you rely on the protection of the forks' files.

### Transactions

- **A statement dropped after it began to write makes its transaction rollback-only.** Wrapping `tx.execute` in a caller's own timeout and then committing could commit part of the statement. Use the statement's `.timeout(..)`, or retry the transaction.
- **A statement prepared in a transaction obeys it.** After the transaction commits, rolls back or is dropped, `execute` fails with `UniError::TransactionAlreadyCompleted`; it used to return `Ok` and lose the write. A failed `execute` makes the transaction rollback-only, and one in an expired or rollback-only transaction is refused. Cursors over writes and prepared Locy programs are held to the same.
- **A delete and a new relationship of the same vertex exclude each other.** When one transaction deleted a vertex and another, open at the same time, committed a relationship to it first, the delete took the relationship along without a word, plain `DELETE` too, which must fail for a vertex with relationships; after a flush in between, the relationship could stay stored without its vertex. The later commit now fails with `UniError::SerializationConflict` (`UniSerializationConflictError`) and stores nothing, with `ssi_enabled = false` as well. `DETACH DELETE` is held to the same: it removes the relationships it finds, not one its transaction never saw. An edge whose vertex was deleted first fails with the same error; it was an untyped one with `ssi_enabled = false`, or, once the delete was flushed, none. A transaction that stays open while others create or delete more than about two million relationships and vertices can be refused the same way, since the changes are no longer known. Retry the transaction: a `DELETE` then reports the relationship, a `DETACH DELETE` removes it.
- **A Locy program that fails after it wrote makes its transaction rollback-only.** `tx.locy`, `tx.locy_with` and prepared programs left the transaction committable with half the program applied. A program that fails before it writes, or is refused by a policy, still leaves the transaction usable. `tx.locy_with` also ran in a transaction that was already rollback-only or expired; it is refused now.
- **`commit()` waits for prepared statements still running on other tasks**, up to `commit_timeout`, then fails with `CommitTimeout` and commits nothing.
- **A prepared `FOR UPDATE` takes its row locks**; it took none.
- **A statement's timeout covers its planning on every route**, and a Cypher command of a Locy program is held to the program's remaining time and its `max_memory`.
- **`apply` and the Cypher commands of a Locy program read the transaction's snapshot.** They also saw what others had committed since. Changes that match only newer rows now do nothing: apply them in a new transaction. `ApplyResult` reports changes that matched nothing, for this or any other reason, in the new `facts_unmatched` and `warnings`; `facts_applied` no longer counts them.
- **`tx.locy` and `tx.locy_with` use the rules of the session and the transaction**, as `tx.prepare_locy` does. They used the database's, so a rule registered on the database after the session was opened is no longer found. Open a new session, or register the rule on the transaction.
- **`session.cancel()` cancels the session's prepared Locy programs**, as it does prepared queries.

### Search and vector indexes

- **`query_text` may be `null`, and is refused when nothing reads it or when it is needed and empty.** It is read by the full-text arm, by auto-embedding, and by a cross-encoder without `reranker_query`.
- **`uni.search` options are strict.** Refused: an unknown `method` (it fell back to RRF), a key the chosen method does not read (`weights` under `'rrf'`, `rrf_k` outside it), `alpha` with `weights`, `weights` of the wrong length or type, `over_fetch` below 1, and an options argument that is not a map.
- **`uni.vector.query`, `uni.sparse.query` and `uni.fts.query` refuse unknown keys** and keys that belong to another path. `fts_k` must be greater than 0.
- **Vector index options are strict.** An unknown or miscased type such as `'HNSW'` built IVF_PQ and is now refused, as are unknown keys, a parameter of another index type, and numbers of the wrong type or out of range. Use the lowercase type names. The `embedding` option is checked the same way.
- **`uni.fts.query` reads query syntax**: `AND`, `OR`, `NOT`, `-term`, quoted phrases and parentheses, nested up to 64 levels. A malformed or all-negated query is an error, as is a phrase on an index without positions.
- **Every `uni.search` input needs an arm that reads it.** A `query_vector`, `sparse_query` or index tuning key without its arm is refused, as is a sparse arm without `sparse_query`.
- **Positional arguments of the search procedures** follow one rule. A wrong type, such as `'two'` for `k`, is a parse error (`UniParseError`); `2.5` for `k` is `UniError::Type`; a value out of range, such as `-1`, is `InvalidArgument`.
- **`similar_to` options are checked everywhere it runs, Locy included.** Refused: unknown keys, `k`, `weights` without `method: 'weighted'` and the reverse, `fts_k` without a full-text source, and an options map that differs between rows.
- **`similar_to` no longer guesses an index.** In `similar_to([d.text, toUpper(d.text)], ...)` the second source was scored by whatever full-text index the label had; it is an error now, as it was for a single source. Text compared with a vector that is not a node's own property was embedded with the model of the first vector index in the schema; it is an error when the indexes name different models. Compare the indexed property, or pass a vector.
- **Rerankers.** Reranker keys without `reranker`, an unknown `maxsim_metric`, and `reranker_k` outside `k..=max(k, 1000)` are refused. `reranker: 'maxsim'` requires `maxsim_query` and `reranker_property`, the name of a `LIST<VECTOR>` property.
- **Full-text options are typed.** A value of the wrong type, `ngram_min` / `ngram_max` without the `ngram` tokenizer, both spellings of one option, and unknown keys are refused.
- **The `ngram` tokenizer means the same in Cypher and Python.** In Cypher it no longer drops stop words or stems; pass `stopwords: true` / `stemmer: true` for that. In Python the default range is 3 to 3, not 2 to 4; pass `ngram_min` / `ngram_max`.
- **An analyzer's unset `max_token_length` is 40 bytes**, as documented; it was unlimited. Pass a value to index longer tokens. Existing indexes keep their terms until rebuilt.
- **`similar_to` fusion is named `'mean'`.** The multi-source default computes the same numbers as before. `method: 'rrf'` over several sources is refused; use `'mean'`, `'weighted'` or `CALL uni.search`.
- **`~=` on a variable an earlier `OPTIONAL MATCH` bound is refused.** It returned a NULL row where the clause should drop it. Put the `~=` in the `OPTIONAL MATCH`'s own `WHERE`, or compare `vector_similarity(...)` with a threshold.
- **`SET n += {text: ...}` and `REMOVE n.text` refresh an auto-embedded column** as `SET n.text = ...` does. They kept the embedding of the text before. Name the vector in the same map to keep your own.
- **The encoding of a MUVERA index is removed with its multi-vector**, and a vertex that gains the label gets one. A vertex without the property could still be a candidate of a search.
- **NLP procedure options** (`uni.nlp.*`) fail with `InvalidArgument`, not `Query`. `uni.nlp.entities` refuses the relation options, and a `rel_offsets` value must be a finite 32-bit float.
- **A vector index build that the storage engine refuses is an error** in Cypher, `uni.schema.createIndex`, the schema builder, `db.indexes().rebuild` and Python. The statement reported success. The index stays declared as `STALE`, searches compare every row, and a rebuild tries again. Too few rows to train on is not an error, nor is a column without any vector; such an index is trained at a later compaction.
- **A `flat`, `ivf_flat` or `hnsw_flat` index on a property named `flat` is refused.** The storage engine uses the name itself, and the build panicked. Use another index type or property name.
- **An explicit `sub_vectors` must divide the dimension**, also when it is larger than the dimension or the table is empty. An `ivf_rq` index on a dimension that is no multiple of 8 is refused. Stored declarations still open; their sub-vector count is replaced at the next build.
- **Multi-vector searches re-rank by default.** `refine_factor` is 12, or the higher default of a strongly compressed PQ index, and at most 1,000 documents are read again; so is the first stage of a MUVERA index with a quantized inner index. Recall@10 on a hard synthetic corpus rose from 0.28 to 0.59 (PQ), 0.31 to 0.68 (RaBitQ) and 0.30 to 0.67 (flat), for 28 to 42% more CPU. `refine_factor: 1` restores the old behaviour.
- **Full-text scores of a label that is not flushed yet are BM25 scores**, as after the flush. They were the share of the query's words.

### Bulk loading

- **`bulk_insert_vertices`, `bulk_insert_edges`, the bulk writer and the appender hold every value to its declared type**, as statements do. They accepted `'hello'` for an `INT` property, after which no flush succeeded. Text for a `TIMESTAMP` property is converted to a datetime, or refused.
- **The bulk writer, the appender and `bulk_add` auto-embed** as Cypher `CREATE` does; the column used to be NULL. Without an embedding runtime the insert fails. Configure one, supply vectors, or remove the `embedding` config.
- **An edge needs two existing vertices.** `BulkWriter::insert_edges`, `bulk_insert_edges` and their Python forms refuse (`UniError::Constraint`) an endpoint that was deleted or never created when the edge type declares no labels for it; such edges were stored.
- **`ext_id` is unique across a load and the database.** The bulk writer and the appender did not check it and could store two vertices with one `ext_id`.
- **Vector lengths are always checked**, on vertices and edges and with `validate_constraints(false)`. A wrong length used to be stored as NULL.
- **`defer_vector_indexes` and `defer_scalar_indexes` each control their own kind**, with or without `async_indexes`. `true` rebuilds in the background after commit; `false` rebuilds before `commit()` returns; unset follows `async_indexes`. Pass `false`, or drop the call, to keep a synchronous rebuild.
- **A load that failed part way is refused.** After an insert or append fails while its rows are being stored, or its future is dropped, every later call on the writer or appender returns `UniError::BulkLoadFailed` (`UniBulkLoadFailedError`) with the first failure, `commit()` and `finish()` included, and nothing of the load is stored. `commit()` used to succeed with rows missing, or in one vertex table and not the other. Start a new load. A `BulkWriter` call refused before it takes its rows (a constraint violation, an unknown label) still has no effect, and the load can go on.
- **An appender ends its load on any refused row.** The batch that held the row, up to `batch_size` rows, used to be dropped and `finish()` committed the rest. Use the bulk writer to correct a batch and send it again.
- **A load and a transaction cannot both store one key.** When each held the same `UNIQUE` or `NODE KEY` key or `ext_id` before the other was visible, both committed. The later commit now fails with `UniError::ConstraintConflict` (`UniConstraintConflictError`), as between two transactions, and nothing of it is stored; so does the later of two loads. Retry it. A load with `validate_constraints(false)` is not compared.
- **A vertex deleted while a bulk load that joins it is open refuses the load.** `commit` fails with `UniError::SerializationConflict` and stores nothing; the relationship used to be stored without its vertex, even when its type declared labels for that end. A transaction whose delete the load overtook fails with the same error. Load again without the relationship, or retry the transaction.
- **Declared CRDT properties are validated.** An invalid payload is `UniError::Constraint` at insert.

### Pydantic OGM

- **A stored row that does not fit its model raises `uni_pydantic.ValidationError`**; it was dropped with a warning. Fix the row or relax the model.
- **`UniSession.commit()` is one transaction.** On failure nothing is written and the changes stay pending. `before_*` hooks all run before any write; `after_*` hooks, also on a transaction, run after the commit.
- **`sync_schema()` declares existing models too, in one change, and raises `SchemaError` on any failure**, with nothing applied. It skipped existing labels and swallowed index failures. Make the model match the stored schema.
- **`Field(unique=True)` declares a UNIQUE constraint.** Duplicate writes fail, and so does `sync_schema()` over duplicate rows. Deduplicate first or drop the option.
- **`edge_model=` relationships return `(node, edge)` pairs**, as documented; they returned bare nodes.
- **`delete()`, `update()` and `count()` honour the whole builder.** `.limit(1).delete()` deleted every match. `delete()` or `update()` with a search or `traverse()`, a second search on one builder, and a search with `traverse()` raise `QueryError`.
- **A filter names the node it is about.** After `traverse()`, `filter()`, `filter_by()` and `order_by()` apply to the nearest node of the property's model on the path, so `query(Author).filter(Author.name == "A").traverse("books").filter(Book.year > 2000)` filters both ends. Every condition was applied to the first node before, whatever the model. A property of a model the query does not contain raises `QueryError`; it was applied to the queried nodes by its name.
- **Changing a model field from required to optional is refused by `sync_schema()`**; making one required is enforced on new writes.
- **`Field()` and `Relationship()` refuse options they cannot honour, at class definition**: `generated=`, unknown `index`, `metric`, `tokenizer` or `direction` values, index options that do not fit the field type, and any index option or lifecycle hook on a `UniEdge`.
- **Names must be plain identifiers.** See Security.
- **A relationship to an unregistered model raises `NotRegisteredError`**; it returned `[]`.
- **`hybrid_search` sends no `method` unless given one**, and refuses `weights`, `alpha` or `rrf_k` outside their methods. Pass `method='weighted'` with `weights`.
- **`datetime`, `time` and `timedelta` fields keep the nanoseconds of what they load**, in the subclasses above; they were rounded. Pydantic's JSON of such a field ends at the microsecond: declare the field as `uni_db.DateTime`, `uni_db.Time` or `uni_db.Duration` to write them all.
- **Loading a duration with months into a `timedelta` field, or a year past 9999 into a `date` field, raises `TypeMappingError`.** Declare the field as `uni_db.CalendarDuration`, which takes every duration, or `uni_db.WideDate`.
- **`UniTransaction.create_edge` takes no keyword arguments**; they were dropped. Pass a `UniEdge` as `properties`.

### Locy

- **Equivalent values are one fact.** `1` and `1.0` were two facts, two `KEY` groups and two `FOLD` groups, did not meet in `IS NOT` or `PRIORITY`, and `QUERY` grouped them apart. They are now one everywhere, as in Cypher, and so are `0.0` and `-0.0`, equal instants in two zones and lists of equal values. A rule over both spellings derives fewer facts, and its counts and sums per `KEY` cover both. The integer spelling is shown; in a recursive rule, the one derived first.
- **An unknown function in a program is a parse error** (`UniError::Parse`, `UniParseError`).
- **Errors from commands and rules keep their type**, for example `UniError::Constraint`. They were `UniError::Query` with a `LocyRuntimeError:` prefix.
- **A column that one clause fills with integers and another with floats keeps both.** The integers became floats, which changed those above 2^53, and a rule reading the column through `IS` failed when the integer clause came first. `PROB` columns and `FOLD` inputs are still floats.
- **A rule without recursion compares floats exactly.** Facts whose floats were less than 1e-12 apart were merged. Round the value in the rule if you relied on it.
- **`CREATE MODEL ... CALIBRATION <method>` is enforced.** Evaluation fails with `UniError::ModelCalibrationNotRegistered` unless the registered classifier carries a calibrator of that method. Register it with one (Python `register_classifier(..., calibrator=...)`), or remove the clause.
- **A model output that is no probability fails the rule.** A classifier that returned NaN or a value outside `[0, 1]` had it stored in the `PROB` column. Rounding errors up to 1e-6 are clamped.
- **`CALIBRATE` fits on the base classifier's raw outputs**, not on already calibrated ones. It gives the classifier the FEATURES values under the INPUT names, as a call site does. A mismatch between the two counts is a compile error (`CalibrateFeatureArity`), and a feature that is null on every row a runtime error.
- **`CALIBRATE` and `VALIDATE` refuse what they cannot measure.** A prediction that is NaN or outside `[0, 1]` is an error; it was clamped, or fitted and reported as NaN. So is a `TARGET` that is NaN, a list, a map or a temporal value; it counted as a negative label. A `TARGET` that is null on every row is an error too. The texts `'false'` and `'0'` are negative labels.
- **Generator values that do not fit the declared type fail**; `2.5` became `2` and an overflow NULL.
- **`ABDUCE ... RETURN` and `EXPLAIN RULE ... RETURN` are parse errors.** The clause was never read. Delete it; narrow with `WHERE`.
- **`dirichlet` calibration, `OUTPUT LABEL` and `OUTPUT VECTOR` are compile errors.** Use a binary method, and `OUTPUT PROB` or `OUTPUT SCORE`.
- **Annotations other than `@independent` before `CREATE MODEL` are parse errors.** Remove them.
- **External-I/O procedures are refused in `ASSUME` bodies and in `session.locy(...)`.** Run them in a transaction or a plain query.
- **`max_derived_bytes` bounds `BEST BY` rules too.** The limit was not checked for them. Raise it if a program that ran now fails with a memory-limit error.
- **`LocyBuilder` setters win over `with_config`** whichever is called first.
- **`rules().remove(name)` is refused while other rules depend on it.** Remove those first.
- **Exact inference counts every derivation of a recursive fact.** With `exact_probability`, or the `TopKProofs` semiring, a derivation whose floats differed from the fact's only by rounding was left out, and the probability was too low.
- **Exact inference covers programs without a probability fold.** With `exact_probability`, or the `TopKProofs` semiring, a program with a `PROB` column but no `MNOR` or `MPROD` fold returned the independent product of one derivation. Its facts now have their exact probability, and the run may report `SharedDependencyResolved`.
- **`IS NOT` keeps a row whose value is NaN** or a list holding null, since that value equals no fact.
- **`VALIDATE` no longer joins an integer `KEY` with a node that has this id.**
- **`LocyConfig::top_k_proofs_training` is removed.** It was never read; delete it.

### Graph algorithms

- **Config and graph maps of `uni.algo.*` are strict.** Unknown keys, keys of another graph form, mistyped values and negative integers are refused with `InvalidArgument`; negatives used to fall back to defaults.
- **Argument errors of `uni.algo.*`** (wrong type, too few, too many) are `InvalidArgument`, not `Query`.
- **Negative weights are computed or refused.** `allPairsShortestPath`, `diameter` and `metrics` compute them and refuse a negative cycle, on which they never ended. `bidirectionalDijkstra`, `kShortestPaths`, `harmonicCentrality`, `maxFlow`, `fordFulkerson` and `randomWalk` refuse them with `InvalidArgument`, as `dijkstra` does; some returned wrong results.
- **`uni.algo.dijkstra` with an `endNode` returns that node's row, or none** when it is unreachable or past `maxDistance`. It used to return rows for other nodes.
- **`shortestPath`, `astar` and `allSimplePaths` refuse a graph map.** Call them positionally.
- **Weights must be read and must agree.** Refused: a graph weight on an algorithm that reads none, one that disagrees with the config, and a config weight with a Cypher or named graph.
- **`labelPropagation` refuses `write` and `writeProperty`**; they never wrote. Set the property from the yielded `communityId`. A positional `seed` now follows `maxIterations`.
- **`includeReverse` that contradicts the algorithm is refused**, as is a named projection without in-edges for an algorithm that reads them.
- **`uni.graph.project` refuses any key in its config map**, which it never read.
- **Plugin algorithms and `uni.algo.gcpagerank` read projection keys strictly.** A mistyped scope used to leave the projection covering the whole graph; it is now `InvalidArgument`.

### Plugins

- **A call must have the number of arguments the plugin declares.** Too few or too many are refused before the statement runs, also by `EXPLAIN`, with `SyntaxError: InvalidNumberOfArguments` and the signature: for functions, aggregates, window functions, procedures, algorithms, declared procedures and the engine's own procedures. Extra arguments were ignored, missing ones read as null or failed inside the plugin. An omitted argument with a declared default takes it. An algorithm that declares no arguments still takes any.
- **A declared null policy is honoured.** Under `propagate` a function answers null for the row, an aggregate skips the row and a procedure yields no rows, without a call; whether that held depended on how the query ran. It is the default for functions and aggregates, also of Rhai and Python plugins, whose code was called with a null. Declare `null_handling` as `user_handled` to go on receiving nulls; it is the default for procedures.
- **Values must fit the declared type exactly**, for arguments and results of every plugin and user function, and for every loader. `2.5` for an integer is a `TypeError`; a type that never converts is refused at planning where it is known. Values used to be truncated, rounded, stringified or nulled. Convert explicitly, or declare `CypherValue`.
- **Native installs are checked.** `Uni::add_plugin` refuses a duplicate id, an unsupported `abi`, `scope = session`, a missing `depends_on` entry and a failing `init`, with `UniError::PluginRefused` (`UniPluginError`) and a `reason`. Use `Uni::reload` to replace a plugin.
- **A manifest must match what is registered** (`side_effects`, `determinism`, `provides`). Correct the manifest, or leave `provides` empty.
- **Every guest plugin runs under limits the host sets.** One policy holds for Rhai, WASM, Extism and Python; [Quotas](https://rustic-ai.github.io/uni-db/plugins/trust-and-capabilities/#quotas) has the defaults and what each runtime can enforce.
    - A Python plugin call, or a module body, has 30 seconds. It had no limit. Set `limits={"call_timeout": ...}` on the load for longer work.
    - A manifest that asks for more than the host allows is refused (`limit_above_host`). WASM and Extism manifests above 30 seconds or 1 GiB used to be honored without a grant; grant `WallClockMillisPerCall` or `MemoryBytes`, or pass `limits`.
    - A quota the host grants also binds a plugin that does not mention it. Only the manifests of WASM and Extism plugins counted.
    - A `FuelPerCall` grant below 10,000,000 now lowers the budget of a Rhai script. It was raised to that number.
    - A `MemoryBytes` grant bounds a Rhai string to that many bytes, and arrays and maps to about as many. It was a quarter of the number for each, whatever an entry takes.
    - As many calls of one WASM or Extism plugin run at once as the machine has cores, and at least 16; set `max_concurrent_calls` for another number. A call over it waits, for at most `call_timeout`. A call made inside another call of the same plugin fails at once instead when no place is free.
    - A call returns at most 1 GiB.
    - `ConcurrentInstances`, `TotalMemoryBytes` and `MaxResultRows` are enforced; they were accepted and ignored. A quota of zero, or one the runtime cannot enforce, fails the load.
    - A limit in `plugin_limits` that a runtime cannot enforce refuses the plugins of that runtime. `plugin_runtime_limits` lifts it for one runtime, or sets another ceiling there.
    - A limit reached is `UniError::PluginLimitExceeded`, in Python `UniPluginLimitError`, with the plugin and the limit. It was a query error with only a message.
- **An empty capability list is nothing, `["**"]` is everything.** `HostQuery` with no `scopes` meant the whole graph; it now reads nothing, and an omitted `read_only` is `true`. Write `"scopes": ["**"]` in manifests that need every label.
- **`Network` patterns are `scheme://host[:port][/path]`**, matched part by part, and a pattern that does not parse is refused at load. Change these; the [full syntax](https://rustic-ai.github.io/uni-db/plugins/trust-and-capabilities/#url-patterns) is in the guide:
    - `*` stays inside one host label or path segment. Write `**.example.com` for deeper names and a final `/**` for a whole path.
    - A pattern without a port is the default port only. Write `:8080` or `:*`.
    - A pattern without a path is `/` only. `https://api.example.com*` is refused; write `https://api.example.com/**`.
- **`Filesystem` patterns match by segment.** `/data/*` no longer covers `/data/a/b`; write `/data/**`. Relative patterns and `**` before the end are refused.
- **Unknown fields in a capability are refused**, such as `scope` for `scopes`; they were dropped, and the restriction with them.
- **Under restricted `HostQuery` scopes a projection must name both `nodeLabels` and `edgeTypes`.** One that omits either is refused.
- **An unknown procedure `mode` is refused** by the Rhai and Python loaders and `declareProcedure`; it was taken for `read`. A stored declaration that has one is listed inactive; drop and re-declare it.
- **An event row tells what changed.** `new_value`, which was always null, holds the entity's properties after the transaction, encoded as `old_value` is; it is null for a delete and a label change. The `property` column, which was always the empty string, is gone: `changed_properties` (`List<Utf8>`) in its place names the properties whose value differs. It holds for triggers, bulk loads and CDC. A trigger that reads `property`, or a predicate that names it, has to change. Rows are built only for writes some trigger selects.
- **A trigger's `old_value` is a map in the CypherValue codec**; it was JSON, which turned dates into text and lost bytes, vectors and NaN. Read it with `uni_common::cypher_value_codec::decode`.
- **A trigger's property list is enforced.** `TriggerSubscription::properties` was ignored: a trigger on `x` also fired when `y` changed. It now gets an update only when a listed property has another value than before the transaction. A subscription to `PROPERTY_CHANGE` alone, which never fired, is refused; use `NODE_UPDATE` or `EDGE_UPDATE` with a list.
- **Trigger declarations are validated.** A malformed event filter or a `WHEN` predicate that does not compile is refused, and so is a property list: `ON :Person(age)` or `ON -[:KNOWS(since)]-` was taken for a label or type of that name, so the trigger never fired. Compare the property in `WHEN old.age <> n.age`. A stored trigger with a malformed filter is listed inactive; drop and re-declare it.
- **A procedure receives an argument of type `CypherValue` in the codec**, as functions do; it was JSON text in the same column type. Read it with `uni_common::cypher_value_codec::decode`.
- **A plugin that returns raw bytes declares `Binary`** or marks the field `uni_raw_bytes = true`. Bytes declared `Binary` now work from functions, aggregates, window functions and generators too; they were read as a CRDT.
- **A plugin's `UInt64` result above 9223372036854775807 is refused** with a `TypeError` that names the plugin and the output, on every surface. A procedure's yield became a float, which lost digits, and any other result wrapped to a negative number. Return such a number as a float or a string. Ids that a procedure yields are not affected. An unmarked `LargeBinary` cell is a CypherValue, and one that does not decode is an error; it became bytes or null.
- **Only the declarer, or a principal with `dbms`, replaces or drops a declaration.** Others get `UniError::AuthorizationDenied`. A session without a principal is the declarer `anonymous`. With no policy registered everyone has `dbms`.
- **Built-in and natively registered names cannot be declared**, in any case, nor anything under `uni.`; the declaration was recorded, and some of them replaced the built-in. A stored declaration of such a name is listed as inactive after the upgrade; drop it and declare it under a name of your own. Names that differ in case only are one name.
- **The local name of a declared function no longer replaces another function.** `acme.head` was called by every `head()`. `price()` still calls `acme.price` when nothing else is named `price`; use the full name.
- **A declaration belongs to its transaction.** Rolling back a `uni.plugin.declare*` or `dropDeclared` call restores what was declared before; both used to take effect whatever the transaction did. While a transaction has an uncommitted change of a name, another one's change of it is refused. Declaring an aggregate again replaces it.
- **The body of a declared function or aggregate is checked when it is declared.** A function that is not built in, or a wrong number of arguments, is refused then (code 0xB06). A body declared by an earlier release still loads, and fails when it is called. Bodies have all built-in functions and expressions that need nothing but the arguments, and a null, a text or a number is treated in them as in a query. Negating the smallest integer is an error; it panicked.
- **Functions and aggregates declared from Cypher return their declared type exactly.** An `int` function whose body yields `2.5` fails. Use `toInteger(...)`, `round(...)` or `toString(...)` in the body.
- **The query hooks run once for every statement, on every route.** `session.locy_with`, cursors, `explain`, prepared statements and everything in a transaction ran some of them or none. A hook that refuses statements now refuses those too, and a refused Cypher statement makes its transaction rollback-only. `Transaction::apply` is one statement with the text `<locy-apply>`. The after hooks also run for a statement that fails or is cancelled; `ExecuteContext` has its `source`, `query_type` and `outcome`. A hook added to a session gets the outcome in the new `after_query_outcome`, which calls `after_query` by default; a Python hook finds it in `ctx["outcome"]`.
- **`on_execute_start` and `on_abort` hooks run**; they were never called. A hook that rejects now stops the statement with `UniError::HookRejected`.
- **A hook installed with `add_plugin` sees the query's parameters**, in `on_parse` and in `before_query`; the map was always empty. A hook that does not read them can return `false` from the new `SessionHook::reads_params`.
- **`init` and `shutdown` are called.** `shutdown` runs once per successful `init`: on removal, on reload and at database teardown. `remove_plugin` is refused while another plugin depends on the plugin.
- **Surfaces the engine never used are refused at registration**: logical optimizer rules, index kinds, collations and logical types. Register a physical optimizer rule or an index handle instead.
- **Physical optimizer rules run**, on every physical plan, including the one `EXPLAIN` builds and discards. A rule that changes the plan's column names or types fails the statement.
- **Writes to a label served by plugin storage are refused**; they went to native storage and could not be read back. Write through the plugin's store.
- **A read-mode procedure that declares writes is refused.** Declare it in write mode, and do not use `ExternalIo` to mark nondeterminism.
- **Some signed manifests must be signed again**: those with a list that holds `*` or `**` next to other patterns or a lone `*`, or with a `HostQuery` that omits `read_only`. Their signed form changed.
- **An algorithm's output of type `Any` is the value**, not its JSON text. NaN and the infinities are refused as algorithm arguments; they became `null`.
- **`uni.create.vNode`, `vEdge` and `uni.graph.project` refuse arguments of the wrong type.** A label, a property map or a projection that was none was read as empty. Pass `{}` for no properties; the string `'{}'` is refused.
- **Custom functions receive values, not text**, for `Int32`, `Float32`, date and timestamp columns.
- **A Rhai aggregate that returns `"map"`, `"object"` or `"any"` returns that value**: a map, a list or a string. It returned a map or list as JSON text. Its declared type is `CypherValue`, not `LargeUtf8`.
- **Session plugins shadow instance plugins** of the same name on every surface; aggregates, window functions and generators resolved the other way. Rename one if you relied on that.
- **Zero-argument aggregates must implement `update_rows`**; a native one that implements only `update_batch` is refused at its first batch.
- **A procedure result without a declared column is an error**, not null in every row.
- **An unknown `determinism`, and a field of a Rhai manifest that the loader does not know, are refused** when the plugin is loaded. So are an algorithm's repeated yield and a `nodeId` yield that is not `int`.
- **A declared procedure takes the arguments it names.** `uni.plugin.declareProcedure` has a sixth argument, `arg_names_json`, and the body reads them as parameters. A call that passes an argument the declaration does not name is refused; it was ignored.
- **An aggregate without a partial state is refused by name when it would have to spill.** A query whose groups pass `max_query_memory` fails with `MemoryLimitExceeded`, whose message names the aggregate. Aggregates declared with `uni.plugin.declareAggregate` are such.
- **A Locy aggregate that is not commutative and associative is refused.** `FOLD` gives an aggregate its rows in no particular order.
- **Guest errors keep the guest's code** (`0x100` and above). Other guest failures are `0x06`, and an exhausted budget is `0x04`. Match the code; the message text changed.
- **A WASM component is refused at load when it lacks an export for something it registers.** It no longer needs an `invoke-scalar` export if it registers no scalar function.
- **Background jobs report failure when they did not run**, and the scheduler counts it as a failure.
- **A Python or Rhai procedure row with a misspelled yield is an error.** The row leaves out a declared yield and carries a key no yield declares; the column read NULL. Fix the key. A row that only leaves a yield out still returns NULL for it.

### Rust API

- **`UniError::recover` and `recover_anyhow` read a typed error from an error's source chain.** They replace the message classifiers (`constraint_from_message`, `parameter_missing_from_message` and the others), which are removed.
- **New variants break exhaustive matches**: `SchemaChange::AddUniqueConstraint`, `LocyError::Engine`, `NlpExtractError::InvalidOption`. `SimilarToError` option errors are now `SimilarToError::Option`. `CalibrationResult` and `ValidationResult` have the new field `n_unlabelled`, and `VertexPropertyChange` and `EdgePropertyChange` have fields for the paired row.
- **`UniError::LabelNotFound` and `EdgeTypeNotFound` have a `similar` field**, the known name that differs only in case, and `QueryWarning` has a `NameInOtherCase` variant. `uni_bulk::AuthorizeLoad` requires `may_show`.
- **`OperatorStats::actual_rows` and `time_ms` are `Option`.** `OperatorStats` implements `Display`, which writes `unmeasured` for a `None`.
- **`Schema` looks names up exactly.** `get_label_case_insensitive`, `get_edge_type_case_insensitive`, `label_id_by_name_case_insensitive`, `edge_type_id_by_name_case_insensitive`, `edge_type_id_unified_case_insensitive` and `canonical_label_name` are removed. Use `resolve_label`, `resolve_edge_type`, `label_id_by_name`, `edge_type_id_by_name` and `edge_type_id_unified`.
- **`Value` has one JSON form.** `serde_json::to_value(&value)`, `serde_json::Value::from(value)` and `Row::to_json` write dates, times and durations as ISO text and bytes as base64. Reading JSON gives a list of small integers as a list; it was `Value::Bytes`.
- **Minimum Rust version is 1.97**, required by wasmtime 50.
- **The crates ask for the exact version of each other.** `uni-db` 7.0.0 is built with `uni-plugin` 7.0.0, never a later 7.x. If you name several of our crates in your `Cargo.toml`, give them the same version and update them together. An exact requirement on an earlier release, such as `uni-db = "=5.0.0"`, was paired with later internal crates and did not compile.
- **`uni-query` takes statement parameters as `uni_common::Params`**, not `HashMap<String, Value>`; `Params::from(map)` converts. The `param` and `params` methods of `uni-db` are unchanged. `expr_eval::eval_scalar_function_with` and `ScalarFallback` take `&[&Value]`.
- **`ProcedureSignature` requires `reads` and `NamedArgType` requires `names`**: what stored data the procedure reads, and which arguments name a label, an edge type, an index or a projection. Use `GraphReads::Nothing` and `ArgNames::Nothing` for a procedure that reads no graph data, and `GraphReads::Unlisted` for one that runs Cypher or reads data its signature does not list.
- **Fields of plugin declarations that nothing read are removed**: `ProcedureSignature::{retry_contract, batch_input}` and `PredSignature::batch_hint`, with `RetryContract`, `BatchInputShape` and `BatchHint`. So are `Semilattice::{idempotent, has_top}` (a recursive rule counts a row once, so an aggregate need not be idempotent), `FilterApplication::partially_handled` (a filter not listed as fully handled is always checked again), `BranchMetadata` (`Storage::fork` returns `()`), `PoolConfig::warm_count` and `RewriteConfig::enable_temporal`. `ProcedureSignature` and `AggSignature` gain `null_handling`. `AggSignature::new` skips rows with a null; set `NullHandling::UserHandled` to receive them.
- **`FnError` has a private field.** Build it with `FnError::new` or `FnError::retryable`, and attach the error it reports with `with_cause`.
- **Capability lists are `AllowList`, not `Vec<SmolStr>`.** Build them with `AllowList::only([..])?`, `AllowList::everything()` or `AllowList::nothing()`. `HostQuery { scopes: Vec::new() }` becomes `everything()`, and an empty `allow` becomes `nothing()`.
- **`UniError::PluginLimitExceeded`, `PluginRefusal::LimitAboveHost`, `Capability::MaxOutputBytes`, `Capability::MaxCallDepth` and `UniConfig::plugin_limits` are new.** A `UniConfig` literal without `..UniConfig::default()` needs the field.
- **`SchedulerControl` and `HostCypherExecutor` methods take a `&CallerContext` first**, and `HostCypherExecutor` returns `UniError`. `JobHost::compact_storage` returns an error by default.
- **The string helpers of `uni_query_functions::datetime` are removed** (`add_duration_to_date`, `add_cypher_duration_to_*`, `parse_duration_to_micros`, `parse_datetime_with_tz` and the like). `uni_common::datetime` has the one parser and the one arithmetic: `TemporalParts`, `parse_duration`, `plus_duration` and `CypherDuration`, whose `add`, `sub`, `multiply` and `divide` now return a `Result`.
- **`TryFrom<&Value> for Path` takes `Value::Path` only**, not a map with `nodes` and `relationships`.
- **`QueryResult::update_parse_timing` and `set_frontend_timing` are removed**, as are `QueryProcedureHost::with_property_manager` and `with_l0_context`: a host takes its state from the statement that calls it.
- **`LocyPlanBuilder::with_plugin_registry` is removed.** The builder uses the registry of the planner it is given.
- **`StorageBackend::delete_rows` refuses a filter that matches every row**, as the fork path does. Use `replace_table_atomic` with no batches to clear a table.
- **`HttpEgress` methods take a `&PermittedUrl`**, which only `CapabilitySet::permit_url` builds. Request `as_url()` and do not follow redirects. `HttpPolicyError::NotAllowed` carries a `UrlRefusal`.
- **`PluginTrustConfig::pinned_artifacts` is an `Option`.** `None` does not pin; an empty set refuses every artifact. Pass `None` where you passed an empty set.
- **`filesystem_read_allows` and `filesystem_write_allows` take a path**, which must be resolved.
- **Errors leave out names the principal may not read**: the labels in `UniError::EdgeEndpointViolation` (`labels` and `allowed` may be shorter than declared, or empty) and the label in a refusal of an index name that is taken. A constraint (`UNIQUE`, `NODE KEY`, `EXISTS`, `CHECK`, `NOT NULL`) on a label the principal may not read is named by its kind only.
- **`LogicalPlan` has a `DropColumns` variant.**
- **`LogicalPlan::Apply` has no `input_filter`**, and `GraphApplyExec::new` does not take one. Put a `Filter` on the input.
- **`TriggerBodySynthesizer` requires `check`**, and `TriggerRouter::from_registry_with_queue` takes the custom-function registry.
- **Plugin aggregates are resolved per statement.** `uni_cypher`'s `plugin_aggregates` module is gone, `Expr::is_aggregate` takes a closure, and `compile_with_oracles_and_config` takes an aggregate oracle.
- **`AbduceQuery` and `ExplainRule` have no `return_clause`.**
- **Value comparison is `uni_common::semantics`.** `expr_eval::cypher_eq`, `df_udfs::canonical_cypher_value` and `df_udfs::canonical_float` are removed: use `equals` and `equivalence_key`.
- **`uni_plugin::call` decides** the number of arguments, defaults and nulls of a call. A host that calls plugins itself should use it.
- **`ProcedureBodySynthesizer` and `TriggerBodySynthesizer` require `admit`**, which judges a declaration for the declaring principal, and `uni_bulk::BulkBackend` gains `authorize` (an `AuthorizeLoad`).
- **Bulk and algorithm config types changed.** `BulkConfig::defer_*_indexes` are `Option<bool>`, `IndexRebuildTask` gains `kinds`, `LabelPropagationConfig` loses its write and seed-property fields, and `ProjectionInput`'s `include_reverse` is `Option<bool>`.
- **`uni-store` adjacency reads take the caller's CSR leases**, and `warm_adjacency*` returns a `CsrLease`. Hold the lease while reading and pass it. `PropertyManager::new` takes a byte budget.
- **`L0Manager::get_pending_flush`, `QueryContext::pending_flush_l0s`, `L0Context::pending_flush_l0s` and `SnapshotView::extra` are `PendingBuffers`**, not `Vec`. It has no plain iterator: call `newest_first()` or `oldest_first()`. `Writer::unique_key_exists_full_horizon`, `Writer::unique_edge_key_exists_full_horizon` and `PropertyManager::flushed_edge_key_conflict` are removed; use `Writer::horizon_probe`. `L0Buffer::constraint_keys_by_vid` holds `KeySlot`s.
- **`EntitySnapshot::lance_version` and `StorageManager::get_edge_version_by_id` are removed.** Use `StorageManager::snapshot_version_hwm()`. Older manifests still load.
- **`SimilarToOptions::k` is removed** and `fts_k` is `Option<f32>`. `build_vector_index_type` returns a `Result`. `LoadOutcome::pool` in `uni-plugin-wasm` is an `Option`.
- **Algorithm results.** `Algorithm::Result` is a `Result` for the algorithms that can refuse a weight, `DijkstraResult::distances` holds only the target when one is given, and `next_session_epoch` returns an `EpochLease`. `CypherDuration::{negate, to_micros}` and `add_months_to_date` return a `Result`.
- **`EpochFencedReload::wait_for_drain` and `DrainError::Timeout` are removed.** The wait never waited for anything.
- **Guest limits moved to `uni_plugin::limits`.** In `uni-plugin-wasm`, `EffectiveLimits`, `DEFAULT_TIMEOUT_MS` and `DEFAULT_MEMORY_MAX_PAGES` are gone, and the adapters' constructors take an `Arc<GuestLimits>` second. In `uni-plugin-extism`, `adapter_common::acquire` is gone, and `call_export` and the manifest and register readers take a `GuestCall`. `uni-plugin-pyo3`'s `watchdog` module is private.
- **`ApplyBuilder` freshness setters set one policy**, and the last call wins.
- **`StorageBackend` requires the methods a wrapper must not forget**: `check_write_fence`, `attach_read_cut`, `lock_table_for_write`, `notify_table_created`, `stages_invisibly`, `discard_staged`, `hold_staged_files`, `delete_table_tag`, `at_table_versions`, `list_indexes`, `invalidate_cache` and `clear_cache`. So do `ForkBranching::discard_on_branch`, `DerivedFactSource`'s entity lookups, and `LocyExecutionContext`'s `is_cut_short`, `check_interrupt` and `base_state_token`. Forward each to the wrapped value, or state that there is nothing to do.
- **`record_batches_to_locy_rows` returns a `Result`**, as do `PreExistingProbe::extend_with_l1`, which takes a `PropertyManager` instead of a `StorageManager`, and `extend_edges_with_committed_state`. `MutationEvents::from_l0_with_probe` also takes the router to build rows for (`None` for every row), `PreExistingProbe::pending_l1_candidates` gives an `Option` for the label, `CreatedVertex::properties` and `CreatedEdge::properties` are no longer optional, and `LoadEventReader::next_chunk` takes the router too. `uni_fork::diff::run_promote` takes the fork's name first, and `UidIndex::resolve_all_vids` returns `None` when the label has no index.
- **`Schema::vector_index_for_property` and `sparse_index_for_property` are replaced** by `declared_vector_index` and `declared_sparse_index`, which answer in every state of the index, and `online_vector_index`.
- **`StorageBackend` requires `hold_cleanup`, and `ForkBranching` requires `pin_fork_points`, `inspect_branch` and `repair_inherited_indexes`.**
- `IndexManager::rebuild_indexes_for_label_kinds` returns `Vec<FailedBuild>`. `OptimizeReport` has `failed_indexes` and is no longer `Copy`; `IndexInfo` has `covers_rows`. `similar_to::resolve_source_type` is removed.

## Security

Upgrade if you run statements or plugins you do not fully trust, or use an `AuthzPolicy`. The entries say what is judged, bounded or refused now.

### Authorization policies

- **Verbs come from the parsed statement.** Schema and administrative statements were authorized as plain writes. A statement that does several things needs every verb, with one request for each. Text that does not parse fails with `UniError::Parse` before a policy is asked. Check your policy against this table; the full one is in [Trust & Capabilities](https://rustic-ai.github.io/uni-db/plugins/trust-and-capabilities/#authorizing-statements).

    | Statement or operation | Verbs |
    | --- | --- |
    | Reads, `SHOW`, `session.watch()` | `read` |
    | Write clauses, typed and bulk writes, `CHECKPOINT`, `Session::flush` | `write` |
    | `CREATE` / `ALTER` / `DROP` of a label, edge type, index or constraint, `fork_schema()`, `build_fork_local_index` | `schema` |
    | `VACUUM`, `uni.admin.*`, creating a fork, loading Python into a session | `dbms` |
    | `BACKUP`, `COPY ... TO` | `read` and `dbms` |
    | `COPY ... FROM` | `write` and `dbms` |
    | `EXPLAIN`, `.explain()`, also of Locy | those of the statement |

- **Every label and relationship type a statement reaches is judged.** `labels` and `rel_types` of a request now also name:
    - what the arguments of search, algorithm and projection calls name. One given by a parameter or an expression is judged when the call runs, before the procedure starts;
    - what schema commands, `COPY`, `SET n:Label`, `REMOVE n:Label` and `WHERE n:Label` touch, and what `DROP INDEX` and `DROP CONSTRAINT` are on;
    - `"*"` and every declared name, for a pattern without a label or type (`MATCH (n)`, `(:Doc)-->(x)`, an algorithm without `nodeLabels`), and for a variable that is not known to hold an element matched before. **A policy that keeps a principal to some labels now refuses these queries.** Name the labels in the pattern, or write `WHERE n:Doc`;
    - every label, for `BACKUP`, `SHOW STATISTICS`, `uni.schema.labels()`, and a stored projection or a trigger action whose text does not show all it reads; every relationship type, for `DETACH DELETE`;
    - the labels of the vertices that `bulk_writer().insert_edges` and `COPY ... FROM` of a relationship type join. A vertex without a label, or one that does not exist, counts as every label.
- **A rule for `Secret` does not cover vertices labelled `secret`**, since [case matters now](#names-that-differ-only-in-case). Look for such names and list both.
- **Calls inside subqueries, comprehensions, `FOREACH` and `UNION`** are judged for the session's principal and by its policies, like any other. So are the statements of `uni.periodic.submit` and `uni.periodic.iterate`, which also run with the caller's plugins and within its remaining deadline. A denied one fails with `UniError::AuthorizationDenied`.
- **A session's own policies are asked**, together with the database's, and any refusal wins. A forked session keeps the principal and the policies of the session that opened it.
- **Typed writes, forks and flushes are judged**: `Transaction::bulk_insert_*`, `update_vertex_properties`, `delete_vertex_by_vid`, `bulk_writer` and `appender` name the label or edge type. Methods of `Uni` itself are not judged.
- **`session.watch()` shows only labels and edge types the principal may read.** A commit with hidden parts has `redacted` set and `mutation_count` 0.
- **Errors do not name labels, relationship types or constraints the principal may not read.**
- **Only elements the statement matched can be written to.** A map, a parameter or stored bytes in the form of a vertex are refused.
- **`session.locy()` refuses schema and administrative statements**, as it refuses the procedures that do the same. Use `session.run()` or `tx.locy()`.

### Declared procedures, functions and triggers

- **A body is held to its declared mode.** DDL, `COPY`, `BACKUP` and `VACUUM` are refused in a `READ` or `WRITE` procedure, in a trigger's action and in an algorithm's `nodeQuery` / `edgeQuery`. Declare a body that changes the schema with mode `SCHEMA`, and an administrative one with `DBMS`. Declaring these needs `ProcedureSchema` and `ProcedureDbms`.
- **Declaring needs the rights the body uses**, and a body that does not parse is refused. A `nodeQuery` / `edgeQuery` is authorized as a statement of the caller's.
- **Only the declarer, or a principal with `dbms`, replaces or drops a declaration.** See [Plugins](#plugins), and "Declared procedures, functions and triggers" in the trust and capabilities guide for what a caller still trusts.
- **Dropping or replacing a declaration takes effect at once**, for procedures, triggers and prepared statements. It took a reopen.
- **Declarations and scheduled jobs are recorded with bound values** in the database's own records, and a policy that refuses anonymous callers no longer drops the record.
- **Only a `READ` procedure can stand in for an unknown name** through a `ReplacementScanProvider`. The replacement and its arguments are judged, also for `.explain()` and in prepared statements. Names of algorithms and of built-in administrative procedures are not offered to a provider.

### Plugin permissions

- **A plugin gets what its manifest and the host's grants have in common, and nothing if that is nothing.** Graph projections of every loader and of native algorithms are held to the granted scopes.
- **`Network` patterns are matched against the parsed URL**, part by part, and the URL that was checked is the one requested. Names are not resolved: a permitted name that points to a private address is reached. See [Plugins](#plugins) for the syntax.
- **`uni_fs_write` and `COPY ... TO` in the file sandbox do not follow links** out of the allowed directory, and open regular files only. An empty path in `allowed_paths` allows nothing.
- **The `manifest` export of a WASM component runs without any grant.**
- **`Session::add_python_plugin` checks `PluginTrustConfig::pinned_artifacts`**, as instance loads do. A module that is not on the list is refused; pin its digest.

### Bounds on input

- **Nesting.** A value nests at most 200 levels, whether it comes from a parameter, JSON, a plugin or the statement; a deeper one fails with `UniError::InvalidArgument` (`ValueTooDeep`). A Python list or dict that is deeper, or holds itself, raises `UniInvalidArgumentError`. A data type nests at most 32 lists and maps.
- **Outputs sized by an argument** are charged to the statement's memory budget before they are allocated: `range`, `lpad`, `rpad`, `replace`, joined texts, algorithm walks and steps, and plugin columns. Over the budget the statement fails with `UniError::MemoryLimitExceeded`. A vector property is at most 65,536 wide.
- **The query timeout covers parsing, planning and graph algorithms**, and long operator chains plan faster.
- **Vector search and index settings are bounded by the rows of the table**: `k`, `ef_search`, `refine_factor`, `nprobes`, `m` and `ef_construction`. No result changes.
- **A Rhai plugin without a `MemoryBytes` grant has default limits**: 64 MiB for a string, 4,194,304 entries for an array and 1,048,576 for a map.
- **Memory for traversals follows the number of relationships**, not the highest vertex id. A store with a row of an extreme id opens, answers and lets the row be deleted.
- **Search filters and `PromotePattern::where_clause` must be one complete expression.** A search filter cannot hold a comment.
- **The Python OGM accepts plain identifiers as names only** (`CypherInjectionError`). Property keys must be fields of a registered edge model, search numbers must be numbers (`QueryError`), and property values are bound as parameters.

## Fixes

### Data loss and durability

- `ALTER ... RENAME PROPERTY` and `DROP PROPERTY` change the stored rows, of labels and of relationship types, flushed or not. Both changed the schema only, in every release up to 6.0.0:
    - after a rename, every read of a label whose rows were flushed failed with `column types must match schema types`; rows not flushed yet kept the value under the old name. To repair such a label, rename the property back to its first name, and then rename it again;
    - after a drop, the value stayed in the stored rows. It came back as an undeclared property once rows were flushed or read without their label, and as the value of a property of that name declared later;
    - after a drop, a promote inserted the rows a fork had inherited from primary a second time;
    - an index, constraint or generated column on the property went on naming one that was not there.

  A crash part way leaves the store as before the change or as after it. A read-only handle follows the change, and a session pinned to an explicit snapshot reads the names the snapshot has.
- Adding a property to a name that is both a label and a relationship type adds it to the stored rows of both. The relationships' tables did not get the column, and reading the property from flushed ones could fail. `ALTER EDGE TYPE ... SET DESCRIPTION` and `ALTER LABEL ... ADD PROPERTY ... UNIQUE` act on the one the statement names; they acted on the other.
- Declaring a relationship type no longer types the nodes of an undeclared label with the same name. Reading them failed with a type error when a value did not fit, and writes to them were converted or refused by the type's declaration.
- `REMOVE` of a CRDT property removes it, as does setting it to `null`. On a vertex it did nothing, and on an edge it took effect only at a later flush. The property reads as `null`, a later write starts from empty, and no merge, replay, flush or compaction of older state brings the value back. A transaction that built a new value on the removed state fails with `SerializationConflict`.
- A fork whose ID allocator file is lost or cannot be read no longer hands out ids it had used, which overwrote committed rows. A lost file resumes above the ids in the fork's tables and its write-ahead log, as on the primary; an unreadable one is an error.
- `SET` of a CRDT property on a flushed edge merges with the stored state. The value set replaced it at the next flush, so a counter `{a: 10}` followed by `{b: 20}` kept only `{b: 20}`. State already replaced is not recovered; an unmerged value still in the write-ahead log is merged when it is replayed.
- A change that could not be stored is no longer half made. When a write of the catalog failed:
    - a fork whose creation failed was still listed, and its name stayed taken until the next open;
    - a branch a fork could not record made the fork's next write to that table fail too;
    - a Locy rule registered, removed or cleared on the database took effect in memory although the call returned an error, and was back or gone after a restart. Two handles of one store no longer overwrite each other's rules: the second one stops writing, as for the rest of the catalog;
    - a job of `uni.periodic.schedule` ran although scheduling it had failed, and one whose cancellation failed no longer ran until the restart. A job now runs only once it is stored, and a cancellation that fails leaves it scheduled.
- An edge written or deleted outside a transaction is no longer lost when a flush runs at the same moment.
- A transaction or flush that begins at the moment a bulk load becomes visible no longer leaves the load out for good. A write that matched rows an earlier statement had returned could match none, and a commit could take a key the load holds.
- Compaction keeps one whole row of a vertex. Where two stored rows had the same version, the order of the rows in the table decided between them, and an undeclared property that only the older row had could come back.
- A bulk insert that fails before its rows are stored no longer holds their `UNIQUE` keys, so its retry is not refused as a duplicate.
- A CRDT property merges whichever of a vertex's labels declares it. Only the first label was consulted, so other writes replaced the stored value. Values already overwritten are not recovered.
- Compacting the in-memory edge overlay no longer hides stored edges of a relationship type the session had not traversed. This needed `frozen_segments_compact_threshold = 0`. Overlay compaction, which never ran at its default setting, now runs.
- A failed commit or DDL statement has no effect. A commit whose log write failed could become durable with the next one, and half of a failed DDL could be saved later (#366).
- A crash during the first flush no longer leaves the store unopenable.
- A declared label or relationship type whose name holds a letter beyond ASCII, `|`, `%` or other punctuation no longer reads as empty after the store is opened again. The rows were stored and are read again.
- In a store given as a URL (`s3://`, `gs://`, `az://`, `file://`), names that differ after a `#` or `?` have tables of their own. The second one failed at its first flush, after its rows were committed.
- CRDT merges no longer drop concurrent register values, and two writes to a CRDT before a flush merge instead of overwriting. A last-writer-wins register no longer loses a write to its own earlier one when the clock was set back.
- Committed rows that lack a required value no longer block every flush after recovery. They are kept, and later writes are held to the declaration.
- A `NOT NULL` declared on primary after a fork was created no longer blocks the fork's flushes. The fork's writes are not held to it; promoting a row without the value is refused.
- Compaction no longer drops a relationship type's stored edges from traversals when a storage lookup fails. A transient error made it replace the stored adjacency with the newest changes only. The edges stayed in the main edge table; stores already affected are not repaired by this release.
- Recovery no longer takes an unreadable table version for "not yet published", which could apply an interrupted bulk load twice.
- Pending index rebuilds are no longer dropped when their queue cannot be read at open; the open fails instead.
- A `localtime` in a declared `TIME` property no longer reads as `null`. The stored value was intact and is read again after upgrading, unless a statement copied the `null` over it.
- A label that primary declares after a fork was created is readable and writable on the fork. The fork's own rows of it are moved to the label's table when the fork is next opened for writing.
- A snapshot no longer fails for tables whose names hold 37 or more letters beyond ASCII.
- An open refuses a write-ahead log path that is a regular file. It read as an empty log.
- **Compaction no longer deletes files that forks still read.** It did once they were older than `version_retention` (7 days by default), if the store was opened by another path than when the fork was made: through a symbolic link, by a relative path, as `file://`, or with `//`, `/./` or `/../` in it. It could also delete the starting version of a fork that was being created at that moment. Primary never lost data. The first writable open now pins the versions all forks start from, before compaction can run. **Files already lost cannot be restored**; `uni fork check` finds such forks.

### Strings stored as other types

A statement that bound a string to a variable of its own could store it as another type. The code is the same in every tagged release, from 0.1.0 to 6.0.0; the effect was confirmed on the published wheels from 2.3.0 to 6.0.0.

- **What was changed.** A string that is itself a JSON value: numbers without a leading zero (`'123'`, `'-1'`, `'1.50'`, `'1e5'`), `'true'` and `'false'`, `'null'`, and text such as `'[1,2]'` or `'"x"'`. `'007'` (it is not valid JSON), `'NaN'` and ordinary words were kept. Text that reads as a map (`'{"a":1}'`) was usually refused, because a map cannot be an undeclared property.
- **Where.** The string had to be an element of a list that `UNWIND` expanded: a parameter, a comprehension, a `collect()`, or a literal list of mixed types. `CREATE`, `MERGE`, `SET` and `SET +=` then stored the other type, on nodes and relationships, and a `MERGE` on the string looked for the other value. A property of an unwound map (`UNWIND $rows AS r CREATE (:A {code: r.code})`), a literal and a plain `$param` were stored correctly, as were bulk loads and `COPY FROM`.
- **On a property declared `STRING`** the statement mostly failed, with "declared String but got an incompatible value". Two cases were stored wrong without an error: `'null'` was stored as `null`, and a quoted text such as `'"x"'` lost its quotes. Releases before 2.0.0 did not check the type.
- **Reads were affected too, with nothing stored wrong.** An undeclared relationship property and a property declared as any value (`CypherValue`) read a stored `'123'` as `123`. They read correctly again.
- **It cannot be undone automatically.** A stored `123` does not say whether it was written as `'123'` or `123`, and `'1.50'` and `'1e5'` lost their spelling. Reload the affected values from their source. This lists every value of a property that should hold text and does not; use your own label and property, or a relationship pattern:

  ```cypher
  MATCH (n:A)
  WHERE n.code IS NOT NULL AND (n.code STARTS WITH '') IS NULL
  RETURN id(n) AS id, n.code AS stored
  ```

  A `'null'` was not stored at all, so look for `n.code IS NULL` too, and text that lost its quotes cannot be told from text that had none. Where every such value was a whole number written without a leading zero, a plus sign or spaces, `SET n.code = toString(n.code)` on those rows restores the text.
- **Declare such properties `STRING`.** The write check refuses any other type.

### Lists returned by a subquery

In releases 4.0.0 to 6.0.0, a list built by `collect()` lost its value when `CALL { }`, or another subquery, returned it and its encoding took 1 KB or more: nine strings of 120 characters, or about 400 integers (#372). Without the subquery, and for shorter lists, the result was right. 3.4.0 and earlier are not affected.

- **In a query** the caller got nine bytes in 5.0.0 to 6.0.0 and `null` in 4.x. `size()` and `reduce()` in the same query read those too, so counts were wrong without an error.
- **In a write**, `CREATE`, `MERGE` and `SET` stored the nine bytes, or in 4.x nothing, in place of the list, on undeclared properties and on properties declared as any value or as bytes. A property declared as a list refused the write in 5.0.0 and later.
- **The nine bytes are a number without a meaning outside the query that wrote them.** Reading them, or any other `BYTES` value that begins with the byte `0x0F`, could fail with "a handle escaped". Stored bytes are now always read as the bytes they are.
- **The lists cannot be recovered.** Find the properties, and load them again from their source. The bytes are `0x0F` and a small number, so this query finds them (Python; use your own label and property, or a relationship pattern):

  ```python
  refs = [b"\x0f" + i.to_bytes(8, "little") for i in range(1, 1_000_000)]
  session.query("MATCH (n:T) WHERE n.v IN $refs RETURN id(n) AS id", {"refs": refs})
  ```

  A list that was stored inside another list is found by `WHERE any(x IN n.v WHERE x IN $refs)`, on a property that holds lists.

  The number restarts with each process and grows by one with each large list. Raise the bound for a process that ran for a long time. In a store written by 4.x look for `n.v IS NULL` where a list is expected.

### Names that differ only in case

Up to 6.0.0 some lookups ignored case and others did not, and nothing was changed on write: a vertex created as `(:paper)` is stored with the label `paper`, also where `Paper` is declared, and both names could be declared side by side. `MATCH (n:paper)` then read the vertices of `Paper` and left out those labelled `paper`. Relationship types were matched exactly on most read routes. With `strict_schema` on, a relationship written as `knows` where `KNOWS` is declared was stored as `KNOWS`.

7.0.0 rewrites nothing. The same store now answers `MATCH (n:paper)` with the vertices labelled `paper`, and `MATCH (n:Paper)` with those labelled `Paper`. These queries list the names of a store that differ only in case:

```cypher
MATCH (n) WITH DISTINCT labels(n) AS ls UNWIND ls AS l
WITH DISTINCT l WITH toLower(l) AS folded, collect(l) AS names
WHERE size(names) > 1 RETURN names
```

```cypher
MATCH ()-[r]->() WITH DISTINCT type(r) AS t
WITH toLower(t) AS folded, collect(t) AS names
WHERE size(names) > 1 RETURN names
```

Compare the names in use with the declared ones too (`CALL uni.schema.labels()`): a label in use that is declared only in another case is listed by the first query only if vertices with the declared spelling exist. To move vertices to the declared label:

```cypher
MATCH (n:paper) SET n:Paper REMOVE n:paper
```

This holds them to the constraints of `Paper`. A relationship cannot change its type; create it again with the other one.

### Wrong answers

#### Forks, read-only handles, search, Locy and algorithms

- **A reopened fork keeps its relationships and labels.** When every session of a fork was dropped and the fork was opened again, a relationship of an undeclared type between vertices that the fork had written and flushed was missing from its answers: `MATCH (a:Tip)-[r:SHORT]->(b:Tip)` returned only what the fork had inherited. `labels(n)` of such a vertex was empty in a traversal or, once primary had given the same id to a vertex of its own, that vertex's labels. In 6.0.0 too. The stored rows are right and are read correctly after upgrading.
- **A read-only handle sees the first rows of a label or relationship type it had asked for before they were flushed.** One that had queried the label before the writer's first flush of it returned no rows for that label until it was opened again, whatever was flushed later. In 6.0.0 too.
- A read-only handle that had read unflushed commits from the write-ahead log when it opened forgets them when a snapshot is restored; it went on returning rows the restore had removed.
- A read-only handle finds relationships of an undeclared type between vertices that were flushed after it was opened. They were missing until it was opened again. They were also missing for a moment after a bulk load or a restore, on every handle.
- `SHOW` and `EXPLAIN` work in a session's Locy program. They failed with "DDL/Admin operations should be handled separately".
- `datetime()` in a statement read through a cursor is the time the statement started, not the time of the first read.
- Which of several equally good `BEST BY` rows a recursive rule keeps no longer depends on the order they are read in.
- A recursive `MSUM` that reaches NaN through infinities converges. It ran until the iteration limit.
- A Locy `=` or `IN` compares nested values, points and zoned times as Cypher does, and `<` answers null for values with no order.
- A transaction no longer sees relationships that were created and deleted again after it began. Counts, degrees, traversals, variable-length and shortest paths, `EXISTS` and `COUNT` subqueries and algorithms showed them once a flush, a compaction or a cold read had moved the deletion out of memory.
- A transaction keeps seeing a relationship that was unflushed when it began, also after another transaction updates it and the update is flushed.
- A deleted relationship no longer reappears after a compaction that ran while a query was loading the same relationship type.
- A database with a label or relationship type such as `` `a:b` `` or `` `a,b` `` can be forked. Fork creation failed with "Branch segment ... contains invalid characters", and tagging a fork failed for a name with a letter beyond ASCII. A name with `?` still cannot be used through a fork of a store given as a URL.
- Fork promote recognises a primary vertex by its `ext_id` before primary has flushed it.
- Fork promote removes from a primary vertex every property the fork no longer has, also while primary's row is unflushed, and replaces a CRDT that was removed and written again on the fork instead of merging it with primary's.
- Fork promote no longer duplicates vertices that were bulk-loaded, unflushed on primary or carry a map property. The first writable open after upgrading scans each label table once to register vertices bulk-loaded by earlier releases.
- Graph algorithms project a vertex under the labels it has now. A relabeled vertex could be projected under its old label, and one deleted before a flush was projected still.
- `uni.search` keeps `weights` when the sparse arm finds nothing, and `reranker` works on multi-vector and sparse queries.
- `similar_to` scores each row with that row's own query, by its own node's index. When the query differed per row (`MATCH (d:Doc), (q:Query) RETURN similar_to(d.text, q.text)`, also in Locy rules), every row of a batch got the score of the first row's query. The same went for the kind of comparison, and for the label's index, metric and embedding model after `MATCH (d:A|B)`. `similar_to([a.text, b.text], ...)` looked both up under `a`.
- `similar_to` finds the full-text score of every row. A row that ranked below the 1,000 best matches of its label scored 0.
- A shared Locy classifier cache no longer serves values of a previously registered calibrator, and EXPLAIN reports the raw probability of a cached output.
- `allPairsShortestPath` returns distances instead of NULL, and `harmonicCentrality` returns `0.0`, not `-0.0`.
- `CALIBRATE` and `VALIDATE` leave out rows whose `TARGET` is null. They counted as negative examples, which skewed the fitted calibrator and the metrics. The new result field `n_unlabelled` says how many were left out.
- `CALIBRATE ... METHOD conformal` reports quantiles above 0.5 in `confidence_band_quantile`; it reported 0.5.
- `EXPLAIN RULE` reports a failed entity lookup instead of explaining without the entities, and no longer attributes a fact to a clause whose yielded value it could not compute when another clause's value matches.
- Cancelling a statement or its timeout stops the Rhai, WASM, Extism or Python code it runs. The guest used to go on to its own limit, and a Python function that never returned held the query and the interpreter for good.
- A monotone aggregate that a plugin registers works in a recursive rule. The program compiled and then failed with "non-monotonic aggregate" while it was planned.
- Fork diffs fill `changed`: an edited row is paired by its label and `ext_id`, or by the inherited id when one side is the other's ancestor.
- **Promoting a fork again no longer duplicates rows** of a label with an expression or MUVERA index, or rows that lost a property. The recorded content UID covered the computed columns and the removed property, so it matched no row. It covers neither now; rows recorded by an earlier version are recorded anew when they are next written.
- `similar_to` scores sparse-vector properties (dot product) and `LIST<VECTOR>` properties (MaxSim), and takes a sparse vector as a parameter.
- A sparse vector written as a `{indices, values}` map is found by `uni.sparse.query` and `uni.search`. A malformed map is a type error.
- `uni.fts.query` finds unflushed rows of a label that has no index file yet by the analyzer the index declares, as it will after the flush: `quick` finds `Quick`.
- Locy: `DERIVE (NEW x:L {..})` stores the properties. A vector or list feature reaches a classifier as a vector, not as null. A recursive `REQUIRE` can bound `MAX`, `MIN`, `COUNT` and plugin aggregates.
- Locy programs read session parameters as `$session.<key>`, `MCOUNT(*)` parses, and `EXPLAIN RULE` works on a rule with a row count beside another fold.
- **Vector searches rank by the declared metric in every state of the index.** During a rebuild, or after a crash or a failed build, a cosine or dot index ranked, scored and filtered by L2, with no error. The declared embedding model and IDF setting hold in every state too.
- **Full-text search finds every match.** It found too few rows, or none, when many better-ranked rows had been edited, deleted, relabeled or moved out of the filter: 300 edited rows hid 20 matches. JSON full-text indexes and forks are included.
- **Full-text search on a label that is not flushed yet, while another one is**, missed matches and ignored phrases, `AND`, `-word`, punctuation and the index's analyzer. It gives the rows and scores that it gives after the flush.
- Full-text search no longer prefers weaker, newly written rows to better indexed ones.
- Multi-vector search returned too few flushed documents when 1,000 or more documents had unflushed changes, or when a few documents with many vectors filled the index's answer.
- Text and vector search on a fork of a fork made by a release before 5.0.0 failed with "Not found". Opening the fork once from a writable handle corrects it.

#### Constraints and writes

- A pattern comprehension has each row's own answer when what ties it to the row is a relationship, a value in one of its property maps or an inline `WHERE`. `MATCH ()-[x]->() RETURN [()-[x]->(t) | t.n]` gave the first row's list to every row.
- A property map on an outer element works in every subquery. `MATCH (a) RETURN COLLECT { MATCH (a {k: 1})-->(b) RETURN b }` failed with "No field named a.k" unless the statement read `a.k` elsewhere.
- `OPTIONAL MATCH ... WHERE` keeps its `WHERE` in a statement that calls an administrative procedure such as `uni.admin.compactionStatus()`. The condition had no effect there, and a relationship matched before was any relationship.
- `DISTINCT`, grouping and `UNION` tell all values apart in a statement that calls an administrative procedure. `['a,s:b']` and `['a', 'b']` counted as one value there.
- A variable whose name holds a dot, such as `` `d.e` ``, is that variable everywhere. `DELETE` of such a relationship deleted nothing, `SET` returned the old value, `MERGE` from such a node created a duplicate, and a relationship matched twice was any relationship inside a subquery.
- Arithmetic on a boolean, or `-`, `*`, `/` and `%` on a text, is refused as `InvalidArgumentType` before a row is read, where the types are known by then: `RETURN 'ab' % 2`, `any(x IN ['ab'] WHERE x % 2 = 0)`. The error named column types. `null + null + 1` is `null`; it failed.
- `n['_vid']`, `n['_labels']` and the other system fields, selected by key, are the same in a write clause as in a read; they were `null`.
- `map[null]`, `node[null]` and `relationship[null]` are `null` in a write clause, as they are in a read. `CREATE` and `SET` refused them with a type error.
- A batch insert compares its keys with rows of its own label only, and by value. An unflushed `:Company {email: 'x'}` refused a `:Person {email: 'x'}`, and two different vectors of one length were duplicates.
- A key that `SET` or `REMOVE` took from an edge is free at once. The edge kept it until the next flush.
- `REMOVE` of a property a `CHECK` names is accepted, as leaving it out is.
- A property written after the statement changed the labels of its node can have any type in the clauses after it. `MATCH (n:A) REMOVE n:A SET n.v = 'five' RETURN n.v` could return `null` where `A` declares `v` an integer, and failed when one of the writes was in a `CALL` or `FOREACH` body.
- With two flushes pending, a relabeled vertex is seen with its new labels by endpoint checks, deletes and bulk loads.
- Edges of a flush that failed or was cancelled (a statement timeout, a dropped future) stay readable. Later flushes hid them until the database was reopened.
- `SET n:Label` is refused when the label declares a property with a type that cannot hold the vertex's value. It was accepted, and the next flush failed for every write in it.
- `MERGE` no longer duplicates a relationship that is stored but not in memory, for example after a reopen.
- `MERGE` compares the labels and properties of a node that has no variable. `MERGE (a)-[:T]->(:B {k: 7})` was taken as matched, and created nothing, if `a` had any `T` relationship to a `:B`; with an undeclared label, or with a second label, any neighbour was enough.
- A key that an earlier `MERGE` created can be merged again after its node was deleted or got another value. The commit failed with "MERGE key already committed by a concurrent transaction" until the next flush.
- A transaction keeps seeing an edge that a later transaction updated.
- Removing a label an edge type requires is refused for stored edges too.
- Each row of a writing clause sees the writes of earlier rows, in `SET`, `MERGE`, `FOREACH` and writing `CALL` subqueries.
- Every label of a multi-label vertex is auto-embedded, not only the first.
- Values written outside Cypher are stored in their declared form, so their identity does not depend on the write path.
- A flush replaces an updated vertex's inverted-index terms, and a `SET` keeps the vertex's `created_at`.
- The pre-image a trigger or CDC output gets of a flushed vertex is its newest version. With several versions in storage it could be an older one, and an update of a flushed vertex without a declared label, or given one by the same transaction, was reported as a create.
- The event rows of a commit are in a fixed order, by id within each kind.
- One trigger whose predicate does not compile no longer keeps the other triggers from firing, for a bulk load or during recovery. `recovery_trigger_skips()` lists it.

#### Values and types

- **`lag` and `lead` return their default as it was written.** A default of another type than the argument was cast to the argument's type without an error, also in 6.0.0: over an integer property, `lag(n.i, 1, 0.5) OVER (ORDER BY n.i)` gave `0` for the first row, and a default of `true` gave `1`. A text failed. The default can also be any constant expression, such as `date('2020-01-01')`.
- **A built-in function or an expression means the same wherever it stands**: in `RETURN`, `CREATE`, `SET`, `FOREACH`, `CALL` arguments, `UNWIND`, a window, a Locy rule or `QUERY`, and the body of a declared function. Each had functions, null rules and conversions of its own; `toInteger([1])`, for example, was an error in one and null in the next.
- A simple `CASE` in a write clause compares with `=`: `CASE 1 WHEN 1.0` matches, and `CASE null WHEN null` does not.
- `WHERE null` keeps no row; it failed to plan.
- `left()`, `right()` and `trim()` answer text that compares. `WHERE left(n.s, 2) = 'ab'` was false for equal text and dropped every row, `<` gave null, and `IN` and `+` failed.
- A function gives one answer whatever its argument is: a constant, a declared or an undeclared property, or an expression such as `head([x IN xs | x])`. With the last, `trim`, `left`, `abs` and others failed to plan, and `log()` was the logarithm to base 10.
- `sqrt`, `log`, `log10`, `asin` and `acos` give null outside their domain, as openCypher says; they gave `NaN` or an infinity. `ln()` works everywhere.
- `trim`, `lTrim` and `rTrim` remove every kind of white space, not only spaces.
- `replace()` with a null argument is null, and `nullIf(1, 1.0)` is null.
- `[null, 1.0 + 1.0]` is a list; it was an internal error. A list or map literal can hold a list comprehension, `reduce` or a subquery among its items.
- `(-9223372036854775808)` in parentheses is the smallest integer; it was a syntax error.
- `x % -1` is 0 for the smallest integer; it failed with an overflow.
- In a Locy rule, `abs()` of an integer is an integer, and `reverse()` of a list a list.
- **A null stays null once it is flushed.** In a `JSON` (`CypherValue`) column, and for an undeclared property set to `null`, `n.v IS NULL` became false and `count(n.v)` counted the row after a flush, on nodes and in every release up to 6.0.0. A property that a row never had was affected too in a declared column. Existing stores read correctly without a rewrite.
- A map with the keys `nodes` and `relationships` is a map. It was read as a path in ordering, in results and from storage.
- A number, date or point that a target cannot hold is an error on every route: an integer beyond `INT32`, a date beyond the 32-bit day range, a number beyond `FLOAT32`, a point without a coordinate. Some routes stored `null`, a wrapped number or `0.0`.
- A value reads the same before and after a flush. An unflushed one was read as it was written, a flushed one in the declared type.
- A list of small integers in a log written by an older release is replayed as a list, not as bytes.
- `DISTINCT`, grouping, `UNION` and `count(DISTINCT x)` treat two equal lists of 1 KB or more from `collect()` as one value. Each was a value of its own.
- `DISTINCT` and grouping treat equal maps as one value when a number is an integer in one and a float in the other (`{a: 1}` and `{a: 1.0}`), as they do for lists. `PARTITION BY` does so for numbers, lists and maps; it made a partition of each.
- A list from `COLLECT { }` can be imported into a `CALL { }`. It failed with "value_to_single_row_array: built Utf8".
- A string that a subquery returns reaches a plugin function that declares a string argument. It failed with "expected Utf8 array, got LargeBinary" (#375).
- A plugin that takes any value receives a large collected list itself, not a reference to it.
- A list of small integers is read as the list. `[2, 5]` came back as `5` and `[0, 1]` as `null` from the end node of a variable-length or untyped relationship, from a pattern comprehension, and from an undeclared property of a declared label at the end of a relationship. The stored value was right.
- `MERGE` on a date, time, duration, byte or vector value taken from a variable or a parameter finds the node that holds it. It compared with `null`, so each run created another node.
- **`MERGE` on a point finds the node that holds it.** It never did, so every run created another node. `MERGE` on a `datetime` finds the same instant in another offset. Nodes made twice stay; `MATCH (n:Place) WITH n.at AS at, count(*) AS c WHERE c > 1 RETURN at, c` lists the points that have several.
- `MERGE` on a property declared as any value works once the label has been flushed; it failed with "could not convert to literal".
- `NaN` and the infinities survive a list comprehension; they became `null`.
- A `datetime` with an offset within a day of either end of the range (1677-09-21, 2262-04-11) shows the right local time; it wrapped around to the other end.
- A `time` or `datetime` with a zone that crosses `CALL { }` or `COLLECT { }` stays one; it became a map.
- `datetime()`, `date()` and the other constructors without an argument give one instant for the whole statement, in `CREATE` and `SET` values, subqueries, Locy rules, trigger predicates and declared functions too; each read a later clock. Only the `realtime` functions, such as `datetime.realtime()`, read the clock at each call.
- `crdt_decode_mode: Lenient` holds inside `EXISTS`, `COUNT`, `COLLECT`, pattern comprehensions and `UNION`; a stored CRDT that does not validate was refused there.
- `Bytes` values keep their bytes as parameters, in `properties(n)`, through `WITH`, `CALL { }` and statements that write. Short values that happened to spell another value were read as it: `RETURN $b` with the bytes `02 05` returned `5`. Two stored `Bytes` that open like the same encoded value no longer compare as equal.
- A binary vector passed as a parameter stays one; it became a list.
- `DERIVE` stores bytes, durations and binary vectors as such, not as their text.
- `CASE`, `coalesce` and `nullIf` keep each value's type; mixed branches were turned into text.
- A stored value that does not decode is an error, not NULL, in Locy facts and model features, `id()`, `length()`, `similar_to`, procedure arguments and a vertex's undeclared properties.

#### Matching and filtering

- **A traversal that runs while a flush finishes no longer misses the newest relationships.** The answer was too small, without an error, and the next read was right again.
- Declared procedures, `uni.periodic.submit` and `uni.periodic.iterate` run on a single-threaded tokio runtime. A declared procedure panicked there, and the other two were refused. A declaration made on a fork is recorded in the database's graph there too.
- A statement may begin with a call of a plugin's procedure or algorithm and then write, as in `CALL p.rows() YIELD x CREATE (:Row {x: x})`. It was refused as a schema or administrative procedure.
- `PROFILE` and a cursor over a statement that combines a write clause with a schema procedure return the error `query()` gives; they panicked.
- `YIELD x AS y` in a procedure call inside a query returns the value under `y`; it returned `null`. A standalone `CALL` was right.
- A loop variable of a comprehension, quantifier or `reduce` hides an outer variable or parameter of the same name everywhere. `[n IN xs WHERE n.g > 1]` could read the outer `n.g` in a statement that writes or calls an administrative procedure and inside `EXISTS`, `COUNT` and `COLLECT`, and `[x IN [1] | x]` could read `$x`.
- A `null` from `endNode()`, `startNode()` or an unwound list is no node in `EXISTS { }`, in a pattern predicate and in a pattern comprehension. The name was taken as unbound there, so the pattern matched any node.
- Quantified path patterns find stored edges on hops in the other direction.
- `COUNT {}` and `EXISTS {}` over a declared label no longer return 0 or false (#365).
- `DISTINCT ... ORDER BY` keeps its order when the query spills to disk.
- A `WHERE` on a later `MATCH` drops the rows it rejects when its variable comes from an earlier `OPTIONAL MATCH`. The row came back with the variable NULL. The same holds for `n:A OR n:B` and `type(r) = 'A' OR type(r) = 'B'`.
- `type(r) = 'A' OR type(r) = 'B'` narrows the types the pattern names instead of replacing them, and is no longer lost after `WITH ... LIMIT`, an aggregation or a `CALL`.
- A name reused after a `WITH` that dropped or renamed it means the new variable: in a `WHERE`, in `type(r)`, in a join with an `UNWIND` list, in the properties that are read, and in a predicate inside `CALL { }`. The old one was filtered, or the values were NULL.
- `ORDER BY a.x` after `WITH b AS a, a.x AS y` sorts by the new `a`, not by `y`.
- `OPTIONAL MATCH` keeps every entering row, duplicates included, when its pattern starts from a node it finds itself. It also keeps a row whose already bound relationship is NULL, one a label on a repeated node rejects (`OPTIONAL MATCH (n:A)-->(), (n:B)`), and the node it walks back to.
- `OPTIONAL MATCH (n:A|B)` no longer adds a NULL row for each of the labels that has no node.
- `MATCH (n)` on an `n` that is NULL drops the row.
- A relationship matched again by two later clauses matches only itself; the second one matched every relationship. A clause may walk a relationship that an earlier clause walked anonymously.
- An anonymous relationship to an already bound node is not matched twice: `(n)-->(n)--(m)` reused a self-loop.
- `MATCH (n)-[:T*0..]->(m)` matches nodes of any label at length zero when `T` declares its endpoints, and `MATCH (n) OPTIONAL MATCH (n)-[:T]->()` keeps nodes that are not a declared source.
- `WITH DISTINCT r` on an undirected `()-[r]-()` returns each relationship once.
- `CALL { ... UNION ... }` returns its columns; the query failed or kept one row per input row. A variable the body binds but does not return no longer reaches the enclosing query.
- A storage read that fails is an error, not an empty answer, in these places: the adjacency a traversal reads, exact L1 vector search, a property read by a row-evaluated expression, `validAt` or `ORDER BY`, and the merge-mode baseline of `promote_from_fork` (which turned off conflict detection and deletes).
- `LIMIT $k` and `SKIP $k` work in prepared statements and under `PROFILE`.

### Other fixes

- A lookup on an indexed property reads only its rows while the index is being rebuilt. It read the whole label for as long as the index was `Building` or `Stale`. Indexes on `DATETIME` and other properties indexed through a derived key still wait until they are `Online`.
- `EXPLAIN` of a very long statement stops at the timeout, and long chains of `AND`, `OR` and `+` plan faster.
- OGM: an assignment that validation refuses no longer marks the entity as changed. An unknown field name made every later `commit()` raise.
- OGM: `filter()`, `filter_by()`, `order_by()` and `eager_load()` after `traverse()` work on the nodes reached. A filter returned nothing or was refused.
- A write that reads one element of a long list or map parameter per row (`UNWIND $rows AS i CREATE (:N {v: $l[i]})`, and the same in `MERGE`, `SET`, `FOREACH` and `CALL {}`) no longer copies the whole parameter for every row. Time was proportional to rows times length. `WITH $l AS l` in front no longer changes that (#370).
- A value that nothing reads after it is no longer copied into every row an `UNWIND`, `MATCH`, `CALL` or list comprehension makes. One unread 256 KiB value cost about 280 MiB at 1,024 rows. A value that is read after an `UNWIND` or a reading `CALL {}` is still copied per row, but in batches of about 16 MiB (#373).
- A database that is shut down frees its memory. Every open and shutdown kept about 0.8 MiB (#371).
- `RETURN m.a, m` for a map `m` returned null for `m.a`, and `m['a']` failed. `SET n.t = 'x'` on a variable that is null in every row (`WITH null AS n`) failed when the statement also returned it; it does nothing.
- **A pattern in a subquery could match the wrong elements**, in `EXISTS`, `COUNT`, `COLLECT` and pattern comprehensions:
  - After an unnamed node or relationship outside, one inside counted as the same: `MATCH (a)-->() RETURN COUNT { MATCH () }` returned 1.
  - After a second clause that reused a relationship variable (`MATCH (a)-[r]->(b) MATCH (a)-[r]->()`), `r` inside matched the other relationships instead of `r`.
  - An outer variable from `UNWIND` whose name starts with `_` or contains a dot was free inside, and matched every node.
- A write clause after a second `MATCH` that reuses a relationship variable failed with "declared as non-nullable but contains null values". A subquery in a write clause that names an outer relationship failed too. Both work.
- `WITH null AS n MATCH (n)-[r]-(m) RETURN r` panicked; it returns no rows.
- **In a statement that calls an administrative or schema procedure, the other clauses did not see the matched elements.** After `MATCH (n)-[r]->(m) CALL uni.admin.compactionStatus() YIELD l1_runs`, `RETURN n` was a number, everything about `r` was null, `COUNT { MATCH (n) }` counted every node, and a named path panicked. They answer as in any other statement.
- `CALL { RETURN rand() AS r }` runs once per row. Rows with equal values shared one result.
- A write clause or a shortest-path pattern in one statement with a built-in schema or administrative procedure (`CREATE (:A) WITH 1 AS x CALL uni.schema.createLabel(...)`) panicked. It is refused before anything runs; use two statements.
- `FOR UPDATE` takes its row lock however the two words are written. With a line break, more than one space or a comment between them, the lock was silently not taken.
- A `NOT NULL` auto-embedded column can be bulk-loaded and works with `defer_embeddings`. A row without source text is still refused.
- Indexes left `ONLINE` or `BUILDING` with nothing built are rebuilt at the next writable open, and a failed build is listed as `FAILED` or `STALE` instead of `ONLINE`.
- Compaction starts as soon as a flush reaches `max_l1_runs`; frequent flushes used to stall writes for seconds. Compacting a label with a JSON full-text or multi-vector index no longer hangs.
- `flush_stream_timeout` bounds the time without progress, so a slow flush that keeps committing is not abandoned; a flush still ends after 15 times the timeout in all. The first write of a flush to a table on an object store checks that table, where it listed and checked every table of the store (#355).
- Session plugins are found by transactions, prepared statements, Locy and rule registration.
- Plugin functions, `CASE`, list comprehensions and other expressions work in `CALL` arguments and in property values.
- The `uni.temporal` functions work in `MERGE`, `FOREACH`, `WITH RECURSIVE` and a `YIELD`'s `WHERE`.
- A comprehension, quantifier or `reduce` can be indexed, sliced and used as a `CASE` operand, and may read a variable the `WITH` before it does not project.
- A Locy model call works inside `CASE`, `IN`, an index and other expressions, not only under operators, calls, lists and maps.
- A predicate of any shape over the rows entering a `CALL proc()` filters them before the call.
- Zero-argument plugin procedures, functions and aggregates can be called.
- `uni.periodic.list` and `elementId()` over a computed expression work, and `uni.system.statistics_refresh` refreshes statistics.
- A background job scheduled with `Schedule::Once` or `Schedule::Manual` runs once. After it succeeded, it ran again each time the database was opened. One that failed or was interrupted still runs at the next open.
- Rules inside an `ASSUME` body can invoke the program's models. `USE module` resolves registered modules.
- **Window functions read any expression and stand in any expression** of `RETURN`, `WITH` and their `ORDER BY`: `1 + max(size(n.l)) OVER (PARTITION BY n.a + n.b)`. Many failed with "No field named", and two windows whose texts differ only in parentheses shared one result.
- **`row_number`, `rank`, `dense_rank` and `ntile` give ordinary integers.** `rank() OVER (ORDER BY n.i) * -1`, a comparison with `-1` and a `CASE` with a negative branch failed with "Can't cast value -1 to type UInt64".
- **A subquery can stand beside an aggregate**: `RETURN n, count(*) + COUNT { MATCH (n)-->() }` failed. A variable the subquery mentions must be a grouping key; with only `n.g` as a key it is refused with `AmbiguousAggregationExpression`.
- **Two expressions in one clause no longer share a result because they look alike.** `RETURN sum((n.a + n.b) * n.c), sum(n.a + n.b * n.c)` returned the first sum twice, and so did pairs that differ in `1` and `1.0`, in the text of a string, or in the body of a `COUNT { }`. The same held for grouping keys, sort keys and window functions, and for a variable called like an expression, such as `` `count(*)` ``. The names of result columns have not changed.
- **A grouping key can be part of a larger expression in `ORDER BY`**: `RETURN n.a + 1, count(*) ORDER BY (n.a + 1) * 2` failed.
- An aggregate with `OVER` works in a statement that also calls an administrative procedure; it panicked.
- `pow` accepts integers and returns a float. `uni.bitwise.shiftLeft` and `shiftRight` can be called, and refuse a shift outside 0 to 63. The bitwise functions accept a column beside a literal, and give null for null.
- DDL `DEFAULT` values apply to new rows on every write path. A default must be a constant and is stored in the declared type. An explicit `null` is kept, existing rows are not filled, and a default of a schema stored by 6.0.0 has to be declared again.
- OGM: `Field(alias=...)` and `eager=True` work, `Vector[N] | None` fields are nullable, and edges can be created between nodes added in the same transaction. A failed commit detaches the nodes it had created, and an error raised after a successful `commit()` no longer detaches the committed ones or is replaced by `UniTransactionAlreadyCompletedError`.
- `uni import <name>` runs the importer it names.
- Parse time no longer doubles with each level of nested relationship patterns, function calls or list literals, in valid or malformed queries.
- Queries nested under a map key or in variables named `end`, nested `LIST<...>` types and chained `ASSUME ... THEN ASSUME` programs are refused at 200 levels instead of overflowing the stack. Many uses of a property or label named `case` in one query are no longer refused.
- A long chain of clauses, `UNION` branches or operators no longer crashes the process (#374).
- Graph algorithms no longer overflow the stack on long chains, and `uni.algo.maxMatching` no longer takes exponential time on some graphs. `uni.algo.betweenness` is right with more than 2^64 shortest paths.
- `ORDER BY` over non-ASCII strings, non-ASCII temporal text and a `CHECK` on a non-ASCII property no longer panic.
- Graph-compute calls no longer fail for good after 65,535 sessions.
- Python threads sharing a bulk writer or an appender, and async getters during a load with `on_progress`, no longer freeze the interpreter. An error in a progress callback goes to `sys.unraisablehook`; it was dropped.
- `AsyncSession.cancel()` no longer waits for the query it cancels, and leaving an async transaction block stops a statement still running on it.
- `fetch_many(n)` no longer reserves memory for `n` rows up front.
- A `Duration::MAX` timeout or a TTL past the year 9999 means no limit; both panicked.
- A traversal no longer deadlocks with a write on another thread in the same transaction.
- Variable-length patterns over an undeclared relationship type honour the time limit, the memory limit and `LIMIT`. They listed every path first.
- `PROFILE` returns the warnings of its statement, and `QueryMetrics` has the parse and plan times and `plan_cache_hit` on every route. `queries_executed` and `total_queries` count statements in transactions, cursors and prepared statements.
- A statement can end with a `CALL { }` that returns nothing.
- `PROFILE` reports the rows and time of eight kinds of operator that read as 0, among them Locy generators and model calls, conflict detection and plugin storage scans (#363).
- An index declared with `uni.schema.createIndex` before its label has rows is built at the first flush. `CREATE INDEX ... ON (n.m.a.b)` records the whole path; it recorded `m.b`.
- Creating a JSON full-text or multi-vector index over flushed rows, rebuilding a label's indexes and compacting a label no longer drop the label's other indexes until the next flush.
- `IF NOT EXISTS` no longer replaces an inverted, JSON full-text or sparse index, and `DROP INDEX IF EXISTS` succeeds when there is none.
- `SHOW INDEXES` and `uni.schema.indexes()` name inverted, JSON full-text and sparse indexes, `uni.schema.constraints()` fills `target`, and `get_label_info` leaves out the engine's own columns.
- `updated_at()` is no longer earlier than `created_at()`, and both work on undeclared labels and on flushed relationships.
- `btic_lo` and `btic_hi` raise an error for a bound outside 1677 to 2262; they returned a wrapped value.
- The warning about the default bound of 100 hops is raised for undeclared relationship types too.
- The ids that `bridges`, `articulationPoints`, `mst`, `maxMatching` and `dijkstra` yield are declared as integers, which they are.
- Forks: two forks can use one tag name, and `list_fork_tags` and `untag_fork` see the fork's own tags only. `tag_fork` flushes the fork first. An interrupted drop is finished at the next open, also when a table is gone, and stays pending, with the tags named in the log, while a tag blocks it.
- `promote_from_fork` on a read-only handle fails with `ReadOnly`, `Session.flush` errors keep their type, and a refused registration of a WASM or Extism plugin is `InvalidArgument` and names the capability.
- `CREATE VECTOR INDEX` without `sub_vectors` builds the index. Over 256 or more flushed rows, or on a dimension that 16 does not divide (20, 50, 100), it was never built. Over fewer rows, it made every later compaction of its label fail.
- One index that cannot be built or brought up to date no longer stops a compaction, `db.indexes().rebuild`, the schema builder or a bulk load. The others are built; the one that failed is recorded `STALE`, and no longer `ONLINE` after a bulk load.
- Rebuilding an L2 or dot index on a multi-vector column no longer logs a failure. Such a column is searched exactly.
- Dropping several forks in parallel no longer fails at random and leaves forks half dropped. A crash while a fork wrote to a table for the first time no longer leaves a branch that no drop removes.
- Opening a fork of a store that was copied with a file tool logs a warning: the fork still reads the files of the original.

### Costs that changed

- **Lookups by id from an `UNWIND`** stay lookups when a pattern follows: `UNWIND $rows AS u MATCH (n) WHERE id(n) = u.id MATCH (n)-[:T]->(m)` read every vertex of the label. `uni.periodic.iterate` over 100,000 relationships took 6.1 s where it took 15.7 s.
- **Relationship types with a `UNIQUE` or `NODE KEY` constraint** take one read of their stored relationships, and 16 bytes of memory for each, so that compacted keys are found.
- **Opening a fork again** reads the labels of the vertices written since the fork was created. A read-only handle reads those of newly flushed vertices when it moves to a newer state.
- **Promoting a fork reads the whole label on primary** for rows the index of content ids does not hold, in a store that holds rows written by 6.0.0, and after a property was renamed or dropped. In other stores it reads only the unflushed rows.
- **The first writable open pins every existing fork** (281 ms for 40 tables with 5 forks each on a local disk) and builds the vector indexes that earlier releases left unbuilt. An index that fails again is recorded `FAILED` and not tried at the next open.
- While a fork cannot be pinned, compaction keeps the old versions of that table and logs a warning. Dropping the fork frees the space.

## Features

- **Indexes on more types.** A BTree, Hash or Bitmap index on these properties is built and used. It reads only candidate rows, and the predicate still decides. One that an earlier release recorded as failed is built at the next writable open.

    | Property | Served, against a constant or a parameter |
    | --- | --- |
    | `DATETIME`, `TIME` | `=`, `<`, `<=`, `>`, `>=`, `IN`, a property map |
    | `BTIC` | the `btic_*` predicates, `=`, `IN`, comparisons of `btic_lo` and `btic_hi` |
    | `POINT`, `POINT3D`, `GEOPOINT` | `point.withinBBox(...)`, `distance(p, c) < r` and `<= r`; not `=`, and not the z of a 3-D point |
    | a key of a typed map, `ON (n.m.k)` | `=`, `<`, `<=`, `>`, `>=`, `IN` for text, integer and float values |
- **Inverted and JSON full-text prefilters.** `ANY(x IN n.p WHERE x IN $list)` uses an inverted index, and `CONTAINS` on JSON uses a JSON full-text index. `uni.fts.query` searches JSON columns. `CREATE INVERTED INDEX` takes `OPTIONS {normalize, max_terms_per_doc}`, and full-text indexes take `with_positions`, which phrases need.
- **Window functions work in `WITH`**, also in its `WHERE` and `ORDER BY`. In an aggregating `WITH` or `RETURN` a window runs over the groups: `rank() OVER (ORDER BY count(*))`.
- **Unique constraints in the schema builder**: `.unique(...)` on labels and edge types, in Rust and Python. `uni.schema.createConstraint` accepts edge types.
- **An algorithm can return one row of text.** A plugin algorithm whose yields are all `string` returns them as its result, a string or a map, instead of a value per vertex, from every loader. See the [guide](https://rustic-ai.github.io/uni-db/plugins/graph-algorithms/#returning-one-row-of-text) (#376).
- **Python plugins take and return dates, times and durations**: `date`, `localtime`, `time`, `localdatetime`, `datetime` and `duration` are type names for arguments, results and yields of functions called row by row, aggregates and procedures, sync and async. They arrive as the types a query returns, nanoseconds and months included, and a value of another type is a type error.
- **`null_handling`** can be declared by Rhai and Python plugins, in `scalar_fn`, `aggregate_fn` and `procedure` of the sync and async API.
- **Plugin management**: `Uni::plugins()` and `Uni::remove_plugin` cover plugins from every loader and are available in Python.
- **Limits for guest plugins**: `UniConfig::plugin_limits` for the database, `limits=` on every Python load method, and options of `uni plugin install`. A host can raise the operation budget of a Rhai script (#377).
- **`Session::cancel_handle()`** cancels a session's queries from code that has no access to the session.
- **`UniBuilder::function(name, f)`** registers a custom function before the open, so trigger predicates can call it during recovery. `recovery_trigger_skips()` lists triggers that missed recovered commits.
- **Triggers can call plugin scalar functions and custom functions** in their predicates.
- **Cache metrics** in `DatabaseMetrics`: `adjacency_cache_bytes`, `adjacency_cache_evictions`, `adjacency_cache_warms`, `property_cache_bytes` and others.
- **Correlated subqueries** are planned as joins where possible instead of once per row. EXPLAIN and PROFILE list the rewrites that were declined.
- **Algorithms with required arguments** accept them in the config map with a graph map, and `allPairsShortestPath`, `harmonicCentrality` and `randomWalk` take `weightProperty`.
- **`duration({quarters: n})`** and `crs` / `srid` in `point()` are supported.
- **`CREATE MODEL ... VERSION`** appears in EXPLAIN provenance as `model_version`.
- **The appender gains `defer_scalar_indexes`.**
- **OGM**: `SparseVector[N]` fields are stored as sparse vectors. `AsyncUniSession` gains `begin()`, `update_edge()` and `get_edge()`; `Field(index=...)` accepts `bitmap` and `inverted`; `hybrid_search` accepts `relative_score`, `rsf` and `dbsf`.
- **`uni_common::options::OptionMap`** is the strict option reader, for plugins and embedders.
- **`uni_db::Credentials` and `uni_db::Principal`** are re-exported, and `uni --version` works.
- **Checking forks.** `Uni::check_forks(name)` (Python: `check_forks(name=None)` on `Uni` and `AsyncUni`) reports for each table of a fork whether the files it inherited are where it looks for them: `Sound`, `AtRisk`, `Copied`, `Moved` or `Damaged`. `uni fork check [NAME] --path P` does the same read-only, and exits with 0 only if every fork is sound.
- Full-text indexes accept `stopwords: true` for Arabic, Greek, Romanian, Tamil and Turkish.

## Known issues

Both are in the storage library that 7.0.0 uses, and are fixed in later versions of it. They hold for 7.0.1 and 7.1.0 as well, which use the same version.

- **A sparse-vector property that some rows lack can become unreadable after a compaction.** It happened in 2 of 5 runs of one test workload. The stored data is intact, and later versions of the storage library read it.
- **Reading a column that holds few distinct, very large values (around a megabyte each) can reserve far more address space than the data takes**: 12.6 GB in one test, for a store of 6 MiB. Little of it is used, 30 to 160 MiB in our tests. The read fails only where the system refuses so large a request, for example under a limit on virtual memory.

## Deprecations

Each item is deprecated in 7.0.0 and removed in 8.0.0.

- `CompactionConfig::worker_threads`: compaction is one task. Remove the setting.
- `ServerConfig` and its fields: nothing reads them, so `api_key` and `allowed_origins` protect nothing. Enforce authentication in the server that embeds uni-db.
- `WriterConfig` in `uni-store`: never read. Use `UniConfig`.
- `SessionHook::on_analyze` and `on_plan`: never called. Use `on_parse` or `on_execute_start`.
- `OptimizerRuleProvider::rule()`: logical rules are refused. Implement `physical_rule()`.
- `fusion::fuse_rrf_point`: use `fusion::fuse_mean`.
- `QueryWarning::RrfPointContext` (Python code `rrf_point_context`): no longer emitted.
- OGM `Relationship(cascade_delete=...)`: deleting a node always removes its relationships. `True` warns and `False` raises `SchemaError`. Remove the argument.
- OGM `NotTrackedError`: never raised. Remove references to it.
