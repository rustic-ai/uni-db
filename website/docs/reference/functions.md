# Functions

Every function that is built into Cypher expressions, with its arguments and its result.
Plugins add functions of their own.

- **Names are not case-sensitive:** `toUpper(x)` and `TOUPPER(x)` are the same.
- `[x]` marks an argument that may be left out. A wrong number of arguments and an
  unknown name are refused before the statement runs, with the function's signature or
  the name in the message (`UniError::Parse`).
- **Null in, null out:** if an argument is `null` the result is `null`, unless the table
  says otherwise. `coalesce` is made for the other case.
- An argument of a type the function does not take is an error (`UniError::Type` or
  `UniError::Query`), not `null`.
- *Number* is an integer or a float. A function whose result is "Float" gives a float for
  an integer too: `ceil(1)` is `1.0`.

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db

db = uni_db.Uni.in_memory()
(
    db.schema()
    .label("Person")
    .property("name", "string")
    .property_nullable("age", "int64")
    .property_nullable("since", "datetime")
    .property_nullable("until", "datetime")
    .done()
    .edge_type("KNOWS", ["Person"], ["Person"]).done()
    .apply()
)
with db.session().tx() as tx:
    tx.execute(
        "CREATE (a:Person {name: 'Ada', age: 36, since: datetime('2024-01-01T00:00:00Z')})"
        "-[:KNOWS]->(b:Person {name: 'Bo', age: 41, since: datetime('2025-01-01T00:00:00Z')})"
    )
    tx.commit()
-->

```cypher
MATCH (p:Person)
RETURN toUpper(p.name) AS name, coalesce(p.age, 0) AS age, size(p.name) AS letters
```

## Numbers

| Function | Result |
|---|---|
| `abs(x)` | Number of the same type |
| `sign(x)` | Integer: -1, 0 or 1 |
| `ceil(x)`, `ceiling(x)` | Float: the next whole number up |
| `floor(x)` | Float: the next whole number down |
| `round(x [, places])` | Float; halves go away from zero |
| `sqrt(x)` | Float; `null` below 0 |
| `exp(x)` | Float |
| `log(x)`, `ln(x)` | Float: natural logarithm; `null` at 0 and below |
| `log10(x)` | Float; `null` at 0 and below |
| `pow(x, y)`, `power(x, y)` | Float; the operator `x ^ y` does the same |
| `e()`, `pi()` | Float |
| `rand()`, `random()` | Float from 0 to below 1, another one at each call |

| Function | Result |
|---|---|
| `sin(x)`, `cos(x)`, `tan(x)`, `atan(x)` | Float; angles are in radians |
| `asin(x)`, `acos(x)` | Float; `null` outside -1 to 1 |
| `atan2(y, x)` | Float |
| `degrees(x)`, `radians(x)` | Float |
| `haversin(x)` | Float: `(1 - cos(x)) / 2` |

| Function | Result |
|---|---|
| `uni.bitwise.and(a, b)`, `uni.bitwise.or(a, b)`, `uni.bitwise.xor(a, b)` | Integer |
| `uni.bitwise.shiftLeft(a, n)`, `uni.bitwise.shiftRight(a, n)` | Integer |
| `uni.bitwise.not(a)` | Integer |

Each can also be written with underscores, as in `uni_bitwise_and(a, b)`.

```cypher
RETURN round(2.345, 2) AS rounded, uni.bitwise.and(6, 3) AS bits
```

## Text

Positions and lengths count characters. The first position is 0.

| Function | Result |
|---|---|
| `toUpper(s)`, `upper(s)` | String |
| `toLower(s)`, `lower(s)` | String |
| `trim(s)`, `lTrim(s)`, `rTrim(s)` | String without white space at both ends, the start, the end |
| `left(s, n)`, `right(s, n)` | String: the first or last `n` characters; a negative `n` is an error |
| `substring(s, start [, length])` | String: to the end without `length` |
| `replace(s, search, replacement)` | String |
| `split(s, separator)` | List of strings |
| `reverse(s)` | String |
| `lpad(s, n [, filling])`, `rpad(s, n [, filling])` | String of exactly `n` characters: filled (with spaces), or cut |
| `size(s)`, `length(s)` | Integer |

## Conversion

| Function | Result |
|---|---|
| `toInteger(x)`, `toInt(x)` | Integer; a float or a text with a fraction loses it. `null` for a text that is no number; an error for a boolean |
| `toFloat(x)` | Float; `null` for a text that is no number |
| `toString(x)` | String |
| `toBoolean(x)`, `toBool(x)` | Boolean from a boolean, a text (`'true'`, `'false'`) or an integer; `null` for any other text |

## Lists, Maps and Null

| Function | Result |
|---|---|
| `size(list)` | Integer |
| `head(list)`, `last(list)` | An element; `null` for an empty list |
| `tail(list)` | List without its first element |
| `reverse(list)` | List |
| `range(start, end [, step])` | List of integers, `end` included; a `step` of 0 is an error |
| `keys(x)` | List of strings, of a map, node or relationship |
| `coalesce(a, ...)` | The first argument that is not `null` |
| `nullIf(a, b)` | `null` if `a = b`, else `a` |
| `reduce(acc = start, x IN list \| expression)` | The value of `acc` after the last element |
| `all(x IN list WHERE condition)`, `any(...)`, `none(...)`, `single(...)` | Boolean |

```cypher
RETURN reduce(total = 0, x IN range(1, 4) | total + x) AS sum,
       all(x IN [2, 4] WHERE x % 2 = 0) AS even
```

## Nodes, Relationships and Paths

| Function | Result |
|---|---|
| `id(x)` | Integer. Ids are not meant to be kept outside the database |
| `elementId(x)` | String |
| `labels(node)` | List of strings |
| `hasLabel(node, label)` | Boolean; `node:Label` does the same |
| `type(relationship)` | String |
| `properties(x)` | Map |
| `startNode(relationship)`, `endNode(relationship)` | Node |
| `created_at(x)`, `updated_at(x)` | Datetime at which the node or relationship was first and last written |
| `nodes(path)`, `relationships(path)` | List |
| `length(path)` | Integer: number of relationships |
| `exists(x.property)` | Boolean: `x.property IS NOT NULL`. For a pattern write `EXISTS { (a)-->(b) }` |
| `shortestPath(pattern)`, `allShortestPaths(pattern)` | Path; for a pattern of a `MATCH` ([Cypher Querying](../guides/cypher-querying.md)) |

```cypher
MATCH p = (a:Person)-[r:KNOWS]->(b)
RETURN type(r) AS type, startNode(r).name AS from, length(p) AS hops
```

## Dates and Times

| Function | Result |
|---|---|
| `date([x])` | Date |
| `time([x])` | Time with an offset |
| `localtime([x])` | Time without an offset |
| `datetime([x])` | Datetime with an offset or a zone |
| `localdatetime([x])` | Datetime without a zone |
| `duration(x)` | Duration |

`x` is a text (`'2024-01-15'`, `'P1M2D'`), a map (`{year: 2024, month: 1}`,
`{hours: 3}`) or another temporal value. Without an argument they give the current time,
**one instant for the whole statement**. Each of the five has three variants that say
which clock is read: `date.statement()` and `date.transaction()` give the instant of the
statement, `date.realtime()` the clock's at the call.

| Function | Result |
|---|---|
| `date.truncate(unit [, value [, fields]])` and the same for `time`, `localtime`, `datetime`, `localdatetime` | `value` (default: now) cut to `unit` (`'year'`, `'quarter'`, `'month'`, `'week'`, `'day'`, `'hour'`, `'minute'`, `'second'`, …); `fields` is a map of parts to set afterwards |
| `year(x)`, `month(x)`, `day(x)`, `hour(x)`, `minute(x)`, `second(x)` | Integer; as `x.year` |
| `datetime.fromEpoch(seconds [, nanoseconds])` | Datetime in UTC |
| `datetime.fromEpochMillis(milliseconds)` | Datetime in UTC |
| `duration.between(a, b)` | Duration in months, days and seconds |
| `duration.inMonths(a, b)` | Duration in whole months |
| `duration.inDays(a, b)` | Duration in whole days |
| `duration.inSeconds(a, b)` | Duration in seconds |

```cypher
RETURN date.truncate('month', date('2024-02-03')) AS first,
       duration.inDays(date('2024-01-01'), date('2024-03-05')).days AS days
```

### Periods in Two Properties

For a period kept in a start and an end property, `null` as end meaning "still going
on". The property names must be text literals. The start is part of the period, the end
is not.

| Function | True if |
|---|---|
| `uni.temporal.validAt(x, 'start', 'end', t)`, `uni.validAt`, `validAt` | `t` lies in the period |
| `uni.temporal.overlaps(x, 'start', 'end', from, to)` | The period and `from`–`to` overlap |
| `uni.temporal.precedes(x, 'end', t)` | The period ends before `t` |
| `uni.temporal.succeeds(x, 'start', t)` | The period starts after `t` |
| `uni.temporal.isOngoing(x, 'end')` | It has no end |
| `uni.temporal.hasClosed(x, 'end')` | It has an end |

```cypher
MATCH (p:Person)
WHERE uni.temporal.validAt(p, 'since', 'until', datetime('2024-06-01T00:00:00Z'))
RETURN p.name AS name
```

### Intervals (BTIC)

A BTIC value holds a whole interval. The names may also be written with a dot:
`btic.lo(x)`. [Temporal Intervals](../guides/temporal-intervals.md) explains them.

| Function | Result |
|---|---|
| `btic(text)` | Interval, from `'2024'`, `'2024-01/2024-03'`, `'2020/'` |
| `btic_lo(i)`, `btic_hi(i)` | Datetime: the start and the end (not included); `null` where unbounded |
| `btic_duration(i)` | Integer: milliseconds; `null` if unbounded |
| `btic_is_instant(i)`, `btic_is_unbounded(i)`, `btic_is_finite(i)` | Boolean |
| `btic_granularity(i)`, `btic_lo_granularity(i)`, `btic_hi_granularity(i)` | String such as `'year'` |
| `btic_certainty(i)`, `btic_lo_certainty(i)`, `btic_hi_certainty(i)` | String such as `'definite'` |
| `btic_contains_point(i, t)` | Boolean |
| `btic_overlaps(a, b)`, `btic_disjoint(a, b)`, `btic_contains(a, b)`, `btic_equals(a, b)` | Boolean |
| `btic_before(a, b)`, `btic_after(a, b)`, `btic_meets(a, b)`, `btic_adjacent(a, b)` | Boolean |
| `btic_starts(a, b)`, `btic_during(a, b)`, `btic_finishes(a, b)` | Boolean |
| `btic_intersection(a, b)` | Interval, `null` if they share nothing |
| `btic_span(a, b)` | The smallest interval that holds both |
| `btic_gap(a, b)` | The interval between them, `null` if there is none |

## Points

| Function | Result |
|---|---|
| `point(map)` | Point, from `{x, y}`, `{x, y, z}` or `{latitude, longitude}` |
| `distance(a, b)` | Float: metres for geographic points, else the straight distance |
| `point.withinBBox(p, lowerLeft, upperRight)` | Boolean |

```cypher
RETURN distance(point({x: 0.0, y: 0.0}), point({x: 3.0, y: 4.0})) AS d
```

## Vectors and Similarity

| Function | Result |
|---|---|
| `vector_distance(a, b [, metric])` | Float: lower is nearer. `metric` is `'cosine'` (default), `'l2'`, `'dot'`, `'l1'`, `'hamming'` or `'jaccard'` |
| `vector_similarity(a, b)` | Float: cosine similarity, -1 to 1 |
| `similar_to(sources, queries [, options])` | Float: higher is more similar |
| `sparse_similar_to(a, b)` | Float: dot product of two sparse vectors |

- With `'dot'` the distance is 1 minus the dot product, so it is negative for long
  vectors that point the same way.
- `similar_to` compares a property with a vector or a text, using the metric and the
  model of the property's index, or two vectors given as values, using the cosine. Both
  arguments may be lists of the same length: the scores are then combined as the options
  say. Options are `method` (`'mean'` by default, or `'weighted'`), `weights` (required
  with `'weighted'`; they add up to 1) and `fts_k` (1.0).
  [Vector Search](../guides/vector-search.md#similar_to-expression-function) has
  examples.

```cypher
RETURN vector_distance([1.0, 0.0], [0.0, 1.0]) AS distance,
       vector_similarity([1.0, 0.0], [1.0, 0.0]) AS similarity
```

## Replicated Values

| Function | Result |
|---|---|
| `crdt_values(register)` | List of all values that concurrent writes left in a register CRDT; reading the property gives one of them |

## Aggregates

An aggregate turns the rows of a group into one value; the items of the `RETURN` or
`WITH` that hold no aggregate are the groups. All skip `null`, except `count(*)`. All
take `DISTINCT` before the argument.

| Function | Result | Without a value |
|---|---|---|
| `count(*)`, `count(x)` | Integer | 0 |
| `sum(x)` | Integer, or float if a value is one | 0 |
| `avg(x)` | Float | `null` |
| `min(x)`, `max(x)` | The least and greatest value | `null` |
| `collect(x)` | List | `[]` |
| `stdev(x)`, `stddev(x)` | Float: standard deviation of a sample; `null` for one value | `null` |
| `stdevp(x)`, `stddevp(x)` | Float: standard deviation of a whole population | `null` |
| `variance(x)`, `variancep(x)` | Float: variance of a sample, of a population | `null` |
| `percentileCont(x, p)` | Float: interpolated; `p` from 0 to 1 | `null` |
| `percentileDisc(x, p)` | One of the values | `null` |
| `btic_min(i)`, `btic_max(i)` | Interval | `null` |
| `btic_span_agg(i)` | The smallest interval that holds all | `null` |
| `btic_count_at(i, t)` | Integer: intervals that contain `t` | 0 |

```cypher
MATCH (p:Person)
RETURN count(*) AS people, avg(p.age) AS mean, percentileDisc(p.age, 0.5) AS median
```

## Window Functions

With `OVER (PARTITION BY ... ORDER BY ...)`, in `RETURN` and `WITH` only:
`row_number()`, `rank()`, `dense_rank()`, `ntile(n)`, `lag(x [, offset [, default]])`,
`lead(x [, offset [, default]])`, `first_value(x)`, `last_value(x)`, `nth_value(x, n)`,
and `sum`, `avg`, `min`, `max`, `count`. See
[Window Functions](../features/window-functions.md).

```cypher
MATCH (p:Person)
RETURN p.name AS name, rank() OVER (ORDER BY p.age DESC) AS place
```
