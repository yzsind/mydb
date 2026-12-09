# The `generate_series` Table Function

> `generate_series` is a PostgreSQL-style
> wodenbase extension; MySQL 8.0.46 has no corresponding table function.

## Syntax and Types

The function can be used only as a table function in `FROM`/`JOIN`:

```sql
SELECT * FROM generate_series(1, 5);
SELECT n FROM generate_series(1.0, 2.0, 0.5) AS s(n);
SELECT *
FROM generate_series(
  '2026-01-01', '2026-01-04', INTERVAL '1' DAY
) WITH ORDINALITY AS s(d, ord);
```

| Family | Parameters | Output |
| --- | --- | --- |
| Integer | `start, stop [, step]`; step defaults to 1 | `BIGINT` |
| Exact fixed-point | Any parameter is an exact DECIMAL; unified to a common scale | `DECIMAL(p,s)` |
| Temporal | DATETIME start/stop plus a required `INTERVAL` step | `DATETIME` |

Both boundaries, start and stop, are inclusive. A step of 0 returns error
1210; a step whose direction contradicts the boundaries returns the empty
set; a NULL in any parameter also returns the empty set. Numeric overflow and
advancing beyond the SQL datetime range stop the series after its last valid
row. Month/year intervals reuse the month-end clamping semantics of date
arithmetic, applying each step to the previous row rather than the original
start date.

`WITH ORDINALITY` appends a BIGINT column starting at 1 whose default
name is `ordinality`. The default value-column name is `generate_series`;
`AS relation(value [, ordinality])` can rename the relation and the
columns at the same time.

## Query Capabilities and Boundaries

`generate_series` may appear on
either side of an INNER/LEFT/CROSS JOIN and take part in WHERE, ORDER BY,
LIMIT, GROUP BY, aggregation, CTEs, and EXPLAIN. Integer, fixed-point,
and temporal series can all enter the common batch/native vector
pipeline with consistent SQL semantics.

Arguments accept scalar expressions, including scalar subqueries in `start`,
`stop`, and `step`. Immutable constants retain their exact-size planning path;
other arguments are evaluated when the source opens, using the current
statement's transaction view. Preparing or explaining a query does not execute
its argument subqueries. Reexecuting a prepared query reads fresh argument
values rather than retaining a previous execution's subquery result.

```sql
SELECT * FROM generate_series(1, (SELECT MAX(id) FROM events));
SELECT * FROM generate_series((SELECT 1), (SELECT 5), (SELECT 2));
SELECT * FROM generate_series(
  (SELECT MIN(created_at) FROM events),
  (SELECT MAX(created_at) FROM events), INTERVAL (SELECT 1) DAY
);
```

A scalar subquery must return one column and at most one row. No rows produce
NULL and therefore an empty series; multiple rows return error 1242, and
multiple columns return error 1241. A projection such as `SELECT 2 FROM events`
still returns one row per event and is not scalar merely because its value is
constant. Use an aggregate when one bound must summarize multiple rows.

Table functions are implicitly lateral: arguments can reference preceding
`FROM` sources. The optional `LATERAL` keyword has the same meaning.

```sql
SELECT e.id, s.n, s.position
FROM events e
LEFT JOIN LATERAL generate_series(1, e.repeat_count)
  WITH ORDINALITY AS s(n, position) ON TRUE;
```

The arguments are evaluated for each owning left row, and ordinality restarts
at 1 for each invocation. Independent scalar subqueries retain the ordinary
statement-local memoization semantics. INNER/CROSS and LEFT joins support
dependent arguments, including correlated scalar subqueries; LEFT JOIN
preserves a left row when the series is empty or no generated row satisfies
`ON`. Self-references and references to following sources are invalid.
A dependent right side of RIGHT/FULL JOIN is explicitly rejected.

Sources with possible column captures use the scope-preserving lateral join
executor; this can include independent subqueries that contain local column
references. Their generators stream batches, but the joined intermediate is materialized under
the query memory budget; overflow returns an explicit memory error. LIMIT is
not pushed through this lateral materialization. Large dependent expansions
should be bounded explicitly. EXPLAIN and EXPLAIN ANALYZE for this lateral
join route currently return error 1235; independent native function scans
retain their ordinary EXPLAIN support.

SELECT-list set-returning functions, `ROWS FROM`, and timezone-aware series
overloads are not supported. The scaled coefficient of an exact fixed-point
series must fit into `i128`; values beyond that range are explicitly rejected.
There is currently no implicit truncation switch
such as `WB_GENERATE_SERIES_MAX_ROWS`, nor dedicated parallel
value-range sharding. The common batch path produces rows in streaming
batches and responds to query cancellation. `WB_VECTORIZED=off` keeps
the batch pipeline and chooses scalar expression/aggregate processing;
it does not select the legacy row executor. If a plan actually falls back
to that executor, the series rows are materialized. Use sensible
bounds and do not assume LIMIT is always pushed into the generator; verify
the actual plan and route. See [executor boundaries](optimizer-and-operators.md#vectorization-boundaries).
