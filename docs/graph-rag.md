# Property graphs and GraphRAG

wodenbase supports an open property graph in an existing MySQL database. Use the
same MySQL connection for GQL, SQL, and transaction control. A graph contains
nodes, directed and undirected edges, labels, and scalar properties. Parallel
edges and self-loops have distinct identities. Graph names are
case-insensitive ASCII identifiers up to 51 bytes. Labels and property names
are case-sensitive.

```sql
CREATE GRAPH knowledge ANY PROPERTY GRAPH;
SESSION SET GRAPH knowledge;
CREATE UNIQUE GRAPH INDEX entity_key ON knowledge NODE LABEL Entity (key STRING);

INSERT (source:Entity & Passage {key: 'p1'}),
       (target:Entity & Passage {key: 'p2'}),
       (source)-[:CITES {reference: 'guide'}]->(target);

MATCH p = TRAIL (start:Entity {key: 'p1'})-[:CITES]->{1,3}(related:Passage)
RETURN DISTINCT CAST(related.key AS STRING) AS passage_key,
                PATH_LENGTH(p) AS hops
ORDER BY hops, passage_key LIMIT 20;
```

## Supported GQL subset

The syntax follows [ISO/IEC 39075:2024](https://www.iso.org/standard/76120.html)
and its [technical corrigendum](https://www.iso.org/standard/93701.html).
The table describes the supported forms. Unsupported forms return a syntax or
feature error.

| Area | Supported forms |
| --- | --- |
| Graph catalog and session | Open `CREATE GRAPH`, `DROP GRAPH`, `SESSION SET GRAPH`, `SESSION RESET GRAPH`. Graph names resolve in the selected MySQL database. A graph selection stays attached to its original object identity. Select the replacement explicitly after dropping and recreating a graph. |
| Graph updates | Node and edge `INSERT`, including edges between nodes bound in a preceding `MATCH`. `SET` and `REMOVE` support individual labels and properties. `DELETE` rejects nodes with incident edges. `DETACH DELETE` removes those edges in the same statement. |
| Patterns | `MATCH`, `OPTIONAL MATCH`, comma-separated and consecutive patterns, named paths, conjunctive labels, inline properties and predicates. Match edges with `-[e]->`, `<-[e]-`, `-[e]-`, or `~[e]~` for outgoing, incoming, any direction, or undirected, respectively. |
| Traversal | Bounded `{n}` or `{lower,upper}` quantifiers after an edge pattern. `WALK` allows repeated elements, `TRAIL` forbids repeated edges, and `ACYCLIC` forbids repeated nodes. `ANY SHORTEST` returns one path of minimum hop count per endpoint pair. Path predicates are applied before selecting the shortest paths. The matching clause's trailing `WHERE` filters the selected paths. |
| Input and results | Scalar literals, graph properties, comparisons, Boolean predicates, `FOR name IN [values]` with scalars or records, `RETURN`, `DISTINCT`, `ORDER BY`, `LIMIT`, `ELEMENT_ID`, `PATH_LENGTH`, and `CAST` to `STRING`, `INT64`, `FLOAT64`, or `BOOLEAN`. |

MySQL prepared statements accept positional `?` markers. wodenbase returns dynamic
properties and composite graph values as JSON. Use a scalar `CAST` for a typed
MySQL column. Element IDs are opaque strings scoped to one graph generation.
Use a business key to join graph results to document tables. Paths contain
ordered `nodes` and `edges` arrays of element IDs.

wodenbase adds `CREATE [UNIQUE] GRAPH INDEX name ON graph NODE LABEL label (property STRING)`
and `DROP GRAPH INDEX name ON graph`. A graph index targets one property on
nodes with the specified label. Indexes accept UTF-8 strings up to 512 bytes
or signed `INT64` values. A missing or null property has no index entry.
Non-null values on indexed nodes must match the declared index type after
publication. Creation is online by default: concurrent readers and writers
continue during snapshot backfill and incremental catch-up. The candidate is
hidden from queries and does not enforce new constraints before publication.
Duplicate values or incompatible types in the final committed data fail the
DDL without rolling back committed business transactions. Missing and null
properties remain unindexed.

Grouped `RETURN` supports `COUNT(*)` and `COUNT(expression)`. The other
projected expressions form the grouping key. A null expression contributes
zero to its count, including the missing side of an optional match. A grouped
result can order by a projected expression or its alias.

A one-hop directed traversal from a list of unique indexed property values can
use an ordered range scan when the target node has an INT64 index on the first
sort property. A range predicate on that property and a small LIMIT let the
executor read targets in order, check their reverse adjacency against the
input nodes, and stop after processing ties at the limit. For example:

```sql
CREATE GRAPH INDEX published ON knowledge NODE LABEL Document (publishedAt INT64);
FOR key IN [1, 2, 3, 4] MATCH (a:Author {id:key})<-[:WRITTEN_BY]-
    (d:Document WHERE d.publishedAt < 1800000000)
RETURN d.title ORDER BY d.publishedAt DESC, d.title LIMIT 10;
```

The access path also requires a unique index on the anchor property
(`Author.id` in the example). Small input lists use forward expansion.

For repeated traversals over a large graph, use a property projection to
pack label membership, heap locations and selected scalar fields into blocks:

```sql
CREATE GRAPH PROJECTION passage_times ON knowledge NODE LABEL Passage (created, key);
CREATE GRAPH PROJECTION citation_scores ON knowledge EDGE LABEL CITES (weight);
DROP GRAPH PROJECTION citation_scores ON knowledge;
```

Projection creation is online by default. Immutable property blocks are built
from a pinned snapshot, then concurrent committed changes are replayed before
publication. After publication, inserts, property changes, label changes and
deletes maintain per-element MVCC overlays in the same transaction as the
source data. Reads merge visible overlays with the blocks, including for old
transaction snapshots. Recreating a projection is not required to cover new
or changed elements. Projections use the database memory target and may be
omitted on a particular access; ordinary graph evaluation remains the fallback.

### Online graph DDL operations

Graph index and projection creation serialize with other DDL on the same graph.
Preparation and publication retain short writer barriers; these do not imply a
lock-free DDL contract. Existing read-only snapshots can continue across
publication. The final writer fence uses a cooperative 100 ms budget and up to
64 tail-admission attempts. Synchronous I/O and scheduling can exceed that
budget; actual request latency is not a hard real-time guarantee. A build that
cannot converge, capture changes within its 64 MiB log limit, or obtain its
memory/disk reservation fails explicitly.

Use `information_schema.WB_DDL_JOBS` to inspect `GRAPH_INDEX` and
`GRAPH_PROJECTION` jobs. `TABLE_NAME` contains the logical graph name and
`OBJECT_NAME` identifies the index or projection. Progress includes captured
entries, replayed elements, peak capture bytes, cutover retries, and preparation
and publication durations. Captured entries include deferred-transaction
requeues; publication duration includes unsuccessful writer-admission attempts.

```sql
SELECT JOB_ID, OBJECT_KIND, STATE, PROGRESS_ROWS,
       CAPTURED_ENTRIES, REPLAYED_ROWS, CAPTURE_PEAK_BYTES,
       CUTOVER_RETRIES, PREPARE_US, PUBLISH_US
FROM information_schema.WB_DDL_JOBS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'knowledge';
```

`CANCEL DDL JOB` is accepted before the finalization gate. A failed or cancelled
candidate is hidden immediately and its records are reclaimed in batches.
Restart discards incomplete builds; committed objects recover through ordinary
WAL and undo. Physical replica replay and read-only backup queries do not
perform local candidate cleanup.

These layouts require graph storage format v2. Older stores are rejected by
the storage format check and must be re-imported; there is no implicit upgrade.

## Transactions and privileges

Graph statements participate in the connection's SQL transaction. They support
autocommit, explicit transactions, and savepoints at `READ COMMITTED`,
`REPEATABLE READ`, and `SERIALIZABLE`. Graph DDL requires autocommit outside an
active transaction. Drop a graph explicitly before dropping its database.

The server uses the database-level SQL privileges for the equivalent
operations, including `CREATE`, `DROP`, `INDEX`, `SELECT`, `INSERT`,
`UPDATE`, and `DELETE`. Combined graph statements need the privileges for
each clause. Graph writes require the session's MySQL binary logging to
be off. wodenbase stores graph data in the same heap, index, WAL, and undo formats
as other transactional data.

Each path pattern can examine up to 16 hops. A statement fails when it exceeds
one million adjacency entries, its query memory allowance, or its deadline.

## Use a graph as a SQL table

`GRAPH_TABLE` brings the existing read-only graph language into a MySQL
`FROM` or `JOIN` clause. The explicit graph name can be qualified as
`database.graph` and does not change the session's GQL graph selection.

```sql
SELECT g.passage_key, MIN(g.hops) AS hops
FROM GRAPH_TABLE (
  knowledge
  MATCH p = TRAIL (a IS Entity WHERE a.key = 'p1')
              -[IS CITES]->{1,3}(b IS Passage)
  COLUMNS (CAST(b.key AS STRING) AS passage_key, PATH_LENGTH(p) AS hops)
) AS g
GROUP BY g.passage_key
ORDER BY hops, g.passage_key
LIMIT 20;
```

`COLUMNS (...)` names the projection. A simple property reference takes its
property name by default. Other expressions require an `AS` alias. You
can also use the GQL `RETURN [DISTINCT] ... [ORDER BY ...] [LIMIT ...]`
projection. The table alias defaults to the graph name. Scalar casts expose
typed SQL columns. Dynamic properties and graph values are returned as JSON.

Use SQL joins, CTEs or derived tables to combine graph results with relational
data. The source uses the outer statement's transaction view and requires
`SELECT` on the graph's database. Existing graph traversal limits apply to
each graph source. The enclosing SQL statement shares its query memory budget
and deadline with those sources. Bind `?` markers in textual order across
the whole SQL statement. Graph seeds can come from literal values and
parameters. Graph writes and references to outer SQL columns inside the
graph program are unsupported. `EXPLAIN FORMAT=TREE` or `JSON` reports
the graph scan and `EXPLAIN ANALYZE` runs it.

See the [four-branch RRF example](hybrid-search.md#fuse-a-live-graph-branch)
for a single statement that also searches text and vectors.

## Retrieve passages in one snapshot

From the repository root, build and start wodenbase on an unused local port
with a fresh data directory:

```sh
cargo build --locked --bin wodenbase
./target/debug/wodenbase --host 127.0.0.1 --port 4837 \
  --data-dir /tmp/mydb/graph-rag-example/data
```

In another terminal, install `mysql-connector-python` in a Python environment
and run the example from the same checkout:

```sh
python examples/graph-rag/retrieve.py --port 4837
```

The script defaults to database `test` and the local bootstrap credentials
`root`/`root`. Set `MYSQL_USER` and `MYSQL_PASSWORD` for another account, and
use `--database` to select an existing disposable database. These are the
example script's inputs; the server's startup password setting remains
`WB_ROOT_PASSWORD`. Graph writes require binary logging to be disabled for the
session; use a fresh server with the default `log_bin=OFF` for this rehearsal.

The example creates a graph, a document table, and a vector index. It opens a
`REPEATABLE READ` read-only transaction, retrieves vector seeds with SQL,
expands those seeds with parameterized GQL, and fetches document passages and
citations with SQL. It uses fixed vectors and runs without external model
services. The data is intentionally small, so the vector optimizer may choose
an exact scan. The example uses fixed object names and expects a fresh
database.

## Offline graph import

Use `wodenbase graph-import` to initialize a new data directory from delimited
node and edge files. The importer builds the graph and its indexes before
publishing the store. Start the server on the directory after the import exits
successfully.

The import report includes the heap size and each index's stored size, key
count, and estimated sort memory. The graph stores edge label names in an
immutable dictionary and keeps their IDs in the edge row. Each directional
adjacency index supports both typed and untyped walks. Property indexes
point directly to node rows. Nodes, edges, and label memberships use compact
heap layouts tailored to their stored fields. Element and endpoint IDs
use four bytes when they fit, with a wider layout for larger IDs. Graphs
created with the earlier storage layout need to be re-imported.

```sh
wodenbase graph-import graph.json --data-dir /srv/wodenbase/graph-data --workers 8
wodenbase --data-dir /srv/wodenbase/graph-data
```

The destination directory must be new and its parent must exist. File paths
are relative to the manifest directory unless absolute. Each input file has
one header line. Column offsets start at zero. The delimiter is one printable
ASCII character. Fields are literal and line breaks delimit records. A field
may contain quotes. Delimiters and line breaks inside fields are unsupported.

```json
{
  "database": "test",
  "graph": "social",
  "delimiter": "|",
  "nodes": [
    {
      "id": {"namespace": "people", "column": 0},
      "source": {
        "path": "people.txt",
        "labels": ["Person"],
        "properties": [
          {"column": 0, "name": "id", "kind": "int64"},
          {"column": 1, "name": "name", "kind": "string"}
        ]
      }
    }
  ],
  "edges": [
    {
      "from": {"namespace": "people", "column": 0},
      "to": {"namespace": "people", "column": 1},
      "source": {"path": "follows.txt", "labels": ["FOLLOWS"]}
    }
  ],
  "indexes": [
    {
      "name": "person_id",
      "spec": {"label": "Person", "property": "id", "kind": "Int64", "unique": true}
    }
  ]
}
```

Node keys are nonempty and unique within each namespace. Edge endpoints
resolve against the exact input key bytes in the named namespace. Set
`"undirected": true` on an edge input to import undirected edges. A source
can provide an additional label with
`"label_column": {"column": 2, "values": {"vip": "VIP", "regular": "Regular"}}`.

Property types include `string`, `int64`, `uint64`, `float64`, and
`boolean`. Boolean fields accept `true`, `false`, `1`, and `0`. Set
`"empty_as_null": true` on a property to map an empty field to null.
An encoded element must fit in one heap page. Index types are `Int64`
and `String`. Duplicate keys for a unique index fail the import. The
command writes JSON with total node and edge counts, per-file counts,
and elapsed time for construction and publication.

## Benchmark indexed traversal

The benchmark compares complete 1–3 hop result multisets on a seeded,
degree-skewed graph against indexed SQL joins over the same edges. It reports
P50 and P95 for one and sixteen clients in separate hotspot and mixed-degree
runs. It also times graph and SQL ingestion. On a fresh local release instance,
load the default one million nodes and ten million edges:

```sh
python scripts/graph_rag_bench.py load --port 4837 --data-dir /tmp/mydb/graph-bench
python scripts/graph_rag_bench.py measure --port 4837
```

For first-touch measurements, restart the server between load and measure.
The repeated pass reuses the same seeds. The operating system can retain file
pages across a process restart. Pass `--server-pid` to sample resident memory.

For a numeric edge range predicate, an offline import can include
`"edge_ranges": [{"direction":"in","property":"timestamp"}]`. Use `out` for
outgoing traversal. Each entry adds a sparse B-tree, maintained on writes,
over the anchor and the numeric JSON property. The executor checks the
original value and edge label in the reader's snapshot. Include its build
time and storage when comparing access paths.

GQL supports `value IN [expression, ...]` and `element IS [NOT] LABELED label`.
A constant endpoint set on an element ID or unique indexed node property can
filter a traversal before property materialization. A missing value in a
nonempty list yields NULL when no comparison is true. An empty list yields
false. For a single labeled variable-length edge with both endpoints bound,
`ANY SHORTEST` can search from both ends within the declared hop bounds.
