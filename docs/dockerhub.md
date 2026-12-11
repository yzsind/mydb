# wodenbase

The existing Docker Hub coordinate `ninedata/mydb` is retained. The examples
build this checkout as `wodenbase:local` to use the wodenbase namespace below.
Historical images retain their original names, configuration and physical formats;
see the [namespace and migration guide](https://github.com/yzsind/wodenbase/blob/main/docs/wodenbase-renaming.md).

**A high-performance MySQL-compatible database for HTAP and AI agents.**

Mixed transactional and analytical workloads, with native AI retrieval.

[GitHub repository](https://github.com/yzsind/wodenbase) ·
[Documentation](https://github.com/yzsind/wodenbase/blob/main/docs/README.md) ·
[Docker deployment guide](https://github.com/yzsind/wodenbase/blob/main/docs/docker.md) ·
[Releases](https://github.com/yzsind/wodenbase/releases)

wodenbase is a general-purpose database built in Rust for HTAP (hybrid
transactional/analytical processing) mixed workloads, AI agents, and MySQL
compatibility. Transactional reads and writes and analytical queries share
the same engine and business data. Applications can evolve schemas, combine
keyword and vector retrieval, and call external generation and embedding
services through a familiar SQL interface.

Check [physical format compatibility](https://github.com/yzsind/wodenbase/blob/main/docs/changing-versions.md)
before reusing a data volume across image versions.

## Highlights

- **Built for AI agents:** SQL functions for text generation and embeddings,
  native vectors, BM25 full-text search, and reciprocal rank fusion (RRF) for
  hybrid retrieval, with model access controls and execution budgets.
- **High-performance HTAP:** a cost-based optimizer, parallel hash joins,
  vectorized execution, SIMD, and automatic zone maps support analytical
  queries alongside transactional reads and writes over the same data.
- **MySQL compatibility:** reuse MySQL clients and drivers, prepared statements,
  core SQL, transactions, and supported ROW/FULL binlog integrations.
- **Native vector search:** FLOAT32, FLOAT16, BFLOAT16, INT8, and BINARY vectors;
  HNSW and IVF indexes with memory or paged storage; optional quantization; and
  exact nearest-neighbor scans. Numeric indexes support SQ8, SQ4, PQ, and BQ
  quantization.
- **Online schema evolution:** build regular and unique B-tree indexes and add
  primary keys with concurrent DML. Supported column and constraint changes
  reduce query blocking; some operations still require locks.
- **Transactional storage:** heap tables, B-trees, MVCC, row locks, WAL, undo,
  crash recovery, SAVEPOINT, and XA two-phase commit.
- **SQL extensions:** DML `RETURNING`, sequences, `generate_series()`, window
  functions, recursive CTEs, and `EXPLAIN ANALYZE`.
- **Operations:** online physical backup, WAL archiving, point-in-time recovery,
  direct read-only backup queries, native primary/replica replication, a recycle
  bin, and memory diagnostics.
- **Optional agent interfaces:** REST SQL and an MCP server share an optional
  HTTP listener. The quick start below exposes only the MySQL protocol port.

AI inference runs outside wodenbase. Model calls support configured Ollama, OpenAI
Responses, Chat Completions-compatible, and Embeddings-compatible services.
Calls require autocommit outside explicit transactions and cannot run in DML,
predicates, or persistent schema expressions.

## Performance overview

Selected historical MyDB 1.0.5 vs. MySQL 8.0.46 results measured on
December 1, 2026. These measurements have not been rerun under the wodenbase name:

| Workload | MyDB 1.0.5 | MySQL 8.0.46 | Advantage |
| --- | ---: | ---: | ---: |
| Point queries, 100M rows, 20 clients | 362,229 queries/s | 209,711 queries/s | **1.73x throughput** |
| Read-only transactions, 100M rows, 20 clients | 15,422 transactions/s | 7,951 transactions/s | **1.94x throughput** |
| TPC-H-derived analytics, SF=10, sum of 22 matching query medians | 51.334 s | 1,216.016 s | **23.69x speedup** |
| TPC-DS-derived analytics, SF=10, 87/99 matching query files | 98.098 s | 4,614.178 s | **47.04x speedup on that subset** |
| TPC-H-derived bulk import, SF=10, LOAD DATA LOCAL INFILE | 35.617 s | 370.317 s | **10.40x speedup** |

These measurements used the same 16-vCPU host, 10 GiB database memory limits,
and durable commits. TPC-DS totals cover only matching MyDB/MySQL query files.
TPC-derived results are unaudited and are not official TPC benchmark results.
See the [detailed comparison](https://github.com/yzsind/wodenbase/blob/main/docs/performance-comparison.md)
for build identities, methodology, result differences, and limitations; these
historical measurements do not benchmark the current Docker image.

An independent single-engine sysbench measurement on November 16, 2026 reached
**1,327,407 queries/s** point select (P95 0.55 ms) with 100M rows and 300 clients
on 16 vCPU cores. It used a separate client host, sysbench's `special` access
distribution, and one 300-second run; see the public
[sysbench record](https://github.com/yzsind/wodenbase/blob/main/docs/sysbench-100m-300clients-2026-11-16.md).

The [November 24 Cohere 1M HNSW benchmark](https://github.com/yzsind/wodenbase/blob/main/docs/vector-cohere-1m-hnsw-benchmark-2026-11-24.md)
reports **5,121 vs 2,142 queries/s (2.39x)** at 16 clients with a
32 GiB database memory limit, and **458 vs 139 queries/s (3.29x)**
with a 2 GiB limit, for the historical MyDB build and PostgreSQL 18.6 + pgvector 0.8.7.
MyDB query-candidate memoization was disabled. Recall@100 was
94.741% vs 94.395% at 32 GiB and
95.331% vs 94.341% at 2 GiB.

Both engines used the same 16-vCPU host, cosine Top-100, `m=16`,
`ef_construction=64`, effective `ef_search=200`, FLOAT32 storage, and durable
commits. The report provides build times, latency, and measurement details.
It identifies the tested development build and does not benchmark the current
Docker image.

## Quick start

From the repository root, build the local image and start the database:

```bash
docker build -t wodenbase:local .
docker volume create wodenbase-data

docker run -d --name wodenbase \
  -p 127.0.0.1:8738:8738 \
  -v wodenbase-data:/var/lib/wodenbase \
  -e WB_ROOT_PASSWORD='change-me' \
  wodenbase:local
```

Connect using the SQL client included in the container:

```bash
docker exec -it wodenbase mysql -h127.0.0.1 -P8738 -uroot -p --ssl test
```

Enter `change-me` when prompted, then verify the connection:

```sql
SELECT 1;
```

A fresh data directory includes the `test` database and `root@localhost`.
`WB_ROOT_PASSWORD` sets the initial password only; it does not change accounts
in an existing data volume. If omitted on first start, the password is `root`.
For [offline password recovery](password-recovery.md), stop the database container
and use the same data volume and OS UID in a separate recovery container.
TLS is advertised by default using a temporary self-signed certificate when no
certificate is configured.

### Connect from the host

Docker bridge/NAT connections do not match `root@localhost`. In the container's
SQL session, create a dedicated application account:

```sql
CREATE USER 'app'@'%' IDENTIFIED BY 'choose-a-separate-password';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, DROP
ON test.* TO 'app'@'%';
```

With a MySQL 8.0 client installed on the host:

```bash
mysql -h127.0.0.1 -P8738 -uapp -p test
```

The example publishes the port on the host loopback interface. For remote
deployments, configure a trusted TLS certificate and verify server identity.

### Persist data and restart

```bash
docker stop wodenbase
docker start wodenbase
docker logs --tail 100 wodenbase
```

The named volume retains database files across container replacement. Reuse it
with a compatible image version to reopen the data. `docker stop` requests a
graceful shutdown through SIGTERM.

The `latest` tag can change. Record `SELECT VERSION()` and pin an image digest
for repeatable deployments. Before changing images, check physical-format
compatibility and preserve a verified backup; see
[changing versions](https://github.com/yzsind/wodenbase/blob/main/docs/changing-versions.md).

## Try vector search

Run the following in the `test` database:

```sql
CREATE TABLE agent_notes (
    id BIGINT PRIMARY KEY,
    content VARCHAR(128),
    embedding VECTOR(3) NOT NULL
);

INSERT INTO agent_notes VALUES
    (1, 'order summary', STRING_TO_VECTOR('[1,0,0]')),
    (2, 'shipping details', STRING_TO_VECTOR('[1,1,0]')),
    (3, 'account settings', STRING_TO_VECTOR('[0,0,2]'))
RETURNING id;

CREATE INDEX idx_agent_notes_embedding ON agent_notes (embedding)
USING HNSW WITH (metric=l2);

SELECT id, content,
       L2_DISTANCE(embedding, STRING_TO_VECTOR('[1,0,0]')) AS distance
FROM agent_notes
ORDER BY distance
LIMIT 2;
```

The INSERT returns the inserted IDs. The SELECT retrieves the two nearest
notes by L2 distance. These three-dimensional vectors are illustrative; real
embedding collections must use matching model revisions and dimensions. HNSW
provides approximate nearest-neighbor search.

## Container configuration

| Setting | Behavior |
| --- | --- |
| Source-build architectures | `linux/amd64` and `linux/arm64`; build a local image for the target architecture |
| MySQL protocol port | `8738` |
| Persistent data directory | `/var/lib/wodenbase` |
| Automatically loaded configuration | `/etc/wodenbase/wodenbase.cnf` |
| Runtime user | Non-root, UID/GID `10001:10001` |
| `WB_ROOT_PASSWORD` | Initial local administrator password on a fresh volume |
| `WB_MEMORY_TARGET` | Advisory working-set target, for example `1G`; not a hard process memory limit |
| `WB_DURABILITY` | Defaults to `strict`, synchronizing WAL before acknowledging commits |

The image includes the database server, `wodenbase-cli`, a MySQL-compatible SQL
client, `wodenbase-backup`, timezone data, and third-party license/source notices.

To supply a complete configuration file, make it readable by the container
user and mount it read-only:

```bash
cat > ./wodenbase.cnf <<'EOF'
[wodenbase]
host = 0.0.0.0
port = 8738
data_dir = /var/lib/wodenbase
durability = strict
EOF
chmod 0644 ./wodenbase.cnf

docker run -d --name wodenbase-custom \
  -p 127.0.0.1:8739:8738 \
  -v wodenbase-custom-data:/var/lib/wodenbase \
  -v "$(pwd)/wodenbase.cnf:/etc/wodenbase/wodenbase.cnf:ro" \
  -e WB_ROOT_PASSWORD='change-me' \
  -e WB_MEMORY_TARGET=1G \
  wodenbase:local
```

Keep `host = 0.0.0.0`, `port = 8738`, and `data_dir = /var/lib/wodenbase` in this
configuration to match the published port and data volume. Configuration
precedence is config file, then `WB_*` environment variables, then CLI
arguments. Arguments after the image name are passed to the server.

For supported persisted global variables, values saved by `SET PERSIST` are
loaded after these startup inputs and can override them on an existing volume;
see [configuration precedence](https://github.com/yzsind/wodenbase/blob/main/docs/configuration.md#precedence-and-when-settings-take-effect).

Bind-mounted data directories must be writable by UID/GID `10001:10001`.
On macOS Docker Desktop, use Linux named volumes for database files and backup
repositories.

## Compatibility boundaries

- MySQL classic protocol is supported; X Protocol and the MySQL plugin ABI are
  not. Native storage is not file-compatible with InnoDB.
- The default isolation level is `READ COMMITTED`. `REPEATABLE READ` uses
  snapshot isolation without InnoDB gap/next-key locks; `SERIALIZABLE` uses
  table-level shared locks for range-insert prevention.
- MySQL binlog integration requires ROW/FULL images. SBR, MIXED, and MINIMAL
  images are unsupported.
- Native physical replication uses controlled manual role switching and has no
  automatic leader election.
- Time travel depends on undo retention, whose default window is zero; queries
  across schema DDL boundaries are rejected.
- Unsupported SQL and protocol capabilities return explicit errors. Validate
  application SQL and transaction behavior against your actual workloads.

## License

wodenbase is licensed under the Apache License 2.0.

This file is the Docker Hub publication copy. Update it together with the project
README and linked public reports when publishing; the
[Docker guide](https://github.com/yzsind/wodenbase/blob/main/docs/docker.md) is the
canonical deployment guide. See
[current source changes](https://github.com/yzsind/wodenbase/blob/main/docs/current-source.md).
