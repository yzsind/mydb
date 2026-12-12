# wodenbase Documentation

Public product, SQL, deployment, and operations documentation. Start with the
[project README](../README.md) for downloads and a first query.

These guides describe the current source checkout. For a release package, use
the matching Git tag's documentation. For upgrades, follow
[changing versions](changing-versions.md) and the
[MyDB migration checklist](wodenbase-renaming.md#migration-checklist).

## Getting Started and Deployment

| Document | Contents |
| --- | --- |
| [Project README](../README.md) | Downloads, quick start, building, and client examples |
| [wodenbase 1.0.9 Release Notes](release-notes-1.0.9.md) | Online graph DDL, atomic compound ALTER, ShangMi SQL, and upgrade instructions |
| [Why wodenbase](why-wodenbase.md) | HTAP mixed workloads, AI capabilities, application benefits, and performance evidence |
| [Feature Overview](feature-overview.md) | Product capabilities, architecture, and deployment planning |
| [Character sets and collations](character-sets.md) | Repertoires, conversion, comparisons, and storage compatibility |
| [Current Source Changes](current-source.md) | Current SQL behavior, credentials, and physical compatibility |
| [Product Namespace and Migration](wodenbase-renaming.md) | Old-to-new names, server/client configuration, logical transfer, and verification after the rename |
| [MySQL 8.0 Compatibility](mysql80-compatibility.md) | Supported behavior, intentional differences, and migration boundaries |
| [wodenbase CLI](wodenbase-cli.md) | Interactive SQL, scripts, output, TLS, and client settings |
| [Startup Configuration](configuration.md) | Configuration files, CLI, environment variables, system variables, and precedence |
| [Linux systemd Installation](systemd.md) | Install a downloaded binary as a service and manage startup, shutdown, and logs |
| [Hardware and OS Requirements](hardware-and-os-requirements.md) | Platforms, toolchains, memory, storage, and sizing |
| [Docker](docker.md) | Image build, deployment, and container management |
| [Running on WSL](wsl.md) | Linux data directories, Windows-mounted drives, and permission enforcement |
| [Reporting Issues](reporting-issues.md) | Environment details, logs, and reproducible issue reports |

## SQL Reference

| Document | Contents |
| --- | --- |
| [SQL Statements](statement/README.md) | Statement categories, syntax, examples, and supported options |
| [SQL Functions](function/README.md) | Function categories and usage |
| [Data Types](data-types.md) | Ranges, conversion, comparison, and indexing semantics |
| [Operators and Expressions](operators-and-expressions.md) | Precedence, NULL handling, and evaluation |
| [SQL Syntax Capabilities](sql-parser-capabilities.md) | Supported syntax and explicit rejections |
| [Hints](hints.md) | Index, join, parallelism, and query hints |
| [DML RETURNING](dml-returning.md) | OLD/NEW row images and result-set semantics |
| [Sequences](sequences.md) | Counters, caching, durability, and replication |
| [SQL ROWID](rowid.md) | Physical addresses, direct access, lifetime, and reuse |
| [generate_series](generate-series.md) | Table function syntax, types, and boundaries |
| [JSON_TABLE](json-table.md) | Row sources from JSON arrays, nesting, and column mapping |
| [Time Travel Queries](time-travel.md) | Historical query examples, retention, diagnostics, and schema boundaries |
| [Partial Indexes](partial-indexes.md) | Predicate membership, unique enforcement, planning, and special indexes |
| [XML Functions](xml-functions.md) | XPath support, ExtractValue, UpdateXML, and diagnostics |
| [Prime Functions](prime-functions.md) | Arbitrary-precision primality tests, prime generation, and bounded factorization |

## Search, AI, and APIs

| Document | Contents |
| --- | --- |
| [Vector Search Guide](vector-search.md) | Vector storage, similarity queries, index selection, and recall validation |
| [Vector Index Reference](vector-indexes.md) | HNSW/IVF options, quantization, training, and diagnostics |
| [Full-Text Search](fulltext-search.md) | MATCH, search modes, BM25, ngram, and limits |
| [Hybrid Search](hybrid-search.md) | Reciprocal rank fusion, branch windows, and relational semantics |
| [Property Graphs and GraphRAG](graph-rag.md) | GQL, GRAPH_TABLE, online graph indexes/projections, transactions, and offline import |
| [Spatial Indexes](spatial-indexes.md) | Spatial queries, transactions, persistence, and backup |
| [LLM and Embedding Calls](ai.md) | Models, encrypted credentials, permissions, generation, and embeddings |
| [HTTP SQL Functions](http.md) | Bounded outbound HTTP/HTTPS calls from SQL |
| [REST SQL API](rest-api.md) | Authentication, sessions, transactions, and streaming results |
| [MCP Server](mcp.md) | AI client tools, SQL sessions, authentication, and limits |

## Operations and Security

| Document | Contents |
| --- | --- |
| [Recycle Bin](recycle-bin.md) | Retained DROP/TRUNCATE tables, read-only queries, restore and reclamation |
| [Backup and Recovery](backup-and-recovery.md) | Physical backups, WAL archiving, PITR, verification, and retention |
| [Root Password Recovery](password-recovery.md) | Offline password reset, local ownership, durability, and replication restrictions |
| [Native Replication](native-replication.md) | Physical replication, role switching, and operations |
| [MVCC and Locking](mvcc-and-locking.md) | Isolation, locking reads, deadlocks, savepoints, and concurrency diagnostics |
| [Row-Level Security](row-level-security.md) | Policies, privileges, connection pools, and enforcement boundaries |
| [ShangMi SQL Functions](shangmi-functions.md) | SM2, SM3, and SM4 application-value cryptography and key/nonce responsibilities |
| [Online Column Type Change](online-column-type-change.md) | Supported changes, consistency, resources, and recovery |
| [Server Limits](limits.md) | Capacity limits and configurable subsystem budgets |
| [Data Directory, Persistence, and Recovery](storage-format.md) | File roles, physical compatibility, durability, and crash recovery |
| [Storage Format Versions](storage-format-versions.md) | Generated registry of current physical formats |

## Performance and Diagnostics

| Document | Contents |
| --- | --- |
| [Optimizer and Query Execution](optimizer-and-operators.md) | Access paths, join algorithms, execution modes, EXPLAIN, and tuning |
| [Automatic Zone Maps](zone-maps.md) | Automatic pruning, transaction visibility, maintenance, and verification |
| [ANALYZE TABLE](statement/admin/analyze-table.md) | Statistics collection and concurrency boundaries |
| [Performance Schema](performance-schema.md) | Runtime tables, collection, memory, and diagnostics |
| [Metadata Naming](metadata-naming.md) | Canonical result names, native metadata views, and column units |
| [SHOW STATUS](show-status.md) | Counters, scope, reset behavior, and compatibility |
| [Error Codes](error-codes.md) | Error catalog and diagnostic details |
| [Performance Comparison](performance-comparison.md) | Published measurements, test conditions, and interpretation |
| [Zone Map No-Index Lookup Benchmark](zone-map-no-index-benchmark.md) | Historical MyDB 1.0.3 vs. MySQL lookup measurements, layout, and selectivity boundaries |
| [Sysbench: 100M Rows, 300 Clients](sysbench-100m-300clients-2026-11-16.md) | Four five-minute OLTP measurements over a private network, November 16, 2026 |
| [Cohere 1M HNSW vs. pgvector, November 24](vector-cohere-1m-hnsw-benchmark-2026-11-24.md) | Query-candidate memoization disabled; 32 GiB and 2 GiB throughput, build time, recall, and latency |

The [earlier Cohere benchmark link](vector-cohere-1m-hnsw-benchmark-2026-11-14.md)
redirects to the November 24 report; it does not establish a separate measurement.

## Machine-Readable References and Licenses

- [Metadata compatibility matrix](mysql80-metadata-compat-matrix.json)
- [Protocol compatibility matrix](mysql80-protocol-compat-matrix.json)
- [REST OpenAPI 3.1](rest-openapi.json)
- [Unicode license](UNICODE-LICENSE.txt)

## Historical Releases

These notes describe the MyDB releases preceding the wodenbase rename. Each
retains its original release status, interfaces, and migration requirements.
For the current version, start with the [1.0.9 release notes](release-notes-1.0.9.md).

| Release | Highlights |
| --- | --- |
| [MyDB 1.0.8](release-notes-1.0.8.md) | Workload priority, online DDL concurrency, hybrid TLS, and systemd installation |
| [MyDB 1.0.7](release-notes-1.0.7.md) | Global partition indexes, object storage backups, prime functions, and AI SQL |
| [MyDB 1.0.6](release-notes-1.0.6.md) | Graph tables in SQL, vector search, and transactional read improvements |
| [MyDB 1.0.5](release-notes-1.0.5.md) | Offline graph import, query execution, storage, and backup commands |
| [MyDB 1.0.4](release-notes-1.0.4.md) | Property graphs, image embeddings, and online DDL |
| [MyDB 1.0.3](release-notes-1.0.3.md) | Partial indexes and transactional full-text statistics |
| [MyDB 1.0.2](release-notes-1.0.2.md) | Vector retrieval, statement caching, and transaction performance |
| [MyDB 1.0.1](release-notes-1.0.1.md) | Query, storage, and MySQL compatibility updates |
| [MyDB 1.0.0](release-notes-1.0.0.md) | Initial public release, features, and packages |

## Upgrades, Distribution, and Maintenance

- [MySQL migration](mysql-migration.md)
- [Security deployment](security-deployment.md)
- [Operations troubleshooting](operations-troubleshooting.md)
- [Changing versions](changing-versions.md)
- [Startup option registry](configuration-registry.md)
- [Resource configuration](configuration-resources.md)
- [Operations configuration](configuration-operations.md)
- [AI, HTTP, REST, and MCP configuration](configuration-services.md)
- [Docker Hub publication copy](dockerhub.md)
- [Documentation scope and versions](documentation-maintenance.md)
