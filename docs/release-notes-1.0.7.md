# MyDB 1.0.7 — Public Preview

> Historical release: this page describes MyDB before the wodenbase rename.
> Its commands, configuration names and physical formats apply to that release.
> For this checkout, use [current source changes](current-source.md) and the
> [namespace and storage boundary](wodenbase-renaming.md).

## Downloads

| Platform or file | GitHub | Fast download in China |
| --- | --- | --- |
| macOS Apple Silicon | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.7/mydb-1.0.7-macos-arm64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.7/mydb-1.0.7-macos-arm64.tar.gz) |
| Linux x86_64 (glibc 2.17+) | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.7/mydb-1.0.7-linux-x86_64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.7/mydb-1.0.7-linux-x86_64.tar.gz) |
| Windows x64 | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.7/mydb-1.0.7-windows-x86_64.zip) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.7/mydb-1.0.7-windows-x86_64.zip) |
| Build information | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.7/mydb-1.0.7-build-info.json) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.7/mydb-1.0.7-build-info.json) |
| SHA-256 checksums | [SHA256SUMS](https://github.com/yzsind/wodenbase/releases/download/v1.0.7/SHA256SUMS) | [SHA256SUMS](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.7/SHA256SUMS) |

Verify the archive against `SHA256SUMS` before extracting it.

## Overview

MyDB 1.0.7 adds global B-tree indexes for partitioned tables, physical backups
and direct backup queries on S3 and OSS, and arbitrary-precision prime
functions. It expands AI expressions and lateral `generate_series`, adds live
slow-statement diagnostics, improves large-document FULLTEXT handling, and
fixes SQL, protocol, transaction, and recovery defects.

This release remains a public preview for feature validation, compatibility
testing, and evaluation in controlled environments. The MySQL compatibility
baseline remains **8.0.46**.

See the [source changes since 1.0.6](https://github.com/yzsind/wodenbase/compare/v1.0.6...v1.0.7)
and the [1.0.6 release notes](release-notes-1.0.6.md).

**Upgrading from 1.0.6 requires logical migration to a fresh data directory.**
Catalog and WAL formats advance to 76 and 44. Physical restore and native
replication do not convert older formats. See
[Moving from 1.0.6 to 1.0.7](#moving-from-106-to-107).

## Global indexes for partitioned tables

- `GLOBAL` creates one B-tree across the physical leaves of a persistent
  partitioned table. Global primary and unique keys enforce table-wide
  uniqueness and may omit partitioning columns. `LOCAL` explicitly selects
  the existing per-leaf behavior; local unique keys retain their partition-key
  requirements.
- Global indexes support online construction and eligible `LOCK=NONE` DDL.
  Partition reorganization and rebuilds publish index member bindings with
  their replacement heaps. `EXCHANGE PARTITION` validates equivalent standalone
  indexes and global uniqueness. `REMOVE PARTITIONING` converts global indexes
  into ordinary single-table indexes.
- Index rename, visibility, comment, and supported metadata column changes
  preserve global index identity. `CHECK TABLE` validates global entries
  against active heaps and checks uniqueness; `REPAIR TABLE` can rebuild global
  B-tree generations online.
- Equality, `IN`, range, covering, and index-join access can use the global
  tree. Index Merge combines local and global row addresses, and eligible
  parallel scans divide the tree into ordered leaf ranges. `EXPLAIN` identifies
  global access and the effective partition count.
- `SHOW CREATE TABLE` preserves `GLOBAL`.
  `information_schema.MYDB_INDEXES` reports index scope, generation,
  publication state, members, and pending cleanup. Retired partition entries
  stop participating in queries and uniqueness checks at publication;
  background cleanup can still scan the entire tree.
- Global generation images are written as bounded WAL slices before catalog
  publication. Native replicas assemble the files before publishing their
  catalog bindings. Bulk-load logging and recovery preserve these boundaries.

```sql
CREATE TABLE orders (
  id BIGINT NOT NULL,
  region_id INT NOT NULL,
  external_id VARCHAR(64),
  PRIMARY KEY (id) GLOBAL
) PARTITION BY HASH(region_id) PARTITIONS 4;

CREATE UNIQUE INDEX uq_external ON orders (external_id) GLOBAL
  ALGORITHM=INPLACE LOCK=NONE;
```

`GLOBAL` is a MyDB extension for B-tree indexes. See
[CREATE INDEX](statement/ddl/create-index.md),
[CREATE TABLE](statement/ddl/create-table.md), and
[ALTER TABLE](statement/ddl/alter-table.md) for supported combinations.

## Object storage backups and direct queries

- SQL backup repositories and supported `mydb-backup` commands accept
  `s3://bucket/prefix` and `oss://bucket/prefix`, including S3-compatible
  endpoints such as MinIO. Full backups, manual or continuous WAL archiving,
  listing, verification, and point-in-time restore use immutable objects and
  numbered catalog commits.
- `MYDB_OBJECT_STORE_CONFIG` supplies allowed buckets and prefixes, regional
  endpoints, optional private CAs, and per-bucket credentials or credential
  environment variables. Provider credential chains remain available. Online
  full backups also require a local `MYDB_BACKUP_REMOTE_SPOOL_DIR` outside the
  data directory; the source seals an image there before upload.
- Restore supports recovery rehearsals, dry runs, and resumable downloads
  with an explicit base and fixed target. A remote archive receipt is confirmed
  and saved locally before the source releases the required WAL.
- A read-only backup instance can open a remote base at its fixed source LSN.
  It stages startup metadata and specialized files locally, then fetches
  ordinary heap, B-tree, and large-object data in verified chunks as needed.
  `SHOW MYDB BACKUP STATUS` exposes staged/deferred sizes and on-demand read
  counters. Local runtime space is still required, and a full scan can read
  the entire remote base.
- Remote repositories require retained, unmodified committed objects. OSS
  repositories require buckets that have never enabled versioning. Pruning,
  GC, manual catalog checkpoints, and bundle operations remain local-repository
  operations; remote backup support does not add remote retention management.

After configuring the object store and local spool directory:

```sql
ALTER MYDB BACKUP TO 's3://mydb-backups/prod' SET WAL_ARCHIVE=CONTINUOUS;
BACKUP DATABASE TO 's3://mydb-backups/prod';
SHOW MYDB BACKUPS FROM 's3://mydb-backups/prod';
```

See [backup and recovery](backup-and-recovery.md#24-amazon-s3-and-alibaba-cloud-oss)
for setup, credentials, local space requirements, and command boundaries.

## Arbitrary-precision prime functions

- `IS_PRIME`, `PRIME`, and `PRIME_FACTORS` accept exact integer inputs up to
  4096 bits, including decimal strings beyond SQL's native numeric range.
  Floating-point inputs and fractional values are rejected rather than rounded.
- `IS_PRIME` returns 0 for composite values, 1 for probable primes, and 2 for
  primes proven by the deterministic unsigned 64-bit test. Larger values use
  Baillie–PSW and/or random Miller–Rabin according to the selected options.
- `PRIME` supports next, previous, Nth, and random prime modes and returns a
  decimal string. `PRIME_FACTORS` returns numerically sorted factors, repeated
  by multiplicity, as a comma-separated string. Every split and the final
  factor product are checked; incomplete factorization raises an error.
- The Rust `mydb-prime` crate implements trial division, Pollard–Brent rho,
  Fermat, p−1, p+1, ECM, SIQS, and native GNFS. SIQS and GNFS are explicit
  modes; automatic selection proceeds through ECM. No external factorization
  executable is invoked. The p+1 second stage reuses cached Lucas steps under
  memory admission.
- Search parameters adapt to the current cofactor's magnitude. Searches retain
  statement timeout, cancellation, and query/process memory admission, without
  a fixed cumulative work cutoff. Difficult factorizations can run for a long
  time; a successful factorization above `u64` does not certify every factor's
  primality. Calls are treated as volatile and are not folded during planning.

```sql
SELECT IS_PRIME(23);              -- 2
SELECT PRIME(100, 'nth');         -- '541'
SELECT PRIME_FACTORS(2571276);    -- '2,2,3,47,47,97'
```

These functions are MyDB extensions. See [prime functions](prime-functions.md)
for algorithms, result metadata, options, and execution limits.

## AI expressions and series arguments

- AI functions can appear in predicates, joins, ordering, assignments, write
  expressions, and explicit transactions, as well as projections. Model names
  can be SQL expressions. Views, procedures, and triggers use their effective
  SQL security context and share the calling statement's AI budget.
- Eligible autocommit queries with AI only in the final projection retain the
  detached external cursor: relational filtering and limits happen first, and
  table metadata locks are released before HTTP waits. Other expressions can
  call providers for rows excluded by a later filter or limit.
- Provider effects and charges are not rolled back with database changes.
  MyDB refuses lock-wait replay after an AI request attempt with
  `ER_AI_REPLAY_FORBIDDEN`. Generated columns, defaults, checks, indexes,
  row-security policies, stored functions, and events still reject AI calls.
- `generate_series` arguments accept scalar expressions and scalar subqueries
  evaluated in the statement's transaction view. Prepared reexecution reads
  fresh bounds; preparing or explaining does not execute argument subqueries.
- Implicit or explicit lateral INNER/CROSS/LEFT joins can reference preceding
  sources, including through correlated subqueries. Ordinality restarts for
  each left row. Dependent RIGHT/FULL joins remain unsupported. The lateral
  route materializes its joined intermediate under the query memory budget;
  LIMIT is not pushed through it, and its EXPLAIN forms return error 1235.

See [AI execution boundaries](ai.md#execution-boundaries) and
[generate_series](generate-series.md).

## Diagnostics and large-document handling

- SQL `SHOW [FULL] PROCESSLIST` retains its first eight MySQL columns and adds
  statement/stage IDs, elapsed time, progress, wait events, and verified blocker
  information for foreground statements running longer than one second.
  Unmeasured values remain NULL. `PROCESS` controls access to lock objects and
  blocker IDs; connection visibility rules still apply. `COM_PROCESS_INFO`
  and system-view result layouts remain unchanged.
- FULLTEXT document lengths, term frequencies, and token positions use unsigned
  64-bit values. Normalized terms up to 4 KiB are accepted when the complete
  posting fits the B-tree separator budget. Oversized terms or postings fail
  explicitly with error 1118 instead of producing invalid index entries.
- `mydb-cli --upload-sql ... --upload-file ...` binds a file to a prepared
  write's single placeholder and sends chunks of up to 256 KiB. Server-side
  prepared parameter limits still apply.
- Audit status exposes enabled state, dropped events, and log-open errors.
  Audit I/O errors still allow SQL to continue; the counters make those failures
  observable.

See [SHOW PROCESSLIST](statement/metadata/show-processlist.md),
[FULLTEXT](fulltext-search.md), [mydb-cli](wodenbase-cli.md), and
[status counters](show-status.md).

## Correctness, security, and recovery fixes

- SQL fixes cover correlated and lateral scopes, grouping sets and empty
  aggregates, set-operation coercion, CASE/NULLIF comparison domains, binary
  bitwise results, exact numeric metadata, and DATE/YEAR extrema. Numeric
  literals, strings, and prepared parameters retain their required conversion
  domains. JSON paths and regular expressions retain collation and charset
  validation; XML concatenation and tag replacement preserve complete values,
  and unsupported XPath axes return errors.
- Plan caching distinguishes case-sensitive JSON path strings, bound values,
  and LIKE escapes. FULLTEXT phrase verification observes the transaction
  snapshot. LOAD DATA recognizes escaped CRLF consistently across buffer
  boundaries.
- Authorization and RLS fixes cover nested view writes, temporary-table
  shadowing, DML subqueries, statistics, diagnostics, and hidden rows. Keyring
  SQL functions require global `EXECUTE` and scope key identifiers to the
  effective `CURRENT_USER()`. Prepared diagnostic text redacts credentials.
- DDL and DML fixes preserve generated-column dependencies, partial indexes,
  foreign-key domains, trigger errors, row aliases, and statement atomicity.
  Large-object undo and durable undo compaction preserve committed history.
- Checkpoint, recovery, DDL, and binlog maintenance synchronize required binlog
  data before publishing durable positions that permit WAL reclamation.
  Incomplete deferred commit completion quarantines the database instead of
  silently allowing subsequent work. Recovery still fails explicitly on
  corrupt durable state. Backup GC reclaims only staging directories with
  durable ownership evidence.
- MySQL protocol fixes cover compressed packet sequences, optional CALL result
  metadata, prepared long-data NULL precedence, and unsupported cached query
  attributes. TCP half-close no longer acts as connection cancellation; actual
  transport failure still cancels work. Self-directed `KILL QUERY` returns
  error 1317 and stops the current multi-statement request.
- MySQL ROW replication accepts supported local-maintenance statements without
  applying their local side effects. UNTIL stops the SQL applier while allowing
  receipt to continue, and restart reconciles durable relay reclamation state.
  Binlog-only fallback DDL observes semisynchronous acknowledgement waits.
- REST and MCP admission reserve global and per-key session quotas before SQL
  initialization and retain them until cleanup completes. HTTP waiting queues
  enforce per-principal bounds. On Unix, HTTP/AI configuration and CA files
  require safe ownership and permissions and reject symbolic links. Memory
  admission and graph batch ownership fixes preserve resource accounting.

See [MySQL compatibility](mysql80-compatibility.md),
[XML functions](xml-functions.md), [REST session quotas](rest-api.md), and
[MySQL replication](statement/replication/README.md).

## Moving from 1.0.6 to 1.0.7

| Format | 1.0.6 | 1.0.7 |
| --- | --- | --- |
| Catalog / WAL | 75 / 43 | 76 / 44 |
| Storage control / semantic view | 2 / 3 | 2 / 3 |
| Collation key semantics | 4 | 4 |
| B-tree index file / page | 26 / 18 | 26 / 18 |
| Native replication protocol | 4 | 4 |
| Native backup image | 6 | 6 |
| Local backup repository | MYDB_BACKUP_REPOSITORY/3 | MYDB_BACKUP_REPOSITORY/3 |
| Object backup repository | Not available | MYDB_OBJECT_BACKUP_REPOSITORY/1 |

**Use a fresh data directory.** Catalog and WAL changes make the directory
fingerprint incompatible even when no global index has been created.
Unchanged backup container or replication protocol versions do not imply
physical compatibility. Do not edit version markers to bypass admission.

1. Preserve the 1.0.6 binary, original data directory, configuration, external
   keys, and a verified backup readable with that binary.
2. Transfer reviewed logical schema and typed data to a fresh 1.0.7 destination.
   Recreate users, grants, routines, events, policies, and graphs as needed.
   Review MyDB extensions and intentional MySQL differences before cutover.
3. Validate row counts, representative SQL/GQL queries, indexes, transactions,
   and privileges. Initialize a destination backup repository and rehearse
   recovery with the new binary; older physical backups require their matching
   compatible binary.
4. Recreate native replicas with matching physical formats and protocol. Keep
   the old instance for rollback; it does not contain new writes accepted
   after cutover.

The default isolation level remains READ COMMITTED. REPEATABLE READ uses
snapshot isolation without InnoDB gap or next-key locks. MySQL replication
requires ROW/FULL; native promotion requires external fencing.

See [changing versions](changing-versions.md) and the
[storage format registry](storage-format-versions.md).

## Packages and feedback

Use [GitHub Releases](https://github.com/yzsind/wodenbase/releases) for published
packages, build information, and checksums. Release archives include `mydb`,
`mydb-cli`, `mydb-backup`, the Apache-2.0 license, third-party notices, and
corresponding MPL source archives. Verify each archive against its matching
`SHA256SUMS` before use.

- [Documentation](README.md) and [issue reporting](reporting-issues.md)
- [Report an issue](https://github.com/yzsind/wodenbase/issues)
