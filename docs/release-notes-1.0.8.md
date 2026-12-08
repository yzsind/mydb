# MyDB 1.0.8 — Public Preview

> Historical release: this page describes MyDB before the wodenbase rename.
> Its commands, configuration names and physical formats apply to that release.
> For this checkout, use [current source changes](current-source.md) and the
> [namespace and storage boundary](wodenbase-renaming.md).

## Downloads

| Platform or file | GitHub | Fast download in China |
| --- | --- | --- |
| macOS Apple Silicon | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/mydb-1.0.8-macos-arm64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/mydb-1.0.8-macos-arm64.tar.gz) |
| Linux x86_64 (glibc 2.17+) | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/mydb-1.0.8-linux-x86_64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/mydb-1.0.8-linux-x86_64.tar.gz) |
| Linux ARM64 (glibc 2.17+) | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/mydb-1.0.8-linux-arm64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/mydb-1.0.8-linux-arm64.tar.gz) |
| Windows x64 | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/mydb-1.0.8-windows-x86_64.zip) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/mydb-1.0.8-windows-x86_64.zip) |
| Build information | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/mydb-1.0.8-build-info.json) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/mydb-1.0.8-build-info.json) |
| SHA-256 checksums | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.8/SHA256SUMS) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.8/SHA256SUMS) |

Verify the archive against `SHA256SUMS` before extracting it.

## Overview

MyDB 1.0.8 adds cost-based SQL workload priority, reduces writer exclusion
during online DDL, and introduces an explicit lossy heap export mode for
damaged data. It adds hybrid TLS key exchange, a Linux systemd installer,
clearer startup diagnostics, and faster native prime factorization paths.
SQL, character-set, index, replication, backup, and recovery fixes accompany
these changes.

This release remains a public preview for feature validation, compatibility
testing, and evaluation in controlled environments. The MySQL compatibility
baseline remains **8.0.46**.

These notes cover changes since `v1.0.7`. See the
[1.0.7 release notes](release-notes-1.0.7.md) for the preceding release.

**Recorded physical format versions are unchanged from 1.0.7, but some
persisted key and partition-routing semantics change.** Affected data requires
logical transfer into a fresh 1.0.8 directory; unchanged version markers do
not establish compatibility. Upgrades from 1.0.6 or earlier also cross earlier
format changes. See [Moving from 1.0.7 to 1.0.8](#moving-from-107-to-108).

## Cost-based SQL workload priority

- Workload priority is enabled by default. Statements are classified as
  `HIGH`, `NORMAL`, or `LOW` using the executable plan's estimated total cost.
  Classification reuses eligible compiled plans and does not execute user
  rows or routine bodies. Incomplete cost estimates use an explicit `LOW`
  fallback.
- The blocking queues dispatch the three classes with an 8:3:1 weight and FIFO
  order within each class. Unused opportunities are shared. Bounded
  `NORMAL`/`LOW` admission leaves capacity for preparation and short requests;
  eligible `HIGH` statements retain their fast execution paths.
- Parallel operators and nested execution share the statement's class. Cursors
  retain their identity across `FETCH` while releasing execution admission
  during client idle time. Queued work observes cancellation and deadlines;
  plans invalidated during admission are rebound before data access.
- Transaction completion, rollback, cancellation, and existing lock-owning
  writers retain a progress path. These exceptions are counted by
  `workload_progress_bypasses`.
- Extended process-list diagnostics expose `Workload_priority`. JSON `EXPLAIN`
  reports estimated priority, cost, and applicable fallback reasons.
  `information_schema.MYDB_ENGINE_STATUS` and `SHOW GLOBAL STATUS` expose
  per-class classification, queueing, active execution, wait, completion, and
  cancellation counters.

| Startup option | Environment variable | Default |
| --- | --- | --- |
| `workload_priority_enabled` | `MYDB_WORKLOAD_PRIORITY_ENABLED` | `ON` |
| `workload_high_cost_limit` | `MYDB_WORKLOAD_HIGH_COST_LIMIT` | `100` |
| `workload_normal_cost_limit` | `MYDB_WORKLOAD_NORMAL_COST_LIMIT` | `10000` |

Cost at or below 100 is `HIGH`; cost above 100 and at or below 10000 is
`NORMAL`; larger or unavailable complete cost is `LOW`. Thresholds are
optimizer units, not elapsed milliseconds. They must be finite, non-negative,
and strictly increasing; invalid configuration fails startup. Setting
`workload_priority_enabled=OFF` selects the legacy admission path.

Scheduling is non-preemptive and does not provide physical CPU, memory, or
storage isolation. Validate throughput and tail latency with the intended
mixed workload. See
[resource configuration](configuration-resources.md#cost-based-workload-priority).

## Online DDL and concurrent access

- Supported online index, constraint, column-copy, and partition operations
  move more private construction, validation, replay, and retired-file cleanup
  outside writer exclusion. Eligible mixed metadata and CHECK/FK changes use
  a pinned validation snapshot and replay concurrent writes.
- Publication can first drain statement readers while allowing new writers
  until the full exclusive barrier begins. Pending `READ_DRAIN` entries in
  `performance_schema.metadata_locks` expose this admission fence; the fence
  itself does not authorize metadata modification. Cancellation and metadata
  lock timeout remove the fence.
- Online partition operations continue admitting reads and writes while
  waiting for long-lived metadata lock holders. `CHECK PARTITION` also checks
  ANN row registries alongside supported B-tree, FULLTEXT, and SPATIAL indexes.
- Online index capture can spill and replay ordered changes, including
  savepoint compensation. Expensive duplicate detection and late vector-index
  tails are handled outside the final writer barrier where supported.
  Cutover budget failures abort private work and reopen writers.
- Duplicate-key diagnostics use logical qualified index names, including
  expression and partitioned indexes. Mixed FULLTEXT builds retain their
  corpus snapshot through statistics construction.

`LOCK=NONE` still permits short prepare/publication barriers and waits for
incompatible existing holders. Unsupported action combinations return explicit
errors. See [ALTER TABLE](statement/ddl/alter-table.md) and
[MySQL compatibility](mysql80-compatibility.md).

## Explicit lossy heap export

The session-only `mydb_skip_corrupt_pages` option provides a restricted export
path for an isolated copy of damaged data:

```sql
SET SESSION mydb_skip_corrupt_pages = ON;
SELECT * FROM damaged_table;
SHOW WARNINGS;
SET SESSION mydb_skip_corrupt_pages = OFF;
```

- Changing the option requires `SYSTEM_VARIABLES_ADMIN` or equivalent,
  autocommit, no active transaction, and no explicit table locks. It defaults
  to `OFF` and cannot be persisted.
- The export streams physical heap pages and skips an entire page only for
  supported checksum or slot/page structural corruption. Warnings identify
  the table, storage ID, and page; a completion warning reports skipped pages.
- Supported queries select `*` or named columns from one user table, including
  a partitioned table, with optional aliases and `LIMIT`/`OFFSET`. Indexes,
  Zone Maps, result caches, and vectorized/parallel shortcuts are bypassed.
  Filters, joins, aggregates, expressions, writes, locking reads, explicit
  transactions, RLS-enabled tables, and other unsupported forms are rejected.
- I/O errors, unsupported formats, page identity mismatches, row decoding
  errors, and undo/LOB corruption remain errors. This option neither repairs
  pages nor relaxes startup recovery. Returned data is incomplete and is not
  a verified backup; `LIMIT` checks only visited pages.

See [lossy heap export](configuration-resources.md#lossy-heap-export) for the
complete session and query restrictions.

## TLS, installation, and startup diagnostics

- The SQL server's rustls configuration uses AWS-LC and supports TLS 1.3
  `X25519MLKEM768`, combining X25519 and ML-KEM-768, with capable clients.
  REST/MCP HTTPS shares the server configuration. Classical TLS 1.2/1.3
  remains available; native replication retains its existing TLS provider.
  Hybrid key exchange does not imply post-quantum certificate signatures.
  Connector/J depends on its JVM's TLS capabilities. See
  [TLS configuration](configuration.md#tls).
- Linux release packaging includes `install-systemd.sh` for installing an
  extracted server binary, service account, configuration, and service unit.
  A new configuration uses strict durability and a random initial root
  password stored in the protected configuration file. Installation preserves
  existing configuration and data, and leaves initial service startup and
  boot enablement to the administrator. Uninstall preserves configuration,
  data, and the service account. The installer is not an upgrade tool. See
  [systemd installation](systemd.md).
- Startup output includes product and compatibility versions, build date,
  recovery summary, listening address, total startup time, and the explicit
  `mydb startup complete; ready for connections` message. Set
  `startup_log_detail=debug` or `MYDB_STARTUP_LOG_DETAIL=debug` for detailed
  initialization and recovery diagnostics; the default is `summary`.
  `mydb --version` and `mydb -V` report the version without starting the server.
  See [startup logging](configuration.md#startup-log).
- `mydb-cli` normalizes CRLF from scripts and standard input, including inside
  SQL string literals. Direct `-e` arguments retain their line endings. See
  [client input](wodenbase-cli.md).

## Native prime factorization

- Native Montgomery arithmetic extends through 256-bit cofactors for rho and
  ECM, with batched GCD work and improved p−1/p+1 stages. Search schedules
  start with cheaper probes and grow with unsuccessful explicit attempts.
- Automatic factorization can proceed to SIQS through 192 bits and native
  GNFS from 193 through 384 bits after initial probes; wider cofactors continue
  with ECM. The previous automatic route stopped at ECM.
- SQL uses paired ECM stage 2. Rust `mydb-prime` callers can explicitly select
  polynomial stage 2 through `FactorOptions`; its product/remainder trees and
  NTT/CRT reconstruction are native implementations. No external
  factorization executable or transform backend is invoked.
- Cancellation, statement timeout, query/process memory admission, verified
  factor products, and explicit failure instead of partial factor lists
  remain in force. Difficult inputs can still take a long time.

See [prime functions](prime-functions.md) for algorithms, exact result
semantics, and Rust crate controls.

## SQL, index, and transaction fixes

- Character-set encoding and decoding now cover missing single-byte codecs
  and GB2312 explicitly, preserve ASCII round trips, and reject unavailable
  decoders. Nested conversions, charset-aware search and `ORD`, binary
  functions, and large repeated strings preserve their byte/value semantics.
- CHAR comparisons honor binary collation and MySQL collation precedence.
  CJK binary ordering agrees between indexes and scans. Prefix/range index
  bounds preserve rows when key conversion is lossy.
- KEY partition routing observes PAD equality. Partition repair moves
  misplaced rows without discarding existing destination rows, and integrity
  diagnostics distinguish the relevant failure classes.
- Cached covering plans account for MVCC heap validation and write intent.
  Prepared SELECTs validate parameter bindings before adopting admission
  plans. Numeric FLOAT/DOUBLE batch casts preserve scalar diagnostics when
  fallback is required.
- `@@identity` and `@@last_insert_id` expose and set the connection's
  `LAST_INSERT_ID()` value, including session/local reads and full unsigned
  64-bit integer assignments. Their session metadata is visible through
  SHOW and performance_schema. Assigning them does not publish an insert ID
  in the OK packet. See [LAST_INSERT_ID](function/information-system/last_insert_id.md).
- Fixes cover independent trigger cascade budgets, AUTO_INCREMENT
  modification/reset, wide decimal division, TIME parsing/precision, charset
  session tracking, and `SHOW CREATE VIEW` after a referenced table is dropped.
  Unsupported multibyte LOAD DATA enclosure/escape characters return an error.
- Row-lock retries preserve FIFO progress and cancellation. Index and SPATIAL
  repair snapshots avoid holding the transaction directory across physical
  reads and remain valid across rollback/retirement races.

## Replication, backup, and recovery fixes

- MySQL ROW replication validates column counts and uses available source
  column names to map target columns. Query events decode their declared
  client charset independently of collation ordering support. Qualified DDL
  respects database filters even without a default schema. Unsupported tagged
  GTIDs are rejected explicitly.
- Corrupt complete relay records fail restart with the file and byte offset
  instead of silently truncating the log. Replication status retains reported
  SQL errors; relay-log parsing respects quoted channel text.
- Native replicas persist an accepted source timeline identity before applying
  its WAL. Missing source WAL within an advertised range reports a resync
  condition. Promotion scans cannot truncate concurrently appended live WAL.
- Backup GC protects complete unpublished archive anchors that may still be
  pinned by their source and reports the required publication recovery.
  Checkpointed catalog history handles unreachable crash-window branches.
  Idle continuous archive time fences are limited to one per 60 seconds;
  new WAL and explicit archive requests can advance coverage immediately.
- Failed unpublished LOB allocation reclaims reserved pages and reports
  cleanup errors. LOB streaming retains page identity, generation, checksum,
  and chain validation. Retired-index cleanup releases foreground DML before
  discarding old cached pages.
- `serde_json` is updated to 1.0.157 with the upstream RawValue validation fix.

See [MySQL replication](statement/replication/README.md),
[native replication](native-replication.md), and
[backup and recovery](backup-and-recovery.md).

## Moving from 1.0.7 to 1.0.8

The recorded format registry is unchanged from `v1.0.7`, including:

| Format | 1.0.7 | 1.0.8 |
| --- | --- | --- |
| Catalog / WAL | 76 / 44 | 76 / 44 |
| Storage control / semantic view | 2 / 3 | 2 / 3 |
| Collation key semantics | 4 | 4 |
| Heap page / MVCC row | 15 / 9 | 15 / 9 |
| B-tree index file / page | 26 / 18 | 26 / 18 |
| Native replication protocol | 4 | 4 |
| Native backup image | 6 | 6 |
| Local backup repository | MYDB_BACKUP_REPOSITORY/3 | MYDB_BACKUP_REPOSITORY/3 |
| Object backup repository | MYDB_OBJECT_BACKUP_REPOSITORY/1 | MYDB_OBJECT_BACKUP_REPOSITORY/1 |

Those markers do not capture two semantic corrections in this release:

- Binary collations for `gbk`, `gb2312`, `gb18030`, `sjis`, `cp932`, and
  `euckr` now construct keys from the charset's encoded bytes rather than
  UTF-8. Existing indexes, derived summaries, or partitioning that used the
  old keys must not be assumed valid under the corrected semantics.
- KEY partition routing now trims PAD SPACE text before producing collation
  weights. Existing rows can reside in partitions different from those chosen
  by the corrected router, even though the directory passes version admission.

For affected data, use logical transfer to a fresh 1.0.8 directory so indexes,
summaries, and partition placement are built with the destination semantics.
If the deployment cannot be established as unaffected, use this path for the
whole database. Physical backup restore and native reseeding copy the old
physical contents and do not perform this conversion.

Preserve the original 1.0.7 binary, data, configuration, external keys, and a
verified backup. Export reviewed logical definitions and typed data with the
original build, load the independent destination, and reconcile row counts,
content, indexed versus heap query results, partition placement, constraints,
and privileges before switching writers. Review the newly enabled workload
scheduler and its thresholds. Recreate native replicas and rehearse backup
recovery with the destination build. These notes do not establish general
in-place or rolling-upgrade compatibility from 1.0.7.

Moving from 1.0.6 or earlier still requires the logical-transfer path into a
fresh directory because of earlier format changes. Physical restore and native
replication do not convert those formats. See
[changing versions](changing-versions.md) and the
[storage format registry](storage-format-versions.md).

The default isolation level remains READ COMMITTED. REPEATABLE READ uses
snapshot isolation without InnoDB gap or next-key locks. MySQL replication
requires ROW/FULL; native promotion requires external fencing.

## Packages and feedback

Use [GitHub Releases](https://github.com/yzsind/wodenbase/releases) for published
packages, build information, and checksums. Verify an archive against its
matching `SHA256SUMS` before use. Release archives include `mydb`, `mydb-cli`,
`mydb-backup`, licenses, third-party notices, and corresponding MPL source
archives; Linux archives also include the systemd installer.

- [Documentation](README.md) and [issue reporting](reporting-issues.md)
- [Report an issue](https://github.com/yzsind/wodenbase/issues)
