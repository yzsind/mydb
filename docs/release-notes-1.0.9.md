# wodenbase 1.0.9

**wodenbase is the official product name of the database previously released
as MyDB.** Since MyDB 1.0.0, the project has fixed **more than 1,000 bugs** and
added **37 new features**. Work across query execution, storage, replication,
and recovery has substantially improved performance and stability.
[MyDB 1.0.0 release notes](release-notes-1.0.0.md)

Teams can now begin validating wodenbase 1.0.9 as the database for business
applications using representative data and workloads.

Changes since MyDB 1.0.8 include the new product namespace, online graph
indexes and transactional graph projections, atomic multi-action online
`ALTER TABLE`, and ShangMi SQL functions. The MySQL compatibility baseline is
**8.0.46**. [MyDB 1.0.8 release notes](release-notes-1.0.8.md)

## Moving from MyDB 1.0.8

**Use a logical migration into a fresh data directory and backup repository.**
Pre-rename MyDB data directories and physical backups are incompatible with
1.0.9. Native replication peers must run compatible wodenbase builds.

1. Keep the original binary, data, backups, and keys. Quiesce writes and
   export the schema and data using the original compatible build.
2. Update service units, application commands, environment files, and
   monitoring queries for the wodenbase namespace. Review exported routines,
   views, and other definitions that refer to product-specific SQL names.
3. Start 1.0.9 with a fresh data directory and import the reviewed schema and
   data. Check results, indexes, permissions, and representative transactions.
4. Recreate native replicas from the destination build and verify a new
   backup in the new repository before switching application writers.

The data directory uses storage control format 3, catalog format 77, and WAL
format 45. Graph storage is at format 2 and collation-key semantics at version
7. Native replication uses protocol 5, and native backup images and bundles
use formats 7 and 4 respectively. See the [migration checklist](wodenbase-renaming.md#migration-checklist)
and [storage format versions](storage-format-versions.md).

## Product and configuration names

- The executables are `wodenbase`, `wodenbase-cli`, and `wodenbase-backup`.
  Server and client configuration use the `[wodenbase]` and
  `[wodenbase-cli]` groups. The Linux installer registers
  `wodenbase.service` under the dedicated `wodenbase` account.
  [Systemd installation](systemd.md)
- Use `WB_*` for server environment variables, `WB_CLI_*` for client settings,
  `wb_*` for native SQL variables, and `WB_*` for native information-schema
  views. Native commands use `WB`, as in `SHOW ENGINE WB STATUS`.
  Remove inherited `MYDB_*` variables before startup.
  [Namespace reference](wodenbase-renaming.md)
- `SELECT VERSION(), @@version_comment` reports
  `8.0.46-wodenbase-1.0.9-<build-date>` and `wodenbase`.
  [Version reporting](function/information-system/version.md)

## Online graph indexes and projections

- `CREATE [UNIQUE] GRAPH INDEX` can build a single-property node index
  while readers and writers continue during backfill. Indexes support
  `STRING` and `INT64`. Uniqueness and type checks take effect at
  publication.
- `CREATE GRAPH PROJECTION` builds property blocks for node or edge labels.
  Subsequent changes maintain the projection within the same transaction as
  the graph data, and reads merge changes according to snapshot visibility.
- Supported one-hop traversals can use an ordered target-node index for
  bounded, ordered results. `information_schema.WB_DDL_JOBS` reports
  progress for graph index and projection builds. Preparation and publication
  still use brief writer barriers. [Property graphs and GraphRAG](graph-rag.md)

## Atomic online ALTER TABLE

Supported column, index, constraint, table-option, rename, and partition
actions can publish together as one `ALTER TABLE`. For eligible
`LOCK=NONE` operations, wodenbase builds a private storage generation and
replays concurrent writes before publishing it. A failed action leaves the
previous schema in place. Explicit algorithm and lock requests are checked for
the complete action list before mutation. [ALTER TABLE](statement/ddl/alter-table.md)
· [Online column changes](online-column-type-change.md)

## ShangMi SQL functions

SQL now supports SM2 encryption, decryption, signing, and signature
verification, SM3 digests, and SM4 encryption in traditional modes and
authenticated GCM. The guide covers SQL inputs, return types, and key and
nonce handling. [ShangMi SQL](shangmi-functions.md)

## Query execution and compatibility

- Eligible prepared range reads reuse checks for which filters the index
  already enforces. Eligible `LATERAL` queries reuse a parameterized plan
  while binding values from each outer row. With a suitable composite index,
  a per-group top-N query can read rows in index order.
  [MySQL compatibility](mysql80-compatibility.md)
- Eligible multi-row `INSERT` statements do less parsing and preparation
  work. Large text-protocol inserts avoid retaining their row payload in the
  parsed-statement cache. [Resource configuration](configuration-resources.md)
- The optimizer pushes down supported null-rejecting predicates and derives
  conservative B-tree and Zone Map bounds for supported calendar-day
  predicates. The original SQL predicate still evaluates qualifying rows.
  [EXPLAIN](statement/query/explain.md)
- `JSON_UNQUOTE` and `->>` return `utf8mb4` text with
  `utf8mb4_bin` collation independent of the input and connection collation.
  Review comparisons, functional indexes, and partial-index predicates that
  depend on this result when migrating. [JSON_UNQUOTE](function/json/json_unquote.md)
- GBK and GB18030 support their default Chinese collations for connections,
  comparisons, LIKE, and indexes. Legacy case conversion respects the source
  character set, and latin1 binary ordering follows latin1 byte values.
  [Character sets and collations](character-sets.md)
- SQL fixes cover qualified and quoted names, date-only `TIMEDIFF`, hex and
  bit literals in expressions and subqueries, and empty prepared-cursor
  completion. View checks evaluate the resulting row after a duplicate-key
  update, including generated values. [MySQL compatibility](mysql80-compatibility.md)

## Backup, replication, and authorization

- Physical backup separates the initial write-drain timeout from the final
  freeze budget. Backup status reports the bound `Repository_URI`, which
  identifies the exact repository for archive stop and recovery operations.
  [Backup and recovery](backup-and-recovery.md)
- Native replica recovery releases locks for recovered prepared XA branches
  once the source's decision is applied. Rollback keeps those locks through the
  compensation boundary. [Native replication](native-replication.md)
- The MySQL receiver handles multibyte DDL suffixes safely. `RESET REPLICA`
  clears relay receive state while retaining executed GTID history, subject
  to pending prepared XA decisions. [RESET REPLICA](statement/replication/reset-replica.md)
- `DROP DATABASE` applies row-level security protections to each table.
  `WB_STATS_HEALTH` omits protected tables for callers who lack RLS bypass.
  [Row-level security](row-level-security.md)

## Packaging

Each archive contains a matching top-level directory with the server, CLI,
backup launcher, and license materials. The Linux archive also includes
`install-systemd.sh`. Verify the archive against the accompanying
`SHA256SUMS` before extracting. [Release tooling](../scripts/README.md)

| Platform | GitHub | China download acceleration |
| --- | --- | --- |
| macOS Apple Silicon | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/wodenbase-1.0.9-macos-arm64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/wodenbase-1.0.9-macos-arm64.tar.gz) |
| Linux x86_64 (glibc 2.17+) | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/wodenbase-1.0.9-linux-x86_64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/wodenbase-1.0.9-linux-x86_64.tar.gz) |
| Linux ARM64 (glibc 2.17+) | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/wodenbase-1.0.9-linux-arm64.tar.gz) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/wodenbase-1.0.9-linux-arm64.tar.gz) |
| Windows x64 | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/wodenbase-1.0.9-windows-x86_64.zip) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/wodenbase-1.0.9-windows-x86_64.zip) |
| Build information | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/wodenbase-1.0.9-build-info.json) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/wodenbase-1.0.9-build-info.json) |
| SHA-256 checksums | [Download](https://github.com/yzsind/wodenbase/releases/download/v1.0.9/SHA256SUMS) | [Download](https://yzsind-mydb.oss-cn-hangzhou.aliyuncs.com/release/v1.0.9/SHA256SUMS) |

The OSS links provide downloads in China. GitHub and OSS publish identical files.
Build information records source provenance, toolchains, platform manifests, ABI
checks, and package validation. Linux ARM64 is cross-compiled on the designated
x86-64 Linux build server and validated with ARM64 user-mode emulation.
