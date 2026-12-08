# MyDB 1.0.0 — Public Preview

> Historical release: this page describes MyDB before the wodenbase rename.
> Its commands, configuration names and physical formats apply to that release.
> For this checkout, use [current source changes](current-source.md) and the
> [namespace and storage boundary](wodenbase-renaming.md).

MyDB is a general-purpose database written in Rust for mixed transactional and
analytical workloads, with MySQL-compatible access and native AI retrieval.
This is the first product release from the new MyDB repository.

**Release maturity:** 1.0.0 is a public preview for feature validation,
compatibility testing, and evaluation in controlled environments. It is not
yet a production-grade MySQL replacement. On-disk formats are not guaranteed
to remain backward compatible between previews.

## Highlights

- **MySQL-compatible access.** Use MySQL classic-protocol clients and drivers,
  prepared statements, TLS, and common SQL, including transactions, CTEs,
  window functions, routines, and triggers. See the
  [compatibility matrix](mysql80-compatibility.md).
- **One engine for transactional and analytical work.** Native heap storage,
  B-tree indexes, MVCC, WAL recovery, cost-based optimization, parallel hash
  joins, vectorized execution, and automatic Zone Maps support mixed workloads.
- **Native retrieval and AI access.** Store vectors and query HNSW/IVF indexes,
  combine full-text and vector retrieval with SQL RRF, and call configured
  external models for generation and embeddings from SQL. Model inference runs
  outside MyDB. Optional REST SQL and MCP interfaces share database accounts
  and permissions.
- **Online schema evolution.** Supported index, primary-key, constraint, and
  column changes allow concurrent access during their online build phases.
  Preparation and publication still require barriers; supported lock modes
  depend on the operation.
- **Data protection and inspection.** Physical backups, WAL archiving and PITR,
  direct read-only backup queries, a recycle bin, and retention-based time
  travel provide recovery and inspection workflows.
- **Two replication paths.** MySQL ROW/FULL binlog integration includes the
  receiver in every server build. Native MyDB WAL replication supports
  asynchronous and semi-synchronous operation with controlled role changes.

Read the [feature overview](feature-overview.md)
for the supported scope of each capability.

## Compatibility and evaluation boundaries

- The default isolation level is `READ COMMITTED`. `REPEATABLE READ` uses
  snapshot isolation without InnoDB gap/next-key locks; application transaction
  semantics must be evaluated explicitly.
- MyDB uses its own storage engine and physical formats. InnoDB data files and
  plugin binaries cannot be reused. Use a fresh data directory for evaluation;
  check format compatibility before reopening data or restoring physical backups.
- MySQL replication requires `binlog_format=ROW` and
  `binlog_row_image=FULL`. SBR, MIXED, MINIMAL, and MySQL multi-threaded replica
  apply are unsupported.
- X Protocol, Group Replication, Router, Shell/X, plugin ABI, HANDLER,
  RESOURCE GROUP, and TABLESPACE are unsupported.
- Native replication has no automatic leader election. Role changes require
  external fencing of the former primary. Time travel requires retained undo
  history; its default retention window is zero.
- Windows evaluation targets foreground operation on local NTFS. Windows
  Service lifecycle is not implemented; other Windows versions and filesystems
  have the verification limits documented in the platform guide.

See [hardware and OS requirements](hardware-and-os-requirements.md),
[version changes](changing-versions.md),
and [storage formats](storage-format.md).

## Release validation

The release is built from the `v1.0.0` tag with Rust 1.95.0, locked dependencies,
default features, and the repository's release profile. Package validation on
each platform checks extracted file hashes, binary versions and help, required
TLS connections, typed SQL, transaction rollback, crash recovery, and secondary
index reads. Linux binaries also pass the glibc 2.17 ABI check.

The published GitHub Release records the source commit and validation runs.

## Release packages

Assets contain these three archives and `SHA256SUMS`.

| Platform | Archive | Native validation environment |
| --- | --- | --- |
| macOS Apple Silicon | `mydb-1.0.0-macos-arm64.tar.gz` | macOS 26.5.1 ARM64 |
| Linux x86_64 | `mydb-1.0.0-linux-x86_64.tar.gz` | Ubuntu 24.04 x86_64; built against glibc 2.17 |
| Windows x64 | `mydb-1.0.0-windows-x86_64.zip` | GitHub `windows-2022` x64 hosted runner |

Every runtime archive includes the database server (`mydb`), SQL client
(`mydb-cli`), backup tool (`mydb-backup`), the Apache-2.0 license, third-party
license texts, and required corresponding MPL source archives. Windows
executables use the `.exe` suffix and require compatible Visual C++ and
Universal CRT runtimes. Other source-build targets do not imply prebuilt
archives. Container images are outside this Release's attachments.

## Documentation, feedback, and license

- [Documentation](README.md)
- [Issue reporting guide](reporting-issues.md)
- [Report an issue](https://github.com/yzsind/wodenbase/issues) with the exact version,
  OS, relevant logs, and reproducible SQL or scripts.
- [Apache License 2.0](../LICENSE)
