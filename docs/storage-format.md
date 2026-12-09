# Data Directory, Persistence, and Recovery

This guide explains the files in a wodenbase data directory, their operational roles,
and the boundaries of crash recovery. For supported sizes and configuration,
see [Server Limits](limits.md) and [Startup Configuration](configuration.md).

## Format Compatibility

The [generated format registry](storage-format-versions.md) lists the current
catalog, WAL, heap, index, undo, replication, and backup versions. Physical
compatibility and automatic migration between development formats are not
guaranteed. Unsupported versions or required features are rejected before
writable recovery; use a compatible server or rebuild the data directory.

Check physical compatibility before reusing a data directory, restoring a
backup, or connecting native replication nodes. The product version alone does
not establish format compatibility.

Pre-rename MyDB directories and physical backups are incompatible with this
checkout even when both builds report product version `1.0.8`. Use a fresh
directory and repository, and transfer logical schema and data with the original
compatible build; see the [migration checklist](wodenbase-renaming.md#migration-checklist).

The directory control file describes the core format required to open an
instance. This includes the semantic view format and the index baselines
referenced by physical WAL. Replication handshake compatibility and backup
compatibility also account for the formats each operation transfers. The
server checks node-local state with the readers responsible for those files.

Use the original matching build to open directories and read physical
backups from an earlier preview format. See
[changing versions](changing-versions.md) for logical transfer.

## Data Directory Layout

The following are the canonical paths; files are created on demand, and not every data directory contains every item.

```text
<WB_DATA_DIR>/
├── wodenbase.lock
├── objects/
│   ├── tables/<storage_id>/
│   │   ├── <generation>.heap
│   │   ├── <generation>.lob
│   │   ├── <generation>.zm
│   ├── indexes/<storage_id>/<generation>/
│   │   ├── <index_id>.idx
│   │   ├── <index_id>.hvec
│   │   └── <index_id>.hnsw
├── system/
│   ├── storage.control
│   ├── object-owners/<path-digest>.owner
│   ├── catalog/
│   │   ├── <dd_table_id>.heap
│   │   ├── <dd_table_id>.lob
│   │   ├── <dd_table_id>.zm
│   │   └── indexes/<dd_table_id>/<generation>/<index_id>.<ext>
│   ├── wal/wal-<16-hex-digit-segment-id>.log
│   ├── undo/
│   │   ├── undo.manifest
│   │   └── undo-<segment-id>.seg
│   ├── replication/
│   ├── tmp/
│   │   ├── temp_tables/
│   │   └── temp_indexes/
│   ├── commit-ledger.v1
│   └── history-index.v1
└── binlog/
    ├── manifest.json
    └── binlog.<sequence>
```

Objects use stable IDs and physical generations rather than SQL names.
Renaming a table or index does not rename its bulk data files. Each partition
has a separate storage ID. Files are created on demand, and temporary tables
have a different lifecycle from persistent objects.

Treat the data directory as a unit. Do not rename, edit, or delete individual
files to repair a table, reclaim space, or copy a running database. Use
[physical backup and recovery](backup-and-recovery.md) or
[native replication](native-replication.md) for a consistent copy.

## Persistent Files and Rebuildable Data

| Data | Role and operational boundary |
| --- | --- |
| Data Dictionary and user `.heap` files | Authoritative schema and current row data; required for recovery |
| `.lob` files | Externalized large values, including values needed by older row versions |
| B-tree, full-text, spatial, and vector indexes | Persistent query structures; repair and rebuild behavior depends on the index and recovery state |
| `.zm` files | Automatic Zone Map pruning summaries; untrusted summaries fall back to ordinary scans |
| WAL | Recovery records after a checkpoint and the stream used by native replication and WAL archiving |
| Undo | Transaction rollback, consistent reads, and retained time-travel history |
| Commit ledger | Persistent commit-time information required for historical visibility |
| History index | Accelerator for historical key lookups; degraded access falls back to heap/undo when the required history remains available |
| Binlog and replication metadata | Logical replication events, retained positions, and channel state |
| `system/tmp` | Temporary tables and execution work; temporary state is not a substitute for persistent data |

Persistent indexes and summaries are managed by the server. A structure being
rebuildable does not make deleting its file a supported maintenance operation.

## WAL, Undo, and Durability

Standard heap, LOB, index, vector, and Zone Map pages are 16 KiB. WAL is a
segmented stream of variable-length records; the default segment rotation
threshold is 256 MiB. WAL is not a sequence of data pages.

The server writes recovery records before flushing the associated dirty data
pages. Checkpoints establish a recoverable boundary before old WAL can be
reclaimed. Active transactions, backups, replicas, and retained history can
keep WAL or undo alive beyond a nominal rotation or retention target.

The default `strict` durability mode synchronizes WAL before acknowledging a
commit. Its power-loss guarantee depends on storage honoring synchronization
requests. Other durability modes trade guarantees for throughput; see
[durability configuration](configuration.md).

Undo remains necessary with `wb_undo_retention_ms=0`: active transactions and
snapshots still need rollback and older row versions. Large values may remain
allocated while old versions refer to them. Purge and compaction reclaim space
only after the applicable safety horizons have passed. See
[MVCC and Locking](mvcc-and-locking.md#undo-retention-purge-and-space-reclamation).

## Property Graph Storage v2

Graph data and derived access paths share a transactional heap and internal
B-trees. Format v2 stores property-index entries as separate MVCC records,
identified by index object and node ID, with an ordered property key and source
heap location. STRING keys retain byte ordering; signed INT64 keys use an
order-preserving encoding. Missing and null properties have no entry.

Projection base records contain immutable column fragments. A unique
projection-object/element-ID key locates each current MVCC overlay, including
membership changes and tombstones for elements present in the base. Source
changes and published derived records share the same WAL/undo transaction.

Versioned object descriptors distinguish Building, Public and Failed objects.
Only snapshot-visible Public objects participate in queries and constraints.
Publication commits the final derived tail and Public descriptor together.
Writable startup and replica promotion reclaim incomplete candidates in
batches; ordinary replica replay and sealed backup reads leave them hidden.

The graph format version participates in directory and physical-transfer
compatibility checks. V1 directories and physical images are rejected; rebuild
or logically reload with the matching old binary. There is no implicit v1-to-v2
migration. See [online graph DDL](graph-rag.md#online-graph-ddl-operations).

## Crash Recovery and Corruption

Startup validates physical format admission and the catalog, replays required
WAL, rolls back incomplete transactions, restores prepared XA state, and checks
the persistent structures needed before accepting connections.

An incomplete WAL tail can be truncated under the recovery rules. Mid-stream
corruption, missing required data, or an invalid authoritative structure is an
error. Recovery is not a promise to salvage arbitrary corruption, and a
formatted page is never silently treated as empty because it fails validation.

Optional accelerators can fall back or rebuild when supported. For example,
untrusted Zone Maps fall back to scans, and historical indexes can fall back
to heap/undo while the required history is retained. These paths preserve SQL
visibility; they do not replace lost authoritative data.

After a startup or I/O failure, preserve the complete data directory and logs
before attempting recovery. Record the exact build and error, check storage
health and free space, and follow [Backup and Recovery](backup-and-recovery.md).
Use [Reporting Issues](reporting-issues.md) when recovery fails explicitly.

## Related Documentation

- [Storage Format Versions](storage-format-versions.md)
- [Backup and Recovery](backup-and-recovery.md)
- [Native Replication](native-replication.md)
- [MVCC and Locking](mvcc-and-locking.md)
- [SQL ROWID](rowid.md)
- [Hardware and OS Requirements](hardware-and-os-requirements.md)

Use [Changing wodenbase Versions](changing-versions.md) for format checks, logical reload, validation and rollback planning.
