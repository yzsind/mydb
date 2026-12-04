<!-- Automatically generated; do not edit. -->
# Storage Format Versions

This table describes this source checkout; use the matching tag for release binaries.
See [changing versions](changing-versions.md) before reusing existing data.

The current development format is incompatible with earlier versions. If versions do not match, use a new `MYDB_DATA_DIR` or rebuild the data directory; mydb does not migrate it silently.

| Format | Version |
| --- | --- |
| storage control / owner-transfer proof | 2 / 1 |
| semantic view / graph storage / partial-index predicate | 3 / 1 / 1 |
| row codec specification | 1 |
| collation key semantics | 4 |
| catalog / WAL | 76 / 44 |
| heap page / MVCC row | 15 / 9 |
| B-tree index file / page | 26 / 18 |
| undo binary / tablespace | 15 / 3 |
| overflow | 4 |
| paged vector container (HNSW / IVF) index / page | 9 / 4 |
| Zone Map file / page | 8 / 3 |
| legacy in-memory HNSW snapshot | 3 |
| spatial R-tree page | 2 |
| vector state envelope | 1 |
| JSONB / geometry value / native vector value / binlog VECTOR | 1 / 1 / 1 / 2 |
| commit ledger / history index | 2 / 2 |
| binlog manifest | 2 |
| replica progress / replication slot | 1 / 1 |
| MySQL channel / relay record | 1 / 2 |
| WAL retention / persisted variables / AI keyring | 1 / 1 / 1 |
| CTAS intent / native base-backup install journal | 1 / 1 |
| native replication metadata / protocol | 3 / 4 |
| commit clock watermark | 2 |
| native backup image / mode pointer | 6 / 2 |
| local backup repository | MYDB_BACKUP_REPOSITORY/3 |
| object backup repository | MYDB_OBJECT_BACKUP_REPOSITORY/1 |
| backup bundle | 3 |
| backup catalog checkpoint / packed lineage | 1 / 1 |

The directory fingerprint covers the core physical and semantic formats,
including the bytes needed to replay WAL. Native replication additionally
checks the wire protocol version. Physical backup
checks the core formats plus the persisted variables and XA binlog data it
can carry. Node-local files and backup containers have their own version
checks. The directory's control version, required features and checksum
are checked before writable recovery.
