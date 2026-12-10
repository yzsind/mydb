# Changing wodenbase Versions

Moving from pre-rename MyDB to wodenbase requires a fresh data directory and
backup repository. Recreate any native replicas with the destination build.
See [the namespace boundary](wodenbase-renaming.md) and
[current formats](storage-format-versions.md). The comparisons between MyDB
versions below describe historical releases before the rename.

The current development collation-key semantics version is 7. JSON_UNQUOTE and
`->>` now derive `utf8mb4_bin` results independently of their inputs and session.
Version 7 also includes exact mainstream native and ASCII weights and virtual
PAD SPACE ordering. Functional keys and partial-index membership can depend on
these semantics;
directories, physical backups and native replication peers using the preceding
semantics are rejected. Transfer logical schema and data into a fresh directory.

Verify physical format compatibility before reusing data. Pin a release archive
and its checksum or an image digest to identify a recoverable deployment.
Use the [format registry](storage-format-versions.md) from the matching Git tag
when operating a release.

Recorded physical format versions are unchanged from 1.0.7 to 1.0.8, but CJK
binary key encoding and PAD SPACE KEY partition routing change. Unchanged
markers do not establish compatibility: use logical transfer into a fresh
directory for affected data, or the whole database if its scope cannot be
established as unaffected. Physical restore and native reseeding do not
rebuild those semantics. Review the workload priority defaults. See the
[1.0.8 release notes](release-notes-1.0.8.md#moving-from-107-to-108).

Use the logical-transfer path below when moving from 1.0.6 to 1.0.7 because
catalog and WAL formats advance from 75/43 to 76/44. Unchanged backup container
and native replication protocol versions do not make the physical contents
compatible. See the
[1.0.7 release notes](release-notes-1.0.7.md#moving-from-106-to-107).

Moving from 1.0.5 to 1.0.6 also requires logical transfer because
storage control, semantic views, collation keys, and physical
transfer formats changed. See the
[1.0.6 release notes](release-notes-1.0.6.md#moving-from-105-to-106) for versions
and migration requirements. Moving from 1.0.4 to 1.0.5 also requires logical
transfer because the WAL and B-tree formats changed; see the
[1.0.5 release notes](release-notes-1.0.5.md#moving-from-104-to-105) for format
versions and graph migration, and the
[1.0.4 release notes](release-notes-1.0.4.md#moving-from-103-to-104) for the
previous migration.

## Choose a path

| Change | Supported approach |
| --- | --- |
| Compatible physical formats | Stop cleanly, preserve a full backup and keys, then reopen with the compatible binary and validate |
| Incompatible physical formats | Start a fresh directory and reload logical schema/data whose SQL and types the destination supports |
| Physical backup restore | Use a binary compatible with that backup's formats; this is not a format-conversion tool |
| Native replica replacement | Peers must match physical formats; reseeding is not cross-format migration |

## Rehearsal and cutover

1. Record SELECT VERSION(), executable or image checksum, configuration, session
   SQL modes, persisted globals, keys and the source format registry.
2. Rehearse a verified physical backup restore with the original compatible
   binary. Keep the old binary and protected keys available.
3. Export logical definitions and data while the source is quiescent. Use the
   client/driver to preserve unsigned integers, DECIMAL, bytes, temporal values,
   JSON, geometry and native vectors. Table-by-table SELECT/INSERT is a supported
   building block; there is no universal cross-version logical export command
   that promises every native feature. Inspect SHOW CREATE results and recreate
   users/grants, routines, events and policies deliberately.
4. Load into an independent fresh directory with the new binary. Reconcile
   counts, primary-key ranges and deterministic content digests, then run
   representative SQL, transactions, indexes and permission checks. Never reuse
   an incompatible source directory or edit format markers.
5. For final cutover, stop application writes, repeat or finish the consistent
   transfer, validate and switch the application endpoint. Enable scheduled events
   on only the intended writer. Keep the original instance stopped and preserved.

If acceptance fails before new writes, switch back to the unchanged old instance.
Once the new instance accepts writes, returning to the old copy loses those new
writes unless an independently validated reconciliation path exists. Native WAL
and physical backup cannot supply a cross-format rollback bridge. Zero-downtime
upgrade and automatic downgrade are not supported; plan the rollback path before
switching writes.

See [MySQL migration](mysql-migration.md), [backup](backup-and-recovery.md) and
[storage recovery](storage-format.md).
