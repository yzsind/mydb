#!/usr/bin/env bash
set -euo pipefail

mkdir -p /tmp/mydb
export TMPDIR=/tmp/mydb

cd "$(dirname "$0")/.."
source_file="src/storage/format_versions.rs"
output_file="docs/storage-format-versions.md"

version() {
  local name="$1"
  local value
  value="$(sed -nE "s/^pub const ${name}: [^=]+ = ([0-9]+);$/\\1/p" "$source_file")"
  if [[ -z "$value" ]]; then
    echo "missing format constant ${name} in ${source_file}" >&2
    exit 1
  fi
  echo "$value"
}

text_format() {
  local value
  value="$(sed -nE "s/^pub const ${1}: .* = \"([^\"]+)\";$/\\1/p" "$source_file")"
  if [[ -z "$value" ]]; then
    echo "missing format constant ${1} in ${source_file}" >&2
    exit 1
  fi
  echo "$value"
}

tmp_file="$(mktemp /tmp/mydb/storage-format-versions.XXXXXX)"
trap 'rm -f "$tmp_file"' EXIT

cat >"$tmp_file" <<EOF
<!-- Automatically generated; do not edit. -->
# Storage Format Versions

This table describes this source checkout; use the matching tag for release binaries.
See [changing versions](changing-versions.md) before reusing existing data.

The current development format is incompatible with earlier versions. If versions do not match, use a new \`WB_DATA_DIR\` or rebuild the data directory; wodenbase does not migrate it silently.

| Format | Version |
| --- | --- |
| storage control / owner-transfer proof | $(version STORAGE_CONTROL_VERSION) / $(version PAGE_OWNER_PROOF_VERSION) |
| semantic view / graph storage / partial-index predicate | $(version VIEW_QUERY_VERSION) / $(version GRAPH_STORAGE_VERSION) / $(version INDEX_PREDICATE_VERSION) |
| row codec specification | $(version ROW_CODEC_SPEC_VERSION) |
| collation key semantics | $(version COLLATION_KEY_VERSION) |
| catalog / WAL | $(version CATALOG_VERSION) / $(version WAL_VERSION) |
| heap page / MVCC row | $(version HEAP_PAGE_VERSION) / $(version MVCC_ROW_VERSION) |
| B-tree index file / page | $(version INDEX_VERSION) / $(version INDEX_PAGE_VERSION) |
| undo binary / tablespace | $(version UNDO_BINARY_VERSION) / $(version UNDO_TABLESPACE_VERSION) |
| overflow | $(version OVERFLOW_VERSION) |
| paged vector container (HNSW / IVF) index / page | $(version PAGED_HNSW_INDEX_VERSION) / $(version PAGED_HNSW_PAGE_VERSION) |
| Zone Map file / page | $(version ZONE_MAP_VERSION) / $(version PAGED_ZONE_MAP_PAGE_VERSION) |
| legacy in-memory HNSW snapshot | $(version IN_MEMORY_HNSW_VERSION) |
| spatial R-tree page | $(version SPATIAL_PAGE_VERSION) |
| vector state envelope | $(version VECTOR_STATE_VERSION) |
| JSONB / geometry value / native vector value / binlog VECTOR | $(version JSONB_VERSION) / $(version GEOMETRY_VALUE_VERSION) / $(version NATIVE_VECTOR_VALUE_VERSION) / $(version VECTOR_BINLOG_VERSION) |
| commit ledger / history index | $(version COMMIT_LEDGER_VERSION) / $(version HISTORY_INDEX_VERSION) |
| binlog manifest | $(version BINLOG_MANIFEST_VERSION) |
| replica progress / replication slot | $(version REPLICA_PROGRESS_VERSION) / $(version REPLICATION_SLOT_VERSION) |
| MySQL channel / relay record | $(version MYSQL_CHANNEL_VERSION) / $(version MYSQL_RELAY_VERSION) |
| WAL retention / persisted variables / AI keyring | $(version WAL_RETENTION_VERSION) / $(version PERSISTED_SYSVARS_VERSION) / $(version AI_KEYRING_VERSION) |
| CTAS intent / native base-backup install journal | $(version CTAS_INTENT_VERSION) / $(version BASE_BACKUP_INSTALL_VERSION) |
| native replication metadata / protocol | $(version NATIVE_REPLICATION_METADATA_VERSION) / $(version NATIVE_REPLICATION_PROTOCOL_VERSION) |
| commit clock watermark | $(version COMMIT_CLOCK_VERSION) |
| native backup image / mode pointer | $(version NATIVE_IMAGE_VERSION) / $(version IMAGE_MODE_VERSION) |
| local backup repository | $(text_format BACKUP_REPOSITORY_FORMAT) |
| object backup repository | $(text_format REMOTE_BACKUP_REPOSITORY_FORMAT) |
| backup bundle | $(version BACKUP_BUNDLE_VERSION) |
| backup catalog checkpoint / packed lineage | $(version BACKUP_CHECKPOINT_VERSION) / $(version BACKUP_LINEAGE_VERSION) |

The directory fingerprint covers the core physical and semantic formats,
including the bytes needed to replay WAL. Native replication additionally
checks the wire protocol version. Physical backup
checks the core formats plus the persisted variables and XA binlog data it
can carry. Node-local files and backup containers have their own version
checks. The directory's control version, required features and checksum
are checked before writable recovery.
EOF

case "${1:---check}" in
  --write)
    cp "$tmp_file" "$output_file"
    ;;
  --check)
    if ! cmp -s "$tmp_file" "$output_file"; then
      diff -u "$output_file" "$tmp_file" || true
      echo "storage format version documentation is stale; run $0 --write" >&2
      exit 1
    fi
    python3 - <<'PY'
import hashlib
from pathlib import Path

root = Path("tests/fixtures/storage-format-v1")
expected = {}
for line in (root / "SHA256SUMS").read_text().splitlines():
    digest, name = line.split()
    if name in expected:
        raise SystemExit(f"duplicate persistent-format fixture: {name}")
    expected[name] = digest
actual = {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
          for path in root.glob("*.bin")}
empty = sorted(path.name for path in root.glob("*.bin") if path.stat().st_size == 0)
if empty:
    raise SystemExit(f"empty persistent-format fixtures: {empty}")
if actual != expected:
    changed = sorted(name for name in actual.keys() | expected.keys()
                     if actual.get(name) != expected.get(name))
    raise SystemExit(f"persistent-format fixture checksum mismatch: {changed}")
PY
    ;;
  *)
    echo "usage: $0 [--check|--write]" >&2
    exit 2
    ;;
esac
