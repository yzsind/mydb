# `SHOW PROCESSLIST`

## Description

Lists current connections, commands, run time, state, and SQL summary.

## Syntax

```ebnf
<show-processlist> ::= 'SHOW' [ 'FULL' ] 'PROCESSLIST'
```

## Behavior, Privileges, and Results

- Without `PROCESS`, the current connection and foreground connections with the same login user name are visible. With `PROCESS`, all registered connections are visible. Non-FULL `Info` is truncated to 100 Unicode characters. FULL keeps the complete available SQL text.
- Connection IDs identify sessions for `KILL` and `EXPLAIN FOR CONNECTION`. Each result is a live snapshot. A statement can finish or change phases immediately after it is observed.
- The first eight columns match the MySQL result layout. Both SQL forms then return fixed wodenbase diagnostics columns. `COM_PROCESS_INFO` and the MySQL-compatible system views retain their own result layouts.

## Live statement diagnostics

The additional fields are SQL `NULL` for elapsed times up to and including one second, idle connections, and background service threads. Active statements use an independent monotonic clock covering scheduling, planning, execution, commit, and result delivery. `Time` retains its existing whole-second state time. The SQL text in `Info` follows the server's existing redaction rules.

- Use `Id` and `Statement_id` together when polling. A new statement, a new cursor fetch, and each separately executed member of a multi-statement request get a new ID. A physically coalesced DML batch is tracked as one `dml_batch`.
- `Stage` is a stable English identifier. Use `Stage_id` to correlate progress for the same stage instance. `Progress_done` counts completed work in `Progress_unit`. A change in unit or a new stage calls for a new comparison. For example, scans may report `rows_examined`, and a recursive CTE may report `iterations` or `states_expanded`.
- `Progress_total` and `Progress_pct` are populated when the instrumented stage has a fixed, reliable total. A percentage of 100 refers to the current stage. Stages without a measured counter return NULL for the progress fields.
- `parallel_index_scan` counts `index_entries_examined` across the scan's workers, including entries rejected by visibility checks or filters. Hash joins that spill report `hash_partition_build` and `hash_partition_probe` in `rows_consumed`, then `hash_partition_replay` in completed `partitions`. The blocking partition phase takes precedence while scans and other input operators feed it.
- `load_data_upload` counts `bytes_received` in LOCAL INFILE data packets. The general record reader can report `load_data_parse` in `rows_parsed` per batch, while `load_data` counts `rows_loaded` into the transaction. Encoded index builds report `rows_encoded`, followed by `index_build_output` with the number of index files written and flushed. Table copy can report separate index, catch-up, and validation phases.
- `Wait_event` reports the representative active wait and `Wait_ms` measures that wait. A NULL event means the snapshot saw no instrumented wait. Examples include `row_lock`, `table_lock`, `metadata_lock`, `transaction_admission`, `wal_sync`, `client_write`, and `sleep`. With concurrent waits, lock waits take precedence, then admission, commit, I/O, and pipeline waits. Equal priority favors the oldest wait.
- `scan_queue_full` means a parallel scan worker is waiting for space in its output queue. The consuming operator can still report progress while a worker waits.
- Retried unique-key and storage table lock conflicts, and online DDL metadata waits, retain the wait's start across retries. The server checks the current locks before reporting a blocker. Ordinary, commented, and binary prepared SHOW commands can use the same operational snapshot without catalog admission.
- With `PROCESS`, `Wait_object` can identify a lock object and `Blocking_id` can identify a unique direct blocking connection. Both are best-effort and can be NULL during contention or when no unique connection can be attributed.

See [ordered columns and wire types](result-columns.md#show-processlist). Reading this metadata does not itself commit user DML.

## Examples

```sql
SHOW FULL PROCESSLIST;
```

For a live row-lock wait, `Stage` can be `update`, `Wait_event` can be `row_lock`, and `Blocking_id` can identify the session holding the conflicting lock.

## See Also

- [Metadata and diagnostics index](README.md)
- [Syntax conventions](../syntax-conventions.md)
