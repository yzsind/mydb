# `RESET BINARY LOGS AND GTIDS`

## Description

Resets binlog files and GTID execution state; RESET MASTER is a deprecated alias.

## Syntax

```ebnf
<reset-binlogs> ::= 'RESET BINARY LOGS AND GTIDS' | 'RESET MASTER'
```

## Behavior, Prerequisites, and Limitations

- High-impact operation: deletes/rebuilds the source's binlog history and resets GTID state; existing replicas may have to be reconfigured.
- Clearing GTID execution history does not rewind this server UUID's GTID allocation watermark. New transactions receive fresh GTIDs, including after restart, so a disconnected GTID replica cannot silently skip them as reused identifiers. This is a deliberate safety difference from restarting the sequence at 1.
- Executes under the commit gate and requires administrative privileges; the deprecated alias produces a warning.

## Privileges, Results, and Operational Details

Requires global RELOAD. Disabled binlogging returns 1235. This deletes source logical history/GTID state under the commit gate; it is not RESET REPLICA and does not reset native WAL timeline/slot state. Existing dump consumers can no longer assume old coordinates remain valid. Establish a recovery/downstream reinitialization plan before executing; ordinary ROLLBACK does not recover deleted files.

## Examples

```sql
RESET BINARY LOGS AND GTIDS;
```

## See Also

- [Replication and binlog index](README.md)
- [Native replication deployment](../../native-replication.md)
- [Syntax conventions](../syntax-conventions.md)
