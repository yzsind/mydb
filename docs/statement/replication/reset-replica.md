# `RESET REPLICA`

## Description

Resets a channel's relay/progress state; RESET SLAVE is a deprecated alias.

## Syntax

```ebnf
<reset-replica> ::= ( 'RESET REPLICA' | 'RESET SLAVE' )
                    [ 'ALL' ] [ 'FOR CHANNEL' <string-literal> ]
```

## Behavior, Prerequisites, and Limitations

- The channel should be stopped first. Plain RESET keeps connection configuration; ALL also clears the persisted source configuration.
- Does not reset binlog/GTID on the source; the legacy spelling produces a deprecation warning.

## Privileges, Results, and Operational Details

Requires REPLICATION_SLAVE_ADMIN. RESET stops the selected channel before clearing relay/receive progress, retrieved GTIDs, counters and last errors. Plain RESET retains connection configuration. ALL removes its persisted source configuration too. Both preserve the server's executed GTID history; neither resets the source binlog. Prepared source XA in this channel can block reset until its decision is applied. Inspect and intentionally STOP first when planning a reset.

## Examples

```sql
STOP REPLICA FOR CHANNEL 'main';
RESET REPLICA ALL FOR CHANNEL 'main';
```

## Corrupt Relay Recovery

A corrupt relay record stops the channel with the file and byte offset in
Last_Error. The relay is a durable receive boundary; wodenbase does not silently
discard corruption or skip the damaged transaction. Preserve the damaged file
and inspect the source's retained history before resetting the channel.

For GTID auto-position channels, stop the channel, run plain RESET REPLICA
(which retains connection settings and executed GTIDs), then START REPLICA to
retrieve the unapplied history again. The source must still retain that history;
otherwise restore/reseed the replica from a consistent backup. File/position
channels require verified coordinates for the last fully applied transaction
before reconfiguration. Do not use the discarded relay receive position as an
applied position, and do not reset the server's executed GTID history.

## See Also

- [Replication and binlog index](README.md)
- [Native replication deployment](../../native-replication.md)
- [Syntax conventions](../syntax-conventions.md)
