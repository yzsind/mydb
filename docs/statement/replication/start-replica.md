# `START REPLICA`

## Description

Starts the IO/SQL threads of a MySQL→wodenbase channel; START SLAVE is a deprecated alias.

## Syntax

```ebnf
<start-replica> ::= ( 'START REPLICA' | 'START SLAVE' )
                    [ <thread-selector> ]
                    [ 'UNTIL' <until-condition> ]
                    [ 'FOR CHANNEL' <string-literal> ]
<thread-selector> ::= 'IO_THREAD' | 'SQL_THREAD'
                      | 'IO_THREAD' ',' 'SQL_THREAD'
                      | 'SQL_THREAD' ',' 'IO_THREAD'
<until-condition> ::= ( 'SOURCE_LOG_FILE' '=' <string-literal> ','
                        'SOURCE_LOG_POS' '=' <unsigned-integer> )
                      | 'SQL_BEFORE_GTIDS' '=' <string-literal>
                      | 'SQL_AFTER_GTIDS' '=' <string-literal>
                      | 'SQL_AFTER_MTS_GAPS'
```

## Behavior, Prerequisites, and Limitations

- Omitting the selector starts both threads. UNTIL is meaningless for IO_THREAD and is rejected.
- Returns an explicit error when the channel is not configured, or the relay state requires a resync. The receiver is compiled into every build; there is no receiver Cargo feature to enable.
- The legacy SLAVE spelling produces a deprecation warning.
- Starting only IO_THREAD preserves a pending UNTIL condition. Stopping and restarting SQL apply also preserves an unsatisfied target unless a new UNTIL is supplied. Once the target has stopped apply, a subsequent SQL start without UNTIL resumes normal apply.

## Privileges, Results, and Operational Details

Requires REPLICATION_SLAVE_ADMIN. Omitted FOR CHANNEL means `default`, not every configured channel. IO_THREAD and SQL_THREAD can be selected in either comma-separated order. UNTIL is a SQL-apply condition and is invalid with IO_THREAD alone. SQL_BEFORE/AFTER_GTIDS use valid UUID interval sets; SQL_AFTER_MTS_GAPS stops at the first transaction boundary in the single-applier model, including anonymous transactions.

START returns after starting/requesting the configured threads. Check SHOW REPLICA STATUS for actual IO connection, SQL apply, errors and target GTID attainment. The source must provide ROW/FULL, a consistent initialized dataset, and a readable nonempty `@@global.server_uuid`. Source identity is required for crash-safe row receipts; an unavailable identity stops IO with error 1236 instead of accepting transactions that cannot be safely deduplicated after a crash. Older relay row transactions without a source UUID are rejected before replay; reinitialize such a channel from a consistent snapshot. Invalid GTID sequence numbers and row events without a preceding TABLE_MAP also stop IO with error 1236.

## Examples

```sql
START REPLICA FOR CHANNEL 'main';
START REPLICA SQL_THREAD UNTIL SQL_AFTER_GTIDS='11111111-1111-4111-8111-111111111111:1-100'
FOR CHANNEL 'main';
```

## See Also

- [Replication and binlog index](README.md)
- [Native replication deployment](../../native-replication.md)
- [Syntax conventions](../syntax-conventions.md)
