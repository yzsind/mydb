# `FLUSH HOSTS`

## Description

Clears host failure state and unblocks hosts blocked due to connection errors.

## Syntax

```ebnf
<flush-hosts> ::= 'FLUSH HOSTS'
```

## Behavior, Privileges, and Limitations

- wodenbase has no separate MySQL host cache; the command resets the account's failed_login_count to provide an equivalent unlock.
- It does not modify passwords, SSL, or account lockout policy.

## Privileges, Transaction, and Result Details

Requires global RELOAD and implicitly commits preceding DML. It clears per-account failed-login counters and temporary failed-login lockouts, not explicit ACCOUNT LOCK or password/TLS policy. wodenbase has no separate MySQL DNS/host-cache flush. Changing the policy or resetting counters does not rotate credentials.

## Examples

```sql
FLUSH HOSTS;
```

## See Also

- [Maintenance and administration index](README.md)
- [Syntax conventions](../syntax-conventions.md)
