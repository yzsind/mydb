# Recover a forgotten root password

If another account can administer passwords, use the existing `ALTER USER`
statement with that account. Otherwise, use the offline recovery command below.
`WB_ROOT_PASSWORD` initializes a new data directory only; changing it does not
reset an existing account.

## Stop, reset, and restart

1. Stop the server with its normal service manager and prevent automatic restart.
2. Run the installed binary as the operating-system account that owns the data
   directory. Supply the existing directory explicitly:

   ```bash
   wodenbase admin reset-root-password --data-dir /var/lib/wodenbase
   ```

   Check the printed directory, storage UUID, and account. Enter the new password
   twice at the hidden terminal prompts. No old database password is required.
3. Start the service normally with its original configuration. Verify the new
   password with the real client, entering it at the prompt:

   ```bash
   mysql --host=127.0.0.1 --port=8738 --user=root --password \
     --execute='SELECT CURRENT_USER()'
   ```

The default target is exactly `'root'@'localhost'`. To reset another existing root
account, use `--account-host HOST` and verify from a matching client source.
`--account-host '%'` selects the literal `%` account, not every root account.
Host strings containing backslashes or control characters are rejected.
A permanently locked account requires the additional `--unlock` option; otherwise
the whole operation is refused. Missing or renamed root accounts are not recreated.

The command acquires the existing data-directory lock immediately and fails if a
server or another recovery process owns it. It opens no MySQL, HTTP, MCP, or native
replication listener and starts no event scheduler or replication receiver. It
uses a 256 MiB advisory memory target, a 64 MiB executor budget, and a 64 MiB page
buffer. Unix ownership checks are required; unsupported platforms reject the operation.
Running as OS root does not bypass a different database owner's identity.

## Configuration and password handling

Recovery reads the versioned `system/admin-recovery.json` contract in the data
directory. Normal server startup publishes it after applying effective settings;
relevant runtime global changes update it before and after activation. An
interrupted update disables offline recovery until a successful normal startup
regenerates the contract. Existing directories created by older binaries must
first be started successfully with a binary that supports this feature, then
stopped. No database login is needed for that startup.

The command does not read configuration files, accept `--config`, or inherit
`WB_*` settings. This includes initialization passwords, role overrides, repair
switches, and listener settings. It never guesses whether binary logging was
previously enabled. Missing, corrupt, incompatible, or foreign recovery metadata
is an error; preserve the directory and use normal startup to diagnose it.

For automation, explicitly select stdin and confirm noninteractive execution:

```bash
wodenbase admin reset-root-password --data-dir /var/lib/wodenbase \
  --password-stdin --yes < /secure/runtime/new-root-password
```

Protect that input file and remove it using your credential-management process.
Do not put passwords in command arguments. Input must be one nonempty UTF-8
password, optionally terminated by LF or CRLF. Spaces are preserved. NUL, embedded
line breaks, invalid UTF-8, and input over 4096 bytes are rejected. Existing plugin
limits also apply: SHA-256 password plugins accept at most 256 bytes. A missing
terminal never silently selects stdin mode.

## What changes

One DD/WAL transaction replaces the primary password, discards any retained
secondary password, clears password expiration and temporary failed-login state,
and optionally unlocks the account. Both previous login passwords become invalid.
The new password must differ from both previous passwords, even when password
history is disabled. Password strength, password history, and reuse intervals
still apply; the old password requirement is waived for this authorized offline operation.

The authentication plugin, grants, roles, TLS/X509 requirements, host rules,
resource limits, password policies, attributes, other accounts, and API keys stay
unchanged. A password reset does not restore revoked administrator privileges or
revoke REST/MCP API keys. If credentials were compromised, revoke affected API
keys separately after recovering access. Existing TLS and source requirements
must still be met when verifying login.

The command waits for local durable storage before reporting success. When binary
logging is enabled, it uses the existing authentication DDL transaction mechanism,
with hashed credentials rather than plaintext, and preserves binlog/GTID history.
Recovery does not delete WAL, binlogs, replication metadata, or backup controls.
A restricted audit file, `system/admin-recovery-audit.jsonl`, records the operation
ID, OS UID, storage identity, target, unlock request, and outcome without passwords
or credential hashes.

## Replication, backups, and failures

- An unfenced standalone or asynchronous native master can be reset. Its physical
  replicas receive the change after normal service resumes. Local success does
  not mean replicas have already applied the change. A master created by a
  completed promotion may retain its former replica progress; that progress must
  match the recorded parent timeline and cluster.
- Physical replicas, pending promotions, write fences, and deployments requiring
  remote commit acknowledgement are refused. Effective super-read-only or
  logical-replica read-only policy also prevents recovery writes. Recover on the
  authoritative writable source, or complete the existing failover procedure first. The command never
  changes the node's role or weakens synchronous commit requirements.
- Configured upstream MySQL replication channels are refused even when stopped.
  Recover on the authoritative source to avoid an upstream account change
  overwriting the local reset. Binlog downstream replay remains subject to its
  ordinary compatibility and filtering rules.
- Read-only backup images, repository bases, incomplete seeds, and unsupported or
  corrupt storage formats are refused. Restore to an ordinary writable instance
  and start it normally before attempting recovery. Restoring an older backup also
  restores its older password state and may require another reset. Recovery
  contracts and audit logs are node-local management files, not replicated state.

Exit status `0` means success; `2` means invalid input, target, password policy, or a
rejected precommit change;
`3` means local authorization or directory-lock failure; `4` means unsupported or
invalid recovery state; `5` means a failure before submitting the password change;
`6` means the password may already have changed, or post-commit reporting failed.
After a result-unknown error, preserve WAL/binlog files and restart normally to
resolve the outcome. Do not assume an error means the old password is still valid,
and do not edit credential files or log history manually.
