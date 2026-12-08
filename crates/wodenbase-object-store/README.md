# wodenbase-object-store

Bounded, signed access to administrator-configured S3 and OSS buckets,
independent of the SQL engine and database startup configuration.

Call `validate_config(config_path)` at startup and
`Store::open(&location, config_path)` to open an allowed bucket/prefix. The
caller resolves the optional configuration path. The database adapter reads
`WB_OBJECT_STORE_CONFIG` through its immutable startup configuration overlay;
the crate does not read that variable itself. Configuration and credential
formats are documented in [Backup and recovery](../../docs/backup-and-recovery.md).

The first successful nonempty configuration is cached process-wide. Subsequent
opens reuse those clients and their prefix allowlists. An absent path is valid
for startup validation, but opening an unconfigured store fails. Failed or empty
loads do not prevent a later configuration load.

Stores support bounded reads, exclusive-end byte ranges, existence checks,
paginated listing and create-only writes. Existing signing, credential
precedence, HTTPS and CA validation, configuration permissions, request
timeouts, concurrency limits, cancellation and uncertain-write errors are
preserved. Each request accepts an optional atomic cancellation flag.

The `test-support` feature exposes a local HTTP fixture for downstream backup
regressions. It is enabled by the database's dev-dependency and is unnecessary
for normal builds. Tests use isolated loopback ports and need no cloud account.

Run `cargo nextest run -p wodenbase-object-store` from the repository root.
