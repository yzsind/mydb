# wodenbase Product Namespace and Migration

This checkout uses **wodenbase** for the product, executables and owned Cargo
packages. The product version remains 1.0.8 and the MySQL compatibility version
remains 8.0.46. This change does not publish replacement release assets.

| Surface | Current name | Previous name |
| --- | --- | --- |
| Server | `wodenbase` | `mydb` |
| Client and backup launcher | `wodenbase-cli`, `wodenbase-backup` | `mydb-cli`, `mydb-backup` |
| Environment variables | `WB_*` | `MYDB_*` |
| Client environment variables | `WB_CLI_*` | `MYDB_CLI_*` |
| Product SQL variables | `wb_*` | `mydb_*` |
| Product information-schema views | `WB_*` | `MYDB_*` |
| Product status variables | `Wb_*` | `Mydb_*` |
| Native administration keyword | `WB` | `MYDB` |
| Server option group | `[wodenbase]` | `[mydb]` |
| Client option group | `[wodenbase-cli]` | `[mydb-cli]` |
| Service and OS account | `wodenbase` | `mydb` |
| Service configuration | `/etc/wodenbase/wodenbase.cnf` | `/etc/mydb/mydb.cnf` |
| Service data directory | `/var/lib/wodenbase` | `/var/lib/mydb` |
| Unix client configuration | `~/.wodenbase-cli.cnf` | `~/.mydb-cli.cnf` |
| Windows client configuration | `%APPDATA%\wodenbase-cli\config.ini` | `%APPDATA%\mydb-cli\config.ini` |
| Client history | `~/.wodenbase-cli_history` | `~/.mydb-cli_history` |

Ordinary MySQL names and options such as `--host`, `--port`, `[mysqld]`,
`mysql`, `information_schema`, and standard replication SQL retain their names.
`SHOW ENGINE WB STATUS` names the native monitor; `ENGINE=wodenbase` remains
the native storage-engine name in table definitions.
CLI overrides environment settings, which override `[wodenbase]`, which overrides
`[mysqld]`; defaults apply last. See [configuration](configuration.md).

Old names are not aliases. Server startup rejects any `MYDB_*` environment
variable, even if its `WB_*` replacement is also set, and rejects the `[mydb]`
option group. Help, version and offline backup commands retain their independent
configuration-loading behavior.

The client reads only its new default configuration path and `WB_CLI_*`
environment variables. An old default configuration file is not discovered;
an explicitly loaded file containing `[mydb-cli]` is rejected. Review the
[client configuration rules](wodenbase-cli.md#configuration-and-parameter-reference)
when moving settings and history.

## Migration checklist

1. Keep the original executable, data directory, backups and protected keys.
   Export logical schema and data with the original compatible build while
   writes are quiescent; see [changing versions](changing-versions.md).
2. Build this checkout or use a package produced from it. Historical download
   assets retain the old executable names and formats. Renaming those files
   does not convert them into wodenbase binaries.
3. Update application launch commands, service units, container mounts, secret
   injection, environment files and monitoring queries using the names above.
   Remove inherited `MYDB_*` variables from the server environment. Review
   [startup configuration](configuration.md), [systemd installation](systemd.md)
   and [Docker deployment](docker.md) for their configuration-loading rules.
4. Start with a fresh data directory and backup repository. Review exported
   definitions, routines and scripts for native SQL names such as `mydb_*`,
   `information_schema.MYDB_*` and `SHOW MYDB`. Change product interfaces
   deliberately; do not globally replace names inside application data, object
   names or credentials. Import the reviewed logical schema and data, then
   validate results, indexes, permissions and representative transactions.
5. Recreate native replicas with matching destination builds and take a new
   verified backup. Switch application writers only after validation. Preserve
   the original instance for the planned rollback procedure.

Check the destination's identity and native diagnostics after connecting:

```sql
SELECT VERSION(), @@version_comment;
SHOW ENGINE WB STATUS;
SHOW WB MEMORY;
SELECT * FROM information_schema.WB_CACHES;
```

`VERSION()` has the form `8.0.46-wodenbase-1.0.8-<build-date>` and
`@@version_comment` is `wodenbase`. Record the source revision and executable
checksum as well; the unchanged product version does not establish physical
compatibility.

## Storage and replication boundary

Use a **fresh data directory and a new backup repository**. Previous MyDB data
directories, physical backups, and native replication peers are incompatible.
The server rejects their format identity before recovery. There is no in-place
migration or mixed-version native replication support. Logical SQL exports can
be reviewed and imported using the new namespace.

Historical release notes and performance reports describe the versions that
were actually measured. The GitHub repository is now
[`yzsind/wodenbase`](https://github.com/yzsind/wodenbase). Image-repository and
community coordinates are unchanged. Existing download links use the new
repository address and retain the original asset names; they do not imply
that wodenbase binaries have been uploaded.

## References that retain the old name

- Historical release asset names, mirror URLs, Docker Hub and community
  coordinates retain their existing names. Renaming the source and GitHub
  repository does not publish renamed binaries or images. Current Docker
  examples build the local tag `wodenbase:local`.
- Historical release notes, benchmark reports and captured result fixtures keep
  the names and versions of the builds they describe. They are not current
  configuration examples.
- Local development artifacts remain under `/tmp/mydb/<task>/` as required by
  the repository's development policy. Checkout and test-server paths are
  locations, not product interfaces.
- Legacy-format fixtures and rejection tests deliberately use old identifiers
  to verify that incompatible inputs are rejected. Ordinary SQL string data
  is independent of the product namespace.
