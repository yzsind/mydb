# wodenbase product namespace

This checkout uses **wodenbase** for the product, executables and owned Cargo
packages. The product version remains 1.0.8 and the MySQL compatibility version
remains 8.0.46. This change does not publish replacement release assets.

| Surface | Current name | Previous name |
| --- | --- | --- |
| Server | `wodenbase` | `mydb` |
| Client and backup launcher | `wodenbase-cli`, `wodenbase-backup` | `mydb-cli`, `mydb-backup` |
| Environment variables | `WB_*` | `MYDB_*` |
| Product SQL variables | `wb_*` | `mydb_*` |
| Product information-schema views | `WB_*` | `MYDB_*` |
| Product status variables | `Wb_*` | `Mydb_*` |
| Native administration keyword | `WB` | `MYDB` |
| Server option group | `[wodenbase]` | `[mydb]` |
| Client option group | `[wodenbase-cli]` | `[mydb-cli]` |
| Service and OS account | `wodenbase` | `mydb` |

Ordinary MySQL names and options such as `--host`, `--port`, `[mysqld]`,
`mysql`, `information_schema`, and standard replication SQL retain their names.
`SHOW ENGINE WB STATUS` names the native monitor; `ENGINE=wodenbase` remains
the native storage-engine name in table definitions.
CLI overrides environment settings, which override `[wodenbase]`, which overrides
`[mysqld]`; defaults apply last. See [configuration](configuration.md).

Old names are not aliases. Remove old `MYDB_*` environment settings and replace
the `[mydb]` option group before starting the server. Help, version and offline
backup commands retain their independent configuration-loading behavior.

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
