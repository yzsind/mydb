# Linux systemd Installation

Use `install-systemd.sh` to install an extracted Linux release without a Rust
toolchain. The host must run systemd as its system manager and provide Bash,
`useradd`, `getent`, `runuser`, and standard Linux core utilities. Run it with
`sudo` or as root.

Use binaries built or packaged from this checkout for the wodenbase service
names below. Historical MyDB release archives use different executable names
and physical formats; see the [namespace boundary](wodenbase-renaming.md).

## Install

Verify the downloaded archive against the release's `SHA256SUMS`, extract it,
and enter the extracted directory. New Linux packages include the installer:

```bash
sudo bash ./install-systemd.sh
```

The installer does not start the service or enable startup at boot. After
reviewing the configuration, start the service manually; enabling startup at
boot is also an explicit administrator action:

```bash
sudo systemctl start wodenbase.service
sudo systemctl enable wodenbase.service
```

For a source-built executable without the installer, copy
[`scripts/install-systemd.sh`](../scripts/install-systemd.sh) next to the extracted
`wodenbase` executable, then run the same command. Alternatively, provide the binary
path explicitly:

```bash
sudo bash /path/to/install-systemd.sh --binary /path/to/extracted/wodenbase
```

The binary must be executable and runnable on the host. Installation does not
download software or build from source.

| Item | Installed value |
| --- | --- |
| Service account and group | `wodenbase` |
| Server executable | `/usr/local/bin/wodenbase` |
| Configuration | `/etc/wodenbase/wodenbase.cnf` |
| Default data directory | `/var/lib/wodenbase` |
| Service unit | `/etc/systemd/system/wodenbase.service` |
| New-instance listener | `0.0.0.0:8738` (all IPv4 interfaces) |
| New-instance durability | `strict` |

The generated configuration omits `host`, using the server's default listener.
Existing configurations are preserved. To change an earlier installation that
specifies `host = 127.0.0.1`, remove that setting from `/etc/wodenbase/wodenbase.cnf` and
restart the service.

For a new configuration, the installer generates a random initial root password
and saves it in `wodenbase.cnf` with mode `0640`, owned by `root:wodenbase`. Read it locally:

```bash
sudo cat /etc/wodenbase/wodenbase.cnf
```

The password is not printed by the installer. It only initializes new accounts;
it does not reset an existing database password. The initial `root@localhost`
account only permits loopback connections. For forgotten credentials, stop the
service and run the [offline recovery command](password-recovery.md) as the
`wodenbase` OS user, using the configured data directory.

Existing configuration and data files are preserved; ownership is not changed
recursively. Repeating installation with the same binary and generated unit is
supported. A different installed binary or unit is rejected for manual review;
the script is not an upgrade tool. Other packaged executables such as `wodenbase-cli`
and `wodenbase-backup` remain in the extracted directory.

The installer does not migrate an existing `./data` directory. Review the
configuration or select another data directory before manually starting:

```bash
sudo bash ./install-systemd.sh
sudoedit /etc/wodenbase/wodenbase.cnf
# Check that the wodenbase account can access the selected data directory.
sudo systemctl start wodenbase.service
```

Stop any manually launched instance before adopting its data directory. Use an
absolute `data_dir`; relative paths resolve against the service's working
directory, `/var/lib/wodenbase`. Repeating installation preserves an existing
service's enabled and running state. See [startup configuration](configuration.md) for
permissions, TLS, and setting precedence.

## Verify and manage

```bash
sudo systemctl status wodenbase
sudo journalctl -u wodenbase -n 100 --no-pager
mysql -h127.0.0.1 -P8738 -uroot -p -e 'SELECT 1;'

sudo systemctl stop wodenbase
sudo systemctl start wodenbase
sudo systemctl restart wodenbase
sudo journalctl -u wodenbase -f
```

The service uses `Type=simple`; successful activation means that the service
process was launched, not that WAL recovery or SQL initialization has finished. Confirm
readiness with a SQL connection. If installation or activation fails, inspect
the reported error and journal; files already installed are retained.

`Restart=on-failure` restarts abnormal exits. A successful SQL `SHUTDOWN` leaves
the service stopped; use `systemctl start` to bring it back. `systemctl stop`
sends `SIGTERM`, allowing wodenbase to drain connections and complete its controlled
shutdown. `TimeoutStopSec=infinity` avoids a systemd timeout killing an in-progress
checkpoint, but a stuck shutdown requires administrator intervention.

Change startup settings with `sudoedit /etc/wodenbase/wodenbase.cnf`, then restart the
service. wodenbase does not reload startup configuration on `SIGHUP`. After changing
the unit itself, run `sudo systemctl daemon-reload` before restarting.

## Uninstall

Use the current installer script to stop the service, disable startup at boot,
and remove the generated unit and installed server executable:

```bash
sudo bash ./install-systemd.sh --uninstall
```

Uninstall preserves `/etc/wodenbase/wodenbase.cnf`, all database files (including a custom
`data_dir`), and the `wodenbase` account/group. Keeping the account preserves file
ownership for a later reinstall. The extracted release package and journal logs
are also retained. No downloaded server executable is required to uninstall,
and repeating the uninstall is supported. Do not combine `--uninstall` with
`--binary`.

If stopping the service fails, installed files are retained. A modified unit or
a unit managed from another directory is rejected for manual handling. After
uninstall, run the normal installation command to restore the service using the
preserved configuration and data.

If the script used for installation predates `--uninstall`, obtain the current
script, or perform the equivalent steps for the default installation paths:

```bash
sudo systemctl disable --now wodenbase.service && \
sudo rm -f /etc/systemd/system/wodenbase.service /usr/local/bin/wodenbase && \
sudo systemctl daemon-reload
```

Removing configuration or databases is a separate, permanent deletion. Inspect
`/etc/wodenbase/wodenbase.cnf` for the actual `data_dir` and any other external
storage locations before deciding what to remove. Uninstall never deletes those
paths or recursively changes their ownership.
