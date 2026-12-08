# Linux systemd Installation

Use `install-systemd.sh` to install an extracted Linux release without a Rust
toolchain. The host must run systemd as its system manager and provide Bash,
`useradd`, `getent`, `runuser`, and standard Linux core utilities. Run it with
`sudo` or as root.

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
sudo systemctl start mydb.service
sudo systemctl enable mydb.service
```

For an earlier package without the installer, copy
[`scripts/install-systemd.sh`](../scripts/install-systemd.sh) next to the extracted
`mydb` executable, then run the same command. Alternatively, provide the binary
path explicitly:

```bash
sudo bash /path/to/install-systemd.sh --binary /path/to/extracted/mydb
```

The binary must be executable and runnable on the host. Installation does not
download software or build from source.

| Item | Installed value |
| --- | --- |
| Service account and group | `mydb` |
| Server executable | `/usr/local/bin/mydb` |
| Configuration | `/etc/mydb/mydb.cnf` |
| Default data directory | `/var/lib/mydb` |
| Service unit | `/etc/systemd/system/mydb.service` |
| New-instance listener | `0.0.0.0:8738` (all IPv4 interfaces) |
| New-instance durability | `strict` |

The generated configuration omits `host`, using the server's default listener.
Existing configurations are preserved. To change an earlier installation that
specifies `host = 127.0.0.1`, remove that setting from `/etc/mydb/mydb.cnf` and
restart the service.

For a new configuration, the installer generates a random initial root password
and saves it in `mydb.cnf` with mode `0640`, owned by `root:mydb`. Read it locally:

```bash
sudo cat /etc/mydb/mydb.cnf
```

The password is not printed by the installer. It only initializes new accounts;
it does not reset an existing database password. The initial `root@localhost`
account only permits loopback connections.

Existing configuration and data files are preserved; ownership is not changed
recursively. Repeating installation with the same binary and generated unit is
supported. A different installed binary or unit is rejected for manual review;
the script is not an upgrade tool. Other packaged executables such as `mydb-cli`
and `mydb-backup` remain in the extracted directory.

The installer does not migrate an existing `./data` directory. Review the
configuration or select another data directory before manually starting:

```bash
sudo bash ./install-systemd.sh
sudoedit /etc/mydb/mydb.cnf
# Check that the mydb account can access the selected data directory.
sudo systemctl start mydb.service
```

Stop any manually launched instance before adopting its data directory. Use an
absolute `data_dir`; relative paths resolve against the service's working
directory, `/var/lib/mydb`. Repeating installation preserves an existing
service's enabled and running state. See [startup configuration](configuration.md) for
permissions, TLS, and setting precedence.

## Verify and manage

```bash
sudo systemctl status mydb
sudo journalctl -u mydb -n 100 --no-pager
mysql -h127.0.0.1 -P8738 -uroot -p -e 'SELECT 1;'

sudo systemctl stop mydb
sudo systemctl start mydb
sudo systemctl restart mydb
sudo journalctl -u mydb -f
```

The service uses `Type=simple`; successful activation means that the service
process was launched, not that WAL recovery or SQL initialization has finished. Confirm
readiness with a SQL connection. If installation or activation fails, inspect
the reported error and journal; files already installed are retained.

`Restart=on-failure` restarts abnormal exits. A successful SQL `SHUTDOWN` leaves
the service stopped; use `systemctl start` to bring it back. `systemctl stop`
sends `SIGTERM`, allowing MyDB to drain connections and complete its controlled
shutdown. `TimeoutStopSec=infinity` avoids a systemd timeout killing an in-progress
checkpoint, but a stuck shutdown requires administrator intervention.

Change startup settings with `sudoedit /etc/mydb/mydb.cnf`, then restart the
service. MyDB does not reload startup configuration on `SIGHUP`. After changing
the unit itself, run `sudo systemctl daemon-reload` before restarting.

## Uninstall

Use the current installer script to stop the service, disable startup at boot,
and remove the generated unit and installed server executable:

```bash
sudo bash ./install-systemd.sh --uninstall
```

Uninstall preserves `/etc/mydb/mydb.cnf`, all database files (including a custom
`data_dir`), and the `mydb` account/group. Keeping the account preserves file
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
sudo systemctl disable --now mydb.service && \
sudo rm -f /etc/systemd/system/mydb.service /usr/local/bin/mydb && \
sudo systemctl daemon-reload
```

Removing configuration or databases is a separate, permanent deletion. Inspect
`/etc/mydb/mydb.cnf` for the actual `data_dir` and any other external
storage locations before deciding what to remove. Uninstall never deletes those
paths or recursively changes their ownership.
