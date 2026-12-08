# Running wodenbase on WSL

Use the Linux package matching your WSL distribution's CPU architecture, or
build from source inside WSL. The Windows executable uses the native Windows
filesystem path instead; see [Hardware and OS Requirements](hardware-and-os-requirements.md).

## Recommended data location

Keep the data directory in the distribution's Linux filesystem. The executable
can remain on a Windows drive:

```bash
install -d -m 700 "$HOME/wodenbase-data"
/mnt/c/d/wodenbase/wodenbase --data-dir "$HOME/wodenbase-data" --host 127.0.0.1 --port 8738
```

Use the same Linux account for each start. The default `--data-dir ./data` is
relative to the working directory: starting from `/mnt/c/d/wodenbase` therefore
places the database on the Windows drive. An explicit absolute data path avoids
this ambiguity. Stop wodenbase before moving existing data; do not copy a running
database directory. See [Backup and Recovery](backup-and-recovery.md).

Microsoft also recommends the WSL filesystem for Linux workloads to avoid
cross-filesystem overhead: [Working across file systems](https://learn.microsoft.com/en-us/windows/wsl/filesystems).

## Directory security and startup failures

Writable startup checks replication metadata directories before database
recovery, including for standalone instances, which persist their native
replication role. On Unix:

- The data root and `system` must belong to the server account. Startup and
  metadata writers remove group/other write bits from these directories,
  preserving their other permission bits.
- `system/replication` and its credential `channels` directory must be private;
  writers set these to `0700`.
- Permission changes are checked again on the opened directory. A successful
  `chmod` return alone is insufficient. Read-only channel loading and validation
  reject unsafe permissions without changing them.
- Channel files remain private, server-owned regular files (`0600` for new
  files). Symlink children below the configured data root, hard-linked
  credentials, and wrong ownership are rejected. An explicitly configured
  data-root alias is allowed.

Ownership and mode validation errors identify the rejected directory. Inspect
the mount and ownership:

```bash
findmnt -T ./data -o TARGET,FSTYPE,OPTIONS
id
stat -c '%a %u:%g %n' ./data ./data/system ./data/system/replication
```

A missing replication directory after a rejected startup is expected. Correct
ownership as an administrator when appropriate; wodenbase never automatically takes
ownership of another account's directory. Do not use `chmod -R 777` or bypass
role loading: persisted replica roles affect recovery and write protection.

## Using a Windows-mounted drive

DrvFS mounts such as `/mnt/c` do not enable Linux permission metadata by
default. Permissions can appear as `0777`, and `chmod` may fail or leave them
unchanged. wodenbase rejects such directories when it cannot enforce the required
permissions. See Microsoft's [WSL file permissions](https://learn.microsoft.com/en-us/windows/wsl/file-permissions).

If a Windows drive is required, merge `metadata` into the existing
`[automount]` options in `/etc/wsl.conf`, preserving other required settings:

```ini
[automount]
options = "metadata"
```

Stop wodenbase and other work in that distribution, then terminate that distribution
from PowerShell (replace `Ubuntu` with its name from `wsl --list --verbose`):

```powershell
wsl --terminate Ubuntu
```

Reopen WSL, verify the effective mount options and directory ownership, and
restart wodenbase using the intended Linux account. Existing credential files that
are public still require explicit permission repair. Linux metadata does not
replace Windows ACLs: restrict Windows access to the database and its backups
to trusted accounts as well. If permission changes still do not persist, use
the distribution's Linux filesystem. Enabling metadata alone does not certify
all filesystem operations or crash durability on a particular WSL setup.

See Microsoft's [WSL configuration reference](https://learn.microsoft.com/en-us/windows/wsl/wsl-config#automount-settings)
for mount options and when changes take effect.
