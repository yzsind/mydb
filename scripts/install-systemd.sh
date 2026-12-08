#!/usr/bin/env bash
# Install an extracted Linux release as a systemd service without a Rust toolchain.
set -Eeuo pipefail
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
BINARY="$SCRIPT_DIR/wodenbase"
BIN_DIR=/usr/local/bin
CONFIG_DIR=/etc/wodenbase
DATA_DIR=/var/lib/wodenbase
UNIT_DIR=/etc/systemd/system
UNINSTALL=0
BINARY_SPECIFIED=0
TEMP_FILES=()

die() { printf 'wodenbase installer: %s\n' "$*" >&2; exit 1; }
cleanup() {
  if ((${#TEMP_FILES[@]})); then
    rm -f -- "${TEMP_FILES[@]}"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: sudo bash install-systemd.sh [options]

  --binary PATH  Server binary (default: wodenbase next to this script).
  --uninstall    Stop and remove the service and installed executable.
                 Preserve configuration, all data, and the wodenbase account/group.
  -h, --help     Show this help.

Installs /usr/local/bin/wodenbase, /etc/wodenbase/wodenbase.cnf and wodenbase.service.
Does not start the service or enable startup at boot; manage these manually.
New instances use /var/lib/wodenbase and listen on all IPv4 addresses (0.0.0.0:8738).
A random initial root password is stored in the private config file.
Existing config and data are preserved. Different installed binaries or unit
files are rejected; this script is not an upgrade or data-migration tool.
EOF
}

while (($#)); do
  case "$1" in
    --binary)
      (($# >= 2)) && [[ -n "$2" && "$2" != --* ]] || die '--binary requires a path'
      BINARY="$2"
      BINARY_SPECIFIED=1
      shift 2
      ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1 (use --help)" ;;
  esac
done
(( ! UNINSTALL || ! BINARY_SPECIFIED )) || die '--uninstall cannot be combined with --binary'

[[ "$(uname -s)" == Linux ]] || die 'Linux with systemd is required'
[[ "$(id -u)" == 0 ]] || die 'run this script with sudo or as root'
for command in systemctl cmp rm; do
  command -v "$command" >/dev/null || die "required command not found: $command"
done
systemctl show --property=Version >/dev/null || die 'systemd is not running as the system manager'

DEST_BINARY="$BIN_DIR/wodenbase"
CONFIG="$CONFIG_DIR/wodenbase.cnf"
UNIT="$UNIT_DIR/wodenbase.service"
UNIT_CONTENT="[Unit]
Description=wodenbase Database Server
After=network.target

[Service]
Type=simple
User=wodenbase
Group=wodenbase
WorkingDirectory=$DATA_DIR
ExecStart=$DEST_BINARY --config $CONFIG
Restart=on-failure
RestartSec=5s
KillSignal=SIGTERM
TimeoutStopSec=infinity
LimitNOFILE=65535
UMask=0077
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target"

if ((UNINSTALL)); then
  for path in "$UNIT" "$DEST_BINARY"; do
    [[ ! -L "$path" ]] || die "refusing symbolic link: $path"
    [[ ! -e "$path" || -f "$path" ]] || die "not a regular file: $path"
  done
  if [[ -e "$UNIT" ]]; then
    cmp -s -- "$UNIT" <(printf '%s\n' "$UNIT_CONTENT") || die "existing unit differs: $UNIT; uninstall it manually"
  fi
  fragment="$(systemctl show wodenbase.service --property=FragmentPath)"
  [[ "$fragment" == FragmentPath= || "$fragment" == "FragmentPath=$UNIT" ]] || die 'wodenbase.service is managed from another unit directory; uninstall it manually'
  load_state="$(systemctl show wodenbase.service --property=LoadState)"
  if [[ "$load_state" != LoadState=not-found ]]; then
    systemctl disable --now wodenbase.service || die 'could not stop and disable wodenbase.service; no installed files removed'
    [[ "$(systemctl show wodenbase.service --property=MainPID)" == MainPID=0 ]] || die 'wodenbase.service still has a main process; no installed files removed'
  fi
  rm -f -- "$UNIT" "$DEST_BINARY"
  systemctl daemon-reload
  printf 'Uninstalled wodenbase.service and %s.\n' "$DEST_BINARY"
  printf 'Preserved %s, all database files (including custom data_dir), and the wodenbase account/group.\n' "$CONFIG"
  exit 0
fi

for command in install getent useradd runuser mktemp ln od tr; do
  command -v "$command" >/dev/null || die "required command not found: $command"
done
[[ -f "$BINARY" && -x "$BINARY" ]] || die "not an executable file: $BINARY"
BINARY="$(cd -- "$(dirname -- "$BINARY")" && pwd)/$(basename -- "$BINARY")"
"$BINARY" --version || die 'binary cannot run on this host'

# Refuse conflicting installations before changing any files or accounts.
for path in "$DEST_BINARY" "$CONFIG" "$UNIT" "$CONFIG_DIR" "$DATA_DIR"; do
  [[ ! -L "$path" ]] || die "refusing symbolic link: $path"
done
for path in "$BIN_DIR" "$CONFIG_DIR" "$DATA_DIR" "$UNIT_DIR"; do
  [[ ! -e "$path" || -d "$path" ]] || die "not a directory: $path"
done
if [[ -e "$DEST_BINARY" ]]; then
  [[ -f "$DEST_BINARY" ]] && cmp -s -- "$BINARY" "$DEST_BINARY" || die "existing binary differs: $DEST_BINARY; upgrade manually"
fi
if [[ -e "$CONFIG" ]]; then
  [[ -f "$CONFIG" ]] || die "not a regular config file: $CONFIG"
fi
if [[ -e "$UNIT" ]]; then
  [[ -f "$UNIT" ]] && cmp -s -- "$UNIT" <(printf '%s\n' "$UNIT_CONTENT") || die "existing unit differs: $UNIT; manage it manually"
else
  load_state="$(systemctl show wodenbase.service --property=LoadState)"
  [[ "$load_state" == LoadState=not-found ]] || die 'wodenbase.service already exists in another systemd unit directory'
fi

if ! getent passwd wodenbase >/dev/null; then
  if getent group wodenbase >/dev/null; then
    useradd --system --gid wodenbase --home-dir "$DATA_DIR" --shell /usr/sbin/nologin wodenbase
  else
    useradd --system --user-group --home-dir "$DATA_DIR" --shell /usr/sbin/nologin wodenbase
  fi
fi
[[ "$(id -u wodenbase)" != 0 ]] || die 'the wodenbase service account must not be root'
getent group wodenbase >/dev/null || die 'the existing wodenbase account requires a wodenbase group'

[[ -d "$BIN_DIR" ]] || install -d -m 0755 "$BIN_DIR"
[[ -d "$UNIT_DIR" ]] || install -d -m 0755 "$UNIT_DIR"
[[ -d "$CONFIG_DIR" ]] || install -d -o root -g wodenbase -m 0750 "$CONFIG_DIR"
# Do not recursively change ownership of existing databases.
if [[ ! -e "$DATA_DIR" ]]; then
  install -d -o wodenbase -g wodenbase -m 0700 "$DATA_DIR"
fi
runuser -u wodenbase -g wodenbase -- test -w "$DATA_DIR" || die "wodenbase cannot write $DATA_DIR; check ownership manually"

# Publish with hard links so a concurrent or repeated install cannot overwrite files.
if [[ ! -e "$DEST_BINARY" ]]; then
  temporary="$(mktemp "$BIN_DIR/.wodenbase-install.XXXXXX")"
  TEMP_FILES+=("$temporary")
  install -o root -g root -m 0755 "$BINARY" "$temporary"
  ln -- "$temporary" "$DEST_BINARY"
fi
if [[ ! -e "$CONFIG" ]]; then
  temporary="$(mktemp "$CONFIG_DIR/.wodenbase-install.XXXXXX")"
  TEMP_FILES+=("$temporary")
  password="$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')"
  [[ ${#password} == 48 ]] || die 'could not generate an initial password'
  cat >"$temporary" <<EOF
[wodenbase]
port = 8738
data_dir = $DATA_DIR
durability = strict
root_password = "$password"
EOF
  unset password
  chown root:wodenbase "$temporary"
  chmod 0640 "$temporary"
  ln -- "$temporary" "$CONFIG"
  printf 'Created %s; read root_password there with sudo. It only applies to new accounts.\n' "$CONFIG"
else
  printf 'Preserving existing configuration: %s\n' "$CONFIG"
fi
runuser -u wodenbase -g wodenbase -- test -r "$CONFIG" || die "wodenbase cannot read $CONFIG; check permissions manually"
if [[ ! -e "$UNIT" ]]; then
  temporary="$(mktemp "$UNIT_DIR/.wodenbase-install.XXXXXX")"
  TEMP_FILES+=("$temporary")
  printf '%s\n' "$UNIT_CONTENT" >"$temporary"
  chmod 0644 "$temporary"
  ln -- "$temporary" "$UNIT"
fi

systemctl daemon-reload
printf 'Installed wodenbase.service. Review %s, then start it manually:\n  sudo systemctl start wodenbase.service\n' "$CONFIG"
printf 'To enable startup at boot: sudo systemctl enable wodenbase.service\n'
