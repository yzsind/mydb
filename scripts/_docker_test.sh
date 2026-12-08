#!/usr/bin/env bash
# Shared ownership and readiness checks for disposable local Docker instances.

wb_container_init() {
  WB_CONTAINER_OWNER="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
  CONTAINER="${2:-${1}-${WB_CONTAINER_OWNER}}"
  WB_CONTAINER_ID=""
}

wb_container_run() {
  WB_CONTAINER_ID="$(docker run --name "$CONTAINER" \
    --label "org.wodenbase.test.owner=$WB_CONTAINER_OWNER" "$@")"
  [[ -n "$WB_CONTAINER_ID" ]] || { echo "docker run returned no container ID" >&2; return 1; }
}

wb_container_cleanup() {
  if [[ -n "${WB_CONTAINER_ID:-}" ]]; then
    local owner
    owner="$(docker inspect --format '{{ index .Config.Labels "org.wodenbase.test.owner" }}' \
      "$WB_CONTAINER_ID" 2>/dev/null)" || return 0
    if [[ "$owner" == "$WB_CONTAINER_OWNER" ]]; then
      docker rm -fv "$WB_CONTAINER_ID" >/dev/null 2>&1 || true
    fi
  fi
}

wb_container_wait() {
  local attempts="${1:-90}" port="${2:-3306}"
  for (( attempt=0; attempt<attempts; attempt++ )); do
    # The image bootstraps a temporary socket-only server before its final
    # instance. TCP readiness must not accept that temporary instance.
    if docker exec "$CONTAINER" mysql --protocol=TCP --host=127.0.0.1 --port="$port" -uroot -p"$MYSQL_ROOT_PASSWORD" \
      --batch --skip-column-names -e 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "MySQL did not become ready in $attempts attempts: $CONTAINER" >&2
  return 1
}

wb_test_data_init() {
  WB_TEST_OWNS_DATA=0
  if [[ -z "${WB_DATA_DIR:-}" ]]; then
    WB_DATA_DIR="$(mktemp -d /tmp/mydb/replication-data.XXXXXX)"
    WB_TEST_OWNS_DATA=1
  else
    WB_DATA_DIR="$(python3 - "$WB_DATA_DIR" <<'PY'
from pathlib import Path
import sys
path = Path(sys.argv[1]).resolve()
if not path.is_relative_to(Path('/tmp/mydb').resolve()) or path == Path('/tmp/mydb').resolve():
    sys.exit('WB_DATA_DIR must be a dedicated empty directory below /tmp/mydb')
if path.exists() and any(path.iterdir()):
    sys.exit('WB_DATA_DIR must be empty')
path.mkdir(parents=True, exist_ok=True)
print(path)
PY
)" || return 1
  fi
}

wb_test_data_cleanup() {
  if [[ "${WB_TEST_OWNS_DATA:-0}" == 1 ]]; then
    rm -rf -- "$WB_DATA_DIR"
  fi
}

wb_assert_ports_free() {
  python3 - "$@" <<'PY'
import contextlib, socket, sys
ports = [int(value) for value in sys.argv[1:]]
if len(ports) != len(set(ports)):
    sys.exit('test ports must be distinct')
with contextlib.ExitStack() as stack:
    for port in ports:
        listener = stack.enter_context(socket.socket())
        listener.bind(('127.0.0.1', port))
PY
}

wb_wait_native() {
  local port="$1" pid="$2"
  for (( attempt=0; attempt<120; attempt++ )); do
    kill -0 "$pid" 2>/dev/null || { echo "wodenbase exited during startup" >&2; return 1; }
    if MYSQL_PWD="${WB_ROOT_PASSWORD:-root}" mysql --protocol=TCP -h127.0.0.1 \
      -P"$port" -uroot -e 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep .5
  done
  echo "wodenbase did not become ready on port $port" >&2
  return 1
}

wb_stop_native() {
  local pid="$1"
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for (( attempt=0; attempt<60; attempt++ )); do
      kill -0 "$pid" 2>/dev/null || break
      sleep .5
    done
    kill -KILL "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

# Keep the native source loopback-only while making it reachable by the replica.
wb_source_network() {
  local mode="${WB_DOCKER_NETWORK:-auto}"
  if [[ "$mode" == auto ]]; then
    if [[ "$(uname -s)" == Linux ]]; then mode=host; else mode=publish; fi
  fi
  case "$mode" in
    host)
      MYSQL_CONTAINER_PORT="$MYSQL_PORT"
      MYSQL_CONTAINER_BIND=127.0.0.1
      MYSQL_NETWORK=(--network host)
      WB_HOST_FROM_DOCKER="${WB_HOST_FROM_DOCKER:-127.0.0.1}"
      ;;
    publish)
      MYSQL_CONTAINER_PORT=3306
      MYSQL_CONTAINER_BIND=0.0.0.0
      MYSQL_NETWORK=(-p "127.0.0.1:${MYSQL_PORT}:3306")
      WB_HOST_FROM_DOCKER="${WB_HOST_FROM_DOCKER:-host.docker.internal}"
      if [[ "$(uname -s)" == Linux ]]; then
        MYSQL_NETWORK+=(--add-host=host.docker.internal:host-gateway)
      fi
      ;;
    *) echo "WB_DOCKER_NETWORK must be auto, host or publish" >&2; return 2;;
  esac
}
