# Docker Deployment

[GitHub repository](https://github.com/yzsind/wodenbase) ·
[Docker Hub](https://hub.docker.com/r/ninedata/mydb) ·
[Releases](https://github.com/yzsind/wodenbase/releases)

Build this checkout locally and tag the result `wodenbase:local` as shown below.
Historical images at `ninedata/mydb` use the pre-rename configuration and formats;
see the [namespace and storage boundary](wodenbase-renaming.md).
The image enables TLS, `fast-alloc`, and `zstd-compression` by default, and the
database process runs as the non-root user with UID/GID `10001:10001`. It contains
the server, `wodenbase-backup`, the native Rust `wodenbase-cli`, a MySQL-compatible SQL
client, timezone data, and third-party license/source notices.

See the [product introduction](../README.md) for current capabilities and
published performance results. The `latest` image tag
can change; record `SELECT VERSION()` and pin an image digest for repeatable
deployments. Check [physical-format compatibility](changing-versions.md) before
reusing an existing volume with another image version.

## Quick start

Run the following commands from the repository root. They build and use the
local image; they do not download or publish a replacement Docker Hub image.

```bash
docker build -t wodenbase:local .

docker volume create wodenbase-data
docker run -d --name wodenbase \
  -p 127.0.0.1:8738:8738 \
  -v wodenbase-data:/var/lib/wodenbase \
  -e WB_ROOT_PASSWORD='change-me' \
  wodenbase:local

docker exec -it wodenbase mysql -h127.0.0.1 -P8738 -uroot -p --ssl
```

Enter the configured initial password at the prompt. The initial administrator
is `root@localhost`; Docker bridge/NAT clients are not loopback clients, so a
published port does not authorize an external root login. From the container's
loopback connection, create a dedicated account for the published endpoint:

```sql
CREATE USER 'app'@'%' IDENTIFIED BY 'choose-a-separate-password';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, DROP ON test.* TO 'app'@'%';
```

```bash
mysql -h127.0.0.1 -P8738 -uapp -p test -e 'SELECT 1'
docker exec wodenbase wodenbase-backup --help
```

On a fresh volume, wodenbase creates the `test` database. `WB_ROOT_PASSWORD` sets
the initial administrator password only; it does not change accounts in an
existing volume. If omitted on first start, the initial password is `root`.
For [offline password recovery](password-recovery.md), stop the database container
and run the recovery command in a separate container with the same data volume
and OS UID; do not run it alongside the database process.

The SQL client bundled by Debian also supports `--ssl`; an external MySQL 8.0
client negotiates TLS by default when the server offers it. These first-start
examples use the ephemeral local certificate. Remote deployments should install
a trusted certificate and use identity verification as described in
[configuration](configuration.md).

## Configuration and storage

The image automatically reads `/etc/wodenbase/wodenbase.cnf`. A complete config file can
be read-only mounted at that path to replace the image's default configuration:

```bash
cat > ./wodenbase.cnf <<'EOF'
[wodenbase]
host = 0.0.0.0
port = 8738
data_dir = /var/lib/wodenbase
durability = strict
EOF
chmod 0644 ./wodenbase.cnf
docker run -d --name wodenbase-custom \
  -p 127.0.0.1:8739:8738 \
  -v wodenbase-custom-data:/var/lib/wodenbase \
  -v "$(pwd)/wodenbase.cnf:/etc/wodenbase/wodenbase.cnf:ro" \
  -e WB_ROOT_PASSWORD='change-me' \
  wodenbase:local
```

A custom configuration in a container must listen on `0.0.0.0` and should set
`data_dir` to `/var/lib/wodenbase`; otherwise the port may be unreachable from
outside the container or the data may not be written to the declared volume.
The config file must be a plain UTF-8 file and must not allow group/other
writes; `0644` is the recommended permission. To use another path inside the
container, pass `--config` explicitly; that argument disables the automatic
loading of the fixed path:

```bash
docker run --rm \
  -v "$(pwd)/custom.cnf:/run/wodenbase/custom.cnf:ro" \
  wodenbase:local --config /run/wodenbase/custom.cnf
```

All existing `WB_*` environment variables can be passed directly via `-e` or
`--env-file`. For example:

```bash
docker run -d --name wodenbase \
  -p 127.0.0.1:8738:8738 \
  -v wodenbase-data:/var/lib/wodenbase \
  --env-file ./wodenbase.env \
  -e WB_MEMORY_TARGET=1G \
  wodenbase:local --slow-sql-ms 250
```

Configuration precedence inside the container is: image default or mounted
config < `WB_*` environment variables < CLI arguments in the container
command. For supported persisted global variables, values saved by `SET PERSIST`
are loaded after these startup inputs and can override them on an existing
volume. Inspect `performance_schema.persisted_variables` and
`SHOW GLOBAL VARIABLES`; use `RESET PERSIST variable_name` to remove a saved
override for the next restart. See
[configuration precedence](configuration.md#precedence-and-when-settings-take-effect).

`WB_MEMORY_TARGET` is an advisory working-set target for caches and spill
watermarks, not a hard process memory limit.

A named volume is the recommended default; if you bind mount a host
data directory, that directory must be writable by UID/GID `10001:10001`.
On macOS Docker Desktop, keep database and backup repositories on Linux named
volumes. Transient hard-link lookup failures were observed on shared host
folders during release testing; those folders are outside the accepted storage path.
The database retains its generation/EOF checks and fails an affected backup
instead of publishing it.
`docker stop` sends `SIGTERM`, and wodenbase runs its existing connection drain,
checkpoint, and graceful shutdown procedures.

```bash
docker stop wodenbase
docker start wodenbase
docker logs --tail 100 wodenbase
```

## Cross-platform source build

The repository root provides the Dockerfile used above.
To build a local Linux AMD64 image on an Apple Silicon Mac:

```bash
git clone https://github.com/yzsind/wodenbase.git wodenbase
cd wodenbase

docker buildx build \
  --platform linux/amd64 \
  --progress=plain \
  -t wodenbase:local \
  --load \
  .
```

Docker builds support `linux/amd64` and `linux/arm64` and require BuildKit
(enabled by default in current Docker Desktop). The compile stage uses the Rust
slim image for the host architecture and a C cross toolchain for the target
architecture, avoiding emulating another CPU to run the Rust compiler; the
release configuration and features stay unchanged. Cargo downloads and `target`
build artifacts are reused through BuildKit cache mounts, so dependency
compilation results can be reused after source changes; after clearing the
builder cache they must be downloaded and compiled again.

Build concurrency defaults to one Cargo job to limit peak compiler memory on
Docker Desktop. With more memory available, use
`--build-arg CARGO_BUILD_JOBS=4` to increase parallelism. This does not change
the release optimization settings or enabled features. A single rustc process
can still exceed the Docker VM's available memory even with one Cargo job.
If the build reports `cannot allocate memory` or rustc is killed with `SIGKILL`,
check `docker info` for the VM's total memory and review other running workloads.
On Docker Desktop, increase **Settings > Resources > Advanced > Memory limit**
(and swap if needed), apply the change, and rerun the build. The VM's memory
allocation is separate from the host's physical RAM. On a host with 32 GiB of
RAM, start with a 16 GiB VM allocation for release source builds; the required
headroom varies with the source revision, target architecture, and other
workloads. This is a build resource setting, not a database runtime memory
requirement. See the [Docker Desktop resource settings](https://docs.docker.com/desktop/settings-and-maintenance/settings/#advanced).

`--progress=plain` distinguishes image download, system dependency installation,
and Cargo download/compile durations. The first build still downloads the Rust
toolchain image and the target standard library; if it stays on the
`sha256:... MB / ... MB` line of `FROM` for a long time, the bottleneck is image
pulling — check the Docker Desktop proxy or configure a trusted image mirror
service. The `HTTPS_PROXY` argument of the build command affects only build
steps and cannot replace the Docker Desktop image pull proxy. With an internal
copy of the images, the image sources can be replaced via
`--build-arg RUST_IMAGE=<internal image address>` and
`--build-arg RUNTIME_IMAGE=<internal image address>`; they respectively keep the
contents of Rust `1.95.0-slim-bookworm` (including the build machine
architecture) and Debian `bookworm-slim` (including the target architecture).
`--load` loads the result into the local daemon; use `--push` instead when
pushing directly to a registry.

[Back to product introduction](../README.md) · [Full configuration reference](configuration.md)
