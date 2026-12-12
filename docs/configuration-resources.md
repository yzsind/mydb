# Resource Configuration

These settings describe the current source checkout. See [startup configuration](configuration.md)
for option syntax, precedence and persistence, and the [option registry](configuration-registry.md)
for accepted startup names and validators.

## WAL write buffer

Since WAL v32, segment headers include an explicit checkpoint replacement horizon.
Startup validates the replacement checkpoint before ignoring superseded files;
old and new segment generations may safely coexist after interrupted cleanup.
Rotation stages successors as `.log.pending` files. A durability barrier syncs
the preceding prefix before publishing official segment names and syncing the
WAL directory; startup discards unpublished successors.

Recovery validates complete standard-page checksums before trusting page LSNs,
coalesces consecutive updates to one page, and syncs recovered files and their
directory ancestry before a checkpoint can reclaim WAL. File lifecycle undo is
recorded as redo-only file compensation. Reduced-redo extent rollback removes
only the losing transaction's rows and truncates a tail only when it contains no
other transaction's surviving rows or later allocations. Heap page v14 marks
reduced-redo bases so strict writers emit an FPI before subsequent row redo,
even when the base page's LSN is newer than the checkpoint. The marker clears
after that image is logged, preserving the ordinary mutation fast path.

Native replication validates overlapping local WAL bytes before replay or ACK.
It appends validated source frames without re-encoding transaction backlinks.
Strict senders read only the durable prefix without draining unrelated pending
writes; batch framing is validated without materializing its row/key payloads.

`wal_write_buffer_bytes` (alias `wb_wal_write_buffer_bytes`) controls the WAL
write-coalescing buffer. The default is 256 KiB (262144 bytes); the allowed range
is 0 through 1 GiB. Zero writes frames directly to the WAL file. This threshold
is separate from WAL segment size and does not cap total WAL-related memory.

Set it at startup using `WB_WAL_WRITE_BUFFER_BYTES=4M`, or in the config file:

```ini
[wodenbase]
wal_write_buffer_bytes = 4M
```

Environment values and config-file values accept binary K/M/G/T suffixes.
Invalid values fail startup. The environment takes precedence over the file.
The live value is also readable and writable through SQL (in bytes):

```sql
SHOW GLOBAL VARIABLES LIKE 'wb_wal_write_buffer_bytes';
SET GLOBAL wb_wal_write_buffer_bytes = 4194304;
```

A runtime change drains pending WAL writes before resizing the buffer and is
subject to memory admission. Larger buffers can coalesce more writes but do not
change commit durability: strict commits still synchronize WAL, while relaxed
commits drain it to the OS page cache. A successful relaxed commit survives a
server process crash (including `SIGKILL`), but is not guaranteed to survive an
OS crash or power loss because it does not require a WAL fsync. Frames at least
as large as the threshold
bypass the buffer. Memory durability mode does not enable WAL persistence.
`SET GLOBAL` changes the running instance; use startup configuration to retain
the choice after restart. The compatibility variable `innodb_log_buffer_size` does
not control this buffer.


## Supported Options

### Lossy heap export

`wb_skip_corrupt_pages` is a session-only, nonpersistent Boolean, default
`OFF`. Changing it requires `SYSTEM_VARIABLES_ADMIN` (or equivalent),
autocommit, no active transaction, and no explicit table locks.

```sql
SET SESSION wb_skip_corrupt_pages = ON;
SELECT * FROM damaged_table;
SHOW WARNINGS;
SET SESSION wb_skip_corrupt_pages = OFF;
```

This is an explicitly lossy export mode for an isolated copy of damaged data.
It streams one physical heap page at a time and omits an entire page when its
checksum or slot/page structure is corrupt. Warnings identify the table,
physical storage ID and page ID; a completion warning reports `skipped_pages`.
Diagnostic retention obeys `max_error_count`. With `LIMIT`, only visited pages
are checked. Results are incomplete and must not be treated as a verified backup.
The mode never repairs or zeroes pages and never changes WAL recovery rules.

The initial supported query is a single physical user table with `*` or column
names (including aliases), plus optional `LIMIT`/`OFFSET`. Partitioned tables
are scanned across their physical heaps. Indexes, Zone Maps, cached query
results and vectorized/parallel query shortcuts are not used. Writes, locking
reads, explicit transactions, filters, expressions, ordering, aggregates,
joins, CTEs, views, temporary/system tables, RLS-enabled tables, temporal reads,
sampling and hints are rejected. While enabled, only these exports, literal or
system-variable SELECTs, `USE`, `SHOW VARIABLES`, `SHOW STATUS`, diagnostics,
and literal assignments to this session variable are accepted.

I/O failures, unsupported storage versions, page identity mismatches, row
decoding errors, undo/LOB corruption and failures while following forwarded
rows remain errors. The mode cannot make an otherwise unrecoverable instance
start; `WB_STARTUP_VALIDATION=off` only disables the optional startup scan,
not recovery, catalog or demand-read checks. If no complete source exists,
records on skipped pages can be permanently lost.

The config file supports the following stable surface:

- All server, TLS, log, and binlog options listed in `wodenbase --help`;
- The persistence, memory, execution, vector, connection, authentication, and
  replication startup options documented on this page and in the
  [configuration template](../wodenbase.cnf.example);
- Registered system variables in `SHOW GLOBAL VARIABLES` that have a GLOBAL value
  and are writable, using their formal names, for example `max_connections`,
  `wb_checkpoint_wal_bytes`, `wb_zone_map_maintenance`.

The CLI currently exposed by `--help` is an intentionally lean startup entry
point:

| Category | CLI |
| --- | --- |
| Config/listening | `--config`, `--host`, `--port`, `--data-dir` |
| Immutable backup queries | `--backup-repository`, `--base`, `--runtime-dir` |
| Connection initialization | `--init-connect` |
| TLS | `--ssl-mode`, `--ssl-cert`, `--ssl-key` |
| Logging | `--slow-sql-ms`, `--general-log`, `--slow-query-log`, `--log-output` |
| binlog source | `--log-bin`, `--server-id`, `--binlog-checksum`, `--sync-binlog` |

The SQL service listens on `0.0.0.0` by default (all IPv4 interfaces). This can
be overridden with `--host`, the `host` option in the config file (alias
`bind_address`), or the environment variable `WB_HOST`; to allow only local
connections, set `--host 127.0.0.1`.

The default administrator for a fresh data directory is `'root'@'localhost'`,
which may only log in through the loopback address; this does not affect remote
connections from other authorized accounts. The default password is `root`; the
initial password can be set with `WB_ROOT_PASSWORD`. This default does not
modify accounts already stored in an existing data directory. Change the default
password before exposing the listener beyond loopback; see
[Security Deployment](security-deployment.md).

The slow query log is enabled by default (`slow_query_log=ON`) and writes to the
`mysql.slow_log` table (`log_output=TABLE`), with a default threshold of 1 second
(`long_query_time=1`). It can be overridden through the config file, the
environment variables `WB_SLOW_QUERY_LOG` / `WB_LOG_OUTPUT` /
`WB_LONG_QUERY_TIME`, or `SET GLOBAL`; `log_output` controls the output
destination of both the general log and the slow log, and the general log remains
disabled by default. When `long_query_time` is not set, the threshold falls back
to `slow_sql_ms` (default 1000 milliseconds).

Finer-grained storage, memory, execution, vector, and replication configuration
uses the option file, `WB_*` environment variables, or writable sysvars. The
MySQL→wodenbase replica receiver is a core capability included in every build. Build
features are not runtime configuration; tool binaries use `--features tools`.

`WB_EVENT_SCHEDULER` sets the startup state to `on` (default), `off`, or
`disabled`. ON/OFF can be toggled dynamically with `SET GLOBAL event_scheduler`;
starting with DISABLED creates no scheduler thread, runtime modification returns
1290, and changing it requires updating the environment variable and restarting.
There is currently no `--event-scheduler` command line option.

`event_workers` / `WB_EVENT_WORKERS` controls the fixed number of event
scheduler workers (1–32); the default is the smaller of the available CPU count
and 4. Pending events enter a bounded queue with twice as many slots as workers;
queue entries are charged to the unified memory budget as `SystemMetadata`; when
the budget or the queue is short, the original due-time is kept and retried
with exponential backoff from 10 ms to 1 s instead of skipping the firing.
Persistent admission pressure is logged at most once every 30 seconds.
When the engine shuts down, in-flight
event SQL is canceled and awaited until its workers finish. Shutdown does not
detach a worker that may still own a transaction or write database files.
Recurring events may overlap when an earlier invocation is still running;
worker and queue limits bound concurrency. Use an application lock when an
event requires serialization.

`plan_cache` / `WB_PLAN_CACHE` controls the execution plan cache, default `ON`.
When set to `OFF`, shared SELECT physical plans, prepared SELECT/DML memos, text
DML plans, and in-statement subquery plans are no longer produced or reused; the
parsed statement cache remains enabled. The parameter is read at process startup,
which suits differential verification or serves as a temporary escape hatch for
plan cache failures; it does not affect SQL semantics.

Parsed-statement and shared SELECT plan caches also have independent byte
admission ceilings: each is sized at 1% of the startup working-set target,
clamped to 1 MiB–4 GiB per cache. Byte pressure evicts cached entries; an entry
larger than its cache ceiling executes normally without being retained. Byte estimates
include AST payloads and compiled-plan structures, so entry-count caps cannot
retain an unbounded number of large SQL statements.
Large text-protocol DML payloads keep their raw AST within the current
admission/execution lifecycle instead of retaining their rows in the parsed
statement cache. Execution can consume those values without another deep copy;
small statements and prepared inputs retain their existing cache routes.

Automatic checkpoints are triggered by `WB_CHECKPOINT_INTERVAL_MS` or
`WB_CHECKPOINT_WAL_BYTES`. Setting the interval to zero disables only the
periodic time trigger; WAL-size and explicit checkpoints remain enabled.
Automatic checkpoints use fuzzy semantics: they persist a fixed-size
explicit `redo_lsn` recovery floor, reclaim only sealed WAL segments, and never
rewrite a very small active segment. `ALTER SYSTEM CHECKPOINT` and a normal
shutdown use a sharp checkpoint, flushing dirty pages in parallel and collapsing
the active WAL crash-atomically once truly quiescent. A physical replica performs
restartpoints whose trim point is always
`min(replica_applied_lsn, wal_durable_lsn)`, and all applied data files are
synced first.

`redo_enabled` / `WB_REDO_ENABLED` / `wb_redo_enabled` defaults to `ON`. It
is a safe reduction switch aimed at bulk imports and offline index builds, not an
absolute zero-WAL mode: `OFF` omits per-row data redo for newly allocated heap
extents but still logs transaction boundaries, undo, file growth intent, and the
redo required for old/reused pages, and syncs data files written directly before
the commit record is published. Use `SET SESSION wb_redo_enabled=OFF` to
control subsequent transactions on the current connection, or
`SET GLOBAL`/`SET PERSIST` to change the default for new connections; it cannot
be switched while a transaction is in progress. MySQL binlog is unaffected. XA
and wodenbase physical replication require this value to be `ON`. The
`reduced_redo_*` metrics in `information_schema.WB_ENGINE_STATUS` show the skipped volume,
necessary fallbacks, and pre-commit fsync overhead. `strict` mode provides the
full commit crash-recovery guarantee; `relaxed`/`memory` still inherit their
respective weaker durability semantics.

On macOS, the default WAL sync method is `fsync`, including in `strict` mode.
It protects against process crashes but does not force the device write cache
to stable media on power loss. Set `WB_WAL_SYNC_METHOD=fullfsync` (or
`SET GLOBAL wb_wal_sync_method='fullfsync'`) when that stronger guarantee is
required. This stronger flush can increase commit latency substantially. Linux
defaults to `fdatasync`; storage hardware must honor the selected flush method.

External XA coordinators that require durable PREPARE acknowledgements must use
`durability=strict`. In `relaxed` mode, XA PREPARE drains WAL to the OS page cache
but does not require fsync; a power loss can erase an acknowledged prepare.
`memory` mode does not persist XA prepare decisions. Enabling binlog does not
upgrade the XA PREPARE barrier to strict durability.

The durability boundary of `strict` is the successful return of `COMMIT` (or an
autocommit write statement). For group commit, the engine first publishes
in-memory transaction state and releases row locks, then completes the WAL flush,
so other connections may observe the transaction's versions before the writer
receives the success response. A read-only query observing data does not mean the
writer has obtained durability confirmation; unconfirmed commits can still be
lost if a crash occurs within that window. A commit that returned successfully
must be recoverable.

Startup-only names use the lowercase form with the `WB_` prefix removed; for
example, the environment variable `WB_BUFFER_POOL_PAGES` corresponds to
`buffer_pool_pages`. Compatibility aliases include `datadir`/`data_dir` and
`bind-address`/`host`. The allowlist is maintained explicitly; new source-code
environment variables do not automatically become config options.

The decoded cache has been removed. If `buffer_pool_decoded_cache`,
`buffer_pool_decoded_cache_max_pct`, `WB_BUFFER_POOL_DECODED_CACHE`, or
`WB_BUFFER_POOL_DECODED_CACHE_MAX_PCT` appears in the config file or the
environment, startup fails; it is not silently ignored. `buffer_pool_pages` only
bounds the number of raw pages; short-lived storage scratch needed for page
rearrangement is charged separately to the unified process hard budget at its
actual allocation capacity.

When not configured explicitly, the raw buffer pool is derived smoothly between
20% and 60% of the total target: small targets use at least 20%, the growth
phase reserves 512 MiB preferentially for catalog/zone metadata, protocol
buffers, undo, storage scratch, thread stacks, and the allocator, and the ratio
holds once 60% is reached. For example, with `WB_MEMORY_TARGET=1000` the
default pool is 488 MiB, without a discontinuity at the 1 GiB boundary.
`WB_BUFFER_POOL_PCT` or `WB_BUFFER_POOL_PAGES` can still override it
explicitly.

`open_files_limit` / `WB_OPEN_FILES_LIMIT` defaults to `65535` and is the
process file descriptor soft limit requested at startup. The writable
`open_files_limit` SQL compatibility variable is advisory: changing it at runtime
does not change the OS limit. The effective OS value is
constrained by the operating system hard limit and the outcome of the request; a
higher inherited soft limit is never lowered. A positive integer can be set
explicitly to override the default. This value does not open files in advance and
is not a file cache capacity.

`buffer_pool_file_cache_max` defaults to `1024` and bounds the number of file
handles the buffer pool keeps long term. The effective capacity is capped to a
quarter of the process descriptor capacity, accounting for the extra direct-I/O
descriptor on Linux and Darwin's kernel ceiling. Idle handles are reclaimed with
second chance before opening another file; under strict/relaxed durability,
pressure syncs pending writes in bounded batches before releasing descriptors,
without depending on checkpoint progress. Active handles can temporarily exceed
the limit; `0` explicitly disables the limit. Object handle caches also reserve
descriptor headroom. Checkpoints in both modes
sync written-back data files before releasing WAL; when history retention is
enabled, undo history is synced as well, and replica restartpoints always sync
undo. Outside of checkpoints, relaxed mode keeps its original weaker durability
semantics.

### Undo and History

See [time travel queries](time-travel.md) for a complete historical-read example.

`wb_undo_retention_ms` is both the undo retention window and the history
retention window for `FOR SYSTEM_TIME AS OF`; the default is `0` (reading past
points in time is not allowed). It can be adjusted dynamically with
`SET GLOBAL wb_undo_retention_ms=N`; shrinking the window makes earlier targets
immediately return `WB_ER_SYSTEM_TIME_TOO_OLD`, while extending it only affects
history that has not yet been purged and cannot restore data that has already
been cleaned up. Enabling it from `0` persists the transaction visibility
baseline at that moment, and targets before the baseline explicitly return
`WB_ER_SYSTEM_TIME_TOO_OLD`; to keep the baseline atomic, 1205 is returned
while active write transactions exist, and retrying once they finish is
sufficient. Before a history query starts, the entire query graph is validated
once and a snapshot is registered; ordinary queries do not read the commit
timeline. Structural DDL, index DDL, RENAME, and TRUNCATE open a new structure
epoch; ANALYZE does not.

`memory_target` / `WB_MEMORY_TARGET` is an advisory working-set soft target for
buffers, caches, and executor spill; when not set explicitly it equals 50% of the
smaller of the host's physical memory and the cgroup `memory.max`, rounded down
to whole MiB (falling back to 1 GiB if memory detection fails). An explicit value is
clamped to that effective memory and only influences cache sizes and spill
watermarks, not hard boundaries. The unified hard boundary for ordinary governed
SQL admission is 80% of effective memory; 80%–90% is reserved for the
rollback/compensation path to finish WAL, undo, and lock release after a memory
pressure error, and above 90% is reserved for thread stacks, the runtime, and the
allocator. The actual process/cgroup pressure checks likewise distinguish
ordinary allocations from compensation reservations, and compensation allocations
cannot lend their reserved quota to ordinary SQL through the shared fast path.

When the default `fast-alloc` build on Linux detects a cgroup limit below
physical memory, it disables transparent huge pages for this process before
startup (without modifying system settings), preventing the thread allocator's
sparse pages from being amplified into 2 MiB of resident memory. When
`MIMALLOC_ALLOW_THP` is set explicitly, the allocator configuration is respected;
it is usually unnecessary to set it.

The first admission failure retries by reclaiming, in order, optional
SQL/derived caches, the zone map/buffer pool, and the allocator; only when a
reservation still cannot be obtained does it return 1037/HY001. Performance
Schema history and aggregation are optional state, capped at 5% of effective
memory by default; beyond the limit, samples are dropped rather than squeezing
memory needed for transaction progress. The per-query budget defaults to 42% of
the executor budget (`query_mem_quota_pct` / `WB_QUERY_MEM_QUOTA_PCT`), and
this derived value has a floor of 8 MiB; `query_mem_limit_mb` /
`WB_QUERY_MEM_LIMIT_MB` can override the derived value directly. For example,
with `WB_MEMORY_TARGET=1G` and the default ratios, the executor budget is about
307 MiB and the per-query soft watermark is about 129 MiB (42% of 307 MiB). Buffer raw pages,
short-lived storage scratch, undo, SQL caches, protocol/background buffers, and
executor batch memory must each obtain a categorized reservation first; the
ordinary categories combined may not cross the 80% SQL hard limit, and only the
rollback/compensation critical scope may enter the 80%–90% band. MySQL inbound
packets, outbound batches, streamed encoded results, and pending binlog row
images are charged to `ProtocolTransient` / `BinlogTransient` respectively; they
can be verified through the `controlled_memory_*_transient_bytes` and
corresponding rejection metrics in `information_schema.WB_ENGINE_STATUS`. The executor,
query, and process work-memory values are soft watermarks for operator spill; the
`force` path may only cross these soft watermarks, never the SQL hard boundary of
80% of effective memory. When a non-reclaimable allocation still cannot obtain
the total budget after unified reclamation and retries, 1037/HY001 is returned
and the current SQL is terminated without closing the connection. Parallel
workers share the same terminal OOM cause, so the other workers of the same SQL
stop at the next cancellation checkpoint, and the final error is not overridden
by an ordinary 1317 interruption. Linux admission also keeps actual headroom
based on the cgroup's current unreclaimable usage; when quota is short, it
reclaims caches, buffers, and the allocator in order and returns 1037 only if
still short. An explicit buffer pool may not exceed the SQL hard limit. The
`controlled_memory_{managed,operational}_limit_bytes` and
`controlled_memory_performance_schema_limit_bytes` values in
`information_schema.WB_ENGINE_STATUS` can be used to verify the three boundaries;
`executor_terminal_oom_cancellations` and `physical_memory_pressure_rejections`
record SQL-level OOM terminations and actual process pressure rejections
respectively.

B-tree bulk-build scratch pre-reclamation also discounts reclaimable Linux
file cache and slab. Anonymous memory, shared memory, dirty/writeback pages,
and the requested scratch space still consume headroom. A large clean kernel
cache alone does not require flushing and evicting the engine's buffer pool;
the build still obeys its controlled-memory reservations and admission limits.

In a finite Linux memory cgroup, total residency above 90% of the effective
limit can request optional clean-cache eviction towards 85%. Large incoming
allocations request room directly; smaller allocations and background samples
require recent kernel reclaim and net filesystem refault pressure. Growth of
the engine's raw buffer cache is credited as working-set migration, so full
but healthy caches are not continuously shrunk. Independently, growing
non-buffer ownership is preflighted before its pages fault, and real
unreclaimable growth catches allocator retention. These two signals are kept
separate so retained allocator pages cannot hide new mandatory reservations.
Counters are aggregated over 100 ms and pressure is retained for 250 ms;
the byte threshold is 1% of the
effective limit, capped at 64 MiB. Filesystem reclaimability alone does not
guarantee timely room for the next anonymous-page fault. The sampler remains
active during SQL; the additional OS signals have a 10 ms sampling bound to avoid repeated
filesystem reads, while logical ownership/forecast and hard admission remain
fresh on allocation samples. Allocation samplers request bounded eviction outside storage
latches. Pinned pages, dirty pages and deferred WAL changes are preserved,
and configured capacity, durability and hard admission limits do not change.
Advisory eviction preserves one fifth of configured buffer capacity, with a
16 MiB minimum and a ceiling of 10% of effective memory or 1 GiB, whichever is
smaller. Mandatory admission retains its separate smaller emergency floor.
An additional refill window of one sixteenth of that floor (at most 64 MiB)
prevents a CLOCK sweep for every newly cached page near the floor. Unlimited
or non-binding cgroup limits do not activate this cache-only policy.
Cache-only relief preserves lightweight zone-map descriptors; hard admission
can still reclaim them when mandatory memory is short.
This is a best-effort eviction policy, not an additional SQL error threshold. Existing
`memory_reclaim_attempts` and `memory_reclaim_buffer_bytes` include this work.

The default ceiling of the catalog descriptor cache is 2% when
`WB_MEMORY_TARGET<=1GiB` and 5% for larger targets, never exceeding 4 GiB;
the startup environment variable `WB_CATALOG_CACHE_MB` can override the value,
and at runtime it can be adjusted with `SET GLOBAL wb_catalog_cache_mb=N`. At
v46 startup only object headers and the ID→name index are resident; column,
index, constraint, and statistics descriptors are assembled from the
transactional DD by object ID when a table is first resolved.
`information_schema.WB_ENGINE_STATUS` exposes `catalog_cache_limit_bytes`, the catalog epoch,
and the counts of transaction commits/rollbacks and DD mutation rows.

`idle_memory_reclaim` / `WB_IDLE_MEMORY_RECLAIM` is enabled by default. After
all client SQL execution and result sending have been idle for 250 ms, if macOS
`phys_footprint` or Linux private RSS exceeds 110% of `WB_MEMORY_TARGET`, a
background thread releases pages the allocator has already freed. This idle
allocator policy does not purge query threads or evict valid raw buffer pages
just to meet its threshold. The `process_private_footprint` row of `SHOW WB MEMORY` and the
`idle_memory_reclaim_*` metrics in `information_schema.WB_ENGINE_STATUS` can be used to
verify the effect.

`buffer_pool_small_scan_pct` accepts `0..=100`, default `20`. When the actual
physical page count of a SQL sequential scan is no greater than
`min(buffer_pool_pages, max(20, buffer_pool_pages × pct / 100))`, the first scan
still enters the cache as cold pages and only the second scan is promoted to the
low-heat working set (usage cap 6). `0` disables this policy; large table scans,
prefetch reads, and maintenance scans such as ANALYZE/index builds keep using the
cold-scan policy. At runtime it can be adjusted with
`SET GLOBAL wb_buffer_pool_small_scan_pct = N`; the change only affects scans
that start afterwards.

Cold builds of paged HNSW default to `WB_HNSW_BULK_MODE=auto`, choosing among
`full-memory → chunked-paged` for unquantized FLOAT32 indexes, based on the
actual visible row count, dimensionality, adjacency capacity, and worker
scratch. Quantized HNSW shares the parallel topology builder when its temporary
construction graph is admitted; only compressed payloads survive publication. The available build controls are:

- `WB_HNSW_BULK_MODE=auto|memory|chunked`; `stream` is a compatibility alias
  for `chunked`. `memory` forces the full in-memory graph but still may not cross
  the SQL hard limit of 80% of effective memory; insufficient budget returns
  1037/HY001.
- `WB_HNSW_BULK_MEMORY_MB` is the soft ceiling of the build working set; when
  unset it is 80% of the total memory target. It does not enlarge the unified
  governor's hard target.
- `WB_HNSW_BUILD_CACHE_MB` is the soft ceiling of the vector LRU cache shared
  by all workers on the chunked path; the actual value is further constrained by
  the build lease.
- Finalized file-backed HNSW indexes whose `.hvec` image fits the configured
  memory target open a read-only mapping of their existing pages by default.
  This path reads stored payloads and adjacency from the authoritative file;
  payload encoding follows the index's explicit `quantization` setting.
  Final re-ranking uses MVCC-visible heap values. No separate navigation file
  is needed. When mapping is unavailable, queries use an admitted cache or
  live buffer-pool pages. Checksums are checked lazily on first page access.
  The small validation bitmap and bounded query memo are charged to the memory
  governor; clean mapped pages remain reclaimable by the OS. This does not pin
  the entire index in RAM or guarantee a warm filesystem cache after restart.
  Finalized FLOAT32 mappings size their candidate memo by vector width and the
  working-set target, with at most 4096 entries and a 64 MiB reservation cap.
  Smaller targets and declined larger reservations retain the original small
  memo when it can be admitted.
  Memo hits reuse graph candidates; heap visibility and exact row scoring still
  run for every statement. Graph mutations revoke the mapping and its memo.
  Eligible cosine mappings can also admit a lazy exact FLOAT32 norm cache,
  bounded by 1/256 of the working-set target and 64 MiB. It uses four bytes per
  addressable node slot and is revoked with the mapping; admission failure keeps
  the original distance path. Cached norms preserve the existing SIMD reduction.
- `WB_HNSW_QUERY_MEMO` / `hnsw_query_memo` defaults to `ON`. Set it to `OFF`
  to measure graph searches without candidate-memo hits or publication. Index
  mappings, navigation payloads, exact row norms, and heap caching remain enabled.
  This diagnostic switch does not change search effort or the rerank pool.
- INSERT, UPDATE and DELETE revoke the mapping before changing index pages and
  drain in-flight mapped readers. Subsequent queries use the live WAL/buffer-pool
  path and see incremental maintenance immediately; no navigation rebuild is
  required for visibility. A reopen or explicit navigation preparation can map
  a flushed, finalized image again. Physical replication receivers disable
  direct mapping because their redo writer bypasses local index DML. Runtime
  statistics for unquantized FLOAT32 HNSW report `backend=paged_mapped` while
  mapping is active, and `backend=paged` after revocation. Native and quantized
  HNSW report `paged_native` or `memory_native`; IVF reports `ivf_paged_native`
  or `ivf_native`. These native backend names do not distinguish mapping from
  page access. The FLOAT32 reverse RowId lookup is initialized on first DML
  after reopen rather than persisted separately.
- `WB_HNSW_MAPPED_NAVIGATION=0` disables direct mapping for differential
  diagnostics. Memory-only durability also bypasses mapping.
- `WB_HNSW_NAV_CODE=0` keeps unquantized FLOAT32 HNSW indexes whose data
  cannot use one global SQ8 step on exact navigation instead of a
  per-dimension 8-bit scan code. It applies when an index is built or
  recalibrated; final candidates are always rescored exactly.
- `WB_HNSW_QUERY_CACHE_MB` controls optional HNSW navigation caches, not the
  direct file mapping. Compact graph and payload caches default to two thirds
  of the memory target, capped at 1 GiB per index; aggregate admission still
  follows the shared process limits. Dense navigation may replace raw buffer
  pages under both logical and physical memory admission.
  `0` disables the cache. Admission failure uses live persistent pages.
  Paged FLOAT32 L2/COSINE indexes can use auxiliary SQ8 navigation with
  `quantization=none`, while retaining original index vectors and exact heap
  reranking. Native compressed HNSW can cache its existing encoded payloads
  together with adjacency; this cache never changes the requested encoding.
- `WB_HNSW_PRELOAD=eager|lazy` controls startup opening, default `lazy`.
  `eager` opens Public vector indexes and prepares the admitted query paths
  before accepting connections; it does not fault every mapped page into RAM.
- The scratch lease on the chunked path obtains at most 30% of the soft target by
  default; the default 60% buffer pool is likewise a soft working-set ratio. The
  lease first shrinks the buffer pool in a bounded way, then requests from the
  unified governor atomically, and the combined actual residency of the two still
  may not cross the SQL hard limit of 80% of effective memory.
- `WB_HNSW_BUILD_TIMING=1` prints statistics, encoding, linking,
  flush-to-disk, and total durations. The corresponding HNSW lines in
  `information_schema.WB_ENGINE_STATUS` also show the most recent build mode, row count,
  per-phase durations, peak scratch reservation, cache hits/misses, and the chunk
  count.

HNSW/IVF reclamation and requested rebuilds run on the
`wodenbase-vector-maintenance` background worker (once per second). Commit-time
incremental maintenance still keeps the candidate structures current:

- DELETE and re-linking UPDATE keep the superseded graph versions searchable
  until no snapshot that can still see them remains, then retire exactly those
  versions. Unquantized FLOAT32 HNSW can update small vector moves in place;
  native and quantized indexes use deletion and reinsertion. Queries whose
  snapshot predates an accelerator's coverage use exact scanning.
- Tombstones are reclaimed once they reach `WB_HNSW_COMPACT_RATIO` (default
  0.2) of a graph or `WB_HNSW_COMPACT_ABSOLUTE` (default 100000) nodes;
  `WB_HNSW_COMPACT_DISABLE=1` turns reclamation off. The memory backend
  rebuilds the unquantized FLOAT32 graph with the parallel cold-build path and
  replays DML that arrives meanwhile; the corresponding paged backend detaches
  tombstones in place (WAL-logged). Native and quantized HNSW/IVF rebuild from
  committed heap values. `OPTIMIZE TABLE` explicitly reconstructs vector indexes
  and reclaims `.hvec` file space.
- A KNN whose residual filter leaves fewer than `k` rows after the
  `wb_hnsw_max_scan_tuples` candidate budget finishes with an exact scan
  instead of returning a short result; `wb_hnsw_iterative_scan = off` keeps
  the single approximate pass.
- Required index loading, persistence and maintenance failures return explicit
  errors. These failures do not trigger an exact scan. A failed private
  replacement keeps the old valid object and a durable failed-job status;
  failure while modifying the active object fences further service.

Quantized indexes can request a rebuild when scalar exceptions or PQ/BQ update
growth become significant. PQ remains `PENDING_TRAINING` and queries use exact
scans until at least `2^pq_bits` committed rows are available for training.
See [quantization](vector-indexes.md#quantization) for model and payload behavior.

Stable startup options for Hash Join include:

- `hash_join_mem_limit_mb`: uses the query's remaining grant when unset, `0`
  forces spill, and a positive value is the per-operator spill watermark;
- `hash_join_grace_partitions`: `2..=256`;
- `hash_join_grace_max_depth`: `1..=8`, default `4`;
- `hash_join_parallelism`: `1..=64`;
- `hash_join_work_area`: enabled by default, can be set explicitly to `OFF` as a
  compatibility escape switch;
- `hash_join_fallback`: `chunked` (default) or `error`. When a hot partition can
  no longer be reduced, `chunked` rescans the probe side with grant-bounded build
  blocks instead of using a generic NLJ.

Hash Join grant, peak charge, spill bytes read/written, Grace
depth/repartitioning, hot partition chunking, and memory rejection sources can be
inspected with `information_schema.WB_ENGINE_STATUS`. After a query completes, fails,
or is canceled, operator charges should return to zero; temporary spill files are
cleaned up by the query lifecycle.

`temp_disk_reserve_pct` (`WB_TEMP_DISK_RESERVE_PCT`) defaults to `2` and
accepts `0..=90`. Spill admission keeps that percentage of the filesystem's
total capacity free.
The global SQL variable `wb_temp_disk_reserve_pct` changes the reserve at
runtime. An explicit spill-byte limit remains subject to this free-space check.

The stable boundaries for large results and protocol buffers are as follows:
`WB_PACKET_WRITE_BUFFER_MAX_BYTES` defaults to 16 MiB; when exceeded it flushes
first, and a single oversized plaintext packet is written out directly in frames
without being copied once more into a batch. `WB_INBOUND_READ_BUFFER_BYTES`
defaults to 16 KiB. The blocking-pool hand-off for streaming cursors is
constrained by both `WB_STREAM_OFFLOAD_BATCH_ROWS` (default 256 rows) and
`WB_STREAM_OFFLOAD_BATCH_BYTES` (default 8 MiB, minimum 64 KiB). A single row
may exceed the byte threshold but then occupies a batch of its own; client rows
from `COM_STMT_FETCH` are consumed in fixed blocks, so `u32::MAX` does not drive
a preallocation of equal capacity. `WB_STREAM_BLOCKING_OFFLOAD=0` restores the
row-by-row oracle path. Per-connection `BufReader`, OK scratch, and compression
inflate/scratch/output are all charged to `ProtocolTransient` by allocation
capacity. On non-Unix platforms, `LOAD DATA LOCAL` retains at most 1 MiB of
controlled memory and then migrates to quota-aware spill files under
`<data-dir>/system/tmp/protocol`, deleted when the connection is canceled, errs,
or completes. Unix platforms use a bounded socket pipeline so that protocol
receiving and LOAD parsing/writing run in parallel with natural backpressure from
kernel buffers, no longer spilling fully to disk before reading back; the spill
file above remains the authoritative fallback for non-Unix platforms. When the
table is empty, autocommit is on, binlog is off, and the shape is supported, both
ordinary and AUTO_INCREMENT tables can use a crash-safe shadow generation;
explicit auto-increment values are encoded by a worker, and batches containing
NULL/0 return to the coordinator for allocation in input order.

Soft thread affinity is enabled by default when a connection submits blocking
tasks: an idle worker that last ran a task for that connection is woken first;
when the previous worker is busy, another worker takes over. Tasks can always be
taken from the shared queue; no thread is waited on for affinity's sake, and no
CPU core is pinned. `WB_BLOCKING_AFFINITY=0` (or `off/false/no`) disables it at
startup; this setting does not change Tokio inline execution or intra-query
parallel scheduling.

Performance Schema shares the redacted identity of a large text statement
across its protocol and execution workers. This optional, exact-text memo is
limited to 1 MiB of source SQL, charged to protocol transient memory, invalidated
when external-dependency redaction changes, and released at completion or when
the protocol returns idle. Larger texts and denied reservations derive the
identity directly.

Bulk INSERT literal parsing admits extra workers by estimated decoding work,
rather than SQL text size alone. Plain string copies weigh less than escaped
strings and binary/vector conversions. Existing parser worker caps and memory
admission still apply; cheap batches can stay on the calling worker.

Synchronous execution uses a CPU-scaled blocking worker pool.
`WB_BLOCKING_POOL_SIZE` controls the number of pre-started workers,
`WB_BLOCKING_POOL_MAX` controls the on-demand growth ceiling, and
`WB_BLOCKING_STACK_MB` controls each worker's stack capacity (default 8 MiB,
range 2..=512 MiB). Whether configured explicitly or derived automatically, the
ordinary worker ceiling is limited by a stack-capacity allowance of 5% of
effective OS/cgroup memory, with a minimum of one worker. With automatic pool
sizing, the server can reserve additional managed memory for stacks to support
transaction admission; this reservation is limited by available headroom and
20% of the advisory memory target. Explicit pool settings retain the ordinary
stack allowance. Raising the connection count does not create an equal number
of permanently resident large-stack threads. Inspect the effective sizes with
`blocking_pool_base_workers`, `blocking_pool_max_workers`, and
`blocking_pool_managed_stack_bytes` in `information_schema.WB_ENGINE_STATUS`.
`WB_TXN_ADMISSION` bounds the number of transactions that are open
concurrently and may hold row locks; when unset the requested value is 4 times
the logical CPU count (minimum 8), and the final value is additionally capped
below the blocking worker ceiling to ensure a worker is always available to run
the COMMIT/ROLLBACK that releases row locks. If the memory target can only
accommodate 1 blocking worker, admission automatically tightens to 1 so that
transactions serialize instead of making the sole worker wait on another
transaction's row locks. Connections waiting for admission suspend asynchronously
on Tokio and hold no locks yet, so they occupy no blocking worker. Setting a
positive integer overrides the requested value but remains subject to the safety
caps above; `0` disables it only as a diagnostic escape switch.
### Cost-based workload priority

Cost-based workload priority is enabled by default. It classifies statements
before execution using the executable plan's `Cost.total`; it does not change
optimizer coefficients, physical plans, transaction isolation, or durability.

| Startup option | Environment | Default |
| --- | --- | --- |
| `workload_priority_enabled` | `WB_WORKLOAD_PRIORITY_ENABLED` | `ON` |
| `workload_high_cost_limit` | `WB_WORKLOAD_HIGH_COST_LIMIT` | `100` |
| `workload_normal_cost_limit` | `WB_WORKLOAD_NORMAL_COST_LIMIT` | `10000` |

Use these options in the `[wodenbase]` section of the explicit startup option file.
The thresholds must be finite, non-negative, and strictly increasing. Invalid
values fail startup. They are startup settings, not SESSION or dynamic GLOBAL
system variables. Cost at or below the first threshold is `HIGH`; cost above
it and at or below the second threshold is `NORMAL`; larger or unavailable
complete cost is `LOW`. Cost units are optimizer units, not milliseconds.

Eligible SELECTs reuse their executable compiled artifact, including a binary
prepared handle's current plan when its catalog and parameter domains still
match. Cache-off prepared reads retain a freshly
planned artifact for that execution only. Ordinary direct-storage DML is costed
from its candidate-access family, estimated affected rows, and mutation work.
Exact unique-key `SELECT ... FOR UPDATE` reads use the locking executor's
point-access proof to estimate the lookup and post-lock recheck.
INSERT VALUES scales with its row count; eligible INSERT SELECT adds source
plan and mutation cost. Special statements without a complete reusable cost,
including unsupported whole-graph envelopes, stored-function bodies, triggers,
and blocking scalar calls, use an explicit LOW fallback. No user rows or
routine bodies are evaluated to classify a request.
Short, simple session SET statements that qualify for inline execution use HIGH.

The blocking execution queues use weighted HIGH:NORMAL:LOW dispatch of 8:3:1,
with FIFO order within each class. Empty queues lend their opportunities to
other classes. This is a dispatch ratio, not a CPU-time guarantee. NORMAL
admission defaults to the available CPU count; LOW defaults to
`ceil(CPUs / startup parallel degree)`, using 2 when the startup degree is
unset. Their combined admission leaves one funded blocking worker for
preparation and HIGH work; a one-worker process serializes ordinary work.
HIGH retains the existing connection, worker, and transaction safety bounds.
Short HIGH requests retain their eligible connection-reactor shortcuts;
NORMAL/LOW execution runs on independent workers. Fresh parallel query helper
threads inherit the class and receive best-effort OS scheduling hints. Reused
blocking workers and connection reactors are never permanently demoted.
Under competing higher-class demand, reused workers apply a reversible OS
scheduling hint for the duration of the task. With idle capacity, lower classes
borrow ordinary CPU priority. These hints are best effort and do not preempt a
running statement. Network AI/HTTP calls retain their LOW fallback identity
and use the existing provider/coordinator concurrency budgets independently of
the CPU execution gate.

On macOS, query hints use `USER_INITIATED` QoS for HIGH and `DEFAULT` for
NORMAL/LOW. Under higher-class demand, LOW uses a negative relative CPU
priority within `DEFAULT`, retaining ordinary I/O eligibility. Fresh native
helpers reset inherited background QoS before executing query work. Reused
workers restore both the previous QoS class and relative priority when the
task completes or unwinds. Cost classes, admission limits and dispatch weights
are independent of these best-effort operating-system hints.

Parallel operators and nested execution share their statement's identity.
Multi-statement packets normally admit each child separately. Eligible
homogeneous point UPDATEs in an implicit transaction can share one admission and
use physical batching while retaining each child's result and error boundary.
The batch path takes an immediately available slot or uses the transaction
progress bypass. If a slot is unavailable, the statements use ordinary
admission.
A cursor retains that identity across FETCH but does not retain execution
admission while its client is idle. Backpressured producers release their
active lease and reacquire it when consumption resumes. Queued requests observe
KILL and query deadlines; cancellation and abandoned requests release their
queue ownership. Dependencies invalidated during an admission wait trigger
preparation again. If the admitted plan becomes stale before execution, the
executor keeps the lease and original deadline and binds a current plan before
accessing user data.

Transaction completion, rollback, XA completion, process-list inspection and
cancellation retain a progress path. Existing lock-owning write transactions
may bypass ordinary class admission for their subsequent statements, avoiding
a new scheduling dependency that prevents them from releasing locks. The
`workload_progress_bypasses` counter reports these exceptions. Ordinary DML is
not assigned HIGH merely because it writes.

Inspect `workload_{high,normal,low}_{classified,queued,active,waits,wait_us,completed,cancelled}`
and `workload_progress_bypasses` in `information_schema.WB_ENGINE_STATUS`;
`SHOW GLOBAL STATUS` exposes the corresponding `Wb_workload_*` counters.
Active counts describe ordinary governed execution leases. The extended
PROCESSLIST diagnostics include `Workload_priority`; JSON EXPLAIN includes
estimated workload priority, cost and a fallback reason when applicable.

Scheduling is non-preemptive: a newly arriving HIGH statement can wait for
already-running work to release execution capacity. Memory admission, spill,
cache capacity and storage I/O remain shared; these settings do not provide
physical CPU, memory or disk isolation. Validate throughput and tail latency
with the intended mixed workload.

Setting `workload_priority_enabled=OFF` restores legacy admission and execution
routing. In legacy mode eligible read-only parallel scans declare cross-session
read pressure; new lock-taking transactions pass a CPU-scaled start gate and a
2 ms delay. Its idle grace grows with the preceding parallel busy period, up
to 2 seconds. Read-write connections' own scans do not renew that pressure;
explicit read-only transactions remain eligible. Legacy
`Wb_txn_admission_*`, `Wb_mixed_admission_*`, and
`Wb_parallel_read_pressure_*` counters remain available. The transaction
admission safety caps described above apply in either mode.

LOB extent allocation scans at most `WB_LOB_EXTENT_SCAN_PAGES=8192` page
descriptors of the free list to find a contiguous run; beyond that bounded effort
it safely falls back to ordinary allocation, so a fragmented free list cannot
amplify one large-object write into an unbounded scan. Contiguous chains record a
flag on the head page, making free-count and uncompressed-range lookups O(1);
older non-contiguous chains keep being validated by walking next pointers.

`ALTER TABLE ... ALGORITHM=COPY` on non-partitioned tables defaults to a
build-then-swap streaming rewrite. `WB_DDL_COPY_BATCH_PAGES` controls the
number of source heap pages scanned per batch, default `256`, minimum `1`; under
memory pressure the executor halves it automatically down to a single page, and
if a single page still cannot obtain a reservation from the unified governor's
`DdlCopy` category, 1037/HY001 is returned. Index sorting continues to use
`WB_PARALLEL_DEGREE` / `WB_PARALLEL_DISABLE` and external-sorts when the work
area reaches its watermark. The same variables also govern BTREE `CREATE INDEX`
and `ALTER TABLE ... ADD INDEX`: the default degree of parallelism is 4, and DDL
can be overridden per statement with `/*+ PARALLEL(n) */` or `/*+ NO_PARALLEL */`
placed after the leading keyword. Page range scans, sort double buffering, page
task queues, encoding buffers, and the 4 MiB per-worker stacks are all charged to
`StorageScratch` by capacity; on insufficient budget the parallelism is lowered
or spills, and 1037/HY001 is returned if even the minimum work area cannot be
obtained. See [`hints.md`](hints.md#63-b-tree-and-fulltext-index-creation) for details.
Historical validation for `ALTER TABLE ... ADD FOREIGN KEY` also uses these two
environment variables, requesting 2 workers by default. The covering-index path
shards and merges by foreign key prefix; under concurrent writes, snapshot
projection and sort run generation proceed in parallel as page tasks while
preserving the same MVCC snapshot. The effective parallelism is limited by CPU,
index/heap page counts, and the query memory budget, and is reduced automatically
when short, never enlarging the memory ceiling. `WB_PARALLEL_DISABLE=1` forces
serial execution. Work sets and worker stacks are charged to `DdlOnlineLog`. In
`information_schema.WB_ENGINE_STATUS`, `online_constraint_index_merge_workers_peak` and
`online_constraint_baseline_workers_peak` report the peak worker counts of the two
paths respectively; check the corresponding `*_parallel_runs` to see whether they
actually ran in parallel.

Ordinary and unique BTREE secondary indexes default to online bulk builds with
incremental catch-up; DML is allowed during the build, while preparation and final
publication require an exclusive metadata lock. An ALTER TABLE that only adds
such indexes uses the same path; explicit `LOCK=SHARED` uses the same private
bulk builder, allowing reads and blocking writes during the scan phase;
`LOCK=EXCLUSIVE` keeps exclusive access. The index incremental log is charged to
`StorageScratch` with a per-physical-index ceiling of 64 MiB, and exceeding it
aborts the DDL. This path does not depend on `WB_DDL_ASYNC`. Partition
REORGANIZE, HASH/KEY scaling, repartitioning, REMOVE PARTITIONING, REBUILD, and
OPTIMIZE allow concurrent reads and writes by default for tables containing only
BTREE/vector indexes and also accept `LOCK=NONE`; the private heap and bulk index
builds catch up with transactional changes afterwards, and only preparation and
publication need an exclusive barrier. `LOCK=SHARED` allows reads and blocks
writes, and `LOCK=EXCLUSIVE` retains an exclusive lock for the whole statement.
Index types that cannot yet be replayed online default to a shared build, and
explicitly specifying `LOCK=NONE` raises an error. RANGE/LIST ADD PARTITION also
supports `LOCK=NONE`; the new empty leaves are initialized privately before
publication, and failures are recovered through the intent log. TRUNCATE / REPAIR
PARTITION use a shared build with exclusive publication and do not accept
`LOCK=NONE`; CHECK/ANALYZE PARTITION also allow reads and exclude writes. Partition
truncation uses an empty shadow generation and does not reset the whole table's
AUTO_INCREMENT; ordinary tables cannot run TRUNCATE PARTITION ALL. Background
maintenance reclaims old files asynchronously; failures retain a persistent intent
for retry, and the jobs table shows a pending-cleanup state.
`WB_PARTITION_REORG_STREAMING=0` keeps the old path only in test builds;
production always uses shadow reorganization. Design, concurrency/recovery
verification, and performance data are archived in the project's engineering
records.

`WB_DDL_COPY_STREAMING=0` is used only as a differential oracle in test builds;
production builds always use shadow COPY. Offline COPY also covers LOBs, vectors,
and partitions; the Memory backend publishes private memory handles to avoid
reopening empty indexes. Progress is visible in
`information_schema.WB_DDL_JOBS`; cumulative scan/convert/index/replay/swap
durations, source/shadow/spill bytes, direct heap build counts, and peak batch
bytes are provided by the `ddl_copy_*` lines of `information_schema.WB_ENGINE_STATUS`.

`WB_DDL_ASYNC=1` still controls the internal worker/change-log path of other
existing DDL. It does not change MySQL statement completion semantics: the
connection still waits for the final catalog publish, and a background build
failure or cancellation is returned as an error of the original DDL. In strict
mode, disk tables support online column type changes (including LOBs, partitions,
and HNSW/IVF indexes), preferring online by default and also accepting
`ALGORITHM=COPY, LOCK=NONE`; this is a wodenbase extension and does not require
enabling asynchronous DDL. Unsupported action combinations, non-strict mode, and
Memory durability explicitly requesting `LOCK=NONE` still return 1846. The final
tail replay budget is controlled by `WB_DDL_COPY_MAX_FINAL_MS`, default 1000 ms
(maximum 60000 ms); system I/O provides no hard real-time ceiling.
See [Online Column Type Change](online-column-type-change.md) for details.

ALTER algorithms and lock capabilities are planned uniformly. Plain column
additions, column drops without index side effects, and compatible type widening
stay INSTANT; adding generated columns requires COPY; dropping a column that
forces a composite index rebuild requires at least INPLACE. In strict mode,
encoding-compatible NOT NULL tightening and DECIMAL precision shrinking at the
same storage width perform read-only validation (INPLACE), support
`LOCK=SHARED`, and do not rewrite the heap. Composite actions that cannot execute
atomically, and `LOCK=NONE/SHARED` without a corresponding concurrency
implementation yet, return 1846 before any modification. Verification background
is archived in the project's engineering records.

Constraint-specific CHECK/FK ALTERs are online by default and do not depend on
`WB_DDL_ASYNC`. Validation state is jointly bounded by the query memory quota
and a 256 MiB ceiling, returning 1037 when exceeded; the transactional
incremental log reuses the online DDL spill capability. The final tail uses the
`WB_DDL_COPY_MAX_FINAL_MS` time budget and is additionally limited to 1024
dirty rows, 4 MiB of row data, and 4096 entries / 1 MiB of index changes; it
fails explicitly when it cannot converge. The `online_constraint_*` lines of
`information_schema.WB_ENGINE_STATUS` report scan, recomputation, and barrier durations;
progress and cancellation use `information_schema.WB_DDL_JOBS` /
`CANCEL DDL JOB`. Design and verification background is archived in the
project's engineering records.

Vector retrieval separates persisted index configuration from query-time settings:

- `WB_VECTOR_STORAGE=memory|paged` selects the HNSW/IVF backend, default
  `paged`;
- `WB_HNSW_*` controls graph building and initial session query settings;
  runtime query controls use `wb_hnsw_*` session variables;
- `WB_IVF_NLIST`, `WB_IVF_KMEANS_ITERS`, and `WB_IVF_TRAIN_SAMPLE`
  supply IVF build defaults. `WB_IVF_NPROBE`, `WB_IVF_ITERATIVE_SCAN`, and
  `WB_IVF_MAX_SCAN_TUPLES` initialize the corresponding session variables;
- `USING HNSW|IVF WITH (...)` stores validated index configuration independently
  from COMMENT. Build defaults are captured when the index is created.
  `quantization=none` is the default; `sq8`, `sq4`, `pq`, and `bq` are explicit
  per-index choices. `WB_HNSW_QUANTIZE` has been removed and causes a startup
  error. See [vector indexes](vector-indexes.md) for parameters and limitations.
- Query hints `HNSW_EF` / `IVF_NPROBE` override explicitly set session values,
  which override index defaults. Explicit `wb_hnsw_rerank_mult` /
  `wb_ivf_rerank_mult` session values override the index `rerank_mult`.
  An explicit SET to the built-in default also takes precedence. See
  [query tuning](vector-indexes.md#query-tuning) for defaults and examples.

### Automatic Zone Maps

See the [Zone Maps guide](zone-maps.md) for query behavior and verification.

Zone Map is an optional skip-scan structure enabled by default for persistent
user tables; temporary and system tables do not enable it. Table creation or
alteration accepts `ZONE_MAP=ON|OFF|DEFAULT`, and `ZONE_SIZE` defaults to `1M`
with allowed values being powers-of-two multiples of the 16 KiB page within
`64K..64M`:

```sql
CREATE TABLE events (ts DATETIME, payload JSON)
  ZONE_MAP=ON ZONE_SIZE=1M;
ALTER TABLE events ZONE_MAP=OFF, ZONE_SIZE=DEFAULT;
```

The session setting `optimizer_switch='zone_map=off'` disables automatic
selection; `ZONE_MAP(table)` and `NO_ZONE_MAP(table)` provide single-statement
overrides — see [`hints.md`](hints.md) for the detailed conflict rules. The
following GLOBAL sysvars adjust the maintenance policy dynamically:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `wb_zone_map_maintenance` | `ON` | Enables automatic maintenance. |
| `wb_zone_map_rebuild_ratio` | `0.20` | Schedules a rebuild when the stale change count reaches `max(64, ceil(row_count_estimate × ratio))`; range `0..1`. |
| `wb_buffer_pool_quota_zone_map_pct` | `0` | Category soft quota for Zone Map in the unified buffer pool, range `0..100`; the default disables the category eviction preference but not the caching. |

Zone Map directories and summaries use standard 16 KiB pages and share the buffer
pool with heap, index, and LOB pages. The soft quota reserves no memory and is not
a hard cap; dynamic changes take effect at subsequent eviction decisions. The same
percentage can be set at startup via `WB_BUFFER_POOL_QUOTA_ZONE_MAP_PCT`.
Example:

```sql
SET GLOBAL wb_buffer_pool_quota_zone_map_pct = 0;
SHOW GLOBAL VARIABLES LIKE 'wb_buffer_pool_quota_zone_map_pct';
SELECT METRIC_NAME, METRIC_VALUE FROM information_schema.WB_ENGINE_STATUS;
```

Page memory is accounted for solely by the buffer pool; lightweight storage
handles and short-lived rebuild/encoding scratch are accounted separately. There
is no longer a separate whole-table decoded summary cache.
`buffer_pool_pages_zone_map` is the resident page count; multiply it by 16384 to
get the corresponding page bytes; it does not represent handles, scratch, on-disk
file size, or process RSS. `information_schema.WB_ENGINE_STATUS` also exposes cumulative
pages read by shared-pool file type: `buffer_pool_read_ios_heap`,
`buffer_pool_read_ios_index`, `buffer_pool_read_ios_overflow`,
`buffer_pool_read_ios_vector`, and `buffer_pool_read_ios_zone_map`. They use the
same accounting as the total `buffer_pool_read_ios`, covering cache-miss reads,
prefetch/bulk reads, and reads from scans that bypass the cache; cache hits are
not counted, and one bulk read accumulates by page count. These are page reads
initiated and successfully completed by the database that may hit the operating
system cache, so they must not be treated as physical disk read counts. When
comparing heap pages read before and after filtering, use the difference of counts
taken under equivalent cache conditions.

The `zone_map_resident_pages/bytes` values in `information_schema.WB_ENGINE_STATUS` likewise
read the shared-pool residency statistics; `zone_map_handles`,
`zone_map_handle_bytes`, and `zone_map_handle_charged_bytes` denote the number of
cached lightweight handles, the estimated size, and the size actually charged by
the governor, respectively. `zone_map_handle_hits/misses` counts handle lookups
and is not a data page hit rate. Reading these metrics loads no cold summaries
and walks no entire zone. The old `zone_map_cache_*`, `zone_map_frame_cache_*`,
and the old frame compaction/defragmentation metrics have been removed.

The old variables `wb_zone_map_cache_mb`, `wb_zone_map_compact_ratio`, and
`wb_zone_map_max_frame_versions` have been removed; setting them returns an
unknown system variable error, and old MB parameters are not reinterpreted as
percentages. The old append-frame compaction-ratio/version-count policy no longer
applies.

Background maintenance waits for a default 30-second quiet window measured from a
zone's last write. Each round checks and repairs at most 64 zones per physical
storage object and additionally inspects the base metadata of at most 64 zones to
confirm contiguous coverage. Repair cursors rotate independently, so continuously
writing one zone does not block repairs of other cold zones; regions already
completed and not stale are not rescanned from the heap. This bounds the per-round
work scope, not the disk I/O rate. Missing base summaries are rebuilt in batches
and written to shared pool pages; unfinished regions stay Unknown. Cancellation
keeps completed summaries and coverage progress; after a reset, old coverage proof
is invalidated. Explicit ANALYZE still performs a full rebuild in bounded batches.
Progress updates by covered zone; queries read summary pages on demand and never
rescan the whole table because of a cache miss. When cache admission fails or page
contents cannot be verified, queries fall back conservatively. A per-table
maintenance failure is recorded in `information_schema.WB_ZONE_MAP_STORAGE.LAST_ERROR`,
retried after a default 30 seconds from the end of the failure, while other tables
keep being maintained. A rebuild error is not cleared by later successful sidecar
writes.

Zone Map shared cache pages, rebuild scratch, and background workers are likewise
governed by the unified memory governor; when metadata is untrusted or corrupted,
the budget is short, or a predicate cannot prune safely, the executor keeps the
original row predicate and falls back to an ordinary scan without sacrificing
result correctness. See [`storage-format.md`](storage-format.md) for persistent
file roles and recovery boundaries.

### Zone Map Maintenance and Diagnostics Supplement

`wb_zone_map_enabled` is the master Zone Map switch, default `ON`, supporting
dynamic GLOBAL and `SET PERSIST` / `SET PERSIST_ONLY`. At startup use
`WB_ZONE_MAP_ENABLED=OFF`, or configure `zone_map_enabled=OFF` (alias
`wb_zone_map_enabled`) in `[wodenbase]` / `[mysqld]`. The configuration precedence
described in this document applies; SESSION settings are not supported.

```sql
SET GLOBAL wb_zone_map_enabled = OFF;
SELECT @@GLOBAL.wb_zone_map_enabled;
SET PERSIST wb_zone_map_enabled = ON;
```

Once disabled, all tables (including existing tables, partitions, and tables with
explicit `ZONE_MAP=ON`) stop summary computation, construction, incremental
maintenance, and summary file writes; neither new plans nor cached plans use Zone
Map pruning, and even a forced `ZONE_MAP` hint cannot bypass this. `ANALYZE TABLE`
still updates ordinary statistics, and background partition cleanup keeps
running. Table-level configuration, `optimizer_switch`, and
`wb_zone_map_maintenance` keep their values and jointly constrain the
corresponding features again after re-enabling.

A dynamic disable waits for admitted summary tasks to finish, durably revokes
trust in old roots through the standard page WAL, and only then stops
maintenance. Existing summary files may remain but cannot be used to restore old
boundaries. After re-enabling, full scans are used first and pruning resumes only
once a safe rebuild completes; uncommitted transactions spanning the switch miss
no rows. min/max and membership are not computed while disabled. The
`zone_map_enabled` value in `information_schema.WB_ENGINE_STATUS` reports the master switch;
when off, the Zone Map diagnostics table is empty.


- When a single bulk write reaches 256 rows, the touched zones may defer
  all-column summary maintenance and be marked Unknown to bound writer-side
  CPU/memory cost; scans are conservative during that period, and pruning resumes
  after a safe rebuild by background maintenance or `ANALYZE TABLE`. Whether a
  summary can be shrunk is still constrained by active snapshots and concurrent
  modifications.
- Zone Map paged files keep the disk high-water mark: reset/full rebuild reuses
  page numbers but currently never truncates the file automatically; ordinary
  DELETEs and checkpoints do not guarantee releasing its tail space either.
  `OBSOLETE_BYTES` is a diagnostic measure of stale space and does not mean space
  has been returned to the file system. Repeating ANALYZE at the same scale should
  not keep appending to the whole directory.
- The trigger condition of `wb_zone_map_rebuild_ratio` is the stale change count
  reaching `max(64, ceil(row_count_estimate * ratio))`; even set to `0`, the floor
  of 64 changes remains. Maintenance replacement of a stable zone resets the
  estimate to the visible scanned row count; conservative merges never shrink the
  estimate.
- `WB_ZONE_MAP_REBUILD_THREADS` is a startup environment variable; when unset it
  follows `WB_PARALLEL_DEGREE` (which defaults to 4). The actual rebuild
  parallelism is chosen from the page count and the memory budget; changing the
  environment variable at runtime has no effect.
- `wb_zone_map_maintenance_quiet_ms` and `wb_zone_map_maintenance_retry_ms`
  are dynamic GLOBAL variables controlling the quiet window and the failure retry
  interval respectively; both default to 30000 ms with a range of `0..86400000`.
  Setting 0 schedules the next maintenance round immediately, but the snapshot and
  concurrent-write barriers must still be satisfied.
- In the background, each round runs at most 10 consecutive maintenance passes;
  each pass checks at most 64 zones per storage object, each batch releases its
  temporary memory independently, and deferral conditions such as cancellation,
  foreground imports, and ANALYZE are checked. Every pass gives every table a
  turn, so one large table cannot monopolize a whole round's batches; after a
  round it waits 10 seconds. The batch sizes and scheduling interval are currently
  source constants and are not controlled by the quiet-window or failure-retry
  variables above.
- `information_schema.WB_ZONE_MAP_STORAGE.MEMORY_FALLBACKS_GLOBAL` is a
  process-cumulative counter; the diagnostics row of every table shows the same
  global value and must not be summed per table. The remaining storage usage
  columns are still accounted per storage object.
- `information_schema.WB_ZONE_MAP_STORAGE.STATE=PENDING` means the trusted sidecar
  has Unknown zones awaiting maintenance. `WB_ZONE_MAPS` outputs `Unknown` and NULL
  bounds for columns not yet built and no longer misreports imported data as zero
  summaries; `READY` means the base is trusted but does not guarantee a prunable
  summary for every column.
- `wb_zone_maps.page_start/page_end` is a half-open interval `[start,end)` in pages;
  `page_end` is the zone's theoretical upper bound and may exceed the heap's
  actual page count, truncated to the actual count at execution. Time bounds are
  shown by column type, with TIMESTAMP diagnostic values in UTC; text bounds
  remain sort weights.
- `zone_map_zones_skipped` in `information_schema.WB_ENGINE_STATUS` accumulates zones excluded
  during candidate generation, including planning probes;
  `zone_map_scan_pages_skipped` accumulates pages excluded at runtime. The two
  must not be directly subtracted from each other or treated as a hit rate in the
  same unit.
- Internal ENUM/SET comparisons can map ordinal matches to textual membership
  probes; at most 1024 possible values are expanded at a time (ENUM including the
  error empty value, SET including the empty set), and larger definitions still
  fall back conservatively to avoid exponential planning. OR is pruned only when
  every branch compiles safely; unsupported branches must not be dropped.


A MySQL binlog replica group-fsyncs the relay log at most every 32 source
transactions or 100 ms by default, and atomally persists channel metadata at most
every 64 progress updates or 100 ms. The corresponding startup options are
`repl_relay_sync_txns` / `WB_REPL_RELAY_SYNC_TXNS`,
`repl_relay_sync_interval_ms` / `WB_REPL_RELAY_SYNC_INTERVAL_MS`,
`repl_progress_sync_txns` / `WB_REPL_PROGRESS_SYNC_TXNS`, and
`repl_progress_sync_interval_ms` / `WB_REPL_PROGRESS_SYNC_INTERVAL_MS`. All four
have a minimum of `1`. The in-memory `SHOW REPLICA STATUS` still updates per
event; the on-disk metadata publishes only IO positions already covered by a relay
fsync, and crash recovery replays idempotently from an earlier safe position
without skipping transactions.

The single SQL applier of a MySQL binlog replica treats up to 16 consecutive
row-only source transactions totaling at most 4 MiB as one durability group by
default. Each source transaction still keeps its own MVCC commit, WAL
`CommitTxn`, GTID, and relay position; the applier publishes them strictly in
source commit order and performs a single WAL durability barrier at the group's
highest LSN. DDL, `START REPLICA UNTIL`, `SOURCE_DELAY`, apply errors, and the
tail of the current durable relay window all flush the existing group first, so
the replication position never advances across these boundaries. The
corresponding startup options are `repl_apply_batch_txns` /
`WB_REPL_APPLY_BATCH_TXNS` and `repl_apply_batch_bytes` /
`WB_REPL_APPLY_BATCH_BYTES`; both have a minimum of `1`, and setting
`repl_apply_batch_txns` to `1` restores a per-source-transaction durability
barrier as a differential oracle. The byte cap counts the actual encoded bytes of
relay records rather than estimating by row count and forms no long-term memory
reservation; the pending-commit objects' lifetime covers only one SQL apply call
and is bounded by the durable relay window, the transaction count, and the byte
cap.

Row events of the binlog source are split at
`WB_BINLOG_ROW_EVENT_MAX_BYTES=67108864` (64 MiB) by default; only the last
chunk of a statement carries `STMT_END_F`. A single row is never split, but both
the event size and the file position go through checked u32 conversions. Before
commit, `WB_BINLOG_ROTATE_BYTES` pre-judges whether the whole transaction
crosses the configured threshold, defaulting to 1 GiB when unset; when
`WB_BINLOG_RETENTION_BYTES` is configured, it also caps the rotation threshold.
A single transaction is never split across two files, so actual files may exceed
the soft threshold; rotation is still forced before approaching the 4 GiB file
position limit. A transaction that cannot fit into a single binlog file by itself
returns an explicit error and never truncates `event_size` / `log_pos`.

The MySQL relay stores raw row events, parsed by the SQL applier after preceding
DDL completes; errors such as a missing table or a column mismatch stop the SQL
thread while the IO thread keeps receiving. Heterogeneous-charset replication
should enable `binlog_row_metadata=FULL` on the source; wodenbase decodes using the
source charset carried in TABLE_MAP. When `MINIMAL` carries no source charset,
both ends must have identical schemas; invalid character bytes return an explicit
error instead of U+FFFD replacement. After fixing the replica schema,
`START REPLICA SQL_THREAD` retries the retained relay.
Identical schemas include column order, types, signedness and character sets;
matching column counts alone does not establish compatibility. FULL metadata
provides additional source-column identity and encoding checks.

The relay is reclaimed once its applied prefix reaches 16 MiB and at least half
of the file, preserving the unapplied tail; the reclaim intent, the new file, and
the metadata are installed in durable order, and startup after a crash finishes an
unfinished reclaim. When the SQL thread lags or stops, unapplied events must still
be retained, so disk demand depends on the replication backlog.

`binlog_expire_logs_seconds` defaults to 2592000 (30 days).
`WB_BINLOG_RETENTION_HOURS` overrides the startup default, and
`SET GLOBAL binlog_expire_logs_seconds` changes it until the next process restart. Zero disables
time-based expiry. The background task checks at least every 60 seconds while
binary logging is enabled and wakes when the expiry setting changes. Age-based
cleanup keeps the active writer file and files still being streamed by a dump.
`WB_BINLOG_RETENTION_BYTES` separately controls the byte limit. After a semi-sync
wait times out, the source temporarily degrades to asynchronous to keep later
commits from waiting repeatedly; semi-sync resumes once enough replica ACKs cover
the timed-out position, and `Rpl_semi_sync_source_status` reflects the degraded
state.

`sync_binlog=0` relies on OS flushing, `1` syncs every binlog commit group,
and `N>1` syncs every N groups. Rotation closes the outstanding sync interval
when syncing is enabled. `SET GLOBAL max_binlog_size` changes the soft rotation
threshold immediately (4096–1073741824 bytes); one transaction is never split
across files. `expire_logs_days`, `max_binlog_cache_size`, and
`max_binlog_stmt_cache_size` are read-only. `expire_logs_days` reports the
current expiry interval in whole days. Transaction memory uses wodenbase's memory
governor rather than an independent MySQL binlog cache limit.

With `rpl_semi_sync_source_wait_no_replica=ON`, a commit waits for the configured
ACK quorum until timeout, including when too few replicas are connected.
With `OFF`, an unavailable quorum causes immediate asynchronous fallback;
disconnects and runtime quorum changes wake existing waiters. Connections
which negotiated semi-sync keep its packet headers after a runtime OFF;
the switch disables ACK requests/waits without changing the wire format.

Startup is still refused when a sealed WAL is corrupted or the binlog is shorter
than the WAL's committed references. This protects against silently losing
transactions or publishing an incomplete history to replicas, including
tail-loss scenarios with `sync_binlog=0`; emptying the binlog directory cannot be
relied on to preserve the original replication continuity.
For `sync_binlog=0` or values greater than `1`, a power loss may therefore require
operator recovery before startup succeeds. Preserve the data, WAL, and binlog
files; restore a mutually consistent backup and rebuild downstream replication
when the missing binlog history cannot be recovered. Do not delete or truncate
binlogs to bypass the check. Use `sync_binlog=1` to require a synchronized binlog
commit group before acknowledgement.

Binlog status, heartbeat positions, and persisted publication boundaries exclude
staged transactions. A consistent snapshot saves the file position and GTID set
together after earlier commit publication and visibility have completed; later
commits do not change those saved coordinates. The commit admission gate is
released after snapshot creation, rather than held for the whole export.
CRC32 is verified when historical events are read and
when WAL commits extend the recovered tail. NONE still checks event framing
and the format-description event, but provides no payload CRC for ordinary
events. A missing publication manifest is not sufficient evidence that complete
transaction bytes committed: startup refuses transaction history without that
manifest. Restarting an existing history with a different checksum algorithm is
also rejected. Restore consistent metadata and use its stored checksum setting.

`RESET MASTER` rejects active dump readers, including consumers that did not
send `COM_REGISTER_SLAVE`. Unrecoverable append/publication failures stop
subsequent binlog commits and wake ordering waiters with an error; restart
reconciles the surviving history against WAL.

wodenbase→wodenbase native physical replication uses a separate protocol v5. The default
listener is `127.0.0.1:3316`; both peers require the same
`WB_REPL_AUTH_TOKEN` (16–4096 bytes), and non-loopback requires mTLS. See
[`native-replication.md`](native-replication.md) for configuration, watermarks,
base backup, and manual controlled switchover procedures.

Online backup and WAL archiving are configured through `BACKUP DATABASE` and
`ALTER WB BACKUP ... SET WAL_ARCHIVE=DISABLED|MANUAL|CONTINUOUS`. A full backup
does not enable archiving. Archive policy, repository binding and WAL retention
are persisted by the source and reloaded on restart.

For S3 and OSS repositories, `object_store_config` / `WB_OBJECT_STORE_CONFIG`
points to an absolute JSON configuration file with allowed buckets, prefixes,
regional endpoints, addressing options, and optional per-bucket credentials and CA certificates.
The offline backup CLI reads the same environment setting. Online full backup
to object storage also requires
`backup_remote_spool_dir` / `WB_BACKUP_REMOTE_SPOOL_DIR`, an absolute local
temporary directory outside the source data directory. See
[the object storage setup](backup-and-recovery.md#24-amazon-s3-and-alibaba-cloud-oss).

`backup_repository` / `WB_BACKUP_REPOSITORY` selects the direct read-only
baseline query entry point and accepts a local path, `s3://bucket/prefix`, or
`oss://bucket/prefix`. It requires `base` / `WB_BACKUP_BASE` and an external
`runtime_dir` / `WB_BACKUP_RUNTIME_DIR`, and cannot be combined with `data_dir` /
`WB_DATA_DIR`. Remote readers use the configured object store and stage
startup files under the runtime directory. The source archive configuration is
set through `ALTER WB BACKUP`. WAL encoding and the
optional key ID are fixed by `wodenbase-backup init`; the server obtains the key ID
from the repository header. Key material is supplied through the sensitive
startup option `WB_BACKUP_KEY_FILE`, which must also be provided on encrypted
archive source restarts, and never appears in the non-sensitive CLI help values.
WAL encryption does not encrypt the queryable baseline. See
[`backup-and-recovery.md`](backup-and-recovery.md) for the full procedures.

### Data File I/O Modes

On Linux, the startup environment variable `WB_DATA_FILE_DIRECT_IO` controls
the Direct I/O path for buffer pool data files (heap, indexes, LOBs, and so on);
it is off by default. Setting `0`, `off`, `false`, or `no` (case-insensitive)
disables it and uses buffered I/O with the operating system page cache; setting
`1` enables it. A process restart is required after changing it.

Buffered I/O is the default, letting index lookups and heap row fetches reuse the
operating system page cache warmed by large table scans. When enabled, applicable
page reads and writes attempt `O_DIRECT`; unsupported file systems or inapplicable
bulk paths may still fall back to buffered I/O, and there is no guarantee that
every disk operation uses Direct I/O. When disabled, no Direct I/O handles are
opened and their aligned staging copies are not performed. This variable changes
neither the I/O strategy for WAL, undo, or binlog nor the durability guarantees of
`WB_DURABILITY`. macOS still uses the separate `WB_DATA_FILE_NOCACHE` (off by
default), unaffected by this Linux switch.

Set `WB_DATA_FILE_DIRECT_IO=0` for buffered I/O or `1` to enable Direct I/O
at server startup. Compare both settings with your workload and file system.

### Memory Used by WAL Startup Recovery

Startup recovery validates sealed WAL segments in parallel, validates the active
segment last, and repairs its valid residual tail. The recovery snapshot keeps
the original segments' file handles and a budget-bounded logical record
directory; it no longer keeps all payloads in heap memory or re-encodes and
writes out an entire temporary WAL. Unix accesses the validated immutable prefix
through read-only mappings; the mapping residency window is managed in 64 MiB
units with a target ceiling of one third of the working-set target and at most
2 GiB. Checkpoints reclaim WAL by replacing files and unlinking the old ones; an
open recovery snapshot remains readable. Non-Unix platforms use positional
reads.

REDO preserves in-file LSN order, and UNDO follows transaction back-links.
CLR/EndTxn records generated during recovery are only appended as a validated new
tail; log initialization reuses the validated segments and transaction metadata.
Undo file repair proceeds in batches, repairing only records that must be kept,
while a missing physical prefix is handled by the existing recovery relocation
and persistent forwarding table. After transaction and log initialization, only
the Zone Map incremental directory is retained, freeing space for index
validation/rebuild.

Decoding scratch, the record directory, and navigation state are included in
controlled memory accounting; an explicit error is returned when the budget is
insufficient. The page LSN cache is enabled only during recovery and invalidated
on file rebuild, deletion, and truncation. Page numbers allocated by index
recovery never fall into existing file ranges; native recovery skips replay only
when the persisted LSNs of the whole batch of target leaf pages cover that batch,
and pages newly written during recovery, forced backup replay, and physical
replication do not use this check.

When an index's logical replay volume is significantly larger than its file page
count, startup index validation is enabled, there is no pending XA, and this is
not a physical replica, indexes may be rebuilt from heap data based on cost,
including indexes whose structure is not yet damaged. This path first writes a
persistent rebuild marker and then skips the logical replay of that tree; the
marker requires a later rebuild from the authoritative heap data and must not be
treated as repair via skipped replay. Setting `WB_RECOVERY_INDEX_REBUILD=0`
disables this cost-based choice. Zone Map recovery merges compatible increments;
summaries whose trusted state was revoked do not become trusted again by
replaying increments.

Recovery time depends on the volume of WAL, data pages, and index repairs.
Recovery also requires writable disk headroom for REDO and UNDO. If startup
reports `No space left on device`, free space outside the database's data/WAL
files and retry startup. Do not delete database files or expose an incompletely
recovered directory for reads; a failed startup does not mean committed data
has been lost.
`WB_MEMORY_TARGET` is a working-set target; system-level hard limits should still be set through
cgroups or the like, and it must not be taken as a guarantee that any historical
WAL can be recovered within a fixed amount of memory.

## Sequence Persistence

Sequence persistence uses `sequence_wal_batch` (`WB_SEQUENCE_WAL_BATCH`, default
32 extra steps). The bootstrap settings `sequence_sync_policy`
(`WB_SEQUENCE_SYNC_POLICY`, `local|remote_apply`) and `sequence_sync_replicas`
(`WB_SEQUENCE_SYNC_REPLICAS`, comma-separated UUIDs) initialize a durable catalog
configuration. Existing configuration changes require a fenced native master and
`CHANGE WB SEQUENCE SYNC TO '<JSON>'`; they cannot silently replace catalog
state through environment variables. See [Sequences](sequences.md) for candidate
membership, configuration epochs, acknowledgement and failover requirements.

## Performance Schema

`performance_schema` is enabled by default. `WB_PERFORMANCE_SCHEMA=off`
disables all PFS runtime collection and optional caches at startup. The MySQL
8.0.46 `performance_schema_*` sizing variables are exposed as GLOBAL READ ONLY
variables; at startup, positive capacities can be overridden with the same-name
uppercase `WB_` environment variables, for example:

```bash
WB_PERFORMANCE_SCHEMA_DIGESTS_SIZE=20000
WB_PERFORMANCE_SCHEMA_EVENTS_STATEMENTS_HISTORY_SIZE=20
WB_PERFORMANCE_SCHEMA_EVENTS_STATEMENTS_HISTORY_LONG_SIZE=20000
WB_PERFORMANCE_SCHEMA_EVENTS_WAITS_HISTORY_SIZE=20
WB_PERFORMANCE_SCHEMA_EVENTS_WAITS_HISTORY_LONG_SIZE=20000
```

All of these long-term capacities are reserved from the unified memory governor's
`PerformanceSchema` category, capped by default at 5% of effective memory within
the managed limits. When the budget cannot be obtained, the corresponding
optional collection is skipped. `WB_MEMORY_TARGET` is an advisory sizing
target. See [`performance-schema.md`](performance-schema.md) for the full
surface and data sources.

