# Vector datatypes and indexes

`VECTOR(n, datatype)` supports `FLOAT32`, `FLOAT16`, `BFLOAT16`, `INT8` and
`BINARY`. Omitting datatype selects FLOAT32. Bare `VECTOR` accepts variable
FLOAT32 dimensions. Type names are case-insensitive.

| Datatype | Payload bytes | Maximum dimensions | Metrics |
| --- | ---: | ---: | --- |
| FLOAT32 | `4*n` | 16383 | L2, COSINE, DOT |
| FLOAT16 | `2*n` | 32766 | L2, COSINE, DOT |
| BFLOAT16 | `2*n` | 32766 | L2, COSINE, DOT |
| INT8 | `n` | 65532 | L2, COSINE, DOT |
| BINARY | `ceil(n/8)` | 524256 bits | HAMMING, JACCARD |

The payload budget is 65532 bytes. Heap layout and paged index record limits
also apply. Large native payloads use the heap's ordinary overflow mechanism.
Floating values must remain finite after conversion. FLOAT16 and BFLOAT16
round to nearest, ties to even; subnormal values and gradual underflow are
supported. INT8 accepts integers in [-128,127], without automatic scaling,
clamping or truncation.

BINARY text uses `[0,1,...]`. Dimension counts bits, including for dimensions
not divisible by eight. Bit `i` occupies bit `i%8` of byte `i/8`, least
significant bit first. Unused high bits of the final byte must be zero.

```sql
CREATE TABLE embeddings (
    id BIGINT PRIMARY KEY,
    embedding VECTOR(768, FLOAT16) NOT NULL,
    signature VECTOR(769, BINARY) NOT NULL
);
CREATE INDEX embedding_hnsw ON embeddings(embedding)
    USING HNSW WITH (metric=cosine, m=16, ef_construction=200, quantization=sq8);
CREATE INDEX signature_ivf ON embeddings(signature)
    USING IVF WITH (metric=jaccard, nlist=128);
```

HNSW and IVF require one fixed-dimension, non-null, non-unique vector column.
Both accept a [partial-index predicate](partial-indexes.md) after their other
index options. Queries must imply that predicate before the optimizer can use
the index. The non-null column declaration is still required; index-specific
metric checks apply to qualifying rows.
Vector indexes on temporary tables are rejected at DDL time, including indexes
copied by `CREATE TEMPORARY TABLE ... LIKE`.
Numeric indexes default to L2; BINARY indexes default to HAMMING. Unsupported
metric/type combinations raise an error. `IVF` with `quantization=none` stores
and scores native payloads. Hamming IVF uses binary majority centers; Jaccard
IVF uses sampled medoids scored with Jaccard distance.

Unquantized FLOAT32, FLOAT16 and BFLOAT16 IVF indexes with L2, COSINE or DOT
also keep an 8-bit scan code per row (one byte per dimension plus 8 bytes),
trained with the coarse centers. A list scan reads the codes, derives a strict
lower and upper bound of every row's exact distance, and reads the native
payload only for rows whose lower bound can still enter the result. Results
equal an exact scan of the probed lists; the codes add about one byte per
dimension to each row's index storage. Rows inserted before the coarse centers
are trained, and rows outside the bounded domain, are always scored exactly.

## Displaying vectors in SQL clients

Native VECTOR results use MySQL's VECTOR wire type with little-endian FLOAT32
coordinates. The `mysql` command-line client displays these bytes as hex.
Set the `vector_result_format` session variable once to display coordinate
lists for all text-protocol VECTOR results, including table columns and functions:

```sql
SET SESSION vector_result_format = 'TEXT';
SELECT TO_VECTOR('[1,-2.5,3]') AS embedding; -- [1,-2.5,3]
SET SESSION vector_result_format = 'NATIVE'; -- restore the default
```

To enable this when connecting:

```bash
mysql -h127.0.0.1 -P4837 -uroot -p \
  --init-command="SET SESSION vector_result_format='TEXT'"
```

`TEXT` results advertise a string column and use the same coordinate formatting
as `VECTOR_TO_STRING`. Values remain native vectors during SQL execution,
storage, and distance calculations. Prepared-statement binary results, including
cursor fetches, always retain the native VECTOR format. New or reset sessions
default to `NATIVE`. Unsupported format names and GLOBAL assignments are errors.
For a single readable result without changing the session, use `VECTOR_TO_STRING`.

## Distances and queries

Numeric operands may have different datatypes. Distance uses the actual
stored values and preserves the query vector's precision. It does not first
round a FLOAT32 query to the column datatype. Numeric and BINARY operands
cannot be mixed implicitly.

```sql
SELECT id, COSINE_DISTANCE(embedding, TO_VECTOR('[...]')) AS distance
FROM embeddings ORDER BY distance LIMIT 10;

SELECT id FROM embeddings
ORDER BY JACCARD_DISTANCE(signature, TO_VECTOR('[...]', 'BINARY')) LIMIT 10;
```

Replace `[...]` with an array of the declared dimension. L2 returns Euclidean
distance; DOT distance is negative inner product. COSINE scalar functions
return NULL for zero vectors; COSINE indexes reject them, including vectors
that become zero after narrowing. Hamming counts differing bits. Jaccard is
`1 - popcount(a AND b)/popcount(a OR b)`; two all-zero bit vectors have
Jaccard distance zero.

Unquantized native HNSW shares navigation for identical coordinates while
retaining each row's native payload and visibility. Deleting one member
preserves the other members.

ANN indexes generate candidates. The executor checks heap MVCC visibility,
applies residual filters and re-ranks using visible native values. Increasing
ef or nprobe improves coverage; re-ranking cannot recover unvisited
neighbors. Full probing of unquantized IVF evaluates all lists with exact native
scores. Quantized IVF still uses approximate candidate scores: full probing
with a finite candidate pool does not guarantee global exact TopK.

When evaluating recall on duplicated or zero vectors, allow interchangeable
rows at the exact kth distance. Comparing only against one fixed set of row IDs
can report low recall even when the returned distances are optimal. Strictly
closer missing neighbors still count as misses; increase search breadth when
the measured coverage is insufficient.

Large cold HNSW builds can use temporary calibrated SQ8 codes for construction
navigation and neighbor selection, independently of persistent quantization.
Compact topology and buffers have governed memory reservations; large construction
code images use quota-accounted, reclaimable read-only file mappings. Final pages
are written sequentially. `quantization=none` still persists original
vectors, and declared quantized indexes retain their requested model and payload.
Construction navigation is approximate and can affect candidate coverage; visible
heap values still determine final query distances. Unsupported calibrations and
insufficient memory retain the ordinary construction path.
Internal SQ8 navigation also declines calibrations whose global code step would
erase the variation on a coordinate axis. Sparse outliers retain exact navigation
instead of widening the calibration for every other vector. Paged FLOAT32 HNSW
indexes whose data fails that test navigate on a per-dimension 8-bit scan code
instead (ranges clipped to the mean ± 8 standard deviations per axis); rows
whose code residual is too large keep exact navigation, and the final candidate
pool is always rescored exactly. `WB_HNSW_NAV_CODE=0` disables the scan code.

Eligible single-table distance ordering can use KNN truncation. JOIN,
aggregation, DISTINCT and window queries retain their complete relational
input. Old snapshots, unusable indexes and selective filters may require an
exact scan. Prepared executions rebind their query vector and validate its
dimension at execution.

## Query tuning

The query's metric and dimension must match the index. The optimizer may
choose exact scanning for small tables or selective predicates. Use
`EXPLAIN` to check the actual path and `NO_VECTOR_INDEX` to compare with
exact results. Filtered IVF Top-K queries without materialized column statistics
use an exact path until statistics become available, unless an explicit
`IVF_NPROBE` query hint or `wb_hnsw_brute_threshold=0` opts into ANN. A newly created empty table's
statistics timestamp alone does not establish filter selectivity. `ANALYZE TABLE`
can supply the column statistics used for subsequent cost decisions.

Search effort resolves in this order: query hint (`HNSW_EF` or `IVF_NPROBE`),
explicit session setting, index `ef_search` or `nprobe`, then the session
default. A session initialized away from the built-in default also takes
precedence over the index default. Explicit SET takes precedence even when
the value equals the built-in default. Re-ranking uses an explicitly set
session multiplier, otherwise the index `rerank_mult` captured at creation.

This priority resolves the **base** HNSW ef. Dynamic scaling still applies
after a hint, explicit SET, or index default has selected that base. With
base ef=128, LIMIT 100 and the default dynamic factor of 2, the initial
effective ef is 200. To keep the initial breadth at 128, set
`wb_hnsw_ef_dynamic_factor=0` as well as `wb_hnsw_ef_search=128`.
Filter/visibility-driven iterative scans can subsequently widen the search.
Ef controls the retained search frontier; it is not a count or hard limit
on all distance evaluations or physical page reads.

| Session variable | Default | Effect |
| --- | --- | --- |
| `wb_hnsw_ef_search` | 64 | Base HNSW search breadth |
| `wb_hnsw_ef_dynamic_factor` | 2 | Initial effective ef is `max(base ef, factor*k, k)`; 0 disables scaling |
| `wb_ivf_nprobe` | 8 | IVF lists to probe, clamped to `1..nlist` at execution |
| `wb_vector_query_cache` | ON | Allow this session to read and populate repeated-query candidate caches for IVF and HNSW |
| `wb_hnsw_rerank_mult`, `wb_ivf_rerank_mult` | 4 | Candidate multiplier; explicit SET overrides index `rerank_mult`, range 1..1024 |
| `wb_hnsw_iterative_scan`, `wb_ivf_iterative_scan` | strict_order | `off`, `relaxed_order`, or `strict_order`. Controls candidate widening after filters or visibility checks remove rows. SQL output follows `ORDER BY` in every mode |
| `wb_hnsw_max_scan_tuples`, `wb_ivf_max_scan_tuples` | 20000 | Iterative candidate budget; 0 disables this configured cap |
| `wb_hnsw_brute_threshold` | 10000 | Small-table threshold for automatic exact scanning |
| `wb_hnsw_brute_filter_rows` | 1000 | Legacy filtered ANN row threshold; eligible `FilteredVectorTopK` queries use the adaptive cost model |

Here `k` includes LIMIT plus OFFSET. Candidate retention also has minimum
pool sizes and memory limits, so `rerank_mult*k` alone does not describe the
effective pool. Larger ef or nprobe explores more candidates; a larger
re-ranking pool can retain more of them for exact heap scoring. Check the
effective values in `EXPLAIN` rather than inferring them from one option.

For unquantized HNSW inner-product searches, iterative scanning also widens
a mixed-distance candidate pool when the LIMIT boundary lies in its final tied plateau.
This prevents repeated default coordinates from hiding other regions behind
an apparently sufficient row count. The same scan budget applies; an entirely
tied pool does not trigger this widening.

```sql
SET SESSION wb_hnsw_ef_search = 200;
SET SESSION wb_hnsw_rerank_mult = 8;
EXPLAIN SELECT /*+ HNSW_EF(400) */ id
FROM embeddings
ORDER BY COSINE_DISTANCE(embedding, TO_VECTOR('[...]')) LIMIT 10;

SET SESSION wb_ivf_nprobe = 32;
SELECT /*+ IVF_NPROBE(64) */ id FROM embeddings
ORDER BY JACCARD_DISTANCE(signature, TO_VECTOR('[...]', 'BINARY')) LIMIT 10;
```

Replace each placeholder with a vector of the column's dimension. Hints can
override the small-table heuristic, but cannot make an incompatible,
unavailable, or pending-training index usable. With iterative scanning
enabled, insufficient surviving candidates can require an exact completion
scan. This does not make every ANN result globally exact. See [vector hints](hints.md#8-vector-search-hints)
and [configuration](configuration.md) for the related controls.

## Storage and recovery

Navigation memory is governed separately from the native vector values stored
in the table. Eligible native HNSW snapshots pack graph ordinals and native
payloads; large immutable payload/code buffers can use reclaimable read-only
mappings. Build workers release temporary buffers after construction, and
navigation publication can retire redundant mapped source-cache pages. Memory
use therefore depends on datatype, dimensions, M, row count, storage mode and
active queries, rather than only the table's raw vector bytes. A mapping's
virtual extent is not its resident working set. Use [memory diagnostics](configuration-resources.md)
and the identified [benchmark conditions](vector-cohere-1m-hnsw-benchmark-2026-11-24.md)
when sizing; these representations do not change the ANN recall contract.

`WB_VECTOR_STORAGE=memory` keeps native or compressed payloads resident.
`paged` places payloads in the shared WAL-protected vector container.
Unquantized FLOAT32 retains its established implementation. Quantized HNSW
uses an admitted parallel topology builder when its temporary working set fits
the configured build budget, otherwise it uses bounded incremental construction.
Native payloads are not persistently expanded into per-row FLOAT32 copies.
Numeric coarse centers and bounded training buffers may use FLOAT32.

For paged storage, each complete HNSW node or IVF entry must fit in a 16 KiB
page. HNSW checks maximum-layer adjacency capacity as well as payload size,
so the limit also depends on M. DDL rejects configurations that cannot fit
before publication, including for empty tables. A datatype's maximum dimension
does not guarantee that its paged index can be created.

Vector indexes are important persistent objects, including resident HNSW,
native HNSW and IVF, and every quantized backend. A normal open loads the
persisted structure and trained model and completes committed changes from
WAL; it does not scan the heap to reconstruct a missing or damaged index.
Missing files, invalid identities, checksum failures and maintenance failures
return explicit errors. Storage failures do not select an exact-query fallback.
An index whose durable maintenance boundary is still pending can temporarily
use an exact MVCC heap scan. This narrow fallback does not clear failure fences
or hide corrupt files. LOAD DATA into an indexed vector table uses the same
transactional batch maintenance and recovery journal as INSERT.

Resident structures use immutable snapshot generations and an atomic manifest;
paged structures retain their source page identities and WAL ordering. A
checkpoint must persist required index state before publishing CheckpointEnd
or reclaiming dependent WAL. A committed WAL decision followed by failed index
maintenance is reported as a committed decision with a fail-stopped database,
not as an ordinary successful commit or a successful rollback.

Physical replicas retain committed MVCC decisions while affected vector
searches wait for the source maintenance completion record. Initial structures
are published through bounded WAL image chunks. Backup and restore retain the
index files and their journal dependencies. Explicit DDL reconstruction and
background retraining publish a replacement generation only after its required
state is recoverable; a failed replacement preserves the valid previous graph.

Datatype changes and dimension changes require COPY rewriting and index
reconstruction. Invalid conversions fail atomically, including under IGNORE;
vectors are not repaired by truncating or padding. This development format
rejects older persistent databases; there is no automatic historical migration.

The existing MySQL vector wire type and array text output are retained.
`VECTOR_TO_BINARY` and `VECTOR_FROM_BINARY` expose explicit native payload
I/O. ROW/FULL binlog values use the versioned `WBVEC3` BLOB envelope to
preserve datatype and dimension.

See the [vector function reference](function/vector/README.md).

## Index options

Options follow `USING HNSW` or `USING IVF` in CREATE INDEX, inline CREATE TABLE
indexes, and ALTER TABLE ADD INDEX. Names and enum values are case-insensitive.
Enum values accept bare names or strings; numeric values require unsigned
base-10 integer literals. Unknown, duplicate, misplaced and incompatible
options are errors. Empty or repeated WITH clauses are errors. COMMENT stores
only descriptive text; former parameter assignments in COMMENT are rejected.

| Option | Algorithm | Default / accepted values |
| --- | --- | --- |
| metric | Both | L2 for numeric, HAMMING for BINARY |
| quantization | Both | none; none, sq8, sq4, pq, bq |
| rerank_mult | Both | 4; 1..1024 |
| m | HNSW | 16; 2..1024, subject to page admission |
| ef_construction | HNSW | 200; m..65535 |
| ef_search | HNSW | Optional index query default; 1..1000000 |
| nlist | IVF | 0 (automatic); 0..1048576 |
| nprobe | IVF | Optional index query default; 1..1048576 |
| kmeans_iters | IVF | 15; 1..1000 |
| train_sample | IVF | 256; sample multiplier, 1..65536 |
| pq_m | PQ | ceil(dimension/8); 1..dimension |
| pq_bits | PQ | 8; 4 or 8 |
| pq_train_samples | PQ | 65536; 2^pq_bits..1048576 |
| pq_iterations | PQ | 25; 1..1000 |

IVF build and rerank environment defaults are captured at index creation;
restarting with a different environment does not reinterpret existing indexes.
PQ-only options require `quantization=pq`. PQ uses balanced contiguous
subspaces, so dimension need not be divisible by pq_m.
`SHOW CREATE TABLE` emits the persisted WITH configuration, including resolved
defaults; `CREATE TABLE ... LIKE` preserves it. `INDEX_COMMENT` remains the
descriptive COMMENT text.

```sql
CREATE INDEX pq_search ON embeddings(embedding) USING IVF
    WITH (metric=cosine, nlist=128, quantization=pq,
          pq_m=96, pq_bits=8, rerank_mult=8)
    COMMENT 'Embedding retrieval';
```

## Quantization

SQ8, SQ4, PQ and BQ support FLOAT32, FLOAT16, BFLOAT16 and INT8 with L2,
COSINE and DOT. BINARY supports only quantization=none. Quantization changes
index payloads, not the column datatype, heap values or SQL distance functions.
For paged FLOAT32 HNSW with L2 or COSINE, `quantization=none` preserves
original index vectors and may use auxiliary SQ8 codes or per-dimension scan
codes for graph navigation.
The compact navigation cache keeps the complete rerank pool; final distances
come from the MVCC-visible heap values. Navigation remains approximate and
can change ANN candidate coverage. DOT uses only the scan code, and
unrepresentable probes retain exact navigation. This auxiliary cache does not change the declared persistent
quantization model or the stored column values.

- SQ8 and SQ4 use per-dimension affine calibration over the complete build
  snapshot, with 8-bit or packed 4-bit codes. Updates outside the calibrated
  range use lossless exception records rather than silently clipping values.
- PQ uses shared per-index subspace codebooks and asymmetric query lookup
  tables, without residual coding or OPQ. Empty indexes and indexes with fewer
  than 2^pq_bits rows remain PENDING_TRAINING and execute exact scans until
  sufficient committed data is available.
- BQ uses a shared center, one sign bit per dimension and per-row amplitude
  and norm corrections. L2 and DOT retain amplitude information; they do not
  substitute raw Hamming ordering. COSINE uses stable normalization. This is
  scaled centered BQ. Queries retain their original precision and score the
  reconstructed compressed vectors through asymmetric distance lookup tables.
  It is not equivalent to binarizing both operands and ranking by Hamming
  distance, and has no distribution-independent recall guarantee.

The executor retains a wider candidate pool, checks MVCC and residual filters,
and ranks that pool by original visible heap values. Larger ef, nprobe and
rerank_mult may improve recall at additional cost. Re-ranking cannot recover
neighbors that did not enter the candidate pool. Explicit session rerank
settings override the index default. Search and memory budgets still apply.

Normal compressed nodes retain no full-precision per-row copy. Raw code
lengths are d bytes (SQ8), ceil(d/2) (SQ4), ceil(pq_m*pq_bits/8) (PQ), and
ceil(d/8) (BQ). BQ adds amplitude/norm metadata. The actual index also contains
row identities, graph edges or lists, page overhead, codebooks, and lossless
exceptions. Small datasets and INT8/SQ8 may not become smaller or faster.
For example, a normal 768-dimensional BQ payload has 96 sign bytes,
24 amplitude/correction bytes and a 9-byte record header: 129 bytes before
graph and page overhead. Original heap vectors remain stored separately.

### Interpreting recall

`quantization` selects the persistent compressed representation, not a
guaranteed recall level. The ordinary SQL path searches for candidates,
checks visibility, and ranks them using original heap vectors. Similar final
recall for none, SQ8, SQ4, PQ and BQ can therefore coexist with substantially
different compressed-distance rankings. No strict recall ordering between
these configurations is guaranteed; PQ codebook size/training, scalar ranges,
data distribution and graph coverage all affect the result.

By default, LIMIT 100 with a configured HNSW ef of 128 can explore with
effective ef=200 and retain a rerank pool of 200. A high final recall then
describes that complete retrieval pipeline, including exact scoring of the
200 candidates. It does not describe the compressed top-100 ranking alone.
Original vector reads can dominate latency when they miss the buffer cache.
For 768-dimensional FLOAT32 vectors, scoring 200 candidates consumes about
0.59 MiB of original vector values, before page and row overhead; this is
logical data volume, not a measurement of physical I/O.

Measure compressed-ranking recall, graph candidate coverage and final SQL
recall separately when evaluating quantization. Use the same data snapshot,
queries, ground truth and resolved search settings. For an application-level
comparison, also compare latency, throughput, index size and heap/page reads
at the required recall. `quantization=none` is an uncompressed persistent
representation, but eligible FLOAT32 paths can still use auxiliary SQ8
navigation; it is not a substitute for an exact-scan reference.

Setting `rerank_mult=1` is not a general way to observe pre-rerank rankings:
minimum pool sizes, filters, visibility and backend scoring can retain or
reorder more than k candidates. Final SQL distances continue to use original
visible values. A quantization-only experiment must scan compressed codes
with the same trained model and scoring kernel, independently of graph
traversal and heap reranking.

Quantizer generations are immutable and replaced with their graph and coverage
frontier. Significant scalar exceptions or PQ/BQ update growth request a
rebuild. OPTIMIZE TABLE explicitly reconstructs the index. A failed private
replacement preserves the old valid index and a durable failed-job status.
Failure while modifying the active object fences further service. Native
indexes load their persisted structure on cold open. Models and exceptions share the vector container,
page checksums and recovery lifecycle.

A transient storage fail-stop, such as a full disk, does not create a permanent
vector-corruption fence while snapshots are released. Restore storage capacity
and restart to run WAL recovery. A persistent active-index maintenance failure
requires preserving the failed data directory and restoring a verified backup;
do not remove failure markers or index files to bypass the fence.

## Diagnostics

`SHOW CREATE TABLE` shows the persisted index options. `EXPLAIN` reports the
chosen query path, quantization and effective re-ranking pool. A configured
index can still execute exact scans, for example while PQ is pending training.

```sql
SHOW CREATE TABLE embeddings;

SELECT INDEX_NAME, ALGORITHM, DISTANCE_METRIC, QUANTIZATION, QUANTIZATION_STATE,
       IS_LOADED, RERANK_MULTIPLIER, QUANTIZER_BYTES, COMPRESSED_BYTES,
       QUANTIZATION_EXCEPTIONS, CANDIDATES_RETURNED, HEAP_RERANKS,
       EXACT_FALLBACKS
FROM information_schema.WB_VECTOR_INDEXES
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'embeddings';
```

`QUANTIZATION` and `RERANK_MULT` describe the stored configuration.
`QUANTIZATION_STATE` is `READY` or `PENDING_TRAINING` for a loaded quantized
index; a cold index has `LOADED=0` and no runtime training state. `GENERATION`
identifies the built quantizer snapshot. Model/code bytes and query counters
describe currently loaded accelerators, aggregated across loaded partitions;
they are not durable lifetime totals. Check `LOADED` before interpreting an
empty runtime measurement. The candidate, heap re-ranking, and fallback
counters are collected by quantized accelerators; zero counters on an
unquantized index do not mean it has served no queries. `HEAP_RERANKS` counts
heap scoring work and `EXACT_FALLBACKS` counts recorded exact fallback events;
neither is a recall measurement. Compare results with `NO_VECTOR_INDEX` to
measure recall on the application's actual data and queries.

## Result protocol

Direct VECTOR results use MySQL's native VECTOR wire type and little-endian
FLOAT32 coordinates in both text and binary result protocols. FLOAT16,
BFLOAT16, INT8, and BINARY storage values are exported as their exactly
representable FLOAT32 coordinates; this does not change stored payloads.
Use `VECTOR_TO_STRING(value)` for readable SQL-client output, or
`VECTOR_TO_BINARY(value)` when the native storage payload is required.

## Online index creation

`CREATE INDEX ... USING HNSW` and `USING IVF`, and ALTER statements
that only add indexes, allow concurrent DML by default and with `LOCK=NONE`.
This applies to partition-local graphs, supported vector datatypes,
quantization configurations and partial predicates. A vector column must
still have a fixed dimension and be NOT NULL.

Preparation and publication use short writer barriers. Heap scanning, graph
construction, initial image persistence and most committed-change replay run
outside those barriers. The candidate graph remains private until publication;
queries continue using the existing indexes or a heap scan. Initial images
and subsequent candidate replacements are recoverable, and candidate tails
share the Public catalog transaction's commit decision. A cancelled or failed
build leaves committed source rows intact and removes its private structures.
New cosine-index restrictions are validated against the visible build cohort and committed changes, and become business-write constraints only after publication. The initiating statement waits for publication or reports an error.

`LOCK=SHARED` permits readers and excludes writers throughout construction;
`LOCK=EXCLUSIVE` retains exclusive access. Online construction adds capture
and replay work while a build is active, so reduced writer exclusion does not
guarantee lower total DDL elapsed time. Sustained changes that exceed the
bounded capture or final-tail budget cause the build to fail explicitly.
