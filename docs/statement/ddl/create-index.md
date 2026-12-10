# `CREATE INDEX`

## Description

Creates the supported forms of regular, unique, full-text, spatial, functional, covering, or vector indexes on an existing table.

## Syntax

```ebnf
<create-index> ::= 'CREATE'
                   [ 'UNIQUE' | 'FULLTEXT' | 'SPATIAL' ]
                   'INDEX' <identifier>
                   [ 'USING' ( 'BTREE' | 'HASH' ) ]
                   'ON' <qualified-name>
                   '(' <index-key> { ',' <index-key> } ')'
                   [ 'GLOBAL' | 'LOCAL' ]
                   [ 'INCLUDE' '(' <identifier-list> ')' ]
                   [ 'USING' ( 'BTREE' | 'HASH' | 'HNSW' | 'IVF' ) ]
                   [ 'WITH' '(' <name> '=' <value> { ',' <name> '=' <value> } ')' ]
                   { <index-option> }
                   [ 'VISIBLE' | 'INVISIBLE' ]
                   [ 'ALGORITHM' [ '=' ] ( 'DEFAULT' | 'INPLACE' ) ]
                   [ 'LOCK' [ '=' ] ( 'DEFAULT' | 'NONE' | 'SHARED' | 'EXCLUSIVE' ) ]
                   [ 'WHERE' <expr> ]
```

## Behavior and Limitations

- `WHERE` creates a [partial index](../../partial-indexes.md): only rows whose predicate is TRUE are stored. UNIQUE applies within that membership. Primary keys and foreign-key supporting indexes must remain complete; query hints cannot bypass the membership proof.
- Vector indexes use `CREATE INDEX name ON table_name(vector_column) USING HNSW` or `USING IVF`; metric, build/search parameters, and quantization use `WITH (...)`, immediately after `USING`. The same options apply to inline `CREATE TABLE` indexes and `ALTER TABLE ... ADD INDEX`. COMMENT is descriptive text. See [vector indexes](../../vector-indexes.md).
- Regular/unique indexes are persisted as B-trees. USING HASH is normalized to BTREE without a warning, matching the native single-engine compatibility behavior; it does not create a hash access structure.
- `LOCAL` explicitly selects the default index scope. On a partitioned table, each physical leaf has its own local index. `GLOBAL` creates one BTREE across all leaves of a persistent partitioned table.
- A global `UNIQUE` index checks keys across all partitions and can omit the partitioning columns. Inline `PRIMARY KEY (...) GLOBAL` applies the same rule to primary keys. Local unique keys still require the columns used by the partitioning function.
- `GLOBAL` works with the online index builder. Partition reorganization builds entries for replacement leaves and publishes their member bindings with the new layout. `REMOVE PARTITIONING` converts all global indexes to ordinary single-table indexes in the same publication. A two-action `ALTER TABLE` can drop an index and add its replacement with the other scope.
- A new global B-tree generation is logged as bounded private image slices before its logical changes and catalog publication. Native replicas assemble the image on a background worker and wait for the finished file before taking the catalog publication lock. Catalog publication reads only bounded index metadata. Both peers must use the matching physical formats in the [current format registry](../../storage-format-versions.md); an older WAL format with global-index support is not sufficient.
- `EXCHANGE PARTITION` matches each global index to an equivalent ordinary index on the standalone table. The incoming partition is checked against the retained members for global uniqueness. `WITHOUT VALIDATION` skips routing validation only. For BTREE participants, publication can replay a bounded set of captured changes on both sides. A changed validation snapshot or a larger tail can cause preparation to retry.
- `TRUNCATE TABLE` publishes empty index files alongside new heaps. `RENAME INDEX`, `DROP INDEX`, `DROP PRIMARY KEY`, and visibility changes are available independently.
- `DROP PARTITION` and `TRUNCATE PARTITION` remove retired members from queries and unique checks at publication. Background cleanup scans index pages in batches to remove retired entries. The scan can reach the entire tree even when the retired partition contains few rows. A retired member's keys can be reused before cleanup completes.
- `SHOW CREATE TABLE` includes `GLOBAL`, and `SHOW INDEX` and `information_schema.STATISTICS` retain the standard `BTREE` method. `information_schema.WB_INDEXES` reports one row per index with its scope, file generation, publication state, member counts, and pending cleanup jobs.
- `EXPLAIN` identifies global access and the effective partition count. Equality, `IN`, and range predicates use one tree. Covering scans read all-visible leaf entries directly and consult the owning heap when visibility or values require it. Index Merge combines local and global results by full row address and can spill sorted address sets. Index nested-loop joins can probe a global index. Eligible range scans can divide the global tree into parallel leaf ranges and collect them in forward or reverse index order.
- FULLTEXT, SPATIAL, and HNSW/IVF only accept the column types and options implemented by their respective modules.
- BTREE, FULLTEXT, SPATIAL, HNSW and IVF indexes are built online by default; setting `WB_DDL_ASYNC` is not required. Prepare and publish briefly exclude writers while allowing readers; `INSERT`, `UPDATE`, and `DELETE` are allowed during scanning, bulk construction and main catch-up. Vector graphs and their initial durable images are built privately outside writer exclusion, including partitioned, typed, quantized and partial forms.
- `CREATE INDEX ... ALGORITHM=INPLACE LOCK=NONE` explicitly selects the online build; `LOCK=SHARED/EXCLUSIVE` selects a blocking build. `ALGORITHM=INSTANT/COPY` returns 1846 on CREATE INDEX — use ALTER TABLE for COPY.
- Index-only `ALTER TABLE ... ADD INDEX` uses the same path, including atomic batches across the supported index families and primary keys. `LOCK=NONE` allows DML during the build; SHARED allows readers and blocks writers, and EXCLUSIVE excludes both. Mixed physical/column actions require a separately supported atomic plan.
- The statement returns success only after waiting for the full index publication. A unique index does not prematurely enforce the new constraint on concurrent DML before publication; if duplicate values are found during validation, the creation fails while already committed business writes are preserved. Nullable unique keys allow multiple `NULL`s.
- Incremental logs count toward the memory budget. Physical key capture has a 64 MiB limit per index; vector graphs have additional governed committed-change capture. Exceeding a capture or final-tail budget aborts the candidate build. Long transactions may delay preparation, publication or failure cleanup.
- Online builds expose cancellable job IDs in `information_schema.WB_DDL_JOBS`; terminal results remain in bounded in-memory history. Catch-up fails explicitly if its bounded publication attempts cannot converge.
- Index definitions, statistics, and visibility enter the catalog; optimizer hints can explicitly select or exclude indexes.

## Index Keys and Options

```ebnf
<index-key-list> ::= <index-key> { ',' <index-key> }
<index-key> ::= <identifier> [ '(' <unsigned-integer> ')' ] [ 'ASC' | 'DESC' ]
              | '(' <expr> ')' [ 'ASC' | 'DESC' ]
<index-option> ::= 'COMMENT' <string-literal>
                 | 'KEY_BLOCK_SIZE' [ '=' ] <unsigned-integer>
                 | 'WITH PARSER' <identifier>
                 | 'VISIBLE' | 'INVISIBLE'
<index-definition> ::= [ 'UNIQUE' | 'FULLTEXT' | 'SPATIAL' ]
                       ( 'INDEX' | 'KEY' ) [ <identifier> ]
                       '(' <index-key-list> ')' [ 'GLOBAL' | 'LOCAL' ] { <index-option> }
                       [ 'WHERE' <expr> ]
```

These are shared structural forms; options remain method/type-specific. Prefix lengths apply only to eligible keys and cannot exceed the column's key domain. Functional keys use an extra expression-parenthesis pair. Multi-valued CAST(... AS ... ARRAY) keys have their own type/access constraints. INCLUDE stores supported non-key payload for covering access, not a second uniqueness key. WITH PARSER does not load arbitrary plugin code.

BTREE supports ordinary/unique keys. FULLTEXT uses supported text columns, SPATIAL uses supported geometry forms, and HNSW/IVF use vector columns and method-specific WITH parameters. See [vector index parameters](../../vector-indexes.md) and [index compatibility](../../mysql80-compatibility.md#index-types). SHOW INDEX reports normalized method, prefix/expression and visibility metadata.

## Privileges, Transactions, and Dependencies

Requires INDEX on the target; CREATE INDEX is a DDL implicit-commit boundary. Primary/unique validation, temporary-table rules and foreign-key index dependencies still apply. Unknown index methods/options fail. Hash spelling is a B-tree compatibility alias, not a new physical algorithm. Query FORCE INDEX does not override semantic exclusions such as time-zone-sensitive functional key access.

Cancellation or unique validation failure discards the candidate index, not concurrent business transactions already committed during the build. Build files and existing generations coexist temporarily; budget disk space and inspect the job's error before retrying.

## Examples

```sql
CREATE INDEX idx_order_customer ON orders (customer_id, created_at DESC);
CREATE INDEX idx_order_created ON orders (created_at) ALGORITHM=INPLACE LOCK=NONE;
CREATE UNIQUE INDEX uk_customer_email ON customer (email);
CREATE INDEX idx_payload_cover ON event (kind) INCLUDE (created_at, payload);
CREATE INDEX idx_ready_job ON jobs (created_at) WHERE state = 'ready';
CREATE UNIQUE INDEX uq_external ON partitioned_orders (external_id) GLOBAL
    ALGORITHM=INPLACE LOCK=NONE;
```

## See Also

- [DDL category index](README.md)
- [Syntax notation](../syntax-conventions.md)
- [SHOW CREATE TABLE](../metadata/show-create-table.md)
- [Storage format versions](../../storage-format-versions.md)
