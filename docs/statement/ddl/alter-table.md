# `ALTER TABLE`

## Description

Modifies table structure, constraints, indexes, partitions, and table options.

## Syntax

```ebnf
<alter-table> ::= 'ALTER TABLE' <qualified-name>
                  <alter-action> { ',' <alter-action> }
<alter-action> ::= 'ADD' [ 'COLUMN' ] <column-definition>
                   | 'DROP' [ 'COLUMN' ] <identifier>
                   | 'MODIFY' [ 'COLUMN' ] <column-definition>
                   | 'CHANGE' [ 'COLUMN' ] <identifier> <column-definition>
                   | 'RENAME COLUMN' <identifier> 'TO' <identifier>
                   | 'ADD' <table-constraint-or-index>
                   | 'DROP' ( 'PRIMARY KEY' | 'INDEX' <identifier>
                              | 'FOREIGN KEY' <identifier>
                              | 'CHECK' <identifier> )
                   | 'RENAME' [ 'TO' | 'AS' ] <qualified-name>
                   | <partition-action>
                   | <table-option>
```

## Behavior and Limitations

- `FORCE` performs a physical rebuild through the COPY generation pipeline. It preserves the logical definition and data; unsupported storage/lock combinations fail explicitly.
- Supported actions are strictly validated by the executor; unknown actions return 1235/1064 and are never silently dropped.
- Online DDL uses jobs to manage progress; COPY uses a shadow generation, and online index builds retain the heap while building private trees or ANN graphs. Progress can be monitored through information_schema.WB_DDL_JOBS.
- `ADD INDEX` and `ADD UNIQUE INDEX` support a trailing `WHERE <expr>` for [partial membership](../../partial-indexes.md), including the supported special-index families. The index method still determines online/locking support. Renaming a predicate column rewrites its references; drop dependent indexes before dropping that column.
- `ADD PRIMARY KEY` supports DML during the build phase by default and also accepts `ALGORITHM=INPLACE, LOCK=NONE`; prepare and publish use brief writer barriers that allow readers. It can be built together with regular and unique BTREE indexes, all published together once every validation passes.
- `ADD PRIMARY KEY`, `ADD UNIQUE INDEX`, and `ADD INDEX` accept `GLOBAL` after the key list on a persistent partitioned table. A two-action `DROP INDEX ..., ADD INDEX ... GLOBAL` (or `LOCAL`) can replace the scope atomically. `DROP PRIMARY KEY, ADD PRIMARY KEY (...) GLOBAL` follows the same rule. The old index and its constraints apply until the replacement is published. [Global index maintenance](create-index.md#behavior-and-limitations)
- Tables with global indexes support metadata-only `ADD COLUMN`, including `FIRST`/`AFTER`, constant defaults and nullable columns. Column defaults, visibility, comments, ordering and table metadata can change without rebuilding existing global keys or member bindings. An ADD requiring a physical rewrite, such as a generated column or `ALGORITHM=COPY`, builds private heap and global-index generations and publishes them together.
- A full table copy for `MODIFY COLUMN`, `CHANGE COLUMN`, or `CONVERT TO CHARACTER SET` builds new global index generations from the converted rows. With `LOCK=NONE`, concurrent changes are replayed before the new heaps, member bindings, and index generations publish together. A duplicate introduced by a type or collation conversion aborts the ALTER with error 1062.
- `REPAIR TABLE` on a partitioned table rebuilds each global B-tree online from the heap and replaces its physical generation while retaining its index identity. Each tree is published after it passes validation. A damaged global unique index can prevent writes to the affected table until its replacement is published. `CHECK TABLE` verifies the rebuilt trees.
- Reorganization, repartitioning, and partition rebuilds publish new global member bindings with their heap leaves. `EXCHANGE PARTITION` checks equivalent standalone indexes and global uniqueness. `REMOVE PARTITIONING` publishes a single heap with ordinary primary and secondary indexes. These operations support `LOCK=NONE` for eligible index definitions.
- While the primary key is being built, the old table constraints remain in effect; on successful publication, the primary key and NOT NULL take effect together. If NULLs remain at the end, 1138 is returned; duplicate keys return 1062; on failure, already committed DML and the old definition are preserved, NULLs are not converted to default values, and the behavior is unaffected by non-strict SQL mode.
- Supported index-only BTREE/FULLTEXT/SPATIAL/HNSW/IVF additions accept `LOCK=NONE`, including atomic mixed-index batches. Vector construction, initial image logging and model training run outside writer exclusion; only bounded catch-up and publication remain inside. `LOCK=SHARED/EXCLUSIVE` preserves the requested blocking behavior. Primary-key replacements and compound rewrites use the [online COPY path](../../online-column-type-change.md); explicit algorithms that cannot execute the complete plan return 1846. Additive index/primary-key publication preserves older snapshots through snapshot-specific optimizer facts; physical generation changes may still return 1412 to an older snapshot.
- In strict mode, encoding-compatible NOT NULL, same-width/scale DECIMAL precision, numeric signed-to-unsigned domain narrowing, and VARBINARY/TEXT/BLOB limit validation support `LOCK=NONE` without rebuilding the heap. Integer signedness changes still require COPY because the physical encoding changes. VARCHAR shrink remains COPY because trailing-space trimming can change stored values.
- Compound ALTER supports column changes, defaults, visibility, comments, table/storage options, AUTO_INCREMENT, index changes, CHECK/FK changes, table renaming and partition operations in one atomic plan. Existing metadata/index/constraint fast paths are retained; other valid combinations use private-generation COPY with DEFAULT or COPY and accept LOCK=NONE.
- Clause order is retained for row conversions, defaults and partition operations. A preceding DROP/TRUNCATE discards rows using their actual leaf membership before a later conversion, including rows installed by an earlier WITHOUT VALIDATION exchange. Partition-key conversions recompute routing. Defaults assigned when a column is added remain the backfill value if a later clause changes its default.
- EXCHANGE can be composed with other actions and repeated with multiple standalone tables. All participating row streams are captured and replayed at a common snapshot; new generations, names, FK references, trigger ownership and counters share one commit. WITH VALIDATION checks the partition at the exchange stage; WITHOUT VALIDATION preserves the selected partition attachment until a later repartition/rebuild.
- Physical COPY can rename FK columns and tables while updating dependent definitions in the same dictionary transaction. Existing FK type compatibility and partition/FK restrictions still apply; incompatible standalone EXCHANGE definitions remain errors.
- An unqualified `RENAME TO` destination inherits the source table's schema, including for temporary tables. Permissions and metadata locks use that same destination.
- CREATE, LIKE, ALTER and RENAME enforce the same 64-character identifier and 1017-live-column limits; dropped column tombstones do not count toward the live-column limit.
- Multiple actions form the atomic intent of a single DDL statement; on failure, no half-completed new schema is exposed.
- Explicit ALGORITHM and LOCK requests are validated against the actual execution capability; unsupported combinations fail before mutation.

## Actions and Requested Algorithms

Column add/modify/change accepts FIRST or AFTER column where valid. Index actions include ADD/DROP/RENAME INDEX, visibility changes and primary-key changes. Constraint actions include CHECK enforcement and FOREIGN KEY replacement. Partition actions include supported ADD/DROP/TRUNCATE/REORGANIZE/EXCHANGE/maintenance forms. FORCE rebuilds through COPY. ALGORITHM and LOCK are comma-separated ALTER options, not unvalidated hints. [RLS enable/disable](../security/alter-row-security.md) is a separate whole-statement extension.

| Action family | Nonblocking write capability |
| --- | --- |
| Add ordinary/unique BTREE indexes, including supported ADD PRIMARY KEY batches | Online INPLACE; LOCK=NONE allowed during build, brief writer barriers at prepare/publication |
| Supported CHECK/FK validation and eligible metadata changes in the same ALTER | Online validation under a pinned snapshot with concurrent write replay |
| Supported encoding-compatible column domain checks | Validation without heap rebuild; restrictions in the behavior section apply |
| Supported AUTO_INCREMENT additions, primary-key replacements and column COPY rewrites | Online COPY accepts LOCK=NONE within its documented scope; unsupported combinations fail explicitly |
| Index-only FULLTEXT, SPATIAL, HNSW and IVF additions, including supported mixed-index batches | Online INPLACE; LOCK=NONE allows writes during private construction; brief writer barriers at prepare/publication |
| Supported partition REBUILD, OPTIMIZE, REPAIR, TRUNCATE and row-moving reorganizations with BTREE, FULLTEXT, vector or SPATIAL indexes | DEFAULT / LOCK=NONE admits writes during private preparation; prepare/publication uses exclusive barriers. TRUNCATE removes all rows in the selected leaves at publication, including concurrent commits; writes to retained leaves survive |
| EXCHANGE with supported BTREE/FULLTEXT/SPATIAL indexes | DEFAULT / LOCK=NONE permits both participants to write during snapshot preparation; changed inputs retry before atomic dual-table publication. Unsupported physical ownership transfers fail explicitly |
| CHECK PARTITION with supported BTREE, FULLTEXT, SPATIAL indexes and ANN row registries | DEFAULT / LOCK=NONE compares snapshot-visible heap rows and physical entries outside writer exclusion, retries changed inputs, and publishes check status behind a short barrier. Sustained changes return a clear retry error |
| ANALYZE PARTITION | DEFAULT / LOCK=NONE permits concurrent writes under a pinned statistics snapshot; aligned global deltas refresh the population baseline without combining leaf counts from different snapshots; busy scans retain their baseline and live deltas |
| Column COPY combined with FULLTEXT/SPATIAL/HNSW/IVF additions | Supported private-generation COPY plans accept LOCK=NONE, including partitioned FULLTEXT; the complete action list is validated before mutation |
| Mixed column/index/constraint/options/rename/partition actions | Atomic private-generation COPY; DEFAULT and COPY permit concurrent reads/writes with LOCK=NONE; explicit SHARED/EXCLUSIVE retains its blocking contract |
| Requested SHARED / EXCLUSIVE | Requests the corresponding blocking behavior, even when an online path exists |

INSTANT is only available for implemented metadata actions; it is not a synonym for forcing a physical rewrite to be fast. Unknown actions/options, invalid dependencies and incompatible algorithm requests fail explicitly. [DDL compatibility](../../mysql80-compatibility.md#table-ddl) lists concrete supported online column and partition forms.

## Privileges, Transactions, and Dependencies

Requires ALTER on the table. Foreign-key addition also requires REFERENCES; RENAME uses DROP on source and CREATE+INSERT on destination in addition to ALTER. The ordinary persistent ALTER is an implicit-commit boundary. All actions are checked before choosing an atomic publication path; an error does not establish that earlier user DML remains pending.

DDL can wait for long transactions at preparation or publication even with LOCK=NONE. Online partition operations admit new reads and writes while waiting for a long-lived metadata lock holder to finish. Track supported jobs through information_schema.WB_DDL_JOBS and CANCEL DDL JOB. A cancellation accepted before finalization prevents publication; poll the job for its terminal result. Snapshot readers can receive 1412 after physical generation replacement and must reopen their transaction. See [limits](../../limits.md) for naming/enforcement boundaries.

## Examples

```sql
ALTER TABLE customer ADD COLUMN last_seen_at TIMESTAMP NULL;
ALTER TABLE orders ADD INDEX idx_orders_customer_created (customer_id, created_at);
ALTER TABLE sales DROP PARTITION p2024;
CREATE TABLE customer_without_pk(id BIGINT NOT NULL);
ALTER TABLE customer_without_pk ADD PRIMARY KEY(id), ALGORITHM=INPLACE, LOCK=NONE;
```

## See Also

- [DDL category index](README.md)
- [Syntax notation](../syntax-conventions.md)
- [SHOW CREATE TABLE](../metadata/show-create-table.md)
