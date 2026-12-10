# Character sets and collations

wodenbase keeps character values as UTF-8 internally. A declared character set
controls accepted input, representability, byte-oriented functions and protocol
encoding. A collation controls equality, ordering and index keys. Binary columns
retain octets and do not acquire text conversion or case folding.

## Mainstream support

| Character set | Main collations | Behavior |
| --- | --- | --- |
| `utf8mb4` | `utf8mb4_0900_ai_ci`, `utf8mb4_0900_bin`, `utf8mb4_general_ci`, `utf8mb4_unicode_ci`, `utf8mb4_bin` | Supplementary Unicode characters are supported. The 0900 collations use NO PAD; legacy collations use PAD SPACE. |
| `utf8mb3` (`utf8`) | `utf8mb3_general_ci`, `utf8mb3_unicode_ci`, `utf8mb3_bin` | BMP repertoire only; supplementary characters are rejected by strict conversion. |
| `ascii` | `ascii_general_ci`, `ascii_bin` | Seven-bit repertoire. |
| `latin1` | `latin1_swedish_ci`, `latin1_bin`, `latin1_german1_ci`, `latin1_danish_ci`, `latin1_german2_ci`, `latin1_general_ci`, `latin1_spanish_ci` | MySQL latin1 mappings, including the euro sign at byte `80`; binary ordering uses latin1 codes. |
| `gbk` | `gbk_chinese_ci`, `gbk_bin` | Exact MySQL GBK repertoire; the default collation supplies Chinese weights. |
| `gb18030` | `gb18030_chinese_ci`, `gb18030_bin` | MySQL 8.0.46 GB18030-2005 mappings, supplementary characters and default Chinese pinyin weights. |

`SET NAMES gbk` and `SET NAMES gb18030` select the corresponding default Chinese
collation. Explicit conversions and introducers select the same defaults.

```sql
CREATE TABLE names (
  id INT PRIMARY KEY,
  name VARCHAR(80),
  KEY by_name (name)
) DEFAULT CHARACTER SET gb18030;

SELECT HEX(CONVERT('中文' USING gbk)); -- D6D0CEC4
SELECT HEX(CONVERT(_gb18030 0xA3A0 USING utf8mb4)); -- EE97A5 (U+E5E5)
SELECT _latin1 0x80 COLLATE latin1_bin < _latin1 0xC0; -- 1
```

GBK cannot encode the euro sign, even though some browser GBK decoders accept
single byte `80` for it. GB18030 encodes the euro sign as `A2E3`; standalone `80`
is invalid in both Chinese character sets. Structurally valid codes without a
Unicode mapping convert to `?` in introducer expressions; strict Unicode-backed
column assignment rejects unmapped codes. Use binary columns to retain arbitrary
octets. Explicit conversion of an
unrepresentable character uses the target encoding of `?`; strict assignment
validates the destination column and reports invalid character data.

`UPPER` and `LOWER` use the source character set's case mappings. For example,
latin1 `µ` stays unchanged under `UPPER`, and GBK `é` stays unchanged because its
uppercase form is outside that charset's repertoire. GB18030 can represent and
return the uppercase form. Binary values retain their bytes.

## Comparison and conversion boundaries

Comparisons, grouping, distinct values, joins, window ordering, unique constraints
and indexes use the resolved expression collation. PAD SPACE compares a shorter
weight stream as if followed by ordinary spaces, so a control suffix can sort
before an empty suffix. It does not make LIKE discard pattern spaces.
LIKE uses conservative collation-order prefix bounds for indexes and Zone Maps;
query bounds cannot be persisted as data keys. LIKE matches characters, so a
collation expansion does not turn one character into several pattern characters.

`character_set_client`, `character_set_connection` and `character_set_results`
serve different purposes. `SET NAMES` updates them together; setting
`character_set_results=NULL` disables result conversion. Text and prepared
protocol results use the selected result encoding and corresponding metadata.
BLOB columns remain binary. Prepared BLOB bindings retain byte-valued results;
`CHARSET` and `COLLATION` report their connection metadata. MySQL's `UPPER` and
`LOWER` nevertheless apply the connection character set's case mapping to these
bindings. This does not case-fold binary columns or explicit binary casts.
For raw bindings, UTF-8 case mapping stops at the first invalid unit (including
a supplementary scalar under utf8mb3); legacy case routines retain invalid
native units' octets.

`SHOW CHARACTER SET` lists registered encodings. `SHOW COLLATION` also lists
recognized rules that are not implemented; those have an empty `Compiled`
field. Registration does not authorize approximate comparisons. Unsupported
0900 accent-sensitive or language-tailored rules, UCA 5.2 rules and
`latin1_general_cs` return an explicit not-supported error.

## Storage compatibility

Collation keys affect indexes, summaries and physical replication. Correcting a
persisted key's semantics changes the storage compatibility fingerprint. Older
development data directories must be recreated and reimported from logical data;
they are rejected before recovery rather than read under changed ordering.
Physical backups and replicas must use matching format semantics.
