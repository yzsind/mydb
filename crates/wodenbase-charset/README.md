# wodenbase-charset

Character-set codecs and MySQL-compatible collation metadata, comparison,
LIKE character matching, weight strings and sort/search keys, independent of
the SQL engine, storage and protocol layers.

The crate owns the existing Unicode 4.0/9.0 primary-weight tables, GB2312 and
single-byte mappings, strict and replacement codecs, borrowed result encoding,
and PAD SPACE primitives. Collation identifiers, aliases, metadata ordering,
compiled-collation restrictions and padding rules remain explicit contracts.
Native mapping and private key corrections are versioned with the database
storage fingerprint. Lookup caches and reusable scratch buffers remain local
to this crate; borrowed and SIMD paths keep common UTF-8 and ASCII work cheap.

Fallible operations return `Error` with an `ErrorKind` and the original message.
The database adapter maps these kinds to its SQL error catalog and constructs
SHOW/INFORMATION_SCHEMA result rows. The crate has no dependency on database
values, SQL conditions, sessions or runtime configuration.

```rust
use std::cmp::Ordering;
use wodenbase_charset::{compare_strings, decode_bytes, encode_string};

let bytes = encode_string("gb2312", "中文").unwrap();
assert_eq!(decode_bytes("gb2312", &bytes).unwrap(), "中文");
assert_eq!(compare_strings("utf8mb4_0900_ai_ci", "É", "e"), Ordering::Equal);
```

Run `cargo nextest run -p wodenbase-charset` from the repository root. SQL,
index, recovery and MySQL wire regressions remain in the database package.
The repository's `scripts/generate_uca4_weights.py`,
`scripts/generate_uca9_weights.py` and `scripts/generate_legacy_general_weights.py`
target the tables in this crate.

The UCA9 script emits a historical bootstrap implementation. Its generated
Rust module needs manual reconciliation with the maintained module's later
runtime extensions before use.

Mainstream codecs use factual MySQL 8.0.46 mappings captured by
`scripts/generate_mainstream_charsets.py`. `src/charset/mainstream-manifest.json`
records exact asset lengths and SHA-256 hashes. GB18030 follows MySQL's
GB18030-2005 repertoire rather than browser GB18030 substitutions. The Chinese
default collations include their pinyin weights and versioned case maps.

Untrusted names/IDs must use fallible resolution or `try_compare_strings`,
`try_collation_key`, and `try_collation_key_by_id`. The infallible execution
helpers require previously validated, implemented collations and never select
the default after an invalid lookup. SQL validation belongs at statement and
catalog boundaries. `None` for a result charset explicitly disables conversion;
an invalid name is not equivalent to `None`.

Comparison keys are private, versioned data; `WEIGHT_STRING` remains the public
MySQL weight representation. latin1 private keys escape the `0xff` weight to
separate representable characters from out-of-repertoire Unicode operands.
PAD SPACE sort keys encode a virtual space terminator and directed space runs;
short values are not padded to the column's maximum length. Substring-search
keys retain raw character weights and intentionally omit that order encoding.
Thread-local key workspace supports reentry and retains at most 64 KiB.

`examples/mainstream_bench.rs` measures warmed throughput, allocations and bytes
allocated independently; it does not change the workspace compilation profile.
