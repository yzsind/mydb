# wodenbase-charset

Character-set codecs and MySQL-compatible collation metadata, comparison,
LIKE character matching, weight strings and sort/search keys, independent of
the SQL engine, storage and protocol layers.

The crate owns the existing Unicode 4.0/9.0 primary-weight tables, GB2312 and
single-byte mappings, strict and replacement codecs, borrowed result encoding,
and PAD SPACE primitives. Collation identifiers, aliases, metadata ordering,
compiled-collation restrictions, padding rules and key bytes retain their
existing semantics. Lookup caches and reusable scratch buffers remain local
to this crate; the borrowed and SIMD paths retain their original implementations.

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
