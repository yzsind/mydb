# wodenbase-geo

Geometry types, WKB/WKT/GeoJSON codecs, spatial algorithms, MBR/topological
predicates and MySQL-compatible SRS metadata, independent of the SQL engine
and storage layer.

The maintained codecs and algorithms retain their existing geometry domains,
empty-shape behavior, validation, nesting limits, endianness and coordinate
formatting. The immutable 5,152-row SRS seed is owned by this crate. Its parser
returns definitions to the caller and creates no global cache or worker.

Internal geometry codecs accept an axis-swap callback. The database adapter
resolves it through its existing admitted SRS cache, preserving the distinction
between SRS-defined algorithm axes and longitude/latitude storage bytes.
`CodecError::Context` returns the caller's lookup/admission failure intact.
Malformed geometry is rejected before the reader invokes that callback.

The database retains SQL value conversion, SQL conditions, NULL/arity rules,
column/SRID constraints and the process-wide registry cache. It reserves
`SRS_REGISTRY_RESERVATION_BYTES` before decoding the SRS seed and retains that
reservation with the cache. Standalone callers own admission and the lifetime
of the returned definitions.

```rust
use wodenbase_geo::{parse_wkt, read_wkb, write_wkb};

let point = parse_wkt("POINT(3 4)").unwrap();
assert_eq!(read_wkb(&write_wkb(&point)).unwrap(), point);
```

Run `cargo nextest run -p wodenbase-geo` from the repository root. SQL,
spatial-index, memory-governor and recovery tests remain in `wodenbase`.
