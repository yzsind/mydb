# `VERSION`

## Description

Returns the server compatibility version string.

## Syntax

```sql
VERSION()
```

## Parameters

This function takes no arguments.

## Return Value

Returns a string containing the MySQL compatibility version, the wodenbase product version, and the compilation date, in the format
`8.0.46-wodenbase-<product version>-<YYYYMMDD>`. The compilation date is the build machine's local date, embedded at compile time.

## Examples

```sql
SELECT VERSION();
```

For example, a source build of product version 1.0.9 compiled on December 10,
2026 reports `8.0.46-wodenbase-1.0.9-20261210`. `@@version` and the protocol handshake use the same string.

## Notes

- The version string of a given build artifact stays constant; it does not change with server startup or query date.
- Argument-count errors and invalid argument types are SQL errors; consult the function-specific rules above.

## Related Functions

[`VERSION_MAJOR`](version_major.md), [`VERSION_MINOR`](version_minor.md), [`VERSION_PATCH`](version_patch.md), [`ICU_VERSION`](icu_version.md).
