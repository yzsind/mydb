# `LOWER`

## Description

Converts a string to lowercase.

## Syntax

```sql
LOWER(str)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `str` | Yes | String | Source string; numeric scalar input is converted to text where accepted. |

## Return Value

Returns lowercase text using the source character set's case mapping. Unicode text uses simple character mappings; latin1, ASCII, GBK and GB18030 retain their own case tables. Binary input has no character-case conversion. SQL NULL returns NULL.

## Examples

```sql
SELECT LOWER('Wodenbase');
```

Result: wodenbase

## Notes

- See [text and binary semantics](README.md#text-and-binary-semantics) for encoding, indexing and result-size limits.

## Related Functions

- [`LCASE`](lcase.md): alias of this function.
