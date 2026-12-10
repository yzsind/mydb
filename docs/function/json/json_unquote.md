# `JSON_UNQUOTE`

## Description

Removes JSON string quoting and processes escape sequences.

## Syntax

```sql
JSON_UNQUOTE(json_doc)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `json_doc` | Yes | JSON document or valid JSON text | The json document to process |

## Return Value

Returns `utf8mb4` text with the `utf8mb4_bin` collation after decoding a JSON string value and its escapes, independently of the argument's or session's character set and collation. Non-string JSON values retain their textual representation; ordinary unquoted text is preserved. SQL NULL returns NULL. Invalid quoted JSON string text raises an error.

## Examples

```sql
SELECT JSON_UNQUOTE('"wodenbase"');
```

Result: wodenbase

## Notes

- See [JSON values and paths](README.md#json-values-and-paths) for conversion, path support and invalid-input diagnostics.
- The result has coercibility 4. Comparisons are case- and accent-sensitive unless collation aggregation selects a stronger operand or an explicit `COLLATE` overrides the result. The equivalent `->>` operator has the same result character set and collation, including in derived tables and prepared statements.

## Related Functions

[`JSON_ARRAY`](json_array.md), [`JSON_OBJECT`](json_object.md), [`JSON_QUOTE`](json_quote.md).
