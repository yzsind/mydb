# `JSON_QUOTE`

## Description

Quotes and escapes a string as a JSON string literal.

## Syntax

```sql
JSON_QUOTE(str)
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `str` | Yes | String | Content to quote and escape |

## Return Value

Returns text containing a quoted and escaped JSON string literal. The input is string content, not a JSON document to parse; SQL NULL returns SQL NULL.

The result is a character string, not a JSON-typed value. CTAS therefore creates
a character column, and passing the result to JSON_ARRAY quotes that text as a
string instead of embedding it as a JSON scalar.

## Examples

```sql
SELECT JSON_QUOTE('wodenbase');
```

Result: "wodenbase"

## Notes

- This function does not parse the input as JSON or accept a JSON path; even text that is not a valid JSON document can be quoted.

## Related Functions

[`JSON_ARRAY`](json_array.md), [`JSON_OBJECT`](json_object.md), [`JSON_UNQUOTE`](json_unquote.md).
