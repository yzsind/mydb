# `REGEXP_SUBSTR`

## Description

Returns the substring matched by a regular expression.

## Syntax

```sql
REGEXP_SUBSTR(expr, pat [, pos [, occurrence [, match_type]]])
```

## Parameters

| Parameter | Required | Accepted Types | Description |
| --- | --- | --- | --- |
| `expr` | Yes | String | The source text |
| `pat` | Yes | Regular expression | The pattern to match |
| `pos` | No | Positive integer | The starting position |
| `occurrence` | No | Positive integer | Which occurrence of the match |
| `match_type` | No | Flag string | The match mode |

## Return Value

Returns the matched text. No match or SQL NULL input returns SQL NULL.

## Examples

```sql
SELECT REGEXP_SUBSTR('wodenbase', 'd.');
```

Result: de

## Notes

Malformed non-NULL patterns are validated even when the subject is NULL.
A NULL pattern or explicit NULL match_type returns NULL. Validation follows
value evaluation: an unexecuted CASE branch or an empty input does not execute
the regular-expression search. Other optional NULL arguments retain their
function-specific validation order.



- Text operands use character positions and the resolved collation. When all string operands are binary, matching, positions, and results preserve bytes; mixing binary and text operands returns error 3995. Unsupported pattern backreferences return an explicit error.

- Defaults, flag precedence, supported pattern constructs and SQL escaping are described in [regular expression rules](README.md#regular-expression-rules). Invalid positions, flags or patterns raise SQL errors.

## Related Functions

[`REPLACE`](replace.md), [`REGEXP_REPLACE`](regexp_replace.md), [`REGEXP_INSTR`](regexp_instr.md), [`REGEXP_LIKE`](regexp_like.md).
