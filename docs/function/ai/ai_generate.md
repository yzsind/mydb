# `AI_GENERATE`

## Description

Calls a configured model with prompt or JSON text-message array. Returns UTF-8 generated text.

## Syntax

```sql
AI_GENERATE(model, input [, options])
```

## Arguments and Errors

`model` is a SQL expression that returns the name of a registered model.
`options` is a JSON object or JSON text; omitted or SQL NULL options use defaults.
SQL NULL input makes no HTTP request after non-NULL model resolution and authorization.
Invalid inputs, unsupported capabilities, provider failures, and budget violations
are errors. DETAIL functions alone accept explicit `on_error='return'` for
convertible call errors. Query-level errors and access denials remain SQL errors.

Model capabilities, credentials, transport, retry, cancellation, and
transaction behavior are defined in [LLM and Embedding Calls](../../ai.md).

## Example

The example requires the local models created in the setup guide.

```sql
SELECT AI_GENERATE('test.local_chat', 'Summarize MVCC.');
```

## Parameter and execution reference

Requires AI_USE on the selected model as well as any table/column SELECT
permissions used to obtain input.

A SQL string is a prompt, even if it happens to contain JSON text. A native JSON array is a message history with system/user/assistant text messages and at least one user message. Use JSON_ARRAY/JSON_OBJECT or an explicit JSON conversion to construct it.

Omitted or SQL NULL options means defaults; a native JSON null option is invalid. See [call options](../../ai.md#calling-functions) for temperature, token limits, timeout, retry and structured-output capability checks. Unknown/conflicting options are errors.

Use this function in queries, assignments, and DML, including inside explicit
transactions. Rollback does not undo provider work or charges. See
[execution boundaries](../../ai.md#execution-boundaries) for details.
