# `AI_EMBED`

## Description

Calls a configured model with one nonempty text string, or an image URL/binary input with `type=image`. Returns a native FLOAT32 VECTOR of the model-configured dimension.

The `mysql` command-line client displays native VECTOR payloads as hex. Run
`SET SESSION vector_result_format = 'TEXT'` once per connection to display
coordinate lists for text-protocol queries, or wrap an individual result in
`VECTOR_TO_STRING`. The default `NATIVE` format and prepared-statement binary
results use the native VECTOR wire type.

## Syntax

```sql
AI_EMBED(model, input [, options])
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
SELECT VECTOR_DIM(AI_EMBED('test.local_embed', 'Database transactions'));

SET SESSION vector_result_format = 'TEXT';
SELECT AI_EMBED('test.local_embed', 'Database transactions') AS embedding;
```

## Parameter and execution reference

Requires AI_USE on the selected model as well as any table/column SELECT
permissions used to obtain input.

AI_EMBED accepts one nonempty SQL text by default. With `options.type=image`, an image-capable model accepts an HTTP/HTTPS image URL or binary image data (BLOB, binary binding, or FROM_BASE64). AI_EMBED_DETAIL also accepts a nonempty native JSON array of texts, or image URLs with `type=image`. Binary image batches use table rows. Other numeric/binary/vector text inputs require explicit conversion. See [image embeddings](../../ai.md#image-embeddings) for configuration, limits, and backend behavior.

Omitted or SQL NULL options means defaults; a native JSON null option is invalid. See [call options](../../ai.md#calling-functions) for temperature, token limits, timeout, retry and structured-output capability checks. Unknown/conflicting options are errors.

Use this function in queries, assignments, and DML, including inside explicit
transactions. Rollback does not undo provider work or charges. See
[execution boundaries](../../ai.md#execution-boundaries) for details.
