# `AI_EMBED_DETAIL`

## Description

Calls a configured model with one text/image input or a nonempty JSON array of texts/image URLs. Image inputs require `type=image`. Returns JSON with ordered embeddings, dimensions, model revision, usage and status.

## Syntax

```sql
AI_EMBED_DETAIL(model, input [, options])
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
SELECT AI_EMBED_DETAIL('test.local_embed', JSON_ARRAY('first document','second document'));
```

## Parameter and execution reference

Requires AI_USE on the selected model as well as any table/column SELECT
permissions used to obtain input.

AI_EMBED accepts one nonempty SQL text by default. With `options.type=image`, an image-capable model accepts an HTTP/HTTPS image URL or binary image data (BLOB, binary binding, or FROM_BASE64). AI_EMBED_DETAIL also accepts a nonempty native JSON array of texts, or image URLs with `type=image`. Binary image batches use table rows. Other numeric/binary/vector text inputs require explicit conversion. See [image embeddings](../../ai.md#image-embeddings) for configuration, limits, and backend behavior.

Omitted or SQL NULL options means defaults; a native JSON null option is invalid. See [call options](../../ai.md#calling-functions) for temperature, token limits, timeout, retry and structured-output capability checks. Unknown/conflicting options are errors.

Use this function in queries, assignments, and DML, including inside explicit
transactions. Rollback does not undo provider work or charges. See
[execution boundaries](../../ai.md#execution-boundaries) for details.

## Detail response

The common envelope includes ok, model, model_revision, provider_model,
request_id, provider_request_id, attempts, cache_hit, timing_ms, usage,
finish_reason and error. Provider-dependent IDs, timing and usage can be JSON null;
missing usage is not invented as zero.

For embeddings, data is an ordered array of {index,embedding} entries; dimensions, datatype (FLOAT32) and normalization describe the model-configured embedding result.

A successful call has ok=true and error=null. With explicit on_error='return', a
convertible provider/call failure has ok=false and structured error data. Access
denial, invalid SQL/context, resource limits, KILL and the SQL deadline remain SQL
errors. Inspect ok and the final SQL statement status before accepting results.
The complete provider, error and budget contracts are in the shared AI guide.
