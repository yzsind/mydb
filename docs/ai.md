# LLM and Embedding Calls

wodenbase calls text-generation and text/image embedding services through SQL. It supports
Ollama, OpenAI Responses, OpenAI Chat Completions-compatible deployments,
OpenAI Embeddings-compatible deployments, DashScope multimodal embeddings, and
vLLM Chat Embeddings deployments. Model weights and inference processes
remain outside the database.

`AI_GENERATE` returns text. `AI_EMBED` returns a native FLOAT32 `VECTOR`. Direct results use the native
VECTOR wire type with little-endian FLOAT32 coordinates; use
`VECTOR_TO_STRING` for readable SQL-client output, or set
`SET SESSION vector_result_format = 'TEXT'` once per connection to display
all VECTOR results as coordinate lists on the text protocol. The default is
`NATIVE`; prepared-statement binary results always retain the native wire type.
Their `_DETAIL` variants return JSON containing the result, model revision,
usage when reported by the provider, timing, and errors when explicitly requested.

## Default setup

AI calls are enabled by default. No node-local policy file is required: create
connections and models through SQL, then call them with `AI_USE` privileges.
AI object management still requires `AI_ADMIN`. By default, configured
HTTP/HTTPS services have no outbound origin, IP address, network-range, or port
restrictions. Public HTTP, private networks, loopback, and link-local addresses
do not require a policy file. IPv4, IPv6, and DNS names are supported.
The Ollama examples below work with the default settings.

Optional startup settings:

```ini
[wodenbase]
# ai_enabled = OFF
# ai_local_config = /etc/wodenbase/ai-local.json
ai_max_inflight = 32
ai_max_queue = 128
ai_memory_limit_mb = 128
```

Equivalent startup environment variables are `WB_AI_ENABLED`,
`WB_AI_LOCAL_CONFIG`, `WB_AI_MAX_INFLIGHT`, `WB_AI_MAX_QUEUE`, and
`WB_AI_MEMORY_LIMIT_MB`. Capacity settings are startup settings.

## Optional node policy

Use `ai_local_config` for optional network restrictions, private CA bindings,
account quotas, or historical encryption keys. Omitting `egress` leaves the
network unrestricted. Supplying `egress` opts into an explicit allowlist;
an empty `allowed_origins` denies all outbound AI calls.
An explicitly configured missing, unreadable, or invalid file returns an error
and never falls back to the built-in policy.

Example restrictive policy allowing only a local Ollama service:

```json
{
  "version": 1,
  "encryption": {"previous_keys_file": null},
  "ca_bindings": {},
  "user_limits": [],
  "egress": {
    "allowed_origins": ["http://127.0.0.1:11434"],
    "private_destinations": ["127.0.0.1/32"],
    "allow_plaintext_origins": ["http://127.0.0.1:11434"]
  }
}
```

With an explicit `egress` policy, private destinations (including loopback)
require both an allowed origin and an explicit IP network.
Plain HTTP additionally requires an entry in `allow_plaintext_origins`.
Public HTTPS services also require their origin in `allowed_origins`.
These allowlist requirements apply only when `egress` is explicitly configured.
DNS results are checked against the IP policy only when `egress` is configured,
and are pinned to the resulting client connection.
Redirects and environment-configured proxies are disabled. Connection clients
are pooled and periodically refreshed.

Node policies are not database metadata. Deploy them separately on each node.
`ALTER SYSTEM RELOAD AI CONFIG` validates and atomically replaces the local
policy. A failed reload keeps the preceding policy. In-flight calls can fail
when the policy generation changes; retry the statement after checking its
external execution status. Policy reload never resends a model request.
Without `ai_local_config`, reloading refreshes the unrestricted default. Startup
settings, including the policy file path, require a restart to change.

The node switch is available regardless of whether a policy file is configured:

```sql
SET GLOBAL wb_ai_enabled = OFF;
SET GLOBAL wb_ai_enabled = ON;
```

The node switch requires `AI_ADMIN` and the normal authorization for setting
global system variables. Turning it off stops queued calls and cancels local
HTTP waits. A request already received by a provider may still execute and
incur charges.

## Configure Ollama

Install the desired models in Ollama before creating database model objects.
For a service on another machine, use its private IP or internal DNS name in
`base_url`, for example `http://203.0.113.10:11434` or
`http://ollama.internal:11434`. Neither requires `ai_local_config`.
The following examples use `qwen3:0.6b` and `all-minilm:latest`:

```sql
CREATE AI CONNECTION local_models WITH CONFIG '{
  "protocol":"ollama",
  "base_url":"http://127.0.0.1:11434",
  "auth":{"type":"none"}
}';

CREATE AI MODEL test.local_chat USING local_models WITH CONFIG '{
  "kind":"text_generation",
  "remote_model":"qwen3:0.6b",
  "model_revision":"qwen3-local-v1",
  "capabilities":{"messages":true,"temperature":true,"json_schema":true},
  "defaults":{"max_output_tokens":256,"provider_options":{"think":false}},
  "provider_options_allowed":["think"]
}';

CREATE AI MODEL test.local_embed USING local_models WITH CONFIG '{
  "kind":"embedding",
  "remote_model":"all-minilm:latest",
  "model_revision":"all-minilm-local-v1",
  "embedding":{"dimensions":384,"normalize":"none"}
}';

SELECT AI_GENERATE('test.local_chat', 'Describe MVCC in one sentence.');
SELECT VECTOR_DIM(AI_EMBED('test.local_embed', 'Database transactions'));
```

`ALTER AI MODEL ... WITH CONFIG` replaces the complete configuration document.
Omitted capabilities are disabled, and ALTER can only tighten capabilities.
To restore a removed capability, drop and recreate the model, then regrant its
model-specific privileges; recreating the same name assigns a new model ID.

Capability declarations must match the actual model and deployment. They do
not make an unsupported provider parameter work. Ollama requests use
`stream=false`; embedding requests also use `truncate=false`.

## Image embeddings

Image inputs use the OceanBase-style `type` option while retaining wodenbase model
configuration, fixed dimensions, and native VECTOR results:

```sql
CREATE AI CONNECTION image_cloud WITH CONFIG '{
  "protocol":"dashscope_multimodal_embeddings",
  "base_url":"https://dashscope.aliyuncs.com/api/v1",
  "auth":{"type":"bearer","secret":"cloud_key"}
}';
CREATE AI MODEL test.image_embed USING image_cloud WITH CONFIG '{
  "kind":"embedding",
  "remote_model":"qwen3-vl-embedding",
  "model_revision":"qwen3-vl-deployment-v1",
  "capabilities":{"image":true},
  "embedding":{"dimensions":2560,"request_dimensions":true,"normalize":"none"},
  "limits":{"max_batch_items":5,"max_image_bytes":5242880}
}';

SELECT VECTOR_DIM(AI_EMBED(
  'test.image_embed', 'https://example.com/cat.jpg', '{"type":"image"}'
));
SELECT AI_EMBED('test.image_embed', FROM_BASE64(@image_base64),
               JSON_OBJECT('type','image'));
SELECT AI_EMBED_DETAIL('test.image_embed', JSON_ARRAY(@image_url1,@image_url2),
                      '{"type":"image"}');
```

Create `cloud_key` using the TLS prepared-statement procedure below. Region,
model availability, image formats and batch limits must match the provider.
`model_revision` identifies your deployment; it does not pin a cloud model revision.

`type` accepts `text` (the default) or `image`; image capability is disabled
unless declared on an embedding model using an image-capable adapter. Without
`type=image`, a URL remains ordinary text. The third argument remains an options
object; integer dimension arguments and a fourth parameter are unsupported.

Image strings must be HTTP/HTTPS URLs of at most 2048 UTF-8 bytes without URL
credentials or whitespace. The model service fetches the image: wodenbase does not
download it or apply its local egress policy to the provider's image fetch.
Local paths, other schemes and caller-supplied Base64/Data URI strings are rejected.
Use a binary column, binary bound parameter or `FROM_BASE64` for image bytes.
Choose MEDIUMBLOB/LONGBLOB when images exceed the SQL BLOB column size limit.
JPEG, PNG, WebP, BMP and TIFF signatures are recognized and encoded as a Data URI;
image decoding and content validation occur at the model service.
`max_image_bytes` defaults to 5 MiB and cannot exceed 5 MiB. Remote URL image
sizes are checked by the provider, not by wodenbase. Text byte limits are unchanged.

`AI_EMBED_DETAIL` accepts a homogeneous URL array with `type=image`; binary
batches use row calls over BLOB columns. Results preserve order and duplicate
occurrences. DashScope uses independent vectors with fusion disabled. Both new
adapters default to one batch item; configure `max_batch_items` to match the
service. Automatic row batches split using a conservative encoded-size bound
that includes merged model defaults and call options, with an 8 MiB request
ceiling and normal AI memory budgets.

For vLLM, configure `protocol=vllm_embeddings`, a base URL ending in `/v1`, and
a pooling model with the appropriate server-side chat template. Each input is
sent as one `/embeddings` request containing a `messages` array; multi-item DETAIL
calls use bounded independent requests and merge results in input order. No model
name selects a special prompt or adapter behavior. Aggregated DETAIL results sum
attempts and reported token usage, return NULL for provider request ID and
queue/upstream timing, and expose no partial vectors on failure. Overall timing
covers the batch. Existing timeout, retry and cancellation policies apply.

Generate a search vector and insert a model result directly:

```sql
SET @query_image = AI_EMBED('test.image_embed', @image_url, '{"type":"image"}');
CREATE TABLE images(id INT PRIMARY KEY, embedding VECTOR(2560) NOT NULL);
INSERT INTO images VALUES (1, AI_EMBED('test.image_embed', @image_url, '{"type":"image"}'));
CREATE INDEX images_hnsw ON images(embedding) USING HNSW WITH (metric=cosine);
SELECT id, COSINE_DISTANCE(embedding,@query_image) AS distance
FROM images ORDER BY distance LIMIT 3;
```

For higher-volume ingestion, use a final SELECT over URL/BLOB columns to
enable embedding batching, then insert the returned vectors with bound
parameters in a short transaction.

## Encrypted API keys

API keys are persisted as encrypted database metadata. Each Secret payload
uses a new random data key and AES-256-GCM authenticated encryption. The data
key is wrapped with the instance master key using AES-256-KWP. The payload
is bound to the catalog encryption identity, Secret ID, and generation.

The preferred master-key source is `WB_AI_ENCRYPT_KEY`. Accepted formats:

- `base64:` followed by the standard Base64 encoding of exactly 32 random bytes.
- `hex:` followed by exactly 64 hexadecimal characters.

For example, provision a random environment key before starting wodenbase:

```bash
export WB_AI_ENCRYPT_KEY="base64:$(openssl rand -base64 32)"
```

An empty or malformed environment value is an error and never falls back to a
file. Short passwords are not padded, repeated, truncated, or hashed into keys.
Do not place the master key in SQL or ordinary configuration files.

Without the environment variable, first-time Secret initialization creates a
random master key in `<data_dir>/apikey.wodenbase`, using restrictive Unix file
permissions. Platforms without Unix permission enforcement require the environment key provider. `apikey.wodenbase` is a filename, not a shared default password.
If encrypted metadata already exists and its key is missing, wodenbase never
creates a replacement key automatically. Ordinary SQL remains available,
while calls requiring the missing key fail explicitly.

Write API keys using a binary prepared statement over a TLS connection:

```python
import os
import mysql.connector

connection = mysql.connector.connect(
    host="127.0.0.1", port=8738, user="root",
    password=os.environ["WB_PASSWORD"], database="test",
    ssl_disabled=False,
)
cursor = connection.cursor(prepared=True)
cursor.execute("CREATE AI SECRET cloud_key VALUE %s",
               (os.environ["MODEL_API_KEY"],))
connection.close()
```

Configure normal certificate verification for remote database connections.
Secret DDL requires TLS. Prepared Secret DDL requires a placeholder rather than
an embedded key literal. Direct textual Secret DDL accepts a string literal,
but client-side SQL histories and tracing are outside the server's control.

```sql
CREATE AI CONNECTION cloud_text WITH CONFIG '{
  "protocol":"openai_responses",
  "base_url":"https://api.openai.com/v1",
  "auth":{"type":"bearer","secret":"cloud_key"}
}';

CREATE AI MODEL test.cloud_chat USING cloud_text WITH CONFIG '{
  "kind":"text_generation",
  "remote_model":"YOUR_TEXT_MODEL_ID",
  "model_revision":"text-deployment-v1",
  "defaults":{"max_output_tokens":1024}
}';
```

`auth.type` also supports `header`, with `header_name` and `secret`, for
trusted API gateways. Authentication headers cannot be supplied as fixed
connection headers or call options. Fixed header names must be unique without
regard to case and cannot conflict with the configured authentication header.
Transport-owned headers such as Content-Type, Content-Length, Connection, and
Transfer-Encoding are managed by wodenbase and cannot be configured as fixed or
authentication headers. SQL has no function to export decrypted
Secrets, including for administrators. SHOW and system views expose metadata
and readiness, without key bytes or ciphertext.

Catalog, WAL, native replication, and physical backups contain encrypted
Secret envelopes. They never contain the master key, plaintext data key, or
plaintext Secret VALUE. Physical backup and native base-backup file sets
exclude `apikey.wodenbase`; back up the keyring separately with appropriate access
controls. A generic filesystem copy of the entire data directory may include
both keys and ciphertext, so it does not provide that separation.

### Rotation and recovery

Use prepared `ALTER AI SECRET name VALUE ?` to replace a provider API key.
Revoke a compromised key with the provider as well. To stop its use immediately,
disable the relevant model or connection before replacing it.

For master-key rotation, securely provision a keyring containing the candidate
active key and all still-needed historical keys, then run:

```sql
ALTER SYSTEM ROTATE AI ENCRYPTION KEY;
```

Environment-key deployments may supply historical keys through the node
policy's `encryption.previous_keys_file`. Changing an external shell environment
does not update a running process; deploy its environment and restart or use
an appropriate deployment mechanism. Rotation rewraps data keys and preserves
the API-key payload ciphertext and business generation. Retain old keys for
older WAL, PITR targets, backups, and replicas until their retention windows end.
Losing the only applicable master key makes its encrypted Secrets unrecoverable.

Native replicas need the corresponding master keys through an independent
secure deployment channel. Applying ciphertext WAL does not require decryption;
serving AI calls or taking over the AI workload does. Restores preserve the
catalog encryption identity used by authenticated encryption.

## Calling functions

```sql
AI_GENERATE(model, input [, options])
AI_GENERATE_DETAIL(model, input [, options])
AI_EMBED(model, text [, options])
AI_EMBED_DETAIL(model, input [, options])
```

The model argument is a SQL expression that returns the registered model's
name. Unqualified names resolve in the executing database. Each selected model
is checked for privileges and for compatibility with the function.

A SQL string is a prompt, including one that happens to contain JSON text.
A JSON array is a text message history for generation, or an explicit batch of
text strings for `AI_EMBED_DETAIL` (image URLs with `type=image`). Messages accept
`system`, `user`, and `assistant` roles and text content. At least one user message is required. Numeric, binary,
date, geometry, and vector inputs need an explicit text conversion when used
as prompts. SQL NULL inputs make no HTTP request; a non-NULL model is still
resolved and authorized. Omitted or SQL NULL options mean an empty object;
a JSON null options value is invalid.

```sql
SELECT AI_GENERATE_DETAIL(
  'test.local_chat',
  JSON_ARRAY(
    JSON_OBJECT('role','system','content','Summarize database documentation.'),
    JSON_OBJECT('role','user','content', ?)
  ),
  JSON_OBJECT('max_output_tokens',128,'timeout_ms',10000)
);

SELECT AI_EMBED_DETAIL(
  'test.local_embed', JSON_ARRAY('first document','second document')
);
```

Generation options include `temperature`, `top_p`, `max_output_tokens`, `stop`,
`seed`, and `response_format`, subject to declared capabilities. Execution
options include `timeout_ms`, `max_retries`, `retry_ambiguous`, and `on_error`.
Unknown, duplicate, conflicting, unsupported, or out-of-range parameters fail.
Defaults are merged with call options; arrays replace arrays. An optional
public parameter can be removed with JSON null. Execution controls cannot be
removed this way. `provider_options` admits only model-allowlisted paths with
an adapter-known type or an explicit local JSON Schema. Reserved request,
authentication, routing, streaming, tool, and budget fields cannot be overridden.

For structured text output:

```sql
SELECT AI_GENERATE_DETAIL('test.local_chat', ?, JSON_OBJECT(
  'response_format', JSON_OBJECT(
    'type','json_schema', 'name','summary', 'strict',TRUE,
    'schema',JSON_OBJECT(
      'type','object',
      'properties',JSON_OBJECT('summary',JSON_OBJECT('type','string')),
      'required',JSON_ARRAY('summary'), 'additionalProperties',FALSE
    )
  ),
  'max_output_tokens',256,
  'on_error','return'
));
```

The generated value is parsed and validated locally before `output_json` is
returned. Refusal, truncation, missing text, and schema mismatch are errors. Ollama and
Chat Completions replies must identify the assistant role; tool/function call
outputs are rejected even when accompanied by text.
`on_error='return'` is available only on DETAIL functions and returns
`ok=false` with structured call errors. It does not catch invalid SQL, access
denials, unsupported contexts, resource-budget failures, KILL, or the query's
execution deadline. In error envelopes, `finish_reason` is `length` only when
the provider explicitly reports an output-token limit; other unfinished
generations use `incomplete`, and refusals use `refusal`.
Missing usage is JSON null, rather than an invented zero.

## Execution boundaries

AI functions are volatile SQL expressions. Use them in projections, filters,
joins, ordering, variable assignments, and write expressions. Explicit
transactions, `autocommit=0`, and locking reads follow the normal database
transaction rules, including lock lifetimes and rollback of database changes.

An eligible autocommit query with AI only in its final projection uses a
separate external cursor. It applies filtering, joins, sorting, OFFSET, and
LIMIT before model calls and releases table metadata locks before waiting on
HTTP. Other queries evaluate AI where the expression is used. For example, an
AI-dependent filter or sort can call the model for rows that are not returned
by the final LIMIT. Locking reads can recheck predicates after getting a lock.
Prepared cursor fetches retain their statement context.

```sql
SELECT id, AI_GENERATE('test.local_chat', body) AS summary
FROM articles
WHERE tenant_id = ?
ORDER BY id
LIMIT 10;

SET @query_vector = AI_EMBED('test.local_embed', ?);
SELECT id, COSINE_DISTANCE(embedding, @query_vector) AS distance
FROM chunks
WHERE tenant_id = ? AND embedding_model_revision = 'all-minilm-local-v1'
ORDER BY distance
LIMIT 10;

UPDATE chunks
SET embedding = AI_EMBED('test.local_embed', body)
WHERE id = ?;
```

Call positions are independent. Equal prompts do not imply result deduplication
or a shared generation. CASE/IF/COALESCE preserve their normal branch behavior.
Direct embedding projections can batch compatible ready inputs, preserving
input order and duplicate occurrences. Calls inside conditions are evaluated
only for reached branches. Text generation is not implicitly deduplicated or
batched into an unverified provider API.

Views, stored procedures, and triggers can call AI functions. Creating or
altering a view does not run its model calls; querying it does. A view's
`SQL SECURITY` determines the effective principal, and unqualified model
names in the view refer to the view's schema. Procedures follow their
`SQL SECURITY` setting. Triggers run synchronously with their definer's
privileges. Model use still requires the effective principal's AI privilege.
Nested procedure and trigger calls share the calling statement's AI budget.

Generated columns, defaults, checks, indexes, row security policies, stored
functions, and events cannot invoke AI functions. Schema deletion requires
dropping its AI models first.

External effects are not transactional. A failed statement, rollback, timeout,
disconnect, or local cancellation cannot undo a provider's work or charges.
Some rows can arrive before a later SQL error; consume the final statement
status before treating the whole result as successful. Queries and writes
that call a model while holding transaction locks can extend the lock wait
seen by other sessions. wodenbase refuses a lock-wait replay after an AI request
attempt (`ER_AI_REPLAY_FORBIDDEN`). For bulk writes, consider computing
values first and writing them in a short transaction, checking content
versions to avoid storing embeddings for stale text.

`EXPLAIN` does not contact a provider and shows the external stage when the
detached projection is selected. `EXPLAIN ANALYZE` executes the query and can
incur charges. Updating model identity, revision, embedding dimensions,
or normalization requires a new model object. Equal dimensions alone do not
make two embedding spaces compatible.

## Limits and deployment profiles

Default hard bounds include 100 logical call items and 100 HTTP attempts per
statement, 64 items per explicit embedding batch, 256 KiB per input text, 64 KiB
options JSON, JSON depth 32, and 8 MiB request/response bodies. FLOAT32 embeddings
must have their configured dimension in 1..16383 and finite coordinates.
Receive buffers are reserved before dispatch; parsing and result storage are
reserved from the actual response size and JSON structure before decoding.
Memory reservations, result-window limits, model limits, and provider limits
can reject a smaller request. Embedding dimensions and normalization are
model properties, not per-call overrides. Inputs are never truncated by wodenbase;
provider-side text context policies still require deployment validation.

Each statement has a 60-second AI deadline; individual calls default to
30 seconds, including queueing and retries. Captured statement deadlines and
KILL apply while waiting. Cursor time budgets are absolute and are not reset
by FETCH. Model output budgets default to 1024 tokens and have a 4096-token
ceiling. Reasoning tokens are governed according to the chosen protocol.

The instance defaults to 32 in-flight HTTP calls, a queue of 128, and 128 MiB
of governed AI memory. Instance, connection, model, and account concurrency
and RPM budgets are admitted together. A request waiting for any budget does
not hold another budget's slot or spend its tokens. Runnable older waiters get
priority without blocking requests whose independent budgets are available.
Concurrency/RPM changes use the current model and connection limits, while
existing in-flight use remains counted across limit changes. `user_limits` entries match the authenticated `(user,host)` account,
not a new client-address wildcard search. Entries support `max_inflight`,
`requests_per_minute`, `max_call_items_per_statement`, and
`max_http_attempts_per_statement`. Strict token limits require a trusted
tokenizer or gateway; unsupported token-limit settings fail explicitly.

Automatic retries default to zero. A model can permit up to eight retries and
optionally allow ambiguous retries. Each attempt consumes the statement budget;
backoff and valid Retry-After values cannot extend its deadline. Resending an
ambiguous request can repeat work and charges. There is no automatic model
fallback or cross-statement response cache. Connection health failures open a
bounded circuit breaker; authentication failures require a credential or
configuration generation change before retrying. Each logical connection uses
one versioned health entry; responses from an older version cannot change the
new version's state. Queued requests recheck health before sending. Health
results are recorded before releasing slots, so waiting requests observe a
newly opened circuit or authentication latch. Reservations that never reach
dispatch return their rate credit when the quota version still matches;
already dispatched attempts keep their charge. Closing and reopening a database instance starts a new
runtime identity and does not inherit the previous instance's health cache.

Connection `transport` can name a `ca_file` from local `ca_bindings` and set
`connect_timeout_ms`. The default is 5000 ms with certificate and hostname
verification. `profile='openai_chat_legacy'` uses a deployment's older
`max_tokens` field; the default Chat profile uses `max_completion_tokens`.
Protocol and profile support do not imply support for every provider model.

## Administration and visibility

`AI_ADMIN` controls AI objects and local administration. `AI_USE` controls
model calls, independently of table/column SELECT privileges:

```sql
GRANT AI_ADMIN ON *.* TO 'ai_admin'@'localhost';
GRANT AI_USE ON AI MODEL test.local_chat TO 'app'@'%';
GRANT AI_USE ON AI MODEL test.local_embed TO 'app'@'%';
REVOKE AI_USE ON AI MODEL test.local_chat FROM 'app'@'%';
```

Global `GRANT AI_USE ON *.*` explicitly includes future models. Bootstrap root
has explicit AI grants; SUPER alone is not an AI capability. Roles and grant
options follow normal authorization rules. Deleting a model retires its grants;
recreating the same name does not restore them. Execution and dispatch recheck
revocations, including prepared executions.

Management syntax includes CREATE/ALTER/DROP AI SECRET, CONNECTION, and MODEL;
SHOW AI SECRETS/CONNECTIONS/MODELS; SHOW CREATE AI objects; node-policy reload;
and master-key rotation. Connection and model ALTER replace their complete
configuration rather than applying a JSON patch. A connection configuration
change cancels its queued and in-flight local waits, preventing queued requests
from sending superseded credentials or routing settings. Requests already
received upstream may still execute and incur charges. Referenced Secrets and
connections cannot be dropped.

Read-only metadata is available in `information_schema.WB_AI_MODELS`,
`WB_AI_CONNECTIONS`, `WB_AI_SECRETS`, and `WB_AI_RUNTIME_STATUS`. Models are filtered by
model privileges; sensitive management metadata requires AI_ADMIN. AI SQL is
redacted in server SQL logs, process metadata, prepared-statement snapshots,
and optimizer trace. The server never automatically executes generated SQL,
tools, remote file fetches, or model-supplied instructions.

AI catalog changes, AI-specific grants/revokes, and master-key rotation are
rejected while outgoing MySQL binary logging is enabled. Native WAL replication
replicates encrypted metadata and stored results, and never replays an external
model call. Ordinary row replication of saved results follows existing MySQL
type-compatibility boundaries.

Pure expressions surrounding a single eagerly evaluated AI call retain the
external stage's batching and concurrency. Conditional expressions retain SQL
short-circuit behavior. When materialized inputs prove that the statement would
exceed its AI item budget, execution fails before contacting the provider.
Sibling calls are included even when they cannot be batched. Pure conditional
predicates count only their selected branches; a branch that depends on model
output reserves a conservative bound for all its possible calls.
`on_error='return'` must be selected on a DETAIL call, rather than in model
defaults. Caller `response_format` replaces the model default as a whole.

Provider timeouts count toward connection circuit health only after admission;
a timeout before dispatch reports zero attempts and no ambiguous provider effect.
HTTP 429 may be retried within the configured retry budget without enabling
ambiguous retries. Server errors can still have ambiguous effects.

On Unix, local configuration and CA files must be regular files owned by root
or the server account and must not be writable by group or others. Symbolic
links are rejected. Explicit egress policies use the same special-address
classification as HTTP functions, including documentation, translation,
ORCHID and discard IPv6 ranges. `private_destinations` supplies explicit
exceptions. An absent AI egress policy retains the documented unrestricted mode.
