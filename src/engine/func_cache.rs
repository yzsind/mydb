//! Thread-local compile caches for per-call-expensive function inputs.
//!
//! Two SQL-function families re-parse their "program" argument on every
//! row today: regex functions (`REGEXP_LIKE` / `REGEXP_INSTR` /
//! `REGEXP_REPLACE` / `REGEXP_SUBSTR` and the `REGEXP` operator) rebuild
//! the automaton per call, and the binary-JSON read path
//! (`JSON_EXTRACT` / `->` / `->>` / `JSON_VALUE`) re-parses the path
//! string per call. Both inputs are almost always literals, so a scan
//! over N rows compiles the same pattern N times.
//!
//! The caches are thread-local LRUs (no locks on the per-row hot path;
//! parallel workers each warm their own copy, mirroring the
//! expression-program L1 in `expr_program.rs`). Values are `Arc`ed so a
//! hit is one refcount bump. Only successful compiles are cached: a
//! malformed pattern aborts the statement anyway, so the error path is
//! never row-hot.
//!
//! Capacities are deliberately small — the working set is "distinct
//! literal patterns in currently-running queries on this thread", which
//! is rarely more than a handful.

use std::cell::RefCell;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use lru::LruCache;

use crate::engine::json::JsonPath;
use crate::types::QueryError;

pub(crate) const REGEX_CACHE_CAPACITY: usize = 1024;
pub(crate) const GTID_SET_CACHE_CAPACITY: usize = 128;
pub(crate) const JSON_PATH_CACHE_CAPACITY: usize = 512;
pub(crate) const JSON_SCHEMA_CACHE_CAPACITY: usize = 64;
/// B9: `col LIKE ?` under prepared / auto-param patterns re-classifies
/// the pattern once per row without a cache. Typical workloads only
/// bind a handful of distinct patterns, so a per-thread LRU here nets
/// out to one classify per unique pattern.
pub(crate) const LIKE_PLAN_CACHE_CAPACITY: usize = 128;

static REGEX_HITS: AtomicU64 = AtomicU64::new(0);
static GTID_SET_HITS: AtomicU64 = AtomicU64::new(0);
static GTID_SET_MISSES: AtomicU64 = AtomicU64::new(0);
static TZ_HITS: AtomicU64 = AtomicU64::new(0);
static TZ_MISSES: AtomicU64 = AtomicU64::new(0);
static REGEX_MISSES: AtomicU64 = AtomicU64::new(0);
static JSON_PATH_HITS: AtomicU64 = AtomicU64::new(0);
static JSON_PATH_MISSES: AtomicU64 = AtomicU64::new(0);
static JSON_SCHEMA_HITS: AtomicU64 = AtomicU64::new(0);
static JSON_SCHEMA_MISSES: AtomicU64 = AtomicU64::new(0);
static LIKE_PLAN_HITS: AtomicU64 = AtomicU64::new(0);
static LIKE_PLAN_MISSES: AtomicU64 = AtomicU64::new(0);

/// Cache payload whose governor reservation follows the last cache/query
/// owner. A cache admission failure returns an uncharged transient value and
/// deliberately skips insertion; correctness never depends on cache space.
#[derive(Debug)]
pub(crate) struct Governed<T> {
    value: T,
    charge: Option<crate::engine::executor::mem_budget::ControlledMemoryCharge>,
}

impl<T> Deref for Governed<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<T> Governed<T> {
    pub(crate) fn new(value: T, bytes: usize) -> Self {
        Self {
            value,
            charge: crate::engine::executor::mem_budget::ControlledMemoryCharge::try_new_optional(
                crate::engine::executor::mem_budget::ControlledMemoryCategory::DerivedCache,
                bytes,
            ),
        }
    }

    pub(crate) fn admitted(&self) -> bool {
        self.charge.is_some()
    }

    fn charged_bytes(&self) -> usize {
        self.charge.as_ref().map_or(0, |charge| charge.bytes())
    }
}

#[derive(Debug)]
struct RegexCacheEntry {
    pattern: String,
    match_type: String,
    regex: Arc<Governed<crate::engine::mysql_regex::Regex>>,
}

#[derive(Debug)]
struct LikeCacheEntry {
    pattern: String,
    escape: Option<char>,
    collation_id: Option<u16>,
    plan: Arc<Governed<crate::engine::expr_program::LikePlan>>,
}

fn borrowed_hash(value: impl Hash) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

const MAX_SCHEMA_INPUT_KEY_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub(crate) enum JsonSchemaInput<'a> {
    Text(&'a str),
    Binary(&'a [u8]),
}
impl JsonSchemaInput<'_> {
    fn len(self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Binary(bytes) => bytes.len(),
        }
    }
}

struct SchemaInputEntry {
    canonical_key: String,
    validator: std::sync::Weak<Governed<jsonschema::Validator>>,
}

thread_local! {
    static GTID_SET_CACHE: RefCell<LruCache<String, Arc<Governed<crate::engine::expr::GtidSet>>, ahash::RandomState>> =
        RefCell::new(LruCache::with_hasher(NonZeroUsize::new(GTID_SET_CACHE_CAPACITY).unwrap(),ahash::RandomState::new()));
    static REGEX_CACHE: RefCell<LruCache<u64, Vec<RegexCacheEntry>, ahash::RandomState>> =
        RefCell::new(LruCache::with_hasher(
            NonZeroUsize::new(REGEX_CACHE_CAPACITY).unwrap(),
            ahash::RandomState::new(),
        ));
    static LIKE_PLAN_CACHE: RefCell<
        LruCache<
            u64,
            Vec<LikeCacheEntry>,
            ahash::RandomState,
        >,
    > = RefCell::new(LruCache::with_hasher(
        NonZeroUsize::new(LIKE_PLAN_CACHE_CAPACITY).unwrap(),
        ahash::RandomState::new(),
    ));
    static JSON_PATH_CACHE: RefCell<LruCache<String, Arc<Governed<JsonPath>>, ahash::RandomState>> =
        RefCell::new(LruCache::with_hasher(
            NonZeroUsize::new(JSON_PATH_CACHE_CAPACITY).unwrap(),
            ahash::RandomState::new(),
        ));
    static JSON_SCHEMA_CACHE: RefCell<
        LruCache<String, Arc<Governed<jsonschema::Validator>>, ahash::RandomState>,
    > = RefCell::new(LruCache::with_hasher(
        NonZeroUsize::new(JSON_SCHEMA_CACHE_CAPACITY).unwrap(),
        ahash::RandomState::new(),
    ));
    static JSON_SCHEMA_TEXT_CACHE: RefCell<
        LruCache<String, Governed<SchemaInputEntry>, ahash::RandomState>,
    > = RefCell::new(LruCache::with_hasher(
        NonZeroUsize::new(JSON_SCHEMA_CACHE_CAPACITY).unwrap(),
        ahash::RandomState::new(),
    ));
    static JSON_SCHEMA_BINARY_CACHE: RefCell<
        LruCache<Vec<u8>, Governed<SchemaInputEntry>, ahash::RandomState>,
    > = RefCell::new(LruCache::with_hasher(
        NonZeroUsize::new(JSON_SCHEMA_CACHE_CAPACITY).unwrap(),
        ahash::RandomState::new(),
    ));
}

/// GTID set arithmetic is independent of replication/session state. Cache
/// successful parses by exact source text, with bounded governed ownership.
pub(crate) fn cached_gtid_set(
    text: &str,
) -> Result<Arc<Governed<crate::engine::expr::GtidSet>>, QueryError> {
    GTID_SET_CACHE.with(|cache| {
        if let Some(value) = cache.borrow_mut().get(text) {
            GTID_SET_HITS.fetch_add(1, Ordering::Relaxed);
            return Ok(Arc::clone(value));
        }
        GTID_SET_MISSES.fetch_add(1, Ordering::Relaxed);
        let parsed = crate::engine::expr::parse_gtid_set_uncached(text)?;
        let bytes = parsed.iter().fold(
            512usize.saturating_add(text.len()),
            |bytes, (uuid, intervals)| {
                bytes
                    .saturating_add(1024)
                    .saturating_add(uuid.len())
                    .saturating_add(
                        intervals
                            .capacity()
                            .saturating_mul(std::mem::size_of::<(u64, u64)>()),
                    )
            },
        );
        let value = Arc::new(Governed::new(parsed, bytes));
        if value.admitted() {
            cache.borrow_mut().put(text.to_owned(), Arc::clone(&value));
        }
        Ok(value)
    })
}

/// Compile (or fetch) a MySQL-flavoured regex. `match_type` is the raw
/// MySQL match-type string (`i` / `c` / `m` / `n` / `u`); unknown flags
/// are ignored, matching MySQL's lenient behaviour. This is the single
/// canonical compiler — both the legacy evaluator (`expr.rs`) and the
/// compiled-program engine (`expr_program.rs`) route through it, so flag
/// semantics can't drift between the two paths.
pub(crate) fn cached_regex(
    pattern: &str,
    match_type: &str,
) -> Result<Arc<Governed<crate::engine::mysql_regex::Regex>>, QueryError> {
    REGEX_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let hash = borrowed_hash((pattern, match_type));
        // Hash the borrowed inputs, then verify the rare collision in-bucket:
        // the hit path performs no String allocation.
        if let Some(bucket) = cache.get(&hash) {
            if let Some(entry) = bucket
                .iter()
                .find(|entry| entry.pattern == pattern && entry.match_type == match_type)
            {
                REGEX_HITS.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(&entry.regex));
            }
        }
        REGEX_MISSES.fetch_add(1, Ordering::Relaxed);
        let bytes = std::mem::size_of::<RegexCacheEntry>()
            .saturating_add(pattern.len())
            .saturating_add(match_type.len())
            // `regex` does not expose automaton capacity. Deliberately
            // over-reserve a 64 KiB floor plus a large pattern-proportional
            // allowance; optional admission skips caching under pressure.
            .saturating_add(pattern.len().saturating_mul(64))
            .saturating_add(64 * 1_024);
        let compiled = compile_mysql_regex(pattern, match_type)?;
        let bytes = bytes.saturating_add(compiled.extra_bytes());
        let re = Arc::new(Governed::new(compiled, bytes));
        if re.admitted() {
            let entry = RegexCacheEntry {
                pattern: pattern.to_owned(),
                match_type: match_type.to_owned(),
                regex: Arc::clone(&re),
            };
            // A hash collision replaces the old candidate. Equality above
            // still guards reuse, and each bucket owns at most one entry.
            cache.put(hash, vec![entry]);
        }
        Ok(re)
    })
}

fn compile_mysql_regex(
    pattern: &str,
    match_type: &str,
) -> Result<crate::engine::mysql_regex::Regex, QueryError> {
    if pattern.is_empty() {
        return Err(crate::error::catalog::ER_REGEXP_ILLEGAL_ARGUMENT
            .error("Illegal argument to a regular expression."));
    }
    if match_type
        .chars()
        .any(|c| !matches!(c, 'c' | 'i' | 'm' | 'n' | 'u'))
    {
        return Err(crate::error::catalog::ER_WRONG_ARGUMENTS
            .error("Incorrect arguments to regular expression"));
    }
    // Bound pathological patterns before asking the Rust compiler to build a
    // large automaton. MySQL's ICU layer reports this resource/syntax failure
    // as ER_REGEXP_INTERNAL_ERROR rather than the legacy 1139.
    if pattern.len() > 8_192 {
        return Err(crate::error::catalog::ER_REGEXP_INTERNAL_ERROR
            .error("regular expression exceeded the implementation resource limit"));
    }
    if crate::engine::mysql_regex::has_legacy_word_boundary(pattern) {
        return Err(crate::error::catalog::ER_REGEXP_ILLEGAL_ARGUMENT
            .error("The regular expression contains an unsupported legacy word-boundary class"));
    }
    if crate::engine::mysql_regex::has_unsupported_vertical_range(pattern) {
        return Err(crate::error::catalog::ER_REGEXP_RULE_SYNTAX.error(
            "A vertical-space class cannot be used as a range endpoint; use a character-class union"));
    }
    let insensitive = match_type
        .chars()
        .filter(|c| matches!(c, 'i' | 'c'))
        .next_back()
        == Some('i');
    let (pattern, nfa_pattern, anchors) = crate::engine::mysql_regex::translate(
        pattern,
        match_type.contains('n'),
        match_type.contains('u'),
    );
    // Keep multiline mode visible to consumers proving whole-string matches.
    // RegexBuilder flags are otherwise absent from Regex::as_str().
    let pattern = if match_type.contains('m') {
        format!("(?m){pattern}")
    } else {
        pattern
    };
    let mut builder = regex::RegexBuilder::new(&pattern);
    for ch in match_type.chars() {
        match ch {
            'i' => {
                builder.case_insensitive(true);
            }
            'c' => {
                builder.case_insensitive(false);
            }
            'm' => {
                builder.multi_line(true);
            }
            'n' => {
                builder.dot_matches_new_line(true);
            }
            // 'u': Unix-only line endings — the regex crate's default.
            _ => {}
        }
    }
    let fast = builder.build().map_err(|e| {
        let message = e.to_string();
        let spec = if message.contains("invalid character class range") {
            crate::error::catalog::ER_REGEXP_INVALID_RANGE
        } else if message.contains("Unicode property") || message.contains("unicode property") {
            crate::error::catalog::ER_REGEXP_ILLEGAL_ARGUMENT
        } else if message.contains("decimal literal")
            || message.contains("repetition count") && message.contains("overflow")
        {
            crate::error::catalog::ER_REGEX_NUMBER_TOO_BIG
        } else if message.contains("incomplete escape sequence") {
            crate::error::catalog::ER_REGEXP_BAD_ESCAPE_SEQUENCE
        } else if message.contains("duplicate capture group name") {
            crate::error::catalog::ER_REGEXP_INVALID_CAPTURE_GROUP_NAME
        } else if message.contains("unclosed character class") {
            crate::error::catalog::ER_REGEXP_MISSING_CLOSE_BRACKET
        } else if message.contains("unclosed group") || message.contains("unopened group") {
            crate::error::catalog::ER_REGEXP_MISMATCHED_PAREN
        } else if message.contains("invalid repetition count range") {
            crate::error::catalog::ER_REGEXP_MAX_LT_MIN
        } else {
            crate::error::catalog::ER_REGEXP_RULE_SYNTAX
        };
        // The regex crate renders syntax diagnostics on multiple lines with
        // a source excerpt and caret. Protocol errors must remain one line:
        // otherwise MTR/CLI clients mistake the continuation for result rows.
        let summary = message.lines().last().unwrap_or("invalid pattern");
        spec.error(format!("invalid regular expression: {summary}"))
    })?;
    crate::engine::mysql_regex::Regex::compile(
        fast,
        &nfa_pattern,
        insensitive,
        match_type.contains('m'),
        match_type.contains('n'),
        match_type.contains('u'),
        anchors,
    )
    .map_err(|_| {
        crate::error::catalog::ER_REGEXP_INTERNAL_ERROR
            .error("regular expression exceeded the implementation resource limit")
    })
}

/// Compile (or fetch) a LIKE pattern plan. Feeds the B9 fast path so
/// `col LIKE ?` with a bound parameter reuses the classified plan
/// across rows / statements. `collation_id` participates in the key so
/// the same pattern reused after `SET NAMES` or across differently
/// collated columns yields the correct CI/CS plan.
pub(crate) fn cached_like_plan(
    pattern: &str,
    escape: Option<char>,
    collation_id: Option<u16>,
) -> Arc<Governed<crate::engine::expr_program::LikePlan>> {
    LIKE_PLAN_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let hash = borrowed_hash((pattern, escape, collation_id));
        if let Some(bucket) = cache.get(&hash) {
            if let Some(entry) = bucket.iter().find(|entry| {
                entry.pattern == pattern
                    && entry.escape == escape
                    && entry.collation_id == collation_id
            }) {
                LIKE_PLAN_HITS.fetch_add(1, Ordering::Relaxed);
                return Arc::clone(&entry.plan);
            }
        }
        LIKE_PLAN_MISSES.fetch_add(1, Ordering::Relaxed);
        let info = collation_id.and_then(crate::charset::resolve_collation_id);
        let compiled =
            crate::engine::expr_program::classify_like_plan_public(pattern, escape, info);
        let bytes = std::mem::size_of::<LikeCacheEntry>()
            .saturating_add(std::mem::size_of_val(&compiled))
            .saturating_add(pattern.len())
            .saturating_add(compiled.heap_capacity_bytes());
        let plan = Arc::new(Governed::new(compiled, bytes));
        if plan.admitted() {
            let entry = LikeCacheEntry {
                pattern: pattern.to_owned(),
                escape,
                collation_id,
                plan: Arc::clone(&plan),
            };
            // A hash collision replaces the old candidate. Equality above
            // still guards reuse, and each bucket owns at most one entry.
            cache.put(hash, vec![entry]);
        }
        plan
    })
}

/// Parse (or fetch) a MySQL JSON path for the binary jsonb engine.
pub(crate) fn cached_json_path(path: &str) -> Result<Arc<Governed<JsonPath>>, QueryError> {
    JSON_PATH_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(parsed) = cache.get(path) {
            JSON_PATH_HITS.fetch_add(1, Ordering::Relaxed);
            return Ok(Arc::clone(parsed));
        }
        JSON_PATH_MISSES.fetch_add(1, Ordering::Relaxed);
        let bytes = std::mem::size_of::<JsonPath>()
            .saturating_add(path.len().saturating_mul(4))
            .saturating_add(256);
        let parsed = Arc::new(Governed::new(JsonPath::parse(path)?, bytes));
        if parsed.admitted() {
            cache.put(path.to_string(), Arc::clone(&parsed));
        }
        Ok(parsed)
    })
}

/// Compile (or fetch) a Draft 4 JSON Schema validator. Schema compilation is
/// substantially more expensive than validation and schemas are normally SQL
/// literals, so this removes a full meta-schema walk and compiler build per row.
pub(crate) fn cached_json_schema(
    schema: &serde_json::Value,
) -> Result<Arc<Governed<jsonschema::Validator>>, QueryError> {
    cached_json_schema_with_input(schema, None)
}

/// A hit proves this exact schema input has passed parsing and validation.
/// The auxiliary index only holds a weak reference; canonical-cache eviction
/// still controls validator retention, including differently formatted inputs.
pub(crate) fn lookup_json_schema_input(
    input: JsonSchemaInput<'_>,
) -> Option<Arc<Governed<jsonschema::Validator>>> {
    if input.len() > MAX_SCHEMA_INPUT_KEY_BYTES {
        return None;
    }
    let lookup = |entry: &SchemaInputEntry| {
        JSON_SCHEMA_CACHE.with(|compiled| {
            compiled
                .borrow_mut()
                .get(&entry.canonical_key)
                .map(Arc::clone)
                .or_else(|| entry.validator.upgrade())
        })
    };
    let validator = match input {
        JsonSchemaInput::Text(text) => JSON_SCHEMA_TEXT_CACHE
            .with(|cache| cache.borrow_mut().get(text).and_then(|entry| lookup(entry))),
        JsonSchemaInput::Binary(bytes) => JSON_SCHEMA_BINARY_CACHE.with(|cache| {
            cache
                .borrow_mut()
                .get(bytes)
                .and_then(|entry| lookup(entry))
        }),
    }?;
    JSON_SCHEMA_HITS.fetch_add(1, Ordering::Relaxed);
    Some(validator)
}

pub(crate) fn cached_json_schema_with_input(
    schema: &serde_json::Value,
    input: Option<JsonSchemaInput<'_>>,
) -> Result<Arc<Governed<jsonschema::Validator>>, QueryError> {
    let key = serde_json::to_string(schema).map_err(|err| {
        crate::error::catalog::ER_INVALID_JSON_TYPE
            .error(format!("Invalid JSON Schema document: {err}"))
    })?;
    let validator = JSON_SCHEMA_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(validator) = cache.get(&key) {
            JSON_SCHEMA_HITS.fetch_add(1, Ordering::Relaxed);
            return Ok(Arc::clone(validator));
        }
        JSON_SCHEMA_MISSES.fetch_add(1, Ordering::Relaxed);
        let mut adapted = schema.clone();
        adapt_mysql_json_schema(&mut adapted)?;
        if let Err(err) = jsonschema::draft4::meta::validate(&adapted) {
            return Err(crate::error::catalog::ER_INVALID_JSON_TYPE
                .error(format!("Invalid JSON Schema document: {err}")));
        }
        let validator = jsonschema::draft4::options()
            .with_keyword(MYSQL_INVALID_SCHEMA_TYPE, |_, _, _| {
                Ok(Box::new(InvalidSchemaType))
            })
            .build(&adapted)
            .map_err(|err| {
                crate::error::catalog::ER_INVALID_JSON_TYPE
                    .error(format!("Invalid JSON Schema document: {err}"))
            })?;
        let bytes = std::mem::size_of::<jsonschema::Validator>()
            .saturating_add(key.capacity())
            .saturating_add(key.len().saturating_mul(16))
            .saturating_add(64 * 1_024);
        let validator = Arc::new(Governed::new(validator, bytes));
        if validator.admitted() {
            cache.put(key.clone(), Arc::clone(&validator));
        }
        Ok(validator)
    })?;
    if let Some(input) =
        input.filter(|input| input.len() <= MAX_SCHEMA_INPUT_KEY_BYTES && validator.admitted())
    {
        let bytes = std::mem::size_of::<SchemaInputEntry>()
            .saturating_add(key.capacity())
            .saturating_add(input.len())
            .saturating_add(64);
        let entry = Governed::new(
            SchemaInputEntry {
                canonical_key: key,
                validator: Arc::downgrade(&validator),
            },
            bytes,
        );
        if entry.admitted() {
            match input {
                JsonSchemaInput::Text(text) => JSON_SCHEMA_TEXT_CACHE.with(|cache| {
                    cache.borrow_mut().put(text.to_owned(), entry);
                }),
                JsonSchemaInput::Binary(bytes) => JSON_SCHEMA_BINARY_CACHE.with(|cache| {
                    cache.borrow_mut().put(bytes.to_vec(), entry);
                }),
            }
        }
    }
    Ok(validator)
}

pub(crate) const MYSQL_INVALID_SCHEMA_TYPE: &str = "x-wodenbase-invalid-schema-type";

struct InvalidSchemaType;
impl<'i> jsonschema::Keyword<'i> for InvalidSchemaType {
    fn validate(&self, _: &'i serde_json::Value) -> Result<(), jsonschema::ValidationError<'i>> {
        Err(jsonschema::ValidationError::custom(
            "Unknown JSON Schema type",
        ))
    }
    fn is_valid(&self, _: &'i serde_json::Value) -> bool {
        false
    }
}

/// RapidJSON treats unknown type names as an empty accepted type domain,
/// rather than an invalid schema document. Adapt only schema nodes; defaults,
/// enum values and ordinary instance objects must never become schemas.
fn adapt_mysql_json_schema(schema: &mut serde_json::Value) -> Result<(), QueryError> {
    fn reject_external_refs(value: &serde_json::Value) -> Result<(), QueryError> {
        match value {
            serde_json::Value::Object(object) => {
                if object
                    .get("$ref")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|reference| !reference.starts_with('#') && !reference.is_empty())
                {
                    return Err(crate::error::catalog::ER_NOT_SUPPORTED_YET.error(
                        "This version of wodenbase doesn't yet support 'references in JSON Schema'",
                    ));
                }
                for child in object.values() {
                    reject_external_refs(child)?;
                }
            }
            serde_json::Value::Array(array) => {
                for child in array {
                    reject_external_refs(child)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn adapt(schema: &mut serde_json::Value) {
        let Some(object) = schema.as_object_mut() else {
            return;
        };
        // This private compiler keyword is ignored if supplied by a client.
        object.remove(MYSQL_INVALID_SCHEMA_TYPE);
        if let Some(mut types) = object.remove("type") {
            let valid = |value: &serde_json::Value| {
                value.as_str().is_some_and(|name| {
                    matches!(
                        name,
                        "null" | "boolean" | "object" | "array" | "number" | "integer" | "string"
                    )
                })
            };
            if let Some(array) = types.as_array_mut() {
                array.retain(valid);
            }
            if valid(&types) || types.as_array().is_some_and(|array| !array.is_empty()) {
                object.insert("type".into(), types);
            } else {
                object.insert(
                    MYSQL_INVALID_SCHEMA_TYPE.into(),
                    serde_json::Value::Bool(true),
                );
            }
        }
        for keyword in [
            "properties",
            "patternProperties",
            "definitions",
            "dependencies",
        ] {
            if let Some(children) = object
                .get_mut(keyword)
                .and_then(serde_json::Value::as_object_mut)
            {
                for child in children.values_mut() {
                    adapt(child);
                }
            }
        }
        for keyword in [
            "items",
            "additionalItems",
            "additionalProperties",
            "not",
            "allOf",
            "anyOf",
            "oneOf",
        ] {
            if let Some(child) = object.get_mut(keyword) {
                if let Some(array) = child.as_array_mut() {
                    for child in array {
                        adapt(child);
                    }
                } else {
                    adapt(child);
                }
            }
        }
    }
    reject_external_refs(schema)?;
    adapt(schema);
    Ok(())
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FuncCacheStats {
    pub(crate) gtid_set_hits: u64,
    pub(crate) gtid_set_misses: u64,
    pub(crate) gtid_set_entries: u64,
    pub(crate) gtid_set_bytes: u64,
    pub(crate) regex_hits: u64,
    pub(crate) regex_misses: u64,
    pub(crate) json_path_hits: u64,
    pub(crate) json_path_misses: u64,
    pub(crate) json_schema_hits: u64,
    pub(crate) json_schema_misses: u64,
    pub(crate) tz_hits: u64,
    pub(crate) tz_misses: u64,
    pub(crate) like_plan_hits: u64,
    pub(crate) like_plan_misses: u64,
    pub(crate) regex_entries: u64,
    pub(crate) regex_bytes: u64,
    pub(crate) json_path_entries: u64,
    pub(crate) json_path_bytes: u64,
    pub(crate) json_schema_entries: u64,
    pub(crate) json_schema_bytes: u64,
    pub(crate) like_plan_entries: u64,
    pub(crate) like_plan_bytes: u64,
}

/// Counters for the timezone-spec resolve cache (the cache itself lives
/// next to `TzSpec` in `expr.rs`; the counters live here so
/// `wb_caches` / `SHOW ENGINE WB STATUS` surface it alongside the
/// other function caches).
pub(crate) fn note_tz_hit() {
    TZ_HITS.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn note_tz_miss() {
    TZ_MISSES.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn stats() -> FuncCacheStats {
    let (gtid_set_entries, gtid_set_bytes) = GTID_SET_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .fold((0u64, 0u64), |(entries, bytes), (_, value)| {
                (
                    entries + 1,
                    bytes.saturating_add(value.charged_bytes() as u64),
                )
            })
    });
    let (regex_entries, regex_bytes) = REGEX_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .fold((0_u64, 0_u64), |acc, (_, bucket)| {
                bucket.iter().fold(acc, |(entries, bytes), entry| {
                    (
                        entries + 1,
                        bytes.saturating_add(entry.regex.charged_bytes() as u64),
                    )
                })
            })
    });
    let (like_plan_entries, like_plan_bytes) = LIKE_PLAN_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .fold((0_u64, 0_u64), |acc, (_, bucket)| {
                bucket.iter().fold(acc, |(entries, bytes), entry| {
                    (
                        entries + 1,
                        bytes.saturating_add(entry.plan.charged_bytes() as u64),
                    )
                })
            })
    });
    let (json_path_entries, json_path_bytes) = JSON_PATH_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .fold((0_u64, 0_u64), |(entries, bytes), (_, path)| {
                (
                    entries + 1,
                    bytes.saturating_add(path.charged_bytes() as u64),
                )
            })
    });
    let (json_schema_entries, mut json_schema_bytes) = JSON_SCHEMA_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .fold((0_u64, 0_u64), |(entries, bytes), (_, validator)| {
                (
                    entries + 1,
                    bytes.saturating_add(validator.charged_bytes() as u64),
                )
            })
    });
    json_schema_bytes = json_schema_bytes.saturating_add(JSON_SCHEMA_TEXT_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .map(|(_, entry)| entry.charged_bytes() as u64)
            .sum::<u64>()
    }));
    json_schema_bytes = json_schema_bytes.saturating_add(JSON_SCHEMA_BINARY_CACHE.with(|cache| {
        cache
            .borrow()
            .iter()
            .map(|(_, entry)| entry.charged_bytes() as u64)
            .sum::<u64>()
    }));
    FuncCacheStats {
        gtid_set_hits: GTID_SET_HITS.load(Ordering::Relaxed),
        gtid_set_misses: GTID_SET_MISSES.load(Ordering::Relaxed),
        gtid_set_entries,
        gtid_set_bytes,
        regex_hits: REGEX_HITS.load(Ordering::Relaxed),
        regex_misses: REGEX_MISSES.load(Ordering::Relaxed),
        json_path_hits: JSON_PATH_HITS.load(Ordering::Relaxed),
        json_path_misses: JSON_PATH_MISSES.load(Ordering::Relaxed),
        json_schema_hits: JSON_SCHEMA_HITS.load(Ordering::Relaxed),
        json_schema_misses: JSON_SCHEMA_MISSES.load(Ordering::Relaxed),
        tz_hits: TZ_HITS.load(Ordering::Relaxed),
        tz_misses: TZ_MISSES.load(Ordering::Relaxed),
        like_plan_hits: LIKE_PLAN_HITS.load(Ordering::Relaxed),
        like_plan_misses: LIKE_PLAN_MISSES.load(Ordering::Relaxed),
        regex_entries,
        regex_bytes,
        json_path_entries,
        json_path_bytes,
        json_schema_entries,
        json_schema_bytes,
        like_plan_entries,
        like_plan_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gtid_parse_cache_keeps_validation_and_bounded_governed_entries() {
        let text = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-3:2-8";
        let first = cached_gtid_set(text).unwrap();
        let second = cached_gtid_set(text).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            &**first,
            &crate::engine::expr::parse_gtid_set_uncached(text).unwrap()
        );
        for text in ["invalid", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:0"] {
            assert!(cached_gtid_set(text).is_err());
        }
        for end in 1..=GTID_SET_CACHE_CAPACITY * 2 {
            cached_gtid_set(&format!("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-{end}")).unwrap();
        }
        assert!(stats().gtid_set_entries <= GTID_SET_CACHE_CAPACITY as u64);
    }

    #[test]
    fn cache_audit_hash_collisions_replace_instead_of_growing() {
        let old = cached_regex("^old$", "").unwrap();
        let hash = borrowed_hash(("^new$", ""));
        REGEX_CACHE.with(|cache| {
            cache.borrow_mut().put(
                hash,
                vec![RegexCacheEntry {
                    pattern: "^old$".into(),
                    match_type: String::new(),
                    regex: old,
                }],
            );
        });
        let new = cached_regex("^new$", "").unwrap();
        assert!(new.is_match("new"));
        assert!(!new.is_match("old"));
        REGEX_CACHE.with(|cache| assert_eq!(cache.borrow().peek(&hash).unwrap().len(), 1));

        let old = cached_like_plan("old%", None, None);
        let hash = borrowed_hash(("new%", None::<char>, None::<u16>));
        LIKE_PLAN_CACHE.with(|cache| {
            cache.borrow_mut().put(
                hash,
                vec![LikeCacheEntry {
                    pattern: "old%".into(),
                    escape: None,
                    collation_id: None,
                    plan: old.clone(),
                }],
            );
        });
        let new = cached_like_plan("new%", None, None);
        assert!(!Arc::ptr_eq(&old, &new));
        assert!(Arc::ptr_eq(&new, &cached_like_plan("new%", None, None)));
        LIKE_PLAN_CACHE.with(|cache| assert_eq!(cache.borrow().peek(&hash).unwrap().len(), 1));
    }

    #[test]
    fn regex_hit_returns_same_arc() {
        let a = cached_regex("^ab+c$", "").unwrap();
        let b = cached_regex("^ab+c$", "").unwrap();
        assert!(Arc::ptr_eq(&a, &b), "second lookup must be a cache hit");
        assert!(a.is_match("abbc"));
    }

    #[test]
    fn regex_match_type_is_part_of_key() {
        let cs = cached_regex("^abc$", "").unwrap();
        let ci = cached_regex("^abc$", "i").unwrap();
        assert!(!Arc::ptr_eq(&cs, &ci));
        assert!(!cs.is_match("ABC"));
        assert!(ci.is_match("ABC"));
    }

    #[test]
    fn regex_error_not_cached() {
        let err = cached_regex("(unclosed", "").unwrap_err();
        assert!(
            !err.message().contains('\n'),
            "protocol error text must stay on one line: {}",
            err.message()
        );
        // A subsequent good pattern still works.
        assert!(cached_regex("a+", "").is_ok());
    }

    #[test]
    fn regex_posix_character_classes_are_unicode_aware() {
        assert!(cached_regex("[[:lower:]]", "")
            .unwrap()
            .is_match("\u{00ff}"));
        assert!(cached_regex("[[:upper:]]", "")
            .unwrap()
            .is_match("\u{042a}"));
        assert!(cached_regex("[[:alpha:]]", "")
            .unwrap()
            .is_match("\u{0427}"));
    }

    #[test]
    fn json_path_hit_returns_same_arc() {
        let a = cached_json_path("$.a.b[0]").unwrap();
        let b = cached_json_path("$.a.b[0]").unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(!a.has_wildcard);
        let wild = cached_json_path("$[*]").unwrap();
        assert!(wild.has_wildcard);
    }

    #[test]
    fn json_path_error_propagates() {
        assert!(cached_json_path("no-dollar").is_err());
    }

    #[test]
    fn json_schema_hit_returns_same_arc() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": { "id": { "type": "integer" } }
        });
        let first = cached_json_schema(&schema).unwrap();
        let second = cached_json_schema(&schema).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.is_valid(&serde_json::json!({"id": 1})));
    }
    #[test]
    fn json_schema_cache_checks_the_complete_domain_before_reuse() {
        let object = serde_json::json!({"type":"object","properties":{"x":{"type":"integer"}}});
        let first = cached_json_schema(&object).unwrap();
        assert!(first.is_valid(&serde_json::json!({"x":1})));
        assert!(!first.is_valid(&serde_json::json!({"x":"1"})));
        let other_schema = serde_json::json!({
            "type":"object","properties":{"x":{"type":"string"}}
        });
        let other = cached_json_schema(&other_schema).unwrap();
        assert!(!Arc::ptr_eq(&first, &other));
        assert!(other.is_valid(&serde_json::json!({"x":"1"})));
        assert!(!other.is_valid(&serde_json::json!({"x":1})));
        let again = cached_json_schema(&object).unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert!(!again.is_valid(&serde_json::json!({"x":"1"})));
    }
    #[test]
    fn json_schema_text_cache_reuses_only_the_validated_input() {
        let text = r#" { "type": "object", "properties": { "x": { "type": "integer" } } } "#;
        let schema = serde_json::from_str(text).unwrap();
        let compiled =
            cached_json_schema_with_input(&schema, Some(JsonSchemaInput::Text(text))).unwrap();
        let hit = lookup_json_schema_input(JsonSchemaInput::Text(text)).unwrap();
        assert!(Arc::ptr_eq(&compiled, &hit));
        let reformatted = text.trim();
        let same = cached_json_schema_with_input(&schema, Some(JsonSchemaInput::Text(reformatted)))
            .unwrap();
        assert!(Arc::ptr_eq(&compiled, &same));
        assert!(lookup_json_schema_input(JsonSchemaInput::Text(
            &text.replace("integer", "string")
        ))
        .is_none());
        assert!(!hit.is_valid(&serde_json::json!({"x":"1"})));
    }
    #[test]
    fn json_schema_text_index_does_not_pin_evicted_validators() {
        let text = r#"{"type":"object","properties":{"x":{"type":"integer"}}}"#;
        let schema = serde_json::from_str(text).unwrap();
        let compiled =
            cached_json_schema_with_input(&schema, Some(JsonSchemaInput::Text(text))).unwrap();
        let weak = Arc::downgrade(&compiled);
        JSON_SCHEMA_CACHE.with(|cache| cache.borrow_mut().clear());
        drop(compiled);
        assert!(weak.upgrade().is_none());
        assert!(lookup_json_schema_input(JsonSchemaInput::Text(text)).is_none());
    }
    #[test]
    fn json_schema_binary_index_shares_canonical_validation_without_key_aliasing() {
        let schema = serde_json::json!({"type":"object","properties":{"x":{"type":"integer"}}});
        let canonical = cached_json_schema(&schema).unwrap();
        let bytes = crate::engine::json::from_serde(&schema);
        let compiled =
            cached_json_schema_with_input(&schema, Some(JsonSchemaInput::Binary(&bytes))).unwrap();
        assert!(Arc::ptr_eq(&canonical, &compiled));
        let hit = lookup_json_schema_input(JsonSchemaInput::Binary(&bytes)).unwrap();
        assert!(Arc::ptr_eq(&compiled, &hit));
        let other = crate::engine::json::from_serde(&serde_json::json!({"type":"array"}));
        assert!(lookup_json_schema_input(JsonSchemaInput::Binary(&other)).is_none());
        assert!(!hit.is_valid(&serde_json::json!({"x":"1"})));
    }
}
