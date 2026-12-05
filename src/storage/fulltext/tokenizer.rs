//! Full-text index tokenizer.
//!
//! The inverted index reuses the B-tree: the tokenizer splits a row of text into tokens, each encoded
//! into an index key (`KeyPart::String(token)`) that with the row's row_id forms an inverted item.
//! **The indexing side and the query side must use the same tokenizer and the same normalization
//! rules**, otherwise matches are missed (false negatives). Normalization follows the persisted column collation.
//!
//! Two tokenizers, matching MySQL 8.0:
//! - [`DefaultTokenizer`]: splits on Unicode non-alphanumeric boundaries, subject to min/max token size
//!   and stopword filtering. Suited to whitespace-delimited languages such as English. CJK text here
//!   falls into one overlong "token" (Chinese characters satisfy `is_alphanumeric()`), usually filtered
//!   out by max_token_size, so Chinese must use ngram.
//! - [`NgramTokenizer`]: `WITH PARSER ngram`, takes fixed-length n-grams (default 2) by sliding a window over `char`s,
//!   targeting CJK. Token length is always n, **not subject to min/max token size**.

use crate::util::env::process_bool as parse_env_bool;
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::OnceLock;

/// MySQL InnoDB's default English stopword list (`information_schema.INNODB_FT_DEFAULT_STOPWORD`).
const DEFAULT_STOPWORDS: &[&str] = &[
    "a", "about", "an", "are", "as", "at", "be", "by", "com", "de", "en", "for", "from", "how",
    "i", "in", "is", "it", "la", "of", "on", "or", "that", "the", "this", "to", "was", "what",
    "when", "where", "who", "will", "with", "und", "www",
];

/// The built-in English stopword list, exposed for
/// `information_schema.innodb_ft_default_stopword`.
pub(crate) fn default_stopwords() -> &'static [&'static str] {
    DEFAULT_STOPWORDS
}

fn stopword_set() -> &'static HashSet<&'static str> {
    static SET: OnceLock<HashSet<&'static str>> = OnceLock::new();
    SET.get_or_init(|| DEFAULT_STOPWORDS.iter().copied().collect())
}

/// Tokenizer configuration. Global defaults come from the `MYDB_FT_*` environment variables (process-level, cached on first access);
/// some fields (e.g. `ngram_size`) can be overridden per index by index metadata.
#[derive(Debug, Clone)]
pub struct TokenizerConfig {
    /// Minimum token length (in characters) kept by the default tokenizer. MySQL `innodb_ft_min_token_size`.
    pub min_token_size: usize,
    /// Maximum token length kept by the default tokenizer. MySQL `innodb_ft_max_token_size`.
    pub max_token_size: usize,
    /// Window size of the ngram tokenizer. MySQL `ngram_token_size`.
    pub ngram_size: usize,
    /// Whether default stopword filtering is enabled.
    pub use_stopwords: bool,
    pub preserve_case: bool,
}

impl TokenizerConfig {
    /// Read a configuration from the `MYDB_FT_*` environment variables (bypassing the global cache, for easy test overrides).
    pub fn from_env() -> Self {
        TokenizerConfig {
            min_token_size: parse_env_usize("MYDB_FT_MIN_TOKEN_SIZE", 3).max(1),
            max_token_size: parse_env_usize("MYDB_FT_MAX_TOKEN_SIZE", 84).max(1),
            ngram_size: parse_env_usize("MYDB_FT_NGRAM_SIZE", 2).max(1),
            use_stopwords: parse_env_bool("MYDB_FT_STOPWORDS", true),
            preserve_case: false,
        }
    }
}

/// Process-level global default configuration (`MYDB_FT_*`, cached on first access).
pub fn global_config() -> &'static TokenizerConfig {
    static CFG: OnceLock<TokenizerConfig> = OnceLock::new();
    CFG.get_or_init(TokenizerConfig::from_env)
}

fn parse_env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(default)
}

/// Full-text tokenizer. `tokenize` returns a **normalized (lowercased) and filtered** token sequence,
/// **preserving duplicates and order**: duplicates feed document-length / term-frequency statistics; the indexing side deduplicates before writing inverted items.
pub trait Tokenizer: Send + Sync {
    /// Fixed character width of an ngram index, when applicable.
    fn ngram_size(&self) -> Option<usize> {
        None
    }
    /// Normalize an unfiltered prefix without applying token-size limits.
    fn normalize_word(&self, word: &str) -> String {
        word.chars().flat_map(char::to_lowercase).collect()
    }
    /// Split a piece of text into normalized tokens (duplicates included, order preserved).
    fn tokenize(&self, text: &str) -> Vec<String>;
    /// Unfiltered words for exact phrase verification. Ngram tokenizers retain
    /// their established token adjacency semantics.
    fn raw_tokens(&self, text: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        let _ = self.visit_raw_tokens(text, &mut |token| {
            tokens.push(token.to_owned());
            ControlFlow::Continue(())
        });
        tokens
    }
    fn visit_raw_tokens(
        &self,
        text: &str,
        visit: &mut dyn FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()>;
    /// Raw word offsets must survive stopword and length filtering.
    fn positioned_tokens(&self, text: &str) -> (Vec<(String, u64)>, u64) {
        let tokens = self.tokenize(text);
        let extent = tokens.len() as u64;
        (
            tokens
                .into_iter()
                .enumerate()
                .map(|(i, t)| (t, i as u64))
                .collect(),
            extent,
        )
    }
    /// Visit indexed terms with their original word offsets. The returned
    /// extent includes filtered words and keeps multi-column offsets stable.
    fn visit_positioned_tokens<'a>(
        &self,
        text: &'a str,
        visit: &mut dyn FnMut(std::borrow::Cow<'a, str>, u64) -> Result<(), QueryError>,
    ) -> Result<u64, QueryError> {
        let (tokens, extent) = self.positioned_tokens(text);
        for (token, position) in tokens {
            visit(std::borrow::Cow::Owned(token), position)?;
        }
        Ok(extent)
    }
    fn visit_indexed_chunks(
        &self,
        input: &mut ChunkSource<'_>,
        visit: &mut TermVisitor<'_>,
    ) -> Result<u64, crate::types::QueryError>;
    /// MySQL `WITH PARSER` name: `""` for the default tokenizer (not displayed), `"ngram"` for ngram.
    /// SHOW CREATE TABLE / catalog use the persisted `FulltextMeta.parser` (no tokenizer rebuild
    /// needed), so this method currently serves only tokenizer self-description and tests.
    #[allow(dead_code)]
    fn parser_name(&self) -> &'static str;
}

type QueryError = crate::types::QueryError;
type ByteVisitor<'a> = dyn FnMut(&[u8]) -> Result<(), QueryError> + 'a;
pub(crate) type ChunkSource<'a> = dyn FnMut(&mut ByteVisitor<'_>) -> Result<(), QueryError> + 'a;
type TermVisitor<'a> = dyn FnMut(&str, u64) -> Result<(), QueryError> + 'a;

/// Feed UTF-8 into a tokenizer without copying complete input chunks. At
/// most three trailing bytes can remain between calls.
fn visit_utf8_chunks(
    input: &mut ChunkSource<'_>,
    mut visit: impl FnMut(&str) -> Result<(), QueryError>,
) -> Result<(), QueryError> {
    let invalid = || crate::error::catalog::ER_GET_ERRNO.error("invalid UTF-8 in FULLTEXT input");
    let mut tail = [0; 4];
    let mut tail_len = 0;
    input(&mut |mut bytes| {
        while tail_len != 0 && !bytes.is_empty() {
            tail[tail_len] = bytes[0];
            tail_len += 1;
            bytes = &bytes[1..];
            match std::str::from_utf8(&tail[..tail_len]) {
                Ok(text) => {
                    visit(text)?;
                    tail_len = 0;
                }
                Err(err) if err.error_len().is_none() && tail_len < tail.len() => {}
                Err(_) => return Err(invalid()),
            }
        }
        match std::str::from_utf8(bytes) {
            Ok(text) => visit(text),
            Err(err) if err.error_len().is_none() => {
                let (head, rest) = bytes.split_at(err.valid_up_to());
                visit(std::str::from_utf8(head).expect("validated UTF-8 prefix"))?;
                tail[..rest.len()].copy_from_slice(rest);
                tail_len = rest.len();
                Ok(())
            }
            Err(_) => Err(invalid()),
        }
    })?;
    if tail_len != 0 {
        return Err(invalid());
    }
    Ok(())
}

fn next_token_offset(offset: &mut u64) -> Result<u64, QueryError> {
    let current = *offset;
    *offset = current.checked_add(1).ok_or_else(|| {
        crate::error::catalog::ER_DATA_OUT_OF_RANGE.error("FULLTEXT token offset exceeds u64")
    })?;
    Ok(current)
}

/// Build a tokenizer from `parser_name` and an optional per-index `ngram_size`. `""` / unknown names → default tokenizer.
///
/// Only `ngram_size` supports per-index override; the rest use global defaults — **test use only**.
/// Production code must always go through [`build_tokenizer_from_meta`](build_tokenizer_from_meta): it
/// overrides ngram_size / min / max / stopwords from the index meta in one shot, preventing
/// build/query tokenization rules from diverging after an env change across restarts, which would silently cause false negatives.
#[cfg(test)]
pub fn build_tokenizer(parser_name: &str, ngram_size: Option<usize>) -> Box<dyn Tokenizer> {
    let cfg = global_config().clone();
    match parser_name {
        "ngram" => {
            let n = ngram_size.unwrap_or(cfg.ngram_size).max(1);
            Box::new(NgramTokenizer { n, cfg })
        }
        _ => Box::new(DefaultTokenizer { cfg }),
    }
}

/// Build a tokenizer from the index's persisted `FulltextMeta`. Any field that is `None` falls back
/// to the global `MYDB_FT_*` defaults (legacy-index compatibility); otherwise the value snapshotted
/// at DDL time in the meta is used. This is the entry the query and DML maintenance paths **must** go through — one shared set of rules keeps inverted items byte-identical.
pub fn build_tokenizer_from_meta(
    meta: &crate::storage::schema::FulltextMeta,
) -> Box<dyn Tokenizer> {
    let global = global_config();
    let cfg = TokenizerConfig {
        min_token_size: meta
            .min_token_size
            .map(|n| (n as usize).max(1))
            .unwrap_or(global.min_token_size),
        max_token_size: meta
            .max_token_size
            .map(|n| (n as usize).max(1))
            .unwrap_or(global.max_token_size),
        ngram_size: meta
            .ngram_size
            .map(|n| (n as usize).max(1))
            .unwrap_or(global.ngram_size),
        use_stopwords: meta.use_stopwords.unwrap_or(global.use_stopwords),
        preserve_case: meta
            .collation_id
            .and_then(crate::charset::resolve_collation_id)
            .is_some_and(|collation| collation.case_sensitive || collation.binary),
    };
    let tokenizer: Box<dyn Tokenizer> = match meta.parser.as_str() {
        "ngram" => Box::new(NgramTokenizer {
            n: cfg.ngram_size,
            cfg,
        }),
        _ => Box::new(DefaultTokenizer { cfg }),
    };
    match meta.collation_id {
        Some(collation_id) => Box::new(CollatedTokenizer {
            tokenizer,
            collation_id,
            ascii: ascii_weight_alphabet(collation_id),
        }),
        None => tokenizer,
    }
}

/// Fill unset tokenizer and posting-format settings at DDL time. Persisting
/// both keeps query tokenization and exact DML key reconstruction stable when
/// process defaults change. Explicit index settings and `parser` are preserved.
pub fn snapshot_tokenizer_config_into(meta: &mut crate::storage::schema::FulltextMeta) {
    let g = global_config();
    if meta.ngram_size.is_none() {
        meta.ngram_size = Some(g.ngram_size as u32);
    }
    if meta.min_token_size.is_none() {
        meta.min_token_size = Some(g.min_token_size as u32);
    }
    if meta.max_token_size.is_none() {
        meta.max_token_size = Some(g.max_token_size as u32);
    }
    if meta.use_stopwords.is_none() {
        meta.use_stopwords = Some(g.use_stopwords);
    }
    let payload = super::payload::config();
    if meta.positions.is_none() {
        meta.positions = Some(payload.positions);
    }
    if meta.position_gap.is_none() {
        meta.position_gap = Some(payload.position_gap);
    }
}

fn is_stopword(cfg: &TokenizerConfig, token: &str) -> bool {
    cfg.use_stopwords && stopword_set().contains(token)
}

/// Default (whitespace/punctuation) tokenizer.
pub struct DefaultTokenizer {
    cfg: TokenizerConfig,
}

impl Tokenizer for DefaultTokenizer {
    fn visit_indexed_chunks(
        &self,
        input: &mut ChunkSource<'_>,
        visit: &mut TermVisitor<'_>,
    ) -> Result<u64, QueryError> {
        let mut word = String::new();
        let mut chars = 0;
        let mut overlong = false;
        let mut extent = 0;
        let mut flush = |word: &mut String, chars: &mut usize, overlong: &mut bool| {
            if *chars != 0 || *overlong {
                let offset = next_token_offset(&mut extent)?;
                if !*overlong && *chars >= self.cfg.min_token_size && !is_stopword(&self.cfg, word)
                {
                    visit(word, offset)?;
                }
            }
            word.clear();
            *chars = 0;
            *overlong = false;
            Ok::<_, QueryError>(())
        };
        visit_utf8_chunks(input, |text| {
            for ch in text.chars() {
                if ch.is_alphanumeric() || ch == '_' {
                    let mut push = |ch| {
                        if chars == self.cfg.max_token_size {
                            overlong = true;
                        } else if !overlong {
                            chars += 1;
                            word.push(ch);
                        }
                    };
                    if self.cfg.preserve_case {
                        push(ch);
                    } else {
                        for lower in ch.to_lowercase() {
                            push(lower);
                        }
                    }
                } else {
                    flush(&mut word, &mut chars, &mut overlong)?;
                }
            }
            Ok(())
        })?;
        flush(&mut word, &mut chars, &mut overlong)?;
        Ok(extent)
    }
    fn normalize_word(&self, word: &str) -> String {
        if self.cfg.preserve_case {
            word.to_string()
        } else {
            word.chars().flat_map(char::to_lowercase).collect()
        }
    }
    fn tokenize(&self, text: &str) -> Vec<String> {
        self.positioned_tokens(text)
            .0
            .into_iter()
            .map(|(token, _)| token)
            .collect()
    }

    fn visit_raw_tokens(
        &self,
        text: &str,
        visit: &mut dyn FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        for word in text
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .filter(|s| !s.is_empty())
        {
            if self.cfg.preserve_case {
                visit(word)?;
            } else {
                visit(&self.normalize_word(word))?;
            }
        }
        ControlFlow::Continue(())
    }

    fn positioned_tokens(&self, text: &str) -> (Vec<(String, u64)>, u64) {
        let mut tokens = Vec::new();
        let extent = self
            .visit_positioned_tokens(text, &mut |token, position| {
                tokens.push((token.into_owned(), position));
                Ok(())
            })
            .expect("collecting tokens is infallible");
        (tokens, extent)
    }
    fn visit_positioned_tokens<'a>(
        &self,
        text: &'a str,
        visit: &mut dyn FnMut(std::borrow::Cow<'a, str>, u64) -> Result<(), QueryError>,
    ) -> Result<u64, QueryError> {
        use std::borrow::Cow;
        let mut extent = 0;
        for word in text
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .filter(|s| !s.is_empty())
        {
            let position = extent;
            extent += 1;
            let token = if word.is_ascii() {
                if word.len() < self.cfg.min_token_size || word.len() > self.cfg.max_token_size {
                    continue;
                }
                if !self.cfg.preserve_case && word.bytes().any(|b| b.is_ascii_uppercase()) {
                    Cow::Owned(word.to_ascii_lowercase())
                } else {
                    Cow::Borrowed(word)
                }
            } else {
                // Lowercasing can expand a character, but never removes one.
                // Drop an overlong word before allocating its normalized form.
                if word
                    .chars()
                    .take(self.cfg.max_token_size.saturating_add(1))
                    .count()
                    > self.cfg.max_token_size
                {
                    continue;
                }
                if self.cfg.preserve_case {
                    Cow::Borrowed(word)
                } else {
                    Cow::Owned(word.chars().flat_map(char::to_lowercase).collect())
                }
            };
            let len = if token.is_ascii() {
                token.len()
            } else {
                token.chars().count()
            };
            if len >= self.cfg.min_token_size
                && len <= self.cfg.max_token_size
                && !is_stopword(&self.cfg, &token)
            {
                visit(token, position)?;
            }
        }
        Ok(extent)
    }

    fn parser_name(&self) -> &'static str {
        ""
    }
}

/// Keep ordinary ASCII terms readable and compact while encoding other
/// comparison weights injectively. Prefixes end at complete weight units.
struct AsciiWeightAlphabet {
    single: [Option<char>; 256],
    pairs: std::collections::HashMap<[u8; 2], char>,
    triples: std::collections::HashMap<[u8; 3], char>,
}
fn ascii_weight_alphabet(id: u16) -> std::sync::Arc<AsciiWeightAlphabet> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    static CACHE: OnceLock<Mutex<HashMap<u16, Arc<AsciiWeightAlphabet>>>> = OnceLock::new();
    let mut cache = CACHE.get_or_init(Default::default).lock().unwrap();
    Arc::clone(cache.entry(id).or_insert_with(|| {
        let mut alphabet = AsciiWeightAlphabet {
            single: [None; 256],
            pairs: HashMap::new(),
            triples: HashMap::new(),
        };
        for byte in (b'a'..=b'z')
            .chain(b'A'..=b'Z')
            .chain(b'0'..=b'9')
            .chain([b'_'])
        {
            let mut weight = Vec::new();
            crate::charset::collation_search_key_by_id_into(
                id,
                &char::from(byte).to_string(),
                &mut weight,
            );
            match weight.as_slice() {
                [a] => {
                    alphabet.single[usize::from(*a)].get_or_insert(char::from(byte));
                }
                [a, b] => {
                    alphabet.pairs.entry([*a, *b]).or_insert(char::from(byte));
                }
                [a, b, c] => {
                    alphabet
                        .triples
                        .entry([*a, *b, *c])
                        .or_insert(char::from(byte));
                }
                _ => {}
            }
        }
        Arc::new(alphabet)
    }))
}
struct CollatedTokenizer {
    tokenizer: Box<dyn Tokenizer>,
    collation_id: u16,
    ascii: std::sync::Arc<AsciiWeightAlphabet>,
}
impl CollatedTokenizer {
    fn normalize(&self, token: &str) -> String {
        if crate::charset::resolve_collation_id(self.collation_id).is_some_and(|info| info.binary) {
            return token.to_string();
        }
        let mut bytes = Vec::new();
        crate::charset::collation_search_key_by_id_into(self.collation_id, token, &mut bytes);
        let mut output = String::with_capacity(token.len());
        if !self.ascii.pairs.is_empty() && self.ascii.single.iter().all(Option::is_none) {
            for unit in bytes.chunks_exact(2) {
                if let Some(ch) = self.ascii.pairs.get(&[unit[0], unit[1]]) {
                    output.push(*ch);
                } else {
                    for byte in unit {
                        output.push(char::from_u32(0xe000 + u32::from(*byte)).unwrap());
                    }
                }
            }
            return output;
        }
        let mut offset = 0;
        while offset < bytes.len() {
            if let Some(ch) = self.ascii.single[usize::from(bytes[offset])] {
                output.push(ch);
                offset += 1;
            } else if let Some(ch) = bytes
                .get(offset..offset + 2)
                .and_then(|pair| self.ascii.pairs.get(&[pair[0], pair[1]]))
            {
                output.push(*ch);
                offset += 2;
            } else if let Some(ch) = bytes
                .get(offset..offset + 3)
                .and_then(|triple| self.ascii.triples.get(&[triple[0], triple[1], triple[2]]))
            {
                output.push(*ch);
                offset += 3;
            } else {
                output.push(char::from_u32(0xe000 + u32::from(bytes[offset])).unwrap());
                offset += 1;
            }
        }
        output
    }
}
impl Tokenizer for CollatedTokenizer {
    fn visit_indexed_chunks(
        &self,
        input: &mut ChunkSource<'_>,
        visit: &mut TermVisitor<'_>,
    ) -> Result<u64, QueryError> {
        self.tokenizer
            .visit_indexed_chunks(input, &mut |term, offset| {
                visit(&self.normalize(term), offset)
            })
    }
    fn ngram_size(&self) -> Option<usize> {
        self.tokenizer.ngram_size()
    }
    fn normalize_word(&self, word: &str) -> String {
        self.normalize(&self.tokenizer.normalize_word(word))
    }
    fn tokenize(&self, text: &str) -> Vec<String> {
        self.tokenizer
            .tokenize(text)
            .into_iter()
            .map(|token| self.normalize(&token))
            .collect()
    }
    fn visit_raw_tokens(
        &self,
        text: &str,
        visit: &mut dyn FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        self.tokenizer
            .visit_raw_tokens(text, &mut |token| visit(&self.normalize(token)))
    }
    fn positioned_tokens(&self, text: &str) -> (Vec<(String, u64)>, u64) {
        let (tokens, extent) = self.tokenizer.positioned_tokens(text);
        (
            tokens
                .into_iter()
                .map(|(token, pos)| (self.normalize(&token), pos))
                .collect(),
            extent,
        )
    }
    fn visit_positioned_tokens<'a>(
        &self,
        text: &'a str,
        visit: &mut dyn FnMut(std::borrow::Cow<'a, str>, u64) -> Result<(), QueryError>,
    ) -> Result<u64, QueryError> {
        self.tokenizer
            .visit_positioned_tokens(text, &mut |token, position| {
                visit(std::borrow::Cow::Owned(self.normalize(&token)), position)
            })
    }
    fn parser_name(&self) -> &'static str {
        self.tokenizer.parser_name()
    }
}

/// ngram tokenizer (CJK).
pub struct NgramTokenizer {
    n: usize,
    cfg: TokenizerConfig,
}

impl NgramTokenizer {
    fn visit_ngrams<B>(
        &self,
        text: &str,
        mut visit: impl FnMut(String) -> ControlFlow<B>,
    ) -> ControlFlow<B> {
        let mut window = std::collections::VecDeque::<char>::new();
        let mut push = |ch, window: &mut std::collections::VecDeque<char>| {
            window.push_back(ch);
            if window.len() == self.n {
                let token: String = window.iter().collect();
                window.pop_front();
                if !is_stopword(&self.cfg, &token) {
                    return visit(token);
                }
            }
            ControlFlow::Continue(())
        };
        for ch in text.chars() {
            if !ch.is_alphanumeric() {
                window.clear();
            } else if self.cfg.preserve_case {
                push(ch, &mut window)?;
            } else {
                for lower in ch.to_lowercase() {
                    push(lower, &mut window)?;
                }
            }
        }
        ControlFlow::Continue(())
    }
}

impl Tokenizer for NgramTokenizer {
    fn visit_indexed_chunks(
        &self,
        input: &mut ChunkSource<'_>,
        visit: &mut TermVisitor<'_>,
    ) -> Result<u64, QueryError> {
        let mut window = std::collections::VecDeque::new();
        let mut term = String::new();
        let mut extent = 0;
        visit_utf8_chunks(input, |text| {
            for ch in text.chars() {
                if !ch.is_alphanumeric() {
                    window.clear();
                    continue;
                }
                let mut push = |ch| {
                    window.push_back(ch);
                    if window.len() == self.n {
                        term.clear();
                        term.extend(window.iter());
                        window.pop_front();
                        if !is_stopword(&self.cfg, &term) {
                            visit(&term, next_token_offset(&mut extent)?)?;
                        }
                    }
                    Ok::<_, QueryError>(())
                };
                if self.cfg.preserve_case {
                    push(ch)?;
                } else {
                    for lower in ch.to_lowercase() {
                        push(lower)?;
                    }
                }
            }
            Ok(())
        })?;
        Ok(extent)
    }
    fn ngram_size(&self) -> Option<usize> {
        Some(self.n)
    }
    fn normalize_word(&self, word: &str) -> String {
        if self.cfg.preserve_case {
            word.to_string()
        } else {
            word.chars().flat_map(char::to_lowercase).collect()
        }
    }
    fn tokenize(&self, text: &str) -> Vec<String> {
        let mut out = Vec::new();
        let _ = self.visit_ngrams(text, |token| {
            out.push(token);
            ControlFlow::<()>::Continue(())
        });
        out
    }

    fn visit_raw_tokens(
        &self,
        text: &str,
        visit: &mut dyn FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        self.visit_ngrams(text, |token| visit(&token))
    }

    fn visit_positioned_tokens<'a>(
        &self,
        text: &'a str,
        visit: &mut dyn FnMut(std::borrow::Cow<'a, str>, u64) -> Result<(), QueryError>,
    ) -> Result<u64, QueryError> {
        let mut position = 0;
        let flow = self.visit_ngrams(text, |token| {
            if let Err(err) = visit(std::borrow::Cow::Owned(token), position) {
                return ControlFlow::Break(err);
            }
            position += 1;
            ControlFlow::Continue(())
        });
        match flow {
            ControlFlow::Continue(()) => Ok(position),
            ControlFlow::Break(err) => Err(err),
        }
    }

    fn parser_name(&self) -> &'static str {
        "ngram"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positioned_visitors_abort_on_the_first_error() {
        for parser in ["", "ngram"] {
            for collation_id in [None, Some(255)] {
                let meta = crate::storage::schema::FulltextMeta {
                    parser: parser.to_owned(),
                    collation_id,
                    ..Default::default()
                };
                let tokenizer = build_tokenizer_from_meta(&meta);
                let mut calls = 0;
                let result =
                    tokenizer.visit_positioned_tokens("quartz rotor zebra", &mut |_, _| {
                        calls += 1;
                        Err(crate::error::catalog::ER_QUERY_INTERRUPTED.error("test cancellation"))
                    });
                assert_eq!(result.unwrap_err().code(), 1317);
                assert_eq!(calls, 1);
            }
        }
    }

    #[test]
    fn fulltext_stream_chunks_preserve_tokens_and_offsets() {
        let input = "a AND naïve İSTANBUL alphabet alpha_beta 中文词 北京 ΑΒΓ𐐀";
        for parser in ["", "ngram"] {
            for collation_id in [None, Some(45), Some(255)] {
                let meta = crate::storage::schema::FulltextMeta {
                    parser: parser.into(),
                    collation_id,
                    max_token_size: Some(8),
                    ngram_size: Some(2),
                    use_stopwords: Some(true),
                    ..Default::default()
                };
                let tokenizer = build_tokenizer_from_meta(&meta);
                let expected = tokenizer.positioned_tokens(input);
                for size in [1, 2, 3, 5, 11, 64] {
                    let mut actual = Vec::new();
                    let extent = tokenizer
                        .visit_indexed_chunks(
                            &mut |visit| input.as_bytes().chunks(size).try_for_each(visit),
                            &mut |term, offset| {
                                actual.push((term.to_owned(), offset));
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert_eq!(
                        (actual, extent),
                        expected,
                        "{parser}/{collation_id:?}/{size}"
                    );
                }
            }
        }
        assert!(default_tok()
            .visit_indexed_chunks(&mut |visit| visit(&[0xe2, 0x82]), &mut |_, _| Ok(()),)
            .is_err());
    }

    fn default_tok() -> DefaultTokenizer {
        DefaultTokenizer {
            cfg: TokenizerConfig {
                min_token_size: 3,
                max_token_size: 84,
                ngram_size: 2,
                use_stopwords: true,
                preserve_case: false,
            },
        }
    }

    fn ngram_tok(n: usize) -> NgramTokenizer {
        NgramTokenizer {
            n,
            cfg: TokenizerConfig {
                min_token_size: 3,
                max_token_size: 84,
                ngram_size: n,
                use_stopwords: false,
                preserve_case: false,
            },
        }
    }

    #[test]
    fn default_lowercases_and_splits() {
        // Filter stopword the; retain other words lowercased.
        assert_eq!(
            default_tok().tokenize("The Quick Brown FOX!"),
            vec!["quick", "brown", "fox"]
        );
    }

    #[test]
    fn default_filters_short_and_stopwords() {
        // Only short words or stopwords yields no tokens.
        assert!(default_tok().tokenize("a an be of to").is_empty());
        // Two-character ox is below minimum length three and is filtered.
        assert_eq!(default_tok().tokenize("ox cat"), vec!["cat"]);
    }

    #[test]
    fn default_preserves_duplicates_and_order() {
        assert_eq!(
            default_tok().tokenize("cat dog cat"),
            vec!["cat", "dog", "cat"]
        );
    }

    #[test]
    fn ngram_cjk_sliding_window() {
        // Multibyte-safe slicing uses characters, not bytes.
        assert_eq!(ngram_tok(2).tokenize("数据库"), vec!["数据", "据库"]);
        assert_eq!(
            ngram_tok(2).tokenize("全文检索"),
            vec!["全文", "文检", "检索"]
        );
    }

    #[test]
    fn ngram_segments_on_non_alnum() {
        // Split at whitespace/punctuation, then generate ngrams independently inside each segment.
        assert_eq!(ngram_tok(2).tokenize("数据 检索"), vec!["数据", "检索"]);
    }

    #[test]
    fn ngram_short_segment_yields_nothing() {
        // Segments shorter than n emit nothing.
        assert!(ngram_tok(2).tokenize("我").is_empty());
        assert_eq!(ngram_tok(2).tokenize("我们好"), vec!["我们", "们好"]);
    }

    #[test]
    fn ngram_lowercases_ascii() {
        assert_eq!(ngram_tok(2).tokenize("AB"), vec!["ab"]);
    }
}
