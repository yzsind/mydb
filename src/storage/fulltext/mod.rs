//! Full-text (FULLTEXT) index support, syntax-compatible with MySQL 8.0.
//!
//! ## Inverted index storage
//! Reuses the existing B-tree: one row of text emits multiple `(token-key, row_id)` inverted
//! entries (`KeyPart::String(token)`) after tokenization. Querying a token is a range scan
//! over its key, yielding every matching row_id. This choice lets fulltext indexes fully reuse
//! the existing index file format, DML maintenance, online DDL backfill and crash recovery, with little impact on the write path.
//!
//! ## Posting payload
//! An inverted entry's key looks like `[KeyPart::String(token), KeyPart::Bytes(payload)]`; the
//! second segment, encoded by [`payload::FtPayload`], carries per-(token, document) `doc_len` /
//! `tf` / positions. This gives natural-language scoring zero row lookups, phrase verification
//! from persisted positions, and **fully reuses** the existing leaf-page encoding / WAL / `insert_deferred` interfaces (`Bytes` is an existing `KeyPart`).
//!
//! ## Tokenizer consistency
//! Indexing and querying must use the same tokenization rules, or matches are missed. At DDL time
//! the current process's `MYDB_FT_*` settings are snapshotted into the index's
//! [`crate::storage::schema::FulltextMeta`] (ngram_size / min/max token size / stopwords);
//! the query side then uses [`tokenizer::build_tokenizer_from_meta`] to rebuild a same-rules
//! tokenizer from that snapshot — env changes across restarts can no longer mismatch historical indexes. Old indexes deserialize to `None` and use global defaults.
//!
//! ## Scoring
//! Relevance uses BM25 (the `bm25` submodule). Complete indexes, partial
//! indexes and heap oracles share document counts, total token length and
//! query-term frequencies from the same visible corpus. A bounded snapshot
//! cache retains these counts without retaining documents or posting lists.

pub(crate) mod bm25;
pub(crate) mod boolean;
pub(crate) mod payload;
mod runs;
pub(crate) mod tokenizer;

#[cfg(test)]
pub(crate) use tokenizer::build_tokenizer;
pub(crate) use tokenizer::{build_tokenizer_from_meta, snapshot_tokenizer_config_into, Tokenizer};

use crate::storage::RowId;
use crate::types::Value;
use std::borrow::Cow;

pub(crate) fn posting_text(value: &Value) -> Option<Cow<'_, str>> {
    match value {
        Value::String(text) => Some(Cow::Borrowed(text)),
        Value::SmallString(text) => Some(Cow::Borrowed(
            std::str::from_utf8(text).expect("valid SmallString UTF-8"),
        )),
        Value::Null => None,
        other => Some(Cow::Owned(other.to_display_string())),
    }
}

/// One decoded inverted-index posting for a `(token, document)` pair.
///
/// The position range addresses validated delta bytes in the owning batch.
/// A zero-length range requests phrase verification against the visible row.
#[derive(Debug, Clone, Copy)]
pub struct FtPosting {
    pub row_id: RowId,
    pub doc_len: u64,
    pub tf: u64,
    pub pos_start: usize,
    pub pos_len: usize,
}

/// A batch of postings for one token (or one prefix expansion) sharing a
/// single positions arena. Ordered as the B-tree returned them (i.e.
/// **payload-bytes order**, not row-id order — sort by `row_id` post-scan
/// when set operations are needed).
#[derive(Debug, Default, Clone)]
pub struct FtPostingBatch {
    pub postings: Vec<FtPosting>,
    pub positions_arena: Vec<u8>,
}
