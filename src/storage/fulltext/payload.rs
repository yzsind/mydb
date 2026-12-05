//! Sidecar payload for FULLTEXT inverted entries (per-(token, document)).
//!
//! The inverted index still reuses the B-tree: one row of text emits multiple inverted entries
//! after tokenization. In Phase 1 the value was a bare `RowId`; the `tf` / document length `|D|`
//! needed by BM25 and the positions needed by phrases were recomputed via row lookups at query
//! time. This module encodes those statistics into the inverted key's **second `Bytes` segment** (`[KeyPart::String(token), KeyPart::Bytes(payload)]`), so that:
//! - natural-language scoring takes `tf` / `doc_len` directly from the posting — zero row lookups, zero re-tokenization;
//! - phrase/proximity checks verify against persisted positions — zero row lookups;
//! - UPDATE maintenance reuses the existing "old∖new / new∖old" diff — with the payload in the key,
//!   an unchanged token whose positions/tf changed naturally yields a different key, which the diff detects.
//!
//! Placing the payload in the key rather than the B-tree value is meant to **fully reuse** the
//! existing leaf-page encoding, WAL record format, and `insert_deferred`/`delete_deferred`
//! interfaces (`Bytes` is an existing `KeyPart`), without touching the highly optimized compact
//! leaf codec and without bumping `WAL_VERSION`. See [`super`] for the module-level doc.
//!
//! ## Encoding (self-describing, no separate header byte)
//! ```text
//! varint(doc_len)            # total token count |D| of the document under the indexed column set (no inter-column gap)
//! varint(tf)                 # occurrences of this token in the document (== positions.len())
//! [ varint(pos_0)            # when positions are stored: first position, absolute
//!   varint(pos_1 - pos_0)    #               the remaining deltas (positions ascending, small gaps)
//!   ... ]                    # tf entries in total; the whole block is omitted when positions are off
//! ```
//! The persisted FulltextMeta determines whether positions are required. Remaining
//! bytes alone cannot distinguish disabled positions from a truncated posting.

use crate::util::env::process_bool as parse_env_bool;
use std::borrow::Cow;
use std::path::Path;
use std::sync::OnceLock;

pub(super) const MAX_NORMALIZED_TOKEN_BYTES: usize = 4 * 1024;
const DOCUMENT_RUN_BYTES: usize = 2 * 1024 * 1024;

fn validate_posting_key(token: &str, payload_len: usize) -> Result<(), crate::types::QueryError> {
    // A part-count byte and two tagged, length-prefixed parts. The direct
    // builder may use the long Bytes tag even for a short payload.
    if token.len() > MAX_NORMALIZED_TOKEN_BYTES
        || 11usize
            .saturating_add(token.len())
            .saturating_add(payload_len)
            > crate::storage::BTREE_MAX_PAGE_KEY_BYTES
    {
        return Err(posting_too_large());
    }
    Ok(())
}

#[derive(Debug, Default)]
pub(super) struct PendingPosting {
    pub(super) frequency: u64,
    pub(super) last_position: u64,
    pub(super) deltas: smallvec::SmallVec<[u8; 8]>,
}

impl PendingPosting {
    pub(super) fn append(&mut self, term: &str, following: Self) -> Result<(), QueryError> {
        self.frequency = checked_document_add(self.frequency, following.frequency)?;
        if !following.deltas.is_empty() {
            let mut offset = 0;
            let first =
                read_varint_u64(&following.deltas, &mut offset).ok_or_else(corrupt_payload)?;
            let delta = first
                .checked_sub(self.last_position)
                .filter(|delta| *delta != 0)
                .ok_or_else(corrupt_payload)?;
            write_varint_bytes(|byte| self.deltas.push(byte), delta);
            self.deltas.extend_from_slice(&following.deltas[offset..]);
            self.last_position = following.last_position;
            validate_posting_key(term, self.deltas.len() + 2)?;
        }
        Ok(())
    }
}

/// Encode the same posting for row maintenance and the sorted bulk build.
/// Count-only indexes never collect a position array. Positional indexes
/// accumulate the encoded deltas directly and enforce the page budget before
/// retaining more bytes for a term that cannot fit in the current format.
pub(crate) fn build_postings<'a>(
    tokenizer: &dyn super::Tokenizer,
    config: &FtPayloadConfig,
    texts: &'a [Option<Cow<'_, str>>],
    emit: impl FnMut(Cow<'a, str>, &[u8]) -> Result<(), crate::types::QueryError>,
) -> Result<(), crate::types::QueryError> {
    let mut builder = PostingBuilder::new(config);
    for (column, text) in texts.iter().enumerate() {
        if let Some(text) = text {
            builder.add_inline(tokenizer, column, text)?;
        }
    }
    builder.finish(emit)
}

type QueryError = crate::types::QueryError;

pub(crate) struct PostingBuilder<'a> {
    terms: hashbrown::HashMap<Cow<'a, str>, PendingPosting, ahash::RandomState>,
    config: FtPayloadConfig,
    doc_len: u64,
    next_position: u64,
    stream_charge: Option<StreamPostingCharge>,
    spill_dir: Option<&'a Path>,
    runs: Option<super::runs::PostingRuns>,
    resident: usize,
}

struct StreamPostingCharge {
    charge: crate::engine::executor::mem_budget::ControlledMemoryCharge,
    remaining: usize,
}

impl StreamPostingCharge {
    fn reserve(&mut self, bytes: usize) -> Result<(), QueryError> {
        if bytes > self.remaining {
            const GRANULARITY: usize = 64 * 1024;
            let increase = (bytes - self.remaining).div_ceil(GRANULARITY) * GRANULARITY;
            self.charge.try_grow(increase)?;
            self.remaining += increase;
        }
        self.remaining -= bytes;
        Ok(())
    }

    fn clear(&mut self, resident: usize) {
        let charged = self.remaining + resident;
        self.charge.shrink(charged);
        self.remaining = 0;
    }
}

impl<'a> PostingBuilder<'a> {
    pub(crate) fn new(config: &FtPayloadConfig) -> Self {
        Self {
            terms: hashbrown::HashMap::with_capacity_and_hasher(16, ahash::RandomState::new()),
            config: *config,
            doc_len: 0,
            next_position: 0,
            stream_charge: None,
            spill_dir: None,
            runs: None,
            resident: 0,
        }
    }

    pub(crate) fn with_spill(config: &FtPayloadConfig, data_dir: &'a Path) -> Self {
        let mut builder = Self::new(config);
        builder.spill_dir = Some(data_dir);
        builder
    }

    fn charge(&mut self, bytes: usize) -> Result<(), QueryError> {
        if bytes == 0 || (self.spill_dir.is_none() && self.stream_charge.is_none()) {
            return Ok(());
        }
        self.ensure_charge()?.reserve(bytes)?;
        self.resident += bytes;
        Ok(())
    }

    fn ensure_charge(&mut self) -> Result<&mut StreamPostingCharge, QueryError> {
        if self.stream_charge.is_none() {
            use crate::engine::executor::mem_budget::{
                ControlledMemoryCategory, ControlledMemoryCharge,
            };
            self.stream_charge = Some(StreamPostingCharge {
                charge: ControlledMemoryCharge::try_new(
                    ControlledMemoryCategory::StorageScratch,
                    0,
                )?,
                remaining: 0,
            });
        }
        Ok(self
            .stream_charge
            .as_mut()
            .expect("posting budget installed"))
    }

    fn flush_if_full(&mut self) -> Result<(), QueryError> {
        if self.spill_dir.is_some() && self.resident >= DOCUMENT_RUN_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), QueryError> {
        if self.terms.is_empty() {
            return Ok(());
        }
        let data_dir = self.spill_dir.expect("posting spill directory installed");
        if self.runs.is_none() {
            self.runs = Some(super::runs::PostingRuns::new(data_dir)?);
        }
        let mut terms = std::mem::take(&mut self.terms)
            .into_iter()
            .collect::<Vec<_>>();
        terms.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        self.runs
            .as_mut()
            .expect("posting runs installed")
            .push(terms.into_iter())?;
        if let Some(charge) = &mut self.stream_charge {
            charge.clear(self.resident);
        }
        self.resident = 0;
        Ok(())
    }

    fn start_column(&mut self, column: usize) -> Result<(), QueryError> {
        if column > 0 {
            self.next_position =
                checked_document_add(self.next_position, u64::from(self.config.position_gap))?;
        }
        Ok(())
    }

    fn count_position(&mut self, offset: u64) -> Result<u64, QueryError> {
        self.doc_len = checked_document_add(self.doc_len, 1)?;
        let position = checked_document_add(self.next_position, offset)?;
        if self.doc_len & 4095 == 0 {
            crate::engine::cancel::check_cancelled()?;
        }
        Ok(position)
    }

    fn record(&mut self, token: Cow<'a, str>, offset: u64) -> Result<(), QueryError> {
        let position = self.count_position(offset)?;
        validate_posting_key(&token, 0)?;
        let token_len = token.len();
        if self.spill_dir.is_some() && !self.terms.contains_key(token.as_ref()) {
            self.charge(128 + token_len)?;
        }
        let posting = self.terms.entry(token).or_default();
        let old_capacity = posting.deltas.capacity();
        Self::record_position(posting, token_len, position, self.config.positions)?;
        let growth = posting.deltas.capacity() - old_capacity;
        self.charge(growth)?;
        self.flush_if_full()
    }

    fn record_position(
        posting: &mut PendingPosting,
        token_len: usize,
        position: u64,
        store_positions: bool,
    ) -> Result<(), QueryError> {
        posting.frequency += 1;
        if store_positions {
            let delta = position
                .checked_sub(posting.last_position)
                .ok_or_else(corrupt_payload)?;
            posting.last_position = position;
            write_varint_bytes(|byte| posting.deltas.push(byte), delta);
            if 13 + token_len + posting.deltas.len() > crate::storage::BTREE_MAX_PAGE_KEY_BYTES {
                return Err(posting_too_large());
            }
        }
        Ok(())
    }

    pub(crate) fn add_inline(
        &mut self,
        tokenizer: &dyn super::Tokenizer,
        column: usize,
        text: &'a str,
    ) -> Result<(), QueryError> {
        self.start_column(column)?;
        let extent = tokenizer
            .visit_positioned_tokens(text, &mut |token, offset| self.record(token, offset))?;
        self.next_position = checked_document_add(self.next_position, extent)?;
        Ok(())
    }

    pub(crate) fn add_stream(
        &mut self,
        tokenizer: &dyn super::Tokenizer,
        column: usize,
        input: &mut super::tokenizer::ChunkSource<'_>,
    ) -> Result<(), QueryError> {
        self.start_column(column)?;
        // Index-build workers have no inherited SQL query budget.
        self.ensure_charge()?;
        let extent = tokenizer.visit_indexed_chunks(input, &mut |token, offset| {
            let position = self.count_position(offset)?;
            if !self.terms.contains_key(token) {
                validate_posting_key(token, 0)?;
                self.charge(128 + token.len())?;
                self.terms
                    .insert(Cow::Owned(token.to_owned()), PendingPosting::default());
            }
            let posting = self.terms.get_mut(token).expect("posting inserted");
            let old = posting.deltas.capacity();
            Self::record_position(posting, token.len(), position, self.config.positions)?;
            let growth = posting.deltas.capacity() - old;
            self.charge(growth)?;
            self.flush_if_full()
        })?;
        self.next_position = checked_document_add(self.next_position, extent)?;
        Ok(())
    }

    pub(crate) fn finish(
        mut self,
        mut emit: impl FnMut(Cow<'a, str>, &[u8]) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let mut payload = Vec::new();
        let doc_len = self.doc_len;
        let mut write = |token: Cow<'a, str>, posting: PendingPosting| {
            payload.clear();
            write_varint(&mut payload, doc_len);
            write_varint(&mut payload, posting.frequency);
            payload.extend_from_slice(&posting.deltas);
            validate_posting_key(&token, payload.len())?;
            emit(token, &payload)
        };
        if self.runs.is_some() {
            self.flush()?;
            return self
                .runs
                .take()
                .expect("posting runs installed")
                .finish(|word, p| write(Cow::Owned(word), p));
        }
        for (token, posting) in self.terms {
            write(token, posting)?;
        }
        Ok(())
    }

    pub(crate) fn document_length(&self) -> u64 {
        self.doc_len
    }

    pub(crate) fn count_document_term(&mut self, term: String) -> Result<(), QueryError> {
        debug_assert!(!self.config.positions);
        self.record(Cow::Owned(term), 0)
    }
}

fn posting_too_large() -> crate::types::QueryError {
    crate::error::catalog::ER_TOO_BIG_ROWSIZE
        .error("encoded FULLTEXT posting is too large for a B-tree page separator")
}

/// The sidecar statistics of one inverted entry. Empty `positions` means this entry stored no
/// positions (positions off); phrase verification then falls back to row lookup + re-tokenization.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FtPayload {
    /// Document length |D|: total token count of the row under the indexed column set (with repeats, no inter-column gap).
    pub doc_len: u64,
    /// Term frequency tf: occurrences of this token in this row. Always `== positions.len()` (if positions were stored).
    pub tf: u64,
    /// Token positions in the document (ascending, including inter-column gaps). Empty = not stored.
    pub positions: Vec<u64>,
}

#[inline]
fn checked_document_add(base: u64, delta: u64) -> Result<u64, crate::types::QueryError> {
    base.checked_add(delta).ok_or_else(|| {
        crate::error::catalog::ER_DATA_OUT_OF_RANGE
            .error("FULLTEXT document length or token position exceeds the 64-bit index format")
    })
}

impl FtPayload {
    /// Encode as the `Bytes` key segment. With `with_positions=false`, only `doc_len`/`tf` are written.
    #[cfg(test)]
    pub fn encode(&self, with_positions: bool) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            4 + if with_positions {
                self.positions.len()
            } else {
                0
            },
        );
        write_varint(&mut out, self.doc_len);
        write_varint(&mut out, self.tf);
        if with_positions {
            let mut prev: u64 = 0;
            for (i, &p) in self.positions.iter().enumerate() {
                let delta = if i == 0 { p } else { p.wrapping_sub(prev) };
                write_varint(&mut out, delta);
                prev = p;
            }
        }
        out
    }

    /// Validate a persisted posting without allocating a positions array.
    #[inline]
    pub fn decode_scoring_only(
        bytes: &[u8],
        with_positions: bool,
    ) -> Result<(u64, u64), crate::types::QueryError> {
        // A complete one-byte stream has an exact, bounded position sum:
        // tf <= doc_len < 128 and every delta < 128. Validate every delta;
        // no positions are skipped or inferred from a truncated stream.
        if bytes.len() >= 2 && bytes[0] < 0x80 && bytes[1] < 0x80 {
            let doc_len = u64::from(bytes[0]);
            let tf = u64::from(bytes[1]);
            if tf == 0 || tf > doc_len {
                return Err(corrupt_payload());
            }
            if !with_positions {
                return if bytes.len() == 2 {
                    Ok((doc_len, tf))
                } else {
                    Err(corrupt_payload())
                };
            }
            if bytes.len() == tf as usize + 2 {
                let mut index = 2;
                while index < bytes.len() {
                    let delta = bytes[index];
                    if delta >= 0x80 || (index != 2 && delta == 0) {
                        return Err(corrupt_payload());
                    }
                    index += 1;
                }
                return Ok((doc_len, tf));
            }
        }
        Self::decode_checked(bytes, with_positions, |_| {}).ok_or_else(corrupt_payload)
    }

    /// Retain encoded positions for the phrase executor. Validate the whole
    /// posting before publishing the range into the batch.
    pub(crate) fn copy_position_stream(
        bytes: &[u8],
        arena: &mut Vec<u8>,
        with_positions: bool,
    ) -> Result<(u64, u64, usize, usize), crate::types::QueryError> {
        let (doc_len, tf) = Self::decode_scoring_only(bytes, with_positions)?;
        if !with_positions {
            return Ok((doc_len, tf, 0, 0));
        }
        let mut header = 0;
        read_varint_u64(bytes, &mut header).ok_or_else(corrupt_payload)?;
        read_varint_u64(bytes, &mut header).ok_or_else(corrupt_payload)?;
        let start = arena.len();
        arena.extend_from_slice(&bytes[header..]);
        Ok((doc_len, tf, start, bytes.len() - header))
    }

    /// Decode a complete posting; failed decoding never leaves partial positions.
    #[inline]
    pub fn decode_into_arena(
        bytes: &[u8],
        arena: &mut Vec<u64>,
        with_positions: bool,
    ) -> Result<(u64, u64, usize, usize), crate::types::QueryError> {
        let start = arena.len();
        match Self::decode_checked(bytes, with_positions, |position| arena.push(position)) {
            Some((doc_len, tf)) => {
                let count = arena.len() - start;
                Ok((doc_len, tf, start, count))
            }
            None => {
                arena.truncate(start);
                Err(corrupt_payload())
            }
        }
    }

    pub(crate) fn decode(
        bytes: &[u8],
        with_positions: bool,
    ) -> Result<FtPayload, crate::types::QueryError> {
        let mut positions = Vec::new();
        let (doc_len, tf, _, _) = Self::decode_into_arena(bytes, &mut positions, with_positions)?;
        Ok(FtPayload {
            doc_len,
            tf,
            positions,
        })
    }

    #[inline]
    fn decode_checked(
        bytes: &[u8],
        with_positions: bool,
        mut visit: impl FnMut(u64),
    ) -> Option<(u64, u64)> {
        let mut off = 0;
        let doc_len = read_varint_u64(bytes, &mut off)?;
        let tf = read_varint_u64(bytes, &mut off)?;
        if tf == 0 || tf > doc_len {
            return None;
        }
        if with_positions {
            // Each position consumes at least one byte. Reject impossible counts
            // before iterating or growing the caller's arena.
            if tf > bytes.len().saturating_sub(off) as u64 {
                return None;
            }
            let mut position = 0u64;
            for i in 0..tf {
                let delta = read_varint_u64(bytes, &mut off)?;
                if i != 0 && delta == 0 {
                    return None;
                }
                position = position.checked_add(delta)?;
                visit(position);
            }
        }
        if off != bytes.len() {
            return None;
        }
        Some((doc_len, tf))
    }
}

/// Monotone cursor over a validated delta stream. It retains one position
/// regardless of the number of occurrences of the term in the document.
pub(crate) struct PositionCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
    current: Option<u64>,
}

impl<'a> PositionCursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            offset: 0,
            current: None,
        }
    }

    pub(crate) fn advance(&mut self) -> Option<u64> {
        let delta = read_varint_u64(self.bytes, &mut self.offset)?;
        let next = self.current.unwrap_or(0).checked_add(delta)?;
        self.current = Some(next);
        Some(next)
    }

    pub(crate) fn seek_at_least(&mut self, target: u64) -> Option<u64> {
        while self.current.is_none_or(|position| position < target) {
            self.advance()?;
        }
        self.current
    }
}

/// LEB128 unsigned varint write.
pub(crate) fn write_varint(out: &mut Vec<u8>, v: u64) {
    write_varint_bytes(|byte| out.push(byte), v);
}

#[inline]
fn write_varint_bytes(mut emit: impl FnMut(u8), mut v: u64) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        emit(byte);
        if v == 0 {
            break;
        }
    }
}

fn corrupt_payload() -> crate::types::QueryError {
    crate::storage::error(
        crate::error::catalog::ER_INDEX_CORRUPT,
        "corrupt FULLTEXT posting payload",
    )
}

#[inline(always)]
fn read_varint_u64(buf: &[u8], off: &mut usize) -> Option<u64> {
    let first = *buf.get(*off)?;
    *off += 1;
    if first < 0x80 {
        return Some(u64::from(first));
    }
    let mut value = u64::from(first & 0x7f);
    let mut shift = 7;
    while shift <= 63 {
        let byte = *buf.get(*off)?;
        *off += 1;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            if byte == 0 {
                return None;
            }
            return Some(value);
        }
        shift += 7;
    }
    None
}

/// FULLTEXT payload configuration (process-wide, `MYDB_FT_*`, cached on first access).
#[derive(Debug, Clone, Copy)]
pub struct FtPayloadConfig {
    /// Whether positions are stored in inverted entries (when off, phrases fall back to row lookup). `MYDB_FT_POSITIONS`, default on.
    pub positions: bool,
    /// Position increment between columns of a multi-column FULLTEXT, preventing cross-column phrase hits. `MYDB_FT_POSITION_GAP`, default 100.
    pub position_gap: u32,
}

impl FtPayloadConfig {
    fn from_env() -> Self {
        FtPayloadConfig {
            positions: parse_env_bool("MYDB_FT_POSITIONS", true),
            position_gap: parse_env_u32("MYDB_FT_POSITION_GAP", 100).max(1),
        }
    }
}

/// Process-wide global payload configuration.
pub fn config() -> &'static FtPayloadConfig {
    static CFG: OnceLock<FtPayloadConfig> = OnceLock::new();
    CFG.get_or_init(FtPayloadConfig::from_env)
}

/// Resolve the persisted key format before consulting process defaults.
pub fn config_from_meta(meta: &crate::storage::schema::FulltextMeta) -> FtPayloadConfig {
    let defaults = config();
    FtPayloadConfig {
        positions: meta.positions.unwrap_or(defaults.positions),
        position_gap: meta.position_gap.unwrap_or(defaults.position_gap).max(1),
    }
}

/// The persisted definition determines whether a posting must contain positions.
pub(crate) fn stored_positions(index: &crate::storage::schema::IndexSchema) -> bool {
    index
        .fulltext
        .as_ref()
        .map(config_from_meta)
        .unwrap_or_else(|| *config())
        .positions
}

fn parse_env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fulltext_high_cardinality_runs_merge_positions_and_remove_spill_files() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let meta = crate::storage::schema::FulltextMeta::default();
        let tokenizer = crate::storage::fulltext::build_tokenizer_from_meta(&meta);
        let cfg = FtPayloadConfig {
            positions: true,
            position_gap: 1,
        };
        let group = 16_384;
        let groups = super::super::runs::FAN_IN + 2;
        let mut builder = PostingBuilder::with_spill(&cfg, dir.path());
        builder
            .add_stream(tokenizer.as_ref(), 0, &mut |visit| {
                let mut bytes = String::new();
                for g in 0..groups {
                    bytes.clear();
                    bytes.push_str("anchor ");
                    for term in (g * group)..((g + 1) * group) {
                        use std::fmt::Write;
                        write!(&mut bytes, "term{term:06} ").unwrap();
                    }
                    for chunk in bytes.as_bytes().chunks(997) {
                        visit(chunk)?;
                    }
                }
                Ok(())
            })
            .unwrap();
        let tmp = crate::storage::naming::system_tmp_dir(dir.path());
        assert!(tmp.read_dir().unwrap().next().is_some());
        let mut seen = 0;
        builder
            .finish(|token, bytes| {
                let posting = FtPayload::decode(bytes, true)?;
                assert_eq!(posting.doc_len, ((group + 1) * groups) as u64);
                if token == "anchor" {
                    assert_eq!(
                        posting.positions,
                        (0..groups)
                            .map(|g| (g * (group + 1)) as u64)
                            .collect::<Vec<_>>()
                    );
                } else {
                    assert_eq!(posting.tf, 1);
                    let index = token[4..].parse::<usize>().unwrap();
                    assert_eq!(posting.positions, vec![(index + index / group + 1) as u64]);
                }
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, group * groups + 1);
        assert!(tmp.read_dir().unwrap().next().is_none());
    }

    #[test]
    fn document_position_arithmetic_checks_u64_overflow() {
        assert_eq!(checked_document_add(u32::MAX.into(), 1).unwrap(), 1 << 32);
        assert_eq!(checked_document_add(u64::MAX, 0).unwrap(), u64::MAX);
        assert_eq!(checked_document_add(u64::MAX, 1).unwrap_err().code(), 1690);
    }

    #[test]
    fn postings_preserve_wide_counts_and_positions() {
        let limit = u64::from(u32::MAX);
        let stats = FtPayload {
            doc_len: limit + 17,
            tf: limit + 3,
            positions: vec![],
        };
        assert_eq!(roundtrip(&stats, false), stats);
        let posting = FtPayload {
            doc_len: 3,
            tf: 3,
            positions: vec![0, limit + 1, limit + 3],
        };
        assert_eq!(roundtrip(&posting, true), posting);
        let mut arena = Vec::new();
        FtPayload::copy_position_stream(&posting.encode(true), &mut arena, true).unwrap();
        let mut cursor = PositionCursor::new(&arena);
        assert_eq!(cursor.seek_at_least(limit), Some(limit + 1));
        assert_eq!(cursor.advance(), Some(limit + 3));
    }

    fn roundtrip(p: &FtPayload, with_positions: bool) -> FtPayload {
        FtPayload::decode(&p.encode(with_positions), with_positions).unwrap()
    }

    #[test]
    fn varint_roundtrip_boundaries() {
        for v in [
            0u64,
            1,
            127,
            128,
            300,
            16384,
            u32::MAX as u64,
            1 << 32,
            u64::MAX,
        ] {
            let mut buf = Vec::new();
            write_varint(&mut buf, v);
            let mut off = 0;
            assert_eq!(read_varint_u64(&buf, &mut off).unwrap(), v);
            assert_eq!(off, buf.len());
        }
    }

    #[test]
    fn payload_roundtrip_with_positions() {
        let p = FtPayload {
            doc_len: 42,
            tf: 3,
            positions: vec![0, 5, 130],
        };
        assert_eq!(roundtrip(&p, true), p);
    }

    #[test]
    fn payload_roundtrip_without_positions() {
        let p = FtPayload {
            doc_len: 42,
            tf: 3,
            positions: vec![0, 5, 130],
        };
        // Disabling positions preserves doc_len/tf but leaves positions empty.
        let got = roundtrip(&p, false);
        assert_eq!(got.doc_len, 42);
        assert_eq!(got.tf, 3);
        assert!(got.positions.is_empty());
    }

    #[test]
    fn single_position_zero_is_distinguishable() {
        // For tf=1 at position 0, positions contains one 0x00 byte, distinct from absent positions.
        let p = FtPayload {
            doc_len: 1,
            tf: 1,
            positions: vec![0],
        };
        let got = roundtrip(&p, true);
        assert_eq!(got.positions, vec![0]);
    }

    #[test]
    fn corrupt_postings_are_rejected_without_partial_positions() {
        let full = FtPayload {
            doc_len: 10,
            tf: 2,
            positions: vec![3, 7],
        }
        .encode(true);
        for end in 0..full.len() {
            let bytes = &full[..end];
            assert!(FtPayload::decode_scoring_only(bytes, true).is_err());
            assert!(FtPayload::decode(bytes, true).is_err());
            let mut arena = vec![42];
            assert!(FtPayload::decode_into_arena(bytes, &mut arena, true).is_err());
            assert_eq!(arena, vec![42]);
        }
        for bytes in [
            vec![1, 0],                                                    // Zero term frequency.
            vec![1, 2, 0, 1], // Frequency exceeds document length.
            vec![2, 2, 0, 0], // Duplicate position.
            vec![2, 2, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1, 1], // Position overflow.
            vec![128, 0, 1, 0], // Noncanonical varint.
            vec![255, 255, 255, 255, 255, 255, 255, 255, 255, 2, 1], // Integer overflow.
            vec![1, 1, 0, 0], // Trailing bytes.
        ] {
            assert!(
                FtPayload::decode_scoring_only(&bytes, true).is_err(),
                "{bytes:?}"
            );
        }
        assert!(FtPayload::decode(&[], false).is_err());
        assert!(FtPayload::decode(&[1, 1], true).is_err());
        assert!(FtPayload::decode(&[1, 1, 0], false).is_err());
        let without = FtPayload::decode(&[1, 1], false).unwrap();
        assert_eq!((without.doc_len, without.tf), (1, 1));
        assert!(without.positions.is_empty());
    }
}

#[cfg(test)]
mod strict_fast_path_tests {
    use super::*;
    #[test]
    fn single_byte_positions_validate_the_complete_stream() {
        for positions in [vec![0], vec![127], (0..127).map(|i| i * 127).collect()] {
            let payload = FtPayload {
                doc_len: 127,
                tf: positions.len() as u64,
                positions,
            };
            let bytes = payload.encode(true);
            assert_eq!(
                FtPayload::decode_scoring_only(&bytes, true).unwrap(),
                (payload.doc_len, payload.tf)
            );
            assert_eq!(FtPayload::decode(&bytes, true).unwrap(), payload);
            for end in 0..bytes.len() {
                assert!(FtPayload::decode_scoring_only(&bytes[..end], true).is_err());
            }
        }
        for bytes in [
            &[1, 0, 0][..],
            &[1, 2, 0, 1],
            &[4, 2, 1, 0],
            &[4, 2, 0x80, 1],
            &[4, 1, 0x80],
            &[4, 1, 0, 1],
        ] {
            assert!(
                FtPayload::decode_scoring_only(bytes, true).is_err(),
                "{bytes:?}"
            );
            let mut arena = vec![99];
            assert!(FtPayload::decode_into_arena(bytes, &mut arena, true).is_err());
            assert_eq!(arena, vec![99]);
        }
        assert_eq!(
            FtPayload::decode_scoring_only(&[4, 1], false).unwrap(),
            (4, 1)
        );
        assert!(FtPayload::decode_scoring_only(&[4, 1, 1], false).is_err());
    }
    #[test]
    fn multi_byte_boundaries_keep_overflow_and_canonical_checks() {
        for number in [
            0,
            127,
            128,
            16383,
            16384,
            u64::from(u32::MAX),
            1 << 32,
            u64::MAX,
        ] {
            let mut bytes = Vec::new();
            write_varint(&mut bytes, number);
            let mut off = 0;
            assert_eq!(read_varint_u64(&bytes, &mut off), Some(number));
            assert_eq!(off, bytes.len());
            if number >= 128 {
                assert!(read_varint_u64(&bytes[..bytes.len() - 1], &mut 0).is_none());
            }
        }
        for bytes in [
            &[0x80, 0][..],
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2],
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x81],
            &[0x80],
        ] {
            assert!(read_varint_u64(bytes, &mut 0).is_none());
        }
        assert!(FtPayload::decode_scoring_only(
            &[2, 2, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1, 1],
            true
        )
        .is_err());
    }
}
