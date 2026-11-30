//! Lossless compression for checkpoint-driven heap full-page images.

use std::cell::RefCell;

use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::storage::PAGE_SIZE;
use crate::types::QueryError;

// A size-prefixed LZ4 block cannot start with this magic: its decoded
// length must be at most PAGE_SIZE.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
const WORKSPACE_BYTES: usize = 128 * 1024;
const MAX_COMPRESSED_SIZE: usize = PAGE_SIZE * 7 / 8 - 1;

struct Compressor {
    codec: zstd::bulk::Compressor<'static>,
    scratch: Vec<u8>,
    _memory: ControlledMemoryCharge,
}

impl Compressor {
    fn new() -> Option<Self> {
        let mut memory = ControlledMemoryCharge::try_new_optional(
            ControlledMemoryCategory::StorageScratch,
            WORKSPACE_BYTES,
        )?;
        let mut codec = zstd::bulk::Compressor::new(1).ok()?;
        // A fixed-size page benefits from a smaller match table and avoids
        // spending encoder time on short matches. The frame remains Zstd.
        codec
            .set_parameter(zstd::zstd_safe::CParameter::HashLog(12))
            .ok()?;
        codec
            .set_parameter(zstd::zstd_safe::CParameter::MinMatch(6))
            .ok()?;
        let mut scratch = Vec::new();
        scratch
            .try_reserve_exact(zstd::compress_bound(PAGE_SIZE))
            .ok()?;
        // Warm the context for the only source size used by this codec.
        // The entire reused workspace, including the native context, is governed.
        codec
            .compress_to_buffer(&[0; PAGE_SIZE], &mut scratch)
            .ok()?;
        let used = codec
            .context_mut()
            .sizeof()
            .saturating_add(scratch.capacity());
        if used > WORKSPACE_BYTES && !memory.try_grow_optional(used - WORKSPACE_BYTES) {
            return None;
        }
        memory.shrink(WORKSPACE_BYTES.saturating_sub(used));
        Some(Self {
            codec,
            scratch,
            _memory: memory,
        })
    }
}

thread_local! {
    static COMPRESSOR: RefCell<Option<Compressor>> = const { RefCell::new(None) };
}

pub(super) fn compress(page: &[u8]) -> Option<Vec<u8>> {
    if page.len() != PAGE_SIZE {
        return None;
    }
    COMPRESSOR
        .try_with(|cell| {
            let mut slot = cell.try_borrow_mut().ok()?;
            if slot.is_none() {
                *slot = Compressor::new();
            }
            let state = slot.as_mut()?;
            let len = state
                .codec
                .compress_to_buffer(page, &mut state.scratch)
                .ok()?;
            (len <= MAX_COMPRESSED_SIZE).then(|| state.scratch.clone())
        })
        .ok()
        .flatten()
}

pub(super) fn is_zstd(bytes: &[u8]) -> bool {
    bytes.starts_with(&ZSTD_MAGIC)
}

pub(super) fn decompress(bytes: &[u8]) -> Result<Vec<u8>, QueryError> {
    let corrupt = || {
        crate::storage::error(
            crate::error::catalog::ER_GET_ERRNO,
            "corrupt WAL Zstd full-page image",
        )
    };
    if bytes.len() > MAX_COMPRESSED_SIZE
        || zstd::zstd_safe::get_frame_content_size(bytes)
            .ok()
            .flatten()
            != Some(PAGE_SIZE as u64)
        || zstd::zstd_safe::find_frame_compressed_size(bytes).ok() != Some(bytes.len())
    {
        return Err(corrupt());
    }
    let image = zstd::bulk::decompress(bytes, PAGE_SIZE).map_err(|_| corrupt())?;
    if image.len() != PAGE_SIZE {
        return Err(corrupt());
    }
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zstd_heap_fpi_is_lossless_and_rejects_invalid_frames() {
        let mut page = [0; PAGE_SIZE];
        for (i, byte) in page.iter_mut().enumerate() {
            *byte = (i % 251) as u8;
        }
        let frame = compress(&page).unwrap();
        assert!(is_zstd(&frame));
        assert_eq!(decompress(&frame).unwrap(), page);
        assert!(decompress(&frame[..frame.len() - 1]).is_err());
        let wrong_size = zstd::bulk::compress(&[0; PAGE_SIZE * 2], 1).unwrap();
        assert!(decompress(&wrong_size).is_err());
        let mut concatenated = frame.clone();
        concatenated.extend_from_slice(&frame);
        assert!(decompress(&concatenated).is_err());
    }
}
