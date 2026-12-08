//! Native vector codecs, strict numeric conversion and canonical array text.
//!
//! Fixed-dimension heap lanes keep native little-endian payloads and obtain
//! datatype/dimension from their row layout. Standalone values, spills and
//! replication envelopes retain the explicit domain. Binary payloads pack bits
//! least-significant bit first. Exact kernels borrow payloads without per-row
//! FLOAT32 materialization.

use crate::vector::{VectorDataType, VectorInput, VectorValue};
use std::cmp::Ordering;

use crate::types::QueryError;

/// Portable row-binlog envelope for VECTOR values encoded as a MySQL LONG
/// BLOB. MySQL 8.0 replicas can store it losslessly in a BLOB column; wodenbase
/// replicas recognize the magic and recover the explicit datatype, dimension and native payload.
pub(crate) const VECTOR_BINLOG_MAGIC: &[u8; 8] =
    match crate::storage::format_versions::VECTOR_BINLOG_VERSION {
        3 => b"WBVEC3\0\0",
        _ => panic!("implement the registered VECTOR binlog envelope"),
    };

/// Build a `QueryError` for an invalid VECTOR value/operation. Centralised so
/// the error code / SQLSTATE conventions stay consistent across the module.
#[inline]
pub(crate) fn vector_err(message: impl Into<String>) -> QueryError {
    super::VectorError::InvalidValue(message.into()).into_query_error()
}

/// Maximum number of dimensions a single `VECTOR` value may carry. Matches
/// MySQL 9.0's `VECTOR` cap (16383 four-byte elements ≈ 64 KiB).
pub(crate) const MAX_DIM: usize = 16383;

pub(crate) fn to_f32<T: VectorInput + ?Sized>(internal: &T) -> Vec<f32> {
    let dimension = internal.dimension() as usize;
    if internal.datatype() == crate::vector::VectorDataType::Float32 {
        // FLOAT32 widens to f64 and back losslessly; decode the payload directly.
        let payload = internal.payload();
        if payload.len() == dimension * 4 {
            return payload
                .chunks_exact(4)
                .map(|bytes| f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
                .collect();
        }
    }
    (0..dimension).map(|i| internal.element(i) as f32).collect()
}

pub(crate) fn from_f32(values: &[f32]) -> VectorValue {
    let mut out = Vec::with_capacity(values.len() * 4);
    #[cfg(target_endian = "little")]
    {
        // SAFETY: f32 has no padding; the borrowed initialized slice bounds
        // all bytes, u8 requires no alignment, and extend copies immediately.
        let bytes = unsafe {
            std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), std::mem::size_of_val(values))
        };
        out.extend_from_slice(bytes);
    }
    #[cfg(target_endian = "big")]
    for &v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.into()
}

pub(crate) fn validate_internal<T: VectorInput + ?Sized>(value: &T) -> Result<(), QueryError> {
    let datatype = value.datatype();
    let dimension = value.dimension();
    let bytes = value.payload();
    if dimension == 0
        || dimension > datatype.max_dimension()
        || bytes.len() != datatype.payload_len(dimension)
    {
        return Err(vector_err(format!(
            "invalid {datatype} VECTOR dimension or payload length"
        )));
    }
    let finite = match datatype {
        VectorDataType::Float32 => finite_float32_payload(bytes),
        VectorDataType::Float16 => finite_float16_payload::<0x7c00>(bytes),
        VectorDataType::BFloat16 => finite_float16_payload::<0x7f80>(bytes),
        VectorDataType::Int8 => true,
        VectorDataType::Binary => {
            dimension % 8 == 0 || bytes.last().is_some_and(|b| b >> (dimension % 8) == 0)
        }
    };
    if !finite {
        return Err(vector_err(
            "invalid VECTOR value: non-finite element or nonzero binary padding",
        ));
    }
    Ok(())
}

/// SIMD checks preserve the exact IEEE exponent-bit predicate and accept
/// unaligned borrowed heap payloads. Byte loads avoid alignment assumptions.
pub(crate) fn finite_float32_payload(bytes: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= 32 && std::is_x86_feature_detected!("avx2") {
        // SAFETY: runtime dispatch enables AVX2; the kernel uses bounded,
        // unaligned byte loads and retains the scalar exponent-bit predicate.
        return unsafe { finite_float32_avx2(bytes) };
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    unsafe {
        use std::arch::aarch64::*;
        let mask = vdupq_n_u32(0x7f80_0000);
        let mut i = 0;
        while i + 64 <= bytes.len() {
            let mut invalid = vdupq_n_u32(0);
            for offset in [0, 16, 32, 48] {
                let value = vreinterpretq_u32_u8(vld1q_u8(bytes.as_ptr().add(i + offset)));
                invalid = vorrq_u32(invalid, vceqq_u32(vandq_u32(value, mask), mask));
            }
            if vmaxvq_u32(invalid) != 0 {
                return false;
            }
            i += 64;
        }
        while i + 16 <= bytes.len() {
            let value = vreinterpretq_u32_u8(vld1q_u8(bytes.as_ptr().add(i)));
            if vmaxvq_u32(vceqq_u32(vandq_u32(value, mask), mask)) != 0 {
                return false;
            }
            i += 16;
        }
        return finite_float32_scalar(&bytes[i..]);
    }
    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    {
        finite_float32_scalar(bytes)
    }
}
fn finite_float32_scalar(bytes: &[u8]) -> bool {
    bytes
        .chunks_exact(4)
        .all(|c| u32::from_le_bytes(c.try_into().unwrap()) & 0x7f80_0000 != 0x7f80_0000)
}
fn finite_float16_payload<const MASK: u16>(bytes: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= 32 && std::is_x86_feature_detected!("avx2") {
        // SAFETY: runtime dispatch enables AVX2 and every load is bounded.
        return unsafe { finite_float16_avx2::<MASK>(bytes) };
    }
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    unsafe {
        use std::arch::aarch64::*;
        let mask = vdupq_n_u16(MASK);
        let mut i = 0;
        while i + 32 <= bytes.len() {
            let a = vreinterpretq_u16_u8(vld1q_u8(bytes.as_ptr().add(i)));
            let b = vreinterpretq_u16_u8(vld1q_u8(bytes.as_ptr().add(i + 16)));
            let invalid = vorrq_u16(
                vceqq_u16(vandq_u16(a, mask), mask),
                vceqq_u16(vandq_u16(b, mask), mask),
            );
            if vmaxvq_u16(invalid) != 0 {
                return false;
            }
            i += 32;
        }
        return finite_float16_scalar::<MASK>(&bytes[i..]);
    }
    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    {
        finite_float16_scalar::<MASK>(bytes)
    }
}
fn finite_float16_scalar<const MASK: u16>(bytes: &[u8]) -> bool {
    bytes
        .chunks_exact(2)
        .all(|c| u16::from_le_bytes(c.try_into().unwrap()) & MASK != MASK)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn finite_float32_avx2(bytes: &[u8]) -> bool {
    use std::arch::x86_64::*;
    let mask = _mm256_set1_epi32(0x7f80_0000);
    let mut i = 0;
    while i + 128 <= bytes.len() {
        let mut invalid = _mm256_setzero_si256();
        for offset in [0, 32, 64, 96] {
            let value = _mm256_loadu_si256(bytes.as_ptr().add(i + offset).cast());
            invalid = _mm256_or_si256(
                invalid,
                _mm256_cmpeq_epi32(_mm256_and_si256(value, mask), mask),
            );
        }
        if _mm256_testz_si256(invalid, invalid) == 0 {
            return false;
        }
        i += 128;
    }
    while i + 32 <= bytes.len() {
        let value = _mm256_loadu_si256(bytes.as_ptr().add(i).cast());
        let invalid = _mm256_cmpeq_epi32(_mm256_and_si256(value, mask), mask);
        if _mm256_testz_si256(invalid, invalid) == 0 {
            return false;
        }
        i += 32;
    }
    finite_float32_scalar(&bytes[i..])
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn finite_float16_avx2<const MASK: u16>(bytes: &[u8]) -> bool {
    use std::arch::x86_64::*;
    let mask = _mm256_set1_epi16(MASK as i16);
    let mut i = 0;
    while i + 128 <= bytes.len() {
        let mut invalid = _mm256_setzero_si256();
        for offset in [0, 32, 64, 96] {
            let value = _mm256_loadu_si256(bytes.as_ptr().add(i + offset).cast());
            invalid = _mm256_or_si256(
                invalid,
                _mm256_cmpeq_epi16(_mm256_and_si256(value, mask), mask),
            );
        }
        if _mm256_testz_si256(invalid, invalid) == 0 {
            return false;
        }
        i += 128;
    }
    while i + 32 <= bytes.len() {
        let value = _mm256_loadu_si256(bytes.as_ptr().add(i).cast());
        let invalid = _mm256_cmpeq_epi16(_mm256_and_si256(value, mask), mask);
        if _mm256_testz_si256(invalid, invalid) == 0 {
            return false;
        }
        i += 32;
    }
    finite_float16_scalar::<MASK>(&bytes[i..])
}

pub(crate) fn normalize_internal<T: VectorInput + ?Sized>(
    value: &T,
) -> Result<VectorValue, QueryError> {
    validate_internal(value)?;
    Ok(VectorValue::new(
        value.datatype(),
        value.dimension(),
        value.payload().to_vec(),
    ))
}

#[cfg(test)]
pub(crate) fn normalize_internal_owned(bytes: VectorValue) -> Result<VectorValue, QueryError> {
    validate_internal(&bytes)?;
    Ok(bytes)
}

/// Powers of ten that are *exactly* representable as `f32` (10^k = 2^k·5^k;
/// 5^10 = 9 765 625 < 2^24, so 10^0..=10^10 are exact, 10^11 is not).
const POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

/// Correctly-rounded fast parse of one `f32` decimal element starting at `*i`
/// in `b`, advancing `*i` past the number on success and returning `Some(v)`;
/// returns `None` (with `*i` unspecified — the caller resets) when the element
/// falls outside the provably-exact fast path and must defer to `f32::from_str`.
///
/// The number ends at the first whitespace, `,`, or end of input. The fast path
/// is Clinger's: when the significant digits form an integer `m <= 2^24`
/// (exactly representable in `f32`) and the decimal exponent `e` satisfies
/// `|e| <= 10` (so `10^|e|` is exactly representable in `f32`), the true value
/// `m · 10^e` is computed with a *single* IEEE `f32` multiply or divide. Both
/// operands are exact, so the one rounding is the correctly-rounded result —
/// bit-identical to `f32::from_str`, with no double-rounding hazard (we never
/// route through `f64`). Anything else — long mantissa, big exponent,
/// hex/inf/nan, stray characters — returns `None` for the std fallback. A
/// successful result is always finite (mantissa and exponent are both bounded),
/// so the caller need not re-check `is_finite`.
#[inline]
fn parse_f32_fast_at(b: &[u8], i: &mut usize) -> Option<f32> {
    let n = b.len();
    let mut j = *i;
    let neg = match b.get(j) {
        Some(b'-') => {
            j += 1;
            true
        }
        Some(b'+') => {
            j += 1;
            false
        }
        _ => false,
    };
    let mut mantissa: u64 = 0;
    let mut digits: u32 = 0;
    let mut frac_len: i32 = 0;
    let mut seen_dot = false;
    let mut any_digit = false;
    while j < n {
        match b[j] {
            d @ b'0'..=b'9' => {
                if digits >= 17 {
                    return None; // too many digits for the exact fast path
                }
                mantissa = mantissa * 10 + (d - b'0') as u64;
                digits += 1;
                if seen_dot {
                    frac_len += 1;
                }
                any_digit = true;
                j += 1;
            }
            b'.' if !seen_dot => {
                seen_dot = true;
                j += 1;
            }
            b'e' | b'E' => break,
            b',' => break,
            c if c.is_ascii_whitespace() => break,
            _ => return None, // unexpected byte — let std define the semantics
        }
    }
    if !any_digit {
        return None;
    }
    let mut exp10: i32 = -frac_len;
    if j < n && (b[j] == b'e' || b[j] == b'E') {
        // Exponent suffix `[eE][+-]?digits`.
        j += 1;
        let esign: i32 = match b.get(j) {
            Some(b'-') => {
                j += 1;
                -1
            }
            Some(b'+') => {
                j += 1;
                1
            }
            _ => 1,
        };
        let estart = j;
        let mut e: i32 = 0;
        while j < n {
            match b[j] {
                d @ b'0'..=b'9' => {
                    e = e.saturating_mul(10).saturating_add((d - b'0') as i32);
                    j += 1;
                }
                b',' => break,
                c if c.is_ascii_whitespace() => break,
                _ => return None,
            }
        }
        if j == estart {
            return None; // 'e' with no exponent digits
        }
        exp10 = exp10.saturating_add(esign * e);
    }
    if mantissa > 0x00FF_FFFF || !(-10..=10).contains(&exp10) {
        return None; // outside the exact-representation window
    }
    let m = mantissa as f32;
    let r = if exp10 >= 0 {
        m * POW10_F32[exp10 as usize]
    } else {
        m / POW10_F32[(-exp10) as usize]
    };
    *i = j;
    Some(if neg { -r } else { r })
}

/// Whole-string fast parse: like [`parse_f32_fast_at`] but requires the entire
/// (already trimmed) slice to be consumed. Standalone variant used by the
/// bit-exactness differential test.
#[cfg(test)]
#[inline]
fn parse_f32_fast(s: &str) -> Option<f32> {
    let b = s.as_bytes();
    let mut i = 0usize;
    let v = parse_f32_fast_at(b, &mut i)?;
    if i == b.len() {
        Some(v)
    } else {
        None
    }
}

/// Parse the JSON-array text form `"[a, b, c]"` into internal bytes. Accepts
/// integers, decimals, scientific notation, signs, and surrounding / interior
/// whitespace. `"[]"` is rejected (a vector needs at least one dimension).
pub(crate) fn parse_text(s: &str) -> Result<VectorValue, QueryError> {
    let trimmed = s.trim();
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .ok_or_else(|| {
            vector_err(format!(
                "invalid VECTOR text '{s}': expected a '[..]' array literal"
            ))
        })?;
    if inner.trim().is_empty() {
        return Err(vector_err(
            "invalid VECTOR text '[]': dimension must be >= 1",
        ));
    }
    // True single pass over the element bytes: a correctly-rounded Clinger fast
    // parse writes each `f32` straight to the little-endian output buffer — no
    // `split`/`trim` per element, no `Vec<f32>` intermediate, no second
    // `from_f32` re-encode. Float parsing + per-element machinery is the
    // dominant cost of text vector ingest (profiled ≈ the entire storage path
    // at dim=768), so eliminating the overhead is the lever for bulk-load
    // throughput. The element count equals comma_count + 1; pre-reserve so a
    // high-dim literal never reallocates.
    let b = inner.as_bytes();
    let n = b.len();
    let elems = b.iter().filter(|&&c| c == b',').count() + 1;
    if elems > MAX_DIM {
        return Err(vector_err(format!(
            "VECTOR dimension exceeds the maximum of {MAX_DIM}"
        )));
    }
    let mut out: Vec<u8> = Vec::with_capacity(elems * 4);
    let mut i = 0usize;
    loop {
        while i < n && b[i].is_ascii_whitespace() {
            i += 1;
        }
        let start = i;
        match parse_f32_fast_at(b, &mut i) {
            Some(v) => {
                // Fast path: always finite, no `is_finite` re-check needed.
                out.extend_from_slice(&v.to_le_bytes());
                while i < n && b[i].is_ascii_whitespace() {
                    i += 1;
                }
                if i >= n {
                    break;
                }
                if b[i] != b',' {
                    // e.g. "1 2" (missing comma) — surface the offending token.
                    let mut j = i;
                    while j < n && b[j] != b',' {
                        j += 1;
                    }
                    let tok = inner[start..j].trim();
                    return Err(vector_err(format!("invalid VECTOR element '{tok}'")));
                }
                i += 1;
            }
            None => {
                // Slow tail: delimit the element and let std define the result
                // (and the exact error for malformed / empty tokens).
                let mut j = start;
                while j < n && b[j] != b',' {
                    j += 1;
                }
                let tok = inner[start..j].trim();
                let v: f32 = tok
                    .parse()
                    .map_err(|_| vector_err(format!("invalid VECTOR element '{tok}'")))?;
                if !v.is_finite() {
                    return Err(vector_err(
                        "invalid VECTOR value: elements must be finite (no NaN/Inf)",
                    ));
                }
                out.extend_from_slice(&v.to_le_bytes());
                i = j;
                if i >= n {
                    break;
                }
                i += 1;
            }
        }
    }
    Ok(out.into())
}

/// Render internal bytes as the canonical text form `"[a,b,c]"`. Returns an
/// empty string on undecodable input (lenient contract matching
/// `json::to_text` / `geo::to_text`). Elements use the shortest round-trippable
/// `f32` representation.
pub(crate) fn to_text<T: VectorInput + ?Sized>(internal: &T) -> String {
    let mut out = String::new();
    to_text_into(internal, &mut out);
    out
}

pub(crate) fn to_text_into<T: VectorInput + ?Sized>(internal: &T, out: &mut String) {
    out.clear();
    if validate_internal(internal).is_err() {
        return;
    }
    use std::fmt::Write;
    let width = match internal.datatype() {
        VectorDataType::Binary => 2,
        VectorDataType::Int8 => 5,
        VectorDataType::Float16 => 24,
        _ => 48,
    };
    out.reserve(internal.dimension() as usize * width + 2);
    out.push('[');
    let bytes = internal.payload();
    let mut integer = itoa::Buffer::new();
    for i in 0..internal.dimension() as usize {
        if i > 0 {
            out.push(',');
        }
        match internal.datatype() {
            VectorDataType::Binary => out.push(if bytes[i / 8] & (1 << (i % 8)) == 0 {
                '0'
            } else {
                '1'
            }),
            VectorDataType::Int8 => out.push_str(integer.format(bytes[i] as i8)),
            _ => {
                let value = internal.element(i) as f32;
                if value == 0.0 {
                    if value.is_sign_negative() {
                        out.push('-');
                    }
                    out.push('0');
                } else {
                    write!(out, "{value}").expect("String formatting");
                }
            }
        }
    }
    out.push(']');
}

/// Interpret an arbitrary byte string as internal vector bytes: first as the
/// internal little-endian `f32` array (the round-tripped common case), else as
/// `[..]` text. Used when a string/bytes value flows into a `VECTOR` column or
/// a vector function. `Value`-level coercion that also accepts an existing
/// `Value::Vector` lives in the storage / SQL layer.
#[cfg(test)]
pub(crate) fn coerce_bytes_to_internal(b: &[u8]) -> Result<VectorValue, QueryError> {
    if let Some(rest) = b.strip_prefix(VECTOR_BINLOG_MAGIC) {
        return decode_value(rest);
    }
    // Text form is unambiguous (starts with '['); try it first so a UTF-8
    // "[1,2,3]" is never misread as 3+ raw floats.
    if let Ok(text) = std::str::from_utf8(b) {
        let t = text.trim_start();
        if t.starts_with('[') {
            return parse_text(text);
        }
    }
    // Otherwise treat as raw internal bytes. Preserve valid binary values;
    // invalid UTF-8-compatible inputs also explain the accepted text form.
    normalize_internal(b).map_err(|err| {
        if std::str::from_utf8(b).is_ok() {
            vector_err(format!(
                "{}; vector text must use brackets, for example '[1,2,3]'",
                err.message()
            ))
        } else {
            err
        }
    })
}

/// Owned assignment variant of [`coerce_bytes_to_internal`]. Raw internal f32
/// bytes are validated in place and retain their allocation. Text and binlog
/// envelopes still use the canonical conversion path because their output is a
/// different byte range/representation.
#[cfg(test)]
pub(crate) fn coerce_bytes_to_internal_owned(b: Vec<u8>) -> Result<VectorValue, QueryError> {
    if b.starts_with(VECTOR_BINLOG_MAGIC) {
        return coerce_bytes_to_internal(&b);
    }
    if let Ok(text) = std::str::from_utf8(&b) {
        if text.trim_start().starts_with('[') {
            return parse_text(text);
        }
    }
    normalize_internal_owned(b.into())
}

/// Total ordering for `ORDER BY` / `DISTINCT` / `GROUP BY` on vector columns.
/// A vector space has no natural total order; MySQL/wodenbase sort by the internal
/// binary (deterministic and stable). Similarity ranking is expressed through
/// `DISTANCE()`, never through raw column ordering.
#[inline]
pub(crate) fn compare(a: &VectorValue, b: &VectorValue) -> Ordering {
    (a.datatype, a.dimension.to_le_bytes(), &a.payload).cmp(&(
        b.datatype,
        b.dimension.to_le_bytes(),
        &b.payload,
    ))
}

pub(crate) fn decode_value(bytes: &[u8]) -> Result<VectorValue, QueryError> {
    let value =
        VectorValue::decode(bytes).ok_or_else(|| vector_err("invalid typed VECTOR encoding"))?;
    validate_internal(&value)?;
    Ok(value)
}

#[cfg(test)]
thread_local! {
    static TEXT_PARSE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn text_parse_calls() -> usize {
    TEXT_PARSE_CALLS.with(std::cell::Cell::get)
}

pub(crate) fn parse_typed_text(
    text: &str,
    datatype: VectorDataType,
) -> Result<VectorValue, QueryError> {
    #[cfg(test)]
    TEXT_PARSE_CALLS.with(|calls| calls.set(calls.get() + 1));
    if datatype == VectorDataType::Float32 {
        return parse_text(text);
    }
    let text = text.trim();
    let inner = text
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| vector_err("VECTOR text must be a '[..]' array"))?;
    let expected = inner.bytes().filter(|&b| b == b',').count() + 1;
    if expected > datatype.max_dimension() as usize {
        return Err(vector_err(format!(
            "{datatype} VECTOR dimension exceeds {}",
            datatype.max_dimension()
        )));
    }
    let mut payload = Vec::with_capacity(datatype.payload_len(expected as u32));
    let mut dimension = 0u32;
    for token in inner.split(',') {
        let number = token
            .trim()
            .parse::<f64>()
            .map_err(|_| vector_err(format!("invalid VECTOR element '{token}'")))?;
        if !number.is_finite() {
            return Err(vector_err("VECTOR elements must be finite"));
        }
        if dimension >= datatype.max_dimension() {
            return Err(vector_err(format!(
                "{datatype} VECTOR dimension exceeds {}",
                datatype.max_dimension()
            )));
        }
        if matches!(datatype, VectorDataType::Int8 | VectorDataType::Binary) {
            exact_integer_text(token.trim()).ok_or_else(|| {
                vector_err("integer VECTOR element has a fractional value or is out of range")
            })?;
        }
        if matches!(datatype, VectorDataType::Float16 | VectorDataType::BFloat16) {
            let bits = narrow_text_bits(number, token.trim(), datatype);
            let exponent = if datatype == VectorDataType::Float16 {
                0x7c00
            } else {
                0x7f80
            };
            if bits & exponent == exponent {
                return Err(vector_err(format!("{datatype} VECTOR element overflow")));
            }
            payload.extend_from_slice(&bits.to_le_bytes());
        } else {
            append_number(&mut payload, dimension, datatype, number)?;
        }
        dimension += 1;
    }
    let value = VectorValue::new(datatype, dimension, payload);
    validate_internal(&value)?;
    Ok(value)
}

fn exact_integer_text(token: &str) -> Option<i16> {
    // The common integer spelling needs no allocation; decimal/exponent
    // spellings retain the exact mathematical-integrality checks below.
    if let Ok(value) = token.parse::<i16>() {
        return Some(value);
    }
    let (mantissa, exponent) = token.split_once(['e', 'E']).map_or((token, 0), |(m, e)| {
        (m, e.parse::<i32>().unwrap_or(i32::MIN))
    });
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.strip_prefix(['-', '+']).unwrap_or(mantissa);
    let fractional = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let digits: std::string::String = mantissa.chars().filter(|&c| c != '.').collect();
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let scale = (exponent as i64) - (fractional as i64);
    let mut digits = digits.to_owned();
    if scale < 0 {
        let cut = usize::try_from(-scale).ok()?;
        if cut >= digits.len() || !digits[digits.len() - cut..].bytes().all(|b| b == b'0') {
            return None;
        }
        digits.truncate(digits.len() - cut);
    } else {
        if digits.len() as i64 + scale > 3 {
            return None;
        }
        digits.extend(std::iter::repeat_n('0', scale as usize));
    }
    let value = digits.parse::<i16>().ok()?;
    Some(if negative { -value } else { value })
}

/// Repair the dependency's truncated/double-rounded f64 paths against exact
/// adjacent representable values. Binary32 inputs retain the hardware fast path.
fn narrow_f64_bits(number: f64, datatype: VectorDataType) -> u16 {
    let single = number as f32;
    if single as f64 == number {
        return if datatype == VectorDataType::Float16 {
            half::f16::from_f32(single).to_bits()
        } else {
            half::bf16::from_f32(single).to_bits()
        };
    }
    let sign = if number.is_sign_negative() { 0x8000 } else { 0 };
    let value = number.abs();
    let infinity = if datatype == VectorDataType::Float16 {
        0x7c00
    } else {
        0x7f80
    };
    let maximum = infinity - 1;
    let decode = |bits| {
        if datatype == VectorDataType::Float16 {
            half::f16::from_bits(bits).to_f64()
        } else {
            half::bf16::from_bits(bits).to_f64()
        }
    };
    let overflow = decode(maximum) + (decode(maximum) - decode(maximum - 1)) * 0.5;
    if value >= overflow {
        return sign | infinity;
    }
    let mut bits = (if datatype == VectorDataType::Float16 {
        half::f16::from_f64(value).to_bits()
    } else {
        half::bf16::from_f64(value).to_bits()
    })
    .min(maximum);
    let converted = decode(bits);
    if value < converted && bits > 0 {
        let middle = (decode(bits - 1) + converted) * 0.5;
        if value < middle || (value == middle && bits & 1 != 0) {
            bits -= 1;
        }
    } else if value > converted && bits < maximum {
        let middle = (decode(bits + 1) + converted) * 0.5;
        if value > middle || (value == middle && bits & 1 != 0) {
            bits += 1;
        }
    }
    sign | bits
}

/// Exact decimal comparison is needed only when f64 parsing lands precisely on
/// a destination midpoint. The reference has at most 135 decimal places; the
/// input is streamed without constructing an input-sized arbitrary integer.
fn compare_decimal_magnitude(token: &str, reference: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let token = token
        .trim()
        .strip_prefix(['-', '+'])
        .unwrap_or(token.trim());
    let (mantissa, exponent) = token
        .split_once(['e', 'E'])
        .map_or((token, 0i64), |(m, e)| {
            (
                m,
                e.parse::<i64>()
                    .expect("finite nonzero half midpoint exponent fits i64"),
            )
        });
    let fraction = mantissa.split_once('.').map_or(0, |(_, part)| part.len());
    let mut digits = mantissa
        .bytes()
        .filter(|&b| b != b'.')
        .skip_while(|&b| b == b'0');
    let length = digits.clone().count();
    if length == 0 {
        return Ordering::Less;
    }
    let bits = reference.to_bits();
    let mut significant = (bits & 0x000f_ffff_ffff_ffff) | (1u64 << 52);
    let mut exponent2 = ((bits >> 52) & 0x7ff) as i32 - 1023 - 52;
    let zeros = significant.trailing_zeros();
    significant >>= zeros;
    exponent2 += zeros as i32;
    let (coefficient, scale) = if exponent2 >= 0 {
        (
            num_bigint::BigUint::from(significant) << exponent2 as usize,
            0usize,
        )
    } else {
        (
            num_bigint::BigUint::from(significant)
                * num_bigint::BigUint::from(5u8).pow((-exponent2) as u32),
            (-exponent2) as usize,
        )
    };
    let exact = coefficient.to_str_radix(10);
    let order = (length as i128 + exponent as i128 - fraction as i128)
        .cmp(&(exact.len() as i128 - scale as i128));
    if order != Ordering::Equal {
        return order;
    }
    for i in 0..length.max(exact.len()) {
        let order = digits
            .next()
            .unwrap_or(b'0')
            .cmp(&exact.as_bytes().get(i).copied().unwrap_or(b'0'));
        if order != Ordering::Equal {
            return order;
        }
    }
    Ordering::Equal
}

fn narrow_text_bits(number: f64, token: &str, datatype: VectorDataType) -> u16 {
    use std::cmp::Ordering;
    let bits = narrow_f64_bits(number, datatype);
    let sign = bits & 0x8000;
    let mut magnitude = bits & 0x7fff;
    let infinity = if datatype == VectorDataType::Float16 {
        0x7c00
    } else {
        0x7f80
    };
    let maximum = infinity - 1;
    let decode = |bits| {
        if datatype == VectorDataType::Float16 {
            half::f16::from_bits(bits).to_f64()
        } else {
            half::bf16::from_bits(bits).to_f64()
        }
    };
    let value = number.abs();
    let overflow = decode(maximum) + (decode(maximum) - decode(maximum - 1)) * 0.5;
    if magnitude == infinity {
        if value == overflow && compare_decimal_magnitude(token, value) == Ordering::Less {
            magnitude = maximum;
        }
    } else {
        let converted = decode(magnitude);
        if value > converted {
            let middle = if magnitude == maximum {
                overflow
            } else {
                (converted + decode(magnitude + 1)) * 0.5
            };
            if value == middle && compare_decimal_magnitude(token, middle) == Ordering::Greater {
                magnitude += 1;
            }
        } else if value < converted && magnitude > 0 {
            let middle = (converted + decode(magnitude - 1)) * 0.5;
            if value == middle && compare_decimal_magnitude(token, middle) == Ordering::Less {
                magnitude -= 1;
            }
        }
    }
    sign | magnitude
}

fn append_number(
    payload: &mut Vec<u8>,
    i: u32,
    datatype: VectorDataType,
    number: f64,
) -> Result<(), QueryError> {
    match datatype {
        VectorDataType::Float32 => {
            let number = number as f32;
            if !number.is_finite() {
                return Err(vector_err("FLOAT32 VECTOR element overflow"));
            }
            payload.extend_from_slice(&number.to_le_bytes());
        }
        VectorDataType::Float16 => {
            let number = half::f16::from_bits(narrow_f64_bits(number, datatype));
            if !number.is_finite() {
                return Err(vector_err("FLOAT16 VECTOR element overflow"));
            }
            payload.extend_from_slice(&number.to_le_bytes());
        }
        VectorDataType::BFloat16 => {
            let number = half::bf16::from_bits(narrow_f64_bits(number, datatype));
            if !number.is_finite() {
                return Err(vector_err("BFLOAT16 VECTOR element overflow"));
            }
            payload.extend_from_slice(&number.to_le_bytes());
        }
        VectorDataType::Int8 => {
            if number.fract() != 0.0 || !(-128.0..=127.0).contains(&number) {
                return Err(vector_err(
                    "INT8 VECTOR elements must be integers in [-128,127]",
                ));
            }
            payload.push(number as i8 as u8);
        }
        VectorDataType::Binary => {
            if number != 0.0 && number != 1.0 {
                return Err(vector_err("BINARY VECTOR elements must be 0 or 1"));
            }
            if i % 8 == 0 {
                payload.push(0);
            }
            if number == 1.0 {
                *payload.last_mut().unwrap() |= 1 << (i % 8);
            }
        }
    }
    Ok(())
}

pub(crate) fn convert_value(
    value: &VectorValue,
    datatype: VectorDataType,
    dimension: Option<u32>,
) -> Result<VectorValue, QueryError> {
    validate_internal(value)?;
    if dimension.is_some_and(|d| d != value.dimension) {
        return Err(super::VectorError::DimensionMismatch {
            actual: value.dimension as usize,
            declared: dimension.unwrap(),
        }
        .into_query_error());
    }
    if value.datatype == datatype {
        return Ok(value.clone());
    }
    if value.datatype == VectorDataType::Binary || datatype == VectorDataType::Binary {
        return Err(vector_err(
            "cannot convert between numeric and BINARY vectors",
        ));
    }
    if value.dimension > datatype.max_dimension() {
        return Err(vector_err(format!(
            "VECTOR dimension exceeds {datatype} limit"
        )));
    }
    let mut payload = Vec::with_capacity(datatype.payload_len(value.dimension));
    for i in 0..value.dimension {
        append_number(&mut payload, i, datatype, value.element(i as usize))?;
    }
    Ok(VectorValue::new(datatype, value.dimension, payload))
}

/// Recreate a native build row from the lossless FLOAT32 construction buffer.
pub(crate) fn from_build_f32(
    values: &[f32],
    datatype: VectorDataType,
) -> Result<VectorValue, QueryError> {
    let mut payload = Vec::with_capacity(datatype.payload_len(values.len() as u32));
    for (i, &v) in values.iter().enumerate() {
        append_number(&mut payload, i as u32, datatype, v as f64)?;
    }
    Ok(VectorValue::new(datatype, values.len() as u32, payload))
}

fn from_wire_f32_payload(
    bytes: &[u8],
    datatype: VectorDataType,
    dimension: u32,
) -> Result<VectorValue, QueryError> {
    // A storage datatype can support more coordinates than a FLOAT32 column.
    // Validate against the destination domain, not FLOAT32's storage limit.
    if dimension == 0
        || dimension > datatype.max_dimension()
        || bytes.len() != VectorDataType::Float32.payload_len(dimension)
        || !finite_float32_payload(bytes)
    {
        return Err(vector_err("invalid FLOAT32 VECTOR wire payload"));
    }
    let mut payload = Vec::with_capacity(datatype.payload_len(dimension));
    for (index, bytes) in bytes.chunks_exact(4).enumerate() {
        let element = f32::from_le_bytes(bytes.try_into().unwrap());
        append_number(&mut payload, index as u32, datatype, f64::from(element))?;
    }
    let value = VectorValue::new(datatype, dimension, payload);
    validate_internal(&value)?;
    Ok(value)
}

/// Comparisons accept raw binary protocol payloads as well as strict text.
/// The column's scalar format also governs text literals and index probes.
pub(crate) fn coerce_comparison_value(
    value: &crate::types::Value,
    datatype: VectorDataType,
) -> Result<VectorValue, QueryError> {
    use crate::types::Value;
    match value {
        Value::Vector(value) => {
            validate_internal(value)?;
            Ok(value.clone())
        }
        Value::Bytes(_) => coerce_value(value.clone(), datatype, None),
        _ => coerce_value(value.clone(), datatype, None),
    }
}

pub(crate) fn coerce_value(
    value: crate::types::Value,
    datatype: VectorDataType,
    dimension: Option<u32>,
) -> Result<VectorValue, QueryError> {
    use crate::types::Value;
    let value = match value {
        Value::Vector(value) => {
            if value.datatype == datatype {
                validate_internal(&value)?;
                if dimension.is_some_and(|d| d != value.dimension) {
                    return Err(super::VectorError::DimensionMismatch {
                        actual: value.dimension as usize,
                        declared: dimension.unwrap(),
                    }
                    .into_query_error());
                }
                return Ok(value);
            }
            return convert_value(&value, datatype, dimension);
        }
        Value::String(text) | Value::Decimal(text) => parse_typed_text(&text, datatype)?,
        Value::SmallString(text) => parse_typed_text(
            std::str::from_utf8(text.as_ref()).map_err(|_| vector_err("invalid VECTOR text"))?,
            datatype,
        )?,
        Value::Bytes(bytes) => {
            if let Some(body) = bytes.strip_prefix(VECTOR_BINLOG_MAGIC) {
                return convert_value(&decode_value(body)?, datatype, dimension);
            }
            if let Some(dim) =
                dimension.filter(|dim| *dim != 0 && bytes.len() == datatype.payload_len(*dim))
            {
                let value = VectorValue::new(datatype, dim, bytes);
                validate_internal(&value)?;
                return Ok(value);
            }
            if let Ok(text) = std::str::from_utf8(&bytes) {
                if text.trim_start().starts_with('[') {
                    if let Ok(value) = parse_typed_text(text, datatype) {
                        if dimension.is_none_or(|dim| dim == value.dimension) {
                            return convert_value(&value, datatype, dimension);
                        }
                    }
                }
            }
            let raw_dimension = dimension.unwrap_or_else(|| match datatype {
                VectorDataType::Float32 => (bytes.len() / 4) as u32,
                VectorDataType::Float16 | VectorDataType::BFloat16 => (bytes.len() / 2) as u32,
                VectorDataType::Int8 => bytes.len() as u32,
                VectorDataType::Binary => bytes.len().saturating_mul(8) as u32,
            });
            if raw_dimension != 0 && bytes.len() == datatype.payload_len(raw_dimension) {
                let value = VectorValue::new(datatype, raw_dimension, bytes);
                validate_internal(&value)?;
                value
            } else if dimension.is_some_and(|dim| {
                datatype != VectorDataType::Float32
                    && bytes.len() == VectorDataType::Float32.payload_len(dim)
            }) {
                // The native MySQL result protocol exports every storage
                // datatype as FLOAT32 coordinates. Accept that wire image
                // on restore, while retaining native payloads above.
                from_wire_f32_payload(&bytes, datatype, dimension.unwrap())?
            } else {
                parse_typed_text(
                    std::str::from_utf8(&bytes)
                        .map_err(|_| vector_err("invalid VECTOR payload length"))?,
                    datatype,
                )?
            }
        }
        _ => return Err(vector_err("cannot convert value to VECTOR")),
    };
    if dimension.is_some_and(|d| d != value.dimension) {
        return Err(super::VectorError::DimensionMismatch {
            actual: value.dimension as usize,
            declared: dimension.unwrap(),
        }
        .into_query_error());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float32_payload_copy_preserves_every_bit_and_slice_boundary() {
        let patterns = [
            0u32,
            0x8000_0000,
            1,
            0x8000_0001,
            0x7f7f_ffff,
            0xff7f_ffff,
            0x7f80_0000,
            0xff80_0000,
            0x7fc0_1234,
            0xff80_1234,
            0x3f80_0000,
        ];
        for len in [0usize, 1, 3, 7, 8, 31, 768, 769] {
            for prefix in 0..4 {
                let values: Vec<_> = (0..len + prefix)
                    .map(|i| f32::from_bits(patterns[i % patterns.len()]))
                    .collect();
                let values = &values[prefix..];
                let expected: Vec<_> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
                let actual = from_f32(values);
                assert_eq!(actual.payload, expected);
                assert_eq!(actual.datatype, VectorDataType::Float32);
                assert_eq!(actual.dimension as usize, len);
            }
        }
    }

    #[test]
    fn vector_release_bytes_text_and_signed_zero_round_trip() {
        for datatype in [
            VectorDataType::Float32,
            VectorDataType::Float16,
            VectorDataType::BFloat16,
            VectorDataType::Int8,
        ] {
            let value = coerce_value(
                crate::types::Value::Bytes(b"[10,20,30]".to_vec()),
                datatype,
                Some(3),
            )
            .unwrap();
            assert_eq!(to_f32(&value), vec![10.0, 20.0, 30.0]);
        }
        for datatype in [
            VectorDataType::Float32,
            VectorDataType::Float16,
            VectorDataType::BFloat16,
        ] {
            let value = parse_typed_text("[-0,1.5]", datatype).unwrap();
            let text = to_text(&value);
            assert_eq!(text, "[-0,1.5]");
            assert_eq!(parse_typed_text(&text, datatype).unwrap(), value);
        }
    }

    #[test]
    fn ddl1108_typed_vector_accepts_native_and_mysql_wire_payloads() {
        for datatype in [
            VectorDataType::Float16,
            VectorDataType::BFloat16,
            VectorDataType::Int8,
            VectorDataType::Binary,
        ] {
            let wire = from_f32(&[1.0, 0.0, 1.0]);
            let value =
                coerce_value(crate::types::Value::Bytes(wire.payload), datatype, Some(3)).unwrap();
            assert_eq!(value.datatype, datatype);
            assert_eq!(to_f32(&value), vec![1.0, 0.0, 1.0]);
            let restored = coerce_value(
                crate::types::Value::Bytes(value.payload.clone()),
                datatype,
                Some(3),
            )
            .unwrap();
            assert_eq!(restored, value);
            let invalid = from_f32(&[f32::INFINITY, 0.0, 1.0]);
            assert!(coerce_value(
                crate::types::Value::Bytes(invalid.payload),
                datatype,
                Some(3)
            )
            .is_err());
            let dimension = 16_400;
            let mut wire = vec![0; dimension as usize * 4];
            wire[..4].copy_from_slice(&1_f32.to_le_bytes());
            let value =
                coerce_value(crate::types::Value::Bytes(wire), datatype, Some(dimension)).unwrap();
            assert_eq!(value.dimension, dimension);
            assert_eq!(value.element(0), 1.0);
            assert_eq!(value.element(dimension as usize - 1), 0.0);
        }
    }

    #[test]
    fn finite_payload_simd_matches_scalar_at_unaligned_boundaries() {
        for dimension in [1, 7, 8, 9, 15, 16, 17, 31, 128, 769] {
            for offset in [0, 1, 3] {
                for bad in [0x7f80_0000u32, 0xff80_0000, 0x7fc0_0001] {
                    let mut bytes = vec![0u8; offset + dimension * 4];
                    for index in [0, dimension / 2, dimension - 1] {
                        let start = offset + index * 4;
                        bytes[start..start + 4].copy_from_slice(&bad.to_le_bytes());
                        assert_eq!(
                            finite_float32_payload(&bytes[offset..]),
                            finite_float32_scalar(&bytes[offset..])
                        );
                        assert!(!finite_float32_payload(&bytes[offset..]));
                        bytes[start..start + 4].fill(0);
                    }
                    assert!(finite_float32_payload(&bytes[offset..]));
                }
                for (mask, bad) in [(0x7c00u16, 0x7e01u16), (0x7f80, 0x7fc1)] {
                    let mut bytes = vec![0u8; offset + dimension * 2];
                    for index in [0, dimension / 2, dimension - 1] {
                        let start = offset + index * 2;
                        bytes[start..start + 2].copy_from_slice(&bad.to_le_bytes());
                        let actual = if mask == 0x7c00 {
                            finite_float16_payload::<0x7c00>(&bytes[offset..])
                        } else {
                            finite_float16_payload::<0x7f80>(&bytes[offset..])
                        };
                        assert!(!actual);
                        bytes[start..start + 2].fill(0);
                    }
                }
            }
        }
        for bits in 0..=u16::MAX {
            let bytes = bits.to_le_bytes().repeat(32);
            assert_eq!(
                finite_float16_payload::<0x7c00>(&bytes),
                finite_float16_scalar::<0x7c00>(&bytes)
            );
            assert_eq!(
                finite_float16_payload::<0x7f80>(&bytes),
                finite_float16_scalar::<0x7f80>(&bytes)
            );
        }
    }

    #[test]
    fn validate_internal_accepts_finite_rejects_non_finite() {
        // [1.0, -2.5] little-endian f32 — finite, accepted.
        let ok = from_f32(&[1.0, -2.5]);
        assert!(validate_internal(&ok).is_ok());
        // NaN and ±Inf share the all-ones exponent and must be rejected by the
        // bit-pattern test (no per-element f32 materialisation).
        for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let mut bytes = from_f32(&[1.0]);
            bytes.extend_from_slice(&bad.to_le_bytes());
            assert!(validate_internal(&bytes).is_err(), "must reject {bad}");
        }
        // Subnormal and zero are finite — must pass.
        let sub = from_f32(&[0.0, f32::from_bits(1)]);
        assert!(validate_internal(&sub).is_ok());
        // Non-multiple-of-4 length and empty are rejected.
        assert!(validate_internal(&[0u8, 0, 0]).is_err());
        assert!(validate_internal(&[]).is_err());
    }

    #[test]
    fn coerce_bytes_binary_path_matches_text_path() {
        // The binary ingestion path: raw little-endian f32 bytes (what a
        // binary-protocol VECTOR parameter carries) must coerce to the exact
        // same internal bytes as the equivalent `STRING_TO_VECTOR` text — no
        // float re-parsing, just a validated pass-through.
        let raw = from_f32(&[1.0, 2.0, 3.0, 4.0]);
        let from_raw = coerce_bytes_to_internal(&raw).unwrap();
        assert_eq!(from_raw, raw);
        let from_text = coerce_bytes_to_internal(b"[1,2,3,4]").unwrap();
        assert_eq!(from_text, raw);

        let owned = from_f32(&[1.0, 2.0, 3.0, 4.0]);
        let ptr = owned.as_ptr();
        let from_owned = coerce_bytes_to_internal_owned(owned.payload).unwrap();
        assert_eq!(from_owned, raw);
        assert_eq!(
            from_owned.as_ptr(),
            ptr,
            "raw owned bytes must not be copied"
        );

        let owned_text = b"[1,2,3,4]".to_vec();
        assert_eq!(coerce_bytes_to_internal_owned(owned_text).unwrap(), raw);
    }

    #[test]
    fn parse_f32_fast_is_bit_identical_to_std() {
        // Every value the fast path accepts must equal `f32::from_str` to the
        // bit. We probe a broad spread of formats and a deterministic PRNG
        // sweep; any mismatch (including a wrong fast-path acceptance) fails.
        let fixed = [
            "0",
            "-0",
            "0.0",
            "-0.0",
            "1",
            "-1",
            "3.21",
            "-3.21",
            "1.23456",
            "-1.23456",
            "0.0123456",
            "100",
            "1e2",
            "1e-2",
            "1.5e3",
            "-2.5e-4",
            "9999999",
            "16777215",
            "1.6777215e7",
            "0.0000000001",
            "1e10",
            "1e-10",
            "123.456",
            "+5",
            "+0.5",
            "0.1",
            "0.2",
            "0.3",
            "12345.678",
            ".5",
            "5.",
            "007",
            "1.000000",
        ];
        for s in fixed {
            if let Some(fast) = parse_f32_fast(s) {
                let std: f32 = s.parse().unwrap();
                assert_eq!(
                    fast.to_bits(),
                    std.to_bits(),
                    "fast/std mismatch for {s:?}: {fast} vs {std}"
                );
            }
        }
        // Deterministic LCG sweep: render with varying precision/exponent and
        // verify whatever the fast path accepts is bit-exact.
        let mut state: u64 = 0x9E3779B97F4A7C15;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            state
        };
        let mut checked = 0u64;
        for _ in 0..300_000 {
            let r = next();
            let sign = if r & 1 == 0 { "" } else { "-" };
            let int = (r >> 1) % 10_000_000;
            let frac = (r >> 24) % 1_000_000;
            let prec = ((r >> 40) % 7) as usize;
            for s in [
                format!("{sign}{int}"),
                format!("{sign}{int}.{frac:0prec$}"),
                format!("{sign}{int}.{frac}"),
                format!("{sign}0.{frac}"),
                format!("{sign}{int}e{}", (r % 21) as i64 - 10),
            ] {
                if let Some(fast) = parse_f32_fast(&s) {
                    let std: f32 = match s.parse() {
                        Ok(v) => v,
                        Err(_) => panic!("fast accepted but std rejected {s:?}"),
                    };
                    assert_eq!(
                        fast.to_bits(),
                        std.to_bits(),
                        "fast/std mismatch for {s:?}: {fast} vs {std}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked > 100_000, "sweep too small: {checked}");
        // Inputs the fast path must decline (std fallback owns them).
        for s in [
            "inf",
            "-inf",
            "nan",
            "NaN",
            "0x1p4",
            "1.5f",
            "1e40",
            "1e-40",
            "12345678901234567890",
            "",
            "-",
            "e5",
            "1.2.3",
            " 1",
        ] {
            assert!(parse_f32_fast(s).is_none(), "fast path must decline {s:?}");
        }
    }

    #[test]
    fn parse_text_matches_naive_reference() {
        // Naive oracle: split on ',', trim, std-parse each element. The
        // single-pass `parse_text` must agree byte-for-byte on every accepted
        // input and error on every input the oracle errors on.
        fn naive(s: &str) -> Result<Vec<u8>, ()> {
            let t = s.trim();
            let inner = t
                .strip_prefix('[')
                .and_then(|r| r.strip_suffix(']'))
                .ok_or(())?;
            if inner.trim().is_empty() {
                return Err(());
            }
            let mut out = Vec::new();
            for part in inner.split(',') {
                let v: f32 = part.trim().parse().map_err(|_| ())?;
                if !v.is_finite() {
                    return Err(());
                }
                out.extend_from_slice(&v.to_le_bytes());
            }
            Ok(out)
        }
        let mut state: u64 = 0xD1B54A32D192ED03;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            state
        };
        for _ in 0..40_000 {
            let dim = 1 + (next() % 12) as usize;
            let mut parts = Vec::new();
            for _ in 0..dim {
                let r = next();
                let v = (r as f32 / u64::MAX as f32 - 0.5) * 2000.0;
                // Vary formatting: fixed precision, %g, exponent, ints, signs.
                let s = match r % 6 {
                    0 => format!("{v:.6}"),
                    1 => format!("{v:.6e}"),
                    2 => format!("{}", v as i64),
                    3 => format!("{v}"),
                    4 => format!("{:.2}", v / 1000.0),
                    _ => format!("{:.9}", v / 1e6),
                };
                parts.push(s);
            }
            // Randomly inject surrounding whitespace.
            let joiner = if next() % 2 == 0 { "," } else { ", " };
            let body = parts.join(joiner);
            let text = if next() % 2 == 0 {
                format!("[{body}]")
            } else {
                format!("  [ {body} ]  ")
            };
            match (parse_text(&text), naive(&text)) {
                (Ok(a), Ok(b)) => assert_eq!(a.payload, b, "byte mismatch for {text:?}"),
                (Err(_), Err(_)) => {}
                (got, exp) => panic!(
                    "accept/reject disagreement for {text:?}: parse_text={:?} naive_ok={}",
                    got.is_ok(),
                    exp.is_ok()
                ),
            }
        }
        // Explicit malformed / edge inputs — both must error.
        for bad in [
            "[]", "[ ]", "[1,,2]", "[1, ,3]", "[1 2]", "[abc]", "[1,nan]", "[inf]", "[1,2,]",
            "[,1]", "[1.2.3]",
        ] {
            assert!(parse_text(bad).is_err(), "must reject {bad:?}");
            assert!(naive(bad).is_err(), "oracle must reject {bad:?}");
        }
    }

    #[test]
    fn parse_text_single_pass_matches_expected_bytes() {
        // The single-pass parser writes elements straight to LE bytes.
        assert_eq!(parse_text("[1, 2, 3]").unwrap(), from_f32(&[1.0, 2.0, 3.0]));
        assert_eq!(parse_text("[-0.5,1e2]").unwrap(), from_f32(&[-0.5, 100.0]));
        assert!(parse_text("[]").is_err());
        assert!(parse_text("[1,nan]").is_err());
        assert!(parse_text("1,2,3").is_err());
    }
}

#[cfg(test)]
mod bench_attribution {
    use super::*;
    use std::time::Instant;

    fn make_text(dim: usize) -> String {
        let mut s = String::from("[");
        for i in 0..dim {
            if i > 0 {
                s.push(',');
            }
            // 6 significant figures, like the bench's f"{x:.6g}".
            let v = (i as f32 * 0.012_3 - 3.21).sin();
            s.push_str(&format!("{v:.6}"));
        }
        s.push(']');
        s
    }

    #[test]
    #[ignore = "manual microbench"]
    fn attribute_float_parse() {
        use std::time::Instant;
        let toks: Vec<String> = (0..768)
            .map(|i| format!("{:.6}", (i as f32 * 0.0123 - 3.21).sin()))
            .collect();
        let iters = 20_000usize;
        let mut acc = 0u32;
        let t0 = Instant::now();
        for _ in 0..iters {
            for t in &toks {
                acc ^= parse_f32_fast(t).unwrap().to_bits();
            }
        }
        let fast = t0.elapsed().as_nanos() as f64 / (iters * toks.len()) as f64;
        let t0 = Instant::now();
        for _ in 0..iters {
            for t in &toks {
                acc ^= t.parse::<f32>().unwrap().to_bits();
            }
        }
        let std = t0.elapsed().as_nanos() as f64 / (iters * toks.len()) as f64;
        println!("per-element: clinger {fast:.2}ns  std {std:.2}ns  (acc={acc})");
    }

    #[test]
    #[ignore = "manual microbench: cargo test --release vector::codec::bench -- --ignored --nocapture"]
    fn attribute_parse_cost() {
        for &dim in &[8usize, 128, 1536] {
            let text = make_text(dim);
            let internal = parse_text(&text).unwrap();
            let iters = if dim >= 1536 { 5_000 } else { 50_000 };

            // 1) Current parse_text: Vec<f32> intermediate + from_f32 re-encode.
            let t0 = Instant::now();
            let mut acc = 0u8;
            for _ in 0..iters {
                let b = parse_text(&text).unwrap();
                acc ^= b[0];
            }
            let parse_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

            // 2) normalize_internal on already-canonical bytes (the redundant
            //    re-validate + clone the insert path pays after parse).
            let t0 = Instant::now();
            for _ in 0..iters {
                let b = normalize_internal(&internal).unwrap();
                acc ^= b[0];
            }
            let norm_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

            // 3) finite-only validation pass (no clone) for reference.
            let t0 = Instant::now();
            for _ in 0..iters {
                for c in internal.chunks_exact(4) {
                    let v = f32::from_le_bytes([c[0], c[1], c[2], c[3]]);
                    if !v.is_finite() {
                        acc ^= 1;
                    }
                }
            }
            let finite_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

            println!(
                "dim={dim:5} | parse_text {parse_ns:9.1}ns ({:.1}ns/dim) | normalize {norm_ns:8.1}ns | finite-only {finite_ns:7.1}ns | acc={acc}",
                parse_ns / dim as f64,
            );
        }
    }
}

#[cfg(test)]
mod native_datatype_tests {
    use super::*;
    #[test]
    fn native_half_all_bit_patterns_validate_and_round_trip() {
        for datatype in [VectorDataType::Float16, VectorDataType::BFloat16] {
            for bits in 0..=u16::MAX {
                let value = VectorValue::new(datatype, 1, bits.to_le_bytes().to_vec());
                let finite = match datatype {
                    VectorDataType::Float16 => half::f16::from_bits(bits).is_finite(),
                    _ => half::bf16::from_bits(bits).is_finite(),
                };
                assert_eq!(validate_internal(&value).is_ok(), finite);
                if finite {
                    assert_eq!(decode_value(&value.encode()).unwrap(), value);
                    let narrowed = match datatype {
                        VectorDataType::Float16 => half::f16::from_f64(value.element(0)).to_bits(),
                        _ => half::bf16::from_f64(value.element(0)).to_bits(),
                    };
                    assert_eq!(bits, narrowed);
                }
            }
        }
    }
    #[test]
    fn native_integer_text_is_exact_and_binary_padding_is_strict() {
        for text in [
            "[1.0000000000000000000001]",
            "[127.00000000000000001]",
            "[1e-999]",
            "[128]",
            "[-129]",
        ] {
            assert!(
                parse_typed_text(text, VectorDataType::Int8).is_err(),
                "{text}"
            );
        }
        for text in ["[1.000]", "[10e-1]", "[-128]", "[127]"] {
            assert!(
                parse_typed_text(text, VectorDataType::Int8).is_ok(),
                "{text}"
            );
        }
        for dim in [1, 7, 8, 9, 63, 64, 65, 65_536, 524_256] {
            let datatype = VectorDataType::Binary;
            let value = VectorValue::new(datatype, dim, vec![0; datatype.payload_len(dim)]);
            assert!(validate_internal(&value).is_ok());
            assert_eq!(decode_value(&value.encode()).unwrap().dimension, dim);
        }
        assert!(
            validate_internal(&VectorValue::new(VectorDataType::Binary, 7, vec![0x80])).is_err()
        );
    }
}

#[cfg(test)]
mod native_rounding_tests {
    use super::*;
    #[test]
    fn native_half_midpoints_and_adjacent_f64_values_round_to_even() {
        for datatype in [VectorDataType::Float16, VectorDataType::BFloat16] {
            let infinity = if datatype == VectorDataType::Float16 {
                0x7c00
            } else {
                0x7f80
            };
            let decode = |bits| {
                if datatype == VectorDataType::Float16 {
                    half::f16::from_bits(bits).to_f64()
                } else {
                    half::bf16::from_bits(bits).to_f64()
                }
            };
            for lower in 0..infinity - 1 {
                let upper = lower + 1;
                let middle = (decode(lower) + decode(upper)) * 0.5;
                for (number, expected) in [
                    (f64::from_bits(middle.to_bits() - 1), lower),
                    (middle, if lower & 1 == 0 { lower } else { upper }),
                    (f64::from_bits(middle.to_bits() + 1), upper),
                ] {
                    assert_eq!(
                        narrow_f64_bits(number, datatype),
                        expected,
                        "{datatype}/{lower:04x}/{number}"
                    );
                    assert_eq!(narrow_f64_bits(-number, datatype), expected | 0x8000);
                }
            }
        }
    }
    #[test]
    fn native_text_rounding_preserves_decimal_midpoint_sides() {
        for (datatype, text, expected) in [
            (VectorDataType::Float16, "1.00048828125", 0x3c00),
            (
                VectorDataType::Float16,
                "1.00048828125000000000000000001",
                0x3c01,
            ),
            (
                VectorDataType::Float16,
                "1.00146484374999999999999999999",
                0x3c01,
            ),
            (VectorDataType::Float16, "1.00146484375", 0x3c02),
            (
                VectorDataType::Float16,
                "65519.9999999999999999999999999",
                0x7bff,
            ),
            (VectorDataType::BFloat16, "1.00390625", 0x3f80),
            (
                VectorDataType::BFloat16,
                "1.00390625000000000000000000001",
                0x3f81,
            ),
            (
                VectorDataType::BFloat16,
                "1.01171874999999999999999999999",
                0x3f81,
            ),
            (VectorDataType::BFloat16, "1.01171875", 0x3f82),
        ] {
            let value = parse_typed_text(&format!("[{text}]"), datatype).unwrap();
            assert_eq!(
                u16::from_le_bytes(value.payload[..2].try_into().unwrap()),
                expected,
                "{datatype}/{text}"
            );
        }
    }
}

#[cfg(test)]
mod quality_tests {
    use super::*;

    #[test]
    fn vector_text_extreme_exponents_match_standard_parser() {
        for token in [
            "1.0e-2147483647",
            "-1.25e-2147483648",
            "1.0e-99999999999999999999999999",
            "0.0e99999999999999999999999999",
            "1.0e99999999999999999999999999",
        ] {
            let expected = token.parse::<f32>().unwrap();
            let actual = parse_text(&format!("[{token}]"));
            if expected.is_finite() {
                assert_eq!(actual.unwrap().payload, expected.to_le_bytes(), "{token}");
            } else {
                assert!(actual.is_err(), "{token}");
            }
        }
    }
}

#[cfg(test)]
mod finite_payload_dispatch_tests {
    use super::*;

    #[test]
    fn finite_payload_dispatch_matches_scalar_for_unaligned_lanes_and_tails() {
        for width in [2, 4] {
            for dim in [1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129] {
                for prefix in 0..32 {
                    let mut payload = vec![0; prefix + width * dim];
                    let bytes = &mut payload[prefix..];
                    let value = if width == 4 {
                        1.0f32.to_le_bytes().to_vec()
                    } else {
                        1u16.to_le_bytes().to_vec()
                    };
                    for cell in bytes.chunks_exact_mut(width) {
                        cell.copy_from_slice(&value);
                    }
                    for lane in 0..dim {
                        for invalid in [0x7f80_0000u32, 0xff80_0000, 0x7fc0_0001] {
                            let bits = if width == 4 {
                                invalid.to_le_bytes().to_vec()
                            } else {
                                ((invalid >> 16) as u16).to_le_bytes().to_vec()
                            };
                            let original = bytes[lane * width..(lane + 1) * width].to_vec();
                            bytes[lane * width..(lane + 1) * width].copy_from_slice(&bits);
                            if width == 4 {
                                assert_eq!(
                                    finite_float32_payload(bytes),
                                    finite_float32_scalar(bytes)
                                );
                            } else {
                                assert_eq!(
                                    finite_float16_payload::<0x7c00>(bytes),
                                    finite_float16_scalar::<0x7c00>(bytes)
                                );
                                assert_eq!(
                                    finite_float16_payload::<0x7f80>(bytes),
                                    finite_float16_scalar::<0x7f80>(bytes)
                                );
                            }
                            bytes[lane * width..(lane + 1) * width].copy_from_slice(&original);
                        }
                    }
                    assert!(if width == 4 {
                        finite_float32_payload(bytes)
                    } else {
                        finite_float16_payload::<0x7c00>(bytes)
                            && finite_float16_payload::<0x7f80>(bytes)
                    });
                }
            }
        }
        let bits = (0..=u16::MAX)
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>();
        for bytes in bits.chunks(128) {
            assert_eq!(
                finite_float16_payload::<0x7c00>(bytes),
                finite_float16_scalar::<0x7c00>(bytes)
            );
            assert_eq!(
                finite_float16_payload::<0x7f80>(bytes),
                finite_float16_scalar::<0x7f80>(bytes)
            );
        }
    }
}
