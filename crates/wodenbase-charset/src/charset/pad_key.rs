//! Sortable finite keys for comparisons with infinitely repeated PAD SPACE.
//! A terminator orders between negative/positive suffixes; space runs carry
//! their length in the direction of the following non-space weight. This
//! avoids padding every value to its column's maximum length.
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PadKeyMode {
    Byte,
    Wide(u16),
}

pub(super) fn mode(info: &CollationInfo) -> Option<PadKeyMode> {
    if !info.is_compiled || !info.pad_space {
        return None;
    }
    if info.binary || info.native_charset.is_some() || info.charset == "ascii" {
        return Some(PadKeyMode::Byte);
    }
    if matches!(info.name, "utf8mb4_general_ci" | "utf8mb3_general_ci") {
        return Some(PadKeyMode::Wide(0x20));
    }
    legacy_primary(info).then_some(PadKeyMode::Wide(0x0209))
}

pub(super) enum Units<'a> {
    Bytes(CollationWeights<'a>),
    Binary(Cow<'a, [u8]>, usize),
    General(std::str::Chars<'a>),
    Uca(CollationWeights<'a>),
}
impl<'a> Units<'a> {
    fn new(info: &'a CollationInfo, text: &'a str) -> Self {
        match info.pad_key.expect("PAD key descriptor") {
            PadKeyMode::Byte if native_binary(info) || native_primary(info) || !info.binary => {
                Self::Bytes(CollationWeights::new(info, text))
            }
            PadKeyMode::Byte => Self::Binary(binary_collation_bytes(info, text), 0),
            PadKeyMode::Wide(0x20) => Self::General(text.chars()),
            PadKeyMode::Wide(_) => Self::Uca(CollationWeights::new(info, text)),
        }
    }
}
impl Iterator for Units<'_> {
    type Item = u32;
    fn next(&mut self) -> Option<u32> {
        match self {
            Self::Bytes(bytes) => bytes.next().map(u32::from),
            Self::Binary(bytes, pos) => {
                let byte = *bytes.get(*pos)?;
                *pos += 1;
                Some(u32::from(byte))
            }
            Self::General(chars) => chars
                .next()
                .map(|ch| u32::from(legacy_general::primary(ch))),
            Self::Uca(bytes) => Some(u32::from(u16::from_be_bytes([
                bytes.next()?,
                bytes.next().expect("complete UCA unit"),
            ]))),
        }
    }
}
fn padding(mode: PadKeyMode) -> u32 {
    match mode {
        PadKeyMode::Byte => 32,
        PadKeyMode::Wide(pad) => u32::from(pad),
    }
}

fn compare_units(
    mut left: impl Iterator<Item = u32>,
    mut right: impl Iterator<Item = u32>,
    pad: u32,
) -> Ordering {
    loop {
        match (left.next(), right.next()) {
            (None, None) => return Ordering::Equal,
            (Some(a), Some(b)) => match a.cmp(&b) {
                Ordering::Equal => {}
                other => return other,
            },
            (Some(a), None) => {
                return std::iter::once(a)
                    .chain(left)
                    .find(|&v| v != pad)
                    .map_or(Ordering::Equal, |v| v.cmp(&pad))
            }
            (None, Some(b)) => {
                return std::iter::once(b)
                    .chain(right)
                    .find(|&v| v != pad)
                    .map_or(Ordering::Equal, |v| pad.cmp(&v))
            }
        }
    }
}

fn compare_byte_slices(left: &[u8], right: &[u8]) -> Ordering {
    if left.len() == right.len() {
        return left.cmp(right);
    }
    let length = left.len().min(right.len());
    let order = left[..length].cmp(&right[..length]);
    if !order.is_eq() {
        return order;
    }
    if left.len() > right.len() {
        left[length..]
            .iter()
            .find(|&&b| b != 32)
            .map_or(Ordering::Equal, |b| b.cmp(&32))
    } else {
        right[length..]
            .iter()
            .find(|&&b| b != 32)
            .map_or(Ordering::Equal, |b| 32.cmp(b))
    }
}

pub(super) fn compare(info: &CollationInfo, left: &str, right: &str) -> Ordering {
    if left == right {
        return Ordering::Equal;
    }
    if info.binary && info.native_charset.is_none() {
        return compare_byte_slices(
            &binary_collation_bytes(info, left),
            &binary_collation_bytes(info, right),
        );
    }
    // Scalar native streams, UCA4 and general weights are context-free.
    // Other legacy binary codecs have a whole-value fallback domain, so
    // only their complete encoded inputs can be compared safely.
    let cancellable = !info.binary
        || info.native_charset.is_some()
        || matches!(
            info.charset,
            "utf8mb4" | "utf8mb3" | "ucs2" | "utf16" | "utf16le" | "utf32" | "ascii"
        );
    let mut common = if cancellable {
        let length = left.len().min(right.len());
        if left.len() != right.len() && left.as_bytes()[..length] == right.as_bytes()[..length] {
            length
        } else {
            common_collation_input_prefix(left.as_bytes(), right.as_bytes())
        }
    } else {
        0
    };
    while !left.is_char_boundary(common) {
        common -= 1;
    }
    let left = &left[common..];
    let right = &right[common..];
    if info.binary && native_ascii(left.as_bytes()) && native_ascii(right.as_bytes()) {
        return compare_byte_slices(left.as_bytes(), right.as_bytes());
    }
    compare_units(
        Units::new(info, left),
        Units::new(info, right),
        padding(info.pad_key.unwrap()),
    )
}

pub(super) fn equals_empty(info: &CollationInfo, value: &str) -> bool {
    Units::new(info, value).all(|unit| unit == padding(info.pad_key.unwrap()))
}

pub(super) struct Keys<'a> {
    units: Units<'a>,
    mode: PadKeyMode,
    pending: [u8; 16],
    position: usize,
    len: usize,
    finished: bool,
    leading_spaces: usize,
    include_end: bool,
}
impl<'a> Keys<'a> {
    pub(super) fn new(info: &'a CollationInfo, value: &'a str) -> Self {
        Self {
            units: Units::new(info, value),
            mode: info.pad_key.unwrap(),
            pending: [0; 16],
            position: 0,
            len: 0,
            finished: false,
            leading_spaces: 0,
            include_end: true,
        }
    }
    pub(super) fn prefix(info: &'a CollationInfo, value: &'a str) -> Self {
        let mut keys = Self::new(info, value);
        keys.include_end = false;
        keys
    }
    fn push(&mut self, byte: u8) {
        self.pending[self.len] = byte;
        self.len += 1;
    }
    fn symbol(&mut self, unit: u32) {
        match self.mode {
            PadKeyMode::Byte => self.push(unit as u8),
            PadKeyMode::Wide(_) => {
                for b in (unit as u16).to_be_bytes() {
                    self.push(b);
                }
            }
        }
    }
    fn run(&mut self, count: u64, descending: bool) {
        if count < 255 {
            self.push(if descending {
                255 - count as u8
            } else {
                count as u8
            });
        } else {
            self.push(if descending { 0 } else { 255 });
            for b in (if descending { !count } else { count }).to_be_bytes() {
                self.push(b);
            }
        }
    }
    fn refill(&mut self) -> bool {
        if self.finished {
            return false;
        }
        self.len = 0;
        self.position = 0;
        self.leading_spaces = 0;
        let pad = padding(self.mode);
        let mut spaces = 0u64;
        let unit = loop {
            match self.units.next() {
                Some(unit) if unit == pad => spaces = spaces.saturating_add(1),
                Some(unit) => break unit,
                None => {
                    self.finished = true;
                    if !self.include_end {
                        return false;
                    }
                    self.push(2);
                    return true;
                }
            }
        };
        if spaces != 0 && unit > pad && self.mode == PadKeyMode::Byte {
            self.leading_spaces = spaces as usize;
            self.push(unit as u8);
        } else if spaces != 0 {
            self.push(if unit < pad { 1 } else { 3 });
            self.run(spaces, unit > pad);
            self.symbol(unit);
        } else if unit < pad {
            self.push(0);
            self.symbol(unit);
        } else {
            match self.mode {
                PadKeyMode::Byte => self.push(unit as u8),
                PadKeyMode::Wide(_) => {
                    let code = 0x0400 + unit - pad - 1;
                    if code <= 0xfeff {
                        for b in (code as u16).to_be_bytes() {
                            self.push(b);
                        }
                    } else {
                        self.push(255);
                        self.symbol(unit);
                    }
                }
            }
        }
        true
    }
}
impl Iterator for Keys<'_> {
    type Item = u8;
    fn next(&mut self) -> Option<u8> {
        if self.leading_spaces != 0 {
            self.leading_spaces -= 1;
            return Some(32);
        }
        if self.position == self.len && !self.refill() {
            return None;
        }
        if self.leading_spaces != 0 {
            self.leading_spaces -= 1;
            return Some(32);
        }
        let byte = self.pending[self.position];
        self.position += 1;
        Some(byte)
    }
}

#[inline]
fn printable(bytes: &[u8], minimum: u8, ascii_only: bool) -> bool {
    let mut chunks = bytes.chunks_exact(8);
    let threshold = u64::from(minimum) * 0x0101010101010101;
    let mut flags = 0;
    for chunk in &mut chunks {
        let word = u64::from_le_bytes(chunk.try_into().unwrap());
        flags |= word.wrapping_sub(threshold) & !word;
        if ascii_only {
            flags |= word;
        }
    }
    if flags & 0x8080808080808080 != 0 {
        return false;
    }
    chunks
        .remainder()
        .iter()
        .all(|&byte| byte >= minimum && (!ascii_only || byte < 128))
}

fn write_wide(value: &str, pad: u16, out: &mut Vec<u8>) {
    let mut spaces = 0u64;
    let mut emit = |unit: u16| {
        if unit == pad {
            spaces += 1;
            return;
        }
        if spaces != 0 {
            let descending = unit > pad;
            out.push(if descending { 3 } else { 1 });
            if spaces < 255 {
                out.push(if descending {
                    255 - spaces as u8
                } else {
                    spaces as u8
                });
            } else {
                out.push(if descending { 0 } else { 255 });
                out.extend_from_slice(&(if descending { !spaces } else { spaces }).to_be_bytes());
            }
            out.extend_from_slice(&unit.to_be_bytes());
            spaces = 0;
        } else if unit < pad {
            out.push(0);
            out.extend_from_slice(&unit.to_be_bytes());
        } else {
            let code = 0x0400 + u32::from(unit) - u32::from(pad) - 1;
            if code <= 0xfeff {
                out.extend_from_slice(&(code as u16).to_be_bytes());
            } else {
                out.push(255);
                out.extend_from_slice(&unit.to_be_bytes());
            }
        }
    };
    if pad == 32 {
        for ch in value.chars() {
            emit(legacy_general::primary(ch));
        }
    } else {
        for ch in value.chars() {
            uca4::scalar(ch, &mut emit);
        }
    }
    out.push(2);
}

pub(super) fn write(info: &CollationInfo, value: &str, out: &mut Vec<u8>) {
    let raw_binary = info.binary
        && info.native_charset.is_none()
        && !matches!(info.charset, "gb2312" | "sjis" | "cp932" | "euckr");
    let printable = printable(
        value.as_bytes(),
        if info.pad_key == Some(PadKeyMode::Byte) {
            32
        } else {
            33
        },
        !raw_binary,
    );
    if info.pad_key == Some(PadKeyMode::Byte) && printable {
        let start = out.len();
        out.extend_from_slice(value.as_bytes());
        if info.binary {
            // Printable raw binary weights already sort above the terminator.
        } else if info.native_charset == Some(NativeCharset::Latin1) {
            // Captured ASCII weights are one printable unit in all six
            // latin1 collations, including Danish V/W equivalence.
            for byte in &mut out[start..] {
                *byte = latin1::weights(info.id, char::from(*byte)).unwrap()[0];
            }
        } else {
            for byte in &mut out[start..] {
                *byte = byte.to_ascii_uppercase();
            }
        }
        out.push(2);
        return;
    }
    if info.pad_key == Some(PadKeyMode::Wide(32)) && printable {
        let start = out.len();
        let end = start + value.len() * 2;
        out.resize(end + 1, 0);
        for (pair, &byte) in out[start..end].chunks_exact_mut(2).zip(value.as_bytes()) {
            pair.copy_from_slice(&[4, byte.to_ascii_uppercase() - 33]);
        }
        out[end] = 2;
        return;
    }
    // Refill whole encoded units in the full writer. Prefix/packed callers
    // keep the byte iterator; full materialization avoids its per-byte state.
    if let Some(PadKeyMode::Wide(pad)) = info.pad_key {
        write_wide(value, pad, out);
        return;
    }
    let mut keys = Keys::new(info, value);
    while keys.refill() {
        if keys.leading_spaces != 0 {
            out.resize(out.len() + keys.leading_spaces, 32);
        }
        out.extend_from_slice(&keys.pending[..keys.len]);
    }
}

#[cfg(test)]
pub(super) fn test_compare(info: &CollationInfo, left: &str, right: &str) -> Ordering {
    // Independent finite-padding reference; never used by the streaming
    // comparator or the space-run key encoder.
    let mut a: Vec<_> = Units::new(info, left).collect();
    let mut b: Vec<_> = Units::new(info, right).collect();
    let length = a.len().max(b.len());
    a.resize(length, padding(info.pad_key.unwrap()));
    b.resize(length, padding(info.pad_key.unwrap()));
    a.cmp(&b)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn printable_word_proof_matches_byte_reference_on_unaligned_slices() {
        let mut data = [0u8; 288];
        for seed in [0u8, 1, 31, 32, 33, 127, 128, 255] {
            for (index, byte) in data.iter_mut().enumerate() {
                *byte = seed.wrapping_add((index * 37) as u8);
            }
            for offset in 0..16 {
                for length in 0..256 {
                    let bytes = &data[offset..offset + length];
                    for minimum in [32, 33] {
                        for ascii_only in [false, true] {
                            assert_eq!(
                                printable(bytes, minimum, ascii_only),
                                bytes
                                    .iter()
                                    .all(|&b| b >= minimum && (!ascii_only || b < 128))
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn variable_space_runs_and_weight_extremes_match_finite_padding() {
        for info in collations().iter().filter(|info| info.pad_key.is_some()) {
            let mut strings = vec![
                String::new(),
                "\0".into(),
                "\t".into(),
                "a".into(),
                "a\0".into(),
                "!".into(),
                "é".into(),
                "\u{ffff}".into(),
                "\u{10ffff}".into(),
            ];
            for count in [1, 2, 254, 255, 256, 4096] {
                for suffix in ["\0", "\t", "!", "z", " "] {
                    strings.push(format!("a{}{suffix}", " ".repeat(count)));
                }
            }
            for left in &strings {
                let a = collation_key_for_info_bytes(info, left);
                for right in &strings {
                    let reference = test_compare(info, left, right);
                    assert_eq!(
                        compare_strings_for_info(info, left, right),
                        reference,
                        "{} {left:?} {right:?}",
                        info.name
                    );
                    assert_eq!(
                        a.cmp(&collation_key_for_info_bytes(info, right)),
                        reference,
                        "key {} {left:?} {right:?}",
                        info.name
                    );
                }
            }
        }
    }
}
