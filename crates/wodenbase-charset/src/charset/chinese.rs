//! MySQL 8.0.46 GBK and GB18030-2005 factual mappings and Chinese weights.
//! Generated through SQL by scripts/generate_mainstream_charsets.py; no MySQL
//! implementation code is embedded. See mainstream-manifest.json for hashes.
//! Fixed-width BMP records make scalar encoding/validation a direct lookup.

use std::borrow::Cow;

const GBK_BMP: &[u8; 65536 * 12] = include_bytes!("gbk_bmp.bin");
const GB18030_BMP: &[u8; 65536 * 12] = include_bytes!("gb18030_bmp.bin");
const GBK_DECODE: &[u8; 126 * 190 * 2] = include_bytes!("gbk_decode2.bin");
const GB18030_DECODE: &[u8; 126 * 190 * 2] = include_bytes!("gb18030_decode2.bin");
const FOUR: &[u8; 39420 * 2] = include_bytes!("gb18030_decode4.bin");
const SUPPLEMENT: &[u8] = include_bytes!("gb18030_supplement.bin");

#[derive(Clone, Copy)]
pub(super) struct Codec {
    bmp: &'static [u8; 65536 * 12],
    decode: &'static [u8; 126 * 190 * 2],
    extended: bool,
}

pub(super) const GBK: Codec = Codec {
    bmp: GBK_BMP,
    decode: GBK_DECODE,
    extended: false,
};
pub(super) const GB18030: Codec = Codec {
    bmp: GB18030_BMP,
    decode: GB18030_DECODE,
    extended: true,
};

pub(super) fn codec(name: &str) -> Option<Codec> {
    match name {
        "gbk" => Some(GBK),
        "gb18030" => Some(GB18030),
        _ => None,
    }
}

#[inline]
fn u32_at(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap())
}

fn supplement(cp: u32) -> Option<&'static [u8]> {
    let mut low = 0;
    let mut high = SUPPLEMENT.len() / 16;
    while low < high {
        let mid = low + (high - low) / 2;
        if u32_at(SUPPLEMENT, mid * 16) < cp {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    let record = SUPPLEMENT.get(low * 16..low * 16 + 16)?;
    (u32_at(record, 0) == cp).then_some(record)
}

/// GB18030 four-byte sequences form a mixed-radix integer, not a Unicode
/// scalar. The gap between BMP and supplementary ranges is invalid.
fn four_code(mut index: u32) -> u32 {
    let d = index % 10 + 0x30;
    index /= 10;
    let c = index % 126 + 0x81;
    index /= 126;
    let b = index % 10 + 0x30;
    let a = index / 10 + 0x81;
    (a << 24) | (b << 16) | (c << 8) | d
}

pub(super) fn emit_code(code: u32, out: &mut impl FnMut(u8)) {
    let bytes = code.to_be_bytes();
    let start = if code <= 0x7f {
        3
    } else if code <= 0xffff {
        2
    } else {
        0
    };
    for &byte in &bytes[start..] {
        out(byte);
    }
}

impl Codec {
    #[inline]
    pub(super) fn scalar(self, ch: char) -> Option<u32> {
        let cp = ch as u32;
        if cp < 128 {
            return Some(cp);
        }
        if cp < 65536 {
            let code = u32_at(self.bmp, cp as usize * 12);
            return (code != u32::MAX).then_some(code);
        }
        self.extended.then(|| four_code(189000 + cp - 65536))
    }

    pub(super) fn validate(self, text: &str) -> bool {
        super::native_ascii(text.as_bytes()) || text.chars().all(|ch| self.scalar(ch).is_some())
    }

    pub(super) fn encode(self, text: &str, replacement: bool) -> Option<Cow<'_, [u8]>> {
        if super::native_ascii(text.as_bytes()) {
            return Some(Cow::Borrowed(text.as_bytes()));
        }
        let mut result = Vec::with_capacity(text.len());
        for ch in text.chars() {
            let code = match self.scalar(ch) {
                Some(code) => code,
                None if replacement => u32::from(b'?'),
                None => return None,
            };
            emit_code(code, &mut |byte| result.push(byte));
        }
        Some(Cow::Owned(result))
    }

    pub(super) fn decode(self, bytes: &[u8]) -> Option<String> {
        self.decode_impl(bytes, false)
    }

    pub(super) fn decode_literal(self, bytes: &[u8]) -> Option<String> {
        self.decode_impl(bytes, true)
    }

    fn decode_impl(self, bytes: &[u8], replace_unmapped: bool) -> Option<String> {
        if super::native_ascii(bytes) {
            // SAFETY: every ASCII octet is a valid one-byte UTF-8 scalar.
            return Some(unsafe { String::from_utf8_unchecked(bytes.to_vec()) });
        }
        // A native two-byte BMP unit needs at most three UTF-8 bytes.
        // Four-byte units never expand. Reserve once for the common CJK path.
        let mut text = String::with_capacity(bytes.len().saturating_add(bytes.len().div_ceil(2)));
        self.decode_to(bytes, replace_unmapped, |ch| text.push(ch))?;
        Some(text)
    }

    pub(super) fn validate_bytes(self, bytes: &[u8]) -> bool {
        super::native_ascii(bytes) || self.decode_to(bytes, false, |_| {}).is_some()
    }

    fn decode_to(
        self,
        bytes: &[u8],
        replace_unmapped: bool,
        mut emit: impl FnMut(char),
    ) -> Option<()> {
        let mut pos = 0;
        while let Some(&lead) = bytes.get(pos) {
            if lead < 128 {
                emit(lead as char);
                pos += 1;
                continue;
            }
            if !(0x81..=0xfe).contains(&lead) {
                return None;
            }
            let trail = *bytes.get(pos + 1)?;
            let cp = if self.extended && trail.is_ascii_digit() {
                let third = *bytes.get(pos + 2)?;
                let fourth = *bytes.get(pos + 3)?;
                if !(0x81..=0xfe).contains(&third) || !fourth.is_ascii_digit() {
                    return None;
                }
                let index = (((u32::from(lead - 0x81) * 10 + u32::from(trail - b'0')) * 126
                    + u32::from(third - 0x81))
                    * 10)
                    + u32::from(fourth - b'0');
                pos += 4;
                if index < 39420 {
                    let offset = index as usize * 2;
                    u32::from(u16::from_le_bytes([FOUR[offset], FOUR[offset + 1]]))
                } else if (189000..=1237575).contains(&index) {
                    index - 189000 + 65536
                } else if replace_unmapped {
                    u32::from(b'?')
                } else {
                    return None;
                }
            } else {
                let column = match trail {
                    0x40..=0x7e => trail - 0x40,
                    0x80..=0xfe => trail - 0x41,
                    _ => return None,
                };
                let offset = (usize::from(lead - 0x81) * 190 + usize::from(column)) * 2;
                let cp = u16::from_le_bytes([self.decode[offset], self.decode[offset + 1]]);
                pos += 2;
                if cp == 0 {
                    if replace_unmapped {
                        u32::from(b'?')
                    } else {
                        return None;
                    }
                } else {
                    u32::from(cp)
                }
            };
            emit(char::from_u32(cp)?);
        }
        Some(())
    }

    pub(super) fn weight(self, ch: char) -> Option<u32> {
        let cp = ch as u32;
        if cp < 128 {
            return Some(u32::from(ch.to_ascii_uppercase()));
        }
        self.scalar(ch)?;
        if cp < 65536 {
            return Some(u32_at(self.bmp, cp as usize * 12 + 4));
        }
        Some(supplement(cp).map_or(0xff000000 + 189000 + cp - 65536, |record| u32_at(record, 4)))
    }

    pub(super) fn case_char(self, ch: char, upper: bool) -> char {
        let cp = ch as u32;
        if cp < 128 {
            return if upper {
                ch.to_ascii_uppercase()
            } else {
                ch.to_ascii_lowercase()
            };
        }
        let mapped = if cp < 65536 {
            if self.scalar(ch).is_none() {
                return ch;
            }
            let pair = u32_at(self.bmp, cp as usize * 12 + 8);
            if upper {
                pair >> 16
            } else {
                pair & 0xffff
            }
        } else if self.extended {
            supplement(cp).map_or(cp, |record| u32_at(record, if upper { 12 } else { 8 }))
        } else {
            cp
        };
        char::from_u32(mapped).unwrap_or(ch)
    }
}
