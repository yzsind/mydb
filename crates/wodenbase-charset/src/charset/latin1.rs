//! Factual MySQL 8.0.46 latin1 maps captured by the mainstream generator.
use std::borrow::Cow;

const RECORD: usize = 34;
const DATA: &[u8; 256 * RECORD] = include_bytes!("latin1.bin");

#[inline]
pub(super) fn character(byte: u8) -> char {
    let pos = usize::from(byte) * RECORD;
    char::from_u32(u32::from(u16::from_le_bytes([DATA[pos], DATA[pos + 1]]))).unwrap()
}

#[inline]
pub(super) fn scalar(ch: char) -> Option<u8> {
    let cp = ch as u32;
    if cp < 128 || (0xa0..=0xff).contains(&cp) {
        return Some(cp as u8);
    }
    Some(match cp {
        0x20ac => 0x80,
        0x81 => 0x81,
        0x201a => 0x82,
        0x192 => 0x83,
        0x201e => 0x84,
        0x2026 => 0x85,
        0x2020 => 0x86,
        0x2021 => 0x87,
        0x2c6 => 0x88,
        0x2030 => 0x89,
        0x160 => 0x8a,
        0x2039 => 0x8b,
        0x152 => 0x8c,
        0x8d => 0x8d,
        0x17d => 0x8e,
        0x8f => 0x8f,
        0x90 => 0x90,
        0x2018 => 0x91,
        0x2019 => 0x92,
        0x201c => 0x93,
        0x201d => 0x94,
        0x2022 => 0x95,
        0x2013 => 0x96,
        0x2014 => 0x97,
        0x2dc => 0x98,
        0x2122 => 0x99,
        0x161 => 0x9a,
        0x203a => 0x9b,
        0x153 => 0x9c,
        0x9d => 0x9d,
        0x17e => 0x9e,
        0x178 => 0x9f,
        _ => return None,
    })
}

pub(super) fn decode(bytes: &[u8]) -> String {
    if super::native_ascii(bytes) {
        // SAFETY: ASCII is a subset of UTF-8.
        return unsafe { String::from_utf8_unchecked(bytes.to_vec()) };
    }
    let mut text = String::with_capacity(bytes.len().saturating_mul(2));
    for &byte in bytes {
        text.push(character(byte));
    }
    text
}

pub(super) fn encode(text: &str, replacement: bool) -> Option<Cow<'_, [u8]>> {
    if super::native_ascii(text.as_bytes()) {
        return Some(Cow::Borrowed(text.as_bytes()));
    }
    text.chars()
        .map(|ch| scalar(ch).or_else(|| replacement.then_some(b'?')))
        .collect::<Option<Vec<u8>>>()
        .map(Cow::Owned)
}

pub(super) fn case_char(ch: char, upper: bool) -> char {
    scalar(ch).map_or(ch, |byte| {
        character(DATA[usize::from(byte) * RECORD + if upper { 3 } else { 2 }])
    })
}

pub(super) fn weights(id: u16, ch: char) -> Option<&'static [u8]> {
    let collation = match id {
        8 => 0,
        5 => 1,
        15 => 2,
        31 => 3,
        48 => 4,
        94 => 5,
        _ => return None,
    };
    let offset = usize::from(scalar(ch)?) * RECORD + 4 + collation * 5;
    Some(&DATA[offset + 1..offset + 1 + usize::from(DATA[offset])])
}
