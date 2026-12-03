//! Unicode 4.0 DUCET primary weights for the base legacy unicode_ci collations.
//! Generated from https://www.unicode.org/Public/UCA/4.0.0/allkeys-4.0.0.txt.
//! Unicode data license: https://www.unicode.org/license.txt.
const DATA: &[u8] = include_bytes!("charset_uca4_primary.bin");
const COUNT: usize = 12073;
fn u32_at(i: usize) -> u32 {
    u32::from_le_bytes(DATA[i..i + 4].try_into().unwrap())
}
pub(super) fn scalar(ch: char, out: &mut impl FnMut(u16)) {
    let cp = ch as u32;
    // MySQL's UCA 4 tables have one replacement weight for all supplementary scalars.
    if cp > 0xffff {
        out(0xfffd);
        return;
    }
    let mut lo = 0;
    let mut hi = COUNT;
    while lo < hi {
        let mid = (lo + hi) / 2;
        if u32_at(mid * 10) < cp {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo < COUNT && u32_at(lo * 10) == cp {
        let start = u32_at(lo * 10 + 4) as usize;
        let count =
            u16::from_le_bytes(DATA[lo * 10 + 8..lo * 10 + 10].try_into().unwrap()) as usize;
        for i in start..start + count {
            let p = COUNT * 10 + i * 2;
            out(u16::from_le_bytes([DATA[p], DATA[p + 1]]));
        }
    } else {
        let base = if (0x4e00..=0x9fa5).contains(&cp) {
            0xfb40
        } else if (0x3400..=0x4db5).contains(&cp) {
            0xfb80
        } else {
            0xfbc0
        };
        out(base + (cp >> 15) as u16);
        out(0x8000 | (cp & 0x7fff) as u16);
    }
}
