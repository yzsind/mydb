//! GB2312 repertoire and canonical mappings verified against MySQL 8.0.46.
//! GBK has additional characters and different mappings for several symbols.
const DECODE: &[u8; 87 * 94 * 2] = include_bytes!("gb2312_decode.bin");
const ENCODE: &[u8] = include_bytes!("gb2312_encode.bin");

fn double_byte(lead: u8, trail: u8) -> Option<char> {
    if !(0xa1..=0xf7).contains(&lead) || !(0xa1..=0xfe).contains(&trail) {
        return None;
    }
    let offset = (usize::from(lead - 0xa1) * 94 + usize::from(trail - 0xa1)) * 2;
    let scalar = u16::from_be_bytes([DECODE[offset], DECODE[offset + 1]]);
    (scalar != 0)
        .then(|| char::from_u32(u32::from(scalar)))
        .flatten()
}

pub(super) fn decode(bytes: &[u8]) -> Option<String> {
    let mut result = String::with_capacity(bytes.len());
    let mut offset = 0;
    while let Some(&lead) = bytes.get(offset) {
        if lead < 0x80 {
            result.push(char::from(lead));
            offset += 1;
        } else {
            result.push(double_byte(lead, *bytes.get(offset + 1)?)?);
            offset += 2;
        }
    }
    Some(result)
}

pub(super) fn encode(text: &str) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len());
    for ch in text.chars() {
        if ch.is_ascii() {
            bytes.push(ch as u8);
            continue;
        }
        let (mut low, mut high) = (0, ENCODE.len() / 4);
        while low < high {
            let middle = low + (high - low) / 2;
            let offset = middle * 4;
            let scalar = u16::from_be_bytes([ENCODE[offset], ENCODE[offset + 1]]) as u32;
            if scalar < ch as u32 {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let offset = low * 4;
        let entry = ENCODE.get(offset..offset + 4)?;
        if u32::from(u16::from_be_bytes([entry[0], entry[1]])) != ch as u32 {
            return None;
        }
        bytes.extend_from_slice(&entry[2..]);
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn audit_reports_gb2312_repertoire_roundtrips_without_gbk_extensions() {
        for pair in ENCODE.chunks_exact(4) {
            let text = char::from_u32(u16::from_be_bytes([pair[0], pair[1]]) as u32)
                .unwrap()
                .to_string();
            assert_eq!(decode(&pair[2..]).as_deref(), Some(text.as_str()));
            assert_eq!(encode(&text).as_deref(), Some(&pair[2..]));
        }
        assert!(decode(&[0x81, 0x40]).is_none());
        assert!(decode(&[0xa2, 0xa1]).is_none());
        assert_eq!(decode(&[0xa1, 0xa4]).as_deref(), Some("・"));
        assert_eq!(encode("・"), Some(vec![0xa1, 0xa4]));
    }
}
