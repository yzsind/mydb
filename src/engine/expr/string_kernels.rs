//! Value kernels shared by interpreted and compiled scalar execution.
use super::{
    mysql_bytes_replace, mysql_case_map, mysql_str_replace, null_or, str_value,
    string_result_exceeds_packet, string_value_for_connection, value_bytes,
};
use crate::types::{QueryError, Value};

/// Trim ASCII spaces in the original binary or character domain.
#[inline]
pub(crate) fn eval_edge_trim_value(value: Value, leading: bool) -> Result<Value, QueryError> {
    null_or(value, |value| {
        if let Value::Bytes(bytes) = value {
            let range = if leading {
                bytes.iter().position(|b| *b != b' ').unwrap_or(bytes.len())..bytes.len()
            } else {
                0..bytes.iter().rposition(|b| *b != b' ').map_or(0, |i| i + 1)
            };
            return Ok(Value::Bytes(bytes[range].to_vec()));
        }
        let text = str_value(&value);
        let trimmed = if leading {
            text.trim_start_matches(' ')
        } else {
            text.trim_end_matches(' ')
        };
        Ok(Value::String(trimmed.to_string()))
    })
}

/// Read the original leading octet without cloning string or binary buffers.
#[inline]
pub(crate) fn eval_ascii_value(value: Value) -> Result<Value, QueryError> {
    null_or(value, |value| {
        let first = match &value {
            Value::String(text) => text.as_bytes().first().copied(),
            Value::SmallString(bytes) => bytes.first().copied(),
            Value::Bytes(bytes) => bytes.first().copied(),
            other => str_value(other).as_bytes().first().copied(),
        };
        Ok(Value::Int(i64::from(first.unwrap_or(0))))
    })
}

/// Pack the leading character bytes; binary inputs use one byte.
#[inline]
pub(crate) fn eval_ord_value(value: Value) -> Result<Value, QueryError> {
    null_or(value, |value| {
        // Byte-oriented UTF-8 leader classification: matches the
        // SQL ORD byte semantics.
        let bytes = value_bytes(&value);
        if bytes.is_empty() {
            return Ok(Value::Int(0));
        }
        let leader = bytes[0];
        let cont_len = if matches!(value, Value::Bytes(_)) || leader & 0x80 == 0 {
            0
        } else if leader & 0xE0 == 0xC0 {
            1
        } else if leader & 0xF0 == 0xE0 {
            2
        } else if leader & 0xF8 == 0xF0 {
            3
        } else {
            0
        };
        let take = (cont_len + 1).min(bytes.len());
        let mut acc: i64 = 0;
        for &b in &bytes[..take] {
            acc = (acc << 8) | b as i64;
        }
        Ok(Value::Int(acc))
    })
}

/// Reverse binary bytes or Unicode scalars without cloning owned bytes.
#[inline]
pub(crate) fn eval_reverse_value(value: Value) -> Result<Value, QueryError> {
    null_or(value, |value| {
        if let Value::Bytes(bytes) = value {
            let mut bytes = bytes;
            bytes.reverse();
            return Ok(Value::Bytes(bytes));
        }
        Ok(Value::String(str_value(&value).chars().rev().collect()))
    })
}

/// Binary lengths count octets; text lengths count Unicode scalars.
#[inline]
pub(crate) fn eval_char_length_value(value: Value) -> Result<Value, QueryError> {
    null_or(value, |value| {
        let len = match &value {
            Value::Bytes(bytes) => bytes.len(),
            _ => str_value(&value).chars().count(),
        };
        Ok(Value::Int(len as i64))
    })
}

#[inline]
pub(crate) fn eval_case_map_value(value: Value, upper: bool) -> Result<Value, QueryError> {
    null_or(value, |value| {
        if matches!(value, Value::Bytes(_)) {
            return Ok(value);
        }
        let charset = super::current_compare_collation_id()
            .and_then(crate::charset::resolve_collation_id)
            .filter(|info| {
                matches!(
                    info.charset,
                    "latin1" | "gbk" | "gb18030" | "ascii" | "binary"
                )
            })
            .and_then(|info| crate::charset::resolve_charset(info.charset).ok());
        let text = str_value(&value);
        let mapped = if let Some(charset) = charset
            .filter(|info| matches!(info.name, "latin1" | "gbk" | "gb18030" | "ascii" | "binary"))
        {
            text.chars()
                .map(|ch| crate::charset::legacy_case_char(charset, ch, upper).unwrap())
                .collect()
        } else {
            mysql_case_map(&text, upper)
        };
        Ok(Value::String(mapped))
    })
}

/// MySQL case-maps genuine BLOB bind parameters in the connection charset,
/// while retaining their byte-valued result. Binary columns and casts keep
/// their ordinary identity mapping. UTF-8 stops at an invalid unit; invalid
/// legacy units retain their octets, matching their native case routines.
pub(crate) fn eval_prepared_byte_case_map(value: Value, upper: bool) -> Result<Value, QueryError> {
    let Value::Bytes(mut bytes) = value else {
        return eval_case_map_value(value, upper);
    };
    if bytes.is_ascii() {
        if upper {
            bytes.make_ascii_uppercase();
        } else {
            bytes.make_ascii_lowercase();
        }
        return Ok(Value::Bytes(bytes));
    }
    let charset = super::connection_charset();
    let map = |text: String| -> Result<Vec<u8>, QueryError> {
        let value = super::with_compare_collation(Some(super::connection_collation_id()), || {
            eval_case_map_value(Value::String(text), upper)
        })?;
        crate::charset::encode_string(charset, &str_value(&value))
    };
    if matches!(charset, "utf8mb4" | "utf8mb3") {
        let text = match std::str::from_utf8(&bytes) {
            Ok(text) => text,
            Err(err) => {
                // SAFETY: valid_up_to is the decoder's complete valid prefix.
                unsafe { std::str::from_utf8_unchecked(&bytes[..err.valid_up_to()]) }
            }
        };
        // MySQL's UTF-8 case mapper stops at its first invalid unit. A
        // supplementary scalar is invalid for the three-byte repertoire.
        let end = if charset == "utf8mb3" {
            text.char_indices()
                .find(|(_, ch)| (*ch as u32) > 0xffff)
                .map_or(text.len(), |(pos, _)| pos)
        } else {
            text.len()
        };
        return Ok(Value::Bytes(
            mysql_case_map(&text[..end], upper).into_bytes(),
        ));
    }
    if let Ok(text) = crate::charset::decode_bytes(charset, &bytes) {
        return Ok(Value::Bytes(map(text)?));
    }
    // The valid-input path above decodes/maps in bulk. This cold path walks
    // malformed or unassigned native units once, preserving each whole unit
    // rather than accidentally folding an ASCII-valued multibyte trail.
    let mut output = Vec::with_capacity(bytes.len());
    let mut pos = 0;
    while pos < bytes.len() {
        let lead = bytes[pos];
        if lead < 128 {
            output.push(if upper {
                lead.to_ascii_uppercase()
            } else {
                lead.to_ascii_lowercase()
            });
            pos += 1;
            continue;
        }
        let width = if matches!(charset, "gbk" | "gb18030") && (0x81..=0xfe).contains(&lead) {
            match bytes.get(pos + 1).copied() {
                Some(trail)
                    if charset == "gb18030"
                        && trail.is_ascii_digit()
                        && bytes
                            .get(pos + 2)
                            .is_some_and(|b| (0x81..=0xfe).contains(b))
                        && bytes.get(pos + 3).is_some_and(u8::is_ascii_digit) =>
                {
                    4
                }
                Some(trail) if (0x40..=0xfe).contains(&trail) && trail != 0x7f => 2,
                _ => 1,
            }
        } else {
            1
        };
        let unit = &bytes[pos..pos + width];
        if let Ok(text) = crate::charset::decode_bytes(charset, unit) {
            output.extend_from_slice(&map(text)?);
        } else {
            output.extend_from_slice(unit);
        }
        pos += width;
    }
    Ok(Value::Bytes(output))
}

#[inline]
pub(crate) fn eval_replace_values(values: &[Value]) -> Result<Value, QueryError> {
    if matches!(values[0], Value::Bytes(_)) {
        let subject = value_bytes(&values[0]);
        let from = value_bytes(&values[1]);
        let to = value_bytes(&values[2]);
        if replace_exceeds_packet(&subject, &from, to.len()) {
            return Ok(Value::Null);
        }
        return Ok(Value::Bytes(mysql_bytes_replace(&subject, &from, &to)));
    }
    let subject = string_value_for_connection(&values[0])?;
    let from = string_value_for_connection(&values[1])?;
    let to = string_value_for_connection(&values[2])?;
    if replace_exceeds_packet(subject.as_bytes(), from.as_bytes(), to.len()) {
        return Ok(Value::Null);
    }
    Ok(Value::String(mysql_str_replace(&subject, &from, &to)))
}

fn replace_exceeds_packet(subject: &[u8], from: &[u8], to_len: usize) -> bool {
    let mut total = subject.len() as u64;
    let cap = crate::engine::sysvar::builtin::connection::max_allowed_packet_bytes();
    if !from.is_empty() && to_len < from.len() && total > cap {
        let shrink = (from.len() - to_len) as u64;
        let mut rest = subject;
        while let Some(start) = memchr::memmem::find(rest, from) {
            total = total.saturating_sub(shrink);
            if total <= cap {
                return false;
            }
            rest = &rest[start + from.len()..];
        }
    }
    if !from.is_empty() && to_len > from.len() {
        let growth = (to_len - from.len()) as u64;
        // Normal small results retain the single-pass replacement kernel.
        if total.saturating_add(((subject.len() / from.len()) as u64).saturating_mul(growth)) > cap
        {
            let mut rest = subject;
            while let Some(start) = memchr::memmem::find(rest, from) {
                total = total.saturating_add(growth);
                if total > cap {
                    return string_result_exceeds_packet("replace", total);
                }
                rest = &rest[start + from.len()..];
            }
        }
    }
    string_result_exceeds_packet("replace", total)
}
