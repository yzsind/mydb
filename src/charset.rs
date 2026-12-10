//! SQL error and result-row adapters for the independent charset crate.

use crate::types::{QueryError, Value};
use wodenbase_charset::{Error, ErrorKind};

pub use wodenbase_charset::{
    collation_id, collation_key, collation_key_by_id, collation_key_by_id_into,
    collation_name_for_id, collation_order_prefix_by_id_into, collation_search_key_by_id_into,
    collations, compare_string_to_order_key, compare_strings, compare_strings_by_id,
    compute_pad_space, default_collation_info, default_collation_is_ci, default_compare_strings,
    default_string_key, default_string_key_into, encode_string_lossy_cow_info, legacy_case_char,
    like_chars_equal, like_chars_equal_for_info, normalize_charset_name, normalize_collation_name,
    resolve_collation_id, resolve_result_charset, weight_string, with_collation_key_by_id,
    with_default_string_key, CharsetInfo, CollationInfo, BINARY_COLLATION_ID, CHARSETS,
    DEFAULT_CHARSET, DEFAULT_COLLATION, UTF8MB4_0900_AI_CI_ID,
};

pub(crate) use wodenbase_charset::{
    ascii_collation_sort_key_size, collation_key_for_info_into, collation_key_prefix_by_id_into,
    compare_strings_for_info, has_uca_ascii_ignorables, like_char_ascii_weight_for_info,
    like_char_equals_ascii_for_info, pack_short_collation_key_for_info,
    prefix_with_encoded_byte_limit, string_equals_empty_for_info, strings_equal_for_info,
    uca9_prefix_successor, uca9_primary_byte_bound, uca9_primary_weights_into, PreparedLikeChar,
};

fn query_error(error: Error) -> QueryError {
    use crate::error::catalog::*;
    let spec = match error.kind() {
        ErrorKind::InvalidClientCharset => ER_WRONG_VALUE_FOR_VAR,
        ErrorKind::UnknownCollation => ER_UNKNOWN_COLLATION,
        ErrorKind::CollationCharsetMismatch => ER_COLLATION_CHARSET_MISMATCH,
        ErrorKind::InvalidStringValue => ER_TRUNCATED_WRONG_VALUE_FOR_FIELD,
        ErrorKind::UnknownCharset => ER_UNKNOWN_CHARACTER_SET,
        ErrorKind::Unsupported => ER_NOT_SUPPORTED_YET,
    };
    spec.error(error.into_message())
}

#[inline]
pub fn resolve_charset(name: &str) -> Result<&'static CharsetInfo, QueryError> {
    wodenbase_charset::resolve_charset(name).map_err(query_error)
}

#[inline]
pub fn resolve_client_charset(name: &str) -> Result<&'static CharsetInfo, QueryError> {
    wodenbase_charset::resolve_client_charset(name).map_err(query_error)
}

#[inline]
pub fn resolve_client_charset_id(id: u16) -> Result<&'static CharsetInfo, QueryError> {
    wodenbase_charset::resolve_client_charset_id(id).map_err(query_error)
}

#[inline]
pub fn client_charset_id(name: &str) -> Result<u16, QueryError> {
    wodenbase_charset::client_charset_id(name).map_err(query_error)
}

#[inline]
pub fn resolve_collation(name: &str) -> Result<&'static CollationInfo, QueryError> {
    wodenbase_charset::resolve_collation(name).map_err(query_error)
}

#[inline]
pub fn default_collation_for_charset(charset: &str) -> Result<&'static str, QueryError> {
    wodenbase_charset::default_collation_for_charset(charset).map_err(query_error)
}

#[inline]
pub fn validate_charset_collation_pair(
    charset: &str,
    collation: &str,
) -> Result<(&'static CharsetInfo, &'static CollationInfo), QueryError> {
    wodenbase_charset::validate_charset_collation_pair(charset, collation).map_err(query_error)
}

#[inline]
pub fn resolve_collation_id_checked(id: u16) -> Result<&'static CollationInfo, QueryError> {
    wodenbase_charset::resolve_collation_id_checked(id).map_err(query_error)
}

#[inline]
pub fn validate_text_for_charset(charset: &str, value: &str) -> Result<(), QueryError> {
    wodenbase_charset::validate_text_for_charset(charset, value).map_err(query_error)
}

#[inline]
pub fn decode_bytes(charset: &str, bytes: &[u8]) -> Result<String, QueryError> {
    wodenbase_charset::decode_bytes(charset, bytes).map_err(query_error)
}

#[inline]
pub(crate) fn decode_literal_bytes(charset: &str, bytes: &[u8]) -> Result<String, QueryError> {
    wodenbase_charset::decode_literal_bytes(charset, bytes).map_err(query_error)
}

#[inline]
pub(crate) fn decode_bytes_prefix(charset: &str, bytes: &[u8]) -> Result<String, QueryError> {
    wodenbase_charset::decode_bytes_prefix(charset, bytes).map_err(query_error)
}

#[inline]
pub fn validate_bytes_for_charset(charset: &str, bytes: &[u8]) -> Result<(), QueryError> {
    wodenbase_charset::validate_bytes_for_charset(charset, bytes).map_err(query_error)
}

#[inline]
pub fn encode_string(charset: &str, value: &str) -> Result<Vec<u8>, QueryError> {
    wodenbase_charset::encode_string(charset, value).map_err(query_error)
}

#[inline]
pub fn encode_string_with_replacement(charset: &str, value: &str) -> Result<Vec<u8>, QueryError> {
    wodenbase_charset::encode_string_with_replacement(charset, value).map_err(query_error)
}

#[inline]
pub(crate) fn encode_file_text(charset: &str, text: &str) -> Result<Vec<u8>, QueryError> {
    wodenbase_charset::encode_file_text(charset, text).map_err(query_error)
}

pub fn character_sets_rows() -> Vec<Vec<Value>> {
    CHARSETS
        .iter()
        .map(|charset| {
            vec![
                Value::String(charset.name.to_string()),
                Value::String(charset.default_collation.to_string()),
                Value::String(charset.description.to_string()),
                Value::Int(charset.max_len as i64),
            ]
        })
        .collect()
}

pub fn collations_rows() -> Vec<Vec<Value>> {
    collations()
        .iter()
        .map(|collation| {
            vec![
                Value::String(collation.name.to_string()),
                Value::String(collation.charset.to_string()),
                Value::Int(collation.id as i64),
                Value::String(if collation.is_default { "Yes" } else { "" }.to_string()),
                Value::String(if collation.is_compiled { "Yes" } else { "" }.to_string()),
                Value::Int(collation.sort_len as i64),
                Value::String(collation.pad_attribute.to_string()),
            ]
        })
        .collect()
}

pub fn collation_applicability_rows() -> Vec<Vec<Value>> {
    collations()
        .iter()
        .map(|collation| {
            vec![
                Value::String(collation.name.to_string()),
                Value::String(collation.charset.to_string()),
            ]
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charset_domain_errors_preserve_sql_conditions() {
        let cases = [
            (
                resolve_charset("missing").unwrap_err(),
                1115,
                "42000",
                "unknown character set: 'missing'",
            ),
            (
                resolve_client_charset("utf16").unwrap_err(),
                1231,
                "42000",
                "Variable 'character_set_client' can't be set to the value of 'utf16'",
            ),
            (
                resolve_collation("missing").unwrap_err(),
                1273,
                "HY000",
                "unknown collation: 'missing'",
            ),
            (
                resolve_collation_id_checked(u16::MAX).unwrap_err(),
                1273,
                "HY000",
                "unknown collation id: 65535",
            ),
            (
                validate_charset_collation_pair("ascii", "latin1_swedish_ci").unwrap_err(),
                1253,
                "42000",
                "COLLATION 'latin1_swedish_ci' is not valid for CHARACTER SET 'ascii'",
            ),
            (
                decode_bytes("ascii", &[255]).unwrap_err(),
                1366,
                "HY000",
                "incorrect string value for character set 'ascii'",
            ),
            (
                encode_string("utf8mb3", "😀").unwrap_err(),
                1366,
                "HY000",
                "incorrect string value for character set 'utf8mb3'",
            ),
        ];
        for (error, code, state, message) in cases {
            assert_eq!(error.code(), code);
            assert_eq!(error.sql_state().as_str(), state);
            assert_eq!(error.message(), message);
        }
        let unsupported = collations().iter().find(|info| !info.is_compiled).unwrap();
        let error = resolve_collation(unsupported.name).unwrap_err();
        assert_eq!(error.code(), 1235);
        assert_eq!(error.sql_state().as_str(), "42000");
        assert_eq!(
            error.message(),
            format!(
                "Collation '{}' is not implemented; use utf8mb4_0900_ai_ci or utf8mb4_0900_bin",
                unsupported.name
            )
        );
    }

    #[test]
    fn charset_wrappers_preserve_unknown_name_errors() {
        let expected = resolve_charset("'MISSING'").unwrap_err();
        for error in [
            resolve_client_charset("'MISSING'").unwrap_err(),
            client_charset_id("'MISSING'").unwrap_err(),
            default_collation_for_charset("'MISSING'").unwrap_err(),
            validate_charset_collation_pair("'MISSING'", DEFAULT_COLLATION).unwrap_err(),
            validate_text_for_charset("'MISSING'", "text").unwrap_err(),
            validate_bytes_for_charset("'MISSING'", b"text").unwrap_err(),
            decode_bytes("'MISSING'", b"text").unwrap_err(),
            decode_bytes_prefix("'MISSING'", b"text").unwrap_err(),
            encode_string("'MISSING'", "text").unwrap_err(),
            encode_string_with_replacement("'MISSING'", "text").unwrap_err(),
            encode_file_text("'MISSING'", "text").unwrap_err(),
        ] {
            assert_eq!(error, expected);
        }
        assert_eq!(
            resolve_client_charset_id(u16::MAX).unwrap_err(),
            resolve_collation_id_checked(u16::MAX).unwrap_err()
        );
    }
}
