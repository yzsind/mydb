use super::*;

#[test]
fn mysql80_latin1_binary_order_uses_latin1_codes() {
    assert_eq!(compare_strings("latin1_bin", "€", "À"), Ordering::Less);
    assert_eq!(weight_string("€À", Some("latin1_bin")), [0x80, 0xc0]);
}

#[test]
fn mysql80_chinese_codecs_reject_web_encoding_extensions() {
    for charset in ["gbk", "gb18030"] {
        assert!(decode_bytes(charset, &[0x80]).is_err(), "{charset}");
        assert!(decode_bytes(charset, &[0xff]).is_err(), "{charset}");
        assert!(decode_bytes(charset, &[0x81]).is_err(), "{charset}");
    }
    assert!(encode_string("gbk", "€").is_err());
    assert!(decode_bytes("gbk", &[0xa3, 0xa0]).is_err());
    assert_eq!(decode_bytes("gb18030", &[0xa3, 0xa0]).unwrap(), "\u{e5e5}");
    assert_eq!(encode_string("gb18030", "\u{e5e5}").unwrap(), [0xa3, 0xa0]);
    assert_eq!(encode_string("gb18030", "\u{3000}").unwrap(), [0xa1, 0xa1]);
}

#[test]
fn mysql80_chinese_default_weights_and_like_are_exact() {
    for (name, weights) in [
        ("gbk_chinese_ci", vec![0xd3, 0x21, 0xc1, 0xad]),
        (
            "gb18030_chinese_ci",
            vec![0xff, 0xa0, 0x9b, 0xc1, 0xff, 0xa0, 0x78, 0xbd],
        ),
    ] {
        let info = resolve_collation(name).unwrap();
        assert_eq!(weight_string("中文", Some(name)), weights);
        assert_eq!(
            compare_strings_for_info(info, "AbC ", "abc"),
            Ordering::Equal
        );
        assert!(like_chars_equal_for_info(info, 'a', 'A'));
        assert!(!like_chars_equal_for_info(info, 'é', 'e'));
        assert!(!like_chars_equal_for_info(info, ' ', '\0'));
    }
}

#[test]
fn mysql80_mainstream_maps_roundtrip_all_representable_bmp_scalars() {
    for name in ["gbk", "gb18030", "latin1"] {
        for scalar in 0..=0xffff {
            let Some(ch) = char::from_u32(scalar) else {
                continue;
            };
            let mut buffer = [0; 4];
            let text: &str = ch.encode_utf8(&mut buffer);
            match encode_string(name, text) {
                Ok(bytes) => {
                    assert_eq!(
                        decode_bytes(name, &bytes).unwrap(),
                        text,
                        "{name} U+{scalar:04x}"
                    );
                    assert!(validate_text_for_charset(name, text).is_ok());
                    assert!(validate_bytes_for_charset(name, &bytes).is_ok());
                }
                Err(_) => assert!(validate_text_for_charset(name, text).is_err()),
            }
        }
    }
    for scalar in [
        0x10000, 0x10400, 0x10428, 0x1f600, 0x20000, 0x2a6d6, 0x2a6d7, 0x10ffff,
    ] {
        let text = char::from_u32(scalar).unwrap().to_string();
        assert_eq!(
            decode_bytes("gb18030", &encode_string("gb18030", &text).unwrap()).unwrap(),
            text
        );
        assert!(encode_string("gbk", &text).is_err());
    }
    for raw in [
        &[0x84, 0x31, 0xa5, 0x30][..],
        &[0x8f, 0x39, 0xfe, 0x39],
        &[0xe3, 0x32, 0x9a, 0x36],
        &[0xfe, 0x39, 0xfe, 0x39],
    ] {
        assert!(decode_bytes("gb18030", raw).is_err(), "{raw:x?}");
    }
}

#[test]
fn mysql80_native_keys_preserve_domains_prefixes_padding_and_weights() {
    for name in [
        "latin1_bin",
        "latin1_swedish_ci",
        "latin1_general_ci",
        "latin1_german2_ci",
        "gbk_bin",
        "gbk_chinese_ci",
        "gb18030_bin",
        "gb18030_chinese_ci",
    ] {
        let info = resolve_collation(name).unwrap();
        let values = [
            "",
            "A",
            "a",
            "a ",
            "\0",
            "e",
            "é",
            "€",
            "ÿ",
            "ä",
            "ae",
            "中文",
            "\u{e5e5}",
            "\u{3000}",
            "😀",
            "\u{20000}",
            "\u{10428}",
            "\u{10ffff}",
        ];
        for value in values {
            let key = collation_key(name, value);
            for limit in 0..=key.len() + 1 {
                let mut prefix = vec![17];
                collation_key_prefix_by_id_into(info.id, value, limit, &mut prefix);
                assert_eq!(
                    &prefix[1..],
                    &key[..key.len().min(limit)],
                    "{name} {value:?}"
                );
            }
            let mut reused = vec![42; 100];
            collation_key_for_info_into(info, value, &mut reused);
            assert_eq!(reused, key);
            assert_eq!(
                strings_equal_for_info(info, value, ""),
                string_equals_empty_for_info(info, value)
            );
            for other in values {
                let expected = key.cmp(&collation_key(name, other));
                assert_eq!(
                    compare_strings_for_info(info, value, other),
                    expected,
                    "{name} {value:?} {other:?}"
                );
                assert_eq!(strings_equal_for_info(info, value, other), expected.is_eq());
            }
        }
        assert!(compare_strings_for_info(info, "a", "a ").is_eq());
    }
    // Out-of-repertoire Unicode must never alias valid latin1 0xff bytes.
    assert_ne!(
        collation_key("latin1_bin", "😀"),
        collation_key("latin1_bin", "ÿ\u{0001}\0\u{0001}ö\0")
    );
    assert_eq!(
        weight_string("😀", Some("gb18030_chinese_ci")),
        [0xff, 0x03, 0xd8, 0x48]
    );
    assert_eq!(
        weight_string("\u{20000}", Some("gb18030_chinese_ci")),
        [0xff, 0xa0, 0x28, 0x44]
    );
}

#[test]
fn mysql80_legacy_case_maps_preserve_the_declared_repertoire() {
    for (name, lower, upper, expected) in [
        ("latin1", 'µ', true, 'µ'),
        ("latin1", 'ÿ', true, 'ÿ'),
        ("latin1", 'é', true, 'É'),
        ("gbk", 'é', true, 'é'),
        ("gb18030", 'é', true, 'É'),
        ("gb18030", '\u{10400}', false, '\u{10428}'),
    ] {
        assert_eq!(
            legacy_case_char(resolve_charset(name).unwrap(), lower, upper),
            Some(expected)
        );
    }
}

#[test]
fn untrusted_collation_entrypoints_return_errors_without_defaults() {
    for name in ["missing", "utf8mb4_0900_as_cs", "utf8mb4_unicode_520_ci"] {
        assert!(try_compare_strings(name, "a", "A").is_err());
        assert!(try_collation_key(name, "a").is_err());
    }
    for id in [278, 65535] {
        assert!(try_collation_key_by_id(id, "a").is_err());
    }
}

#[test]
fn collation_scratch_is_reentrant_and_does_not_pin_large_values() {
    with_default_string_key("outer", |outer| {
        let saved = outer.to_vec();
        with_default_string_key("inner", |inner| assert_ne!(inner, saved));
        assert_eq!(outer, saved);
    });
    with_default_string_key(&"界".repeat(100_000), |key| assert!(key.len() > 65536));
    COLLATION_KEY_SCRATCH.with(|buffer| assert!(buffer.borrow().capacity() <= 65536));
}

#[test]
fn sql_literal_replacement_is_separate_from_strict_codecs() {
    for bytes in [&[0x84, 0x31, 0xa5, 0x30][..], &[0xe3, 0x32, 0x9a, 0x36]] {
        assert!(decode_bytes("gb18030", bytes).is_err());
        assert_eq!(decode_literal_bytes("gb18030", bytes).unwrap(), "?");
    }
    assert_eq!(decode_literal_bytes("gbk", &[0xa3, 0xa0]).unwrap(), "?");
    for bytes in [
        &[0x80][..],
        &[0x81],
        &[0x81, 0x30, 0x81],
        &[0x81, 0x30, 0x80, 0x30],
    ] {
        assert!(decode_literal_bytes("gb18030", bytes).is_err());
    }
}

#[test]
fn mysql80_pad_space_orders_control_suffixes_against_virtual_spaces() {
    for name in [
        "latin1_bin",
        "latin1_swedish_ci",
        "gbk_bin",
        "gbk_chinese_ci",
        "gb18030_bin",
        "gb18030_chinese_ci",
        "utf8mb4_bin",
        "utf8mb3_bin",
        "utf8mb4_general_ci",
        "utf8mb3_general_ci",
        "utf8mb4_unicode_ci",
        "ascii_bin",
        "ascii_general_ci",
    ] {
        let info = resolve_collation(name).unwrap();
        for (left, right) in [
            ("\0", ""),
            ("a\0", "a"),
            ("a \0", "a"),
            ("a  \0", "a \0"),
            ("a \0", "a  \0"),
            ("a  !", "a !"),
        ] {
            let expected = if left == "a  \0" {
                Ordering::Greater
            } else {
                Ordering::Less
            };
            let left = if name == "utf8mb4_unicode_ci" {
                left.replace('\0', "\t")
            } else {
                left.into()
            };
            let right = if name == "utf8mb4_unicode_ci" {
                right.replace('\0', "\t")
            } else {
                right.into()
            };
            assert_eq!(
                compare_strings_for_info(info, &left, &right),
                expected,
                "{name} {left:?} {right:?}"
            );
            assert_eq!(
                collation_key(name, &left).cmp(&collation_key(name, &right)),
                expected,
                "key {name} {left:?} {right:?}"
            );
        }
    }
}

#[test]
fn mysql80_ascii_primary_weights_include_punctuation_and_control_order() {
    let text: String = (0u8..128).map(char::from).collect();
    assert_eq!(
        weight_string(&text, Some("ascii_general_ci")),
        (0u8..128)
            .map(|b| b.to_ascii_uppercase())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        compare_strings("ascii_general_ci", "a", "["),
        Ordering::Less
    );
    assert_ne!(
        collation_key("ascii_bin", "é"),
        collation_key("ascii_bin", "e")
    );
    // Prove the printable bulk-key assumption against captured data.
    for id in [5, 8, 15, 31, 48, 94] {
        for byte in 33u8..128 {
            let weights = latin1::weights(id, char::from(byte)).unwrap();
            assert_eq!(weights.len(), 1);
            assert!(weights[0] > 32);
        }
    }
}

#[test]
fn mysql80_order_prefix_never_excludes_a_literal_completion() {
    for name in [
        "latin1_bin",
        "latin1_swedish_ci",
        "gbk_chinese_ci",
        "gb18030_chinese_ci",
        "utf8mb4_bin",
        "utf8mb3_general_ci",
        "utf8mb4_unicode_ci",
        "ascii_general_ci",
        "utf8mb4_0900_ai_ci",
    ] {
        let info = resolve_collation(name).unwrap();
        for prefix in ["", "a", "a ", "a  ", "a\0", "é", "é ", "中"] {
            if validate_text_for_charset(info.charset, prefix).is_err() {
                continue;
            }
            let mut key = Vec::new();
            collation_order_prefix_by_id_into(info.id, prefix, usize::MAX, &mut key);
            for suffix in ["", "\0", "\t", " ", "  ", " \0", "  !", "b", "é", "中"] {
                let value = format!("{prefix}{suffix}");
                if validate_text_for_charset(info.charset, &value).is_err() {
                    continue;
                }
                assert!(
                    collation_key_by_id(info.id, &value).starts_with(&key),
                    "{name} {prefix:?} {suffix:?}: {key:?}"
                );
            }
        }
    }
}

#[test]
fn mysql80_native_byte_validation_agrees_with_strict_decode() {
    for charset in ["latin1", "gbk", "gb18030"] {
        for a in 0..=255u8 {
            assert_eq!(
                validate_bytes_for_charset(charset, &[a]).is_ok(),
                decode_bytes(charset, &[a]).is_ok()
            );
            for b in 0..=255u8 {
                assert_eq!(
                    validate_bytes_for_charset(charset, &[a, b]).is_ok(),
                    decode_bytes(charset, &[a, b]).is_ok(),
                    "{charset} {a:02x}{b:02x}"
                );
            }
        }
        for raw in [
            b"ascii data".as_slice(),
            &[0x81, 0x30, 0x81, 0x30],
            &[0xfe, 0x39, 0xfe, 0x39],
            &[0x81, 0x30, 0xff, 0x30],
            &[0x81, 0x30, 0x81],
        ] {
            assert_eq!(
                validate_bytes_for_charset(charset, raw).is_ok(),
                decode_bytes(charset, raw).is_ok()
            );
        }
    }
}

#[test]
fn mysql80_bulk_ascii_paths_reject_or_decode_high_bytes_at_scan_boundaries() {
    for length in [1, 7, 8, 15, 16, 31, 32, 63, 64, 65, 127, 256, 4096] {
        for offset in 0..16 {
            for position in [0, length / 2, length - 1] {
                let mut backing = vec![b'A'; length + offset];
                backing[offset + position] = 0x80;
                let raw = &backing[offset..];
                for charset in ["gbk", "gb18030"] {
                    assert!(
                        validate_bytes_for_charset(charset, raw).is_err(),
                        "{charset} {length} {offset} {position}"
                    );
                    assert!(decode_bytes(charset, raw).is_err());
                }
                assert_eq!(
                    decode_bytes("latin1", raw).unwrap(),
                    format!(
                        "{}€{}",
                        "A".repeat(position),
                        "A".repeat(length - position - 1)
                    )
                );
            }
        }
        let prefix = "A".repeat(length);
        assert!(validate_text_for_charset("utf8mb3", &format!("{prefix}😀")).is_err());
        assert!(validate_text_for_charset("latin1", &format!("{prefix}中")).is_err());
        assert!(validate_text_for_charset("latin1", &format!("{prefix}€")).is_ok());
    }
}
