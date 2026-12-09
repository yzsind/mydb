use super::*;

fn unhex(s: &str) -> Vec<u8> {
    s.as_bytes()
        .chunks_exact(2)
        .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
        .collect()
}
fn binary(v: &[u8]) -> Value {
    Value::Bytes(v.to_vec())
}
fn output(v: Value) -> Vec<u8> {
    let Value::Bytes(v) = v else {
        panic!("expected binary")
    };
    v
}
fn fixture() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/sm-crypto-bc180.json"
    ))
    .unwrap()
}

#[test]
fn sm_crypto_sm3_known_answers_and_cancellation_chunks() {
    for (input, expected) in [
        (
            Vec::new(),
            "1ab21d8355cfa17f8e61194831e81a8f22bec8c728fefb747ed035eb5082aa2b",
        ),
        (
            b"abc".to_vec(),
            "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0",
        ),
        (
            b"abcd".repeat(16),
            "debe9ff92275b8a138604889c18e5a4d6fdb70e5387e5765293dcba39c0c5732",
        ),
    ] {
        assert_eq!(sm3_digest(&[&input]).unwrap().as_slice(), unhex(expected));
    }
    let long = vec![b'a'; 1_000_000];
    let external = openssl::hash::hash(MessageDigest::sm3(), &long).unwrap();
    assert_eq!(sm3_digest(&[&long]).unwrap(), external.as_ref());
}

#[test]
fn sm_crypto_sm4_independent_mode_vectors_and_chunk_boundary() {
    let fixture = fixture();
    let key = unhex("0123456789abcdeffedcba9876543210");
    let iv = unhex("000102030405060708090a0b0c0d0e0f");
    for vector in fixture["sm4"].as_array().unwrap() {
        let mode = vector["mode"].as_str().unwrap();
        let length = vector["length"].as_u64().unwrap() as usize;
        let message: Vec<u8> = (0..length).map(|i| i as u8).collect();
        let mut args = vec![binary(&message), binary(&key), Value::String(mode.into())];
        if mode != "ecb" {
            args.push(binary(&iv));
        }
        let encrypted = output(eval_values("SM4_ENCRYPT", &args).unwrap());
        if let Some(expected) = vector["ciphertext"].as_str() {
            assert_eq!(encrypted, unhex(expected), "{mode} {length}");
        } else {
            use sha2::Digest;
            assert_eq!(
                sha2::Sha256::digest(&encrypted).as_slice(),
                unhex(vector["ciphertext_sha256"].as_str().unwrap()),
                "{mode} {length}"
            );
        }
        args[0] = binary(&encrypted);
        assert_eq!(
            output(eval_values("SM4_DECRYPT", &args).unwrap()),
            message,
            "{mode} {length}"
        );
    }
    // GB/T 32907's single-block result (SQL ECB also appends a full pad block).
    let encrypted = output(
        eval_values(
            "SM4_ENCRYPT",
            &[binary(&key), binary(&key), Value::String("ecb".into())],
        )
        .unwrap(),
    );
    assert_eq!(&encrypted[..16], unhex("681edf34d206965e86b3e94f536e4246"));
}

#[test]
fn sm_crypto_gcm_independent_vectors_and_authentication_failures() {
    let fixture = fixture();
    let key = unhex("0123456789abcdeffedcba9876543210");
    let nonce = unhex("000102030405060708090a0b");
    for vector in fixture["gcm"].as_array().unwrap() {
        let message = unhex(vector["message"].as_str().unwrap());
        let aad = unhex(vector["aad"].as_str().unwrap());
        let mut args = vec![binary(&message), binary(&key), binary(&nonce), binary(&aad)];
        let encrypted = output(eval_values("SM4_GCM_ENCRYPT", &args).unwrap());
        assert_eq!(
            encrypted,
            unhex(vector["ciphertext_and_tag"].as_str().unwrap())
        );
        args[0] = binary(&encrypted);
        assert_eq!(
            output(eval_values("SM4_GCM_DECRYPT", &args).unwrap()),
            message
        );
        for position in 0..encrypted.len() {
            let mut corrupted = encrypted.clone();
            corrupted[position] ^= 1;
            args[0] = binary(&corrupted);
            assert!(eval_values("SM4_GCM_DECRYPT", &args).is_err());
        }
        args[0] = binary(&encrypted);
        for index in 1..4 {
            let mut changed = args.clone();
            let mut bytes = bytes(&changed[index]).unwrap().to_vec();
            if bytes.is_empty() {
                bytes.push(1);
            } else {
                bytes[0] ^= 1;
            }
            changed[index] = binary(&bytes);
            assert!(eval_values("SM4_GCM_DECRYPT", &changed).is_err());
        }
    }
    for length in 0..16 {
        assert!(eval_values(
            "SM4_GCM_DECRYPT",
            &[binary(&vec![0; length]), binary(&key), binary(&nonce)]
        )
        .is_err());
    }
}

#[test]
fn sm_crypto_sm2_independent_der_signatures_and_ciphertext() {
    let fixture = fixture();
    let private = unhex(fixture["private_key_der"].as_str().unwrap());
    let public = unhex(fixture["public_key_der"].as_str().unwrap());
    let message = unhex(fixture["message"].as_str().unwrap());
    let encrypted = unhex(fixture["ciphertext_der"].as_str().unwrap());
    assert_eq!(
        output(eval_values("SM2_DECRYPT", &[binary(&encrypted), binary(&private)]).unwrap()),
        message
    );
    for vector in fixture["signatures"].as_array().unwrap() {
        let msg = unhex(vector["message"].as_str().unwrap());
        let id = unhex(vector["id"].as_str().unwrap());
        let signature = unhex(vector["signature"].as_str().unwrap());
        let mut args = vec![
            binary(&msg),
            binary(&signature),
            binary(&public),
            binary(&id),
        ];
        assert_eq!(eval_values("SM2_VERIFY", &args).unwrap(), Value::Int(1));
        args[0] = binary(b"different");
        assert_eq!(eval_values("SM2_VERIFY", &args).unwrap(), Value::Int(0));
        args[0] = binary(&msg);
        args[3] = binary(b"different");
        assert_eq!(eval_values("SM2_VERIFY", &args).unwrap(), Value::Int(0));
        let signed = output(
            eval_values("SM2_SIGN", &[binary(&msg), binary(&private), binary(&id)]).unwrap(),
        );
        assert_eq!(
            eval_values(
                "SM2_VERIFY",
                &[binary(&msg), binary(&signed), binary(&public), binary(&id)]
            )
            .unwrap(),
            Value::Int(1)
        );
    }
    for _ in 0..3 {
        let ciphertext =
            output(eval_values("SM2_ENCRYPT", &[binary(&message), binary(&public)]).unwrap());
        assert_eq!(
            output(eval_values("SM2_DECRYPT", &[binary(&ciphertext), binary(&private)]).unwrap()),
            message
        );
    }
    for i in [4, 35, 70, encrypted.len() - 1] {
        let mut corrupted = encrypted.clone();
        corrupted[i] ^= 1;
        assert!(eval_values("SM2_DECRYPT", &[binary(&corrupted), binary(&private)]).is_err());
    }
}

#[test]
fn sm_crypto_sm2_strict_formats_and_boundaries() {
    let fixture = fixture();
    let private = unhex(fixture["private_key_der"].as_str().unwrap());
    let public = unhex(fixture["public_key_der"].as_str().unwrap());
    for (label, der, is_private) in [
        ("PRIVATE KEY", &private, true),
        ("PUBLIC KEY", &public, false),
    ] {
        let pem = format!(
            "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
            base64::engine::general_purpose::STANDARD.encode(der)
        );
        assert!(key_der(pem.as_bytes(), is_private).is_ok());
        for suffix in [vec![0], der.clone(), b"garbage".to_vec()] {
            let mut corrupt = der.clone();
            corrupt.extend(suffix);
            assert!(key_der(&corrupt, is_private).is_err());
        }
        assert!(key_der(pem.replace(label, "EC PRIVATE KEY").as_bytes(), is_private).is_err());
        assert!(key_der(pem.repeat(2).as_bytes(), is_private).is_err());
    }
    assert!(private_key(&public).is_err());
    assert!(public_key(&private).is_err());
    assert!(!canonical_der(&[0x30, 0x80, 0, 0], 0));
    assert!(!canonical_der(&[0x30, 0x81, 1, 0], 0));
    assert!(!valid_signature(&unhex("300702020001020101")));
    assert!(eval_values("SM2_ENCRYPT", &[binary(&[]), binary(&public)]).is_err());
    assert!(eval_values(
        "SM2_ENCRYPT",
        &[binary(&vec![0; MAX_SM2_MESSAGE + 1]), binary(&public)]
    )
    .is_err());
    let message = vec![0; MAX_SM2_MESSAGE];
    let encrypted =
        output(eval_values("SM2_ENCRYPT", &[binary(&message), binary(&public)]).unwrap());
    assert_eq!(
        output(eval_values("SM2_DECRYPT", &[binary(&encrypted), binary(&private)]).unwrap()),
        message
    );
    assert!(eval_values(
        "SM2_SIGN",
        &[binary(b"m"), binary(&private), binary(&vec![0; 8191])]
    )
    .is_err());
    let sig = output(eval_values("SM2_SIGN", &[binary(b"m"), binary(&private)]).unwrap());
    assert_eq!(
        eval_values(
            "SM2_VERIFY",
            &[
                binary(b"m"),
                binary(&sig),
                binary(&public),
                binary(DEFAULT_ID)
            ]
        )
        .unwrap(),
        Value::Int(1)
    );
}

#[test]
fn sm_crypto_rejects_invalid_modes_key_sizes_and_types() {
    for mode in ["ecb", "cbc", "ctr", "cfb128", "ofb", "gcm", "unknown", ""] {
        for size in [0, 1, 15, 17, 32] {
            assert!(eval_values(
                "SM4_ENCRYPT",
                &[
                    binary(b"m"),
                    binary(&vec![0; size]),
                    Value::String(mode.into()),
                    binary(&[0; 16])
                ]
            )
            .is_err());
        }
    }
    assert!(eval_values(
        "SM4_ENCRYPT",
        &[binary(b"m"), binary(&[0; 16]), Value::String("cbc".into())]
    )
    .is_err());
    assert!(eval_values(
        "SM4_ENCRYPT",
        &[
            binary(b"m"),
            binary(&[0; 16]),
            Value::String("ecb".into()),
            binary(&[0; 16])
        ]
    )
    .is_err());
    assert!(eval_values(
        "SM4_ENCRYPT",
        &[binary(b"m"), Value::Int(123), Value::String("ecb".into())]
    )
    .is_err());
    for size in [0, 1, 11, 13, 16] {
        assert!(eval_values(
            "SM4_GCM_ENCRYPT",
            &[binary(b"m"), binary(&[0; 16]), binary(&vec![0; size])]
        )
        .is_err());
    }
    for name in [
        "SM2_ENCRYPT",
        "SM2_DECRYPT",
        "SM2_SIGN",
        "SM2_VERIFY",
        "SM4_ENCRYPT",
        "SM4_DECRYPT",
        "SM4_GCM_ENCRYPT",
        "SM4_GCM_DECRYPT",
    ] {
        assert!(eval_values(name, &[]).is_err());
        let count = if name == "SM2_SIGN" || name == "SM2_ENCRYPT" || name == "SM2_DECRYPT" {
            2
        } else {
            3
        };
        assert_eq!(
            eval_values(name, &vec![Value::Null; count]).unwrap(),
            Value::Null
        );
    }
}

#[test]
fn sm_crypto_gcm_rfc8998_a1() {
    let args = [
        binary(&unhex("AAAAAAAAAAAAAAAABBBBBBBBBBBBBBBBCCCCCCCCCCCCCCCCDDDDDDDDDDDDDDDDEEEEEEEEEEEEEEEEFFFFFFFFFFFFFFFFEEEEEEEEEEEEEEEEAAAAAAAAAAAAAAAA")),
        binary(&unhex("0123456789ABCDEFFEDCBA9876543210")),
        binary(&unhex("00001234567800000000ABCD")),
        binary(&unhex("FEEDFACEDEADBEEFFEEDFACEDEADBEEFABADDAD2")),
    ];
    assert_eq!(output(eval_values("SM4_GCM_ENCRYPT", &args).unwrap()), unhex("17F399F08C67D5EE19D0DC9969C4BB7D5FD46FD3756489069157B282BB200735D82710CA5C22F0CCFA7CBF93D496AC15A56834CBCF98C397B4024A2691233B8D83DE3541E4C2B58177E065A9BF7B62EC"));
}

#[test]
fn sm_crypto_execution_cache_lifetime_and_cancel_cleanup() {
    let fixture = fixture();
    let secret = unhex(fixture["private_key_der"].as_str().unwrap());
    {
        let _scope = ExecutionScope::enter();
        private_key(&secret).unwrap();
        assert!(KEYS.with(|keys| keys.borrow().as_ref().unwrap().private.is_some()));
        let _nested = ExecutionScope::enter();
        private_key(&secret).unwrap();
    }
    assert!(KEYS.with(|keys| keys.borrow().is_none()));
    let token = crate::engine::cancel::QueryCancelToken::noop();
    token.cancel_local();
    {
        let _token = crate::engine::cancel::enter(token);
        assert_eq!(sm3_digest(&[&vec![0; CHUNK + 1]]).unwrap_err().code(), 1317);
        assert_eq!(
            eval_values("SM2_SIGN", &[binary(b"m"), binary(&secret)])
                .unwrap_err()
                .code(),
            1317
        );
    }
    assert!(eval_values("SM2_SIGN", &[binary(b"m"), binary(&secret)]).is_ok());
}

#[test]
fn sm_crypto_der_mutation_corpus_is_bounded_and_never_panics() {
    let fixture = fixture();
    let public = unhex(fixture["public_key_der"].as_str().unwrap());
    for length in 0..public.len() {
        assert!(public_key(&public[..length]).is_err());
    }
    let mut state = 17u64;
    for length in 0..512 {
        let mut data = vec![0; length];
        for byte in &mut data {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            *byte = (state >> 32) as u8;
        }
        canonical_der(&data, 0);
        valid_signature(&data);
        ciphertext_size(&data);
        key_der(&data, false).ok();
    }
}
