use super::*;
use crate::test_support::TestBucket;

#[test]
fn object_store_access_contract_for_s3_and_oss() {
    for scheme in ["s3", "oss"] {
        let fixture = TestBucket::new(scheme);
        let store = Store::open(&fixture.location, None).unwrap();
        store.check_write(None).unwrap();
        assert_eq!(store.get("missing", 10, None), Err(Error::Missing));
        assert!(!store.exists("missing", None).unwrap());
        store.create("chunk-a", b"payload", None).unwrap();
        store.create("chunk-b", b"payload", None).unwrap();
        store.create("chunk-c", b"payload", None).unwrap();
        assert!(store.exists("chunk-a", None).unwrap());
        assert_eq!(
            store.create("chunk-a", b"overwrite", None),
            Err(Error::Exists)
        );
        assert_eq!(store.get("chunk-a", 7, None).unwrap(), b"payload");
        assert_eq!(store.range("chunk-a", 2, 5, None).unwrap(), b"ylo");
        let race = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let left = scope.spawn(|| {
                race.wait();
                store.create("racing", b"one", None)
            });
            race.wait();
            let right = store.create("racing", b"two", None);
            assert!(matches!(
                (left.join().unwrap(), right),
                (Ok(()), Err(Error::Exists)) | (Err(Error::Exists), Ok(()))
            ));
        });
        assert_eq!(store.get("chunk-a", 6, None), Err(Error::Budget));
        let first = store.list("chunk", None, None).unwrap();
        assert_eq!(first.keys, ["chunk-a", "chunk-b"]);
        let second = store.list("chunk", first.next.as_deref(), None).unwrap();
        assert_eq!(second.keys, ["chunk-c"]);
        assert!(second.next.is_none());

        fixture.state.denied.store(true, Ordering::Release);
        assert_eq!(store.get("chunk-a", 10, None), Err(Error::Permission));
        fixture.state.denied.store(false, Ordering::Release);
        fixture.lose_commit_response();
        assert_eq!(
            store.create("catalog/commits/1", b"commit", None),
            Err(Error::UnknownWrite)
        );
        assert_eq!(store.get("catalog/commits/1", 10, None).unwrap(), b"commit");

        fixture.state.versioned.store(true, Ordering::Release);
        assert_eq!(
            store.check_write(None),
            if scheme == "oss" {
                Err(Error::OssVersioning)
            } else {
                Ok(())
            }
        );

        let before = fixture.state.requests.load(Ordering::Acquire);
        fixture.state.delay_requests.store(true, Ordering::Release);
        let cancelled = AtomicBool::new(false);
        let result = std::thread::scope(|scope| {
            let read = scope.spawn(|| store.get("chunk-a", 10, Some(&cancelled)));
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while before == fixture.state.requests.load(Ordering::Acquire) {
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
            cancelled.store(true, Ordering::Release);
            read.join().unwrap()
        });
        assert_eq!(result, Err(Error::Cancelled));
    }
}

#[test]
fn object_store_location_has_no_endpoint_or_credentials() {
    assert_eq!(
        Location::parse("oss://bucket/backups/")
            .unwrap()
            .to_string(),
        "oss://bucket/backups"
    );
    for value in [
        "http://bucket/backup",
        "s3://bucket",
        "s3://bucket/a/../b",
        "s3://bucket/a%2Fb",
        "oss://user:password@bucket/a",
        "oss://bucket/a?endpoint=evil",
        "s3://bucket//backup",
    ] {
        assert_eq!(Location::parse(value), Err(Error::Location));
    }
}

fn credential_bucket(service: &str, bucket: &str, credentials: serde_json::Value) -> BucketConfig {
    let mut config = serde_json::json!({
        "service": service,
        "bucket": bucket,
        "region": "us-east-1",
        "endpoint": "https://objects.example.test",
        "allowed_prefixes": ["repo"]
    });
    config
        .as_object_mut()
        .unwrap()
        .extend(credentials.as_object().unwrap().clone());
    serde_json::from_value(config).unwrap()
}

fn legacy_context() -> reqsign::Context {
    let legacy = [
        ("AWS_ACCESS_KEY_ID", "legacy-aws"),
        ("AWS_SECRET_ACCESS_KEY", "legacy-aws-secret"),
        ("AWS_SESSION_TOKEN", "legacy-aws-token"),
        ("ALIBABA_CLOUD_ACCESS_KEY_ID", "legacy-oss"),
        ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "legacy-oss-secret"),
        ("ALIBABA_CLOUD_SECURITY_TOKEN", "legacy-oss-token"),
    ];
    reqsign::Context::new().with_env(reqsign::StaticEnv {
        envs: legacy
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect(),
        home_dir: None,
    })
}

async fn assert_signed_by(bucket: Bucket, access_key_id: &str, token: &str) {
    let mut request = http::Request::get(bucket.url.as_str())
        .body(())
        .unwrap()
        .into_parts()
        .0;
    let token_header = match bucket.signer {
        Signer::S3(_) => "x-amz-security-token",
        Signer::Oss(_) => "x-oss-security-token",
    };
    bucket.signer.sign(&mut request).await.unwrap();
    let authorization = request.headers[header::AUTHORIZATION].to_str().unwrap();
    assert!(authorization.contains(&format!("Credential={access_key_id}/")));
    assert_eq!(request.headers[token_header], token);
    if matches!(bucket.signer, Signer::Oss(_)) {
        let additional = authorization
            .split(',')
            .find_map(|field| field.trim().strip_prefix("AdditionalHeaders="))
            .unwrap();
        assert!(additional.split(';').any(|name| name == "host"));
        assert_eq!(
            request.headers[header::HOST],
            request.uri.authority().unwrap().as_str()
        );
    }
}

#[tokio::test]
async fn object_store_credentials_follow_bucket_then_service_then_legacy() {
    use serde_json::json;
    let values = [
        ("S3_ACCESS_KEY_ID", "service-s3"),
        ("S3_SECRET_ACCESS_KEY", "service-s3-secret"),
        ("S3_SESSION_TOKEN", "service-s3-token"),
        ("OSS_ACCESS_KEY_ID", "service-oss"),
        ("OSS_ACCESS_KEY_SECRET", "service-oss-secret"),
        ("OSS_SESSION_TOKEN", "service-oss-token"),
        ("MINIO_KEY", "minio-key"),
        ("MINIO_SECRET", "minio-secret"),
        ("MINIO_TOKEN", "minio-token"),
    ];
    let env = |name: &str| -> Result<Option<String>, Error> {
        Ok(values
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).into()))
    };
    for (service, new_key, new_token, legacy_key, legacy_token) in [
        (
            "s3",
            "service-s3",
            "service-s3-token",
            "legacy-aws",
            "legacy-aws-token",
        ),
        (
            "oss",
            "service-oss",
            "service-oss-token",
            "legacy-oss",
            "legacy-oss-token",
        ),
    ] {
        let inline = credential_bucket(
            service,
            "inline-bucket",
            json!({
                "credentials": {
                    "access_key_id": "explicit-key",
                    "secret_access_key": "explicit-secret",
                    "session_token": "explicit-token"
                }
            }),
        )
        .build(legacy_context(), &runtime().unwrap().http, &env)
        .unwrap();
        let reference = credential_bucket(
            service,
            "referenced-bucket",
            json!({
                "credentials_env": {
                    "access_key_id": "MINIO_KEY",
                    "secret_access_key": "MINIO_SECRET",
                    "session_token": "MINIO_TOKEN"
                }
            }),
        )
        .build(legacy_context(), &runtime().unwrap().http, &env)
        .unwrap();
        let shared = credential_bucket(service, "shared-bucket", json!({}))
            .build(legacy_context(), &runtime().unwrap().http, &env)
            .unwrap();
        let fallback = credential_bucket(service, "legacy-bucket", json!({}))
            .build(legacy_context(), &runtime().unwrap().http, &|_| Ok(None))
            .unwrap();
        assert_signed_by(inline, "explicit-key", "explicit-token").await;
        assert_signed_by(reference, "minio-key", "minio-token").await;
        assert_signed_by(shared, new_key, new_token).await;
        assert_signed_by(fallback, legacy_key, legacy_token).await;
    }
}

#[test]
fn object_store_credentials_reject_partial_and_conflicting_sources() {
    use serde_json::json;
    let env = |name: &str| -> Result<Option<String>, Error> {
        Ok(match name {
            "S3_ACCESS_KEY_ID" | "OSS_ACCESS_KEY_ID" | "BUCKET_KEY" => {
                Some("configured-key".into())
            }
            "BUCKET_SECRET" => Some("configured-secret".into()),
            _ => None,
        })
    };
    for service in ["s3", "oss"] {
        for invalid in [
            json!({}),
            json!({"credentials": {"access_key_id": "inline-key"}}),
            json!({"credentials": {"access_key_id": "inline-key", "secret_access_key": " "}}),
            json!({"credentials_env": {"access_key_id": "BUCKET_KEY", "secret_access_key": "MISSING_SECRET"}}),
            json!({"credentials_env": {"access_key_id": "BUCKET_KEY", "secret_access_key": "BUCKET_SECRET", "session_token": "MISSING_TOKEN"}}),
        ] {
            assert!(matches!(
                credential_bucket(service, "invalid-bucket", invalid).build(
                    legacy_context(),
                    &runtime().unwrap().http,
                    &env
                ),
                Err(Error::IncompleteCredentials)
            ));
        }
        let conflicting = credential_bucket(
            service,
            "conflicting-bucket",
            json!({
                "credentials": {"access_key_id": "inline-key", "secret_access_key": "inline-secret"},
                "credentials_env": {"access_key_id": "BUCKET_KEY", "secret_access_key": "BUCKET_SECRET"}
            }),
        );
        assert!(matches!(
            conflicting.build(legacy_context(), &runtime().unwrap().http, &env),
            Err(Error::CredentialSourcesConflict)
        ));
    }
}

#[cfg(unix)]
#[test]
fn object_store_inline_credentials_require_private_config_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir_in(test_temp_dir()).unwrap();
    let path = directory.path().join("object-store.json");
    let write_config = |credentials: &str, mode| {
        std::fs::write(
            &path,
            format!(
                r#"{{"buckets":[{{
            "service":"s3","bucket":"backup","region":"us-east-1",
            "endpoint":"https://objects.example.test","allowed_prefixes":["repo"],
            {credentials}
        }}]}}"#
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let inline =
        r#""credentials":{"access_key_id":"inline-key","secret_access_key":"inline-secret"}"#;
    write_config(inline, 0o600);
    assert!(read_config(&path).is_ok());
    write_config(inline, 0o644);
    assert!(matches!(
        read_config(&path),
        Err(Error::InlineCredentialPermissions)
    ));
    write_config(
        r#""credentials_env":{"access_key_id":"MINIO_KEY","secret_access_key":"MINIO_SECRET"}"#,
        0o644,
    );
    assert!(read_config(&path).is_ok());
}

#[test]
fn object_store_ca_file_accepts_pem_bundles_and_rejects_invalid_paths() {
    let directory = tempfile::tempdir_in(test_temp_dir()).unwrap();
    let config = |path: &Path| {
        credential_bucket("s3", "private-bucket", serde_json::json!({"ca_file": path})).build(
            legacy_context(),
            &runtime().unwrap().http,
            &|_| Ok(None),
        )
    };
    let ca_path = directory.path().join("ca.pem");
    for path in [Path::new("relative-ca.pem"), directory.path(), &ca_path] {
        assert!(matches!(config(path), Err(Error::CaFile)));
    }
    for pem in [
        "",
        "no certificates here",
        "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n",
    ] {
        std::fs::write(&ca_path, pem).unwrap();
        assert!(matches!(config(&ca_path), Err(Error::CaFile)));
    }
    let oversized = std::fs::File::create(&ca_path).unwrap();
    oversized.set_len(CA_FILE_LIMIT + 1).unwrap();
    assert!(matches!(config(&ca_path), Err(Error::CaFile)));
    drop(oversized);

    let pem_bundle = ["first-ca.test", "second-ca.test"]
        .into_iter()
        .map(|name| {
            let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params
                .self_signed(&rcgen::KeyPair::generate().unwrap())
                .unwrap()
                .pem()
        })
        .collect::<String>();
    std::fs::write(&ca_path, pem_bundle).unwrap();
    assert!(config(&ca_path).is_ok());
}

fn test_temp_dir() -> PathBuf {
    let root = std::env::var_os("WB_TEST_TMP_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            #[cfg(windows)]
            {
                PathBuf::from(r"C:\tmp\wodenbase")
            }
            #[cfg(not(windows))]
            {
                PathBuf::from("/tmp/mydb")
            }
        });
    std::fs::create_dir_all(&root).expect("create object-store test root");
    root
}
