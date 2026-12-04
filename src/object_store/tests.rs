//! HTTP contract fixture shared by both object-store adapters and backup tests.
use super::*;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicUsize;

#[derive(Default)]
struct State {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    block_commits: AtomicBool,
    drop_commits: AtomicBool,
    denied: AtomicBool,
    versioned: AtomicBool,
    delay_requests: AtomicBool,
    requests: AtomicUsize,
}

pub(crate) struct TestBucket {
    state: Arc<State>,
    location: Location,
    stopped: Arc<AtomicBool>,
    address: std::net::SocketAddr,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl TestBucket {
    pub(crate) fn new(scheme: &str) -> Self {
        let service = if scheme == "s3" {
            Service::S3
        } else {
            Service::Oss
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let location =
            Location::parse(&format!("{scheme}://test-{}/repo", address.port())).unwrap();
        let state = Arc::new(State::default());
        let stopped = Arc::new(AtomicBool::new(false));
        let worker = {
            let (state, stopped) = (state.clone(), stopped.clone());
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if stopped.load(Ordering::Acquire) {
                        break;
                    }
                    if let Ok(stream) = stream {
                        let _ = serve(stream, &state, service);
                    }
                }
            })
        };
        let signer = match service {
            Service::S3 => Signer::S3(reqsign::Signer::new(
                reqsign::Context::new(),
                reqsign::aws::StaticCredentialProvider::new("test-key", "test-secret")
                    .with_session_token("test-token"),
                reqsign::aws::RequestSigner::new("s3", "us-east-1"),
            )),
            Service::Oss => Signer::Oss(reqsign::Signer::new(
                reqsign::Context::new(),
                reqsign::aliyun::StaticCredentialProvider::new("test-key", "test-secret")
                    .with_security_token("test-token"),
                reqsign::aliyun::RequestSigner::new(&location.bucket)
                    .with_region("cn-hangzhou")
                    .with_signing_version(reqsign::aliyun::SigningVersion::V4),
            )),
        };
        let bucket = Arc::new(Bucket {
            url: Url::parse(&format!("http://{address}/")).unwrap(),
            signer,
            allowed_prefixes: vec!["repo".into()],
            http: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
        });
        runtime()
            .unwrap()
            .clients
            .lock()
            .unwrap()
            .insert((service, location.bucket.clone()), bucket);
        Self {
            state,
            location,
            stopped,
            address,
            worker: Some(worker),
        }
    }

    pub(crate) fn uri(&self) -> String {
        self.location.to_string()
    }

    pub(crate) fn block_commits(&self, value: bool) {
        self.state.block_commits.store(value, Ordering::Release);
    }

    pub(crate) fn lose_commit_response(&self) {
        self.state.drop_commits.store(true, Ordering::Release);
    }

    pub(crate) fn seed(&self, key: &str, value: Vec<u8>) {
        let key = format!("{}/{key}", self.location.prefix);
        assert!(self
            .state
            .objects
            .lock()
            .unwrap()
            .insert(key, value)
            .is_none());
    }

    pub(crate) fn corrupt_first(&self, pattern: &str) -> Vec<u8> {
        let mut objects = self.state.objects.lock().unwrap();
        let (_, bytes) = objects
            .iter_mut()
            .find(|(key, bytes)| key.contains(pattern) && !bytes.is_empty())
            .unwrap();
        let original = bytes.clone();
        bytes[0] ^= 128;
        original
    }

    pub(crate) fn delete_first(&self, pattern: &str) {
        let mut objects = self.state.objects.lock().unwrap();
        let key = objects
            .keys()
            .find(|key| key.contains(pattern))
            .unwrap()
            .clone();
        objects.remove(&key);
    }
}

impl Drop for TestBucket {
    fn drop(&mut self) {
        runtime()
            .unwrap()
            .clients
            .lock()
            .unwrap()
            .remove(&(self.location.service, self.location.bucket.clone()));
        self.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        let _ = self.worker.take().unwrap().join();
    }
}

fn send_response(
    stream: &mut TcpStream,
    status: &str,
    extra_headers: &str,
    body: &[u8],
    head: bool,
) -> std::io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n{extra_headers}\r\n",
        body.len()
    )?;
    if !head {
        stream.write_all(body)?;
    }
    Ok(())
}

fn serve(mut stream: TcpStream, state: &State, service: Service) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut request = line.split_whitespace();
    let Some(method) = request.next().map(str::to_owned) else {
        return Ok(());
    };
    let url = Url::parse(&format!("http://fixture{}", request.next().unwrap())).unwrap();
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let (signature, token, condition, condition_value) = match service {
        Service::S3 => (
            "AWS4-HMAC-SHA256 ",
            "x-amz-security-token",
            "if-none-match",
            "*",
        ),
        Service::Oss => (
            "OSS4-HMAC-SHA256 ",
            "x-oss-security-token",
            "x-oss-forbid-overwrite",
            "true",
        ),
    };
    assert!(headers["authorization"].starts_with(signature));
    assert!(headers["authorization"].contains("test-key/"));
    assert_eq!(headers[token], "test-token");
    state.requests.fetch_add(1, Ordering::Release);
    if state.delay_requests.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(350));
    }
    if state.denied.load(Ordering::Acquire) {
        return send_response(&mut stream, "403 Forbidden", "", b"", method == "HEAD");
    }
    if url.query() == Some("versioning") {
        let status = if state.versioned.load(Ordering::Acquire) {
            "<Status>Suspended</Status>"
        } else {
            ""
        };
        let xml = format!(
            "<?xml version=\"1.0\"?><VersioningConfiguration>{status}</VersioningConfiguration>"
        );
        return send_response(&mut stream, "200 OK", "", xml.as_bytes(), false);
    }
    if url
        .query_pairs()
        .any(|(key, value)| key == "list-type" && value == "2")
    {
        let query: BTreeMap<_, _> = url.query_pairs().collect();
        let start = query
            .get("continuation-token")
            .map_or("", |value| value.as_ref());
        let mut xml = String::from("<ListBucketResult>");
        let objects = state.objects.lock().unwrap();
        let mut matches = objects
            .keys()
            .filter(|key| key.starts_with(query["prefix"].as_ref()) && key.as_str() > start);
        // Intentionally small pages to exercise continuation.
        let mut last = None;
        for key in matches.by_ref().take(2) {
            xml.push_str(&format!("<Contents><Key>{key}</Key></Contents>"));
            last = Some(key);
        }
        let more = matches.next().is_some();
        xml.push_str(&format!("<IsTruncated>{more}</IsTruncated>"));
        if more {
            xml.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                last.unwrap()
            ));
        }
        xml.push_str("</ListBucketResult>");
        return send_response(&mut stream, "200 OK", "", xml.as_bytes(), false);
    }
    let key = url.path().trim_start_matches('/').to_owned();
    let mut objects = state.objects.lock().unwrap();
    if method == "PUT" {
        assert_eq!(headers[condition], condition_value);
        let mut body = vec![0; headers["content-length"].parse().unwrap()];
        reader.read_exact(&mut body)?;
        match service {
            Service::S3 => assert_eq!(
                headers["x-amz-content-sha256"],
                crate::util::hex::encode_lower(&Sha256::digest(&body))
            ),
            Service::Oss => {
                assert_eq!(headers["x-oss-content-sha256"], "UNSIGNED-PAYLOAD");
                assert_eq!(
                    headers["content-md5"],
                    base64::engine::general_purpose::STANDARD.encode(Md5::digest(&body))
                );
            }
        }
        let commit = key.contains("/catalog/commits/");
        if commit && state.block_commits.load(Ordering::Acquire) {
            return send_response(&mut stream, "503 Service Unavailable", "", b"", false);
        }
        if objects.contains_key(&key) {
            return if service == Service::S3 {
                send_response(&mut stream, "412 Precondition Failed", "", b"", false)
            } else {
                send_response(
                    &mut stream,
                    "409 Conflict",
                    "",
                    b"<Error><Code>FileAlreadyExists</Code></Error>",
                    false,
                )
            };
        }
        objects.insert(key, body);
        if commit && state.drop_commits.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        return send_response(&mut stream, "200 OK", "", b"", false);
    }
    let Some(bytes) = objects.get(&key) else {
        return send_response(&mut stream, "404 Not Found", "", b"", method == "HEAD");
    };
    if let Some(range) = headers.get("range") {
        let (start, end) = range
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
        return send_response(
            &mut stream,
            "206 Partial Content",
            &format!("Content-Range: bytes {start}-{end}/{}\r\n", bytes.len()),
            &bytes[start..=end],
            false,
        );
    }
    send_response(&mut stream, "200 OK", "", bytes, method == "HEAD")
}

#[test]
fn object_store_access_contract_for_s3_and_oss() {
    for scheme in ["s3", "oss"] {
        let fixture = TestBucket::new(scheme);
        let store = Store::open(&fixture.location).unwrap();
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
    let directory = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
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
    let directory = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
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
