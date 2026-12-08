//! HTTP contract fixture shared by both object-store adapters and backup tests.
use super::*;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicUsize;

#[derive(Default)]
pub(super) struct State {
    pub(super) objects: Mutex<BTreeMap<String, Vec<u8>>>,
    pub(super) block_commits: AtomicBool,
    pub(super) drop_commits: AtomicBool,
    pub(super) denied: AtomicBool,
    pub(super) versioned: AtomicBool,
    pub(super) delay_requests: AtomicBool,
    pub(super) requests: AtomicUsize,
}

pub struct TestBucket {
    pub(super) state: Arc<State>,
    pub(super) location: Location,
    stopped: Arc<AtomicBool>,
    address: std::net::SocketAddr,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl TestBucket {
    pub fn new(scheme: &str) -> Self {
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

    pub fn uri(&self) -> String {
        self.location.to_string()
    }

    pub fn block_commits(&self, value: bool) {
        self.state.block_commits.store(value, Ordering::Release);
    }

    pub fn lose_commit_response(&self) {
        self.state.drop_commits.store(true, Ordering::Release);
    }

    pub fn seed(&self, key: &str, value: Vec<u8>) {
        let key = format!("{}/{key}", self.location.prefix);
        assert!(self
            .state
            .objects
            .lock()
            .unwrap()
            .insert(key, value)
            .is_none());
    }

    pub fn corrupt_first(&self, pattern: &str) -> Vec<u8> {
        let mut objects = self.state.objects.lock().unwrap();
        let (_, bytes) = objects
            .iter_mut()
            .find(|(key, bytes)| key.contains(pattern) && !bytes.is_empty())
            .unwrap();
        let original = bytes.clone();
        bytes[0] ^= 128;
        original
    }

    pub fn delete_first(&self, pattern: &str) {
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
                format!("{:x}", Sha256::digest(&body))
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
