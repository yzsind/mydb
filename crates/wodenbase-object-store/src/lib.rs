//! Bounded, signed access to administrator-configured S3 and OSS buckets.
//!
//! Callers supply the configuration path; credential discovery retains the
//! configured bucket, service environment and provider-chain precedence.
//! Clients are cached process-wide after the first successful nonempty load.
//! Requests share a bounded runtime and preserve uncertain write outcomes.

use base64::Engine as _;
use md5::Md5;
use reqwest::{header, Certificate, Client, ClientBuilder, Method, StatusCode, Url};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fmt;
use std::fs::{File, Metadata, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};
use std::time::Duration;
use zeroize::{Zeroize, Zeroizing};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONFIG_LIMIT: u64 = 1024 * 1024;
const CA_FILE_LIMIT: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Service {
    S3,
    Oss,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Location {
    service: Service,
    bucket: String,
    prefix: String,
}

impl fmt::Display for Location {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = match self.service {
            Service::S3 => "s3",
            Service::Oss => "oss",
        };
        write!(out, "{scheme}://{}/{}", self.bucket, self.prefix)
    }
}

fn valid_components(path: &str) -> bool {
    path.len() <= 900
        && path.split('/').all(|part| {
            !part.is_empty()
                && !matches!(part, "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

impl Location {
    pub fn parse(input: &str) -> Result<Self, Error> {
        let (scheme, rest) = input.split_once("://").ok_or(Error::Location)?;
        let service = match scheme {
            "s3" => Service::S3,
            "oss" => Service::Oss,
            _ => return Err(Error::Location),
        };
        let (bucket, prefix) = rest.split_once('/').ok_or(Error::Location)?;
        let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
        if !(3..=63).contains(&bucket.len())
            || !bucket.split('.').all(|label| {
                label
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .as_bytes()
                        .last()
                        .is_some_and(u8::is_ascii_alphanumeric)
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            })
            || bucket.parse::<std::net::IpAddr>().is_ok()
            || service == Service::Oss && bucket.contains('.')
            || !valid_components(prefix)
            || prefix.len() > 700
        {
            return Err(Error::Location);
        }
        Ok(Self {
            service,
            bucket: bucket.into(),
            prefix: prefix.into(),
        })
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Error {
    Location,
    Configuration,
    CaFile,
    Credentials,
    CredentialSourcesConflict,
    IncompleteCredentials,
    InlineCredentialPermissions,
    Permission,
    Missing,
    Exists,
    Retryable,
    UnknownWrite,
    Cancelled,
    UnexpectedResponse,
    Budget,
    OssVersioning,
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::Location => "invalid object store URI or key",
            Self::Configuration => {
                "invalid object store configuration or unconfigured bucket/prefix"
            }
            Self::CaFile => "object store ca_file must be an absolute path to a readable, valid PEM CA bundle of at most 1 MiB",
            Self::Credentials => "object store credential resolution or signing failed",
            Self::CredentialSourcesConflict => {
                "object store bucket must specify at most one of credentials and credentials_env"
            }
            Self::IncompleteCredentials => {
                "object store credentials require a complete nonempty key pair and any configured session token"
            }
            Self::InlineCredentialPermissions => {
                "object store configuration containing inline credentials must be accessible only to its owner"
            }
            Self::Permission => "object store permission denied",
            Self::Missing => "object store key is missing",
            Self::Exists => "object store key already exists",
            Self::Retryable => "temporary object store request failure",
            Self::UnknownWrite => "object store write outcome is unknown",
            Self::Cancelled => "object store request cancelled",
            Self::UnexpectedResponse => "unexpected object store response",
            Self::Budget => "object store response exceeds its size budget",
            Self::OssVersioning => "OSS writes require a bucket that has never enabled versioning",
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    buckets: Vec<BucketConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BucketConfig {
    service: Service,
    bucket: String,
    region: String,
    endpoint: String,
    allowed_prefixes: Vec<String>,
    #[serde(default)]
    path_style: bool,
    ca_file: Option<PathBuf>,
    credentials: Option<Credentials>,
    credentials_env: Option<CredentialEnvironment>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    #[serde(default)]
    access_key_id: String,
    #[serde(default)]
    secret_access_key: String,
    session_token: Option<String>,
}

impl Drop for Credentials {
    fn drop(&mut self) {
        self.access_key_id.zeroize();
        self.secret_access_key.zeroize();
        self.session_token.zeroize();
    }
}

impl Credentials {
    fn validate(self) -> Result<Self, Error> {
        if self.access_key_id.trim().is_empty()
            || self.secret_access_key.trim().is_empty()
            || self
                .session_token
                .as_ref()
                .is_some_and(|token| token.trim().is_empty())
        {
            return Err(Error::IncompleteCredentials);
        }
        Ok(self)
    }

    fn from_environment(
        names: [&str; 3],
        read: &impl Fn(&str) -> Result<Option<String>, Error>,
    ) -> Result<Option<Self>, Error> {
        let [id, secret, token] = names.map(read);
        match (id?, secret?, token?) {
            (None, None, None) => Ok(None),
            (Some(access_key_id), Some(secret_access_key), session_token) => Self {
                access_key_id,
                secret_access_key,
                session_token,
            }
            .validate()
            .map(Some),
            _ => Err(Error::IncompleteCredentials),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialEnvironment {
    #[serde(default)]
    access_key_id: String,
    #[serde(default)]
    secret_access_key: String,
    session_token: Option<String>,
}

impl CredentialEnvironment {
    fn resolve(
        &self,
        read: &impl Fn(&str) -> Result<Option<String>, Error>,
    ) -> Result<Credentials, Error> {
        let required = |name: &str| {
            if !name
                .as_bytes()
                .first()
                .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(Error::IncompleteCredentials);
            }
            read(name)?.ok_or(Error::IncompleteCredentials)
        };
        Credentials {
            access_key_id: required(&self.access_key_id)?,
            secret_access_key: required(&self.secret_access_key)?,
            session_token: self.session_token.as_deref().map(required).transpose()?,
        }
        .validate()
    }
}

fn credential_env(name: &str) -> Result<Option<String>, Error> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(Error::IncompleteCredentials),
    }
}

type Clients = HashMap<(Service, String), Arc<Bucket>>;
struct Runtime {
    io: tokio::runtime::Runtime,
    http: Client,
    credential_context: reqsign::Context,
    slots: Arc<tokio::sync::Semaphore>,
    clients: Mutex<Clients>,
}
#[derive(Debug)]
struct CredentialHttp(Client);

impl reqsign::HttpSend for CredentialHttp {
    async fn http_send(
        &self,
        request: http::Request<bytes::Bytes>,
    ) -> reqsign::Result<http::Response<bytes::Bytes>> {
        let request = reqwest::Request::try_from(request)
            .map_err(|_| reqsign::Error::unexpected("invalid credential endpoint request"))?;
        let mut response = self
            .0
            .execute(request)
            .await
            .map_err(|_| reqsign::Error::unexpected("credential endpoint request failed"))?;
        let body = bounded_body(&mut response, 2 << 20, Error::Retryable)
            .await
            .map_err(|_| {
                reqsign::Error::unexpected("credential endpoint response unavailable or oversized")
            })?;
        let mut result = http::Response::new(bytes::Bytes::from(body));
        *result.status_mut() = response.status();
        *result.version_mut() = response.version();
        *result.headers_mut() = std::mem::take(response.headers_mut());
        Ok(result)
    }
}

fn object_http_builder() -> ClientBuilder {
    Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(REQUEST_TIMEOUT)
}

fn client_with_ca(path: &Path) -> Result<Client, Error> {
    let (file, _) = open_regular_file(path, CA_FILE_LIMIT, Error::CaFile)?;
    let mut pem = Vec::new();
    file.take(CA_FILE_LIMIT + 1)
        .read_to_end(&mut pem)
        .map_err(|_| Error::CaFile)?;
    if pem.len() as u64 > CA_FILE_LIMIT {
        return Err(Error::CaFile);
    }
    let roots = Certificate::from_pem_bundle(&pem).map_err(|_| Error::CaFile)?;
    if roots.is_empty() {
        return Err(Error::CaFile);
    }
    let mut builder = object_http_builder();
    for root in roots {
        builder = builder.add_root_certificate(root);
    }
    builder.build().map_err(|_| Error::CaFile)
}

fn runtime() -> Result<&'static Runtime, Error> {
    static INSTANCE: OnceLock<Result<Runtime, Error>> = OnceLock::new();
    INSTANCE
        .get_or_init(|| {
            Ok(Runtime {
                io: tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .thread_name("wodenbase-object-store")
                    .build()
                    .map_err(|_| Error::Configuration)?,
                http: object_http_builder()
                    .build()
                    .map_err(|_| Error::Configuration)?,
                credential_context: reqsign::Context::new()
                    .with_env(reqsign::OsEnv)
                    .with_file_read(reqsign_file_read_tokio::TokioFileRead)
                    .with_command_execute(reqsign_command_execute_tokio::TokioCommandExecute)
                    .with_http_send(CredentialHttp(
                        Client::builder()
                            .redirect(reqwest::redirect::Policy::none())
                            .connect_timeout(Duration::from_secs(3))
                            .timeout(Duration::from_secs(10))
                            .build()
                            .map_err(|_| Error::Configuration)?,
                    )),
                slots: Arc::new(tokio::sync::Semaphore::new(16)),
                clients: Mutex::new(HashMap::new()),
            })
        })
        .as_ref()
        .map_err(|error| *error)
}

enum Signer {
    S3(reqsign::Signer<reqsign::aws::Credential>),
    Oss(reqsign::Signer<reqsign::aliyun::Credential>),
}

impl Signer {
    async fn sign(&self, request: &mut http::request::Parts) -> Result<(), Error> {
        match self {
            Self::S3(signer) => signer.sign(request, None).await,
            Self::Oss(signer) => {
                // OSS V4 rejects an empty AdditionalHeaders field. Signing Host
                // also binds the request to its bucket endpoint.
                let authority = request.uri.authority().ok_or(Error::Location)?;
                let host = header::HeaderValue::from_str(authority.as_str())
                    .map_err(|_| Error::Location)?;
                request.headers.insert(header::HOST, host);
                signer.sign(request, None).await
            }
        }
        .map_err(|_| Error::Credentials)
    }
}
struct Bucket {
    url: Url,
    allowed_prefixes: Vec<String>,
    signer: Signer,
    http: Client,
}

impl BucketConfig {
    fn build(
        mut self,
        context: reqsign::Context,
        default_http: &Client,
        read: &impl Fn(&str) -> Result<Option<String>, Error>,
    ) -> Result<Bucket, Error> {
        let mut url = Url::parse(&self.endpoint).map_err(|_| Error::Configuration)?;
        if url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
            || !valid_components(&self.region)
            || self.region.contains('/')
            || self.allowed_prefixes.is_empty()
            || !self.allowed_prefixes.iter().all(|p| valid_components(p))
            || self.path_style && self.service != Service::S3
        {
            return Err(Error::Configuration);
        }
        if self.path_style {
            url.set_path(&format!("/{}/", self.bucket));
        } else {
            let host = format!("{}.{}", self.bucket, url.host_str().unwrap());
            url.set_host(Some(&host))
                .map_err(|_| Error::Configuration)?;
        }
        let credentials = match (self.credentials.take(), self.credentials_env.take()) {
            (Some(_), Some(_)) => return Err(Error::CredentialSourcesConflict),
            (Some(inline), None) => Some(inline.validate()?),
            (None, Some(environment)) => Some(environment.resolve(read)?),
            (None, None) => {
                let names = match self.service {
                    Service::S3 => [
                        "S3_ACCESS_KEY_ID",
                        "S3_SECRET_ACCESS_KEY",
                        "S3_SESSION_TOKEN",
                    ],
                    Service::Oss => [
                        "OSS_ACCESS_KEY_ID",
                        "OSS_ACCESS_KEY_SECRET",
                        "OSS_SESSION_TOKEN",
                    ],
                };
                Credentials::from_environment(names, read)?
            }
        };
        let signer = match self.service {
            Service::S3 => {
                let mut provider = reqsign::aws::DefaultCredentialProvider::new();
                if let Some(keys) = credentials {
                    let mut fixed = reqsign::aws::StaticCredentialProvider::new(
                        &keys.access_key_id,
                        &keys.secret_access_key,
                    );
                    if let Some(token) = &keys.session_token {
                        fixed = fixed.with_session_token(token);
                    }
                    provider = provider.push_front(fixed);
                }
                Signer::S3(reqsign::Signer::new(
                    context,
                    provider,
                    reqsign::aws::RequestSigner::new("s3", &self.region),
                ))
            }
            Service::Oss => {
                let mut provider = reqsign::aliyun::DefaultCredentialProvider::new();
                if let Some(keys) = credentials {
                    let mut fixed = reqsign::aliyun::StaticCredentialProvider::new(
                        &keys.access_key_id,
                        &keys.secret_access_key,
                    );
                    if let Some(token) = &keys.session_token {
                        fixed = fixed.with_security_token(token);
                    }
                    provider = provider.push_front(fixed);
                }
                Signer::Oss(reqsign::Signer::new(
                    context,
                    provider,
                    reqsign::aliyun::RequestSigner::new(&self.bucket)
                        .with_region(self.region)
                        .with_signing_version(reqsign::aliyun::SigningVersion::V4),
                ))
            }
        };
        let http = match self.ca_file {
            Some(path) => client_with_ca(&path)?,
            None => default_http.clone(),
        };
        Ok(Bucket {
            url,
            signer,
            allowed_prefixes: self.allowed_prefixes,
            http,
        })
    }
}

#[derive(Clone)]
pub struct Store {
    location: Location,
    bucket: Arc<Bucket>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedObject {
    key: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListResponse {
    #[serde(default)]
    contents: Vec<ListedObject>,
    is_truncated: bool,
    next_continuation_token: Option<String>,
}

pub struct Page {
    pub keys: Vec<String>,
    pub next: Option<String>,
}

/// Validate an optional configuration before accepting requests.
/// No path means object storage is unconfigured and requires no initialization.
pub fn validate_config(config_path: Option<&Path>) -> Result<(), Error> {
    if config_path.is_none() {
        return Ok(());
    }
    let runtime = runtime()?;
    let mut clients = runtime.clients.lock().unwrap_or_else(|e| e.into_inner());
    load_clients(runtime, &mut clients, config_path)
}

fn open_regular_file(path: &Path, limit: u64, error: Error) -> Result<(File, Metadata), Error> {
    if !path.is_absolute() {
        return Err(error);
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|_| error)?;
    let metadata = file.metadata().map_err(|_| error)?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(error);
    }
    Ok((file, metadata))
}

fn read_config(path: &Path) -> Result<Config, Error> {
    let (file, _metadata) = open_regular_file(path, CONFIG_LIMIT, Error::Configuration)?;
    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt;
        let mode = _metadata.permissions().mode();
        if mode & 0o022 != 0 {
            return Err(Error::Configuration);
        }
        mode
    };
    let mut bytes = Zeroizing::new(Vec::new());
    file.take(CONFIG_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::Configuration)?;
    if bytes.len() as u64 > CONFIG_LIMIT {
        return Err(Error::Configuration);
    }
    let config: Config = serde_json::from_slice(&bytes).map_err(|_| Error::Configuration)?;
    #[cfg(unix)]
    if mode & 0o077 != 0 && config.buckets.iter().any(|spec| spec.credentials.is_some()) {
        return Err(Error::InlineCredentialPermissions);
    }
    Ok(config)
}

fn load_clients(
    runtime: &Runtime,
    clients: &mut Clients,
    config_path: Option<&Path>,
) -> Result<(), Error> {
    if !clients.is_empty() {
        return Ok(());
    }
    let path = config_path.ok_or(Error::Configuration)?;
    let config = read_config(path)?;
    let mut configured = HashMap::new();
    for spec in config.buckets {
        let key = (spec.service, spec.bucket.clone());
        let scheme = if spec.service == Service::S3 {
            "s3"
        } else {
            "oss"
        };
        Location::parse(&format!("{scheme}://{}/test", spec.bucket))
            .map_err(|_| Error::Configuration)?;
        let bucket = spec.build(
            runtime.credential_context.clone(),
            &runtime.http,
            &credential_env,
        )?;
        if configured.insert(key, Arc::new(bucket)).is_some() {
            return Err(Error::Configuration);
        }
    }
    *clients = configured;
    Ok(())
}

impl Store {
    /// Open an allowed bucket/prefix using the process-wide client cache.
    /// The path is required only until a nonempty configuration is loaded.
    pub fn open(location: &Location, config_path: Option<&Path>) -> Result<Self, Error> {
        let runtime = runtime()?;
        let mut clients = runtime.clients.lock().unwrap_or_else(|e| e.into_inner());
        load_clients(runtime, &mut clients, config_path)?;
        let bucket = clients
            .get(&(location.service, location.bucket.clone()))
            .filter(|bucket| {
                bucket.allowed_prefixes.iter().any(|allowed| {
                    location.prefix == *allowed
                        || location
                            .prefix
                            .strip_prefix(allowed)
                            .is_some_and(|suffix| suffix.starts_with('/'))
                })
            })
            .ok_or(Error::Configuration)?
            .clone();
        Ok(Self {
            location: location.clone(),
            bucket,
        })
    }

    fn url(&self, key: &str) -> Result<Url, Error> {
        if !valid_components(key) {
            return Err(Error::Location);
        }
        self.bucket
            .url
            .join(&format!("{}/{key}", self.location.prefix))
            .map_err(|_| Error::Location)
    }

    pub fn get(
        &self,
        key: &str,
        limit: usize,
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<u8>, Error> {
        self.request(Method::GET, self.url(key)?, None, None, limit, cancel)
            .map(|r| r.body)
    }

    #[allow(dead_code)]
    pub fn range(
        &self,
        key: &str,
        start: u64,
        end: u64,
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<u8>, Error> {
        let len = usize::try_from(
            end.checked_sub(start)
                .filter(|n| *n != 0)
                .ok_or(Error::Location)?,
        )
        .map_err(|_| Error::Budget)?;
        let response = self.request(
            Method::GET,
            self.url(key)?,
            None,
            Some((start, end)),
            len,
            cancel,
        )?;
        if response.body.len() != len {
            return Err(Error::UnexpectedResponse);
        }
        Ok(response.body)
    }

    pub fn exists(&self, key: &str, cancel: Option<&AtomicBool>) -> Result<bool, Error> {
        match self.request(Method::HEAD, self.url(key)?, None, None, 0, cancel) {
            Ok(_) => Ok(true),
            Err(Error::Missing) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub fn list(
        &self,
        prefix: &str,
        token: Option<&str>,
        cancel: Option<&AtomicBool>,
    ) -> Result<Page, Error> {
        if !prefix.is_empty() && !valid_components(prefix.trim_end_matches('/')) {
            return Err(Error::Location);
        }
        let root = format!("{}/", self.location.prefix);
        let filter = format!("{root}{prefix}");
        let mut url = self.bucket.url.clone();
        url.query_pairs_mut()
            .append_pair("list-type", "2")
            .append_pair("prefix", &filter)
            .append_pair("max-keys", "1000");
        if let Some(token) = token {
            url.query_pairs_mut()
                .append_pair("continuation-token", token);
        }
        let response = self.request(Method::GET, url, None, None, 2 << 20, cancel)?;
        let parsed: ListResponse = xml(&response.body)?;
        let next = parsed.next_continuation_token;
        if parsed.is_truncated
            != next
                .as_ref()
                .is_some_and(|t| !t.is_empty() && Some(t.as_str()) != token)
            || parsed.contents.len() > 1000
        {
            return Err(Error::UnexpectedResponse);
        }
        let keys = parsed
            .contents
            .into_iter()
            .map(|object| {
                if !object.key.starts_with(&filter) {
                    return Err(Error::UnexpectedResponse);
                }
                Ok(object.key[root.len()..].to_owned())
            })
            .collect::<Result<_, _>>()?;
        Ok(Page { keys, next })
    }

    pub fn check_write(&self, cancel: Option<&AtomicBool>) -> Result<(), Error> {
        if self.location.service == Service::Oss {
            #[derive(Deserialize)]
            #[serde(rename_all = "PascalCase")]
            struct Versioning {
                status: Option<String>,
            }
            let mut url = self.bucket.url.clone();
            url.set_query(Some("versioning"));
            let response = self.request(Method::GET, url, None, None, 8192, cancel)?;
            require_xml_root(&response.body, "VersioningConfiguration")?;
            if xml::<Versioning>(&response.body)?.status.is_some() {
                return Err(Error::OssVersioning);
            }
        }
        Ok(())
    }

    pub fn create(&self, key: &str, data: &[u8], cancel: Option<&AtomicBool>) -> Result<(), Error> {
        self.request(
            Method::PUT,
            self.url(key)?,
            Some(data.to_vec()),
            None,
            8192,
            cancel,
        )
        .map(|_| ())
    }

    fn request(
        &self,
        method: Method,
        url: Url,
        data: Option<Vec<u8>>,
        range: Option<(u64, u64)>,
        limit: usize,
        cancel: Option<&AtomicBool>,
    ) -> Result<Response, Error> {
        let runtime = runtime()?;
        let bucket = Arc::clone(&self.bucket);
        let write = method == Method::PUT;
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        if cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            return Err(Error::Cancelled);
        }
        let task = runtime.io.spawn(async move {
            let result = tokio::time::timeout(REQUEST_TIMEOUT, async {
                let _slot = runtime
                    .slots
                    .acquire()
                    .await
                    .map_err(|_| Error::Retryable)?;
                send(&bucket, method, url, data, range, limit).await
            })
            .await
            .unwrap_or(Err(if write {
                Error::UnknownWrite
            } else {
                Error::Retryable
            }));
            let _ = sender.send(result);
        });
        loop {
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(result) => return result,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(if write {
                        Error::UnknownWrite
                    } else {
                        Error::Retryable
                    })
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
                        task.abort();
                        return Err(if write {
                            Error::UnknownWrite
                        } else {
                            Error::Cancelled
                        });
                    }
                }
            }
        }
    }
}

struct Response {
    body: Vec<u8>,
}

fn xml<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    let input = std::str::from_utf8(bytes).map_err(|_| Error::UnexpectedResponse)?;
    quick_xml::de::from_str(input).map_err(|_| Error::UnexpectedResponse)
}

fn require_xml_root(bytes: &[u8], name: &str) -> Result<(), Error> {
    use quick_xml::events::Event;
    let mut parser = quick_xml::Reader::from_reader(bytes);
    parser.config_mut().trim_text(true);
    loop {
        match parser.read_event() {
            Ok(Event::Start(tag) | Event::Empty(tag)) if tag.local_name().as_ref() == name => {
                return Ok(())
            }
            Ok(Event::Decl(_) | Event::Comment(_)) => {}
            _ => return Err(Error::UnexpectedResponse),
        }
    }
}

async fn send(
    bucket: &Bucket,
    method: Method,
    url: Url,
    data: Option<Vec<u8>>,
    range: Option<(u64, u64)>,
    limit: usize,
) -> Result<Response, Error> {
    let write = data.is_some();
    let transport_error = if write {
        Error::UnknownWrite
    } else {
        Error::Retryable
    };
    let mut request = http::Request::builder()
        .method(method.clone())
        .uri(url.as_str());
    if let Some((start, end)) = range {
        request = request.header(header::RANGE, format!("bytes={start}-{}", end - 1));
    }
    if let Some(data) = &data {
        request = request.header(header::CONTENT_LENGTH, data.len());
        request = match bucket.signer {
            Signer::S3(_) => request.header(header::IF_NONE_MATCH, "*").header(
                "x-amz-content-sha256",
                format!("{:x}", Sha256::digest(data)),
            ),
            // OSS V4 requires UNSIGNED-PAYLOAD. Sign Content-MD5 so OSS can still
            // validate the uploaded bytes before committing the object.
            Signer::Oss(_) => request
                .header("x-oss-forbid-overwrite", "true")
                .header("x-oss-content-sha256", "UNSIGNED-PAYLOAD")
                .header(
                    "content-md5",
                    base64::engine::general_purpose::STANDARD.encode(Md5::digest(data)),
                ),
        };
    }
    let mut parts = request
        .body(())
        .map_err(|_| Error::Location)?
        .into_parts()
        .0;
    bucket.signer.sign(&mut parts).await?;
    if !parts.headers.contains_key(header::AUTHORIZATION) {
        return Err(Error::Credentials);
    }
    let mut request = bucket
        .http
        .request(method.clone(), url)
        .headers(parts.headers);
    if let Some(data) = data {
        request = request.body(data);
    }
    let mut response = request.send().await.map_err(|_| transport_error)?;
    let status = response.status();
    match status {
        StatusCode::NOT_FOUND if !write => return Err(Error::Missing),
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => return Err(Error::Permission),
        StatusCode::PRECONDITION_FAILED if write => return Err(Error::Exists),
        StatusCode::CONFLICT if write => {
            #[derive(Deserialize)]
            #[serde(rename_all = "PascalCase")]
            struct ServiceError {
                code: String,
            }
            let bytes = bounded_body(&mut response, 8192, transport_error).await?;
            return match xml::<ServiceError>(&bytes)?.code.as_str() {
                "FileAlreadyExists" => Err(Error::Exists),
                "ConditionalRequestConflict" => Err(Error::UnknownWrite),
                _ => Err(Error::UnexpectedResponse),
            };
        }
        status if status.is_server_error() || matches!(status.as_u16(), 408 | 429) => {
            return Err(transport_error)
        }
        StatusCode::OK if range.is_none() => {}
        StatusCode::PARTIAL_CONTENT if range.is_some() => {
            let (start, end) = range.unwrap();
            let expected = format!("bytes {start}-{}/", end - 1);
            if !response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.starts_with(&expected))
            {
                return Err(Error::UnexpectedResponse);
            }
        }
        _ => return Err(Error::UnexpectedResponse),
    }
    if write
        && matches!(bucket.signer, Signer::Oss(_))
        && response.headers().contains_key("x-oss-version-id")
    {
        return Err(Error::OssVersioning);
    }
    let body = if method == Method::HEAD {
        Vec::new()
    } else {
        bounded_body(&mut response, limit, transport_error).await?
    };
    Ok(Response { body })
}

async fn bounded_body(
    response: &mut reqwest::Response,
    limit: usize,
    transport_error: Error,
) -> Result<Vec<u8>, Error> {
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err(Error::Budget);
    }
    let mut data = Vec::new();
    while let Some(bytes) = response.chunk().await.map_err(|_| transport_error)? {
        if bytes.len() > limit.saturating_sub(data.len()) {
            return Err(Error::Budget);
        }
        data.extend_from_slice(&bytes);
    }
    Ok(data)
}

/// Local HTTP fixtures for downstream contract and backup tests.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_support;

#[cfg(test)]
mod tests;
