//! Object repository publication and sealed-image transfer.
use super::repository::{
    Base, Event, Header, Position, Publication, Repository, StreamDescriptor, TimeFence,
};
use super::*;
use crate::object_store::{Error, Location, Store};

const FORMAT: &str = crate::storage::format_versions::REMOTE_BACKUP_REPOSITORY_FORMAT;
const HEADER: &str = "repository.json";
const COMMITS: &str = "catalog/commits/";
const CHECKPOINT_INTERVAL: u64 = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Address {
    Local(PathBuf),
    Object(Location),
}

impl Address {
    pub(super) fn uri(&self) -> String {
        match self {
            Self::Local(path) => format!("file://{}", path.display()),
            Self::Object(location) => location.to_string(),
        }
    }

    pub(super) fn parse(value: &str, file_uri: bool) -> Result<Self, QueryError> {
        if value.starts_with("s3://") || value.starts_with("oss://") {
            return Ok(Self::Object(Location::parse(value).map_err(remote_error)?));
        }
        if file_uri {
            return repository_from_uri(value).map(Self::Local);
        }
        let path = PathBuf::from(value);
        if !path.is_absolute() {
            return Err(backup_err(
                "repository must be an absolute path or s3:// or oss:// URI",
            ));
        }
        Ok(Self::Local(path))
    }

    pub(super) fn resolve(&self) -> Result<Self, QueryError> {
        match self {
            Self::Local(path) => resolved_destination(path).map(Self::Local),
            Self::Object(_) => Ok(self.clone()),
        }
    }

    pub(super) fn local(&self) -> Option<&Path> {
        match self {
            Self::Local(path) => Some(path),
            Self::Object(_) => None,
        }
    }

    pub(super) fn version(&self) -> u32 {
        if self.local().is_some() {
            1
        } else {
            2
        }
    }

    pub(super) fn check_destination_overlap(&self, path: &Path) -> Result<(), QueryError> {
        if let Some(local) = self.local() {
            reject_overlap(local, path)?;
        }
        Ok(())
    }
}

impl Serialize for Address {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Local(path) => path.serialize(serializer),
            Self::Object(location) => serializer.collect_str(location),
        }
    }
}

impl<'de> Deserialize<'de> for Address {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value, false)
            .map_err(|_| serde::de::Error::custom("invalid backup repository address"))
    }
}

pub(super) fn remote_error(error: Error) -> QueryError {
    backup_err(error.to_string())
}

pub(super) fn recoverable_read_failure(error: &QueryError) -> bool {
    let detail = error_detail(error);
    [
        Error::Retryable,
        Error::UnknownWrite,
        Error::Credentials,
        Error::Permission,
        Error::Configuration,
    ]
    .iter()
    .any(|cause| detail.contains(&cause.to_string()))
}

fn cancel() -> Option<Arc<AtomicBool>> {
    resources::context().cancel
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, QueryError> {
    let bytes = serde_json::to_vec(value).map_err(|e| backup_err(e.to_string()))?;
    if bytes.len() > MAX_METADATA_BYTES {
        return Err(backup_err(
            "object repository metadata exceeds its size budget",
        ));
    }
    Ok(bytes)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, QueryError> {
    serde_json::from_slice(bytes)
        .map_err(|e| backup_err(format!("invalid object repository metadata: {e}")))
}

fn commit_key(generation: u64) -> String {
    format!("{COMMITS}{generation:020}")
}

#[derive(Default)]
struct Catalog {
    // The cache is a hint scoped to the address and repository UUID.
    head: Mutex<Option<Position>>,
    writer: Mutex<()>,
    streams: Mutex<BTreeMap<String, StreamProgress>>,
}

fn catalog_for(location: &Location, id: &str) -> Arc<Catalog> {
    type Catalogs = std::collections::VecDeque<(Location, String, Arc<Catalog>)>;
    static CATALOGS: Mutex<Catalogs> = Mutex::new(std::collections::VecDeque::new());
    let mut cache = CATALOGS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(index) = cache
        .iter()
        .position(|(key, uuid, _)| key == location && uuid == id)
    {
        let entry = cache.remove(index).unwrap();
        let catalog = Arc::clone(&entry.2);
        cache.push_back(entry);
        return catalog;
    }
    if cache.len() >= 64 {
        // Active handles must continue to share the same publication lock.
        if let Some(index) = cache.iter().position(|(_, _, c)| Arc::strong_count(c) == 1) {
            cache.remove(index);
        }
    }
    let catalog = Arc::new(Catalog::default());
    cache.push_back((location.clone(), id.to_owned(), Arc::clone(&catalog)));
    catalog
}

#[derive(Clone)]
struct StreamProgress {
    position: Position,
    descriptor: StreamDescriptor,
    anchored: bool,
    range: Option<(u64, u64, String, String)>,
    fence: Option<(u64, u64)>,
    closed: Option<(u64, u64, bool)>,
}

impl StreamProgress {
    fn observe(&mut self, event: &Publication) -> Result<(), QueryError> {
        let id = &self.descriptor.stream_id;
        match event {
            Publication::Base { base } if base.id == self.descriptor.anchor_base => {
                if base.stream_id.as_ref() != Some(id)
                    || base.source_id != self.descriptor.source_id
                    || base.timeline_id != self.descriptor.timeline_id
                    || base.source_end_lsn != self.descriptor.anchor_lsn
                    || base.source_end_time != self.descriptor.anchor_time
                {
                    return Err(backup_err(
                        "object catalog anchor baseline identity mismatch",
                    ));
                }
                self.anchored = true;
            }
            Publication::Range { range } if &range.stream_id == id => {
                if range.source_id != self.descriptor.source_id
                    || range.timeline_id != self.descriptor.timeline_id
                {
                    return Err(backup_err("object catalog range identity mismatch"));
                }
                if self
                    .range
                    .as_ref()
                    .is_none_or(|(end, _, _, _)| *end < range.last_lsn)
                {
                    self.range = Some((
                        range.last_lsn,
                        range.covered_time,
                        range.id.clone(),
                        sha256_hex(&encode(range)?),
                    ));
                }
            }
            Publication::Fence {
                stream_id,
                lsn,
                time,
            } if stream_id == id => {
                if self.fence.is_none_or(|(_, old)| old < *time) {
                    self.fence = Some((*lsn, *time));
                }
            }
            Publication::Close {
                stream_id,
                lsn,
                time,
                discarded,
            } if stream_id == id => {
                if self
                    .closed
                    .is_some_and(|old| old != (*lsn, *time, *discarded))
                {
                    return Err(backup_err("conflicting object stream closures"));
                }
                self.closed = Some((*lsn, *time, *discarded));
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) struct Remote {
    store: Store,
    pub(super) location: Location,
    id: String,
    catalog: Arc<Catalog>,
    source: Option<PathBuf>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Commit {
    repository_id: String,
    event: Event,
    checkpoint: Option<Checkpoint>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    anchor: Position,
    records: u64,
    pages: Vec<ChunkRef>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u32,
    operation_id: String,
    repository_id: String,
    address: String,
    expected: Position,
    digest: String,
}

impl Remote {
    pub(super) fn open(
        location: &Location,
        key_id: Option<&str>,
        key_file: Option<&Path>,
        encoding: Option<&str>,
        create_if_missing: bool,
    ) -> Result<Repository, QueryError> {
        let store = crate::object_store::open(location).map_err(remote_error)?;
        let cancel = cancel();
        let get_header = || store.get(HEADER, MAX_METADATA_BYTES, cancel.as_deref());
        let header = match get_header() {
            Ok(bytes) => decode::<Header>(&bytes)?,
            Err(Error::Missing) if create_if_missing => {
                let encoding = encoding.unwrap_or("ADAPTIVE_LZ4");
                if !matches!(encoding, "NONE" | "ADAPTIVE_LZ4")
                    || (key_id.is_none() && key_file.is_some())
                {
                    return Err(backup_err(
                        "invalid repository WAL encoding or key configuration",
                    ));
                }
                let key = resolve_key(key_id, key_file)?;
                let header = Header {
                    format: FORMAT.into(),
                    id: random_uuid(),
                    storage_fingerprint:
                        crate::storage::format_versions::physical_backup_compatibility(),
                    wal_key_id: key_id.map(str::to_owned),
                    key_fingerprint: key.as_ref().map(|k| sha256_hex(&k.bytes)),
                    wal_encoding: encoding.into(),
                };
                Repository::validate_header(&header, FORMAT)?;
                store.check_write(cancel.as_deref()).map_err(remote_error)?;
                if !store
                    .list("", None, cancel.as_deref())
                    .map_err(remote_error)?
                    .keys
                    .is_empty()
                {
                    // A competing initializer may have won after the first GET.
                    let bytes = get_header().map_err(|e| {
                        if e == Error::Missing {
                            backup_err(
                                "object repository prefix is nonempty or has an unsupported format",
                            )
                        } else {
                            remote_error(e)
                        }
                    })?;
                    decode::<Header>(&bytes)?
                } else {
                    match store.create(HEADER, &encode(&header)?, cancel.as_deref()) {
                        Ok(()) => header,
                        Err(Error::Exists | Error::UnknownWrite) => {
                            decode(&get_header().map_err(remote_error)?)?
                        }
                        Err(e) => return Err(remote_error(e)),
                    }
                }
            }
            Err(e) => return Err(remote_error(e)),
        };
        Repository::validate_header(&header, FORMAT)?;
        if let Some(encoding) = encoding {
            if header.wal_key_id.as_deref() != key_id || header.wal_encoding != encoding {
                return Err(backup_err("repository WAL key and encoding are immutable"));
            }
        }
        let key = if key_file.is_some() && header.wal_key_id.is_some() {
            resolve_key(header.wal_key_id.as_deref(), key_file)?
        } else {
            None
        };
        let remote = Self {
            store,
            location: location.clone(),
            id: header.id.clone(),
            catalog: catalog_for(location, &header.id),
            source: None,
        };
        let repo = Repository {
            root: PathBuf::new(),
            remote: Some(remote),
            header,
            key,
            history_index_cache: Mutex::new(None),
            history_pack_cache: Mutex::new(None),
        };
        if let Some(key) = &repo.key {
            repo.check_key(key)?;
        }
        Ok(repo)
    }

    pub(super) fn set_source(&mut self, source: &Path) {
        self.source = Some(source.to_path_buf());
    }

    pub(super) fn check_write(&self) -> Result<(), QueryError> {
        self.store
            .check_write(cancel().as_deref())
            .map_err(remote_error)
    }

    pub(super) fn get(&self, key: &str, limit: usize) -> Result<Vec<u8>, QueryError> {
        self.read(key, limit, cancel().as_deref())
            .map_err(remote_error)
    }

    fn read(&self, key: &str, limit: usize, cancel: Option<&AtomicBool>) -> Result<Vec<u8>, Error> {
        let mut result = self.store.get(key, limit, cancel);
        for _ in 0..2 {
            if result != Err(Error::Retryable) {
                break;
            }
            result = self.store.get(key, limit, cancel);
        }
        result
    }

    pub(super) fn exists(&self, key: &str) -> Result<bool, QueryError> {
        self.store
            .exists(key, cancel().as_deref())
            .map_err(remote_error)
    }

    pub(super) fn immutable(&self, key: &str, bytes: &[u8]) -> Result<(), QueryError> {
        self.put_or_verify(key, bytes, || {
            if self.get(key, bytes.len())? != bytes {
                return Err(backup_err("conflicting immutable object repository data"));
            }
            Ok(())
        })
    }

    pub(super) fn put_or_verify(
        &self,
        key: &str,
        bytes: &[u8],
        verify: impl FnOnce() -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        match self.store.create(key, bytes, cancel().as_deref()) {
            Ok(()) => Ok(()),
            Err(Error::Exists | Error::UnknownWrite) => verify(),
            Err(error) => Err(remote_error(error)),
        }
    }

    fn read_commit(
        &self,
        generation: u64,
        cancel: Option<&AtomicBool>,
    ) -> Result<Option<(Position, Commit)>, QueryError> {
        let bytes = match self.read(&commit_key(generation), MAX_METADATA_BYTES, cancel) {
            Ok(bytes) => bytes,
            Err(Error::Missing) => return Ok(None),
            Err(e) => return Err(remote_error(e)),
        };
        let memory = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::SystemMetadata,
            bytes.len().saturating_mul(16),
        )?;
        let mut commit: Commit = decode(&bytes)?;
        commit.event._memory = Some(Arc::new(memory));
        if generation == 0
            || commit.repository_id != self.id
            || commit.event.generation != generation
            || (generation == 1 && !commit.event.previous.is_empty())
            || commit.checkpoint.is_some() != (generation % CHECKPOINT_INTERVAL == 0)
            || matches!(
                commit.event.publication,
                Publication::Checkpoint { .. } | Publication::Prune { .. }
            )
        {
            return Err(backup_err("invalid object catalog commit identity"));
        }
        if generation != 1 {
            validate_hash(&commit.event.previous)?;
        }
        Ok(Some((
            Position {
                generation,
                digest: sha256_hex(&bytes),
            },
            commit,
        )))
    }

    fn checked_commit(&self, expected: &Position) -> Result<Commit, QueryError> {
        let (position, commit) = self
            .read_commit(expected.generation, cancel().as_deref())?
            .ok_or_else(|| backup_err("object catalog commit is missing"))?;
        if position != *expected {
            return Err(backup_err("object catalog commit checksum mismatch"));
        }
        Ok(commit)
    }

    pub(super) fn event(&self, position: &Position) -> Result<Event, QueryError> {
        Ok(self.checked_commit(position)?.event)
    }

    pub(super) fn position(&self) -> Result<Position, QueryError> {
        let cancel = cancel();
        let cached = self
            .catalog
            .head
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut position = if let Some(cached) = cached {
            cached
        } else {
            let mut generation = 0u64;
            let mut token = None;
            loop {
                let page = self
                    .store
                    .list(COMMITS, token.as_deref(), cancel.as_deref())
                    .map_err(remote_error)?;
                for key in page.keys {
                    generation = generation
                        .checked_add(1)
                        .ok_or_else(|| backup_err("catalog generation overflow"))?;
                    if key != commit_key(generation) {
                        return Err(backup_err("object catalog generation gap or invalid key"));
                    }
                }
                token = page.next;
                if token.is_none() {
                    break;
                }
            }
            if generation == 0 {
                Position::default()
            } else {
                self.read_commit(generation, cancel.as_deref())?
                    .ok_or_else(|| backup_err("listed object catalog commit is missing"))?
                    .0
            }
        };
        loop {
            let generation = position
                .generation
                .checked_add(1)
                .ok_or_else(|| backup_err("catalog generation overflow"))?;
            let Some((next, candidate)) = self.read_commit(generation, cancel.as_deref())? else {
                break;
            };
            if candidate.event.previous != position.digest {
                return Err(backup_err("object catalog hash-chain mismatch"));
            }
            position = next;
        }
        let mut head = self.catalog.head.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = head.as_ref() {
            if current.generation == position.generation && current.digest != position.digest {
                return Err(backup_err("object catalog generation changed"));
            }
        }
        if head
            .as_ref()
            .is_none_or(|old| old.generation < position.generation)
        {
            *head = Some(position.clone());
        }
        Ok(position)
    }

    pub(super) fn confirm(&self, position: &Position) -> Result<(), QueryError> {
        if position.generation == 0 {
            if !position.digest.is_empty() {
                return Err(backup_err("invalid catalog genesis"));
            }
        } else {
            self.event(position)?;
        }
        Ok(())
    }

    fn intent_path(&self) -> Result<PathBuf, QueryError> {
        let source = self
            .source
            .as_ref()
            .ok_or_else(|| backup_err("missing source ownership for object catalog publication"))?;
        let directory = source.join("system/backup-control/object-publication");
        reject_symlink_path(
            source,
            Path::new("system/backup-control/object-publication"),
        )?;
        Ok(directory.join(&self.id))
    }

    /// Resolve the exact conditional write before the source can attempt a new slot.
    pub(super) fn recover_intent(&self) -> Result<(), QueryError> {
        let _writer = self
            .catalog
            .writer
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.recover_locked()
    }

    fn recover_locked(&self) -> Result<(), QueryError> {
        let path = self.intent_path()?;
        if !path
            .try_exists()
            .map_err(|e| io_err("inspect object publication intent", e))?
        {
            return Ok(());
        }
        reject_symlink_path(path.parent().unwrap(), Path::new(&self.id))?;
        let intent: Intent = decode(&read_bounded(&path, 8192)?)?;
        if intent.version != 1
            || intent.repository_id != self.id
            || intent.address != self.location.to_string()
        {
            return Err(backup_err("object publication intent identity changed"));
        }
        validate_hash(&intent.digest)?;
        validate_hash(&intent.operation_id)?;
        self.confirm(&intent.expected)?;
        let generation = intent
            .expected
            .generation
            .checked_add(1)
            .ok_or_else(|| backup_err("catalog generation overflow"))?;
        if let Some((position, existing)) = self.read_commit(generation, None)? {
            if existing.event.previous != intent.expected.digest
                || (position.digest == intent.digest
                    && sha256_hex(&encode(&existing.event.publication)?) != intent.operation_id)
            {
                return Err(backup_err("object catalog publication parent mismatch"));
            }
        } else {
            self.store.check_write(None).map_err(remote_error)?;
            let bytes = self
                .read(
                    &format!("catalog/intents/{}", intent.digest),
                    MAX_METADATA_BYTES,
                    None,
                )
                .map_err(remote_error)?;
            if sha256_hex(&bytes) != intent.digest {
                return Err(backup_err("object publication intent checksum mismatch"));
            }
            let candidate: Commit = decode(&bytes)?;
            if candidate.repository_id != self.id
                || candidate.event.generation != generation
                || candidate.event.previous != intent.expected.digest
                || sha256_hex(&encode(&candidate.event.publication)?) != intent.operation_id
            {
                return Err(backup_err("object publication intent generation mismatch"));
            }
            self.put_slot(generation, &bytes, &intent.expected)?;
        }
        self.clear_intent(&path)
    }

    fn clear_intent(&self, path: &Path) -> Result<(), QueryError> {
        fs::remove_file(path)
            .map_err(|e| io_err("clear confirmed object publication intent", e))?;
        sync_dir(path.parent().unwrap())
    }

    fn put_slot(
        &self,
        generation: u64,
        bytes: &[u8],
        expected: &Position,
    ) -> Result<Position, QueryError> {
        match self.store.create(&commit_key(generation), bytes, None) {
            Ok(()) | Err(Error::Exists | Error::UnknownWrite) => {
                let (position, commit) = self
                    .read_commit(generation, None)?
                    .ok_or_else(|| remote_error(Error::UnknownWrite))?;
                if commit.event.previous != expected.digest {
                    return Err(backup_err("object catalog publication parent mismatch"));
                }
                Ok(position)
            }
            Err(error) => Err(remote_error(error)),
        }
    }

    pub(super) fn publish(
        &self,
        repo: &Repository,
        publication: Publication,
    ) -> Result<Position, QueryError> {
        let _writer = self
            .catalog
            .writer
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.recover_locked()?;
        self.check_write()?;
        let intent_path = self.intent_path()?;
        create_directory_durable(intent_path.parent().unwrap())?;
        let operation_id = sha256_hex(&encode(&publication)?);
        for _ in 0..8 {
            let old = self.position()?;
            self.confirm(&old)?;
            if let Some(position) = self.validate_publication(repo, &old, &publication)? {
                return Ok(position);
            }
            let generation = old
                .generation
                .checked_add(1)
                .ok_or_else(|| backup_err("catalog generation overflow"))?;
            let checkpoint = if generation % CHECKPOINT_INTERVAL == 0 {
                Some(self.write_checkpoint(repo, &old)?)
            } else {
                None
            };
            let bytes = encode(&Commit {
                repository_id: self.id.clone(),
                event: Event {
                    _memory: None,
                    generation,
                    previous: old.digest.clone(),
                    publication: publication.clone(),
                },
                checkpoint,
            })?;
            let digest = sha256_hex(&bytes);
            self.immutable(&format!("catalog/intents/{digest}"), &bytes)?;
            if let Some(cancel) = cancel() {
                check_cancelled(&cancel)?;
            }
            atomic_replace(
                &intent_path,
                &encode(&Intent {
                    version: 1,
                    operation_id: operation_id.clone(),
                    repository_id: self.id.clone(),
                    address: self.location.to_string(),
                    expected: old.clone(),
                    digest: digest.clone(),
                })?,
            )?;
            let actual = self.put_slot(generation, &bytes, &old)?;
            self.clear_intent(&intent_path)?;
            if actual.digest == digest {
                return Ok(actual);
            }
        }
        Err(backup_err("object catalog publication contention; retry"))
    }

    fn stream_progress(
        &self,
        repo: &Repository,
        head: &Position,
        id: &str,
    ) -> Result<StreamProgress, QueryError> {
        let cached = self
            .catalog
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned();
        let progress = if let Some(mut cached) =
            cached.filter(|item| item.position.generation <= head.generation)
        {
            let after = cached.position.clone();
            if after != *head {
                repo.visit_since(head, &after, |event| cached.observe(&event))?;
                cached.position = head.clone();
            }
            cached
        } else {
            let descriptor = repo.stream(id)?;
            let mut progress = StreamProgress {
                position: head.clone(),
                descriptor,
                anchored: false,
                range: None,
                fence: None,
                closed: None,
            };
            repo.visit_live(head, |_, event| progress.observe(&event))?;
            progress
        };
        let mut streams = self
            .catalog
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if streams.len() >= 64 && !streams.contains_key(id) {
            streams.pop_first();
        }
        if streams
            .get(id)
            .is_none_or(|cached| cached.position.generation <= head.generation)
        {
            streams.insert(id.to_owned(), progress.clone());
        }
        Ok(progress)
    }

    pub(super) fn fence_at(
        &self,
        repo: &Repository,
        head: &Position,
        id: &str,
    ) -> Result<Option<TimeFence>, QueryError> {
        let progress = self.stream_progress(repo, head, id)?;
        Ok(progress.fence.map(|(lsn, time)| TimeFence {
            version: 1,
            stream_id: id.to_owned(),
            lsn,
            time,
            anchor: head.clone(),
        }))
    }

    fn validate_publication(
        &self,
        repo: &Repository,
        head: &Position,
        publication: &Publication,
    ) -> Result<Option<Position>, QueryError> {
        let stream = match publication {
            Publication::Base { base } => base.stream_id.as_deref(),
            Publication::Range { range } => Some(range.stream_id.as_str()),
            Publication::Fence { stream_id, .. } | Publication::Close { stream_id, .. } => {
                Some(stream_id.as_str())
            }
            _ => return Err(backup_err("publication kind is local-repository only")),
        };
        let progress = stream
            .map(|id| self.stream_progress(repo, head, id))
            .transpose()?;
        let duplicate = match publication {
            Publication::Base { base } => {
                validate_id(&base.id)?;
                let mut duplicate = false;
                repo.visit_live(head, |_, event| {
                    if let Publication::Base { base: existing } = event {
                        if existing.id == base.id {
                            if encode(&existing)? != encode(base)? {
                                return Err(backup_err("conflicting object baseline"));
                            }
                            duplicate = true;
                        }
                    }
                    Ok(())
                })?;
                if !duplicate
                    && (base.repository_id != self.id
                        || progress.as_ref().is_some_and(|p| {
                            let d = &p.descriptor;
                            d.source_id != base.source_id
                                || d.timeline_id != base.timeline_id
                                || p.closed.is_some()
                                || (!p.anchored
                                    && (base.id != d.anchor_base
                                        || base.source_end_lsn != d.anchor_lsn
                                        || base.source_end_time != d.anchor_time))
                        }))
                {
                    return Err(backup_err(
                        "object baseline and WAL stream identity mismatch",
                    ));
                }
                duplicate
            }
            _ => {
                let p = progress.unwrap();
                let (frontier, range_time) = p.range.as_ref().map_or(
                    (p.descriptor.anchor_lsn, p.descriptor.anchor_time),
                    |(lsn, time, _, _)| (*lsn, *time),
                );
                let coverage = p.fence.map_or(range_time, |(_, time)| time.max(range_time));
                let (duplicate, admissible) = match publication {
                    Publication::Range { range } => {
                        let duplicate = if let Some((_, _, last_id, digest)) = &p.range {
                            &range.id == last_id && sha256_hex(&encode(range)?) == *digest
                        } else {
                            false
                        };
                        (
                            duplicate,
                            frontier.checked_add(1) == Some(range.first_lsn)
                                && range.covered_time >= coverage,
                        )
                    }
                    Publication::Fence { lsn, time, .. } => (
                        p.fence == Some((*lsn, *time)),
                        *lsn == frontier && *time >= coverage,
                    ),
                    Publication::Close {
                        lsn,
                        time,
                        discarded,
                        ..
                    } => (
                        p.closed == Some((*lsn, *time, *discarded)),
                        (*lsn == frontier && *time >= coverage) || (*discarded && *lsn <= frontier),
                    ),
                    _ => unreachable!(),
                };
                if !duplicate && (!p.anchored || p.closed.is_some() || !admissible) {
                    return Err(backup_err(
                        "object WAL publication conflicts with the committed stream frontier",
                    ));
                }
                duplicate
            }
        };
        Ok(duplicate.then(|| head.clone()))
    }

    fn write_checkpoint(
        &self,
        repo: &Repository,
        anchor: &Position,
    ) -> Result<Checkpoint, QueryError> {
        let mut checkpoint = Checkpoint {
            anchor: anchor.clone(),
            records: 0,
            pages: Vec::new(),
        };
        let mut seen_fences = BTreeSet::new();
        let mut seen_closures = BTreeSet::new();
        let mut page = Vec::new();
        let _memory =
            ControlledMemoryCharge::try_new(ControlledMemoryCategory::SystemMetadata, CHUNK_BYTES)?;
        repo.visit_live(anchor, |generation, event| {
            match &event {
                Publication::Fence { stream_id, .. } if !seen_fences.insert(stream_id.clone()) => {
                    return Ok(())
                }
                Publication::Close { stream_id, .. }
                    if !seen_closures.insert(stream_id.clone()) =>
                {
                    return Ok(())
                }
                _ => {}
            }
            let bytes = encode(&(generation, event))?;
            if !page.is_empty() && page.len().saturating_add(bytes.len() + 1) > CHUNK_BYTES {
                self.checkpoint_page(&mut checkpoint, &page)?;
                page.clear();
            }
            if bytes.len() >= CHUNK_BYTES {
                let mut bytes = bytes;
                bytes.push(b'\n');
                self.checkpoint_page(&mut checkpoint, &bytes)?;
            } else {
                page.extend_from_slice(&bytes);
                page.push(b'\n');
            }
            checkpoint.records += 1;
            Ok(())
        })?;
        if !page.is_empty() {
            self.checkpoint_page(&mut checkpoint, &page)?;
        }
        Ok(checkpoint)
    }

    fn checkpoint_page(&self, checkpoint: &mut Checkpoint, bytes: &[u8]) -> Result<(), QueryError> {
        if bytes.len() > MAX_METADATA_BYTES {
            return Err(backup_err("object checkpoint page exceeds metadata budget"));
        }
        let hash = sha256_hex(bytes);
        self.immutable(&format!("catalog/checkpoints/{hash}"), bytes)?;
        checkpoint.pages.push(ChunkRef {
            hash,
            len: bytes.len() as u64,
        });
        Ok(())
    }

    pub(super) fn visit_live(
        &self,
        position: &Position,
        visit: &mut impl FnMut(u64, Publication) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let mut current = position.clone();
        while current.generation != 0 {
            let commit = self.checked_commit(&current)?;
            let prior = Position {
                generation: current.generation - 1,
                digest: commit.event.previous,
            };
            visit(current.generation, commit.event.publication)?;
            if let Some(checkpoint) = commit.checkpoint {
                if checkpoint.anchor != prior {
                    return Err(backup_err("object checkpoint anchor mismatch"));
                }
                self.confirm(&prior)?;
                return self.visit_checkpoint(&checkpoint, visit);
            }
            current = prior;
        }
        self.confirm(&current)
    }

    fn visit_checkpoint(
        &self,
        checkpoint: &Checkpoint,
        visit: &mut impl FnMut(u64, Publication) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let mut previous = checkpoint.anchor.generation + 1;
        let mut count = 0;
        for page in &checkpoint.pages {
            validate_hash(&page.hash)?;
            if page.len == 0 || page.len > MAX_METADATA_BYTES as u64 {
                return Err(backup_err("invalid object checkpoint page length"));
            }
            let bytes = self.get(
                &format!("catalog/checkpoints/{}", page.hash),
                page.len as usize,
            )?;
            if bytes.len() as u64 != page.len
                || sha256_hex(&bytes) != page.hash
                || !bytes.ends_with(b"\n")
            {
                return Err(backup_err("object checkpoint checksum mismatch"));
            }
            for line in bytes[..bytes.len() - 1].split(|byte| *byte == b'\n') {
                let _memory = ControlledMemoryCharge::try_new(
                    ControlledMemoryCategory::SystemMetadata,
                    line.len().saturating_mul(16),
                )?;
                let (generation, event): (u64, Publication) = decode(line)?;
                if generation == 0
                    || generation >= previous
                    || matches!(
                        event,
                        Publication::Prune { .. } | Publication::Checkpoint { .. }
                    )
                {
                    return Err(backup_err("invalid object checkpoint record"));
                }
                previous = generation;
                count += 1;
                visit(generation, event)?;
            }
        }
        if count != checkpoint.records {
            return Err(backup_err("object checkpoint record count mismatch"));
        }
        Ok(())
    }
}

fn base_key(id: &str, suffix: &str) -> String {
    format!("bases/{id}/{suffix}")
}

impl Remote {
    fn baseline(&self, id: &str) -> Result<(Base, native::Snapshot, Vec<u8>), QueryError> {
        validate_id(id)?;
        let base: Base = decode(&self.get(&base_key(id, "ready"), MAX_METADATA_BYTES)?)?;
        let marker = self.get(&base_key(id, "marker"), MAX_METADATA_BYTES)?;
        if base.id != id
            || base.repository_id != self.id
            || sha256_hex(&marker) != base.marker_digest
        {
            return Err(backup_err(
                "object baseline repository or marker checksum mismatch",
            ));
        }
        let image = crate::storage::image::decode_snapshot(&marker)?;
        crate::storage::image::validate_manifest(&image.manifest)?;
        if image.kind != native::ImageKind::SealedBase
            || image.state != native::State::ReadOnly
            || image.manifest.backup_id != base.id
            || image.manifest.source_id != base.source_id
            || image.manifest.end_lsn != base.source_end_lsn
            || image.manifest.end_commit_unix_us != base.source_end_time
            || sha256_hex(&encode(&image.seal)?) != base.seal_digest
        {
            return Err(backup_err("object baseline seal identity mismatch"));
        }
        crate::storage::image::validate_continuation_contracts(&image)?;
        if !image
            .manifest
            .files
            .iter()
            .any(|file| file.class == FileClass::RecoveryWal)
        {
            return Err(backup_err(
                "native snapshot must contain one prepared WAL file",
            ));
        }
        Ok((base, image, marker))
    }

    pub(super) fn base(
        &self,
        id: &str,
        verify: bool,
    ) -> Result<(Base, native::Snapshot), QueryError> {
        let (base, image, _) = self.baseline(id)?;
        if verify {
            let _memory = ControlledMemoryCharge::try_new(
                ControlledMemoryCategory::StorageScratch,
                CHUNK_BYTES * 2,
            )?;
            for file in &image.manifest.files {
                for chunk in &file.chunks {
                    self.base_chunk(id, chunk)?;
                }
            }
        }
        Ok((base, image))
    }

    fn base_chunk(&self, id: &str, chunk: &ChunkRef) -> Result<Vec<u8>, QueryError> {
        resources::throttle(chunk.len)?;
        let bytes = self.get(
            &base_key(id, &format!("chunks/{}", chunk.hash)),
            chunk.len as usize,
        )?;
        if bytes.len() as u64 != chunk.len || sha256_hex(&bytes) != chunk.hash {
            return Err(backup_err("object baseline chunk checksum/length mismatch"));
        }
        Ok(bytes)
    }

    pub(super) fn upload_base(
        &self,
        operation: &Path,
        base: &Base,
        image: &native::Snapshot,
    ) -> Result<(), QueryError> {
        self.check_write()?;
        let data = operation.join("data");
        let _memory = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            CHUNK_BYTES * 3,
        )?;
        let mut buffer = vec![0; CHUNK_BYTES];
        for file in &image.manifest.files {
            let mut input = File::open(data.join(&file.path))
                .map_err(|e| io_err("open sealed backup file for upload", e))?;
            for chunk in &file.chunks {
                let bytes = &mut buffer[..chunk.len as usize];
                input
                    .read_exact(bytes)
                    .map_err(|e| io_err("read sealed backup chunk for upload", e))?;
                if sha256_hex(bytes) != chunk.hash {
                    return Err(backup_err(
                        "sealed backup chunk checksum mismatch before upload",
                    ));
                }
                resources::throttle(chunk.len)?;
                self.immutable(
                    &base_key(&base.id, &format!("chunks/{}", chunk.hash)),
                    bytes,
                )?;
            }
        }
        let marker = read_bounded(&data.join(native::MARKER), MAX_METADATA_BYTES)?;
        if sha256_hex(&marker) != base.marker_digest {
            return Err(backup_err("sealed marker changed before upload"));
        }
        self.immutable(&base_key(&base.id, "marker"), &marker)?;
        self.immutable(&base_key(&base.id, "ready"), &encode(base)?)
    }

    pub(super) fn materialize_base(&self, expected: &Base, root: &Path) -> Result<u64, QueryError> {
        let (base, image, marker) = self.baseline(&expected.id)?;
        if encode(&base)? != encode(expected)? {
            return Err(backup_err("catalog/object baseline identity mismatch"));
        }
        create_directory_durable(root)?;
        let _memory = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            CHUNK_BYTES * 3,
        )?;
        let mut reused = 0u64;
        let mut buffer = vec![0; CHUNK_BYTES];
        for file in &image.manifest.files {
            reused += self.materialize_file(&base.id, file, root, &mut buffer)?;
        }
        install_markers(root, &base.id, &marker)?;
        native::validate_open(root)?;
        Ok(reused)
    }

    fn materialize_file(
        &self,
        base_id: &str,
        file: &BackupFile,
        root: &Path,
        buffer: &mut [u8],
    ) -> Result<u64, QueryError> {
        let mut reused = 0;
        validate_restore_path(&file.path)?;
        let path = root.join(&file.path);
        reject_symlink_path(root, Path::new(&file.path))?;
        create_directory_durable(path.parent().unwrap())?;
        let (mut output, _) = open_private_output(&path, true, true)?;
        let mut offset = 0;
        for chunk in &file.chunks {
            use std::io::{Seek, SeekFrom};
            let cached = &mut buffer[..chunk.len as usize];
            output
                .seek(SeekFrom::Start(offset))
                .map_err(|e| io_err("seek object backup cache", e))?;
            match output.read_exact(cached) {
                Ok(()) if sha256_hex(cached) == chunk.hash => {
                    reused += chunk.len;
                    offset += chunk.len;
                    continue;
                }
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
                Err(e) => return Err(io_err("read object backup cache", e)),
            }
            let bytes = self.base_chunk(base_id, chunk)?;
            let _disk = reserve_disk_write(root, chunk.len)?;
            output
                .seek(SeekFrom::Start(offset))
                .and_then(|_| output.write_all(&bytes))
                .map_err(|e| io_err("materialize object backup chunk", e))?;
            offset += chunk.len;
        }
        output
            .set_len(file.len)
            .and_then(|_| output.sync_all())
            .map_err(|e| io_err("sync materialized backup file", e))?;
        Ok(reused)
    }

    pub(super) fn open_query_base(
        self,
        expected: &Base,
        runtime: &Path,
    ) -> Result<(PathBuf, Arc<crate::storage::image_io::RemoteImage>), QueryError> {
        let (base, image, marker) = self.baseline(&expected.id)?;
        if encode(&base)? != encode(expected)? {
            return Err(backup_err("catalog/object baseline identity mismatch"));
        }
        let runtime = resolved_destination(runtime)?;
        create_directory_durable(&runtime)?;
        let workspace = ScratchDirectory::new(&runtime, "object-query")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&workspace.0, fs::Permissions::from_mode(0o700))
                .map_err(|e| io_err("secure object query workspace", e))?;
        }
        let root = workspace.0.clone();
        let _memory = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            CHUNK_BYTES * 3,
        )?;
        let mut buffer = vec![0; CHUNK_BYTES];
        let mut bootstrap_bytes = 0u64;
        let mut deferred = Vec::new();
        for file in image.manifest.files {
            // These formats use the page buffer (or its heap scan reader).
            // Keep other formats local, including WAL, undo and native mappings.
            if file.path.starts_with("objects/")
                && matches!(
                    Path::new(&file.path).extension().and_then(|e| e.to_str()),
                    Some("heap" | "idx" | "lob")
                )
            {
                let path = root.join(&file.path);
                create_directory_durable(path.parent().unwrap())?;
                // A zero-length inode provides directory metadata only. Native
                // readers that bypass the remote extent cannot see fake pages.
                open_private_output(&path, false, false)?;
                deferred.push(file);
            } else {
                bootstrap_bytes = bootstrap_bytes
                    .checked_add(file.len)
                    .ok_or_else(|| backup_err("object query bootstrap size overflow"))?;
                resources::check_spool(bootstrap_bytes)?;
                self.materialize_file(&base.id, &file, &root, &mut buffer)?;
            }
        }
        atomic_write_new(&root.join(crate::storage::image_io::REMOTE_MARKER), b"1")?;
        create_directory_durable(&root.join("system"))?;
        atomic_write_new(&root.join("system/wodenbase.lock"), b"")?;
        install_markers(&root, &base.id, &marker)?;
        let source = QuerySource {
            remote: self,
            base_id: base.id,
            _workspace: workspace,
            _manifest_memory: image._memory,
        };
        let binding = crate::storage::image_io::RemoteImage::register(
            &root,
            deferred,
            Box::new(source),
            bootstrap_bytes,
        )?;
        native::validate_open(&root)?;
        Ok((root, binding))
    }
}

struct QuerySource {
    remote: Remote,
    base_id: String,
    _workspace: ScratchDirectory,
    _manifest_memory: Option<Arc<ControlledMemoryCharge>>,
}

impl crate::storage::image_io::ImageChunkSource for QuerySource {
    fn read_chunk(&self, reference: &ChunkRef) -> Result<Vec<u8>, QueryError> {
        self.remote.base_chunk(&self.base_id, reference)
    }
}

fn install_markers(root: &Path, base_id: &str, marker: &[u8]) -> Result<(), QueryError> {
    for (name, bytes) in [
        (native::MARKER, marker),
        (crate::storage::image::ID_FILE, base_id.as_bytes()),
    ] {
        reject_symlink_path(root, Path::new(name))?;
        atomic_replace(&root.join(name), bytes)?;
    }
    reject_symlink_path(root, Path::new(crate::storage::image_io::MODE_FILE))?;
    reject_symlink_path(root, Path::new("wodenbase-image-mode.pending"))?;
    crate::storage::image_io::persist_mode(root, "read_only", "SealedBase", marker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wodenbase_object_store::test_support::TestBucket;

    #[test]
    fn object_backup_checkpoint_keeps_the_latest_fence_and_old_receipts() {
        let fixture = TestBucket::new("s3");
        let root = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let address = Address::parse(&fixture.uri(), false).unwrap();
        let repo = Repository::for_source(&address, root.path(), true).unwrap();
        let stream_id = "stream";
        let base = Base {
            id: "base".into(),
            repository_id: repo.header.id.clone(),
            source_id: "source".into(),
            timeline_id: "timeline".into(),
            stream_id: Some(stream_id.into()),
            source_end_lsn: 5,
            source_end_time: 6,
            marker_digest: "a".repeat(64),
            seal_digest: "b".repeat(64),
        };
        repo.register_stream(&StreamDescriptor {
            version: 1,
            repository_id: repo.header.id.clone(),
            stream_id: stream_id.into(),
            source_id: base.source_id.clone(),
            timeline_id: base.timeline_id.clone(),
            anchor_base: base.id.clone(),
            anchor_lsn: 5,
            anchor_time: 6,
        })
        .unwrap();
        let mut previous = String::new();
        let mut acknowledged = Position::default();
        for generation in 1..CHECKPOINT_INTERVAL {
            let publication = if generation == 1 {
                Publication::Base { base: base.clone() }
            } else {
                Publication::Fence {
                    stream_id: stream_id.into(),
                    lsn: 5,
                    time: generation + 6,
                }
            };
            let bytes = encode(&Commit {
                repository_id: repo.header.id.clone(),
                event: Event {
                    _memory: None,
                    generation,
                    previous,
                    publication,
                },
                checkpoint: None,
            })
            .unwrap();
            previous = sha256_hex(&bytes);
            fixture.seed(&commit_key(generation), bytes);
            if generation == 1 {
                acknowledged = Position {
                    generation,
                    digest: previous.clone(),
                };
            }
        }
        let last_time = CHECKPOINT_INTERVAL + 6;
        let head = repo.publish_fence(stream_id, 5, last_time).unwrap();
        assert_eq!(head.generation, CHECKPOINT_INTERVAL);
        repo.confirm_position(&acknowledged).unwrap();
        assert_eq!(
            repo.fence_at(stream_id, &head).unwrap().unwrap().time,
            last_time
        );
        let mut observed = Vec::new();
        repo.visit_live(&head, |generation, _| {
            observed.push(generation);
            Ok(())
        })
        .unwrap();
        assert_eq!(observed, [CHECKPOINT_INTERVAL, CHECKPOINT_INTERVAL - 1, 1]);
        fixture.corrupt_first("/catalog/checkpoints/");
        assert!(repo.visit_live(&head, |_, _| Ok(())).is_err());
        repo.confirm_position(&acknowledged).unwrap();
    }
}
