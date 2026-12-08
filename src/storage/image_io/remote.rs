//! File extents and verified chunk reads for an immutable object repository base.
use super::*;
use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};
use crate::storage::image::{BackupFile, ChunkRef};
use lru::LruCache;
use parking_lot::{Condvar, Mutex as CacheMutex};
use std::collections::HashSet;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::Duration;

pub(crate) const REMOTE_MARKER: &str = "wodenbase-object-query";
const CACHE_CHUNKS: usize = 8;

pub(crate) trait ImageChunkSource: Send + Sync {
    /// Return the complete chunk after validating its length and SHA-256 digest.
    fn read_chunk(&self, chunk: &ChunkRef) -> Result<Vec<u8>, QueryError>;
}

struct CachedChunk {
    bytes: Vec<u8>,
    _memory: ControlledMemoryCharge,
}

struct ChunkCache {
    residents: LruCache<String, Arc<CachedChunk>>,
    loading: HashSet<String>,
}

struct Extent {
    file: BackupFile,
    ends: Vec<u64>,
}

pub(crate) struct RemoteImage {
    root: PathBuf,
    files: HashMap<PathBuf, Arc<Extent>>,
    cache: CacheMutex<ChunkCache>,
    ready: Condvar,
    source: Box<dyn ImageChunkSource>,
    bootstrap_bytes: u64,
    deferred_bytes: u64,
    bytes_read: std::sync::atomic::AtomicU64,
    chunks_read: std::sync::atomic::AtomicU64,
    _extents_memory: ControlledMemoryCharge,
}

#[derive(Clone)]
pub(crate) struct RemoteImageFile {
    image: Arc<RemoteImage>,
    extent: Arc<Extent>,
}

static IMAGES: OnceLock<Mutex<HashMap<PathBuf, Weak<RemoteImage>>>> = OnceLock::new();
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

impl std::fmt::Debug for RemoteImage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RemoteImage")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RemoteImageFile {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RemoteImageFile")
            .field("path", &self.extent.file.path)
            .finish()
    }
}

impl RemoteImage {
    pub(crate) fn register(
        root: &Path,
        files: Vec<BackupFile>,
        source: Box<dyn ImageChunkSource>,
        bootstrap_bytes: u64,
    ) -> Result<Arc<Self>, QueryError> {
        let root = fs::canonicalize(root).map_err(|e| io_err("resolve remote image root", e))?;
        let mut memory =
            ControlledMemoryCharge::try_new(ControlledMemoryCategory::SystemMetadata, 0)?;
        let mut extents = HashMap::new();
        let mut deferred_bytes = 0u64;
        for file in files {
            memory.try_grow(
                file.path
                    .len()
                    .saturating_add(file.chunks.len().saturating_mul(std::mem::size_of::<u64>())),
            )?;
            let mut end = 0u64;
            let mut ends = Vec::with_capacity(file.chunks.len());
            for chunk in &file.chunks {
                end = end
                    .checked_add(chunk.len)
                    .ok_or_else(|| backup_err("object extent overflow"))?;
                ends.push(end);
            }
            if end != file.len {
                return Err(backup_err("object extent length mismatch"));
            }
            deferred_bytes = deferred_bytes
                .checked_add(end)
                .ok_or_else(|| backup_err("object image size overflow"))?;
            extents.insert(PathBuf::from(&file.path), Arc::new(Extent { file, ends }));
        }
        let images = IMAGES.get_or_init(Default::default);
        let mut registered = images.lock().unwrap();
        if registered.contains_key(&root) {
            return Err(backup_err("object image runtime is already registered"));
        }
        let image = Arc::new(Self {
            root: root.clone(),
            files: extents,
            cache: CacheMutex::new(ChunkCache {
                residents: LruCache::new(NonZeroUsize::new(CACHE_CHUNKS).unwrap()),
                loading: HashSet::new(),
            }),
            ready: Condvar::new(),
            source,
            bootstrap_bytes,
            deferred_bytes,
            bytes_read: 0.into(),
            chunks_read: 0.into(),
            _extents_memory: memory,
        });
        registered.insert(root, Arc::downgrade(&image));
        ACTIVE.fetch_add(1, Ordering::Release);
        Ok(image)
    }

    fn chunk(&self, reference: &ChunkRef) -> io::Result<Arc<CachedChunk>> {
        let mut cache = self.cache.lock();
        loop {
            if let Some(chunk) = cache.residents.get(reference.hash.as_str()) {
                return if chunk.bytes.len() as u64 == reference.len {
                    Ok(Arc::clone(chunk))
                } else {
                    Err(io::Error::other("cached object chunk length mismatch"))
                };
            }
            if !cache.loading.contains(reference.hash.as_str()) {
                cache.loading.insert(reference.hash.clone());
                if cache.residents.len() == CACHE_CHUNKS {
                    cache.residents.pop_lru();
                }
                break;
            }
            cancelled()?;
            self.ready.wait_for(&mut cache, Duration::from_millis(30));
        }
        drop(cache);
        let result = self.load_chunk(reference);
        let mut cache = self.cache.lock();
        cache.loading.remove(reference.hash.as_str());
        if let Ok(chunk) = &result {
            cache
                .residents
                .put(reference.hash.clone(), Arc::clone(chunk));
        }
        self.ready.notify_all();
        result
    }

    fn load_chunk(&self, reference: &ChunkRef) -> io::Result<Arc<CachedChunk>> {
        cancelled()?;
        let memory = ControlledMemoryCharge::try_new(
            ControlledMemoryCategory::StorageScratch,
            (reference.len as usize).saturating_mul(2),
        )
        .map_err(query_io_error)?;
        let bytes = self.source.read_chunk(reference).map_err(query_io_error)?;
        if bytes.len() as u64 != reference.len {
            return Err(io::Error::other("object chunk length mismatch"));
        }
        self.bytes_read.fetch_add(reference.len, Ordering::Relaxed);
        self.chunks_read.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::new(CachedChunk {
            bytes,
            _memory: memory,
        }))
    }

    pub(crate) fn metrics(&self) -> [(&'static str, u64); 4] {
        [
            ("Object_Bootstrap_Bytes", self.bootstrap_bytes),
            ("Object_Deferred_Bytes", self.deferred_bytes),
            (
                "Object_Query_Read_Bytes",
                self.bytes_read.load(Ordering::Relaxed),
            ),
            (
                "Object_Query_Read_Chunks",
                self.chunks_read.load(Ordering::Relaxed),
            ),
        ]
    }
}

impl Drop for RemoteImage {
    fn drop(&mut self) {
        IMAGES.get().unwrap().lock().unwrap().remove(&self.root);
        ACTIVE.fetch_sub(1, Ordering::Release);
    }
}

fn query_io_error(error: QueryError) -> io::Error {
    io::Error::other(error.message().to_owned())
}

fn cancelled() -> io::Result<()> {
    crate::engine::cancel::check_cancelled().map_err(query_io_error)
}

pub(crate) fn remote_image(root: &Path) -> Option<Arc<RemoteImage>> {
    if ACTIVE.load(Ordering::Acquire) == 0 {
        return None;
    }
    IMAGES.get()?.lock().unwrap().get(root)?.upgrade()
}

pub(crate) fn remote_file(path: &Path) -> Option<RemoteImageFile> {
    if ACTIVE.load(Ordering::Acquire) == 0 {
        return None;
    }
    let images = IMAGES.get()?.lock().unwrap();
    let (root, image) = path
        .ancestors()
        .find_map(|root| Some((root, images.get(root)?.upgrade()?)))?;
    // Drop the registry lock before dropping the upgraded image on a miss.
    drop(images);
    let extent = Arc::clone(image.files.get(path.strip_prefix(root).ok()?)?);
    Some(RemoteImageFile { image, extent })
}

impl RemoteImageFile {
    pub(crate) fn len(&self) -> u64 {
        self.extent.file.len
    }

    fn for_each_slice(
        &self,
        mut offset: u64,
        len: usize,
        mut copy: impl FnMut(&[u8]),
    ) -> io::Result<()> {
        let end = offset
            .checked_add(len as u64)
            .filter(|end| *end <= self.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        if len == 0 {
            return Ok(());
        }
        let mut index = self.extent.ends.partition_point(|end| *end <= offset);
        while offset < end {
            let chunk_end = self.extent.ends[index];
            let reference = &self.extent.file.chunks[index];
            let start = (offset - (chunk_end - reference.len)) as usize;
            let stop = end.min(chunk_end);
            let chunk = self.image.chunk(reference)?;
            copy(&chunk.bytes[start..start + (stop - offset) as usize]);
            offset = stop;
            index += 1;
        }
        Ok(())
    }

    pub(crate) fn read_at(&self, target: &mut [u8], offset: u64) -> io::Result<()> {
        let mut copied = 0;
        self.for_each_slice(offset, target.len(), |bytes| {
            target[copied..copied + bytes.len()].copy_from_slice(bytes);
            copied += bytes.len();
        })
    }

    pub(crate) fn read_at_uninit(
        &self,
        target: &mut [std::mem::MaybeUninit<u8>],
        offset: u64,
    ) -> io::Result<()> {
        let mut copied = 0;
        self.for_each_slice(offset, target.len(), |bytes| {
            for (byte, output) in bytes.iter().zip(&mut target[copied..copied + bytes.len()]) {
                output.write(*byte);
            }
            copied += bytes.len();
        })
    }
}
