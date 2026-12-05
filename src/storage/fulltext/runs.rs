use super::payload::{PendingPosting, MAX_NORMALIZED_TOKEN_BYTES};
use crate::engine::executor::spill_quota::{
    charger_for_new_dir, query_error_from_io, remove_spill_file, SpillCharger, TrackedSpillReader,
    TrackedSpillWriter,
};
use crate::error::catalog::ER_GET_ERRNO;
use crate::types::QueryError;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) const FAN_IN: usize = 8;
const BUFFER_BYTES: usize = 64 * 1024;
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

fn io_error(error: io::Error) -> QueryError {
    query_error_from_io(&error)
        .unwrap_or_else(|| ER_GET_ERRNO.error(format!("FULLTEXT spill I/O: {error}")))
}

#[derive(Debug)]
struct Record {
    term: String,
    posting: PendingPosting,
}

fn write_record(
    writer: &mut TrackedSpillWriter,
    term: &str,
    p: &PendingPosting,
) -> Result<(), QueryError> {
    let mut header = [0u8; 20];
    header[..2].copy_from_slice(&(term.len() as u16).to_le_bytes());
    header[2..4].copy_from_slice(&(p.deltas.len() as u16).to_le_bytes());
    header[4..12].copy_from_slice(&p.frequency.to_le_bytes());
    header[12..].copy_from_slice(&p.last_position.to_le_bytes());
    writer
        .write_all(&header)
        .and_then(|()| writer.write_all(term.as_bytes()))
        .and_then(|()| writer.write_all(&p.deltas))
        .map_err(io_error)
}

fn read_record(reader: &mut TrackedSpillReader) -> Result<Option<Record>, QueryError> {
    let mut header = [0u8; 20];
    if reader.read(&mut header[..1]).map_err(io_error)? == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut header[1..]).map_err(io_error)?;
    let term_len = u16::from_le_bytes(header[..2].try_into().unwrap()) as usize;
    let delta_len = u16::from_le_bytes(header[2..4].try_into().unwrap()) as usize;
    let frequency = u64::from_le_bytes(header[4..12].try_into().unwrap());
    let last_position = u64::from_le_bytes(header[12..].try_into().unwrap());
    if term_len > MAX_NORMALIZED_TOKEN_BYTES
        || delta_len > crate::storage::BTREE_MAX_PAGE_KEY_BYTES
        || frequency == 0
    {
        return Err(ER_GET_ERRNO.error("invalid FULLTEXT spill record size"));
    }
    let mut term = vec![0; term_len];
    reader.read_exact(&mut term).map_err(io_error)?;
    let term = String::from_utf8(term)
        .map_err(|_| ER_GET_ERRNO.error("invalid FULLTEXT spill term encoding"))?;
    let mut deltas = smallvec::SmallVec::new();
    deltas.resize(delta_len, 0);
    reader.read_exact(&mut deltas).map_err(io_error)?;
    Ok(Some(Record {
        term,
        posting: PendingPosting {
            frequency,
            last_position,
            deltas,
        },
    }))
}

/// Every run covers a contiguous input interval. Keeping the first ordinal
/// lets a merge join term fragments in document order even after compaction.
struct Run {
    path: PathBuf,
    first: u64,
}

pub(super) struct PostingRuns {
    directory: PathBuf,
    charger: SpillCharger,
    levels: Vec<Vec<Run>>,
    next: u64,
}

impl PostingRuns {
    pub(super) fn new(data_dir: &Path) -> Result<Self, QueryError> {
        let parent = crate::storage::naming::system_tmp_dir(data_dir);
        std::fs::create_dir_all(&parent).map_err(io_error)?;
        let charger = charger_for_new_dir(&parent)?;
        let directory = loop {
            let seq = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let directory = parent.join(format!("indexsort-ft-{}-{seq}", std::process::id()));
            match std::fs::create_dir(&directory) {
                Ok(()) => break directory,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(io_error(err)),
            }
        };
        Ok(Self {
            directory,
            charger,
            levels: Vec::new(),
            next: 0,
        })
    }

    fn new_run(&mut self, first: u64) -> Result<(Run, TrackedSpillWriter), QueryError> {
        let path = self.directory.join(format!("run-{}", self.next));
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| ER_GET_ERRNO.error("FULLTEXT run identity exhausted"))?;
        let writer = TrackedSpillWriter::create_new(&path, self.charger.clone(), BUFFER_BYTES)?;
        Ok((Run { path, first }, writer))
    }

    pub(super) fn push(
        &mut self,
        terms: impl Iterator<Item = (impl AsRef<str>, PendingPosting)>,
    ) -> Result<(), QueryError> {
        let (run, mut writer) = self.new_run(self.next)?;
        for (term, posting) in terms {
            write_record(&mut writer, term.as_ref(), &posting)?;
        }
        writer.finish()?;
        let mut level = 0;
        let mut run = run;
        loop {
            if self.levels.len() == level {
                self.levels.push(Vec::new());
            }
            self.levels[level].push(run);
            if self.levels[level].len() < FAN_IN {
                return Ok(());
            }
            let ready = std::mem::take(&mut self.levels[level]);
            run = self.compact(ready)?;
            level += 1;
        }
    }

    fn compact(&mut self, runs: Vec<Run>) -> Result<Run, QueryError> {
        let (run, mut writer) = self.new_run(runs[0].first)?;
        self.merge(&runs, |term, posting| {
            write_record(&mut writer, &term, &posting)
        })?;
        writer.finish()?;
        for old in runs {
            remove_spill_file(&old.path, &self.charger)?;
        }
        Ok(run)
    }

    pub(super) fn finish(
        mut self,
        emit: impl FnMut(String, PendingPosting) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let mut runs = std::mem::take(&mut self.levels)
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        runs.sort_unstable_by_key(|run| run.first);
        while runs.len() > FAN_IN {
            let mut compacted = Vec::with_capacity(runs.len().div_ceil(FAN_IN));
            let mut sources = runs.into_iter();
            loop {
                let batch = sources.by_ref().take(FAN_IN).collect::<Vec<_>>();
                if batch.len() <= 1 {
                    compacted.extend(batch);
                    break;
                }
                compacted.push(self.compact(batch)?);
            }
            runs = compacted;
        }
        self.merge(&runs, emit)
    }

    fn merge(
        &self,
        runs: &[Run],
        mut emit: impl FnMut(String, PendingPosting) -> Result<(), QueryError>,
    ) -> Result<(), QueryError> {
        let mut readers = Vec::with_capacity(runs.len());
        let mut pending = BinaryHeap::<Reverse<(String, usize)>>::new();
        let mut heads = Vec::with_capacity(runs.len());
        for (ordinal, run) in runs.iter().enumerate() {
            let mut reader =
                TrackedSpillReader::open(&run.path, self.charger.clone(), BUFFER_BYTES)?;
            let head = read_record(&mut reader)?;
            if let Some(record) = &head {
                pending.push(Reverse((record.term.clone(), ordinal)));
            }
            heads.push(head);
            readers.push(reader);
        }
        let mut aggregate: Option<Record> = None;
        let mut count = 0usize;
        while let Some(Reverse((_, ordinal))) = pending.pop() {
            count += 1;
            if count & 4095 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            let item = heads[ordinal].take().expect("queued run record exists");
            if let Some(current) = aggregate
                .as_mut()
                .filter(|current| current.term == item.term)
            {
                current.posting.append(&current.term, item.posting)?;
            } else if let Some(previous) = aggregate.replace(item) {
                emit(previous.term, previous.posting)?;
            }
            heads[ordinal] = read_record(&mut readers[ordinal])?;
            if let Some(record) = &heads[ordinal] {
                pending.push(Reverse((record.term.clone(), ordinal)));
            }
        }
        if let Some(previous) = aggregate {
            emit(previous.term, previous.posting)?;
        }
        Ok(())
    }
}

impl Drop for PostingRuns {
    fn drop(&mut self) {
        self.charger
            .retire_directory(std::mem::take(&mut self.directory));
    }
}
