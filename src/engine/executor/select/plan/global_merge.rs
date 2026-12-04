use super::*;
use crate::engine::executor::mem_budget::{current_budget, ScopedCharge};
use crate::engine::executor::spill_quota::{TrackedSpillReader, TrackedSpillWriter};
use crate::planner::{IndexAccessKind, IndexMergeLeaf, IndexMergeNode};
use crate::storage::DmlRowRef;
use std::io::{Read, Write};
use std::path::Path;

pub(super) fn read_global_index_merge(
    db: &Arc<Database>,
    txn: TxnView,
    table: &PlanTable,
    root: &IndexMergeNode,
    filter: Option<&Expr>,
    projection: Option<&[usize]>,
) -> Result<Vec<PlanRow>, QueryError> {
    let members = global_scan_members(table, filter).unwrap_or_else(|| table.schema.storage_ids());
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let mut merge = GlobalIndexMerge {
        db,
        txn,
        table: &table.schema,
        members: &members,
        candidates: 0,
        duplicates: 0,
    };
    let mut ids = merge.collect(root)?.into_reader()?;
    super::super::analyze_stats::add_index_merge_work(
        root.leaf_count() as u64,
        merge.candidates,
        merge.duplicates,
    );
    let mut result = Vec::new();
    let mut eval = EvalQueryContext::default();
    let mut window = Vec::with_capacity(256);
    while ids.read_window(&mut window)? {
        crate::engine::cancel::check_cancelled()?;
        for group in window.chunk_by(|a, b| a.storage_id == b.storage_id) {
            let heap = db.cached_heap_handle(group[0].storage_id)?;
            let row_ids: Vec<_> = group.iter().map(|reference| reference.row_id).collect();
            for row in db.read_rows_many_with_handle(&heap, &table.schema, &row_ids, txn)? {
                if let Some(row) =
                    global_scan_plan_row(db, txn, table, row.values, filter, projection, &mut eval)?
                {
                    result.push(row);
                }
            }
        }
    }
    Ok(result)
}

struct ResidentRowRefs {
    values: Vec<DmlRowRef>,
    charge: ScopedCharge,
}

impl ResidentRowRefs {
    fn new(capacity: usize) -> Result<Self, QueryError> {
        let mut charge = ScopedCharge::new(0);
        charge.add(capacity * std::mem::size_of::<DmlRowRef>())?;
        let mut values = Vec::new();
        values.try_reserve_exact(capacity).map_err(|error| {
            crate::engine::executor::mem_budget::allocation_error(format!(
                "index merge addresses: {error}"
            ))
        })?;
        Ok(Self { values, charge })
    }

    fn dedup(&mut self) -> u64 {
        let before = self.values.len();
        self.values.sort_unstable();
        self.values.dedup();
        (before - self.values.len()) as u64
    }
}

const ROW_REF_RUN_FILE: &str = "rowrefs.bin";
const ROW_REF_BUFFER: usize = 32 * 1024;

struct SpilledRowRefs {
    dir: SpillTmpDir,
    rows: usize,
}

struct RowRefWriter {
    writer: TrackedSpillWriter,
    file: SpilledRowRefs,
}

enum MergeOutput {
    Resident(ResidentRowRefs),
    Spill(RowRefWriter),
}

impl RowRefWriter {
    fn new(data_dir: &Path) -> Result<Self, QueryError> {
        let dir = SpillTmpDir::create_kind(data_dir, "indexmerge")?;
        let writer = TrackedSpillWriter::create_new(
            &dir.path().join(ROW_REF_RUN_FILE),
            dir.charger(),
            ROW_REF_BUFFER,
        )?;
        Ok(Self {
            writer,
            file: SpilledRowRefs { dir, rows: 0 },
        })
    }

    fn push(&mut self, row: DmlRowRef) -> Result<(), QueryError> {
        let mut bytes = [0; 14];
        bytes[..8].copy_from_slice(&row.storage_id.to_le_bytes());
        bytes[8..12].copy_from_slice(&row.row_id.page_id.to_le_bytes());
        bytes[12..].copy_from_slice(&row.row_id.slot_id.to_le_bytes());
        self.writer.write_all(&bytes).map_err(io_err)?;
        self.file.rows += 1;
        Ok(())
    }

    fn finish(self) -> Result<RowRefs, QueryError> {
        self.writer.finish()?;
        Ok(RowRefs::Spilled(self.file))
    }
}

enum RowRefs {
    Resident(ResidentRowRefs),
    Spilled(SpilledRowRefs),
}

enum RowRefReader {
    Resident {
        rows: std::vec::IntoIter<DmlRowRef>,
        _charge: ScopedCharge,
    },
    Spilled {
        reader: TrackedSpillReader,
        file: SpilledRowRefs,
    },
}

impl RowRefReader {
    fn next(&mut self) -> Result<Option<DmlRowRef>, QueryError> {
        match self {
            Self::Resident { rows, .. } => Ok(rows.next()),
            Self::Spilled { reader, file } => {
                if file.rows == 0 {
                    return Ok(None);
                }
                let mut bytes = [0; 14];
                reader.read_exact(&mut bytes).map_err(io_err)?;
                file.rows -= 1;
                Ok(Some(DmlRowRef {
                    storage_id: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
                    row_id: RowId {
                        page_id: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
                        slot_id: u16::from_le_bytes(bytes[12..].try_into().unwrap()),
                    },
                }))
            }
        }
    }

    fn read_window(&mut self, rows: &mut Vec<DmlRowRef>) -> Result<bool, QueryError> {
        rows.clear();
        for _ in 0..256 {
            let Some(row) = self.next()? else { break };
            rows.push(row);
        }
        Ok(!rows.is_empty())
    }
}

impl RowRefs {
    fn len(&self) -> usize {
        match self {
            Self::Resident(resident) => resident.values.len(),
            Self::Spilled(file) => file.rows,
        }
    }

    fn into_reader(self) -> Result<RowRefReader, QueryError> {
        Ok(match self {
            Self::Resident(resident) => RowRefReader::Resident {
                rows: resident.values.into_iter(),
                _charge: resident.charge,
            },
            Self::Spilled(file) => {
                let reader = TrackedSpillReader::open(
                    &file.dir.path().join(ROW_REF_RUN_FILE),
                    file.dir.charger(),
                    ROW_REF_BUFFER,
                )?;
                RowRefReader::Spilled { reader, file }
            }
        })
    }

    fn merge(
        self,
        other: Self,
        union: bool,
        data_dir: &Path,
        duplicates: &mut u64,
    ) -> Result<Self, QueryError> {
        use std::cmp::Ordering;

        let bound = if union {
            self.len().saturating_add(other.len())
        } else {
            self.len().min(other.len())
        };
        let resident = (bound <= row_ref_run_capacity())
            .then(|| ResidentRowRefs::new(bound).ok())
            .flatten();
        let mut result = match resident {
            Some(resident) => MergeOutput::Resident(resident),
            None => MergeOutput::Spill(RowRefWriter::new(data_dir)?),
        };
        let mut left = self.into_reader()?;
        let mut right = other.into_reader()?;
        let (mut a, mut b) = (left.next()?, right.next()?);
        let mut steps = 0;
        loop {
            steps += 1;
            if steps % 256 == 0 {
                crate::engine::cancel::check_cancelled()?;
            }
            let row = match (a, b) {
                (Some(x), Some(y)) => match x.cmp(&y) {
                    Ordering::Equal => {
                        a = left.next()?;
                        b = right.next()?;
                        *duplicates += u64::from(union);
                        x
                    }
                    Ordering::Less => {
                        a = left.next()?;
                        if !union {
                            continue;
                        }
                        x
                    }
                    Ordering::Greater => {
                        b = right.next()?;
                        if !union {
                            continue;
                        }
                        y
                    }
                },
                (Some(x), None) if union => {
                    a = left.next()?;
                    x
                }
                (None, Some(y)) if union => {
                    b = right.next()?;
                    y
                }
                _ => break,
            };
            match &mut result {
                MergeOutput::Resident(resident) => resident.values.push(row),
                MergeOutput::Spill(writer) => writer.push(row)?,
            }
        }
        match result {
            MergeOutput::Resident(resident) => Ok(Self::Resident(resident)),
            MergeOutput::Spill(writer) => writer.finish(),
        }
    }
}

fn row_ref_run_capacity() -> usize {
    current_budget().map_or(65536, |budget| {
        (budget.remaining() / (4 * std::mem::size_of::<DmlRowRef>())).clamp(1, 65536)
    })
}

struct RowRefRuns<'a> {
    data_dir: &'a Path,
    buffer: ResidentRowRefs,
    runs: Vec<Option<RowRefs>>,
    max_capacity: usize,
    duplicates: u64,
    candidates: u64,
}

impl<'a> RowRefRuns<'a> {
    fn new(data_dir: &'a Path) -> Result<Self, QueryError> {
        let max_capacity = row_ref_run_capacity();
        Ok(Self {
            data_dir,
            buffer: ResidentRowRefs::new(max_capacity.min(64))?,
            runs: Vec::new(),
            max_capacity,
            duplicates: 0,
            candidates: 0,
        })
    }

    fn extend(&mut self, rows: impl IntoIterator<Item = DmlRowRef>) -> Result<(), QueryError> {
        for row in rows {
            if self.buffer.values.len() == self.buffer.values.capacity() {
                let capacity = self.buffer.values.capacity();
                let target = capacity.saturating_mul(2).min(self.max_capacity);
                if capacity < target {
                    if let Ok(mut larger) = ResidentRowRefs::new(target) {
                        larger.values.append(&mut self.buffer.values);
                        self.buffer = larger;
                    } else {
                        self.flush()?;
                    }
                } else {
                    self.flush()?;
                }
            }
            self.candidates += 1;
            self.buffer.values.push(row);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), QueryError> {
        crate::engine::cancel::check_cancelled()?;
        self.duplicates += self.buffer.dedup();
        let mut writer = RowRefWriter::new(self.data_dir)?;
        for row in self.buffer.values.drain(..) {
            writer.push(row)?;
        }
        let mut next = writer.finish()?;
        for run in &mut self.runs {
            let Some(previous) = run.take() else {
                *run = Some(next);
                return Ok(());
            };
            next = previous.merge(next, true, self.data_dir, &mut self.duplicates)?;
        }
        self.runs.push(Some(next));
        Ok(())
    }

    fn finish(mut self, candidates: &mut u64, duplicates: &mut u64) -> Result<RowRefs, QueryError> {
        self.duplicates += self.buffer.dedup();
        let mut out = RowRefs::Resident(self.buffer);
        for run in self.runs.into_iter().flatten() {
            out = out.merge(run, true, self.data_dir, &mut self.duplicates)?;
        }
        *candidates += self.candidates;
        *duplicates += self.duplicates;
        Ok(out)
    }
}

struct GlobalIndexMerge<'a> {
    db: &'a Arc<Database>,
    txn: TxnView,
    table: &'a TableSchema,
    members: &'a [u64],
    candidates: u64,
    duplicates: u64,
}

impl GlobalIndexMerge<'_> {
    fn collect(&mut self, node: &IndexMergeNode) -> Result<RowRefs, QueryError> {
        crate::engine::cancel::check_cancelled()?;
        match node {
            IndexMergeNode::Leaf(leaf) => {
                let mut out = RowRefRuns::new(self.db.data_dir())?;
                if leaf.index.is_global() {
                    self.collect_global_leaf(leaf, &mut out)?;
                } else {
                    for &storage_id in self.members {
                        let refs =
                            crate::engine::executor::partition_router::with_pruned_partitions(
                                vec![storage_id],
                                || self.collect_local_leaf(leaf),
                            )?;
                        out.extend(
                            refs.into_iter()
                                .map(|row_id| DmlRowRef { storage_id, row_id }),
                        )?;
                    }
                }
                out.finish(&mut self.candidates, &mut self.duplicates)
            }
            IndexMergeNode::Union { children, .. } | IndexMergeNode::Intersection { children } => {
                let union = matches!(node, IndexMergeNode::Union { .. });
                let Some((first, rest)) = children.split_first() else {
                    return Ok(RowRefs::Resident(ResidentRowRefs::new(0)?));
                };
                let mut out = self.collect(first)?;
                for child in rest {
                    if !union && out.len() == 0 {
                        break;
                    }
                    out = out.merge(
                        self.collect(child)?,
                        union,
                        self.db.data_dir(),
                        &mut self.duplicates,
                    )?;
                }
                Ok(out)
            }
        }
    }

    fn collect_local_leaf(&self, leaf: &IndexMergeLeaf) -> Result<Vec<RowId>, QueryError> {
        let index = &leaf.index;
        match &leaf.access {
            IndexAccessKind::Lookup { key, exact: true } => {
                self.db
                    .lookup_index_visible(self.table, index, key.clone(), self.txn)
            }
            IndexAccessKind::Lookup { key, exact: false } => {
                self.db
                    .prefix_index_visible(self.table, index, key.clone(), self.txn)
            }
            IndexAccessKind::MultiLookup { keys, exact } => {
                execute_index_multi_lookup_ids(self.db, self.txn, self.table, index, keys, *exact)
            }
            IndexAccessKind::Range { low, high } => self.db.range_index_bounds_visible(
                self.table,
                index,
                low.clone(),
                high.clone(),
                self.txn,
            ),
        }
    }

    fn collect_global_leaf(
        &self,
        leaf: &IndexMergeLeaf,
        out: &mut RowRefRuns<'_>,
    ) -> Result<(), QueryError> {
        self.db
            .check_index_read_view(self.table, &leaf.index, self.txn)?;
        let mut scan = |low, high| -> Result<(), QueryError> {
            let mut cursor =
                AnyRangeCursor::open(self.db, self.txn, self.table, &leaf.index, low, high, false)?;
            while !cursor.is_finished() {
                crate::engine::cancel::check_cancelled()?;
                let entries = cursor.next_chunk(256)?;
                let rows = self.db.read_global_index_chunk(
                    self.table,
                    &leaf.index,
                    self.txn,
                    entries,
                    Some(self.members),
                )?;
                out.extend(rows.into_iter().map(|row| row.row_ref))?;
            }
            Ok(())
        };
        let mut scan_point = |key: &IndexKey| {
            let bound = IndexBound {
                key: key.clone(),
                inclusive: true,
            };
            scan(Some(bound.clone()), Some(bound))
        };
        match &leaf.access {
            IndexAccessKind::Lookup { key, .. } => scan_point(key),
            IndexAccessKind::MultiLookup { keys, .. } => {
                for key in keys {
                    scan_point(key)?;
                }
                Ok(())
            }
            IndexAccessKind::Range { low, high } => scan(low.clone(), high.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_index_merge_spill_retains_full_row_addresses() {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let mut runs = RowRefRuns::new(dir.path()).unwrap();
        runs.max_capacity = 4;
        runs.buffer = ResidentRowRefs::new(4).unwrap();
        let reference = |storage_id, slot_id| DmlRowRef {
            storage_id,
            row_id: RowId {
                page_id: 0,
                slot_id,
            },
        };
        runs.extend([reference(12, 2), reference(12, 1), reference(12, 1)])
            .unwrap();
        runs.flush().unwrap();
        assert!(matches!(runs.runs[0], Some(RowRefs::Spilled(_))));
        for member in (1..12).rev() {
            runs.extend([
                reference(member, 2),
                reference(member, 1),
                reference(member, 1),
            ])
            .unwrap();
        }
        let (mut candidates, mut duplicates) = (0, 0);
        let stored = runs.finish(&mut candidates, &mut duplicates).unwrap();
        assert_eq!((candidates, duplicates), (36, 12));
        let mut other = ResidentRowRefs::new(3).unwrap();
        other
            .values
            .extend([reference(2, 1), reference(9, 2), reference(99, 1)]);
        let intersection = stored
            .merge(RowRefs::Resident(other), false, dir.path(), &mut duplicates)
            .unwrap();
        let mut reader = intersection.into_reader().unwrap();
        assert_eq!(reader.next().unwrap(), Some(reference(2, 1)));
        assert_eq!(reader.next().unwrap(), Some(reference(9, 2)));
        assert_eq!(reader.next().unwrap(), None);
    }
}
