use super::*;
use crate::engine::executor::mem_budget::{ControlledMemoryCategory, ControlledMemoryCharge};

/// Ordered append-only slots with a Fenwick live-count directory. Deletion
/// leaves a hole; compaction at half occupancy bounds retained history. This
/// keeps lookup/removal/incremental seek logarithmic and iteration linear in
/// live entries, while every growing allocation supports try_reserve.
#[derive(Debug)]
struct RepairSlot {
    seq: u64,
    entry: Option<IndexRepairEntry>,
    live_count: usize,
    previous: usize,
    next: usize,
}

const NONE: usize = usize::MAX;

#[cfg(test)]
thread_local! {
    pub(super) static FAIL_RESERVATION_AFTER: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

#[derive(Debug)]
pub(super) struct LargeIndexRepairBucket {
    slots: Vec<RepairSlot>,
    members: hashbrown::HashSet<(u64, RowId), ahash::RandomState>,
    first: usize,
    last: usize,
}

impl LargeIndexRepairBucket {
    fn prefix_count(&self, mut end: usize) -> usize {
        let mut count = 0;
        while end != 0 {
            count += self.slots[end - 1].live_count;
            end &= end - 1;
        }
        count
    }

    fn first_since(&self, seq: u64) -> usize {
        let end = self.slots.partition_point(|slot| slot.seq < seq);
        let rank = self.prefix_count(end);
        if rank == self.members.len() {
            return NONE;
        }
        // Find the slot containing live rank + 1 without scanning holes.
        let mut position = 0;
        let mut remaining = rank;
        let mut step = 1usize << self.slots.len().ilog2();
        while step != 0 {
            let next = position + step;
            if next <= self.slots.len() && self.slots[next - 1].live_count <= remaining {
                remaining -= self.slots[next - 1].live_count;
                position = next;
            }
            step >>= 1;
        }
        position
    }

    fn push_reserved(&mut self, entry: IndexRepairEntry) {
        let position = self.slots.len();
        let end = position + 1;
        let start = end & (end - 1);
        let live_count = 1 + self.prefix_count(position) - self.prefix_count(start);
        self.members.insert((entry.txn_id, entry.row_id));
        self.slots.push(RepairSlot {
            seq: entry.seq,
            entry: Some(entry),
            live_count,
            previous: self.last,
            next: NONE,
        });
        if self.last != NONE {
            self.slots[self.last].next = position;
        } else {
            self.first = position;
        }
        self.last = position;
    }

    fn remove_seq(&mut self, seq: u64) -> Option<IndexRepairEntry> {
        let position = self
            .slots
            .binary_search_by_key(&seq, |slot| slot.seq)
            .ok()?;
        let slot = &mut self.slots[position];
        let entry = slot.entry.take()?;
        let (previous, next) = (slot.previous, slot.next);
        self.members.remove(&(entry.txn_id, entry.row_id));
        if previous == NONE {
            self.first = next;
        } else {
            self.slots[previous].next = next;
        }
        if next == NONE {
            self.last = previous;
        } else {
            self.slots[next].previous = previous;
        }
        let mut end = position + 1;
        while end <= self.slots.len() {
            self.slots[end - 1].live_count -= 1;
            end += end & end.wrapping_neg();
        }
        if self.members.len() * 2 < self.slots.len() {
            self.slots.retain(|slot| slot.entry.is_some());
            let len = self.slots.len();
            for (position, slot) in self.slots.iter_mut().enumerate() {
                let end = position + 1;
                slot.live_count = end & end.wrapping_neg();
                slot.previous = position.checked_sub(1).unwrap_or(NONE);
                slot.next = if end < len { end } else { NONE };
            }
            self.first = if len == 0 { NONE } else { 0 };
            self.last = len.checked_sub(1).unwrap_or(NONE);
        }
        Some(entry)
    }
}

#[derive(Debug)]
enum RepairEntries {
    Small(Vec<IndexRepairEntry>),
    Large(LargeIndexRepairBucket),
}

#[derive(Debug)]
pub(super) struct IndexRepairBucket {
    entries: RepairEntries,
    charge: ControlledMemoryCharge,
}

pub(super) fn memory_error() -> QueryError {
    error(
        crate::error::catalog::ER_OUTOFMEMORY,
        "index visibility repair directory exceeded memory admission",
    )
}

impl Default for IndexRepairBucket {
    fn default() -> Self {
        Self {
            entries: RepairEntries::Small(Vec::new()),
            charge: ControlledMemoryCharge::try_new_recoverable(
                ControlledMemoryCategory::SystemMetadata,
                0,
            )
            .unwrap(),
        }
    }
}

impl IndexRepairBucket {
    const SMALL_LIMIT: usize = 32;

    pub(super) fn len(&self) -> usize {
        match &self.entries {
            RepairEntries::Small(entries) => entries.len(),
            RepairEntries::Large(bucket) => bucket.members.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn contains(&self, writer: u64, row: RowId) -> bool {
        match &self.entries {
            RepairEntries::Small(entries) => entries
                .iter()
                .any(|e| e.txn_id == writer && e.row_id == row),
            RepairEntries::Large(bucket) => bucket.members.contains(&(writer, row)),
        }
    }

    /// Reserve all bucket growth before publishing a row retirement. Capacity
    /// charges stay with their allocations, including holes and hash slack.
    pub(super) fn reserve_one(&mut self) -> Result<(), QueryError> {
        #[cfg(test)]
        if FAIL_RESERVATION_AFTER.with(|remaining| match remaining.get() {
            Some(0) => {
                remaining.set(None);
                true
            }
            Some(count) => {
                remaining.set(Some(count - 1));
                false
            }
            None => false,
        }) {
            return Err(memory_error());
        }
        match &mut self.entries {
            RepairEntries::Small(entries) if entries.len() < Self::SMALL_LIMIT => {
                if entries.len() == entries.capacity() {
                    let capacity = (entries.capacity() * 2).max(4);
                    let bytes =
                        (capacity - entries.capacity()) * std::mem::size_of::<IndexRepairEntry>();
                    self.charge.try_grow_recoverable(bytes)?;
                    if entries.try_reserve_exact(capacity - entries.len()).is_err() {
                        self.charge.shrink(bytes);
                        return Err(memory_error());
                    }
                }
            }
            RepairEntries::Small(entries) => {
                // Reserve a complete replacement while the small vector still
                // owns its charge. Failure leaves the old directory intact.
                let capacity = Self::SMALL_LIMIT * 2;
                let bytes = capacity
                    * (std::mem::size_of::<RepairSlot>()
                        + 2 * (std::mem::size_of::<(u64, RowId)>() + 1));
                let mut charge = ControlledMemoryCharge::try_new_recoverable(
                    ControlledMemoryCategory::SystemMetadata,
                    bytes,
                )?;
                let mut bucket = LargeIndexRepairBucket {
                    slots: Vec::new(),
                    members: hashbrown::HashSet::with_hasher(ahash::RandomState::new()),
                    first: NONE,
                    last: NONE,
                };
                bucket
                    .slots
                    .try_reserve_exact(capacity)
                    .map_err(|_| memory_error())?;
                bucket
                    .members
                    .try_reserve(capacity)
                    .map_err(|_| memory_error())?;
                for entry in entries.drain(..) {
                    bucket.push_reserved(entry);
                }
                self.entries = RepairEntries::Large(bucket);
                std::mem::swap(&mut self.charge, &mut charge);
            }
            RepairEntries::Large(bucket) => {
                // The load factor and power-of-two rounding need at most two
                // raw hash buckets per admitted element (including control bytes).
                let slots = if bucket.slots.len() == bucket.slots.capacity() {
                    bucket.slots.capacity().max(4)
                } else {
                    0
                };
                let members = if bucket.members.len() == bucket.members.capacity() {
                    bucket.members.capacity().max(4)
                } else {
                    0
                };
                let bytes = slots * std::mem::size_of::<RepairSlot>()
                    + members * 2 * (std::mem::size_of::<(u64, RowId)>() + 1);
                self.charge.try_grow_recoverable(bytes)?;
                if bucket.slots.try_reserve_exact(slots).is_err() {
                    self.charge.shrink(bytes);
                    return Err(memory_error());
                }
                if bucket.members.try_reserve(members).is_err() {
                    // Keep only the successfully allocated slot capacity.
                    // Repeated retries must not accumulate phantom hash credit.
                    self.charge
                        .shrink(members * 2 * (std::mem::size_of::<(u64, RowId)>() + 1));
                    return Err(memory_error());
                }
            }
        }
        Ok(())
    }

    pub(super) fn push_reserved(&mut self, entry: IndexRepairEntry) {
        match &mut self.entries {
            RepairEntries::Small(entries) => entries.push(entry),
            RepairEntries::Large(bucket) => bucket.push_reserved(entry),
        }
    }

    pub(super) fn get_seq(&self, seq: u64) -> Option<&IndexRepairEntry> {
        match &self.entries {
            RepairEntries::Small(entries) => entries
                .binary_search_by_key(&seq, |e| e.seq)
                .ok()
                .map(|i| &entries[i]),
            RepairEntries::Large(bucket) => bucket
                .slots
                .binary_search_by_key(&seq, |e| e.seq)
                .ok()
                .and_then(|i| bucket.slots[i].entry.as_ref()),
        }
    }

    pub(super) fn remove_seq(&mut self, seq: u64) -> Option<IndexRepairEntry> {
        let removed = match &mut self.entries {
            RepairEntries::Small(entries) => entries
                .binary_search_by_key(&seq, |e| e.seq)
                .ok()
                .map(|i| entries.remove(i)),
            RepairEntries::Large(bucket) => bucket.remove_seq(seq),
        };
        // Demotion is optional: rollback must remain allocation independent.
        // Keep the old charged capacity if a small replacement cannot fit.
        if let RepairEntries::Large(bucket) = &mut self.entries {
            let len = bucket.members.len();
            if len != 0 && len <= Self::SMALL_LIMIT / 2 {
                if let Some(charge) = ControlledMemoryCharge::try_new_optional(
                    ControlledMemoryCategory::SystemMetadata,
                    len * std::mem::size_of::<IndexRepairEntry>(),
                ) {
                    let mut entries = Vec::new();
                    if entries.try_reserve_exact(len).is_ok() {
                        entries
                            .extend(bucket.slots.iter_mut().filter_map(|slot| slot.entry.take()));
                        self.entries = RepairEntries::Small(entries);
                        self.charge = charge;
                    }
                }
            }
        }
        removed
    }

    pub(super) fn iter(&self) -> IndexRepairBucketIter<'_> {
        match &self.entries {
            RepairEntries::Small(entries) => IndexRepairBucketIter::Small(entries.iter()),
            RepairEntries::Large(bucket) => IndexRepairBucketIter::Large {
                bucket,
                first: bucket.first,
                last: bucket.last,
            },
        }
    }

    pub(super) fn since(&self, seq: u64) -> IndexRepairBucketIter<'_> {
        match &self.entries {
            RepairEntries::Small(entries) => IndexRepairBucketIter::Small(
                entries[entries.partition_point(|entry| entry.seq < seq)..].iter(),
            ),
            RepairEntries::Large(bucket) => IndexRepairBucketIter::Large {
                bucket,
                first: bucket.first_since(seq),
                last: bucket.last,
            },
        }
    }
}

pub(super) enum IndexRepairBucketIter<'a> {
    Small(std::slice::Iter<'a, IndexRepairEntry>),
    Large {
        bucket: &'a LargeIndexRepairBucket,
        first: usize,
        last: usize,
    },
}

impl<'a> Iterator for IndexRepairBucketIter<'a> {
    type Item = &'a IndexRepairEntry;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Small(entries) => entries.next(),
            Self::Large {
                bucket,
                first,
                last,
            } => {
                if *first == NONE {
                    return None;
                }
                let slot = &bucket.slots[*first];
                *first = if *first == *last { NONE } else { slot.next };
                slot.entry.as_ref()
            }
        }
    }
}

impl DoubleEndedIterator for IndexRepairBucketIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Small(entries) => entries.next_back(),
            Self::Large {
                bucket,
                first,
                last,
            } => {
                if *first == NONE {
                    return None;
                }
                let slot = &bucket.slots[*last];
                if *first == *last {
                    *first = NONE;
                } else {
                    *last = slot.previous;
                }
                slot.entry.as_ref()
            }
        }
    }
}

impl<'a> IntoIterator for &'a IndexRepairBucket {
    type Item = &'a IndexRepairEntry;
    type IntoIter = IndexRepairBucketIter<'a>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(seq: u64) -> IndexRepairEntry {
        IndexRepairEntry {
            txn_id: seq + 1,
            row_id: RowId::new(seq as u32, 0),
            seq,
            creator: 0,
        }
    }

    #[test]
    fn repair_directory_matches_ordered_model_across_holes_and_compaction() {
        let mut bucket = IndexRepairBucket::default();
        let mut model = BTreeMap::new();
        let mut random = 19u64;
        for seq in 0..10_000 {
            bucket.reserve_one().unwrap();
            bucket.push_reserved(entry(seq));
            model.insert(seq, entry(seq));
            for _ in 0..3 {
                random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                let removed = random % (seq + 1);
                assert_eq!(
                    bucket.remove_seq(removed).map(|e| e.seq),
                    model.remove(&removed).map(|e| e.seq)
                );
            }
            if seq % 97 == 0 {
                let since = random % (seq + 1);
                let expected = model
                    .range(since..)
                    .map(|(&seq, _)| seq)
                    .collect::<Vec<_>>();
                assert_eq!(
                    bucket.since(since).map(|e| e.seq).collect::<Vec<_>>(),
                    expected
                );
                assert_eq!(
                    bucket.since(since).rev().map(|e| e.seq).collect::<Vec<_>>(),
                    expected.into_iter().rev().collect::<Vec<_>>()
                );
                assert_eq!(bucket.len(), model.len());
                for (&seq, entry) in &model {
                    assert_eq!(bucket.get_seq(seq).unwrap().seq, seq);
                    assert!(bucket.contains(entry.txn_id, entry.row_id));
                }
            }
        }
        for seq in model.keys() {
            bucket.remove_seq(*seq).unwrap();
        }
        assert!(bucket.is_empty());
        assert!(bucket.since(0).next().is_none());
        bucket.reserve_one().unwrap();
        bucket.push_reserved(entry(10_000));
        assert_eq!(
            bucket.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![10_000]
        );
    }

    #[test]
    fn repair_directory_failed_promotion_and_growth_preserve_old_entries() {
        let mut bucket = IndexRepairBucket::default();
        for seq in 0..64 {
            if seq == 32 {
                let before = bucket.charge.bytes();
                let result = crate::engine::executor::mem_budget::with_test_effective_memory_limit(
                    1,
                    || bucket.reserve_one(),
                );
                assert!(result.is_err());
                assert_eq!(bucket.len(), 32);
                assert_eq!(bucket.charge.bytes(), before);
            }
            bucket.reserve_one().unwrap();
            bucket.push_reserved(entry(seq));
        }
        let before = bucket.charge.bytes();
        let result =
            crate::engine::executor::mem_budget::with_test_effective_memory_limit(1, || {
                bucket.reserve_one()
            });
        assert!(result.is_err());
        assert_eq!(bucket.charge.bytes(), before);
        assert_eq!(
            bucket.iter().map(|e| e.seq).collect::<Vec<_>>(),
            (0..64).collect::<Vec<_>>()
        );
    }
}
