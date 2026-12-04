use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{error, DmlRowRef, IndexKey, KeyPart, RowId};
use crate::types::QueryError;

/// Allocated from the durable object-ID sequence before a leaf can contribute
/// entries to a global index. It identifies the binding, including on exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct GlobalIndexMemberId(pub(crate) u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct GlobalIndexMember {
    pub(crate) storage_id: u64,
    pub(crate) heap_generation: u64,
}

/// The table's live bindings. Each catalog snapshot owns its own map, so a
/// cursor pinned before publication can continue validating the old bindings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct GlobalIndexMembers {
    active: BTreeMap<GlobalIndexMemberId, GlobalIndexMember>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    exchanged: BTreeMap<u64, GlobalIndexMemberId>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    retired: std::collections::BTreeSet<GlobalIndexMemberId>,
}

impl GlobalIndexMembers {
    pub(crate) fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(crate) fn retired_count(&self) -> usize {
        self.retired.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.active.is_empty()
    }

    pub(crate) fn from_leaves(leaves: impl IntoIterator<Item = (u64, u64)>) -> Self {
        Self {
            active: leaves
                .into_iter()
                .map(|(storage_id, heap_generation)| {
                    (
                        GlobalIndexMemberId(storage_id),
                        GlobalIndexMember {
                            storage_id,
                            heap_generation,
                        },
                    )
                })
                .collect(),
            retired: Default::default(),
            exchanged: BTreeMap::new(),
        }
    }

    pub(crate) fn add_empty_leaves(&mut self, leaves: impl IntoIterator<Item = (u64, u64)>) {
        self.active.extend(Self::from_leaves(leaves).active);
    }

    pub(crate) fn add_member(
        &mut self,
        id: GlobalIndexMemberId,
        storage_id: u64,
        heap_generation: u64,
    ) {
        debug_assert!(!self.active.contains_key(&id) && !self.retired.contains(&id));
        self.active.insert(
            id,
            GlobalIndexMember {
                storage_id,
                heap_generation,
            },
        );
        if id.0 != storage_id {
            self.exchanged.insert(storage_id, id);
        }
    }

    pub(crate) fn retire_leaves(&mut self, storage_ids: &[u64]) {
        for &storage_id in storage_ids {
            if let Some(member) = self.id_for_storage(storage_id) {
                self.active.remove(&member);
                self.exchanged.remove(&storage_id);
                self.retired.insert(member);
            }
        }
    }

    pub(crate) fn member(&self, id: GlobalIndexMemberId) -> Option<GlobalIndexMember> {
        self.active.get(&id).copied()
    }

    pub(crate) fn is_retired(&self, id: GlobalIndexMemberId) -> bool {
        self.retired.contains(&id)
    }

    pub(crate) fn id_for_storage(&self, storage_id: u64) -> Option<GlobalIndexMemberId> {
        let id = GlobalIndexMemberId(storage_id);
        if self
            .member(id)
            .is_some_and(|binding| binding.storage_id == storage_id)
        {
            return Some(id);
        }
        if let Some(id) = self.exchanged.get(&storage_id) {
            return Some(*id);
        }
        self.active
            .iter()
            .find_map(|(&id, binding)| (binding.storage_id == storage_id).then_some(id))
    }

    pub(crate) fn validate(
        &self,
        storage_ids: &[u64],
        heap_generation: u64,
    ) -> Result<(), QueryError> {
        if self.active.len() != storage_ids.len() {
            return Err(invalid_members());
        }
        if self.exchanged.iter().any(|(&storage_id, &id)| {
            storage_id == id.0
                || self
                    .member(id)
                    .is_none_or(|binding| binding.storage_id != storage_id)
        }) {
            return Err(invalid_members());
        }
        let mut remaining: std::collections::BTreeSet<_> = storage_ids.iter().copied().collect();
        for (id, member) in &self.active {
            if id.0 == 0
                || member.heap_generation != heap_generation
                || self.retired.contains(id)
                || !remaining.remove(&member.storage_id)
            {
                return Err(invalid_members());
            }
        }
        Ok(())
    }
}

/// File generations belong to the logical index and advance independently of
/// the heap generations referenced by its members.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GlobalIndexMeta {
    pub(crate) file_generation: u64,
    /// Retain the file namespace when a recycle-bin operation assigns a
    /// different catalog object identity without moving its index files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) file_owner: Option<u64>,
}

impl GlobalIndexMeta {
    pub(crate) fn owner(self, table_object_id: u64) -> u64 {
        self.file_owner.unwrap_or(table_object_id)
    }

    pub(crate) fn validate(self, index_type: &str) -> Result<(), QueryError> {
        if self.file_generation == 0
            || self.file_owner == Some(0)
            || !index_type.eq_ignore_ascii_case("BTREE")
        {
            return Err(error(
                crate::error::catalog::ER_GET_ERRNO,
                "invalid global index definition",
            ));
        }
        Ok(())
    }
}

/// Store the member discriminator after every declared key and INCLUDE part.
/// Existing B-tree page and WAL codecs preserve the unsigned part and use the
/// local slot as the final tie-breaker. SQL bounds compare the logical prefix.
pub(crate) fn global_index_key(mut key: IndexKey, member: GlobalIndexMemberId) -> IndexKey {
    debug_assert_ne!(member.0, 0);
    key.0.push(KeyPart::UInt(member.0));
    key
}

pub(crate) fn split_global_index_key(
    mut stored: IndexKey,
    key_parts: usize,
) -> Result<(IndexKey, GlobalIndexMemberId), QueryError> {
    if stored.0.len() == key_parts + 1 {
        if let Some(KeyPart::UInt(member)) = stored.0.pop() {
            if member != 0 {
                return Ok((stored, GlobalIndexMemberId(member)));
            }
        }
    }
    Err(error(
        crate::error::catalog::ER_GET_ERRNO,
        "invalid global index entry locator",
    ))
}

pub(crate) fn resolve_global_index_row(
    members: &GlobalIndexMembers,
    member: GlobalIndexMemberId,
    row_id: RowId,
) -> Option<DmlRowRef> {
    members.member(member).map(|binding| DmlRowRef {
        storage_id: binding.storage_id,
        row_id,
    })
}

fn invalid_members() -> QueryError {
    error(
        crate::error::catalog::ER_GET_ERRNO,
        "invalid global index partition bindings",
    )
}
