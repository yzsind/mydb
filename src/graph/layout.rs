//! Logical columns and the persisted compact heap layouts of a property graph.

pub(crate) const NODE: u64 = 0;
pub(crate) const DIRECTED: u64 = 1;
pub(crate) const UNDIRECTED: u64 = 2;
pub(crate) const NODE_LABEL: u64 = 3;
pub(crate) const EDGE_LABEL: u64 = 4;
pub(crate) const INDEX: u64 = 5;
pub(crate) const DEFINITION: u64 = 7;
pub(crate) const FRAGMENT: u64 = 8;
pub(crate) const PROPERTY_ENTRY: u64 = 9;
pub(crate) const PROJECTION_DELTA: u64 = 10;

pub(crate) const ID: usize = 0;
pub(crate) const ROLE: usize = 1;
pub(crate) const A: usize = 2;
pub(crate) const B: usize = 3;
pub(crate) const TOKEN: usize = 4;
pub(crate) const PAYLOAD: usize = 5;
pub(crate) const LABELS: usize = 6;
pub(crate) const UNIQUE_KEYS: usize = 7;
pub(crate) const PROPERTY_KEYS: usize = 8;

// Each role has a pair of stable layout IDs, starting with the u32-ID
// variant. Role 6 was retired and keeps its reserved position.
pub(crate) const HEAP_LAYOUT_BASE: u32 = 32;
pub(crate) const HEAP_COLUMNS: [&[usize]; 11] = [
    &[ID, ROLE, PAYLOAD],
    &[ID, ROLE, A, B, PAYLOAD, LABELS],
    &[ID, ROLE, A, B, PAYLOAD, LABELS],
    &[ID, ROLE, A, TOKEN],
    &[ID, ROLE, TOKEN],
    &[ID, ROLE, TOKEN, PAYLOAD],
    &[],
    &[ID, ROLE, TOKEN, PAYLOAD],
    &[ID, ROLE, A, B, PAYLOAD],
    &[ID, ROLE, A, B, TOKEN, PAYLOAD],
    &[ID, ROLE, A, B, PAYLOAD],
];

pub(crate) fn uses_compact_heap(table: &crate::storage::TableSchema) -> bool {
    const NAMES: [&str; 9] = [
        "g_id",
        "g_role",
        "g_a",
        "g_b",
        "g_token",
        "g_payload",
        "g_label_ids",
        "g_unique_keys",
        "g_property_keys",
    ];
    super::is_storage_table(&table.name)
        && table.columns.len() == NAMES.len()
        && table
            .columns
            .iter()
            .zip(NAMES)
            .all(|(column, name)| column.name == name)
}
