//! Ordered range access for a graph property and a bound set of adjacent nodes.
use super::*;
use crate::graph::Operator;
use crate::storage::{IndexRangeCursor, IndexRangeReverseCursor};

enum OrderedCursor {
    Ascending(IndexRangeCursor),
    Descending(IndexRangeReverseCursor),
}

impl GraphStore<'_> {
    pub(in crate::engine::executor::graph) fn indexed_kind(
        &mut self,
        label: &str,
        property: &str,
        unique: bool,
    ) -> Result<Option<IndexType>, QueryError> {
        if self.read_definitions.is_none() {
            self.read_definitions = Some(self.read_index_definitions()?);
        }
        Ok(self
            .read_definitions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|d| {
                d.spec.label == label && d.spec.property == property && (!unique || d.spec.unique)
            })
            .map(|d| d.spec.kind))
    }

    /// Scan in primary sort order. Include the entire boundary tie so that
    /// secondary ORDER BY expressions can use the ordinary projection path.
    pub(in crate::engine::executor::graph) fn ordered_neighbors(
        &mut self,
        label: &str,
        property: &str,
        comparison: Operator,
        cutoff: i64,
        descending: bool,
        edge_label: &str,
        reverse: Direction,
        anchors: &AhHashMap<u64, Vec<(usize, ElementRef)>>,
        limit: usize,
    ) -> Result<Option<Vec<(usize, ElementRef, ElementRef, u64)>>, QueryError> {
        let definitions = self.read_definitions.as_deref().unwrap_or_default();
        let Some(d) = definitions.iter().find(|d| {
            d.spec.label == label && d.spec.property == property && d.spec.kind == IndexType::Int64
        }) else {
            return Ok(None);
        };
        let (index, keys) = if d.spec.unique {
            (NODE_UNIQUE, UNIQUE_KEYS)
        } else {
            (NODE_PROPERTY, PROPERTY_KEYS)
        };
        let bound = |value: i64, inclusive| {
            Some(IndexBound {
                key: IndexKey(smallvec![KeyPart::Bytes(
                    property_index_key(d.element.id, IndexType::Int64, &value.to_be_bytes())
                        .into_bytes()
                )]),
                inclusive,
            })
        };
        let (low, high) = match comparison {
            Operator::Lt | Operator::Le => (
                bound(i64::MIN, true),
                bound(cutoff, comparison == Operator::Le),
            ),
            Operator::Gt | Operator::Ge => (
                bound(cutoff, comparison == Operator::Ge),
                bound(i64::MAX, true),
            ),
            _ => return Ok(None),
        };
        let mut cursor = if descending {
            OrderedCursor::Descending(self.db.range_index_snapshot_reverse_cursor(
                &self.table,
                self.index(index),
                low,
                high,
                self.txn,
            )?)
        } else {
            OrderedCursor::Ascending(self.db.range_index_snapshot_cursor(
                &self.table,
                self.index(index),
                low,
                high,
                self.txn,
            )?)
        };
        let mut matches = Vec::new();
        let mut boundary = None;
        let mut scanned = 0;
        loop {
            crate::engine::cancel::check_cancelled()?;
            let (entries, _) = match &mut cursor {
                OrderedCursor::Ascending(c) => c.next_leaf_chunk(128)?,
                OrderedCursor::Descending(c) => c.next_leaf_chunk(128)?,
            };
            if entries.is_empty() {
                break;
            }
            scanned += entries.len();
            // A sparse anchor set can favor the forward expansion instead.
            if scanned > 8192 && matches.len() < limit {
                return Ok(None);
            }
            let mut nodes = Vec::with_capacity(entries.len());
            let mut reached_boundary = false;
            for (key, row) in entries {
                let Some(KeyPart::Bytes(code)) = key.0.first() else {
                    return Err(invalid("Invalid graph property index key"));
                };
                if boundary.as_ref().is_some_and(|stop| stop != code) {
                    reached_boundary = true;
                    break;
                }
                let Some(values) = self.db.read_row_columns_at(
                    self.table.id,
                    &self.table,
                    row,
                    self.txn,
                    &[ID, keys],
                )?
                else {
                    continue;
                };
                let text =
                    std::str::from_utf8(code).map_err(|_| invalid("Invalid graph property key"))?;
                if key_array_contains(&values[1], text)? {
                    nodes.push((
                        ElementRef {
                            id: uint(&values[0])?,
                            role: NODE,
                            row,
                        },
                        code.clone(),
                    ));
                }
            }
            if nodes.is_empty() && boundary.is_some() && reached_boundary {
                break;
            }
            let ids = nodes.iter().map(|(node, _)| node.id).collect::<Vec<_>>();
            let neighbors =
                self.labeled_adjacency(&ids, reverse, edge_label, AdjacencyBounds::default())?;
            for (node, code) in nodes {
                if boundary.as_ref().is_some_and(|stop| *stop != code) {
                    return Ok(Some(matches));
                }
                for edge in neighbors.get(&node.id).into_iter().flatten() {
                    if let Some(owners) = anchors.get(&edge.node) {
                        self.charge(
                            owners.len()
                                * std::mem::size_of::<(usize, ElementRef, ElementRef, u64)>(),
                        )?;
                        matches.extend(
                            owners
                                .iter()
                                .map(|&(slot, owner)| (slot, owner, node, edge.edge)),
                        );
                    }
                }
                if matches.len() >= limit && boundary.is_none() {
                    boundary = Some(code);
                }
            }
            if reached_boundary {
                break;
            }
        }
        Ok(Some(matches))
    }
}
