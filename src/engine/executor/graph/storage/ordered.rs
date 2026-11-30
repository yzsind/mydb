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
        // With few anchors, successive ordered candidates rarely match. Build
        // the endpoint-to-anchor multimap once if the complete fanout fits.
        let forward = if anchors.len() <= 512 {
            let direction = match reverse {
                Direction::In => Direction::Out,
                Direction::Out => Direction::In,
                _ => return Ok(None),
            };
            let ids = anchors.keys().copied().collect::<Vec<_>>();
            self.bounded_edges(&ids, direction, edge_label, 98304)?
                .map(|edges| {
                    let mut grouped = ah_hash_map::<u64, SmallVec<[(u64, u64); 1]>>();
                    for (anchor, node, edge) in edges {
                        grouped.entry(node).or_default().push((anchor, edge));
                    }
                    grouped
                })
        } else {
            None
        };
        if forward.as_ref().is_some_and(|f| f.is_empty()) {
            return Ok(Some(Vec::new()));
        }
        let mut matches = Vec::new();
        let mut boundary = None;
        let mut scanned = 0;
        loop {
            crate::engine::cancel::check_cancelled()?;
            let (entries, page_bound) = match &mut cursor {
                OrderedCursor::Ascending(c) => c.next_leaf_chunk(128)?,
                OrderedCursor::Descending(c) => c.next_leaf_chunk(128)?,
            };
            if entries.is_empty() {
                break;
            }
            scanned += entries.len();
            // A sparse anchor set can favor the forward expansion instead.
            let cap = if forward.is_some() { 131072 } else { 8192 };
            if scanned > cap && matches.len() < limit {
                return Ok(None);
            }
            // Non-unique property keys end in the immutable node ID. An
            // all-visible page can supply the complete node reference.
            let covering = index == NODE_PROPERTY
                && !self.db.has_pending_index_repairs_for(self.table.id, index)
                && self.db.index_page_all_visible(page_bound, self.txn);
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
                if covering {
                    let Some(KeyPart::UInt(id)) = key.0.get(1) else {
                        return Err(invalid("Invalid graph property index suffix"));
                    };
                    nodes.push((
                        ElementRef {
                            id: *id,
                            role: NODE,
                            row,
                        },
                        code.clone(),
                    ));
                    continue;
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
            let neighbors = if forward.is_none() {
                self.labeled_adjacency(&ids, reverse, edge_label, AdjacencyBounds::default())?
            } else {
                ah_hash_map()
            };
            for (node, code) in nodes {
                if boundary.as_ref().is_some_and(|stop| *stop != code) {
                    return Ok(Some(matches));
                }
                let mut append = |anchor, edge| -> Result<(), QueryError> {
                    if let Some(owners) = anchors.get(&anchor) {
                        self.charge(
                            owners.len()
                                * std::mem::size_of::<(usize, ElementRef, ElementRef, u64)>(),
                        )?;
                        matches.extend(
                            owners
                                .iter()
                                .map(|&(slot, owner)| (slot, owner, node, edge)),
                        );
                    }
                    Ok(())
                };
                if let Some(grouped) = &forward {
                    for &(anchor, edge) in grouped.get(&node.id).into_iter().flatten() {
                        append(anchor, edge)?;
                    }
                } else {
                    for edge in neighbors.get(&node.id).into_iter().flatten() {
                        append(edge.node, edge.edge)?;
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
