//! Optional sparse B-trees on an anchor and a numeric edge property.
//! SQL index maintenance, undo, and the snapshot repair feed apply to these
//! indexes just as they do to other graph indexes.
use super::*;
use crate::graph::Operator;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EdgeRange {
    pub property: String,
    pub direction: RangeDirection,
}

#[derive(Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum RangeDirection {
    In,
    Out,
}

pub(super) fn definition(
    range: &EdgeRange,
    ordinal: usize,
) -> Result<crate::parser::IndexDef, QueryError> {
    if range.property.is_empty() || range.property.len() > MAX_KEY_BYTES {
        return Err(invalid("Invalid graph edge range property name"));
    }
    let (direction, anchor, neighbor) = match range.direction {
        RangeDirection::In => ("in", "g_b", "g_a"),
        RangeDirection::Out => ("out", "g_a", "g_b"),
    };
    let path = format!(
        "$.{}",
        serde_json::to_string(&range.property).map_err(|_| invalid("Invalid JSON path"))?
    );
    let path = path.replace('\\', "\\\\").replace('\'', "''");
    let json = format!("JSON_EXTRACT(g_payload,'{path}')");
    let sql=format!("CREATE TABLE range_layout (g_role TINYINT, g_a BIGINT, g_b BIGINT, g_id BIGINT, g_payload JSON,
        INDEX g_range_{direction}_{ordinal} (g_role,{anchor},(CAST(JSON_UNQUOTE({json}) AS DOUBLE)),{neighbor},g_id)
        WHERE g_role IN (1,2) AND JSON_TYPE({json}) IN ('INTEGER','UNSIGNED INTEGER','DOUBLE','DECIMAL'))");
    let Statement::CreateTable(mut def) =
        parse_statement(&sql).map_err(super::super::super::parse_error_to_query_error)?
    else {
        unreachable!()
    };
    let mut index = def
        .indexes
        .pop()
        .ok_or_else(|| invalid("Missing graph edge range index"))?;
    index.comment = range.property.clone();
    Ok(index)
}

impl GraphStore<'_> {
    /// Bounds are inclusive, including at a rounded floating point boundary.
    /// The GQL evaluator checks the original comparison and property type.
    pub(in crate::engine::executor::graph) fn range_neighbors(
        &mut self,
        anchors: &[u64],
        direction: Direction,
        label: &str,
        field: &str,
        op: Operator,
        cutoff: &Json,
        bounds: AdjacencyBounds,
    ) -> Result<Option<AhHashMap<u64, Vec<LabeledNeighbor>>>, QueryError> {
        let prefix = match direction {
            Direction::In => "g_range_in_",
            Direction::Out => "g_range_out_",
            _ => return Ok(None),
        };
        let Some(threshold) = cutoff.as_f64() else {
            return Ok(None);
        };
        if !threshold.is_finite() || self.txn.historical || crate::storage::lock_waits_nonblocking()
        {
            return Ok(None);
        }
        let Some(name) = self
            .table
            .indexes
            .iter()
            .find(|i| {
                i.name.starts_with(prefix)
                    && i.comment == field
                    && i.state == IndexState::Public
                    && i.visible
                    && self.txn.snapshot_scn >= i.readable_from_scn
            })
            .map(|i| i.name.clone())
        else {
            return Ok(None);
        };
        let Some(code) = self.edge_label_code(label)? else {
            return Ok(Some(ah_hash_map()));
        };
        let mut unique = anchors.to_vec();
        unique.sort_unstable();
        unique.dedup();
        let mut hits = ah_hash_map::<u64, Vec<LabeledNeighbor>>();
        let mut examined = ah_hash_map::<u64, usize>();
        let bound = |anchor, value: Option<f64>| {
            let mut key = IndexKey(smallvec![KeyPart::UInt(DIRECTED), KeyPart::UInt(anchor)]);
            if let Some(value) = value {
                key.0.push(KeyPart::Float64(
                    crate::util::ordered_float::f64_to_order_u64(value),
                ));
            }
            key
        };
        let (min, max) = match op {
            Operator::Gt | Operator::Ge => (Some(threshold.next_down()), None),
            Operator::Lt | Operator::Le => (None, Some(threshold.next_up())),
            _ => return Ok(None),
        };
        let low = unique.iter().map(|&id| bound(id, min)).collect::<Vec<_>>();
        let high = unique.iter().map(|&id| bound(id, max)).collect::<Vec<_>>();
        let heap = self.db.cached_heap_handle(self.table.id)?;
        let mut inspected = 0;
        let mut consume = |entries: &[(IndexKey, RowId)], page| -> Result<(), QueryError> {
            crate::engine::cancel::check_cancelled()?;
            inspected += entries.len();
            if inspected > MAX_EDGES.saturating_sub(self.edges_examined) {
                return Err(invalid("GQL adjacency examination limit exceeded"));
            }
            let mask =
                self.index_visibility_mask(&name, page, entries.iter().map(|(_, rid)| Ok(*rid)))?;
            let mut pending = Vec::with_capacity(entries.len());
            for (i, (key, rid)) in entries.iter().enumerate() {
                let [_, KeyPart::UInt(anchor), _, KeyPart::UInt(node), KeyPart::UInt(edge)] =
                    key.0.as_slice()
                else {
                    return Err(invalid("Invalid graph edge range index key"));
                };
                *examined.entry(*anchor).or_default() += 1;
                if bounds.contains(*node) && mask.as_ref().is_none_or(|v| v[i]) {
                    pending.push((*rid, *anchor, *node, *edge));
                }
            }
            // The key scan is in property order. Visit the heap in physical
            // order, checking both membership and the exact JSON comparison.
            pending.sort_unstable_by_key(|e| e.0);
            let mut ids = pending.iter().map(|e| e.0).collect::<Vec<_>>();
            ids.dedup();
            let values = self.db.read_row_columns_many_with_handle(
                &heap,
                &self.table,
                &ids,
                self.txn,
                &[LABELS, PAYLOAD],
            )?;
            let verified = values
                .into_iter()
                .map(|(rid, cols)| {
                    let present = edge_label_codes(&cols[0])?
                        .try_fold(false, |member, k| k.map(|k| member || k == code))?;
                    let order =
                        super::super::values::compare(&read_property(&cols[1], field)?, cutoff);
                    Ok::<_, QueryError>((
                        rid,
                        present
                            && match op {
                                Operator::Gt => order == Some(Ordering::Greater),
                                Operator::Ge => {
                                    matches!(order, Some(Ordering::Greater | Ordering::Equal))
                                }
                                Operator::Lt => order == Some(Ordering::Less),
                                Operator::Le => {
                                    matches!(order, Some(Ordering::Less | Ordering::Equal))
                                }
                                _ => false,
                            },
                    ))
                })
                .collect::<Result<AhHashMap<_, _>, _>>()?;
            for (row, anchor, node, edge) in pending {
                if verified.get(&row) == Some(&true) {
                    hits.entry(anchor).or_default().push(LabeledNeighbor {
                        edge,
                        role: DIRECTED,
                        node,
                        row,
                    });
                }
            }
            Ok(())
        };
        if let Some((entries, page)) = self.db.lookup_ranges_prefetched(
            &self.table,
            self.index(&name),
            &low,
            &high,
            self.txn,
            65536,
        )? {
            for block in entries.chunks(256) {
                consume(block, page)?;
            }
        } else {
            for (low, high) in low.into_iter().zip(high) {
                let mut cursor = self.db.range_index_snapshot_cursor(
                    &self.table,
                    self.index(&name),
                    Some(IndexBound {
                        key: low,
                        inclusive: true,
                    }),
                    Some(IndexBound {
                        key: high,
                        inclusive: true,
                    }),
                    self.txn,
                )?;
                loop {
                    let (entries, page) = cursor.next_leaf_chunk(256)?;
                    if entries.is_empty() {
                        break;
                    }
                    consume(&entries, page)?;
                }
            }
        }
        for edges in hits.values_mut() {
            edges.sort_unstable_by_key(|e| (e.node, e.edge));
        }
        let total = anchors
            .iter()
            .map(|id| examined.get(id).copied().unwrap_or(0))
            .sum::<usize>();
        self.add_worker_edges(total)?;
        self.charge(total * std::mem::size_of::<LabeledNeighbor>())?;
        if let Some(c) = &self.profile.counters {
            c.edge_candidates
                .fetch_add(total as u64, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(Some(hits))
    }
}
