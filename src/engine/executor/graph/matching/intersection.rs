//! Join the last two steps at the middle node when the end is already bound.
use super::*;
use crate::graph::Direction;
use crate::util::fast_hash::ah_hash_set;

pub(super) fn bound_tail<'p>(
    store: &mut GraphStore<'_>,
    atoms: &[Expr],
    starts: &[(u64, Bindings<'p>)],
    first: &'p Step,
    last: &'p Step,
) -> Result<Option<Vec<(u64, Bindings<'p>)>>, QueryError> {
    let Some(end) = last.node.variable.as_ref() else {
        return Ok(None);
    };
    let ([left_label], [right_label]) = (first.edge.labels.as_slice(), last.edge.labels.as_slice())
    else {
        return Ok(None);
    };
    if starts.len() < 16
        || !store.has_labeled_adjacency()
        || [first, last].iter().any(|s| {
            s.quantified
                || s.edge.variable.is_some()
                || s.edge.predicate.is_some()
                || !s.edge.properties.is_empty()
        })
        || !last.node.labels.is_empty()
        || !last.node.properties.is_empty()
        || last.node.predicate.is_some()
        || !first.node.properties.is_empty()
        || first.node.predicate.is_some()
    {
        return Ok(None);
    }
    let reverse = match last.direction {
        Direction::In => Direction::Out,
        Direction::Out => Direction::In,
        _ => return Ok(None),
    };
    let mut targets = ah_hash_set();
    for (_, row) in starts {
        let Some(Bound::Element(b)) = row.get(end) else {
            return Ok(None);
        };
        if !b.node() {
            return Ok(None);
        }
        targets.insert(b.id);
    }
    if targets.len() > 128 || targets.len() > starts.len() / 4 {
        return Ok(None);
    }
    let Some(edges) = store.bounded_edges(
        &targets.into_iter().collect::<Vec<_>>(),
        reverse,
        right_label,
        starts.len().clamp(4096, 65536),
    )?
    else {
        return Ok(None);
    };
    let mut rows = Vec::new();
    let mut right = crate::util::fast_hash::ah_hash_map::<_, usize>();
    for (end, middle, _) in edges {
        *right.entry((end, middle)).or_default() += 1;
    }
    if right.is_empty() {
        return Ok(Some(rows));
    }
    for batch in starts.chunks(adjacency_batch_size(store.txn)) {
        let ids = batch.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let neighbors = store.labeled_adjacency(
            &ids,
            first.direction,
            left_label,
            AdjacencyBounds::default(),
        )?;
        for (id, row) in batch {
            let Some(Bound::Element(b)) = row.get(end) else {
                unreachable!()
            };
            for edge in neighbors.get(id).into_iter().flatten() {
                let Some(&n) = right.get(&(b.id, edge.node)) else {
                    continue;
                };
                let Some(node) = store.lookup_reached_node(edge.node)? else {
                    continue;
                };
                if let Some(hit) = match_element(store, atoms, row, &first.node, node)? {
                    for _ in 0..n {
                        reserve_binding(store, &hit)?;
                        rows.push((b.id, hit.as_ref().clone()));
                    }
                }
            }
        }
    }
    Ok(Some(rows))
}
