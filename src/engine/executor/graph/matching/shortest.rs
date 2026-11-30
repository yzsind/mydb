//! Meet two breadth-first frontiers when both path endpoints are bound.
use super::*;
use crate::graph::Direction;
use crate::util::fast_hash::{ah_hash_map, AhHashMap};

type Parents = AhHashMap<u64, (u64, ElementRef)>;

pub(super) fn bound_path(
    store: &mut GraphStore<'_>,
    pattern: &Pattern,
    row: &Bindings<'_>,
    start: ElementRef,
) -> Result<Option<Option<Path>>, QueryError> {
    let [step] = pattern.steps.as_slice() else {
        return Ok(None);
    };
    let [label] = step.edge.labels.as_slice() else {
        return Ok(None);
    };
    let Some(Bound::Element(target)) = step.node.variable.as_deref().and_then(|name| row.get(name))
    else {
        return Ok(None);
    };
    if !target.node()
        || !pattern.shortest
        || pattern.mode != PathMode::Walk
        || !step.quantified
        || step.lower > 1
        || step.edge.variable.is_some()
        || !step.edge.properties.is_empty()
        || step.edge.predicate.is_some()
        || !step.node.labels.is_empty()
        || !step.node.properties.is_empty()
        || step.node.predicate.is_some()
        || !store.has_labeled_adjacency()
    {
        return Ok(None);
    }
    if start.id == target.id {
        return Ok((step.lower == 0).then_some(Some(Path {
            nodes: vec![start.id],
            edges: vec![],
        })));
    }
    let backward = match step.direction {
        Direction::In => Direction::Out,
        Direction::Out => Direction::In,
        other => other,
    };
    let mut left = vec![start.id];
    let mut right = vec![target.id];
    let mut from_left = ah_hash_map();
    let mut from_right = ah_hash_map();
    for _ in 0..step.upper {
        if left.is_empty() || right.is_empty() {
            break;
        }
        let (frontier, seen, other, root, end, direction) = if left.len() <= right.len() {
            (
                &mut left,
                &mut from_left,
                &from_right,
                start.id,
                target.id,
                step.direction,
            )
        } else {
            (
                &mut right,
                &mut from_right,
                &from_left,
                target.id,
                start.id,
                backward,
            )
        };
        let mut next = Vec::new();
        let mut meet = None;
        let width = if other.len() >= 32 { 8 } else { 128 };
        'search: for batch in frontier.chunks(width) {
            crate::engine::cancel::check_cancelled()?;
            let adjacent =
                store.labeled_adjacency(batch, direction, label, AdjacencyBounds::default())?;
            for &anchor in batch {
                for edge in adjacent.get(&anchor).into_iter().flatten() {
                    if edge.node == root || seen.contains_key(&edge.node) {
                        continue;
                    }
                    store.charge(80)?;
                    let element = ElementRef {
                        id: edge.edge,
                        row: edge.row,
                        role: edge.role,
                    };
                    seen.insert(edge.node, (anchor, element));
                    if edge.node == end || other.contains_key(&edge.node) {
                        meet = Some(edge.node);
                        break 'search;
                    }
                    next.push(edge.node);
                }
            }
        }
        *frontier = next;
        if let Some(id) = meet {
            let mut path = Path {
                nodes: vec![id],
                edges: vec![],
            };
            extend(&mut path, id, &from_left);
            path.nodes.reverse();
            path.edges.reverse();
            extend(&mut path, id, &from_right);
            return Ok(Some(Some(path)));
        }
    }
    Ok(Some(None))
}

fn extend(path: &mut Path, mut endpoint: u64, parents: &Parents) {
    while let Some(&(parent, edge)) = parents.get(&endpoint) {
        path.nodes.push(parent);
        path.edges.push(edge);
        endpoint = parent;
    }
}
