//! DISTINCT over endpoint-only expressions permits duplicate elimination
//! before hydration. Below the lower bound, depth is part of the state.
use super::*;
use crate::util::fast_hash::ah_hash_set;

pub(super) fn targets<'p>(
    store: &mut GraphStore<'_>,
    program: &'p Program,
    inputs: &[Bindings<'p>],
) -> Result<Option<Vec<Bindings<'p>>>, QueryError> {
    let Some(projection) = &program.result else {
        return Ok(None);
    };
    if !projection.distinct
        || projection.limit.is_some()
        || !projection.order.is_empty()
        || !store.has_labeled_adjacency()
    {
        return Ok(None);
    }
    let clause = match program.clauses.as_slice() {
        [clause] | [Clause::For(_, _), clause] => clause,
        _ => return Ok(None),
    };
    let Clause::Match {
        patterns,
        optional: false,
        predicate: None,
    } = clause
    else {
        return Ok(None);
    };
    let [pattern] = patterns.as_slice() else {
        return Ok(None);
    };
    let [step] = pattern.steps.as_slice() else {
        return Ok(None);
    };
    let [edge_label] = step.edge.labels.as_slice() else {
        return Ok(None);
    };
    let Some(end) = &step.node.variable else {
        return Ok(None);
    };
    if pattern.shortest
        || pattern.mode != PathMode::Walk
        || pattern.path.is_some()
        || step.edge.variable.is_some()
        || step.edge.predicate.is_some()
        || !step.edge.properties.is_empty()
        || !step.node.properties.is_empty()
        || step.node.predicate.is_some()
        || step.node.labels.len() > 1
        || pattern.start.variable.as_ref() == Some(end)
        || inputs.first().is_some_and(|r| r.contains_key(end))
    {
        return Ok(None);
    }
    for (item, _) in &projection.items {
        let mut expr = item;
        while let Expression::Cast(inner, _) = expr {
            expr = inner;
        }
        if !matches!(expr,Expression::Property(n,_)|Expression::ElementId(n) if n==end) {
            return Ok(None);
        }
    }
    let mut frontier = Vec::new();
    let mut initial = ah_hash_set();
    for input in inputs {
        let (roots, proof) = start_nodes(store, &program.atoms, input, &pattern.start, None)?;
        for root in roots {
            if match_element_with_proof(store, &program.atoms, input, &pattern.start, root, proof)?
                .is_some()
                && initial.insert(root.id)
            {
                store.charge(32)?;
                frontier.push(root.id);
            }
        }
    }
    let mut seen = ah_hash_set();
    let mut output = Vec::new();
    for depth in 0..=step.upper {
        if depth >= step.lower {
            frontier.retain(|id| seen.insert(*id));
            store.charge(frontier.len() * 40)?;
            output.extend_from_slice(&frontier);
        }
        if frontier.is_empty() || depth == step.upper {
            break;
        }
        let mut next = Vec::new();
        let mut next_set = ah_hash_set();
        for batch in frontier.chunks(adjacency_batch_size(store.txn)) {
            let hits = store.labeled_adjacency(
                batch,
                step.direction,
                edge_label,
                AdjacencyBounds::default(),
            )?;
            for anchor in batch {
                for edge in hits.get(anchor).into_iter().flatten() {
                    if next_set.insert(edge.node) {
                        store.charge(32)?;
                        next.push(edge.node);
                    }
                }
            }
        }
        frontier = next;
    }
    let mut rows = Vec::new();
    for batch in output.chunks(1024) {
        let members = step
            .node
            .labels
            .first()
            .map(|label| store.label_members(true, label, batch.to_vec()))
            .transpose()?;
        let selected = || {
            batch
                .iter()
                .copied()
                .filter(|id| members.as_ref().is_none_or(|set| set.contains(id)))
        };
        store.preload_reached_nodes(selected())?;
        for id in selected() {
            if let Some(node) = store.lookup_reached_node(id)? {
                let mut row = Bindings::new();
                row.insert(end, Bound::Element(node));
                reserve_binding(store, &row)?;
                rows.push(row);
            }
        }
    }
    Ok(Some(rows))
}
