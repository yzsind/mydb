//! Collapse a one-hop expansion into row weights when all grouping
//! expressions depend on the root. The ordinary aggregator still decides
//! equality, NULL handling, ordering, and LIMIT.
use super::*;

pub(super) fn weighted_roots<'p>(
    store: &mut GraphStore<'_>,
    program: &'p Program,
    inputs: &[Bindings<'p>],
) -> Result<Option<(Vec<Bindings<'p>>, Vec<i64>)>, QueryError> {
    let Some(proj) = &program.result else {
        return Ok(None);
    };
    let clause = match program.clauses.as_slice() {
        [c] => c,
        [Clause::For(_, _), c] => c,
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
    let [p] = patterns.as_slice() else {
        return Ok(None);
    };
    let [step] = p.steps.as_slice() else {
        return Ok(None);
    };
    let [edge_label] = step.edge.labels.as_slice() else {
        return Ok(None);
    };
    let root = p.start.variable.as_ref();
    let end = step.node.variable.as_ref();
    if root.is_none()
        || root == end
        || p.shortest
        || p.path.is_some()
        || p.mode != PathMode::Walk
        || step.quantified
        || step.edge.variable.is_some()
        || !step.edge.properties.is_empty()
        || step.edge.predicate.is_some()
        || step.node.labels.len() > 1
        || !step.node.properties.is_empty()
        || step.node.predicate.is_some()
        || !store.has_labeled_adjacency()
        || end.is_some_and(|n| inputs.first().is_some_and(|r| r.contains_key(n)))
    {
        return Ok(None);
    }
    let mut counts = 0;
    for (expr, _) in &proj.items {
        match expr {
            Expression::Count(None) => counts += 1,
            Expression::Count(Some(arg)) if matches!(arg.as_ref(),Expression::Variable(n) if Some(n)==root || Some(n)==end) => {
                counts += 1
            }
            Expression::Property(n, _) if Some(n) == root => (),
            Expression::Cast(expr, _) if matches!(expr.as_ref(),Expression::Property(n,_) if Some(n)==root) => {
                ()
            }
            _ => return Ok(None),
        }
    }
    if counts == 0 {
        return Ok(None);
    }
    let mut rows = Vec::new();
    let mut weights = Vec::new();
    for chunk in inputs.chunks(128) {
        let mut sources = Vec::new();
        for r in chunk {
            let (nodes, proof) = start_nodes(store, &program.atoms, r, &p.start, None)?;
            for node in nodes {
                if let Some(r) =
                    match_element_with_proof(store, &program.atoms, r, &p.start, node, proof)?
                {
                    sources.push((node.id, r.into_owned()));
                }
            }
        }
        let anchors = sources.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let neighbors = store.labeled_adjacency(
            &anchors,
            step.direction,
            edge_label,
            AdjacencyBounds::default(),
        )?;
        let members = if let Some(label) = step.node.labels.first() {
            let mut ids = neighbors
                .values()
                .flatten()
                .map(|edge| edge.node)
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids.dedup();
            Some(store.label_members(true, label, ids)?)
        } else {
            None
        };
        for (id, mut row) in sources {
            let n = neighbors.get(&id).map_or(0, |edges| match &members {
                Some(set) => edges.iter().filter(|e| set.contains(&e.node)).count(),
                None => edges.len(),
            });
            if n > 0 {
                if let Some(end) = end {
                    row.insert(end, Bound::Scalar(Json::Bool(true)));
                }
                reserve_binding(store, &row)?;
                rows.push(row);
                weights.push(n as i64);
            }
        }
    }
    Ok(Some((rows, weights)))
}

/// Fuse a terminal optional two-hop join with COUNT. Both endpoints must
/// already be bound; the middle element is used only for its presence.
pub(super) fn optional_weights<'p>(
    store: &mut GraphStore<'_>,
    projection: Option<&Projection>,
    clause: &'p Clause,
    rows: &mut Vec<Bindings<'p>>,
) -> Result<Option<Vec<i64>>, QueryError> {
    use crate::util::fast_hash::ah_hash_map;
    let Some(projection) = projection else {
        return Ok(None);
    };
    let Clause::Match {
        optional: true,
        patterns,
        predicate: None,
    } = clause
    else {
        return Ok(None);
    };
    let [pattern] = patterns.as_slice() else {
        return Ok(None);
    };
    let [l, r] = pattern.steps.as_slice() else {
        return Ok(None);
    };
    let (Some(a), Some(m), Some(b)) = (&pattern.start.variable, &l.node.variable, &r.node.variable)
    else {
        return Ok(None);
    };
    let ([left], [right]) = (l.edge.labels.as_slice(), r.edge.labels.as_slice()) else {
        return Ok(None);
    };
    let unfiltered = |e: &Element| e.properties.is_empty() && e.predicate.is_none();
    if rows.len() < 8
        || !store.has_labeled_adjacency()
        || pattern.mode != PathMode::Walk
        || pattern.shortest
        || pattern.path.is_some()
        || a == b
        || m == a
        || m == b
        || !unfiltered(&pattern.start)
        || !pattern.start.labels.is_empty()
        || l.node.labels.len() > 1
        || !r.node.labels.is_empty()
        || [l, r].iter().any(|s| {
            s.quantified
                || s.edge.variable.is_some()
                || !unfiltered(&s.edge)
                || !unfiltered(&s.node)
        })
    {
        return Ok(None);
    }
    let mut aggregate = false;
    for (expr, _) in &projection.items {
        match expr {
            Expression::Count(None) => aggregate = true,
            Expression::Count(Some(arg)) if matches!(arg.as_ref(),Expression::Variable(n) if n==m || n==a || n==b) => {
                aggregate = true
            }
            Expression::Property(n, _) | Expression::ElementId(n) if n == a || n == b => (),
            Expression::Cast(inner, _) if matches!(inner.as_ref(),Expression::Property(n,_) if n==a || n==b) => {
                ()
            }
            _ => return Ok(None),
        }
    }
    if !aggregate {
        return Ok(None);
    }
    let mut counts = ah_hash_map::<(u64, u64), i64>();
    let mut origins = crate::util::fast_hash::ah_hash_set();
    let mut pairs = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        let (Some(Bound::Element(src)), Some(Bound::Element(dst))) = (row.get(a), row.get(b))
        else {
            return Ok(None);
        };
        if !src.node() || !dst.node() || row.contains_key(m) {
            return Ok(None);
        }
        pairs.push((src.id, dst.id));
        origins.insert(src.id);
        counts.insert((src.id, dst.id), 0);
    }
    store.charge(rows.len() * 72)?;
    let bounds = match store.adjacency_bounds(l.node.labels.first())? {
        Some(bounds) => bounds,
        None => AdjacencyBounds::default(),
    };
    let mut roots = origins.into_iter().collect::<Vec<_>>();
    roots.sort_unstable();
    for batch in roots.chunks(128) {
        let links = store.labeled_adjacency(batch, l.direction, left, bounds)?;
        let mut via = ah_hash_map::<u64, SmallVec<[u64; 1]>>();
        for (root, edges) in links {
            for edge in edges {
                via.entry(edge.node).or_default().push(root);
            }
        }
        let mut middle = via.keys().copied().collect::<Vec<_>>();
        middle.sort_unstable();
        for block in middle.chunks(512) {
            let mut candidates = Vec::new();
            let mut intersect = |mid, end| {
                for &src in &via[&mid] {
                    if counts.contains_key(&(src, end)) {
                        candidates.push((mid, src, end));
                    }
                }
            };
            if let Some(edges) = store.bounded_edges(block, r.direction, right, 65536)? {
                for (mid, end, _) in edges {
                    intersect(mid, end);
                }
            } else {
                for (mid, edges) in store.labeled_adjacency(
                    block,
                    r.direction,
                    right,
                    AdjacencyBounds::default(),
                )? {
                    for edge in edges {
                        intersect(mid, edge.node);
                    }
                }
            }
            // Label membership is required only for middle nodes that connect
            // a requested endpoint pair. Parallel edges retain their multiplicity.
            let members = if let Some(label) = l.node.labels.first() {
                let mut ids = candidates
                    .iter()
                    .map(|&(mid, _, _)| mid)
                    .collect::<Vec<_>>();
                ids.sort_unstable();
                ids.dedup();
                Some(store.label_members(true, label, ids)?)
            } else {
                None
            };
            for (mid, src, end) in candidates {
                if members.as_ref().is_none_or(|s| s.contains(&mid)) {
                    *counts
                        .get_mut(&(src, end))
                        .expect("requested endpoint pair") += 1;
                }
            }
        }
    }
    let uses = |name| {
        projection.items.iter().any(|(expr, _)| match expr {
            Expression::Property(n, _) | Expression::ElementId(n) => n == name,
            Expression::Cast(inner, _) => {
                matches!(inner.as_ref(),Expression::Property(n,_) if n==name)
            }
            _ => false,
        })
    };
    let (group_left, group_right) = (uses(a), uses(b));
    let mut slots = ah_hash_map();
    let mut weights = Vec::<i64>::new();
    for (mut row, (src, dst)) in std::mem::take(rows).into_iter().zip(pairs) {
        let n = counts[&(src, dst)];
        let identity = (
            group_left.then_some(src),
            group_right.then_some(dst),
            n != 0,
        );
        if let Some(&slot) = slots.get(&identity) {
            weights[slot] += n.max(1);
        } else {
            slots.insert(identity, weights.len());
            row.insert(
                m,
                if n == 0 {
                    Bound::Null
                } else {
                    Bound::Scalar(Json::Bool(true))
                },
            );
            rows.push(row);
            weights.push(n.max(1));
        }
    }
    Ok(Some(weights))
}
