//! Use an ordered property index to stop an anchored one-hop join at LIMIT.
use super::*;
use crate::graph::{Direction, IndexType};
use crate::util::fast_hash::ah_hash_map;

pub(super) fn candidates<'p>(
    store: &mut GraphStore<'_>,
    program: &'p Program,
    rows: &[Bindings<'p>],
) -> Result<Option<Vec<Bindings<'p>>>, QueryError> {
    let [Clause::For(input, _), Clause::Match {
        optional: false,
        patterns,
        predicate: None,
    }] = program.clauses.as_slice()
    else {
        return Ok(None);
    };
    let Some(projection) = &program.result else {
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
    let [root_label] = pattern.start.labels.as_slice() else {
        return Ok(None);
    };
    let [target_label] = step.node.labels.as_slice() else {
        return Ok(None);
    };
    let [(root_key, Expression::Variable(key))] = pattern.start.properties.as_slice() else {
        return Ok(None);
    };
    let (Some(root), Some(target)) = (&pattern.start.variable, &step.node.variable) else {
        return Ok(None);
    };
    let Some(Expression::Binary(left, comparison, right)) = &step.node.predicate else {
        return Ok(None);
    };
    let Expression::Property(var, field) = left.as_ref() else {
        return Ok(None);
    };
    let Some((Expression::Property(order_var, order_field), descending)) = projection.order.first()
    else {
        return Ok(None);
    };
    let Some(limit_expr @ Expression::Atom(_)) = &projection.limit else {
        return Ok(None);
    };
    let reverse = match step.direction {
        Direction::In => Direction::Out,
        Direction::Out => Direction::In,
        _ => return Ok(None),
    };
    if rows.is_empty()
        || !store.has_labeled_adjacency()
        || store.txn.dirty_read
        || root == target
        || input == root
        || input == target
        || key != input
        || var != target
        || order_var != target
        || order_field != field
        || projection.distinct
        || pattern.mode != PathMode::Walk
        || pattern.path.is_some()
        || pattern.shortest
        || step.quantified
        || step.edge.variable.is_some()
        || !step.edge.properties.is_empty()
        || step.edge.predicate.is_some()
        || !step.node.properties.is_empty()
        || pattern.start.predicate.is_some()
        || !matches!(right.as_ref(), Expression::Atom(_))
        || !matches!(
            comparison,
            Operator::Lt | Operator::Le | Operator::Gt | Operator::Ge
        )
    {
        return Ok(None);
    }

    let empty = Bindings::new();
    let Some(limit @ 1..=1024) = eval(store, &program.atoms, &empty, limit_expr)?.as_u64() else {
        return Ok(None);
    };
    let Some(cutoff) = eval(store, &program.atoms, &empty, right)?.as_i64() else {
        return Ok(None);
    };
    let Some(kind) = store.indexed_kind(root_label, root_key, true)? else {
        return Ok(None);
    };
    if store.indexed_kind(target_label, field, false)? != Some(IndexType::Int64) {
        return Ok(None);
    }

    // Only skip expressions that are total over graph scalars of the proven
    // type. All other projections use the ordinary evaluator on every row.
    for expr in projection
        .items
        .iter()
        .map(|(e, _)| e)
        .chain(projection.order.iter().map(|(e, _)| e))
    {
        let (inner, cast) = match expr {
            Expression::Cast(inner, cast) => (inner.as_ref(), Some(*cast)),
            expr => (expr, None),
        };
        let Expression::Property(name, prop) = inner else {
            return Ok(None);
        };
        let label = if name == root {
            root_label
        } else if name == target {
            target_label
        } else {
            return Ok(None);
        };
        match cast {
            None | Some(Cast::String) => (),
            Some(Cast::Int64)
                if store.indexed_kind(label, prop, false)? == Some(IndexType::Int64) =>
            {
                ()
            }
            _ => return Ok(None),
        }
    }
    let mut anchors = ah_hash_map();
    for (slot, row) in rows.iter().enumerate() {
        let Some(Bound::Scalar(value)) = row.get(input) else {
            return Ok(None);
        };
        if value.is_null() {
            continue;
        }
        if !(kind == IndexType::Int64 && value.as_i64().is_some()
            || kind == IndexType::String && value.is_string())
        {
            return Ok(None);
        }
        let (nodes, _, proven) =
            store.node_candidates(&pattern.start.labels, Some((root_key, value)))?;
        if !proven {
            return Ok(None);
        }
        for owner in nodes {
            anchors
                .entry(owner.id)
                .or_insert_with(Vec::new)
                .push((slot, owner));
        }
    }
    if anchors.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let Some(mut hits) = store.ordered_neighbors(
        target_label,
        field,
        *comparison,
        cutoff,
        *descending,
        edge_label,
        reverse,
        &anchors,
        limit as usize,
    )?
    else {
        return Ok(None);
    };
    // Restore the forward plan's input and adjacency order for stable ties.
    hits.sort_unstable_by_key(|&(slot, _, node, edge)| (slot, node.id, edge));
    let mut result = Vec::with_capacity(hits.len());
    for (slot, owner, node, _) in hits {
        let mut row = rows[slot].clone();
        row.insert(root, Bound::Element(owner));
        row.insert(target, Bound::Element(node));
        reserve_binding(store, &row)?;
        result.push(row);
    }
    Ok(Some(result))
}
