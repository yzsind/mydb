use super::relations::Relation;
use crate::sieve_factor::SieveControl;
use std::collections::VecDeque;

pub(crate) struct Filtered {
    pub(crate) rows: Vec<MatrixRow>,
    pub(crate) columns: usize,
    pub(super) occupied: usize,
    pub(super) initial_singletons: usize,
    pub(crate) core_rows: usize,
    pub(crate) core_columns: usize,
    pub(super) purged_rows: usize,
}

pub(crate) struct MatrixRow {
    pub(crate) columns: Vec<usize>,
    pub(crate) sources: Vec<usize>,
}

pub(crate) fn sort_and_cancel(mut entries: Vec<usize>) -> Vec<usize> {
    entries.sort_unstable();
    let mut entries = entries.into_iter().peekable();
    std::iter::from_fn(|| {
        while let Some(entry) = entries.next() {
            if entries.next_if_eq(&entry).is_none() {
                return Some(entry);
            }
        }
        None
    })
    .collect()
}

fn symmetric_difference(a: &[usize], b: &[usize]) -> Vec<usize> {
    let mut result = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                result.push(a[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                result.push(b[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
        }
    }
    result.extend_from_slice(&a[i..]);
    result.extend_from_slice(&b[j..]);
    result
}

#[derive(Default)]
struct Column {
    degree: usize,
    row_xor: usize,
}

pub(super) struct Coverage {
    pub(super) degrees: Vec<usize>,
    pub(super) row_waves: Vec<usize>,
    pub(super) core_rows: usize,
    pub(super) core_columns: usize,
}

type Peeled = (Vec<bool>, Vec<Column>, usize, usize, Option<Coverage>);

fn peel(
    rows: &[&[usize]],
    columns: usize,
    trace: bool,
    control: &dyn SieveControl,
) -> Option<Peeled> {
    let mut incidence: Vec<Column> = (0..columns).map(|_| Column::default()).collect();
    for (index, row) in rows.iter().enumerate() {
        if index.is_multiple_of(512) && control.checkpoint().is_none() {
            return None;
        }
        for &column in *row {
            incidence[column].degree += 1;
            incidence[column].row_xor ^= index;
        }
    }
    let occupied = incidence.iter().filter(|column| column.degree > 0).count();
    let mut queue: VecDeque<_> = (0..columns)
        .filter(|&column| incidence[column].degree == 1)
        .map(|column| (column, 1))
        .collect();
    let initial_singletons = queue.len();
    let mut active = vec![true; rows.len()];
    let mut coverage = trace.then(|| Coverage {
        degrees: incidence.iter().map(|column| column.degree).collect(),
        row_waves: vec![0; rows.len()],
        core_rows: 0,
        core_columns: 0,
    });
    // When one row remains at a column, the XOR is exactly its index.
    while let Some((column, wave)) = queue.pop_front() {
        control.checkpoint()?;
        let incident = &incidence[column];
        if incident.degree != 1 {
            continue;
        }
        let index = incident.row_xor;
        active[index] = false;
        if let Some(coverage) = &mut coverage {
            coverage.row_waves[index] = wave;
        }
        for &related in rows[index] {
            incidence[related].degree -= 1;
            incidence[related].row_xor ^= index;
            if incidence[related].degree == 1 {
                queue.push_back((related, wave + 1));
            }
        }
    }
    if let Some(coverage) = &mut coverage {
        coverage.core_rows = active.iter().filter(|&&keep| keep).count();
        coverage.core_columns = incidence.iter().filter(|column| column.degree > 0).count();
    }
    Some((active, incidence, occupied, initial_singletons, coverage))
}

pub(super) fn coverage(
    relations: &[Relation],
    columns: usize,
    control: &dyn SieveControl,
) -> Option<Coverage> {
    let rows: Vec<_> = relations.iter().map(|r| r.odd_columns.as_slice()).collect();
    Some(peel(&rows, columns, true, control)?.4.unwrap())
}

fn root(parents: &mut [usize], mut index: usize) -> usize {
    while parents[index] != index {
        let parent = parents[index];
        parents[index] = parents[parent];
        index = parent;
    }
    index
}

/// A degree-two column forces its two source rows to have the same
/// coefficient. Connected rows may therefore be replaced by their XOR.
fn merge_degree_two(
    rows: Vec<MatrixRow>,
    incidence: &[Column],
    control: &dyn SieveControl,
) -> (Vec<MatrixRow>, bool) {
    if control.checkpoint().is_none() {
        return (Vec::new(), false);
    }

    let mut parents: Vec<_> = (0..rows.len()).collect();
    let mut sizes = vec![1; rows.len()];
    let mut merged = false;
    for (index, row) in rows.iter().enumerate() {
        if index.is_multiple_of(512) && control.checkpoint().is_none() {
            return (Vec::new(), false);
        }
        for &column in &row.columns {
            let incident = &incidence[column];
            if incident.degree != 2 {
                continue;
            }
            let other = incident.row_xor ^ index;
            if index >= other {
                continue;
            }
            let (mut a, mut b) = (root(&mut parents, index), root(&mut parents, other));
            if a == b {
                continue;
            }
            if sizes[a] < sizes[b] {
                std::mem::swap(&mut a, &mut b);
            }
            parents[b] = a;
            sizes[a] += sizes[b];
            merged = true;
        }
    }
    if !merged {
        return (rows, false);
    }
    let mut bins: Vec<Option<MatrixRow>> = (0..rows.len()).map(|_| None).collect();
    for (index, mut row) in rows.into_iter().enumerate() {
        let parent = root(&mut parents, index);
        if let Some(dst) = &mut bins[parent] {
            dst.columns.append(&mut row.columns);
            dst.sources.append(&mut row.sources);
        } else {
            bins[parent] = Some(row);
        }
    }
    let rows = bins
        .into_iter()
        .flatten()
        .map(|mut row| {
            row.columns = sort_and_cancel(row.columns);
            row.sources = sort_and_cancel(row.sources);
            row
        })
        .collect();
    (rows, true)
}

const MAX_MERGE_DEGREE: usize = 8;
const MAX_MERGED_WEIGHT: usize = 170;

fn xor_weight(a: &[usize], b: &[usize]) -> usize {
    let (mut i, mut j, mut common) = (0, 0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                common += 1;
                i += 1;
                j += 1;
            }
        }
    }
    a.len() + b.len() - 2 * common
}

/// An even selection among k rows is generated by the k - 1 pairwise sums
/// along any spanning tree. Use actual XOR weights to limit matrix fill.
fn merge_tree(
    rows: &[MatrixRow],
    indices: &[u32],
) -> Option<[(usize, usize); MAX_MERGE_DEGREE - 1]> {
    let mut edges = [(0, 0); MAX_MERGE_DEGREE - 1];
    let degree = indices.len();
    let columns = |i: usize| rows[indices[i] as usize].columns.as_slice();
    let mut budget = indices
        .iter()
        .map(|&i| rows[i as usize].columns.len())
        .sum::<usize>()
        + 64;
    let mut included = [false; MAX_MERGE_DEGREE];
    let mut closest = [(usize::MAX, 0); MAX_MERGE_DEGREE];
    let mut parent = 0;
    included[parent] = true;
    for edge in &mut edges[..degree - 1] {
        for child in 1..degree {
            if !included[child] {
                let weight = xor_weight(columns(parent), columns(child));
                closest[child] = closest[child].min((weight, parent));
            }
        }
        let child = (1..degree)
            .filter(|&i| !included[i])
            .min_by_key(|&i| closest[i])?;
        let (weight, source) = closest[child];
        if weight > MAX_MERGED_WEIGHT || weight > budget {
            return None;
        }
        budget -= weight;
        *edge = (indices[child] as usize, indices[source] as usize);
        included[child] = true;
        parent = child;
    }
    Some(edges)
}

/// Sparse elimination of low-weight columns. Use disjoint groups in a pass
/// so their recorded incidences stay valid. Leave large-fill groups for the
/// dense solver.
fn merge_sparse_columns(
    mut rows: Vec<MatrixRow>,
    incidence: &[Column],
    control: &dyn SieveControl,
) -> (Vec<MatrixRow>, bool) {
    if control.checkpoint().is_none() {
        return (Vec::new(), false);
    }

    let mut member = vec![[0u32; MAX_MERGE_DEGREE]; incidence.len()];
    let mut counts = vec![0u8; incidence.len()];
    for (index, row) in rows.iter().enumerate() {
        if index.is_multiple_of(512) && control.checkpoint().is_none() {
            return (Vec::new(), false);
        }
        for &column in &row.columns {
            if (3..=MAX_MERGE_DEGREE).contains(&incidence[column].degree) {
                member[column][usize::from(counts[column])] = index as u32;
                counts[column] += 1;
            }
        }
    }
    let mut used = vec![false; rows.len()];
    let mut removed = vec![false; rows.len()];
    let mut merged = false;
    for degree in 3..=MAX_MERGE_DEGREE {
        if control.checkpoint().is_none() {
            return (Vec::new(), false);
        }
        for (indices, &count) in member.iter().zip(&counts) {
            if usize::from(count) != degree {
                continue;
            }
            let indices = &indices[..degree];
            if indices.iter().any(|&i| used[i as usize]) {
                continue;
            }
            let Some(edges) = merge_tree(&rows, indices) else {
                continue;
            };
            merged = true;
            removed[indices[0] as usize] = true;
            for &i in indices {
                used[i as usize] = true;
            }
            // Edges are emitted in discovery order. In reverse, the parent
            // row has not been overwritten when constructing its child's sum.
            for &(child, parent) in edges[..degree - 1].iter().rev() {
                rows[child] = MatrixRow {
                    columns: symmetric_difference(&rows[child].columns, &rows[parent].columns),
                    sources: symmetric_difference(&rows[child].sources, &rows[parent].sources),
                };
            }
        }
    }
    let mut index = 0;
    rows.retain(|_| {
        let keep = !removed[index];
        index += 1;
        keep
    });
    (rows, merged)
}

/// Rank the components linked by degree-two columns and discard the
/// heaviest ones while retaining enough excess for square dependencies.
fn prune_surplus(
    rows: &[&[usize]],
    active: &mut [bool],
    incidence: &mut [Column],
    mut row_count: usize,
    mut column_count: usize,
    keep: usize,
    control: &dyn SieveControl,
) -> usize {
    if control.checkpoint().is_none() {
        return 0;
    }

    let mut visited = vec![false; rows.len()];
    let mut queue = VecDeque::new();
    let mut components = Vec::new();
    let mut weights = [0.0; 64];
    weights[2] = 0.125;
    for (degree, weight) in weights.iter_mut().enumerate().skip(3) {
        *weight = 0.8f64.powi(degree as i32 - 2);
    }
    while row_count.saturating_sub(column_count) > keep {
        if control.checkpoint().is_none() {
            return 0;
        }
        visited.fill(false);
        components.clear();
        for (index, &live) in active.iter().enumerate() {
            if !live || visited[index] {
                continue;
            }
            let mut weight = 0.0;
            visited[index] = true;
            queue.push_back(index);
            while let Some(row) = queue.pop_front() {
                if control.checkpoint().is_none() {
                    return 0;
                }
                for &column in rows[row] {
                    let incident = &incidence[column];
                    weight += weights.get(incident.degree).copied().unwrap_or(0.0);
                    if incident.degree == 2 {
                        let other = incident.row_xor ^ row;
                        if !std::mem::replace(&mut visited[other], true) {
                            queue.push_back(other);
                        }
                    }
                }
            }
            components.push((weight, index));
        }
        components.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        for &(_, index) in &components {
            if row_count.saturating_sub(column_count) <= keep {
                break;
            }
            // Removing a component starts by dropping one row. Each
            // subsequent singleton removal drops at least one column.
            queue.push_back(index);
            while let Some(row) = queue.pop_front() {
                if control.checkpoint().is_none() {
                    return 0;
                }
                if !std::mem::replace(&mut active[row], false) {
                    continue;
                }
                row_count -= 1;
                for &column in rows[row] {
                    let incident = &mut incidence[column];
                    incident.degree -= 1;
                    incident.row_xor ^= row;
                    match incident.degree {
                        0 => column_count -= 1,
                        1 => queue.push_back(incident.row_xor),
                        _ => (),
                    }
                }
            }
        }
    }
    row_count
}

pub(super) fn prepare(
    relations: &[Relation],
    columns: usize,
    require_excess: bool,
    keep_excess: Option<usize>,
    control: &dyn SieveControl,
) -> Option<Filtered> {
    let input: Vec<_> = relations
        .iter()
        .map(|relation| relation.odd_columns.as_slice())
        .collect();
    prepare_rows(&input, columns, require_excess, keep_excess, control)
}

pub(crate) fn prepare_rows(
    input: &[&[usize]],
    columns: usize,
    require_excess: bool,
    keep_excess: Option<usize>,
    control: &dyn SieveControl,
) -> Option<Filtered> {
    control.checkpoint()?;
    let entries = input.iter().map(|row| row.len()).sum::<usize>();
    control.memory(
        3,
        columns
            .saturating_mul(128)
            .saturating_add(input.len().saturating_mul(512))
            .saturating_add(entries.saturating_mul(64)),
    )?;
    let (mut active, mut incidence, occupied, initial_singletons, _) =
        peel(input, columns, false, control)?;
    let core_rows = active.iter().filter(|&&keep| keep).count();
    let core_columns = incidence.iter().filter(|column| column.degree > 0).count();
    if require_excess && core_rows <= core_columns {
        return Some(Filtered {
            rows: Vec::new(),
            columns: 0,
            occupied,
            initial_singletons,
            core_rows,
            core_columns,
            purged_rows: core_rows,
        });
    }
    let purged_rows = keep_excess
        .filter(|&keep| core_rows.saturating_sub(core_columns) > keep)
        .map_or(core_rows, |keep| {
            prune_surplus(
                input,
                &mut active,
                &mut incidence,
                core_rows,
                core_columns,
                keep,
                control,
            )
        });
    control.checkpoint()?;
    let mut rows: Vec<_> = active
        .iter()
        .enumerate()
        .filter(|&(_, keep)| *keep)
        .map(|(index, _)| MatrixRow {
            columns: input[index].to_vec(),
            sources: vec![index],
        })
        .collect();
    let mut counts = incidence;
    // Recompute incidences after compacting row indices and after each merge.
    loop {
        control.checkpoint()?;
        let entries = rows
            .iter()
            .map(|row| row.columns.capacity() + row.sources.capacity())
            .sum::<usize>();
        control.memory(
            3,
            columns
                .saturating_mul(128)
                .saturating_add(rows.len().saturating_mul(512))
                .saturating_add(entries.saturating_mul(64)),
        )?;
        if rows.is_empty() {
            break;
        }
        let row_columns: Vec<_> = rows.iter().map(|row| row.columns.as_slice()).collect();
        let (active, _, _, _, _) = peel(&row_columns, columns, false, control)?;
        let mut index = 0;
        rows.retain(|_| {
            let keep = active[index];
            index += 1;
            keep
        });
        counts
            .iter_mut()
            .for_each(|column| *column = Column::default());
        for (index, row) in rows.iter().enumerate() {
            if index.is_multiple_of(512) && control.checkpoint().is_none() {
                return None;
            }
            for &column in &row.columns {
                counts[column].degree += 1;
                counts[column].row_xor ^= index;
            }
        }
        let (next, merged) = merge_degree_two(rows, &counts, control);
        rows = next;
        if merged {
            continue;
        }
        let (next, merged) = merge_sparse_columns(rows, &counts, control);
        rows = next;
        control.checkpoint()?;
        if !merged {
            break;
        }
    }
    let mut used: Vec<_> = (0..columns).filter(|&i| counts[i].degree > 0).collect();
    // The bitset solver pivots from the high end, so visit rare columns first.
    used.sort_unstable_by_key(|&i| (std::cmp::Reverse(counts[i].degree), i));
    let columns = used.len();
    let mut destination = vec![0; counts.len()];
    for (index, column) in used.into_iter().enumerate() {
        destination[column] = index;
    }
    for row in &mut rows {
        for column in &mut row.columns {
            *column = destination[*column];
        }
    }
    Some(Filtered {
        rows,
        columns,
        occupied,
        initial_singletons,
        core_rows,
        core_columns,
        purged_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clique_pruning_retains_excess_and_peels_the_new_singletons() {
        let rows: [&[usize]; 6] = [&[0, 1], &[0], &[1], &[2], &[2], &[2]];
        let (mut active, mut incidence, _, _, _) =
            peel(&rows, 3, false, &crate::sieve_factor::NoControl).unwrap();
        let kept = prune_surplus(
            &rows,
            &mut active,
            &mut incidence,
            6,
            3,
            2,
            &crate::sieve_factor::NoControl,
        );
        let used = incidence.iter().filter(|column| column.degree != 0).count();
        assert_eq!(kept - used, 2);
        assert!(incidence.iter().all(|column| column.degree != 1));
        assert_eq!(active.iter().filter(|&&live| live).count(), kept);
    }

    #[test]
    fn merge_tree_uses_overlap_between_rows_other_than_the_root() {
        let rows: Vec<_> = [vec![0, 1], vec![0, 1, 2, 3], vec![0, 1, 2, 3, 4, 5]]
            .into_iter()
            .enumerate()
            .map(|(index, columns)| MatrixRow {
                columns,
                sources: vec![index],
            })
            .collect();
        let plan = merge_tree(&rows, &[0, 1, 2]).unwrap();
        assert_eq!(plan[..2], [(1, 0), (2, 1)]);
        assert_eq!(xor_weight(&rows[2].columns, &rows[1].columns), 2);
    }

    #[test]
    fn peeling_cascades_but_merging_preserves_a_separate_cycle() {
        let rows: Vec<_> = [
            vec![0, 1],
            vec![1, 2],
            vec![2, 3],
            vec![4, 5],
            vec![5, 6],
            vec![4, 6],
        ]
        .into_iter()
        .map(|odd_columns| Relation {
            points: Vec::new(),
            rational_squares: Vec::new(),
            rational_cofactors: [None; 2],
            rational: Vec::new(),
            odd_columns,
        })
        .collect();
        let filtered = prepare(&rows, 9, false, None, &crate::sieve_factor::NoControl).unwrap();
        assert_eq!((filtered.occupied, filtered.initial_singletons), (7, 2));
        assert_eq!((filtered.core_rows, filtered.core_columns), (3, 3));
        assert_eq!((filtered.rows.len(), filtered.columns), (1, 0));
        assert_eq!(filtered.rows[0].sources, [3, 4, 5]);
    }

    #[test]
    fn degree_three_elimination_preserves_overlapping_source_parity() {
        let rows = [vec![0, 1], vec![0, 1], vec![0, 1]]
            .into_iter()
            .map(|odd_columns| Relation {
                points: Vec::new(),
                rational_squares: Vec::new(),
                rational_cofactors: [None; 2],
                rational: Vec::new(),
                odd_columns,
            })
            .collect::<Vec<_>>();
        let result = prepare(&rows, 2, false, None, &crate::sieve_factor::NoControl).unwrap();
        assert_eq!(result.columns, 0);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0].sources, [0, 1]);
        assert_eq!(result.rows[1].sources, [0, 2]);
        assert_eq!(
            symmetric_difference(&result.rows[0].sources, &result.rows[1].sources),
            [1, 2]
        );
    }
}
