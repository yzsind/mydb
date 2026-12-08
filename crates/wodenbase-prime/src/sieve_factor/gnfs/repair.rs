use super::filter::Coverage;
use super::relations::{LargeColumns, LargePrime, Relation};
use std::cmp::Reverse;
use std::collections::HashSet;

/// Prefer singletons attached to rows with few other missing columns. A
/// little weight for late-peeling degree-two and degree-three columns helps
/// reinforce the rows that nearly survived, not just the first peel layer.
pub(super) fn targets(
    relations: &[Relation],
    coverage: &Coverage,
    columns: &LargeColumns,
    tried: &HashSet<LargePrime>,
    limit: usize,
) -> Vec<LargePrime> {
    let mut weights = vec![0u64; coverage.degrees.len()];
    for (relation, &wave) in relations.iter().zip(&coverage.row_waves) {
        if wave == 0 {
            continue;
        }
        let singles = relation
            .odd_columns
            .iter()
            .filter(|&&c| coverage.degrees[c] == 1)
            .count();
        for &c in &relation.odd_columns {
            weights[c] += match coverage.degrees[c] {
                1 => 1024 / (singles as u64).pow(2),
                2 | 3 if wave > 1 => 24 * wave.min(8) as u64 / (singles as u64 + 1),
                _ => 0,
            };
        }
    }
    let mut rational = Vec::new();
    let mut algebraic = Vec::new();
    for (prime, column) in columns.entries() {
        if weights[column] == 0 || tried.contains(&prime) {
            continue;
        }
        // Small determinants give more candidates at a fixed norm size.
        let score = weights[column] * 4096 / u64::from(prime.prime()).isqrt().max(1);
        let side = match prime {
            LargePrime::Rational(_) => &mut rational,
            LargePrime::Algebraic { .. } => &mut algebraic,
        };
        side.push((Reverse(score), prime));
    }
    rational.sort_unstable();
    algebraic.sort_unstable();
    let mut rational = rational.into_iter();
    let mut algebraic = algebraic.into_iter();
    std::iter::from_fn(|| {
        let a = rational.next();
        let b = algebraic.next();
        (a.is_some() || b.is_some()).then_some([a, b])
    })
    .flatten()
    .flatten()
    .take(limit)
    .map(|(_, prime)| prime)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_singleton_that_can_rescue_a_row_and_skips_used_targets() {
        let mut columns = LargeColumns::new(2);
        let useful = LargePrime::Rational(101);
        let weaker = LargePrime::Rational(103);
        let other = LargePrime::Algebraic { p: 107, root: 2 };
        let make = || Relation {
            points: vec![(1, 1)],
            rational_squares: Vec::new(),
            rational_cofactors: [None, None],
            rational: Vec::new(),
            odd_columns: vec![0, 1],
        };
        let mut first = make();
        columns.assign_ideals(&mut first, [useful]);
        let mut second = make();
        columns.assign_ideals(&mut second, [weaker, other]);
        let rows = vec![first, second];
        let coverage =
            super::super::filter::coverage(&rows, columns.count(), &crate::sieve_factor::NoControl)
                .unwrap();
        assert_eq!(
            targets(&rows, &coverage, &columns, &HashSet::new(), 3),
            [useful, other, weaker]
        );
        assert_eq!(
            targets(&rows, &coverage, &columns, &HashSet::from([useful]), 3),
            [weaker, other]
        );
    }
}
