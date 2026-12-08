use super::finite::{Montgomery, PrimeLookup};
use num_integer::Integer;
use std::collections::HashMap;

pub(crate) fn split_cofactor(
    n: u64,
    bound: u32,
    limit: u32,
    two: bool,
    primes: &PrimeLookup,
) -> Option<[Option<u32>; 2]> {
    let (lower, upper) = (u64::from(bound), u64::from(limit));
    if n == 1 {
        return Some([None, None]);
    }
    let can_split = two && n > lower * lower && n <= upper * upper;
    if n <= lower || (n > upper && !can_split) {
        return None;
    }
    if n <= upper && primes.is_prime(n) {
        return Some([Some(n as u32), None]);
    }
    if !can_split {
        return None;
    }
    // These primes are below every supported factor-base bound.
    if lower >= 13
        && [2, 3, 5, 7, 11, 13]
            .into_iter()
            .any(|p| n.is_multiple_of(p))
    {
        return None;
    }
    if n.is_multiple_of(2) || (n > upper && primes.is_prime(n)) {
        return None;
    }
    let square_root = n.isqrt();
    let divisor = if square_root * square_root == n {
        square_root
    } else {
        let residues = Montgomery::new(n);
        [1, 3].into_iter().find_map(|c| brent(&residues, c))?
    };
    let other = n / divisor;
    [divisor, other]
        .into_iter()
        .all(|p| p > lower && p <= upper && primes.is_prime(p))
        .then_some([Some(divisor as u32), Some(other as u32)])
}

fn brent(residues: &Montgomery, c: u64) -> Option<u64> {
    const BATCH: usize = 32;
    let n = residues.n;
    let constant = c * residues.one % n;
    let step = |x| residues.reduce_sum(residues.mul(x, x) + constant);
    let mut y = residues.reduce_sum(2 * residues.one);
    let mut span = 1;
    let mut work = 12_288;
    while span < work {
        let x = y;
        for _ in 0..span {
            y = step(y);
        }
        work -= span;
        let mut remaining = span.min(work);
        while remaining != 0 {
            let before = y;
            let batch = remaining.min(BATCH);
            let mut product = residues.one;
            for _ in 0..batch {
                y = step(y);
                product = residues.mul(product, x.abs_diff(y));
            }
            let gcd = product.gcd(&n);
            if gcd == n {
                y = before;
                return (0..batch).find_map(|_| {
                    y = step(y);
                    let d = x.abs_diff(y).gcd(&n);
                    (1 < d && d < n).then_some(d)
                });
            }
            if gcd != 1 {
                return Some(gcd);
            }
            remaining -= batch;
            work -= batch;
        }
        span *= 2;
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum LargePrime {
    Rational(u32),
    Algebraic { p: u32, root: u32 },
}

impl LargePrime {
    pub(super) fn prime(self) -> u32 {
        match self {
            Self::Rational(p) | Self::Algebraic { p, .. } => p,
        }
    }
}

pub(super) struct Relation {
    pub(super) points: Vec<(i64, i64)>,
    pub(super) rational_squares: Vec<u32>,
    pub(super) rational_cofactors: [Option<u32>; 2],
    pub(super) rational: Vec<(usize, u64)>,
    pub(super) odd_columns: Vec<usize>,
}

/// Assign matrix columns to both sides' large ideals. Keep their parities
/// until filtering so rows with more than two large ideals can participate.
pub(super) struct LargeColumns {
    first: usize,
    ids: HashMap<LargePrime, usize>,
}

impl LargeColumns {
    pub(super) fn new(first: usize) -> Self {
        Self {
            first,
            ids: HashMap::new(),
        }
    }

    pub(super) fn count(&self) -> usize {
        self.first + self.ids.len()
    }

    pub(super) fn assign(&mut self, relation: &mut Relation, primes: [Option<LargePrime>; 4]) {
        self.assign_ideals(relation, primes.into_iter().flatten());
    }

    pub(super) fn assign_ideals(
        &mut self,
        relation: &mut Relation,
        primes: impl IntoIterator<Item = LargePrime>,
    ) {
        for prime in primes {
            let next = self.count();
            relation
                .odd_columns
                .push(*self.ids.entry(prime).or_insert(next));
        }
        relation.reduce_columns();
    }

    pub(super) fn primes(&self) -> impl Iterator<Item = u32> + '_ {
        self.ids.keys().copied().map(LargePrime::prime)
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = (LargePrime, usize)> + '_ {
        self.ids.iter().map(|(&prime, &column)| (prime, column))
    }

    pub(super) fn column(&self, prime: LargePrime) -> Option<usize> {
        self.ids.get(&prime).copied()
    }
}

impl Relation {
    fn extend(&mut self, other: &Self) {
        self.points.extend_from_slice(&other.points);
        self.rational.extend_from_slice(&other.rational);
        self.odd_columns.extend_from_slice(&other.odd_columns);
    }

    fn reduce_columns(&mut self) {
        self.odd_columns.sort_unstable();
        let mut columns = self.odd_columns.iter().copied().peekable();
        self.odd_columns = std::iter::from_fn(|| {
            while let Some(column) = columns.next() {
                if columns.next_if_eq(&column).is_none() {
                    return Some(column);
                }
            }
            None
        })
        .collect();
    }
}

struct Node {
    prime: Option<LargePrime>,
    parent: usize,
    size: usize,
    edges: Vec<(usize, usize)>,
}

/// An incomplete relation is an edge between its two large ideals. A missing
/// ideal uses the distinguished smooth vertex. Each non-tree edge completes
/// a fundamental cycle whose large ideal exponents are all even.
pub(super) struct Partials {
    nodes: Vec<Node>,
    ids: HashMap<LargePrime, usize>,
    tree: Vec<Relation>,
}

impl Partials {
    pub(super) fn new() -> Self {
        Self {
            nodes: vec![Node {
                prime: None,
                parent: 0,
                size: 1,
                edges: Vec::new(),
            }],
            ids: HashMap::new(),
            tree: Vec::new(),
        }
    }

    fn vertex(&mut self, prime: Option<LargePrime>) -> usize {
        let Some(prime) = prime else { return 0 };
        *self.ids.entry(prime).or_insert_with(|| {
            let index = self.nodes.len();
            self.nodes.push(Node {
                prime: Some(prime),
                parent: index,
                size: 1,
                edges: Vec::new(),
            });
            index
        })
    }

    fn root(&mut self, mut index: usize) -> usize {
        while self.nodes[index].parent != index {
            let parent = self.nodes[index].parent;
            self.nodes[index].parent = self.nodes[parent].parent;
            index = parent;
        }
        index
    }

    pub(super) fn insert(
        &mut self,
        mut relation: Relation,
        primes: [Option<LargePrime>; 2],
        limit: usize,
    ) -> Option<Relation> {
        if primes == [None, None] {
            return Some(relation);
        }
        if self.tree.len() >= limit
            && primes
                .into_iter()
                .flatten()
                .any(|prime| !self.ids.contains_key(&prime))
        {
            return None;
        }
        let [left, right] = primes.map(|prime| self.vertex(prime));
        let (mut left_root, mut right_root) = (self.root(left), self.root(right));
        if left_root == right_root {
            self.complete_cycle(left, right, &mut relation);
            return Some(relation);
        }
        if self.tree.len() < limit {
            if self.nodes[left_root].size < self.nodes[right_root].size {
                std::mem::swap(&mut left_root, &mut right_root);
            }
            self.nodes[right_root].parent = left_root;
            self.nodes[left_root].size += self.nodes[right_root].size;
            let index = self.tree.len();
            self.nodes[left].edges.push((right, index));
            self.nodes[right].edges.push((left, index));
            self.tree.push(relation);
        }
        None
    }

    fn complete_cycle(&self, left: usize, right: usize, relation: &mut Relation) {
        let mut path = HashMap::new();
        if left != right {
            let mut stack = vec![(left, left)];
            'search: while let Some((node, parent)) = stack.pop() {
                for &(neighbor, edge) in &self.nodes[node].edges {
                    if neighbor == parent {
                        continue;
                    }
                    path.insert(neighbor, (node, edge));
                    if neighbor == right {
                        break 'search;
                    }
                    stack.push((neighbor, node));
                }
            }
        }
        let mut node = right;
        loop {
            if let Some(LargePrime::Rational(prime)) = self.nodes[node].prime {
                relation.rational_squares.push(prime);
            }
            if node == left {
                break;
            }
            let (parent, edge) = path[&node];
            relation.extend(&self.tree[edge]);
            node = parent;
        }
        relation.reduce_columns();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sieve_factor::gnfs::finite;

    #[test]
    fn bounded_montgomery_products_match_direct_modular_products() {
        for n in [53u64, 1_260_241, 255_999_968_000_001] {
            let residues = Montgomery::new(n);
            let encode = |value| finite::mul(value, residues.one, n);
            for a in [1, 17, n / 2, n - 2] {
                for b in [2, 33, n / 3, n - 1] {
                    assert_eq!(
                        residues.mul(encode(a), encode(b)),
                        encode(finite::mul(a, b, n))
                    );
                }
            }
        }
    }

    fn relation(a: i64, columns: Vec<usize>) -> Relation {
        Relation {
            points: vec![(a, 1)],
            rational_squares: Vec::new(),
            rational_cofactors: [None; 2],
            rational: vec![(a as usize, 2)],
            odd_columns: columns,
        }
    }

    #[test]
    fn combines_a_cycle_of_relations_sharing_both_sides() {
        let r = Some(LargePrime::Rational(101));
        let a = Some(LargePrime::Algebraic { p: 101, root: 4 });
        let mut partials = Partials::new();
        assert!(
            partials
                .insert(relation(1, vec![2, 5]), [r, None], 10)
                .is_none()
        );
        assert!(
            partials
                .insert(relation(2, vec![2, 8]), [r, a], 10)
                .is_none()
        );
        let full = partials
            .insert(relation(3, vec![5, 9]), [None, a], 10)
            .unwrap();
        assert_eq!(full.points.len(), 3);
        assert_eq!(full.rational_squares, vec![101]);
        assert_eq!(full.odd_columns, vec![8, 9]);
        assert_eq!(full.rational.len(), 3);
    }

    #[test]
    fn large_ideal_columns_keep_sides_and_roots_distinct() {
        let mut columns = LargeColumns::new(10);
        let rational = Some(LargePrime::Rational(101));
        let algebraic = Some(LargePrime::Algebraic { p: 101, root: 4 });
        let other_root = Some(LargePrime::Algebraic { p: 101, root: 8 });
        let mut a = relation(1, vec![2]);
        columns.assign(&mut a, [rational, rational, algebraic, other_root]);
        assert_eq!(columns.count(), 13);
        assert_eq!(a.odd_columns, vec![2, 11, 12]);
        let mut b = relation(2, vec![2]);
        columns.assign(&mut b, [other_root, algebraic, None, None]);
        assert_eq!(b.odd_columns, a.odd_columns);
    }

    #[test]
    fn cofactor_split_keeps_only_at_most_two_primes_in_range() {
        let primes = PrimeLookup::new(16_000);
        let split = |n, two| split_cofactor(n, 1000, 16_000, two, &primes);
        assert_eq!(split(1, true), Some([None, None]));
        assert_eq!(split(1009, true), Some([Some(1009), None]));
        assert_eq!(split(1009 * 1009, true), Some([Some(1009), Some(1009)]));
        let mut factors = split(1009 * 1249, true).unwrap();
        factors.sort_unstable();
        assert_eq!(factors, [Some(1009), Some(1249)]);
        assert_eq!(split(1009 * 1249, false), None);
        assert_eq!(split(991 * 1249, true), None);
    }
}
