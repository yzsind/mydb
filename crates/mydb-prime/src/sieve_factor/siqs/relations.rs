use super::Prime;
use super::timing::{WallTimes, record};
use crate::sieve_factor::SieveControl;
use crate::sieve_factor::gf2;
use crate::sieve_factor::gnfs::{filter, wiedemann};
use num_bigint::BigUint;
use num_integer::Integer;
use num_traits::One;
use std::collections::HashMap;
use std::time::Instant;

pub(super) struct Relation {
    pub(super) lhs: BigUint,
    pub(super) negative: bool,
    pub(super) factors: Vec<(u32, u32)>,
    /// A value of 1 is the common endpoint for single-large-prime relations.
    pub(super) large: [u32; 2],
}

struct Node {
    leader: usize,
    size: usize,
    parent: Option<(usize, usize)>,
    visit: Option<(usize, usize)>,
}

#[derive(Default)]
struct Forest {
    ids: HashMap<u32, usize>,
    nodes: Vec<Node>,
}

impl Forest {
    fn vertex(&mut self, prime: u32) -> usize {
        *self.ids.entry(prime).or_insert_with(|| {
            let index = self.nodes.len();
            self.nodes.push(Node {
                leader: index,
                size: 1,
                parent: None,
                visit: None,
            });
            index
        })
    }

    fn leader(&mut self, mut node: usize) -> usize {
        while self.nodes[node].leader != node {
            let parent = self.nodes[node].leader;
            self.nodes[node].leader = self.nodes[parent].leader;
            node = parent;
        }
        node
    }

    fn insert(&mut self, edge: usize, large: [u32; 2]) -> Option<Vec<usize>> {
        if large[0] == large[1] {
            return Some(vec![edge]);
        }
        let [mut left, mut right] = large.map(|prime| self.vertex(prime));
        let (mut a, mut b) = (self.leader(left), self.leader(right));
        if a == b {
            return Some(self.cycle(edge, left, right));
        }
        if self.nodes[a].size < self.nodes[b].size {
            std::mem::swap(&mut a, &mut b);
            std::mem::swap(&mut left, &mut right);
        }
        self.nodes[b].leader = a;
        self.nodes[a].size += self.nodes[b].size;
        // Orient the smaller tree toward the new edge by reversing its parent path.
        let mut link = (left, edge);
        loop {
            let previous = self.nodes[right].parent.replace(link);
            let Some((parent, via)) = previous else { break };
            link = (right, via);
            right = parent;
        }
        None
    }

    fn cycle(&mut self, edge: usize, mut left: usize, mut right: usize) -> Vec<usize> {
        let mut path = vec![edge];
        loop {
            self.nodes[left].visit = Some((edge, path.len()));
            let Some((parent, via)) = self.nodes[left].parent else {
                break;
            };
            path.push(via);
            left = parent;
        }
        let left_len = path.len();
        loop {
            if let Some((visit, keep)) = self.nodes[right].visit
                && visit == edge
            {
                path.drain(keep..left_len);
                return path;
            }
            let (parent, via) = self.nodes[right]
                .parent
                .expect("paths in the same tree meet");
            path.push(via);
            right = parent;
        }
    }
}

pub(super) struct Collector<'a> {
    control: &'a dyn SieveControl,
    n: &'a BigUint,
    base: &'a [Prime],
    forest: Forest,
    relations: Vec<Relation>,
    cycles: Vec<Vec<usize>>,
    rows: Vec<Vec<usize>>,
    matrix: Option<gf2::Dependencies>,
    pub(super) counts: [usize; 3],
    pub(super) next_solve: usize,
}

impl<'a> Collector<'a> {
    pub(super) fn new(n: &'a BigUint, base: &'a [Prime], control: &'a dyn SieveControl) -> Self {
        Self {
            control,
            n,
            base,
            forest: Forest::default(),
            relations: Vec::new(),
            cycles: Vec::new(),
            rows: Vec::new(),
            matrix: (base.len() <= 4096).then(|| gf2::Dependencies::new(base.len() + 1)),
            counts: [0; 3],
            next_solve: base.len() + 65,
        }
    }

    pub(super) fn completed(&self) -> usize {
        self.cycles.len()
    }

    pub(super) fn add(&mut self, relation: Relation) -> Option<BigUint> {
        self.control.checkpoint()?;

        let per_relation = 2048 + self.n.bits() as usize * 4 + self.base.len() / 8;
        self.control
            .memory(1, (self.relations.len() + 1).saturating_mul(per_relation))?;
        let edge = self.relations.len();
        self.counts[relation.large.iter().filter(|&&p| p != 1).count()] += 1;
        let cycle = self.forest.insert(edge, relation.large);
        self.relations.push(relation);
        let cycle = cycle?;
        let mut columns = Vec::new();
        for &index in &cycle {
            let relation = &self.relations[index];
            if relation.negative {
                columns.push(0);
            }
            columns.extend(relation.factors.iter().filter_map(|&(column, exponent)| {
                (exponent % 2 != 0).then_some(column as usize + 1)
            }));
        }
        let columns = filter::sort_and_cancel(columns);
        let index = self.cycles.len();
        self.cycles.push(cycle);
        let Some(matrix) = &mut self.matrix else {
            self.rows.push(columns);
            return None;
        };
        let mut row = vec![0; (self.base.len() + 1).div_ceil(64)];
        for column in columns {
            gf2::toggle(&mut row, column);
        }
        let dependency = matrix.add(row, index, self.control)?;
        self.factor(gf2::set_bits(&dependency))
    }

    pub(super) fn solve(
        &mut self,
        threads: usize,
        mut timing: Option<&mut WallTimes>,
        final_batch: bool,
    ) -> Option<BigUint> {
        self.control.checkpoint()?;

        if self.matrix.is_some()
            || self.rows.len() < self.next_solve && !final_batch
            || self.rows.is_empty()
        {
            return None;
        }
        let mut clock = timing.is_some().then(Instant::now);
        self.next_solve = self.rows.len() + (self.base.len() / 20).max(64);
        let input: Vec<_> = self.rows.iter().map(Vec::as_slice).collect();
        let filtered =
            filter::prepare_rows(&input, self.base.len() + 1, true, Some(96), self.control)?;
        if let Some(timing) = timing.as_deref_mut() {
            let previous = timing.filter;
            record(&mut clock, &mut timing.filter);
            eprintln!(
                "siqs: filter completed={} core={}x{} matrix={}x{} seconds={:.3}",
                self.rows.len(),
                filtered.core_rows,
                filtered.core_columns,
                filtered.rows.len(),
                filtered.columns,
                (timing.filter - previous).as_secs_f64(),
            );
        }
        let kernel = wiedemann::kernel(
            &filtered.rows,
            filtered.columns,
            threads,
            self.rows.len() as u64,
            false,
            self.control,
        );
        if let Some(timing) = timing.as_deref_mut() {
            record(&mut clock, &mut timing.linear);
        }
        let kernel = kernel?;
        let factor = kernel.dependencies().find_map(|dependency| {
            let sources = dependency.flat_map(|row| filtered.rows[row].sources.iter().copied());
            let sources = filter::sort_and_cancel(sources.collect());
            self.factor(sources.into_iter())
        });
        if let Some(timing) = timing {
            record(&mut clock, &mut timing.extract);
        }
        factor
    }

    fn factor(&self, cycles: impl Iterator<Item = usize>) -> Option<BigUint> {
        self.control.checkpoint()?;

        let mut selected = vec![0; self.relations.len().div_ceil(64)];
        for cycle in cycles {
            for &edge in &self.cycles[cycle] {
                gf2::toggle(&mut selected, edge);
            }
        }
        let mut lhs = BigUint::one();
        let mut rhs = BigUint::one();
        let mut exponents = vec![0u64; self.base.len()];
        let mut large = HashMap::<u32, u64>::new();
        let mut negative = false;
        for index in gf2::set_bits(&selected) {
            let relation = &self.relations[index];
            lhs = (lhs * &relation.lhs) % self.n;
            negative ^= relation.negative;
            for &(column, count) in &relation.factors {
                exponents[column as usize] += u64::from(count);
            }
            for prime in relation.large.into_iter().filter(|&p| p != 1) {
                *large.entry(prime).or_default() += 1;
            }
        }
        debug_assert!(!negative);
        for (prime, exponent) in self.base.iter().map(|p| p.p).zip(exponents).chain(large) {
            debug_assert_eq!(exponent % 2, 0);
            match exponent / 2 {
                0 => (),
                1 => rhs = (rhs * prime) % self.n,
                power => rhs = (rhs * BigUint::from(prime).modpow(&power.into(), self.n)) % self.n,
            }
        }
        debug_assert_eq!((&lhs * &lhs) % self.n, (&rhs * &rhs) % self.n);
        let sum = &lhs + &rhs;
        let difference = if lhs >= rhs { lhs - rhs } else { rhs - lhs };
        [difference, sum]
            .iter()
            .map(|value| value.gcd(self.n))
            .find(|divisor| !divisor.is_one() && divisor != self.n)
    }
}

#[cfg(test)]
mod tests {
    use super::Forest;

    #[test]
    fn combines_double_large_prime_edges_after_rerooting_a_tree() {
        let mut forest = Forest::default();
        for (edge, endpoints) in [[1, 101], [101, 103], [107, 109], [109, 113], [103, 113]]
            .into_iter()
            .enumerate()
        {
            assert!(forest.insert(edge, endpoints).is_none());
        }
        let mut cycle = forest.insert(5, [1, 107]).unwrap();
        cycle.sort_unstable();
        assert_eq!(cycle, [0, 1, 2, 3, 4, 5]);
        let mut parallel = forest.insert(6, [109, 107]).unwrap();
        parallel.sort_unstable();
        assert_eq!(parallel, [2, 6]);
        assert_eq!(forest.insert(7, [127, 127]).unwrap(), [7]);
        assert_eq!(forest.insert(8, [1, 1]).unwrap(), [8]);
    }
}
