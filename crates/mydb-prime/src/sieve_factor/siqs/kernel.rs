//! Cache-local score marking and bytewise candidate scanning.

use super::{LOG_SCALE, Prime};

const DENSE_BLOCK: usize = 64 * 1024;
const SINK_BYTES: usize = 2048;
const HIGH: u64 = 0x8080_8080_8080_8080;
const BYTE_ONES: u64 = 0x0101_0101_0101_0101;

pub(super) struct Layout {
    pub(super) length: usize,
    pub(super) primes: Vec<u32>,
    pub(super) weights: Vec<u8>,
    pub(super) half_mod: Vec<u32>,
    pub(super) reciprocal: Vec<u32>,
    pub(super) root_hits: Vec<usize>,
    pub(super) small_end: usize,
    pub(super) small_allowance: i32,
    score_per_bit: f64,
    dense_end: usize,
    pub(super) two_hit_start: usize,
    pub(super) one_hit_start: usize,
    fixed: [usize; 5],
    pub(super) singular_end: usize,
    block_step: Vec<u32>,
    one_hit_weights: Vec<(usize, usize, u8)>,
}

impl Layout {
    pub(super) fn new(base: &[Prime], half: usize) -> Self {
        let length = 2 * half;
        assert!(length.is_multiple_of(64));
        let small_bound = if base.len() >= 4096 { 401 } else { 17 };
        let small_end = base.partition_point(|item| item.p < small_bound);
        let dense_end = base.partition_point(|item| item.p as usize <= DENSE_BLOCK / 4);
        let two_hit_start = base.partition_point(|item| item.p as usize <= length / 2);
        let one_hit_start = base.partition_point(|item| (item.p as usize) < length);
        let fixed = [6, 5, 4, 3, 2]
            .map(|hits| base.partition_point(|item| item.p as usize <= (length - 1) / hits));
        let singular_end = base
            .iter()
            .rposition(|item| item.p == 2 || item.root == 0)
            .map_or(0, |i| i + 1);
        let weights: Vec<_> = base
            .iter()
            .map(|item| (f64::from(item.p).log2() * LOG_SCALE).round() as u8)
            .collect();
        let mut one_hit_weights = Vec::new();
        let mut start = one_hit_start;
        for run in weights[one_hit_start..].chunk_by(u8::eq) {
            let end = start + run.len();
            one_hit_weights.push((start, end, run[0]));
            start = end;
        }
        // Every marked prime occurs at most once, so their product divides |g(x)|.
        let score_per_bit = base[small_end..]
            .iter()
            .zip(&weights[small_end..])
            .fold(0f64, |bound, (item, &weight)| {
                bound.max(f64::from(weight) / f64::from(item.p).log2())
            });
        Self {
            length,
            primes: base.iter().map(|item| item.p).collect(),
            weights,
            score_per_bit,
            half_mod: base
                .iter()
                .map(|item| (half % item.p as usize) as u32)
                .collect(),
            reciprocal: base
                .iter()
                .map(|item| ((1u64 << 32) / u64::from(item.p)) as u32)
                .collect(),
            root_hits: base
                .iter()
                .map(|item| length.div_ceil(item.p as usize) * 2)
                .collect(),
            small_end,
            small_allowance: (LOG_SCALE * if small_bound == 401 { 23.0 } else { 14.0 }).ceil()
                as i32,
            dense_end,
            two_hit_start,
            one_hit_start,
            fixed,
            singular_end,
            one_hit_weights,
            block_step: base[small_end..dense_end]
                .iter()
                .map(|item| (DENSE_BLOCK % item.p as usize) as u32)
                .collect(),
        }
    }

    #[inline]
    pub(super) fn remainder(&self, position: u32, column: usize) -> u32 {
        let p = self.primes[column];
        let quotient = ((u64::from(position) * u64::from(self.reciprocal[column])) >> 32) as u32;
        let rem = position - quotient * p;
        rem - p * u32::from(rem >= p)
    }
}

pub(super) struct Scores {
    bytes: Vec<u8>,
    block_roots: Vec<[u32; 2]>,
}

impl Scores {
    pub(super) fn new(layout: &Layout) -> Self {
        Self {
            bytes: vec![0; layout.length + SINK_BYTES],
            block_roots: vec![[0; 2]; layout.block_step.len()],
        }
    }

    pub(super) fn logical(&self, layout: &Layout) -> &[u8] {
        &self.bytes[..layout.length]
    }

    #[inline(never)]
    pub(super) fn mark(
        &mut self,
        layout: &Layout,
        roots: &[u32],
        other: &[u32],
        norm_bits: u64,
        singular_end: usize,
    ) {
        if layout.score_per_bit * (norm_bits as f64) < 254.0 {
            self.mark_inner::<false>(layout, roots, other, singular_end);
        } else {
            self.mark_inner::<true>(layout, roots, other, singular_end);
        }
    }

    #[inline(never)]
    fn mark_inner<const SATURATE: bool>(
        &mut self,
        layout: &Layout,
        roots: &[u32],
        other: &[u32],
        singular_end: usize,
    ) {
        let length = layout.length;
        self.bytes[..length].fill(0);
        let start = layout.small_end;
        let dense_end = layout.dense_end.min(layout.fixed[0]);
        if length > DENSE_BLOCK {
            let count = dense_end - start;
            let block_roots = &mut self.block_roots[..count];
            for ((pair, &first), &second) in block_roots
                .iter_mut()
                .zip(&roots[start..])
                .zip(&other[start..])
            {
                *pair = [first, second];
            }
            for block in self.bytes[..length].chunks_mut(DENSE_BLOCK) {
                for (row, ((&prime, &weight), &step)) in block_roots.iter_mut().zip(
                    layout.primes[start..dense_end]
                        .iter()
                        .zip(&layout.weights[start..dense_end])
                        .zip(&layout.block_step),
                ) {
                    mark_pair::<SATURATE>(
                        block,
                        prime as usize,
                        weight,
                        row[0] as usize,
                        row[1] as usize,
                    );
                    *row = row.map(|root| root + prime * u32::from(root < step) - step);
                }
            }
        }
        let start = if length > DENSE_BLOCK {
            dense_end
        } else {
            start
        };
        for (((&prime, &weight), &first), &second) in layout.primes[start..layout.fixed[0]]
            .iter()
            .zip(&layout.weights[start..])
            .zip(&roots[start..])
            .zip(&other[start..])
        {
            mark_pair::<SATURATE>(
                &mut self.bytes[..length],
                prime as usize,
                weight,
                first as usize,
                second as usize,
            );
        }
        let (all_first, all_second) = (roots, other);
        let roots =
            |start: usize, end: usize| all_first[start..end].iter().zip(&all_second[start..end]);
        let [six, five, four, three, two] = layout.fixed;
        let one = layout.one_hit_start;
        self.mark_fixed::<SATURATE, 6>(layout, roots(six, five), six, five, singular_end);
        self.mark_fixed::<SATURATE, 5>(layout, roots(five, four), five, four, singular_end);
        self.mark_fixed::<SATURATE, 4>(layout, roots(four, three), four, three, singular_end);
        self.mark_fixed::<SATURATE, 3>(layout, roots(three, two), three, two, singular_end);
        self.mark_fixed::<SATURATE, 2>(layout, roots(two, one), two, one, singular_end);
        self.mark_single_hits::<SATURATE>(layout, all_first, all_second, singular_end);
    }

    #[inline(always)]
    fn mark_fixed<'r, const SATURATE: bool, const COUNT: usize>(
        &mut self,
        layout: &Layout,
        roots: impl Iterator<Item = (&'r u32, &'r u32)>,
        start: usize,
        end: usize,
        singular_end: usize,
    ) {
        let length = layout.length;
        for (i, ((&prime, &weight), (&first, &second))) in layout.primes[start..end]
            .iter()
            .zip(&layout.weights[start..end])
            .zip(roots)
            .enumerate()
        {
            let sink = length + ((2 * i) & (SINK_BYTES - 2));
            let (first, second, prime) = (first as usize, second as usize, prime as usize);
            for step in 0..COUNT - 1 {
                add_score::<SATURATE>(&mut self.bytes[first + step * prime], weight);
            }
            self.sparse_hit::<SATURATE>(first + (COUNT - 1) * prime, weight, length, sink);
            if start + i >= singular_end || first != second {
                for step in 0..COUNT - 1 {
                    add_score::<SATURATE>(&mut self.bytes[second + step * prime], weight);
                }
                self.sparse_hit::<SATURATE>(second + (COUNT - 1) * prime, weight, length, sink + 1);
            }
        }
    }

    #[inline(never)]
    fn mark_single_hits<const SATURATE: bool>(
        &mut self,
        layout: &Layout,
        first: &[u32],
        second: &[u32],
        singular_end: usize,
    ) {
        let length = layout.length;
        let start = layout.one_hit_start;
        let distinct = singular_end.max(start);
        for (i, ((&weight, &a), &b)) in layout.weights[start..distinct]
            .iter()
            .zip(&first[start..distinct])
            .zip(&second[start..distinct])
            .enumerate()
        {
            let sink = length + ((2 * i) & (SINK_BYTES - 2));
            self.sparse_hit::<SATURATE>(a as usize, weight, length, sink);
            if a != b {
                self.sparse_hit::<SATURATE>(b as usize, weight, length, sink + 1);
            }
        }
        for &(begin, end, weight) in &layout.one_hit_weights {
            let begin = begin.max(distinct);
            if begin >= end {
                continue;
            }
            let (a, a_tail) = first[begin..end].as_chunks::<4>();
            let (b, b_tail) = second[begin..end].as_chunks::<4>();
            for (group, (a, b)) in a.iter().zip(b).enumerate() {
                let sink = length + ((8 * group) & (SINK_BYTES - 8));
                for i in 0..4 {
                    self.sparse_hit::<SATURATE>(a[i] as usize, weight, length, sink + 2 * i);
                    self.sparse_hit::<SATURATE>(b[i] as usize, weight, length, sink + 2 * i + 1);
                }
            }
            for (i, (&a, &b)) in a_tail.iter().zip(b_tail).enumerate() {
                let sink = length + 2 * i;
                self.sparse_hit::<SATURATE>(a as usize, weight, length, sink);
                self.sparse_hit::<SATURATE>(b as usize, weight, length, sink + 1);
            }
        }
    }

    #[inline]
    fn sparse_hit<const SATURATE: bool>(
        &mut self,
        position: usize,
        weight: u8,
        length: usize,
        sink: usize,
    ) {
        let index = if position < length { position } else { sink };
        add_score::<SATURATE>(&mut self.bytes[index], weight);
    }
}

#[inline]
fn mark_pair<const SATURATE: bool>(
    scores: &mut [u8],
    prime: usize,
    weight: u8,
    mut first: usize,
    mut second: usize,
) {
    if second < first {
        std::mem::swap(&mut first, &mut second);
    }
    if first != second {
        while second + prime < scores.len() {
            add_score::<SATURATE>(&mut scores[first], weight);
            add_score::<SATURATE>(&mut scores[second], weight);
            add_score::<SATURATE>(&mut scores[first + prime], weight);
            add_score::<SATURATE>(&mut scores[second + prime], weight);
            first += 2 * prime;
            second += 2 * prime;
        }
        while second < scores.len() {
            add_score::<SATURATE>(&mut scores[second], weight);
            second += prime;
        }
    }
    while first < scores.len() {
        add_score::<SATURATE>(&mut scores[first], weight);
        first += prime;
    }
}

#[inline]
fn add_score<const SATURATE: bool>(cell: &mut u8, weight: u8) {
    *cell = if SATURATE {
        cell.saturating_add(weight)
    } else {
        cell.wrapping_add(weight)
    };
}

/// One high bit per byte that reaches `floor`. The additions never carry
/// between bytes because the source high bits are masked out before adding.
#[inline]
pub(super) fn score_mask(word: u64, floor: u8) -> u64 {
    let biased = (word & !HIGH) + u64::from(128 - (floor & 127)) * BYTE_ONES;
    if floor < 128 {
        (word | biased) & HIGH
    } else {
        word & biased & HIGH
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytewise_threshold_matches_scalar_at_both_score_boundaries() {
        for floor in 0..=255u8 {
            let bytes = [
                0,
                floor.saturating_sub(1),
                floor,
                floor.saturating_add(1),
                127,
                128,
                254,
                255,
            ];
            let bits = score_mask(u64::from_le_bytes(bytes), floor);
            for (lane, value) in bytes.into_iter().enumerate() {
                assert_eq!(bits & (0x80 << (8 * lane)) != 0, value >= floor);
            }
        }
    }

    #[test]
    fn marking_matches_the_scalar_progressions_across_blocks_and_sparse_tiers() {
        let base: Vec<_> = [
            2, 13, 409, 1021, 4099, 22003, 26251, 32771, 45007, 65537, 83047, 131071, 131101,
            250007,
        ]
        .into_iter()
        .map(|p| Prime { p, root: 1 })
        .collect();
        let layout = Layout::new(&base, 65_536);
        let mut scores = Scores::new(&layout);
        let roots = [
            0, 1, 402, 1020, 42, 1, 26250, 1400, 42, 24, 82000, 81000, 19, 220000,
        ];
        let other = [
            1, 1, 402, 3, 820, 22002, 0, 30000, 45006, 64000, 9000, 23, 131100, 65535,
        ];
        let mut expected = vec![0u8; layout.length];
        for (column, item) in base.iter().enumerate().skip(layout.small_end) {
            let (first, second) = (roots[column], other[column]);
            for root in [first, second]
                .into_iter()
                .take(if first == second { 1 } else { 2 })
            {
                for i in (root as usize..layout.length).step_by(item.p as usize) {
                    expected[i] = expected[i].saturating_add(layout.weights[column]);
                }
            }
        }
        for norm_bits in [127, 512] {
            for singular_end in [3, base.len()] {
                scores.mark(&layout, &roots, &other, norm_bits, singular_end);
                assert_eq!(scores.logical(&layout), expected);
            }
        }
    }
}
