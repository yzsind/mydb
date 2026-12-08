use super::kernel::{Layout, Scores, score_mask};
use super::relations::Relation;
use super::timing::{WorkerTimes, record};
use super::{Family, LOG_SCALE, Prime, inverse, mul_mod, residue, signed_residue};
use crate::sieve_factor::SieveControl;
use crate::sieve_factor::gnfs::{
    finite::PrimeLookup,
    norm::{Cofactor, Norm, wide_coefficient},
    relations::split_cofactor,
};
use crypto_bigint::{U64, U256};
use num_bigint::{BigInt, BigUint};
use num_integer::Integer;
use num_traits::ToPrimitive;
use std::time::Instant;

pub(super) struct Sieve<'a> {
    control: &'a dyn SieveControl,
    n: &'a BigUint,
    kn: &'a BigInt,
    base: &'a [Prime],
    lookup: &'a PrimeLookup,
    layout: &'a Layout,
    large_limit: u32,
    cofactor_limit: u64,
    slack: i32,
    scores: Scores,
    first: Vec<u32>,
    second: Vec<u32>,
    markers: Vec<u32>,
    occupied: Vec<u64>,
    candidates: Vec<ScoredPosition>,
    trial: Vec<TrialCandidate>,
    pub(super) timing: Option<WorkerTimes>,
}

struct ScoredPosition {
    position: u32,
    threshold: u16,
    score: u8,
}

struct TrialCandidate {
    position: u32,
    negative: bool,
    value: Cofactor,
    factors: Vec<(u32, u32)>,
}

impl TrialCandidate {
    #[inline]
    fn hit(&mut self, index: usize) {
        self.factors.push((index as u32, 0));
    }
}

impl<'a> Sieve<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        n: &'a BigUint,
        kn: &'a BigInt,
        base: &'a [Prime],
        lookup: &'a PrimeLookup,
        layout: &'a Layout,
        large_limit: u32,
        cofactor_limit: u64,
        control: &'a dyn SieveControl,
    ) -> Self {
        Self {
            control,
            n,
            kn,
            base,
            lookup,
            layout,
            large_limit,
            cofactor_limit,
            slack: ((cofactor_limit as f64).log2() * LOG_SCALE).ceil() as i32 + 6,
            scores: Scores::new(layout),
            first: vec![0; base.len()],
            second: vec![0; base.len()],
            markers: vec![0; layout.length],
            occupied: vec![0; layout.length.div_ceil(64) + 1],
            candidates: Vec::new(),
            trial: Vec::new(),
            timing: None,
        }
    }

    pub(super) fn linear(&mut self, a: &BigInt, b: &BigInt) -> Vec<Relation> {
        let clock = self.timing.is_some().then(Instant::now);
        self.initial_roots(b, &vec![1; self.base.len()]);
        let mut relations = Vec::new();
        self.polynomial(a, b, &[], 1, &mut relations, clock);
        relations
    }

    pub(super) fn family(&mut self, family: Family, stride: u32) -> Vec<Relation> {
        let mut clock = self.timing.is_some().then(Instant::now);
        let Family {
            a,
            indices,
            polynomials,
        } = family;
        // CRT gives B² = kN modulo A. Odd B is represented modulo 2A for stride two.
        let components: Vec<BigUint> = indices
            .iter()
            .map(|&index| {
                let Prime { p, root } = self.base[index];
                let quotient = &a / p;
                let gamma = mul_mod(root, inverse(residue(&quotient, p), p), p);
                quotient * gamma
            })
            .collect();
        let step = &a * stride;
        let inverses: Vec<_> = self
            .base
            .iter()
            .map(|item| inverse(residue(&step, item.p), item.p))
            .collect();
        let mut b = components.iter().sum::<BigUint>() % &a;
        if stride == 2 && b.is_even() {
            b += &a;
        }
        let mut b = BigInt::from(b);
        let deltas: Vec<_> = components
            .iter()
            .map(|term| (term << 1usize) % &step)
            .collect();
        // All odd-prime roots move by delta/(stride*A) modulo p.
        let shifts: Vec<Vec<i32>> = deltas
            .iter()
            .map(|delta| {
                self.base
                    .iter()
                    .zip(&inverses)
                    .map(|(item, &inv)| mul_mod(residue(delta, item.p), inv, item.p) as i32)
                    .collect()
            })
            .collect();
        let deltas: Vec<_> = deltas.into_iter().map(BigInt::from).collect();
        let (a, step) = (BigInt::from(a), BigInt::from(step));
        self.initial_roots(&b, &inverses);
        let mut relations = Vec::new();
        for index in 0..polynomials {
            if self.control.checkpoint().is_none() {
                return Vec::new();
            }
            if index > 0 {
                let flip = index.trailing_zeros() as usize;
                let delta = &deltas[flip];
                if (index ^ (index >> 1)) & (1 << flip) != 0 {
                    b -= delta;
                    let wrap = b < BigInt::ZERO;
                    if wrap {
                        b += &step;
                    }
                    self.shift_roots::<true>(&shifts[flip], -i32::from(wrap));
                } else {
                    b += delta;
                    let wrap = b >= step;
                    if wrap {
                        b -= &step;
                    }
                    self.shift_roots::<false>(&shifts[flip], i32::from(wrap));
                }
            }
            self.polynomial(&a, &b, &indices, stride, &mut relations, clock);
            clock = self.timing.is_some().then(Instant::now);
        }
        relations
    }

    fn initial_roots(&mut self, b: &BigInt, inverses: &[u32]) {
        for (index, (item, &inv)) in self.base.iter().zip(inverses).enumerate() {
            let p = item.p;
            let b = residue(b.magnitude(), p);
            let half = self.layout.half_mod[index];
            let root = |target: u32| (mul_mod((target + p - b) % p, inv, p) + half) % p;
            self.first[index] = root(item.root);
            self.second[index] = root((p - item.root) % p);
        }
    }

    #[inline(never)]
    fn shift_roots<const ADD_SHIFT: bool>(&mut self, shifts: &[i32], wrap: i32) {
        let move_roots = |roots: &mut [u32]| {
            for ((root, &p), &shift) in roots.iter_mut().zip(&self.layout.primes).zip(shifts) {
                let p = p as i32;
                let moved = *root as i32
                    + if ADD_SHIFT {
                        shift + wrap
                    } else {
                        wrap - shift
                    };
                let adjustment = p * (i32::from(moved < 0) - i32::from(moved >= p));
                *root = (moved + adjustment) as u32;
            }
        };
        move_roots(&mut self.first);
        move_roots(&mut self.second);
    }

    fn polynomial(
        &mut self,
        a: &BigInt,
        b: &BigInt,
        indices: &[usize],
        stride: u32,
        relations: &mut Vec<Relation>,
        mut clock: Option<Instant>,
    ) {
        if self.control.checkpoint().is_none() {
            return;
        }

        let half = self.layout.length / 2;
        let (linear, constant) = if stride == 2 {
            (b.clone(), ((b * b - self.kn) / a) >> 2usize)
        } else {
            (b << 1usize, (b * b - self.kn) / a)
        };
        // When a prime divides A, the normalized polynomial is linear modulo p.
        for &index in indices {
            let p = self.base[index].p;
            let root = mul_mod(
                (p - signed_residue(&constant, p)) % p,
                inverse(signed_residue(&linear, p), p),
                p,
            );
            let pos = (root + self.layout.half_mod[index]) % p;
            self.first[index] = pos;
            self.second[index] = pos;
        }
        if stride == 2 {
            // A and B are odd, and the constant is even, so both parities are roots.
            self.first[0] = 0;
            self.second[0] = 1;
        }
        let norm_bits = Polynomial::bound(a, &linear, &constant, half);
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.roots);
        }
        let singular_end = self
            .layout
            .singular_end
            .max(indices.last().map_or(0, |&i| i + 1));
        self.scores.mark(
            self.layout,
            &self.first,
            &self.second,
            norm_bits,
            singular_end,
        );
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.mark);
        }
        self.find_candidates(a, &linear, &constant);
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.scan);
            timing.candidates += self.candidates.len();
        }
        if self.candidates.is_empty() {
            return;
        }
        self.strip_small(&Polynomial::new(a, &linear, &constant, norm_bits));
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.small);
            timing.resieved += self.trial.len();
        }
        if self.trial.is_empty() {
            return;
        }
        self.resieve();
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.resieve);
        }
        let lower = self.base.last().unwrap().p;
        for mut candidate in self.trial.drain(..) {
            let position = candidate.position as usize;
            self.markers[position] = 0;
            self.occupied[position / 64] &= !(1 << (position % 64));
            // The resieve records exact hits. Divide them out together now.
            for (column, exponent) in &mut candidate.factors {
                if *exponent == 0 {
                    *exponent = candidate.value.strip(self.layout.primes[*column as usize]) as u32;
                    debug_assert!(*exponent > 0);
                }
            }
            let Some(leftover) = candidate
                .value
                .to_u64()
                .filter(|&value| value <= self.cofactor_limit)
            else {
                continue;
            };
            let Some(large) = split_cofactor(leftover, lower, self.large_limit, true, self.lookup)
            else {
                continue;
            };
            let x = i64::from(candidate.position) - half as i64;
            let mut lhs = (a * (x * i64::from(stride)) + b).into_parts().1 % self.n;
            if stride == 2 {
                if lhs.is_odd() {
                    lhs += self.n;
                }
                lhs >>= 1usize;
            }
            candidate
                .factors
                .extend(indices.iter().map(|&column| (column as u32, 1)));
            if relations.len().is_multiple_of(64)
                && self
                    .control
                    .memory(
                        5,
                        (relations.len() + 64).saturating_mul(2048 + self.n.bits() as usize * 4),
                    )
                    .is_none()
            {
                return;
            }
            relations.push(Relation {
                lhs,
                negative: candidate.negative,
                factors: candidate.factors,
                large: large.map(|p| p.unwrap_or(1)),
            });
        }
        if let Some(timing) = &mut self.timing {
            record(&mut clock, &mut timing.cofactor);
        }
    }

    #[inline(never)]
    fn find_candidates(&mut self, a: &BigInt, b: &BigInt, c: &BigInt) {
        if self.control.checkpoint().is_none() {
            return;
        }

        self.candidates.clear();
        let half = (self.layout.length / 2) as f64;
        let (Some(a), Some(b), Some(c)) = (a.to_f64(), b.to_f64(), c.to_f64()) else {
            return;
        };
        if !(a.is_finite() && b.is_finite() && c.is_finite()) {
            return;
        }
        let vertex = -b / (2.0 * a);
        let evaluate = |x: f64| (a * x + b) * x + c;
        let threshold = |magnitude: f64| {
            let exponent = ((magnitude.to_bits() >> 52) & 0x7ff) as i32 - 1023;
            (((exponent * 5) >> 2) - self.slack).max(0) as u16
        };
        let allowance = self.layout.small_allowance as u16;
        const BLOCK: usize = 512;
        for (block, scores) in self.scores.logical(self.layout).chunks(BLOCK).enumerate() {
            let offset = block * BLOCK;
            let left = offset as f64 - half;
            let right = left + (scores.len() - 1) as f64;
            let low = evaluate(vertex.clamp(left, right));
            let high = evaluate(left).max(evaluate(right));
            let magnitude = if low > 0.0 { low } else { (-high).max(0.0) };
            let floor = threshold(magnitude).saturating_sub(allowance).min(255) as u8;
            for (group, lanes) in scores.as_chunks::<64>().0.iter().enumerate() {
                // A fixed-size maximum vectorizes and skips almost all groups.
                if lanes.iter().copied().fold(0u8, u8::max) < floor {
                    continue;
                }
                for (word, bytes) in lanes.as_chunks::<8>().0.iter().enumerate() {
                    let mut mask = score_mask(u64::from_le_bytes(*bytes), floor);
                    while mask != 0 {
                        let lane = (mask.trailing_zeros() / 8) as usize;
                        mask &= mask - 1;
                        let index = 64 * group + 8 * word + lane;
                        let exact = threshold(evaluate(left + index as f64).abs());
                        let score = bytes[lane];
                        if score == 255 || u16::from(score) + allowance >= exact {
                            self.candidates.push(ScoredPosition {
                                position: (offset + index) as u32,
                                threshold: exact,
                                score,
                            });
                        }
                    }
                }
            }
        }
    }

    #[inline(never)]
    fn strip_small(&mut self, polynomial: &Polynomial<'_>) {
        if self.control.checkpoint().is_none() {
            return;
        }

        self.trial.clear();
        let mut small = Vec::new();
        for &ScoredPosition {
            position,
            threshold,
            score,
        } in &self.candidates
        {
            let x = i64::from(position) - (self.layout.length / 2) as i64;
            let (negative, mut value) = polynomial.norm(x).into_parts();
            let mut corrected = u32::from(score);
            small.clear();
            for column in 0..self.layout.small_end {
                let rem = self.layout.remainder(position, column);
                if rem == self.first[column] || rem == self.second[column] {
                    let count = value.strip(self.layout.primes[column]) as u32;
                    debug_assert!(count != 0);
                    corrected += count * u32::from(self.layout.weights[column]);
                    small.push((column as u32, count));
                }
            }
            if score == 255 || corrected >= u32::from(threshold) {
                let index = position as usize;
                self.markers[index] = self.trial.len() as u32 + 1;
                self.occupied[index / 64] |= 1 << (index % 64);
                let mut factors = Vec::with_capacity(small.len() + 12);
                factors.extend_from_slice(&small);
                self.trial.push(TrialCandidate {
                    position,
                    negative,
                    value,
                    factors,
                });
            }
        }
    }

    #[inline(never)]
    fn resieve(&mut self) {
        if self.control.checkpoint().is_none() {
            return;
        }

        let count = self.trial.len();
        let start = self.layout.small_end;
        let single = self.layout.one_hit_start;
        let direct =
            start + self.layout.root_hits[start..single].partition_point(|&hits| hits >= count);
        let short = self.layout.two_hit_start.min(direct);
        for candidate in &mut self.trial {
            let x = candidate.position;
            for column in start..short {
                let rem = self.layout.remainder(x, column);
                if rem == self.first[column] || rem == self.second[column] {
                    candidate.hit(column);
                }
            }
            // For these primes a candidate needs at most one subtraction.
            let mut column = short;
            while column + 16 <= direct {
                let matches: [bool; 16] = std::array::from_fn(|i| {
                    let p = self.layout.primes[column + i];
                    let rem = x - p * u32::from(x >= p);
                    rem == self.first[column + i] || rem == self.second[column + i]
                });
                if matches.iter().any(|&hit| hit) {
                    for (i, hit) in matches.into_iter().enumerate() {
                        if hit {
                            candidate.hit(column + i);
                        }
                    }
                }
                column += 16;
            }
            for column in column..direct {
                let p = self.layout.primes[column];
                let rem = x - p * u32::from(x >= p);
                if rem == self.first[column] || rem == self.second[column] {
                    candidate.hit(column);
                }
            }
        }
        for column in direct..single {
            let p = self.layout.primes[column];
            let (first, second) = (self.first[column], self.second[column]);
            self.progression(column, p, first);
            if first != second {
                self.progression(column, p, second);
            }
        }
        if count <= 4 {
            self.match_single_hits(single);
        } else {
            self.resieve_single_hits(single);
        }
    }

    #[inline(never)]
    fn match_single_hits(&mut self, start: usize) {
        const LANES: usize = 16;
        let (first, first_tail) = self.first[start..].as_chunks::<LANES>();
        let (second, second_tail) = self.second[start..].as_chunks::<LANES>();
        for candidate in &mut self.trial {
            let position = candidate.position;
            for (block, (a, b)) in first.iter().zip(second).enumerate() {
                let matches: [u32; LANES] =
                    std::array::from_fn(|i| u32::from((position == a[i]) | (position == b[i])));
                if matches.iter().copied().fold(0, |mask, hit| mask | hit) != 0 {
                    for (i, hit) in matches.into_iter().enumerate() {
                        if hit != 0 {
                            candidate.hit(start + block * LANES + i);
                        }
                    }
                }
            }
            let tail_start = start + first.len() * LANES;
            for (i, (&a, &b)) in first_tail.iter().zip(second_tail).enumerate() {
                if position == a || position == b {
                    candidate.hit(tail_start + i);
                }
            }
        }
    }

    #[inline(never)]
    fn resieve_single_hits(&mut self, start: usize) {
        let end = self.layout.length;
        let occupied = &self.occupied;
        // The extra zero word is the sentinel for roots past the interval.
        let get_bit = |root: u32| -> u64 {
            let root = (root as usize).min(end);
            (occupied[root / 64] >> (root % 64)) & 1
        };
        for (index, (&first, &second)) in self.first[start..]
            .iter()
            .zip(&self.second[start..])
            .enumerate()
        {
            let first_hit = get_bit(first);
            let second_hit = get_bit(second);
            if first_hit | second_hit == 0 {
                continue;
            }
            let column = start + index;
            if first_hit != 0 {
                self.trial[self.markers[first as usize] as usize - 1].hit(column);
            }
            if second_hit != 0 && second != first {
                self.trial[self.markers[second as usize] as usize - 1].hit(column);
            }
        }
    }

    #[inline]
    fn progression(&mut self, column: usize, p: u32, root: u32) {
        let mut position = root as usize;
        while position < self.markers.len() {
            let marker = self.markers[position];
            if marker != 0 {
                self.trial[marker as usize - 1].hit(column);
            }
            position += p as usize;
        }
    }
}

enum Polynomial<'a> {
    Word([i128; 3]),
    Wide([U256; 3]),
    Big([&'a BigInt; 3]),
}

impl<'a> Polynomial<'a> {
    fn bound(a: &BigInt, b: &BigInt, c: &BigInt, half: usize) -> u64 {
        let x_bits = u64::from(half.ilog2()) + 1;
        (a.bits() + 2 * x_bits).max(b.bits() + x_bits).max(c.bits()) + 2
    }

    fn new(a: &'a BigInt, b: &'a BigInt, c: &'a BigInt, bound: u64) -> Self {
        let coefficients = [a, b, c];
        if bound <= 127 {
            Self::Word(coefficients.map(|value| value.to_i128().unwrap()))
        } else if bound <= 255 {
            Self::Wide(coefficients.map(wide_coefficient))
        } else {
            Self::Big(coefficients)
        }
    }

    #[inline]
    fn norm(&self, x: i64) -> Norm {
        match self {
            Self::Word([a, b, c]) => {
                let x = i128::from(x);
                Norm::Word((a * x + b) * x + c)
            }
            Self::Wide([a, b, c]) => {
                let word = U64::from_u64(x.unsigned_abs());
                let ax = a.wrapping_mul(&word);
                let axb = if x < 0 {
                    b.wrapping_sub(&ax)
                } else {
                    b.wrapping_add(&ax)
                };
                let product = axb.wrapping_mul(&word);
                let result = if x < 0 {
                    c.wrapping_sub(&product)
                } else {
                    c.wrapping_add(&product)
                };
                let negative = result.bit_width_vartime() == 256;
                let magnitude = if negative {
                    result.wrapping_neg()
                } else {
                    result
                };
                Norm::Wide {
                    negative,
                    magnitude,
                }
            }
            Self::Big([a, b, c]) => Norm::Big((*a * x + *b) * x + *c),
        }
    }
}
