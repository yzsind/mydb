use num_integer::Integer;

const LOG_SCALE: f64 = 1024.0;
// Switch medium moduli to buckets so each row touches only actual hits.
const DIRECT_SIEVE_LIMIT: usize = 384;

pub(super) fn prime_weight(prime: u32) -> u16 {
    (f64::from(prime).ln() * LOG_SCALE).ceil() as u16
}

pub(super) fn score_floor(log: f32) -> u32 {
    (f64::from(log) * LOG_SCALE).ceil() as u32
}

#[inline]
pub(super) fn log_score(score: u32) -> f32 {
    // A saturated score is an upper bound. Exact division still decides
    // whether the point qualifies as a relation.
    if score == u32::MAX {
        f32::INFINITY
    } else {
        score as f32 * (1.0 / LOG_SCALE as f32)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Root {
    modulus: i64,
    a: i64,
    b: i64,
    reciprocal: u64,
    prime: u32,
    weight: u16,
}

impl Root {
    pub(super) fn new(modulus: i64, a: i64, b: i64, prime: u32, weight: u16) -> Self {
        Self {
            modulus,
            a,
            b,
            reciprocal: u64::MAX / modulus as u64,
            prime,
            weight,
        }
    }

    #[inline]
    fn remainder(self, value: i64) -> i64 {
        let unsigned = value.unsigned_abs();
        // The reciprocal rounds down, so the quotient can be short by
        // at most one and the correction is a single subtraction.
        let quotient = ((u128::from(unsigned) * u128::from(self.reciprocal)) >> 64) as u64;
        let reduced = unsigned - quotient * self.modulus as u64;
        let reduced = if reduced < self.modulus as u64 {
            reduced as i64
        } else {
            reduced as i64 - self.modulus
        };
        if value < 0 && reduced != 0 {
            self.modulus - reduced
        } else {
            reduced
        }
    }
}

#[derive(Clone, Copy)]
struct Vector {
    a: i64,
    b: i64,
}

impl Vector {
    fn dot(self, rhs: Self, skew: i64) -> i64 {
        self.a * rhs.a + (skew * self.b) * (skew * rhs.b)
    }
}

fn reduce_basis(mut u: Vector, mut v: Vector, skew: i64) -> (Vector, Vector) {
    loop {
        let mut norm = u.dot(u, skew);
        if v.dot(v, skew) < norm {
            std::mem::swap(&mut u, &mut v);
            norm = u.dot(u, skew);
        }
        let dot = v.dot(u, skew);
        if 2 * dot.abs() <= norm {
            return (u, v);
        }
        let quotient = dot.signum() * ((dot.abs() + norm / 2) / norm);
        v.a -= quotient * u.a;
        v.b -= quotient * u.b;
    }
}

pub(super) struct Lattice<'a> {
    u: Vector,
    v: Vector,
    row: usize,
    area: SieveArea,
    rational: RowSieve<'a>,
    algebraic: RowSieve<'a>,
}

#[derive(Clone, Copy)]
pub(super) struct SieveArea {
    pub(super) radius: i64,
    pub(super) height: i64,
    pub(super) adapt: bool,
}

impl SieveArea {
    pub(super) fn for_determinant(self, reference: u32, q: u32) -> Self {
        let scale = (f64::from(reference.min(q)) / f64::from(q)).sqrt();
        Self {
            radius: ((self.radius as f64 * scale) as i64).max(8),
            height: ((self.height as f64 * scale) as i64).max(8),
            adapt: true,
        }
    }

    fn for_basis(self, u: Vector, v: Vector, skew: i64) -> Self {
        if !self.adapt {
            return self;
        }
        // Keep the work per q roughly constant while balancing the two
        // extents in the polynomial's skewed metric.
        let area = self.radius * self.height;
        let aspect = (v.dot(v, skew) as f64 / u.dot(u, skew) as f64).sqrt();
        let radius =
            ((area as f64 * aspect).sqrt().round() as i64).clamp(8, super::MAX_RADIUS as i64);
        let height = (area / radius).clamp(8, super::MAX_RADIUS as i64);
        Self {
            radius,
            height,
            ..self
        }
    }
}

impl<'a> Lattice<'a> {
    pub(super) fn new(
        q: u32,
        root: u32,
        skew: i64,
        area: SieveArea,
        rational: &[Root],
        algebraic: &[Root],
        workspace: &'a mut LatticeWorkspace,
    ) -> Self {
        // Every (a,b) in this determinant-q lattice satisfies a = root*b (mod q).
        let (u, v) = reduce_basis(
            Vector {
                a: i64::from(q),
                b: 0,
            },
            Vector {
                a: i64::from(root),
                b: 1,
            },
            skew,
        );
        let area = area.for_basis(u, v, skew);
        Self {
            u,
            v,
            row: 0,
            area,
            rational: RowSieve::new(u, v, area, rational, &mut workspace.rational),
            algebraic: RowSieve::new(u, v, area, algebraic, &mut workspace.algebraic),
        }
    }

    pub(super) fn area(&self) -> SieveArea {
        self.area
    }

    pub(super) fn row_start(&self, v: i64) -> (i64, i64) {
        let u = -self.area.radius;
        (u * self.u.a + v * self.v.a, u * self.u.b + v * self.v.b)
    }

    pub(super) fn row_step(&self) -> (i64, i64) {
        (self.u.a, self.u.b)
    }

    pub(super) fn point_bounds(&self, radius: i64, height: i64) -> (u64, u64) {
        let bound =
            |u: i64, v: i64| u.unsigned_abs() * radius as u64 + v.unsigned_abs() * height as u64;
        (bound(self.u.a, self.v.a), bound(self.u.b, self.v.b))
    }

    pub(super) fn sieve_next_row(&mut self, rational: &mut [u32], algebraic: &mut [u32]) {
        self.rational.mark_row(self.row, rational);
        self.algebraic.mark_row(self.row, algebraic);
        self.row += 1;
    }

    pub(super) fn rational_factors(
        &self,
        slots: &[usize],
        positions: &[usize],
        scratch: &mut Vec<Vec<u32>>,
    ) {
        self.rational
            .candidate_factors(self.row - 1, slots, positions, scratch);
    }

    pub(super) fn algebraic_factors(
        &self,
        slots: &[usize],
        positions: &[usize],
        scratch: &mut Vec<Vec<u32>>,
    ) {
        self.algebraic
            .candidate_factors(self.row - 1, slots, positions, scratch);
    }
}

#[derive(Default)]
pub(super) struct LatticeWorkspace {
    rational: SideWorkspace,
    algebraic: SideWorkspace,
}

#[derive(Default)]
struct SideWorkspace {
    dense: Vec<Progression>,
    sparse: Vec<Progression>,
    buckets: Buckets,
}

struct RowSieve<'a> {
    dense: &'a mut [Progression],
    buckets: &'a Buckets,
    radius_parity: usize,
}

#[derive(Clone, Copy, Default)]
struct Hit {
    prime: u32,
    index: u16,
    weight: u16,
}

#[derive(Default)]
struct BucketRow {
    used: usize,
    overflow: Vec<Hit>,
}

/// Contiguous, reusable row buckets with separate capacities for even and
/// odd rows. Overflow keeps exact hits when the estimate is too small.
#[derive(Default)]
struct Buckets {
    entries: Vec<Hit>,
    rows: Vec<BucketRow>,
    even_capacity: usize,
    odd_capacity: usize,
}

impl Buckets {
    fn reset(&mut self, rows: usize, capacity: usize) {
        self.even_capacity = capacity.div_ceil(2);
        self.odd_capacity = capacity;
        let slots = rows / 2 * capacity + rows.div_ceil(2) * self.even_capacity;
        if slots > self.entries.len() {
            self.entries.resize(slots, Hit::default());
        }
        if rows > self.rows.len() {
            self.rows.resize_with(rows, BucketRow::default);
        }
        for row in &mut self.rows[..rows] {
            row.used = 0;
            row.overflow.clear();
        }
    }

    #[inline]
    fn layout(&self, row: usize) -> (usize, usize) {
        let base = (row / 2) * (self.even_capacity + self.odd_capacity);
        if row & 1 == 0 {
            (base, self.even_capacity)
        } else {
            (base + self.even_capacity, self.odd_capacity)
        }
    }

    #[inline]
    fn push(&mut self, row: usize, hit: Hit) {
        let (start, capacity) = self.layout(row);
        let row = &mut self.rows[row];
        if row.used < capacity {
            self.entries[start + row.used] = hit;
            row.used += 1;
        } else {
            row.overflow.push(hit);
        }
    }

    #[inline]
    fn hits(&self, row: usize) -> impl Iterator<Item = &Hit> {
        let (start, _) = self.layout(row);
        let row = &self.rows[row];
        self.entries[start..start + row.used]
            .iter()
            .chain(&row.overflow)
    }
}

impl<'a> RowSieve<'a> {
    fn new(
        u: Vector,
        v: Vector,
        area: SieveArea,
        roots: &[Root],
        workspace: &'a mut SideWorkspace,
    ) -> Self {
        let SideWorkspace {
            dense,
            sparse,
            buckets,
        } = workspace;
        dense.clear();
        sparse.clear();
        let width = (2 * area.radius + 1) as usize;
        let mut average_hits = 0.0;
        for &root in roots {
            let progression = Progression::new(u, v, area.radius, root);
            if progression.step > width.min(DIRECT_SIEVE_LIMIT) {
                average_hits += width as f64 / (progression.step * progression.row_period) as f64;
                sparse.push(progression);
            } else {
                dense.push(progression);
            }
        }
        let rows = area.height as usize + 1;
        let capacity = (average_hits * 1.25).ceil() as usize;
        buckets.reset(rows, capacity);
        for progression in sparse {
            progression.bucket_hits(width, rows, |row, hit| buckets.push(row, hit));
        }
        Self {
            dense,
            buckets,
            radius_parity: area.radius as usize & 1,
        }
    }

    fn mark_row(&mut self, row: usize, scores: &mut [u32]) {
        scores.fill(0);
        // Fixed-point accumulation lets each stream update the row directly.
        for progression in self.dense.iter_mut() {
            progression.mark_row(row, self.radius_parity, scores);
        }
        self.buckets.hits(row).for_each(|hit| {
            let score = &mut scores[usize::from(hit.index)];
            *score = score.saturating_add(u32::from(hit.weight));
        });
    }

    fn candidate_factors(
        &self,
        row: usize,
        slots: &[usize],
        positions: &[usize],
        scratch: &mut Vec<Vec<u32>>,
    ) {
        let count = positions.len();
        if scratch.len() < count {
            scratch.resize_with(count, Vec::new);
        }
        let factors = &mut scratch[..count];
        factors.iter_mut().for_each(Vec::clear);
        let mut mark = |index: usize, prime: u32| {
            let slot = slots[index];
            if slot != usize::MAX {
                factors[slot].push(prime);
            }
        };
        for progression in self.dense.iter() {
            if progression.next_row == row + progression.row_period {
                let first = if progression.next_index >= progression.offset {
                    progression.next_index - progression.offset
                } else {
                    progression.next_index + progression.step - progression.offset
                };
                let Some((first, step)) =
                    primitive_progression(row, first, progression.step, self.radius_parity)
                else {
                    continue;
                };
                if first >= slots.len() {
                    continue;
                }
                if 4 * count * step < slots.len() - first {
                    // For small primes and very few candidates, test the
                    // candidate positions instead of walking every hit.
                    for &index in positions {
                        if index >= first && (index - first).is_multiple_of(step) {
                            mark(index, progression.prime);
                        }
                    }
                } else {
                    for index in (first..slots.len()).step_by(step) {
                        mark(index, progression.prime);
                    }
                }
            }
        }
        self.buckets
            .hits(row)
            .for_each(|hit| mark(usize::from(hit.index), hit.prime));
        for primes in factors {
            primes.sort_unstable();
            primes.dedup();
        }
    }
}

fn primitive_progression(
    row: usize,
    first: usize,
    step: usize,
    radius_parity: usize,
) -> Option<(usize, usize)> {
    if row & 1 != 0 {
        return Some((first, step));
    }
    // A pair with two even lattice coordinates cannot yield a primitive
    // (a,b), regardless of the special-q determinant.
    let forbidden = first & 1 == radius_parity;
    if step & 1 == 0 {
        (!forbidden).then_some((first, step))
    } else {
        Some((first + usize::from(forbidden) * step, 2 * step))
    }
}

struct Progression {
    row_period: usize,
    next_row: usize,
    next_index: usize,
    step: usize,
    offset: usize,
    weight: u16,
    prime: u32,
}

/// Only the coefficient of c is needed when reducing the congruence.
fn bezout_coefficient(c: i64, modulus: i64) -> (i64, i64) {
    let (mut a, mut b) = (modulus, c);
    let (mut x, mut y) = (0, 1);
    while b != 0 {
        let quotient = a / b;
        (a, b) = (b, a - quotient * b);
        (x, y) = (y, x - quotient * y);
    }
    (a, x)
}

impl Progression {
    fn new(u: Vector, v: Vector, radius: i64, root: Root) -> Self {
        // Solve c*u + d*v = 0 mod p^k for the varying lattice coordinate u.
        let c = root.remainder(root.a * u.a + root.b * u.b);
        let d = root.remainder(root.a * v.a + root.b * v.b);
        let (gcd, inverse) = bezout_coefficient(c, root.modulus);
        let (step, row_period, reduced_d) = if gcd == 1 {
            (root.modulus, 1, d)
        } else {
            let common = d.gcd(&gcd);
            (root.modulus / gcd, gcd / common, d / common)
        };
        Self {
            row_period: row_period as usize,
            next_row: 0,
            next_index: if radius < step { radius } else { radius % step } as usize,
            step: step as usize,
            offset: if step == root.modulus {
                root.remainder(-reduced_d * inverse)
            } else {
                (-reduced_d * inverse).rem_euclid(step)
            } as usize,
            weight: root.weight,
            prime: root.prime,
        }
    }

    fn mark_row(&mut self, row: usize, radius_parity: usize, scores: &mut [u32]) {
        if row != self.next_row {
            return;
        }
        let first = self.next_index;
        self.next_row += self.row_period;
        self.next_index += self.offset;
        if self.next_index >= self.step {
            self.next_index -= self.step;
        }
        let Some((first, step)) = primitive_progression(row, first, self.step, radius_parity)
        else {
            return;
        };
        let Some(tail) = scores.get_mut(first..) else {
            return;
        };
        for score in tail.iter_mut().step_by(step) {
            *score = score.saturating_add(u32::from(self.weight));
        }
    }

    fn bucket_hits(&self, width: usize, rows: usize, mut push: impl FnMut(usize, Hit)) {
        let radius_parity = ((width - 1) / 2) & 1;
        let mut hit = |index: usize, row: usize| {
            if row & 1 != 0 || index & 1 != radius_parity {
                push(
                    row,
                    Hit {
                        prime: self.prime,
                        index: index as u16,
                        weight: self.weight,
                    },
                );
            }
        };
        let mut index = self.next_index;
        if self.step < width || index >= width {
            // Medium moduli hit every active row. The same direct walk can
            // also start on a row whose residue lies outside the strip.
            for row in (0..rows).step_by(self.row_period) {
                for column in (index..width).step_by(self.step) {
                    hit(column, row);
                }
                index += self.offset;
                if index >= self.step {
                    index -= self.step;
                }
            }
            return;
        }
        match StripBasis::new(self.step, self.offset, width) {
            StripBasis::Vertical { period } => {
                for row in (0..rows).step_by(period * self.row_period) {
                    hit(index, row);
                }
            }
            StripBasis::Steps {
                left,
                right,
                up_left,
                up_right,
            } => {
                let warp = width - right;
                let left_rows = up_left * self.row_period;
                let right_rows = up_right * self.row_period;
                let mut row = 0;
                while row < rows {
                    hit(index, row);
                    // Franke–Kleinjung successors are in row-major order.
                    // Evaluate both tests on the original column.
                    let go_left = index >= warp;
                    let go_right = index < left;
                    index += if go_right { right } else { 0 };
                    index -= if go_left { left } else { 0 };
                    row += if go_left { left_rows } else { 0 };
                    row += if go_right { right_rows } else { 0 };
                }
            }
        }
    }
}

/// Franke–Kleinjung strip basis for x ≡ offset*y (mod modulus).
/// For a nonvertical lattice the two vectors point up and straddle zero.
/// Their horizontal magnitudes are each below the strip width, and their
/// sum reaches that width, which gives a successor by one or both vectors.
enum StripBasis {
    Vertical {
        period: usize,
    },
    Steps {
        left: usize,
        right: usize,
        up_left: usize,
        up_right: usize,
    },
}

impl StripBasis {
    fn new(modulus: usize, offset: usize, width: usize) -> Self {
        debug_assert!(width <= modulus && offset < modulus);
        let (mut left, mut right) = (modulus, offset);
        let (mut up_left, mut up_right) = (0, 1);
        while left >= width && right >= width {
            if left >= right {
                let quotient = left / right;
                left -= quotient * right;
                up_left += quotient * up_right;
            } else {
                let quotient = right / left;
                right -= quotient * left;
                up_right += quotient * up_left;
            }
        }
        if left == 0 || right == 0 {
            // The nonzero horizontal step is the common divisor. It spans
            // the strip, leaving only the column of the initial point.
            return Self::Vertical {
                period: modulus / left.max(right),
            };
        }
        if left >= width {
            let quotient = (left + 1 - width).div_ceil(right);
            left -= quotient * right;
            up_left += quotient * up_right;
        } else {
            let quotient = (right + 1 - width).div_ceil(left);
            right -= quotient * left;
            up_right += quotient * up_left;
        }
        debug_assert!(left < width && right < width && left + right >= width);
        debug_assert!(up_left > 0 && up_right > 0);
        Self::Steps {
            left,
            right,
            up_left,
            up_right,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resized_bucket_slabs_keep_overflow_and_clear_old_hits() {
        let mut buckets = Buckets::default();
        for (rows, capacity) in [(4, 3), (5, 1), (2, 7), (6, 0)] {
            buckets.reset(rows, capacity);
            for row in 0..rows {
                assert_eq!(buckets.hits(row).count(), 0);
                for index in 0..9 {
                    buckets.push(
                        row,
                        Hit {
                            prime: 7,
                            index,
                            weight: 1,
                        },
                    );
                }
                assert!(buckets.hits(row).map(|hit| hit.index).eq(0..9));
            }
        }
    }

    #[test]
    fn root_reciprocal_matches_signed_modular_reduction() {
        for modulus in [2, 3, 11, 29, 841, 1009, 65_521, 1_048_576] {
            let root = Root::new(modulus, 1, 0, 2, 1);
            for k in [
                i64::MIN,
                i64::MAX,
                -modulus * 42 - 1,
                -modulus,
                -1,
                0,
                1,
                modulus * 43 + 1,
            ] {
                assert_eq!(root.remainder(k), k.rem_euclid(modulus));
            }
        }
    }

    #[test]
    fn projected_root_coefficient_handles_noninvertible_residues() {
        for modulus in [2i64, 11, 121, 1024, 65521, 1048576] {
            for c in (0..modulus).step_by((modulus as usize / 251).max(1)) {
                let (gcd, x) = bezout_coefficient(c, modulus);
                assert_eq!(gcd, c.gcd(&modulus));
                assert_eq!((c * x - gcd).rem_euclid(modulus), 0);
            }
        }
    }

    #[test]
    fn adaptive_rectangle_balances_the_skewed_basis_at_near_constant_area() {
        let area = SieveArea {
            radius: 1024,
            height: 1024,
            adapt: true,
        };
        let adjusted = area.for_basis(Vector { a: 50_000, b: 0 }, Vector { a: 0, b: 1 }, 500_000);
        assert!(adjusted.radius > area.radius && adjusted.height < area.height);
        assert!(area.radius * area.height - adjusted.radius * adjusted.height < adjusted.radius);
        let horizontal = adjusted.radius * 50_000;
        let vertical = adjusted.height * 500_000;
        assert!(horizontal.abs_diff(vertical) < 500_000);
    }

    #[test]
    fn bucket_walks_match_modular_progressions() {
        let width = 19;
        let height = 23;
        for step in [7, 11, 19, 20, 23, 42, 113, 257] {
            for offset in (0..step).step_by(3) {
                for (row_period, start) in [1, 2, 5, 29].into_iter().flat_map(|period| {
                    [
                        (period, (step - offset / 2 - 1) % step),
                        (period, ((width - 1) / 2) % step),
                    ]
                }) {
                    let progression = Progression {
                        row_period,
                        next_row: 0,
                        next_index: start,
                        step,
                        offset,
                        weight: 1,
                        prime: 29,
                    };
                    let mut buckets = vec![Vec::new(); height];
                    progression.bucket_hits(width, height, |row, hit| buckets[row].push(hit));
                    for (row, hits) in buckets.iter().enumerate() {
                        let expected: Vec<_> = (0..width)
                            .filter(|&index| {
                                row.is_multiple_of(row_period)
                                    && index % step == (start + offset * (row / row_period)) % step
                                    && (row & 1 != 0 || index & 1 != ((width - 1) / 2) & 1)
                            })
                            .collect();
                        let mut got: Vec<_> = hits.iter().map(|hit| hit.index as usize).collect();
                        got.sort_unstable();
                        assert_eq!(
                            got, expected,
                            "step={step}, offset={offset}, row period={row_period}, row={row}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn special_q_progressions_mark_exact_congruences() {
        let roots = [
            Root::new(29, 1, -7, 29, 1),
            Root::new(29 * 29, 1, -(7 + 29 * 2), 29, 2),
            Root::new(29 * 29, 1, -8, 29, 3),
            Root::new(16, 1, -13, 2, 4),
        ];
        let radius = 23;
        let height = 31;
        let mut workspace = LatticeWorkspace::default();
        let mut lattice = Lattice::new(
            29,
            7,
            5,
            SieveArea {
                radius,
                height,
                adapt: false,
            },
            &[],
            &roots,
            &mut workspace,
        );
        let mut scores = vec![0; (2 * radius + 1) as usize];
        let slots: Vec<_> = (0..scores.len()).collect();
        let mut rational_factors = Vec::new();
        let mut factors = Vec::new();
        let picked = [slots.len() / 3, slots.len() - 1];
        let mut sparse_slots = vec![usize::MAX; slots.len()];
        for (slot, &position) in picked.iter().enumerate() {
            sparse_slots[position] = slot;
        }
        let mut sparse_factors = Vec::new();
        let (a_max, b_max) = lattice.point_bounds(radius, height);
        for v in 0..=height {
            lattice.sieve_next_row(&mut [], &mut scores);
            lattice.rational_factors(&slots, &slots, &mut rational_factors);
            lattice.algebraic_factors(&slots, &slots, &mut factors);
            lattice.algebraic_factors(&sparse_slots, &picked, &mut sparse_factors);
            for (slot, &position) in picked.iter().enumerate() {
                assert_eq!(sparse_factors[slot], factors[position]);
            }
            for (i, (u, &score)) in (-radius..=radius).zip(&scores).enumerate() {
                let (a_start, b_start) = lattice.row_start(v);
                let (a_step, b_step) = lattice.row_step();
                let (a, b) = (a_start + i as i64 * a_step, b_start + i as i64 * b_step);
                assert!(a.unsigned_abs() <= a_max && b.unsigned_abs() <= b_max);
                assert_eq!((a - 7 * b).rem_euclid(29), 0);
                let matching: Vec<_> = roots
                    .iter()
                    .filter(|root| {
                        (v & 1 != 0 || u & 1 != 0)
                            && (root.a * a + root.b * b).rem_euclid(root.modulus) == 0
                    })
                    .collect();
                assert_eq!(
                    score,
                    matching.iter().map(|root| u32::from(root.weight)).sum()
                );
                let mut expected: Vec<_> = matching.iter().map(|root| root.prime).collect();
                expected.sort_unstable();
                expected.dedup();
                assert_eq!(factors[i], expected);
            }
        }
    }
}
