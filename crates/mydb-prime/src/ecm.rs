use crate::modular as arithmetic;
mod ntt;
mod polynomial;
#[cfg(test)]
mod regression;

use self::arithmetic::{BigResidues, Montgomery, Residues};
use crate::factor_methods::power as prime_power;
use crate::sieve_factor::SieveControl;
use arithmetic::sub_mod;
use crypto_bigint::nlimbs;
use num_bigint::BigUint;
use num_integer::Integer;
use num_traits::One;

#[derive(Clone)]
struct Point<T> {
    x: T,
    z: T,
}

struct Curve<'a, R: Residues> {
    n: &'a BigUint,
    residues: &'a R,
    a24: R::Value,
}

const GCD_BATCH: usize = 64;
const STAGE_TWO_GCD_BATCH: usize = 512;
const GIANT_BATCH: usize = 64;
const POLYNOMIAL_BLOCKS: usize = 2;

/// Fixed-width operations are short: batch policy polls without changing the
/// numerical search. Wider arithmetic still polls at every kernel checkpoint.
pub(crate) struct Polling<'a, C: SieveControl + ?Sized> {
    inner: &'a C,
    pending: std::cell::Cell<u8>,
    failed: std::cell::Cell<bool>,
    quantum: u8,
}
impl<'a, C: SieveControl + ?Sized> Polling<'a, C> {
    pub(crate) fn new(inner: &'a C, bits: u64) -> Self {
        Self {
            inner,
            pending: std::cell::Cell::new(0),
            failed: std::cell::Cell::new(false),
            quantum: if bits <= 256 { 8 } else { 1 },
        }
    }
}
impl<C: SieveControl + ?Sized> SieveControl for Polling<'_, C> {
    fn checkpoint(&self) -> Option<()> {
        if self.failed.get() {
            return None;
        }
        let next = self.pending.get() + 1;
        if next >= self.quantum {
            self.pending.set(0);
            let result = self.inner.checkpoint();
            if result.is_none() {
                self.failed.set(true);
            }
            result
        } else {
            self.pending.set(next);
            Some(())
        }
    }
    fn memory(&self, region: usize, bytes: usize) -> Option<()> {
        if self.failed.get() {
            return None;
        }
        self.pending.set(0);
        // Admission is never deferred, including its cancellation check.
        let result = self.inner.memory(region, bytes);
        if result.is_none() {
            self.failed.set(true);
        }
        result
    }
}

pub(super) fn find_factor_on_curves<C: SieveControl + ?Sized>(
    n: &BigUint,
    primes: &[u32],
    b1: u32,
    b2: u32,
    sigmas: impl Iterator<Item = BigUint>,
    stage_two: EcmStageTwo,
    control: &C,
) -> Option<BigUint> {
    let stage_one_end = primes.partition_point(|&p| p <= b1);
    let stage_two_end = primes.partition_point(|&p| p <= b2.max(b1));
    control.memory(
        0,
        workspace::<()>(n, &primes[..stage_one_end], b1, stage_two).ok()?,
    )?;
    let mut powers = Vec::with_capacity(stage_one_end);
    for (index, &p) in primes[..stage_one_end].iter().enumerate() {
        // This loop only constructs bounded u32 exponents, not curve points.
        if index & 255 == 0 {
            control.checkpoint()?;
        }
        powers.push((p, prime_power(p, b1)));
    }
    let stage_two_primes = &primes[stage_one_end..stage_two_end];

    match n.bits() {
        ..=64 => run_curves(
            n,
            &arithmetic::WordResidues::new(n),
            &powers,
            stage_two_primes,
            sigmas,
            stage_two,
            control,
        ),
        65..=128 => run_curves(
            n,
            &Montgomery::<{ nlimbs(128) }>::new(n),
            &powers,
            stage_two_primes,
            sigmas,
            stage_two,
            control,
        ),
        129..=192 => run_curves(
            n,
            &Montgomery::<{ nlimbs(192) }>::new(n),
            &powers,
            stage_two_primes,
            sigmas,
            stage_two,
            control,
        ),
        193..=256 => run_curves(
            n,
            &Montgomery::<{ nlimbs(256) }>::new(n),
            &powers,
            stage_two_primes,
            sigmas,
            stage_two,
            control,
        ),
        _ => run_curves(
            n,
            &BigResidues(n),
            &powers,
            stage_two_primes,
            sigmas,
            stage_two,
            control,
        ),
    }
}

fn run_curves<R: Residues, C: SieveControl + ?Sized>(
    n: &BigUint,
    residues: &R,
    powers: &[(u32, u32)],
    stage_two_primes: &[u32],
    sigmas: impl Iterator<Item = BigUint>,
    stage_two: EcmStageTwo,
    control: &C,
) -> Option<BigUint> {
    'curves: for sigma in sigmas {
        control.checkpoint()?;
        // Suyama's parametrization gives a Montgomery curve and a starting point.
        let u = sub_mod(&square_mod(&sigma, n), &5u32.into(), n);
        let v = (sigma << 2u32) % n;
        let x = u.modpow(&3u32.into(), n);
        let z = v.modpow(&3u32.into(), n);
        let denominator = ((&x * &v) << 4u32) % n;
        let divisor = denominator.gcd(n);
        if &divisor == n {
            continue;
        }
        if !divisor.is_one() {
            return Some(divisor);
        }
        let numerator = sub_mod(&v, &u, n).modpow(&3u32.into(), n) * (3u32 * &u + &v);
        let a24 = (numerator * denominator.modinv(n).expect("coprime denominator")) % n;

        // A = 4*a24 - 2. A² - 4 vanishes when a24 is 0 or 1 modulo a factor.
        let discriminant = &a24 * sub_mod(&a24, &BigUint::one(), n);
        let divisor = discriminant.gcd(n);
        if &divisor == n {
            continue;
        }
        if !divisor.is_one() {
            return Some(divisor);
        }
        let curve = Curve {
            n,
            residues,
            a24: residues.encode(a24),
        };
        let mut point = Point {
            x: residues.encode(x),
            z: residues.encode(z),
        };
        for chunk in powers.chunks(GCD_BATCH) {
            let checkpoint = point.clone();
            for &(_prime, power) in chunk {
                control.checkpoint()?;
                point = curve.multiply(&point, power);
            }
            let divisor = curve.gcd(&point.z);
            if &divisor == n {
                // Once a prime factor divides Z it keeps dividing later Z values.
                // Replay only this batch to find a split before all factors vanished.
                point = checkpoint;
                for &(_prime, power) in chunk {
                    control.checkpoint()?;
                    let mut checkpoint_power = point.clone();
                    point = curve.multiply(&point, power);
                    let divisor = curve.gcd(&point.z);
                    if &divisor == n {
                        let prime = _prime;
                        let mut reduced = power;
                        while reduced > prime {
                            control.checkpoint()?;
                            checkpoint_power = curve.multiply(&checkpoint_power, prime);
                            let d = curve.gcd(&checkpoint_power.z);
                            if &d == n {
                                break;
                            }
                            if !d.is_one() {
                                return Some(d);
                            }
                            reduced /= prime;
                        }
                        break;
                    }
                    if !divisor.is_one() {
                        return Some(divisor);
                    }
                }
                continue 'curves;
            }
            if !divisor.is_one() {
                return Some(divisor);
            }
        }
        if let Some(divisor) =
            curve.stage_two(&point, stage_two_primes, stage_two, control, powers.len())
        {
            return Some(divisor);
        }
    }
    None
}

impl<R: Residues> Curve<'_, R> {
    fn gcd(&self, value: &R::Value) -> BigUint {
        self.residues.gcd_operand(value).gcd(self.n)
    }

    fn stage_two<C: SieveControl + ?Sized>(
        &self,
        point: &Point<R::Value>,
        primes: &[u32],
        method: EcmStageTwo,
        control: &C,
        power_count: usize,
    ) -> Option<BigUint> {
        let &last = primes.last()?;
        control.memory(0, workspace_parts(self.n, last, power_count, method)?)?;
        let stride = [2_310u32, 210, 30].into_iter().find(|&d| d * d <= last);
        let Some(stride) = stride else {
            return self.check_prime_multiples(point, primes.iter().copied(), control);
        };
        let polynomial = matches!(method, EcmStageTwo::Polynomial);
        let stride = if polynomial {
            let babies = (1..stride / 2).filter(|&j| j.gcd(&stride) == 1).count() as u32;
            let centers = (last - primes[0]).div_ceil(stride);
            // Balance the degrees of the baby polynomial and the giant blocks.
            let scale = (1..=3)
                .min_by_key(|&m| babies * m + centers.div_ceil(m))
                .unwrap();
            stride * scale
        } else {
            stride
        };

        // Primes at the origin, including all wheel divisors, are checked directly.
        let direct_end = primes.partition_point(|&p| p <= stride / 2);
        if let Some(divisor) =
            self.check_prime_multiples(point, primes[..direct_end].iter().copied(), control)
        {
            return Some(divisor);
        }
        let primes = &primes[direct_end..];
        let first = *primes.first()?;

        let step = self.multiply(point, stride);
        for coordinate in [&step.z, &step.x] {
            let divisor = self.gcd(coordinate);
            if &divisor == self.n {
                // The giant-step difference must have invertible coordinates.
                return self.check_prime_multiples(point, primes.iter().copied(), control);
            }
            if !divisor.is_one() {
                return Some(divisor);
            }
        }
        let center_for =
            |p: u32| ((u64::from(p) + u64::from(stride / 2)) / u64::from(stride)) as u32;
        let mut center = center_for(first);
        let last_center = center_for(last);
        let mut giant = self.multiply(&step, center);
        let mut next_giant = self.multiply(&step, center + 1);
        let mut baby_indices = vec![None; stride as usize / 2 + 1];
        let mut distances: Vec<_> = if primes.len() < baby_indices.len() {
            primes
                .iter()
                .map(|&p| {
                    u64::from(p).abs_diff(u64::from(center_for(p)) * u64::from(stride)) as u32
                })
                .collect()
        } else {
            // All wheel divisors are below stride/2 and were checked above.
            (1..stride / 2).filter(|&j| j.gcd(&stride) == 1).collect()
        };
        distances.sort_unstable();
        distances.dedup();
        for (i, &j) in distances.iter().enumerate() {
            control.checkpoint()?;
            baby_indices[j as usize] = Some(i);
        }
        let mut prefixes = Vec::new();
        let independent = || {
            let mut points = Vec::with_capacity(distances.len());
            for &j in &distances {
                control.checkpoint()?;
                points.push(self.multiply(point, j));
            }
            Some(points)
        };
        let walk = polynomial
            && distances.len() * stride.ilog2() as usize >= *distances.last()? as usize / 2;
        let mut babies = if walk {
            self.odd_multiples(point, &distances, control)?
        } else {
            independent()?
        };
        let mut babies_affine = self.normalize_x(&mut babies, &mut prefixes, control)?;
        if walk && !babies_affine {
            // A singular intermediate can spoil the differential recurrence.
            babies = independent()?;
            babies_affine = self.normalize_x(&mut babies, &mut prefixes, control)?;
        }
        let evaluator = if polynomial && babies_affine {
            let roots: Vec<_> = babies.iter().map(|p| p.x.clone()).collect();
            Some(polynomial::Evaluator::new(
                self.n,
                self.residues,
                &roots,
                control,
            )?)
        } else {
            None
        };
        let giant_batch = evaluator
            .as_ref()
            .map_or(GIANT_BATCH, |tree| tree.degree() * POLYNOMIAL_BLOCKS);
        let mut last_used = vec![0; babies.len()];
        let mut giants = Vec::with_capacity(giant_batch);
        let mut remaining = primes;
        let indices = |p| {
            let target = center_for(p);
            let j = u64::from(p).abs_diff(u64::from(target) * u64::from(stride)) as u32;
            let baby_index = baby_indices[j as usize].expect("prime is coprime to the stride");
            (target, baby_index)
        };

        while !remaining.is_empty() {
            control.checkpoint()?;
            let start = center;
            let end = start
                .saturating_add(giant_batch as u32 - 1)
                .min(last_center);
            giants.clear();
            while center <= end {
                control.checkpoint()?;
                // Keep the projective points for the recurrence when normalizing this batch.
                // [(m+1)D]Q + [D]Q has known difference [mD]Q.
                giants.push(giant.clone());
                let following = self.add(&next_giant, &step, &giant);
                giant = next_giant;
                next_giant = following;
                center += 1;
            }
            let split = remaining.partition_point(|&p| center_for(p) <= end);
            let (batch, rest) = remaining.split_at(split);
            remaining = rest;
            if batch.is_empty() {
                continue;
            }
            let affine = babies_affine && self.normalize_x(&mut giants, &mut prefixes, control)?;
            if affine && let Some(evaluator) = &evaluator {
                let roots: Vec<_> = giants.iter().map(|p| &p.x).collect();
                if self.gcd(&evaluator.cross_product(&roots)?).is_one() {
                    continue;
                }
                // Polynomial evaluation includes the whole wheel block. Check
                // hits using just the primes in the requested interval.
            }
            let term = |target, baby_index| {
                self.stage_two_difference(
                    &giants[(target - start) as usize],
                    &babies[baby_index],
                    affine,
                )
            };
            let mut product = self.residues.one();
            let mut terms = 0;
            let mut window_start = 0;
            // Replay the prime window only for the rare GCD equal to the input.
            // A repeated term from the other side of a center is safe to recheck.
            let replay = |&p| {
                let (target, index) = indices(p);
                term(target, index)
            };
            for (position, &p) in batch.iter().enumerate() {
                if position & 63 == 0 {
                    control.checkpoint()?;
                }
                // For p = m*stride ± j, compare the x coordinates of [m*stride]Q and [j]Q.
                let (target, index) = indices(p);
                if last_used[index] == target {
                    continue;
                }
                last_used[index] = target;
                product = self.residues.mul(&product, &term(target, index));
                terms += 1;
                if terms == STAGE_TWO_GCD_BATCH {
                    let window = &batch[window_start..=position];
                    if let Some(divisor) = self.batch_factor(
                        &product,
                        window.iter().map(&replay),
                        || self.check_prime_multiples(point, window.iter().copied(), control),
                        control,
                    ) {
                        return Some(divisor);
                    }
                    window_start = position + 1;
                    terms = 0;
                    product = self.residues.one();
                }
            }
            if terms != 0
                && let Some(divisor) = self.batch_factor(
                    &product,
                    batch[window_start..].iter().map(&replay),
                    || {
                        self.check_prime_multiples(
                            point,
                            batch[window_start..].iter().copied(),
                            control,
                        )
                    },
                    control,
                )
            {
                return Some(divisor);
            }
        }
        None
    }

    fn odd_multiples<C: SieveControl + ?Sized>(
        &self,
        point: &Point<R::Value>,
        distances: &[u32],
        control: &C,
    ) -> Option<Vec<Point<R::Value>>> {
        let step = self.double(point);
        let mut current = point.clone();
        let mut next = self.add(&step, point, point);
        let mut distance = 1;
        let mut points = Vec::with_capacity(distances.len());
        for &target in distances {
            control.checkpoint()?;
            while distance < target {
                let following = self.add(&next, &step, &current);
                current = next;
                next = following;
                distance += 2;
            }
            points.push(current.clone());
        }
        Some(points)
    }

    fn normalize_x<C: SieveControl + ?Sized>(
        &self,
        points: &mut [Point<R::Value>],
        prefixes: &mut Vec<R::Value>,
        control: &C,
    ) -> Option<bool> {
        let residues = self.residues;
        let one = residues.one();
        let mut product = one.clone();
        prefixes.clear();
        for (i, point) in points.iter().enumerate() {
            if i & 63 == 0 {
                control.checkpoint()?;
            }
            prefixes.push(product.clone());
            product = residues.mul(&product, &point.z);
        }
        // With invertible Z coordinates, one inversion supplies all 1/Z values.
        // If any Z is a nonunit, leave every point in projective form.
        let Some(mut inverse) = residues.invert(&product) else {
            return Some(false);
        };
        for (i, (point, prefix)) in points.iter_mut().zip(prefixes.iter()).rev().enumerate() {
            if i & 63 == 0 {
                control.checkpoint()?;
            }
            let z_inverse = residues.mul(&inverse, prefix);
            inverse = residues.mul(&inverse, &point.z);
            point.x = residues.mul(&point.x, &z_inverse);
            point.z = one.clone();
        }
        Some(true)
    }

    fn stage_two_difference(
        &self,
        giant: &Point<R::Value>,
        baby: &Point<R::Value>,
        affine: bool,
    ) -> R::Value {
        let r = self.residues;
        if affine {
            r.sub(&giant.x, &baby.x)
        } else {
            r.sub(&r.mul(&giant.x, &baby.z), &r.mul(&baby.x, &giant.z))
        }
    }

    fn batch_factor<C: SieveControl + ?Sized>(
        &self,
        product: &R::Value,
        terms: impl Iterator<Item = R::Value>,
        fallback: impl FnOnce() -> Option<BigUint>,
        control: &C,
    ) -> Option<BigUint> {
        let divisor = self.gcd(product);
        if &divisor == self.n {
            for term in terms {
                control.checkpoint()?;
                let d = self.gcd(&term);
                if !d.is_one() && &d != self.n {
                    return Some(d);
                }
            }
            // A paired difference also tests the reflected index. Distinct
            // prime factors can hit its two sides together; replay requested
            // prime multiples before discarding the whole window.
            fallback()
        } else {
            (!divisor.is_one()).then_some(divisor)
        }
    }

    fn check_prime_multiples<C: SieveControl + ?Sized>(
        &self,
        point: &Point<R::Value>,
        primes: impl Iterator<Item = u32>,
        control: &C,
    ) -> Option<BigUint> {
        for p in primes {
            control.checkpoint()?;
            let d = self.gcd(&self.multiply(point, p).z);
            if !d.is_one() && &d != self.n {
                return Some(d);
            }
        }
        None
    }

    fn multiply(&self, point: &Point<R::Value>, scalar: u32) -> Point<R::Value> {
        let mut current = point.clone();
        if scalar == 1 {
            return current;
        }
        let mut next = self.double(point);
        for bit in (0..scalar.ilog2()).rev() {
            let sum = self.add(&current, &next, point);
            if scalar & (1 << bit) == 0 {
                current = self.double(&current);
                next = sum;
            } else {
                current = sum;
                next = self.double(&next);
            }
        }
        current
    }

    fn double(&self, point: &Point<R::Value>) -> Point<R::Value> {
        let r = self.residues;
        let sum_sq = r.square(&r.add(&point.x, &point.z));
        let diff_sq = r.square(&r.sub(&point.x, &point.z));
        let delta = r.sub(&sum_sq, &diff_sq);
        Point {
            x: r.mul(&sum_sq, &diff_sq),
            z: r.mul(&delta, &r.add(&diff_sq, &r.mul(&self.a24, &delta))),
        }
    }

    // Differential addition takes the known difference of the two points.
    fn add(
        &self,
        p: &Point<R::Value>,
        q: &Point<R::Value>,
        difference: &Point<R::Value>,
    ) -> Point<R::Value> {
        let r = self.residues;
        let left = r.mul(&r.add(&p.x, &p.z), &r.sub(&q.x, &q.z));
        let right = r.mul(&r.sub(&p.x, &p.z), &r.add(&q.x, &q.z));
        Point {
            x: r.mul(&difference.z, &r.square(&r.add(&left, &right))),
            z: r.mul(&difference.x, &r.square(&r.sub(&left, &right))),
        }
    }
}

fn square_mod(x: &BigUint, n: &BigUint) -> BigUint {
    (x * x) % n
}

#[cfg(test)]
mod tests {
    use super::*;
    fn primes(bound: u32) -> Vec<u32> {
        let mut p = crate::sieve::PrimeTable::new();
        p.extend(bound.into(), &mut crate::Unrestricted).unwrap();
        p.iter()
            .filter(|&&p| p <= bound.into())
            .map(|&p| p as u32)
            .collect()
    }

    #[test]
    fn stage_two_batch_normalization_preserves_factors_and_nonunits() {
        let n = BigUint::from(77u32);
        let residues = Montgomery::<{ nlimbs(64) }>::new(&n);
        let curve = Curve {
            n: &n,
            residues: &residues,
            a24: residues.one(),
        };
        let point = |x: u32, z: u32| Point {
            x: residues.encode(x.into()),
            z: residues.encode(z.into()),
        };
        let mut points = [point(10, 2), point(36, 3)];
        let projective = curve.stage_two_difference(&points[0], &points[1], false);
        assert!(
            curve
                .normalize_x(
                    &mut points,
                    &mut Vec::new(),
                    &crate::sieve_factor::NoControl
                )
                .unwrap()
        );
        assert!(points.iter().all(|p| p.z == residues.one()));
        let affine = curve.stage_two_difference(&points[0], &points[1], true);
        assert_eq!(curve.gcd(&projective), BigUint::from(7u32));
        assert_eq!(curve.gcd(&affine), curve.gcd(&projective));

        let mut nonunits = [point(1, 7), point(1, 11)];
        let before = nonunits.clone();
        assert!(
            !curve
                .normalize_x(
                    &mut nonunits,
                    &mut Vec::new(),
                    &crate::sieve_factor::NoControl
                )
                .unwrap()
        );
        for (original, after) in before.iter().zip(&nonunits) {
            assert_eq!((&original.x, &original.z), (&after.x, &after.z));
        }
    }

    #[test]
    fn stage_two_affine_batches_keep_the_inclusive_bound_on_large_inputs() {
        let n = ((BigUint::one() << 521u32) - 1u32) * 1_000_003u32;
        let primes = crate::ecm::tests::primes(2_137);
        for method in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
            let factor = |b2| {
                find_factor_on_curves(
                    &n,
                    &primes,
                    19,
                    b2,
                    std::iter::once(12u32.into()),
                    method,
                    &crate::sieve_factor::NoControl,
                )
            };
            assert_eq!(factor(2_136), None);
            assert_eq!(factor(2_137), Some(1_000_003u32.into()));
        }
    }

    #[test]
    fn batch_gcd_recovers_individual_factors_when_product_vanishes() {
        let n = BigUint::from(77u32);
        let residues = Montgomery::<{ nlimbs(64) }>::new(&n);
        let curve = Curve {
            n: &n,
            residues: &residues,
            a24: residues.one(),
        };
        let terms = [BigUint::ZERO, 7u32.into(), 11u32.into()].map(|n| residues.encode(n));
        assert_eq!(
            curve.batch_factor(
                &terms[0],
                terms.iter().cloned(),
                || None,
                &crate::sieve_factor::NoControl
            ),
            Some(7u32.into())
        );
    }

    #[test]
    fn stage_one_replays_a_batch_that_reaches_both_factors() {
        let n = BigUint::from(53u32 * 59);
        let primes = crate::ecm::tests::primes(19);
        assert_eq!(
            find_factor_on_curves(
                &n,
                &primes,
                19,
                0,
                std::iter::once(9u32.into()),
                EcmStageTwo::Pairing,
                &crate::sieve_factor::NoControl
            ),
            Some(59u32.into())
        );
    }

    #[test]
    fn stage_one_factors_an_input_beyond_the_fixed_widths() {
        let n = ((BigUint::one() << 521u32) - 1u32) * 59u32;
        let primes = crate::ecm::tests::primes(19);
        assert_eq!(
            find_factor_on_curves(
                &n,
                &primes,
                19,
                0,
                std::iter::once(9u32.into()),
                EcmStageTwo::Pairing,
                &crate::sieve_factor::NoControl
            ),
            Some(59u32.into())
        );
    }
}

/// Native ECM second-stage strategy. Pairing is the default; polynomial
/// evaluation also includes the controlled product/remainder tree and NTT path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EcmStageTwo {
    #[default]
    Pairing,
    Polynomial,
}

/// Conservative peak admission for live points, product trees, packed products
/// and cached FFT plans. Admission precedes all numerical allocations.
pub(crate) fn workspace<E>(
    n: &BigUint,
    primes: &[u32],
    b1: u32,
    stage: EcmStageTwo,
) -> Result<usize, crate::Error<E>> {
    let last = primes.last().copied().filter(|&p| p > b1).unwrap_or(0);
    workspace_parts(n, last, primes.partition_point(|&p| p <= b1), stage)
        .ok_or_else(|| crate::range("ECM workspace exceeds addressable memory"))
}

fn workspace_parts(n: &BigUint, last: u32, powers: usize, stage: EcmStageTwo) -> Option<usize> {
    use crypto_bigint::modular::FixedMontyForm;
    // Fixed residues own their modulus inline and allocate no limb buffers.
    // BigUint remainders may retain a double-width multiplication buffer.
    let width = n.bits().div_ceil(64) as usize * 8;
    let value = match n.bits() {
        ..=64 => std::mem::size_of::<Option<u64>>(),
        65..=128 => std::mem::size_of::<Option<FixedMontyForm<{ nlimbs(128) }>>>(),
        129..=192 => std::mem::size_of::<Option<FixedMontyForm<{ nlimbs(192) }>>>(),
        193..=256 => std::mem::size_of::<Option<FixedMontyForm<{ nlimbs(256) }>>>(),
        _ => std::mem::size_of::<BigUint>() + 2 * width,
    };
    let stride = [2310usize, 210, 30]
        .into_iter()
        .find(|&d| d * d <= last as usize)
        .unwrap_or(0);
    let polynomial = matches!(stage, EcmStageTwo::Polynomial);
    let babies = (stride / 2) * if polynomial { 3 } else { 1 };
    let levels = if babies == 0 {
        0
    } else {
        babies.ilog2() as usize + 1
    };
    let cells = 40
        + babies * if polynomial { 12 + 8 * levels } else { 6 }
        + if stride == 0 { 0 } else { 8 * GIANT_BATCH };
    let fft = if polynomial && babies > 0 {
        let size = (4 * babies).max(16).next_power_of_two().min(1 << 15);
        let count = (2 * n.bits() as usize + levels).div_ceil(61);
        if count <= 16 { size * count * 64 } else { 0 }
    } else {
        0
    };
    cells
        .checked_mul(value)
        .and_then(|v| v.checked_add(powers * 8 + fft + babies * 32))
}
