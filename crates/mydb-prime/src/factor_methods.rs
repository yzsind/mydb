//! Interruptible Fermat, p-1, p+1 and two-stage Montgomery-curve ECM searches.
use super::profile::{EcmParams, FactorProfile};
use crate::factor::{FactorControl, FactorMethod};
use crate::sieve::PrimeTable;
use crate::{Context, Error, MemoryReservation};
use num_bigint::{BigUint, RandBigInt};
use num_integer::Integer;
use num_traits::One;
use rand::{Rng, SeedableRng, rngs::StdRng};

pub(super) fn find<C: Context, R: Rng>(
    n: &BigUint,
    method: FactorMethod,
    short: bool,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let profile = FactorProfile::for_bits(n.bits());
    if method == FactorMethod::Fermat {
        return fermat(n, short.then_some(profile.fermat_steps), control);
    }
    let mut rng = StdRng::seed_from_u64(rand::RngCore::next_u64(&mut control.rng));
    if method == FactorMethod::Ecm {
        return ecm(n, profile.ecm, &mut rng, control).map(Some);
    }
    let mut memory = control
        .context
        .reserve(256 * 1024 + n.bits().div_ceil(8) as usize * 256)
        .map_err(Error::Control)?;
    let mut primes = PrimeTable::new();
    let (mut b1, mut b2) = (profile.smooth_b1, profile.smooth_b2);
    let mut starts = if short {
        profile.smooth_auto_starts
    } else {
        profile.smooth_starts
    };
    loop {
        let table = prepare_primes(n, b2, control, &mut primes, &mut memory)?;
        let found = match method {
            FactorMethod::Pm1 => smooth(n, false, &table, starts, b1, &mut rng, control),
            FactorMethod::Pp1 => smooth(n, true, &table, starts, b1, &mut rng, control),
            _ => unreachable!("light factor search"),
        }?;
        if found.is_some() || short {
            return Ok(found);
        }
        b1 = grow_bound(b1)?;
        b2 = grow_bound(b2)?;
        starts = starts.checked_mul(5).ok_or_else(|| {
            super::range("factor search start count exceeds supported integer range")
        })?;
    }
}

fn grow_bound<E>(bound: u32) -> Result<u32, Error<E>> {
    bound.checked_mul(5).ok_or_else(|| super::range("factor search parameter exceeds supported integer range; no complete result is available"
    ))
}

fn prepare_primes<C: Context, R: Rng>(
    n: &BigUint,
    bound: u32,
    control: &mut FactorControl<'_, C, R>,
    primes: &mut PrimeTable,
    memory: &mut C::Memory,
) -> Result<Vec<u32>, Error<C::Error>> {
    control.checkpoint(0)?;
    memory
        .grow_to(prime_workspace_bytes(n, bound))
        .map_err(Error::Control)?;
    let mut covered = primes.bound();
    while covered < u64::from(bound) {
        covered = (covered + super::SIEVE_CHUNK).min(u64::from(bound));
        primes.extend(covered, control.context)?;
        control.checkpoint(0)?;
    }
    let mut table = Vec::new();
    for (index, &p) in primes
        .iter()
        .take_while(|&&p| p <= u64::from(bound))
        .enumerate()
    {
        if index & 4095 == 0 {
            control.checkpoint(0)?;
        }
        table.push(p as u32);
    }
    Ok(table)
}

fn prime_workspace_bytes(n: &BigUint, bound: u32) -> usize {
    // The base covers small tables and arithmetic. For larger bounds pi(x)
    // is below x/8; four bytes per bound cover both vectors and reallocations.
    (bound as usize)
        .saturating_mul(4)
        .saturating_add(256 * 1024 + n.bits().div_ceil(8) as usize * 256)
}

fn proper(d: &BigUint, n: &BigUint) -> bool {
    !d.is_one() && d < n
}
fn distance(a: &BigUint, b: &BigUint) -> BigUint {
    if a >= b { a - b } else { b - a }
}
fn power(p: u32, bound: u32) -> u32 {
    let mut v = p;
    while v <= bound / p {
        v *= p;
    }
    v
}
fn fermat<C: Context, R: Rng>(
    n: &BigUint,
    mut steps: Option<usize>,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let mut a = n.sqrt() + 1u32;
    let mut delta = &a * &a - n;
    let mut increment = (&a << 1usize) + 1u32;
    loop {
        if let Some(remaining) = &mut steps {
            if *remaining == 0 {
                return Ok(None);
            }
            *remaining -= 1;
        }
        control.checkpoint(n.bits() as usize)?;
        if matches!(
            delta.iter_u32_digits().next().unwrap_or(0) & 15,
            0 | 1 | 4 | 9
        ) {
            let b = delta.sqrt();
            if &b * &b == delta {
                let d = &a - b;
                if proper(&d, n) {
                    return Ok(Some(d));
                }
            }
        }
        a += 1u32;
        delta += &increment;
        increment += 2u32;
    }
}

// Binary Lucas V composition for p+1; no exponent-sized integer is built.
fn lucas<C: Context, R: Rng>(
    x: &BigUint,
    index: u32,
    n: &BigUint,
    control: &mut FactorControl<'_, C, R>,
) -> Result<BigUint, Error<C::Error>> {
    let (mut a, mut b) = (BigUint::from(2u32), x.clone());
    for bit in (0..=index.ilog2()).rev() {
        control.checkpoint(3)?;
        let cross = (&a * &b + n - x) % n;
        if index & (1 << bit) == 0 {
            a = (&a * &a + n - 2u32) % n;
            b = cross;
        } else {
            a = cross;
            b = (&b * &b + n - 2u32) % n;
        }
    }
    Ok(a)
}
fn apply<C: Context, R: Rng>(
    x: &BigUint,
    exponent: u32,
    plus: bool,
    n: &BigUint,
    control: &mut FactorControl<'_, C, R>,
) -> Result<BigUint, Error<C::Error>> {
    if plus {
        lucas(x, exponent, n, control)
    } else {
        control.checkpoint(2 * (exponent.ilog2() as usize + 1))?;
        Ok(x.modpow(&exponent.into(), n))
    }
}
fn batch(n: &BigUint, product: &BigUint, terms: &[BigUint]) -> Option<BigUint> {
    let d = product.gcd(n);
    if proper(&d, n) {
        Some(d)
    } else if &d == n {
        terms.iter().map(|t| t.gcd(n)).find(|d| proper(d, n))
    } else {
        None
    }
}
fn smooth<C: Context, R: Rng>(
    n: &BigUint,
    plus: bool,
    primes: &[u32],
    starts: usize,
    b1: u32,
    rng: &mut StdRng,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let target = BigUint::from(if plus { 2u32 } else { 1u32 });
    let end = primes.partition_point(|&p| p <= b1);
    let mut small_bases = primes.iter().copied();
    'starts: for _ in 0..starts {
        control.checkpoint(1)?;
        let mut x = if plus {
            rng.gen_biguint_range(&3u32.into(), n)
        } else {
            small_bases
                .next()
                .map(BigUint::from)
                .unwrap_or_else(|| rng.gen_biguint_range(&2u32.into(), n))
                % n
        };
        let d = if plus {
            distance(&(&x * &x), &4u32.into()).gcd(n)
        } else {
            x.gcd(n)
        };
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            continue;
        }
        for &p in &primes[..end] {
            let mut exponent = power(p, b1);
            let next = apply(&x, exponent, plus, n, control)?;
            let d = distance(&next, &target).gcd(n);
            if &d == n {
                // Recover a split which occurred inside the prime power.
                while exponent > p {
                    x = apply(&x, p, plus, n, control)?;
                    let d = distance(&x, &target).gcd(n);
                    if proper(&d, n) {
                        return Ok(Some(d));
                    }
                    if &d == n {
                        break;
                    }
                    exponent /= p;
                }
                continue 'starts;
            }
            if proper(&d, n) {
                return Ok(Some(d));
            }
            x = next;
        }
        let mut previous = 0;
        let mut value = BigUint::one();
        for chunk in primes[end..].chunks(64) {
            let mut product = BigUint::one();
            let mut terms = Vec::with_capacity(chunk.len());
            for &p in chunk {
                let term = if plus {
                    distance(&lucas(&x, p, n, control)?, &target)
                } else {
                    value = (&value * apply(&x, p - previous, false, n, control)?) % n;
                    previous = p;
                    distance(&value, &target)
                };
                product = product * &term % n;
                terms.push(term);
            }
            control.checkpoint(64)?;
            if let Some(d) = batch(n, &product, &terms) {
                return Ok(Some(d));
            }
        }
    }
    Ok(None)
}

#[derive(Clone)]
struct Point {
    x: BigUint,
    z: BigUint,
}
struct Curve<'a> {
    n: &'a BigUint,
    a24: BigUint,
}
impl Curve<'_> {
    fn sub(&self, a: &BigUint, b: &BigUint) -> BigUint {
        if a >= b { a - b } else { self.n - (b - a) }
    }
    fn double(&self, p: &Point) -> Point {
        let a = (&p.x + &p.z) % self.n;
        let b = self.sub(&p.x, &p.z);
        let aa = &a * &a % self.n;
        let bb = &b * &b % self.n;
        let d = self.sub(&aa, &bb);
        Point {
            x: &aa * &bb % self.n,
            z: &d * (&bb + &self.a24 * &d) % self.n,
        }
    }
    fn add(&self, p: &Point, q: &Point, diff: &Point) -> Point {
        let a = (&p.x + &p.z) * self.sub(&q.x, &q.z) % self.n;
        let b = self.sub(&p.x, &p.z) * (&q.x + &q.z) % self.n;
        let sum = (&a + &b) % self.n;
        let delta = self.sub(&a, &b);
        Point {
            x: &diff.z * &sum * &sum % self.n,
            z: &diff.x * &delta * &delta % self.n,
        }
    }
    fn multiply<C: Context, R: Rng>(
        &self,
        p: &Point,
        k: u32,
        control: &mut FactorControl<'_, C, R>,
    ) -> Result<Point, Error<C::Error>> {
        let mut a = p.clone();
        if k == 1 {
            return Ok(a);
        }
        let mut b = self.double(p);
        for bit in (0..k.ilog2()).rev() {
            control.checkpoint(16)?;
            let sum = self.add(&a, &b, p);
            if k & (1 << bit) == 0 {
                a = self.double(&a);
                b = sum;
            } else {
                a = sum;
                b = self.double(&b);
            }
        }
        Ok(a)
    }
}
fn ecm<C: Context, R: Rng>(
    n: &BigUint,
    mut params: EcmParams,
    rng: &mut StdRng,
    control: &mut FactorControl<'_, C, R>,
) -> Result<BigUint, Error<C::Error>> {
    let mut memory = control
        .context
        .reserve(256 * 1024 + n.bits().div_ceil(8) as usize * 256)
        .map_err(Error::Control)?;
    let mut primes = PrimeTable::new();
    let mut round = 1u32;
    loop {
        let found =
            ecm_round(n, params, rng, control, &mut primes, &mut memory).map_err(|error| {
                error.annotate(format!(
                    "ECM round {round} (B1={}, B2={}, curves={})",
                    params.b1, params.b2, params.curves
                ))
            })?;
        if let Some(divisor) = found {
            return Ok(divisor);
        }
        params = params.next()?;
        round += 1;
    }
}

fn ecm_round<C: Context, R: Rng>(
    n: &BigUint,
    params: EcmParams,
    rng: &mut StdRng,
    control: &mut FactorControl<'_, C, R>,
    primes: &mut PrimeTable,
    memory: &mut C::Memory,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let table = prepare_primes(n, params.b2, control, primes, memory)?;
    let sigmas = (0..params.curves).map(|_| rng.gen_biguint_range(&6u32.into(), n));
    ecm_curves(n, &table, sigmas, params.b1, control)
}
fn ecm_curves<C: Context, R: Rng>(
    n: &BigUint,
    primes: &[u32],
    sigmas: impl Iterator<Item = BigUint>,
    b1: u32,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let end = primes.partition_point(|&p| p <= b1);
    'curves: for sigma in sigmas {
        control.checkpoint(32)?;
        let u = (&sigma * &sigma + n - 5u32) % n;
        let v = (&sigma << 2usize) % n;
        let x = u.modpow(&3u32.into(), n);
        let z = v.modpow(&3u32.into(), n);
        // Suyama's (A+2)/4 coefficient has denominator 16*u^3*v.
        let denominator = ((&x * &v) << 4usize) % n;
        let d = denominator.gcd(n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            continue;
        }
        let Some(inverse) = denominator.modinv(n) else {
            continue;
        };
        let difference = if v >= u { &v - &u } else { n - (&u - &v) };
        let a24 = difference.modpow(&3u32.into(), n) * (3u32 * &u + &v) * inverse % n;
        let d = (&a24 * (&a24 + n - 1u32)).gcd(n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            continue;
        }
        let curve = Curve { n, a24 };
        let mut point = Point { x, z };
        for &p in &primes[..end] {
            let before = point.clone();
            let mut exponent = power(p, b1);
            point = curve.multiply(&point, exponent, control)?;
            let d = point.z.gcd(n);
            if proper(&d, n) {
                return Ok(Some(d));
            }
            if &d == n {
                point = before;
                while exponent > p {
                    point = curve.multiply(&point, p, control)?;
                    let d = point.z.gcd(n);
                    if proper(&d, n) {
                        return Ok(Some(d));
                    }
                    if &d == n {
                        break;
                    }
                    exponent /= p;
                }
                continue 'curves;
            }
        }
        // Advance consecutive multiples once; each prime in (B1,B2]
        // tests [p]Q, where Q is the stage-1 point. No polynomial/NTT tree.
        let base = point.clone();
        let mut next = curve.double(&base);
        let mut scalar = 1;
        for chunk in primes[end..].chunks(64) {
            let mut product = BigUint::one();
            let mut terms = Vec::with_capacity(chunk.len());
            for &p in chunk {
                while scalar < p {
                    control.checkpoint(6)?;
                    let following = curve.add(&next, &base, &point);
                    point = next;
                    next = following;
                    scalar += 1;
                }
                product = product * &point.z % n;
                terms.push(point.z.clone());
            }
            control.checkpoint(64)?;
            if let Some(d) = batch(n, &product, &terms) {
                return Ok(Some(d));
            }
            if product == BigUint::from(0u32) {
                continue 'curves;
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{Failure, TestContext};
    use num_traits::Zero;
    const B1: u32 = 2_000;
    const B2: u32 = 25_000;
    fn control(context: &mut TestContext) -> FactorControl<'_, TestContext, StdRng> {
        FactorControl {
            context,
            rng: StdRng::seed_from_u64(42),
            weight: 1,
            pending: 0,
        }
    }
    fn primes(bound: u32) -> Vec<u32> {
        let mut table = PrimeTable::new();
        table
            .extend(bound.into(), &mut crate::Unrestricted)
            .unwrap();
        table
            .iter()
            .copied()
            .take_while(|&p| p <= u64::from(bound))
            .map(|p| p as u32)
            .collect()
    }
    #[test]
    fn prime_ecm_expansion_finds_factor_after_initial_round_misses() {
        let n = ((BigUint::one() << 521usize) - 1u32) * 1_000_003u32;
        let params = EcmParams {
            b1: 2,
            b2: 3,
            curves: 1,
        };
        let mut ctx = TestContext {
            limit: 1024 * 1024,
            ..Default::default()
        };
        let mut memory = ctx.reserve(prime_workspace_bytes(&n, params.b2)).unwrap();
        assert_eq!(
            ecm_round(
                &n,
                params,
                &mut StdRng::seed_from_u64(42),
                &mut control(&mut ctx),
                &mut PrimeTable::new(),
                &mut memory
            )
            .unwrap(),
            None
        );
        drop(memory);
        let divisor = ecm(
            &n,
            params,
            &mut StdRng::seed_from_u64(42),
            &mut control(&mut ctx),
        )
        .unwrap();
        assert_eq!(divisor, 1_000_003u32.into());
        assert_eq!(ctx.used.get(), 0);
    }
    #[test]
    fn prime_ecm_has_no_work_ceiling_and_preserves_memory_limits() {
        let n = (BigUint::one() << 127usize) - 1u32;
        let params = EcmParams {
            b1: 2,
            b2: 3,
            curves: 1,
        };
        let mut ctx = TestContext {
            limit: prime_workspace_bytes(&n, params.b2),
            ..Default::default()
        };
        let mut search = control(&mut ctx);
        for _ in 0..16 {
            search.checkpoint(usize::MAX).unwrap();
        }
        let error = ecm(&n, params, &mut StdRng::seed_from_u64(42), &mut search).unwrap_err();
        assert!(error.to_string().contains("Memory"), "{error}");
        assert!(
            error
                .to_string()
                .contains("ECM round 2 (B1=10, B2=15, curves=5)"),
            "{error}"
        );
        assert_eq!(ctx.used.get(), 0);
    }
    #[test]
    fn prime_ecm_expansion_preserves_cancellation_error() {
        let n = (BigUint::one() << 127usize) - 1u32;
        let mut ctx = TestContext {
            cancel_after: 1,
            ..Default::default()
        };
        let error = ecm(
            &n,
            FactorProfile::for_bits(n.bits()).ecm,
            &mut StdRng::seed_from_u64(42),
            &mut control(&mut ctx),
        )
        .unwrap_err();
        let Error::Annotated(error, _) = error else {
            panic!("missing round context")
        };
        assert!(matches!(*error, Error::Control(Failure::Cancelled)));
        assert_eq!(ctx.used.get(), 0);
    }
    #[test]
    fn prime_lucas_matches_linear_recurrence() {
        let n = BigUint::from(101u32);
        let x = BigUint::from(7u32);
        let (mut a, mut b) = (BigUint::from(2u32), x.clone());
        for k in 1..40 {
            assert_eq!(
                lucas(&x, k, &n, &mut control(&mut TestContext::default())).unwrap(),
                b
            );
            let next = (&x * &b + &n - &a) % &n;
            a = b;
            b = next;
        }
    }
    #[test]
    fn prime_pm1_expands_after_an_unsuccessful_round() {
        let p = BigUint::from(1_000_003u32);
        let n = &p * BigUint::parse_bytes(b"1267650600228229401496703235413", 10).unwrap();
        let profile = FactorProfile::for_bits(n.bits());
        assert_eq!(
            smooth(
                &n,
                false,
                &primes(profile.smooth_b2),
                profile.smooth_starts,
                profile.smooth_b1,
                &mut StdRng::seed_from_u64(42),
                &mut control(&mut TestContext::default())
            )
            .unwrap(),
            None
        );
        let mut context = TestContext {
            limit: 2 * 1024 * 1024,
            ..Default::default()
        };
        let result = find(&n, FactorMethod::Pm1, false, &mut control(&mut context)).unwrap();
        assert_eq!(result, Some(p));
        assert_eq!(context.used.get(), 0);
    }

    #[test]
    fn prime_pm1_second_stage_adds_a_missing_factor() {
        let n = BigUint::from(91_974_502_621u64)
            * BigUint::parse_bytes(b"1267650600228229401496703235413", 10).unwrap();
        let table = primes(B2);
        let end = table.partition_point(|&p| p <= B1);
        assert!(
            smooth(
                &n,
                false,
                &table[..end],
                3,
                B1,
                &mut StdRng::seed_from_u64(42),
                &mut control(&mut TestContext::default())
            )
            .unwrap()
            .is_none()
        );
        let d = smooth(
            &n,
            false,
            &table,
            3,
            B1,
            &mut StdRng::seed_from_u64(42),
            &mut control(&mut TestContext::default()),
        )
        .unwrap()
        .unwrap();
        assert!((&n % &d).is_zero());
        assert!(proper(&d, &n));
    }
    #[test]
    fn prime_ecm_second_stage_keeps_the_inclusive_bound() {
        let n = ((BigUint::one() << 521usize) - 1u32) * 1_000_003u32;
        for bound in [2136, 2137] {
            let result = ecm_curves(
                &n,
                &primes(bound),
                std::iter::once(12u32.into()),
                19,
                &mut control(&mut TestContext::default()),
            )
            .unwrap();
            if bound == 2136 {
                assert_eq!(result, None);
            } else {
                assert_eq!(result, Some(1_000_003u32.into()));
            }
        }
    }
    #[test]
    fn prime_ecm_recovers_a_split_within_a_prime_power() {
        let n = BigUint::from(53u32 * 59);
        assert_eq!(
            ecm_curves(
                &n,
                &primes(19),
                std::iter::once(9u32.into()),
                19,
                &mut control(&mut TestContext::default())
            )
            .unwrap(),
            Some(59u32.into())
        );
    }
}
