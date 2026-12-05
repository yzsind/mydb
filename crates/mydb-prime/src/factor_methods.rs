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
        // Changing the Lucas discriminant selects a group of order p-1 or
        // p+1; it does not provide ECM's independent curve orders. Spend
        // additional p+1 effort on wider bounds instead of ever more starts.
        if method != FactorMethod::Pp1 {
            starts = starts.checked_mul(5).ok_or_else(|| {
                super::range("factor search start count exceeds supported integer range")
            })?;
        }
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
    if index == 0 {
        return Ok(BigUint::from(2u32));
    }
    if index == 1 {
        return Ok(x.clone());
    }
    let (mut a, mut b) = (x.clone(), (x * x + n - 2u32) % n);
    for bit in (0..index.ilog2()).rev() {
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
        if plus {
            if let Some(d) = pp1_stage_two(n, &x, &primes[end..], control)? {
                return Ok(Some(d));
            }
            continue;
        }
        let mut previous = 0;
        let mut value = BigUint::one();
        for chunk in primes[end..].chunks(64) {
            let mut product = BigUint::one();
            let mut terms = Vec::with_capacity(chunk.len());
            for &p in chunk {
                value = (&value * apply(&x, p - previous, false, n, control)?) % n;
                previous = p;
                let term = distance(&value, &target);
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

fn pp1_stage_two<C: Context, R: Rng>(
    n: &BigUint,
    x: &BigUint,
    primes: &[u32],
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let Some(&last) = primes.last() else {
        return Ok(None);
    };
    // Larger wheels amortize more giant steps, but need more baby values.
    let stride = [2310u32, 210, 30].into_iter().find(|&d| d * d <= last);
    let direct_end = stride.map_or(primes.len(), |d| primes.partition_point(|&p| p <= d / 2));
    let two = BigUint::from(2u32);
    for &p in &primes[..direct_end] {
        let d = distance(&lucas(x, p, n, control)?, &two).gcd(n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
    }
    let primes = &primes[direct_end..];
    let Some(&first) = primes.first() else {
        return Ok(None);
    };
    let stride = stride.expect("nonempty giant-step range");
    let baby_count = (stride / 2 + 1) as usize;
    // Account for the optional BigUint slots and every cached limb buffer.
    // The caller already reserves the bounded arithmetic and GCD workspace.
    let _memory = control
        .context
        .reserve(
            baby_count
                * (std::mem::size_of::<Option<BigUint>>() + n.bits().div_ceil(64) as usize * 32),
        )
        .map_err(Error::Control)?;
    let mut babies = vec![None; baby_count];
    // Widen before rounding: a prime near u32::MAX can round above it.
    let center_for = |p: u32| (u64::from(p) + u64::from(stride / 2)) / u64::from(stride);
    let mut center = center_for(first);
    let step = lucas(x, stride, n, control)?;
    let mut giant = lucas(&step, center as u32, n, control)?;
    let mut next = lucas(&step, center as u32 + 1, n, control)?;
    let mut terms = Vec::with_capacity(64);
    for chunk in primes.chunks(64) {
        let mut product = BigUint::one();
        for &p in chunk {
            let target = center_for(p);
            while center < target {
                control.checkpoint(2)?;
                let following = (&step * &next + n - &giant) % n;
                giant = next;
                next = following;
                center += 1;
            }
            // For p=mD +/- j, V_p(x)=2 implies V_mD(x)=V_j(x).
            // Cache V_j and advance V_mD with V_(k+1)D=V_D*V_kD-V_(k-1)D.
            let j = u64::from(p).abs_diff(center * u64::from(stride)) as usize;
            if babies[j].is_none() {
                babies[j] = Some(lucas(x, j as u32, n, control)?);
            }
            let term = distance(&giant, babies[j].as_ref().unwrap());
            control.checkpoint(1)?;
            product = product * &term % n;
            terms.push(term);
        }
        if let Some(d) = batch(n, &product, &terms) {
            return Ok(Some(d));
        }
        if product == BigUint::from(0u32) {
            // One difference also tests the reflected index mD+j. If these
            // two indices hit different factors, its GCD is n; replay the
            // actual prime indices to recover the split without ambiguity.
            for &p in chunk {
                let d = distance(&lucas(x, p, n, control)?, &two).gcd(n);
                if proper(&d, n) {
                    return Ok(Some(d));
                }
            }
        }
        terms.clear();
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
    fn prime_lucas_covers_zero_indices_and_wide_residues() {
        for bits in [7usize, 64, 128, 521, 4096] {
            let n = (BigUint::one() << bits) - 1u32;
            for x in [0u32.into(), 1u32.into(), 4u32.into(), &n - 1u32] {
                let (mut a, mut b) = (BigUint::from(2u32), x.clone());
                for k in 0..40 {
                    assert_eq!(
                        lucas(&x, k, &n, &mut control(&mut TestContext::default())).unwrap(),
                        a,
                        "bits={bits}, index={k}"
                    );
                    let next = (&x * &b + &n - &a) % &n;
                    a = b;
                    b = next;
                }
            }
        }
    }

    #[test]
    fn prime_pp1_stage_two_preserves_direct_search_splits() {
        let ranges: &[&[u32]] = &[
            &[],
            &[2, 3, 7, 13, 17, 19],
            &[17, 19, 907],
            &[107, 113, 44_101],
            &[1163, 1223, 5_336_117],
            &[4_294_967_279, 4_294_967_291],
        ];
        for n in [5u32 * 7, 13 * 17, 53 * 103, 379 * 1009] {
            let n = BigUint::from(n);
            for base in 0..16u32 {
                let x = BigUint::from(base);
                for &indices in ranges {
                    let mut ctx = TestContext::default();
                    let mut search = control(&mut ctx);
                    let direct = indices.iter().any(|&p| {
                        let term = distance(&lucas(&x, p, &n, &mut search).unwrap(), &2u32.into());
                        proper(&term.gcd(&n), &n)
                    });
                    let found = pp1_stage_two(&n, &x, indices, &mut search).unwrap();
                    assert!(
                        !direct || found.is_some(),
                        "n={n}, x={x}, range={indices:?}"
                    );
                    if let Some(d) = found {
                        assert!(proper(&d, &n));
                        assert!((&n % d).is_zero());
                    }
                    assert_eq!(ctx.used.get(), 0);
                }
            }
        }
    }

    #[test]
    fn prime_pp1_stage_two_covers_wheels_and_u32_upper_bound() {
        // Each seed has Lucas order r modulo p, with p=2r+1. The last
        // candidate selects the wheel; the final case rounds beyond u32.
        for (p, n, x, indices) in [
            (47u64, 47_000_000_329u64, 8_000_000_059u64, vec![23, 907]),
            (227, 227_000_001_589, 217_000_001_522, vec![113, 44_101]),
            (
                2447,
                2_447_000_017_129,
                1_116_000_007_815,
                vec![1223, 5_336_117],
            ),
            (
                8_589_934_583,
                8_589_934_643_129_542_081,
                3_877_706_968_143_948_590,
                vec![4_294_967_291],
            ),
        ] {
            let mut ctx = TestContext::default();
            assert_eq!(
                pp1_stage_two(&n.into(), &x.into(), &indices, &mut control(&mut ctx)).unwrap(),
                Some(p.into())
            );
            assert_eq!(ctx.used.get(), 0);
        }
    }

    #[test]
    fn prime_pp1_stage_two_recovers_reflected_index_collision() {
        // Modulo 103 the seed has order 17, and modulo 173 it has order 43.
        // V_30-V_13 tests both 17 and its reflection 43, so its GCD is n.
        let n = BigUint::from(103u32 * 173);
        let x = BigUint::from(12937u32);
        let mut ctx = TestContext::default();
        assert_eq!(
            pp1_stage_two(&n, &x, &[17, 907], &mut control(&mut ctx)).unwrap(),
            Some(103u32.into())
        );
        assert_eq!(ctx.used.get(), 0);
    }

    #[test]
    fn prime_pp1_stage_two_retains_resource_errors() {
        for (limit, cancel_after, failure) in [
            (0, usize::MAX, Failure::Memory),
            (usize::MAX, 1, Failure::Cancelled),
        ] {
            let mut ctx = TestContext {
                limit,
                cancel_after,
                ..Default::default()
            };
            let mut search = control(&mut ctx);
            search.pending = 255;
            let error = pp1_stage_two(
                &BigUint::from(1_000_000_007u32),
                &7u32.into(),
                &[907, 911, 919],
                &mut search,
            )
            .unwrap_err();
            assert!(matches!(error, Error::Control(e) if e == failure));
            assert_eq!(ctx.used.get(), 0);
        }
    }

    #[test]
    fn prime_pp1_stage_two_handles_wide_moduli() {
        for bits in [64usize, 128, 521, 4096] {
            let n = ((BigUint::one() << (bits - 9)) - 1u32) * 379u32;
            let mut ctx = TestContext::default();
            let mut search = control(&mut ctx);
            let x = lucas(&4u32.into(), 360_360, &n, &mut search).unwrap();
            let d = pp1_stage_two(&n, &x, &[17, 19, 907], &mut search)
                .unwrap()
                .unwrap();
            assert!(proper(&d, &n));
            assert!((&n % d).is_zero());
            assert_eq!(ctx.used.get(), 0);
        }
    }

    #[test]
    fn prime_pp1_expands_without_exhausting_redundant_starts() {
        let n =
            BigUint::parse_bytes(b"7656029858654462593606148692624046289469567004069", 10).unwrap();
        let mut ctx = TestContext {
            limit: 80 * 1024 * 1024,
            cancel_after: 500_000,
            ..Default::default()
        };
        let factors = crate::factor(
            n,
            FactorMethod::Pp1,
            &mut ctx,
            &mut StdRng::seed_from_u64(42),
        )
        .unwrap();
        assert_eq!(
            factors,
            [
                (
                    BigUint::parse_bytes(b"31193157469945135681", 10).unwrap(),
                    1
                ),
                (
                    BigUint::parse_bytes(b"245439400164318423490199259749", 10).unwrap(),
                    1
                ),
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(ctx.used.get(), 0);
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
