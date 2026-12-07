//! Interruptible Fermat, p-1, p+1 and two-stage Montgomery-curve ECM searches.
use super::profile::{EcmParams, FactorProfile};
use crate::factor::{FactorControl, FactorMethod};
use crate::sieve::PrimeTable;
use crate::{Context, Error, MemoryReservation};
use num_bigint::{BigUint, RandBigInt};
use num_integer::Integer;
use num_traits::{One, ToPrimitive, Zero};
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
        if short {
            let mut memory = control.context.reserve(0).map_err(Error::Control)?;
            return ecm_round(
                n,
                profile.ecm,
                &mut rng,
                control,
                &mut PrimeTable::new(),
                &mut memory,
            );
        }
        return ecm(n, profile.ecm, &mut rng, control).map(Some);
    }
    let mut memory = control
        .context
        .reserve(256 * 1024 + n.bits().div_ceil(8) as usize * 256)
        .map_err(Error::Control)?;
    let mut primes = PrimeTable::new();
    let (mut b1, mut b2) = (profile.smooth_b1, profile.smooth_b2);
    let mut starts = if method == FactorMethod::Pm1 {
        3
    } else if short {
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
        b1 = grow_bound(b1, if method == FactorMethod::Pp1 { 5 } else { 2 })?;
        b2 = grow_bound(b2, if method == FactorMethod::Pp1 { 5 } else { 4 })?;
        // Changing the Lucas discriminant selects a group of order p-1 or
        // p+1; it does not provide ECM's independent curve orders. Spend
        // additional p+1 effort on wider bounds instead of ever more starts.
        if method != FactorMethod::Pp1 {
            starts = starts.checked_add(1).ok_or_else(|| {
                super::range("factor search start count exceeds supported integer range")
            })?;
        }
    }
}

fn grow_bound<E>(bound: u32, multiplier: u32) -> Result<u32, Error<E>> {
    bound.checked_mul(multiplier).ok_or_else(|| super::range("factor search parameter exceeds supported integer range; no complete result is available"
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
pub(crate) fn power(p: u32, bound: u32) -> u32 {
    let mut v = p;
    while v <= bound / p {
        v *= p;
    }
    v
}
fn fermat<C: Context, R: Rng>(
    n: &BigUint,
    steps: Option<usize>,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let mut start = n.sqrt() + 1u32;
    let mut delta = &start * &start - n;
    let mut increment = (&start << 1usize) + 1u32;
    let candidates = steps.unwrap_or(usize::MAX);
    loop {
        for block in (0..candidates).step_by(64) {
            control.checkpoint((n.bits() as usize).saturating_mul(64))?;
            let end = block.saturating_add(64).min(candidates);
            let mut offset = block;
            if let (Some(mut value), Some(mut step)) = (delta.to_u128(), increment.to_u128()) {
                while offset < end {
                    if matches!(value & 15, 0 | 1 | 4 | 9) {
                        let b = if let Ok(small) = u64::try_from(value) {
                            u128::from(small.isqrt())
                        } else {
                            value.isqrt()
                        };
                        if b * b == value {
                            let d = &start + offset - BigUint::from(b);
                            if proper(&d, n) {
                                return Ok(Some(d));
                            }
                        }
                    }
                    offset += 1;
                    if let (Some(next), Some(next_step)) =
                        (value.checked_add(step), step.checked_add(2))
                    {
                        value = next;
                        step = next_step;
                    } else {
                        // Preserve the exact next candidate when native arithmetic
                        // fills up; the rest of the search uses BigUint again.
                        delta = BigUint::from(value) + step;
                        increment = BigUint::from(step) + 2u32;
                        break;
                    }
                    if offset == end {
                        delta = BigUint::from(value);
                        increment = BigUint::from(step);
                    }
                }
            }
            for offset in offset..end {
                if matches!(
                    delta.iter_u32_digits().next().unwrap_or(0) & 15,
                    0 | 1 | 4 | 9
                ) {
                    let b = delta.sqrt();
                    if &b * &b == delta {
                        let d = &start + offset - b;
                        if proper(&d, n) {
                            return Ok(Some(d));
                        }
                    }
                }
                delta += &increment;
                increment += 2u32;
            }
        }
        if steps.is_some() {
            return Ok(None);
        }
        // Carry the offset only between full machine-word ranges. An explicit
        // Fermat search remains unbounded without overflowing its loop index.
        start += candidates;
    }
}

// Binary Lucas V composition for p+1; no exponent-sized integer is built.
#[cfg(test)]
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
    n: &BigUint,
    control: &mut FactorControl<'_, C, R>,
) -> Result<BigUint, Error<C::Error>> {
    control.checkpoint(2 * (exponent.ilog2() as usize + 1))?;
    Ok(x.modpow(&exponent.into(), n))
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
    if plus {
        return crate::pp1::find(n, primes, b1, starts, rng, control);
    }
    let target = BigUint::one();
    let end = primes.partition_point(|&p| p <= b1);
    let mut small_bases = primes.iter().copied();
    'starts: for _ in 0..starts {
        control.checkpoint(1)?;
        let mut x = small_bases
            .next()
            .map(BigUint::from)
            .unwrap_or_else(|| rng.gen_biguint_range(&2u32.into(), n))
            % n;
        let d = x.gcd(n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            continue;
        }
        for &p in &primes[..end] {
            let mut exponent = power(p, b1);
            let next = apply(&x, exponent, n, control)?;
            let d = distance(&next, &target).gcd(n);
            if &d == n {
                // Recover a split which occurred inside the prime power.
                while exponent > p {
                    x = apply(&x, p, n, control)?;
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
        if let Some(d) = pm1_stage_two(n, &x, &primes[end..], control)? {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

fn pm1_stage_two<C: Context, R: Rng>(
    n: &BigUint,
    x: &BigUint,
    primes: &[u32],
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    use std::collections::{HashMap, hash_map::Entry};
    if primes.is_empty() {
        return Ok(None);
    }
    let mut memory = control.context.reserve(0).map_err(Error::Control)?;
    let mut gaps = HashMap::new();
    let mut previous = 0;
    let mut value = BigUint::one();
    let mut terms = Vec::with_capacity(64);
    for chunk in primes.chunks(64) {
        control.checkpoint(64)?;
        let mut product = BigUint::one();
        for &p in chunk {
            let gap = p - previous;
            // Cover both hash tables during growth and owned limb buffers.
            // Sparse or very large gaps never allocate a gap-sized array.
            if gaps.len() == gaps.capacity() {
                let buckets = (gaps.len() + 1).next_power_of_two().saturating_mul(4);
                memory
                    .grow_to(buckets.saturating_mul(
                        std::mem::size_of::<(u32, BigUint)>()
                            + 2 * n.bits().div_ceil(8) as usize
                            + 8,
                    ))
                    .map_err(Error::Control)?;
            }
            let power = match gaps.entry(gap) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(apply(x, gap, n, control)?),
            };
            value = value * &*power % n;
            previous = p;
            let term = if value.is_zero() {
                BigUint::one()
            } else {
                &value - 1u32
            };
            product = product * &term % n;
            terms.push(term);
        }
        if let Some(d) = batch(n, &product, &terms) {
            return Ok(Some(d));
        }
        terms.clear();
    }
    Ok(None)
}

#[cfg(test)]
fn pp1_stage_two<C: Context, R: Rng>(
    n: &BigUint,
    x: &BigUint,
    primes: &[u32],
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    crate::pp1::test_stage_two(n, x, primes, control)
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
    ecm_curves_with_stage_two(n, primes, sigmas, b1, control.ecm_stage_two, control)
}
fn ecm_curves_with_stage_two<C: Context, R: Rng>(
    n: &BigUint,
    primes: &[u32],
    sigmas: impl Iterator<Item = BigUint>,
    b1: u32,
    stage: crate::ecm::EcmStageTwo,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let initial = crate::ecm::workspace(
        n,
        &primes[..primes.partition_point(|&p| p <= b1)],
        b1,
        stage,
    )?;
    let governed = crate::sieve_factor::Governed::new(control.context, initial)?;
    let result = {
        let polling = crate::ecm::Polling::new(&governed, n.bits());
        crate::ecm::find_factor_on_curves(
            n,
            primes,
            b1,
            primes.last().copied().unwrap_or(b1),
            sigmas,
            stage,
            &polling,
        )
    };
    governed.finish(result)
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
            ecm_stage_two: crate::EcmStageTwo::Pairing,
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
            limit: prime_workspace_bytes(&n, params.b2)
                + crate::ecm::workspace::<()>(
                    &n,
                    &primes(params.b2),
                    params.b1,
                    crate::ecm::EcmStageTwo::Pairing,
                )
                .unwrap(),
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

    #[test]
    fn fermat_native_carry_and_block_boundaries_match_exact_reference() {
        fn reference(n: &BigUint, steps: usize) -> Option<BigUint> {
            let start = n.sqrt() + 1u32;
            for offset in 0..steps {
                let a = &start + offset;
                let delta = &a * &a - n;
                let b = delta.sqrt();
                if &b * &b == delta {
                    let d = &a - b;
                    if proper(&d, n) {
                        return Some(d);
                    }
                }
            }
            None
        }
        let a = (BigUint::one() << 127usize) - 1u32;
        for n in [
            BigUint::from(101u32 * 173),
            &a * &a - 2u32,
            ((BigUint::one() << 521usize) - 1u32) * 59u32,
        ] {
            for steps in [0, 1, 2, 4, 5, 63, 64, 65, 127] {
                let mut ctx = TestContext::default();
                assert_eq!(
                    fermat(&n, Some(steps), &mut control(&mut ctx)).unwrap(),
                    reference(&n, steps),
                    "steps={steps}"
                );
                assert_eq!(ctx.used.get(), 0);
            }
        }
    }
    #[test]
    fn auto_ecm_probe_returns_after_one_round() {
        let n = (BigUint::one() << 127usize) - 1u32;
        let mut ctx = TestContext {
            cancel_after: 100_000,
            ..Default::default()
        };
        assert_eq!(
            find(&n, FactorMethod::Ecm, true, &mut control(&mut ctx)).unwrap(),
            None
        );
        assert_eq!(ctx.used.get(), 0);
    }
    #[test]
    fn pm1_gap_cache_preserves_admission_and_cancellation() {
        let n = (BigUint::one() << 127usize) - 1u32;
        for (limit, cancel_after, expected) in [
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
            let result = pm1_stage_two(&n, &2u32.into(), &[17, 19, 23], &mut search);
            assert!(matches!(result,Err(Error::Control(failure)) if failure==expected));
            assert_eq!(ctx.used.get(), 0);
        }
    }
}
