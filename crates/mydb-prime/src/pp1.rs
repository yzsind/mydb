//! Williams p+1 over fixed-width Montgomery residues or arbitrary-width values.
use crate::factor::FactorControl;
use crate::modular::{BigResidues, Montgomery, Residues};
use crate::{Context, Error};
use crypto_bigint::nlimbs;
use num_bigint::{BigUint, RandBigInt};
use num_integer::Integer;
use num_traits::One;
use rand::{Rng, rngs::StdRng};

pub(crate) fn find<C: Context, R: Rng>(
    n: &BigUint,
    primes: &[u32],
    b1: u32,
    starts: usize,
    random: &mut StdRng,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    match n.bits() {
        ..=64 => run(
            n,
            &crate::modular::WordResidues::new(n),
            primes,
            b1,
            starts,
            random,
            control,
        ),
        65..=128 => run(
            n,
            &Montgomery::<{ nlimbs(128) }>::new(n),
            primes,
            b1,
            starts,
            random,
            control,
        ),
        129..=192 => run(
            n,
            &Montgomery::<{ nlimbs(192) }>::new(n),
            primes,
            b1,
            starts,
            random,
            control,
        ),
        193..=256 => run(
            n,
            &Montgomery::<{ nlimbs(256) }>::new(n),
            primes,
            b1,
            starts,
            random,
            control,
        ),
        _ => run(n, &BigResidues(n), primes, b1, starts, random, control),
    }
}

fn proper(d: &BigUint, n: &BigUint) -> bool {
    !d.is_one() && d < n
}
fn gcd<M: Residues>(math: &M, x: &M::Value, n: &BigUint) -> BigUint {
    math.gcd_operand(x).gcd(n)
}

fn lucas<M: Residues, C: Context, R: Rng>(
    math: &M,
    x: &M::Value,
    index: u32,
    two: &M::Value,
    control: &mut FactorControl<'_, C, R>,
) -> Result<M::Value, Error<C::Error>> {
    if index == 0 {
        return Ok(two.clone());
    }
    if index == 1 {
        return Ok(x.clone());
    }
    let (mut low, mut high) = (x.clone(), math.sub(&math.square(x), two));
    for bit in (0..index.ilog2()).rev() {
        control.checkpoint(3)?;
        let cross = math.sub(&math.mul(&low, &high), x);
        if index & (1 << bit) == 0 {
            low = math.sub(&math.square(&low), two);
            high = cross;
        } else {
            low = cross;
            high = math.sub(&math.square(&high), two);
        }
    }
    Ok(low)
}

fn run<M: Residues, C: Context, R: Rng>(
    n: &BigUint,
    math: &M,
    primes: &[u32],
    b1: u32,
    starts: usize,
    random: &mut StdRng,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let end = primes.partition_point(|&p| p <= b1);
    let two = math.add(&math.one(), &math.one());
    let four = math.add(&two, &two);
    'starts: for _ in 0..starts {
        control.checkpoint(1)?;
        let mut x = math.encode(random.gen_biguint_range(&3u32.into(), n));
        let d = gcd(math, &math.sub(&math.square(&x), &four), n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            continue;
        }
        for chunk in primes[..end].chunks(64) {
            let checkpoint = x.clone();
            for &p in chunk {
                x = lucas(math, &x, crate::factor_methods::power(p, b1), &two, control)?;
            }
            let d = gcd(math, &math.sub(&x, &two), n);
            if proper(&d, n) {
                return Ok(Some(d));
            }
            if &d == n {
                // V_k(2)=2, so a zero modulo a prime persists through later
                // compositions. Replay only a batch that lost every factor.
                x = checkpoint;
                for &p in chunk {
                    let mut power = crate::factor_methods::power(p, b1);
                    let next = lucas(math, &x, power, &two, control)?;
                    let d = gcd(math, &math.sub(&next, &two), n);
                    if proper(&d, n) {
                        return Ok(Some(d));
                    }
                    if &d == n {
                        while power > p {
                            x = lucas(math, &x, p, &two, control)?;
                            let d = gcd(math, &math.sub(&x, &two), n);
                            if proper(&d, n) {
                                return Ok(Some(d));
                            }
                            if &d == n {
                                break;
                            }
                            power /= p;
                        }
                        continue 'starts;
                    }
                    x = next;
                }
                continue 'starts;
            }
        }
        if let Some(d) = stage_two(n, math, &x, &primes[end..], &two, control)? {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

fn stage_two<M: Residues, C: Context, R: Rng>(
    n: &BigUint,
    math: &M,
    x: &M::Value,
    primes: &[u32],
    two: &M::Value,
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let Some(&last) = primes.last() else {
        return Ok(None);
    };
    let stride = [2310u32, 210, 30].into_iter().find(|&d| d * d <= last);
    let direct_end = stride.map_or(primes.len(), |d| primes.partition_point(|&p| p <= d / 2));
    for &p in &primes[..direct_end] {
        let d = gcd(math, &math.sub(&lucas(math, x, p, two, control)?, two), n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
    }
    let primes = &primes[direct_end..];
    let Some(&first) = primes.first() else {
        return Ok(None);
    };
    let stride = stride.expect("nonempty giant-step range");
    let slots = (stride / 2 + 1) as usize;
    let value_bytes = std::mem::size_of::<Option<M::Value>>() + 2 * n.bits().div_ceil(8) as usize;
    let _memory = control
        .context
        .reserve((slots + 64) * value_bytes)
        .map_err(Error::Control)?;
    let mut babies = vec![None; slots];
    let center_for = |p: u32| (u64::from(p) + u64::from(stride / 2)) / u64::from(stride);
    let mut center = center_for(first);
    let step = lucas(math, x, stride, two, control)?;
    let mut giant = lucas(math, &step, center as u32, two, control)?;
    let mut next = lucas(math, &step, center as u32 + 1, two, control)?;
    let mut terms = Vec::with_capacity(64);
    for chunk in primes.chunks(64) {
        let mut product = math.one();
        for &p in chunk {
            let target = center_for(p);
            while center < target {
                control.checkpoint(2)?;
                let following = math.sub(&math.mul(&step, &next), &giant);
                giant = next;
                next = following;
                center += 1;
            }
            let j = u64::from(p).abs_diff(center * u64::from(stride)) as usize;
            if babies[j].is_none() {
                babies[j] = Some(lucas(math, x, j as u32, two, control)?);
            }
            let term = math.sub(&giant, babies[j].as_ref().unwrap());
            control.checkpoint(1)?;
            product = math.mul(&product, &term);
            terms.push(term);
        }
        let d = gcd(math, &product, n);
        if proper(&d, n) {
            return Ok(Some(d));
        }
        if &d == n {
            for term in &terms {
                control.checkpoint(1)?;
                let d = gcd(math, term, n);
                if proper(&d, n) {
                    return Ok(Some(d));
                }
            }
            // Pairing includes reflected indices. Recover actual requested
            // prime multiples when a reflected collision vanishes modulo N.
            for &p in chunk {
                let d = gcd(math, &math.sub(&lucas(math, x, p, two, control)?, two), n);
                if proper(&d, n) {
                    return Ok(Some(d));
                }
            }
        }
        terms.clear();
    }
    Ok(None)
}

#[cfg(test)]
pub(crate) fn test_stage_two<C: Context, R: Rng>(
    n: &BigUint,
    x: &BigUint,
    primes: &[u32],
    control: &mut FactorControl<'_, C, R>,
) -> Result<Option<BigUint>, Error<C::Error>> {
    fn run<M: Residues, C: Context, R: Rng>(
        n: &BigUint,
        math: M,
        x: &BigUint,
        p: &[u32],
        c: &mut FactorControl<'_, C, R>,
    ) -> Result<Option<BigUint>, Error<C::Error>> {
        let x = math.encode(x.clone());
        let two = math.add(&math.one(), &math.one());
        stage_two(n, &math, &x, p, &two, c)
    }
    match n.bits() {
        ..=64 => run(n, crate::modular::WordResidues::new(n), x, primes, control),
        65..=128 => run(n, Montgomery::<{ nlimbs(128) }>::new(n), x, primes, control),
        129..=192 => run(n, Montgomery::<{ nlimbs(192) }>::new(n), x, primes, control),
        193..=256 => run(n, Montgomery::<{ nlimbs(256) }>::new(n), x, primes, control),
        _ => run(n, BigResidues(n), x, primes, control),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EcmStageTwo, Unrestricted};
    use num_traits::Zero;
    use rand::SeedableRng;

    fn search<'a>(ctx: &'a mut Unrestricted) -> FactorControl<'a, Unrestricted, StdRng> {
        FactorControl {
            context: ctx,
            rng: StdRng::seed_from_u64(0),
            weight: 1,
            pending: 0,
            ecm_stage_two: EcmStageTwo::Pairing,
        }
    }
    fn linear(x: &BigUint, k: u32, n: &BigUint) -> BigUint {
        let (mut a, mut b) = (2u32.into(), x.clone());
        for _ in 0..k {
            let next = (x * &b + n - &a) % n;
            a = b;
            b = next;
        }
        a
    }
    fn reference(n: &BigUint, table: &[u32], bound: u32, seed: u64) -> Option<BigUint> {
        let mut random = StdRng::seed_from_u64(seed);
        let mut x = random.gen_biguint_range(&3u32.into(), n);
        let square = (&x * &x) % n;
        let d = crate::modular::sub_mod(&square, &4u32.into(), n).gcd(n);
        if proper(&d, n) {
            return Some(d);
        }
        if &d == n {
            return None;
        }
        for &p in table {
            let mut power = crate::factor_methods::power(p, bound);
            let next = linear(&x, power, n);
            let d = crate::modular::sub_mod(&next, &2u32.into(), n).gcd(n);
            if proper(&d, n) {
                return Some(d);
            }
            if &d == n {
                while power > p {
                    x = linear(&x, p, n);
                    let d = crate::modular::sub_mod(&x, &2u32.into(), n).gcd(n);
                    if proper(&d, n) {
                        return Some(d);
                    }
                    if &d == n {
                        break;
                    }
                    power /= p;
                }
                return None;
            }
            x = next;
        }
        None
    }
    #[test]
    fn stage_one_batches_preserve_independent_linear_reference_splits() {
        for (p, q) in [(13u32, 17u32), (53, 59), (103, 173), (379, 1009)] {
            let n = BigUint::from(p * q);
            for bound in [5u32, 19, 100] {
                let table: Vec<_> = crate::sieve::SMALL_PRIMES
                    .iter()
                    .filter(|&&p| p <= u64::from(bound))
                    .map(|&p| p as u32)
                    .collect();
                for seed in 0..12 {
                    let expected = reference(&n, &table, bound, seed);
                    let actual = find(
                        &n,
                        &table,
                        bound,
                        1,
                        &mut StdRng::seed_from_u64(seed),
                        &mut search(&mut Unrestricted),
                    )
                    .unwrap();
                    assert!(
                        expected.is_none() || actual.is_some(),
                        "n={n}, B1={bound}, seed={seed}"
                    );
                    if let Some(d) = actual {
                        assert!(proper(&d, &n) && (&n % d).is_zero());
                    }
                }
            }
        }
    }
}
