//! Small bounded searches missing from num-prime; SQL and quotas stay in prime.
use super::{FactorBudget, FactorMethod, Workspace};
use crate::types::QueryError;
use num_bigint::{BigUint, RandBigInt};
use num_integer::Integer;
use num_prime::{buffer::NaiveBuffer, PrimeBuffer};
use num_traits::One;
use rand::{rngs::StdRng, SeedableRng};

const B1: u32 = 2_000;
const B2: u32 = 25_000;
const ECM_B2: u32 = 100_000;

pub(super) fn ecm_search_exhausted() -> QueryError {
    crate::error::catalog::ER_UNKNOWN_ERROR.error(format!(
        "PRIME_FACTORS: no factor found within ECM search limits (B1={B1}, B2={ECM_B2}, curves=8); no complete result is available"
    ))
}

pub(super) fn find(
    n: &BigUint,
    method: FactorMethod,
    short: bool,
    budget: &mut FactorBudget,
) -> Result<Option<BigUint>, QueryError> {
    if method == FactorMethod::Fermat {
        let steps = if short {
            512.min(budget.limits.factor_work / budget.weight / n.bits() as usize / 32)
        } else {
            25_000
        };
        return fermat(n, steps, budget);
    }
    let _memory = Workspace::with_bytes(256 * 1024 + n.bits().div_ceil(8) as usize * 256)?;
    let bound = if method == FactorMethod::Ecm {
        ECM_B2
    } else {
        B2
    };
    budget.work(bound as usize)?;
    let mut primes = NaiveBuffer::new();
    primes.reserve(u64::from(bound));
    budget.work(0)?;
    let primes: Vec<u32> = primes
        .iter()
        .copied()
        .take_while(|&p| p <= u64::from(bound))
        .map(|p| p as u32)
        .collect();
    let mut rng = StdRng::seed_from_u64(budget.limits.factor_seed());
    match method {
        FactorMethod::Pm1 => smooth(n, false, &primes, 3, &mut rng, budget),
        FactorMethod::Pp1 => smooth(
            n,
            true,
            &primes,
            if short { 2 } else { 4 },
            &mut rng,
            budget,
        ),
        FactorMethod::Ecm => ecm(n, &primes, &mut rng, budget),
        _ => unreachable!("light factor search"),
    }
}

fn proper(d: &BigUint, n: &BigUint) -> bool {
    !d.is_one() && d < n
}
fn distance(a: &BigUint, b: &BigUint) -> BigUint {
    if a >= b {
        a - b
    } else {
        b - a
    }
}
fn power(p: u32, bound: u32) -> u32 {
    let mut v = p;
    while v <= bound / p {
        v *= p;
    }
    v
}
fn fermat(
    n: &BigUint,
    steps: usize,
    budget: &mut FactorBudget,
) -> Result<Option<BigUint>, QueryError> {
    let mut a = n.sqrt() + 1u32;
    let mut delta = &a * &a - n;
    let mut increment = (&a << 1usize) + 1u32;
    for _ in 0..steps {
        budget.work(n.bits() as usize)?;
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
    Ok(None)
}

// Binary Lucas V composition for p+1; no exponent-sized integer is built.
fn lucas(
    x: &BigUint,
    index: u32,
    n: &BigUint,
    budget: &mut FactorBudget,
) -> Result<BigUint, QueryError> {
    let (mut a, mut b) = (BigUint::from(2u32), x.clone());
    for bit in (0..=index.ilog2()).rev() {
        budget.work(3)?;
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
fn apply(
    x: &BigUint,
    exponent: u32,
    plus: bool,
    n: &BigUint,
    budget: &mut FactorBudget,
) -> Result<BigUint, QueryError> {
    if plus {
        lucas(x, exponent, n, budget)
    } else {
        budget.work(2 * (exponent.ilog2() as usize + 1))?;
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
fn smooth(
    n: &BigUint,
    plus: bool,
    primes: &[u32],
    starts: usize,
    rng: &mut StdRng,
    budget: &mut FactorBudget,
) -> Result<Option<BigUint>, QueryError> {
    let target = BigUint::from(if plus { 2u32 } else { 1u32 });
    let end = primes.partition_point(|&p| p <= B1);
    'starts: for attempt in 0..starts {
        budget.work(1)?;
        let mut x = if plus {
            rng.gen_biguint_range(&3u32.into(), n)
        } else {
            [2u32, 3, 5][attempt].into()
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
            let mut exponent = power(p, B1);
            let next = apply(&x, exponent, plus, n, budget)?;
            let d = distance(&next, &target).gcd(n);
            if &d == n {
                // Recover a split which occurred inside the prime power.
                while exponent > p {
                    x = apply(&x, p, plus, n, budget)?;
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
                    distance(&lucas(&x, p, n, budget)?, &target)
                } else {
                    value = (&value * apply(&x, p - previous, false, n, budget)?) % n;
                    previous = p;
                    distance(&value, &target)
                };
                product = product * &term % n;
                terms.push(term);
            }
            budget.work(64)?;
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
        if a >= b {
            a - b
        } else {
            self.n - (b - a)
        }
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
    fn multiply(&self, p: &Point, k: u32, budget: &mut FactorBudget) -> Result<Point, QueryError> {
        let mut a = p.clone();
        if k == 1 {
            return Ok(a);
        }
        let mut b = self.double(p);
        for bit in (0..k.ilog2()).rev() {
            budget.work(16)?;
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
fn ecm(
    n: &BigUint,
    primes: &[u32],
    rng: &mut StdRng,
    budget: &mut FactorBudget,
) -> Result<Option<BigUint>, QueryError> {
    let sigmas = (0..8).map(|_| rng.gen_biguint_range(&6u32.into(), n));
    ecm_curves(n, primes, sigmas, B1, budget)
}
fn ecm_curves(
    n: &BigUint,
    primes: &[u32],
    sigmas: impl Iterator<Item = BigUint>,
    b1: u32,
    budget: &mut FactorBudget,
) -> Result<Option<BigUint>, QueryError> {
    let end = primes.partition_point(|&p| p <= b1);
    'curves: for sigma in sigmas {
        budget.work(32)?;
        let u = (&sigma * &sigma + n - 5u32) % n;
        let v = (&sigma << 2usize) % n;
        let x = u.modpow(&3u32.into(), n);
        let z = v.modpow(&3u32.into(), n);
        // Suyama's (A+2)/4 coefficient has denominator 16*u^3*v.
        let denominator = (&x * &v << 4usize) % n;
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
            point = curve.multiply(&point, exponent, budget)?;
            let d = point.z.gcd(n);
            if proper(&d, n) {
                return Ok(Some(d));
            }
            if &d == n {
                point = before;
                while exponent > p {
                    point = curve.multiply(&point, p, budget)?;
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
                    budget.work(6)?;
                    let following = curve.add(&next, &base, &point);
                    point = next;
                    next = following;
                    scalar += 1;
                }
                product = product * &point.z % n;
                terms.push(point.z.clone());
            }
            budget.work(64)?;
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
    use crate::engine::expr::prime::LIMITS;
    use num_traits::Zero;

    fn budget() -> FactorBudget {
        FactorBudget {
            limits: LIMITS,
            weight: 1,
            used: 0,
        }
    }
    fn primes(bound: u32) -> Vec<u32> {
        let mut buffer = NaiveBuffer::new();
        buffer.reserve(u64::from(bound));
        buffer
            .iter()
            .copied()
            .take_while(|&p| p <= u64::from(bound))
            .map(|p| p as u32)
            .collect()
    }
    #[test]
    fn prime_lucas_matches_linear_recurrence() {
        let n = BigUint::from(101u32);
        let x = BigUint::from(7u32);
        let (mut a, mut b) = (BigUint::from(2u32), x.clone());
        for k in 1..40 {
            assert_eq!(lucas(&x, k, &n, &mut budget()).unwrap(), b);
            let next = (&x * &b + &n - &a) % &n;
            a = b;
            b = next;
        }
    }
    #[test]
    fn prime_pm1_second_stage_adds_a_missing_factor() {
        let n = BigUint::from(91_974_502_621u64)
            * BigUint::parse_bytes(b"1267650600228229401496703235413", 10).unwrap();
        let table = primes(B2);
        let end = table.partition_point(|&p| p <= B1);
        assert!(smooth(
            &n,
            false,
            &table[..end],
            3,
            &mut StdRng::seed_from_u64(42),
            &mut budget()
        )
        .unwrap()
        .is_none());
        let d = smooth(
            &n,
            false,
            &table,
            3,
            &mut StdRng::seed_from_u64(42),
            &mut budget(),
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
                &mut budget(),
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
                &mut budget()
            )
            .unwrap(),
            Some(59u32.into())
        );
    }
}
