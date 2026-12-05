use super::SieveControl;
mod kernel;
mod relations;
mod sieve;
mod timing;

use super::{controlled_primes, log2_big};
use crate::sieve_factor::gnfs::finite::PrimeLookup;
use kernel::Layout;
use num_bigint::{BigInt, BigUint};
use num_integer::Integer;
use num_traits::One;
use rand::rngs::StdRng;
use relations::Collector;
use sieve::Sieve;
use std::collections::HashSet;
use std::time::{Duration, Instant};
use timing::{WallTimes, WorkerTimes, record};

pub(super) const PRIME_LIMIT: u32 = 250_000;
const LOG_SCALE: f64 = 1.25;
const MIN_POLYS_PER_JOB: u32 = 256;

struct Prime {
    p: u32,
    root: u32,
}

struct Parameters {
    base_size: usize,
    half: usize,
    prime_bound: u32,
}

impl Parameters {
    fn for_bits(bits: u64) -> Self {
        let (base_size, half, prime_bound) = match bits {
            ..=70 => (140, 4_096, PRIME_LIMIT),
            71..=95 => (260, 8_192, PRIME_LIMIT),
            96..=122 => (510, 16_384, PRIME_LIMIT),
            123..=145 => (950, 16_384, PRIME_LIMIT),
            146..=170 => (1_650, 32_768, PRIME_LIMIT),
            171..=200 => (3_200, 65_536, PRIME_LIMIT),
            201..=230 => (6_500, 65_536, PRIME_LIMIT),
            231..=250 => (11_000, 65_536, 350_000),
            251..=269 => (18_000, 65_536, 550_000),
            _ => (35_000, 65_536, 1_250_000),
        };
        Self {
            base_size,
            half,
            prime_bound,
        }
    }
}

struct Family {
    a: BigUint,
    indices: Vec<usize>,
    polynomials: u32,
}

struct Families<'a> {
    target: BigUint,
    base: &'a [Prime],
    pool: Vec<usize>,
    count: usize,
    used: HashSet<Vec<usize>>,
    rng: &'a mut StdRng,
    budget: u32,
}

impl Families<'_> {
    fn next(&mut self) -> Option<Family> {
        if self.budget == 0 || self.pool.len() < self.count {
            return None;
        }
        let (indices, a) = (0..256).find_map(|_| {
            let mut indices = rand::seq::index::sample(self.rng, self.pool.len(), self.count)
                .iter()
                .map(|index| self.pool[index])
                .collect::<Vec<_>>();
            indices.sort_unstable();
            let a: BigUint = indices
                .iter()
                .map(|&i| BigUint::from(self.base[i].p))
                .product();
            if (&a << 2usize) < self.target
                || a > (&self.target << 2usize)
                || !self.used.insert(indices.clone())
            {
                return None;
            }
            Some((indices, a))
        })?;
        let polynomials = self.budget.min(1u32 << (self.count - 1));
        self.budget -= polynomials;
        Some(Family {
            a,
            indices,
            polynomials,
        })
    }
}

pub(super) fn find_factor(
    n: &BigUint,
    primes: &[u32],
    rng: &mut StdRng,
    budget: u32,
    threads: usize,
    stats: bool,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    control.checkpoint()?;

    if budget == 0 {
        return None;
    }
    let started = Instant::now();
    let bits = n.bits();
    let params = Parameters::for_bits(bits);
    control.memory(
        0,
        params
            .half
            .saturating_mul(2048)
            .saturating_add(params.base_size.saturating_mul(1024))
            .saturating_add(params.prime_bound as usize * 8),
    )?;
    let multiplier = multiplier(n, primes);
    let kn = n * multiplier;
    let root = kn.sqrt();
    if &root * &root == kn {
        let divisor = root.gcd(n);
        return (!divisor.is_one() && &divisor != n).then_some(divisor);
    }
    let extended;
    let primes = if params.prime_bound > PRIME_LIMIT {
        extended = controlled_primes(params.prime_bound, control)?;
        &extended
    } else {
        primes
    };
    let mut base = Vec::with_capacity(params.base_size);
    for &p in primes {
        let rem = residue(&kn, p);
        if rem == 0 && residue(n, p) == 0 {
            return Some(p.into());
        }
        if let Some(root) = prime_sqrt(rem, p) {
            base.push(Prime { p, root });
            if base.len() == params.base_size {
                break;
            }
        }
    }
    let largest_prime = base.last()?.p;
    // For kN = 1 mod 8, odd B lets (2Ax+B)^2-kN be divided by 4A.
    let stride = if residue(&kn, 8) == 1 { 2 } else { 1 };
    let target = (&kn << 1usize).sqrt() / (params.half * stride as usize);
    let kn = BigInt::from(kn);
    let large_limit = largest_prime * if bits >= 251 { 160 } else { 64 };
    let cofactor_limit = (u64::from(largest_prime) * u64::from(large_limit) * 2).min((1 << 48) - 1);
    let lookup = PrimeLookup::new(large_limit);
    let layout = Layout::new(&base, params.half);
    let mut collector = Collector::new(n, &base, control);
    let mut timing = WallTimes::default();
    if target < BigUint::from(32u32) {
        // Small inputs use adjacent intervals of the same polynomial family A = 1.
        let mut sieve = Sieve::new(
            n,
            &kn,
            &base,
            &lookup,
            &layout,
            large_limit,
            cofactor_limit,
            control,
        );
        sieve.timing = stats.then(WorkerTimes::default);
        let a = BigInt::one();
        let mut b = BigInt::from(root);
        let mut factor = None;
        if stats {
            timing.setup = started.elapsed();
        }
        for _ in 0..budget {
            control.checkpoint()?;
            let mut clock = stats.then(Instant::now);
            let relations = sieve.linear(&a, &b);
            record(&mut clock, &mut timing.screening);
            factor = relations
                .into_iter()
                .find_map(|relation| collector.add(relation));
            record(&mut clock, &mut timing.merge);
            if factor.is_some() {
                break;
            }
            b += 2 * params.half;
        }
        if stats {
            timing.report(started.elapsed());
            WorkerTimes::report(sieve.timing.iter());
        }
        return factor;
    }

    let target_log = log2_big(&target);
    let count = if (270..=299).contains(&bits) {
        11
    } else {
        (target_log / (0.78 * f64::from(largest_prime).log2()))
            .round()
            .clamp(1.0, 12.0) as usize
    };
    let ideal = (target_log / count as f64).exp2();
    let pool: Vec<_> = base
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            let p = f64::from(item.p);
            (item.p > 2 && item.root != 0 && p >= 0.55 * ideal && p <= 1.8 * ideal).then_some(index)
        })
        .collect();
    let mut families = Families {
        target,
        base: &base,
        pool,
        count,
        used: HashSet::new(),
        rng,
        budget,
    };
    let threads = threads.min(budget as usize);
    let mut workers: Vec<_> = (0..threads)
        .map(|_| {
            let mut worker = Sieve::new(
                n,
                &kn,
                &base,
                &lookup,
                &layout,
                large_limit,
                cofactor_limit,
                control,
            );
            worker.timing = stats.then(WorkerTimes::default);
            worker
        })
        .collect();
    let mut sieved = 0;
    let mut last_progress = started;
    if stats {
        timing.setup = started.elapsed();
        eprintln!(
            "siqs: bits={bits} threads={threads} multiplier={multiplier} stride={stride} base={} pmax={largest_prime} interval={} q={count} large_limit={large_limit} cofactor_limit={cofactor_limit}",
            base.len(),
            2 * params.half,
        );
    }
    let mut exhausted = false;
    while !exhausted {
        control.checkpoint()?;
        let mut batch = Vec::new();
        for _ in 0..threads {
            let mut jobs = Vec::new();
            let mut scheduled = 0;
            let minimum = if threads == 1 { 1 } else { MIN_POLYS_PER_JOB };
            while scheduled < minimum {
                let Some(family) = families.next() else {
                    exhausted = true;
                    break;
                };
                scheduled += family.polynomials;
                jobs.push(family);
            }
            if !jobs.is_empty() {
                sieved += scheduled;
                batch.push(jobs);
            }
            if exhausted {
                break;
            }
        }
        let collect = |worker: &mut Sieve<'_>, jobs: Vec<Family>| {
            jobs.into_iter()
                .flat_map(|family| worker.family(family, stride))
                .collect::<Vec<_>>()
        };
        let mut clock = stats.then(Instant::now);
        let batches: Vec<_> = workers
            .iter_mut()
            .zip(batch)
            .map(|(worker, jobs)| collect(worker, jobs))
            .collect();
        control.checkpoint()?;
        record(&mut clock, &mut timing.screening);
        let mut factor = batches
            .into_iter()
            .flatten()
            .find_map(|relation| collector.add(relation));
        record(&mut clock, &mut timing.merge);
        control.memory(5, 0)?;
        if factor.is_none() {
            factor = collector.solve(threads, stats.then_some(&mut timing), exhausted);
        }
        if stats
            && (factor.is_some() || exhausted || last_progress.elapsed() >= Duration::from_secs(15))
        {
            let [smooth, one_lp, two_lp] = collector.counts;
            eprintln!(
                "siqs: polynomials={sieved} smooth={smooth} one_lp={one_lp} two_lp={two_lp} completed={} seconds={:.3}",
                collector.completed(),
                started.elapsed().as_secs_f64(),
            );
            last_progress = Instant::now();
        }
        if factor.is_some() || exhausted {
            if stats {
                timing.report(started.elapsed());
                WorkerTimes::report(workers.iter().filter_map(|worker| worker.timing.as_ref()));
            }
            return factor;
        }
    }
    None
}
fn signed_residue(n: &BigInt, p: u32) -> u32 {
    let rem = residue(n.magnitude(), p);
    if n.sign() == num_bigint::Sign::Minus && rem != 0 {
        p - rem
    } else {
        rem
    }
}

fn mul_mod(a: u32, b: u32, p: u32) -> u32 {
    (u64::from(a) * u64::from(b) % u64::from(p)) as u32
}

fn pow_mod(mut base: u32, mut exponent: u32, p: u32) -> u32 {
    let mut result = 1;
    while exponent != 0 {
        if exponent & 1 != 0 {
            result = mul_mod(result, base, p);
        }
        base = mul_mod(base, base, p);
        exponent >>= 1;
    }
    result
}

fn inverse(a: u32, p: u32) -> u32 {
    if a == 0 {
        return 0;
    }
    let modulus = p as i32;
    modulus.extended_gcd(&(a as i32)).y.rem_euclid(modulus) as u32
}

fn residue(n: &BigUint, p: u32) -> u32 {
    let modulus = u64::from(p);
    n.iter_u32_digits()
        .rev()
        .fold(0u64, |r, digit| ((r << 32) | u64::from(digit)) % modulus) as u32
}

fn prime_sqrt(value: u32, p: u32) -> Option<u32> {
    if p == 2 || value == 0 {
        return Some(value);
    }
    if pow_mod(value, (p - 1) / 2, p) != 1 {
        return None;
    }
    if p % 4 == 3 {
        return Some(pow_mod(value, (p + 1) / 4, p));
    }
    // Tonelli–Shanks for odd primes p ≡ 1 mod 4.
    let mut twos = (p - 1).trailing_zeros();
    let odd = (p - 1) >> twos;
    let nonsquare = (2..p).find(|&a| pow_mod(a, (p - 1) / 2, p) == p - 1)?;
    let mut z = pow_mod(nonsquare, odd, p);
    let mut t = pow_mod(value, odd, p);
    let mut root = pow_mod(value, odd.div_ceil(2), p);
    while t != 1 {
        let mut i = 0;
        let mut squared = t;
        while squared != 1 {
            squared = mul_mod(squared, squared, p);
            i += 1;
        }
        let b = pow_mod(z, 1 << (twos - i - 1), p);
        z = mul_mod(b, b, p);
        root = mul_mod(root, b, p);
        t = mul_mod(t, z, p);
        twos = i;
    }
    Some(root)
}

fn multiplier(n: &BigUint, primes: &[u32]) -> u32 {
    [
        1, 3, 5, 7, 11, 13, 15, 17, 19, 21, 23, 29, 31, 33, 35, 37, 39, 41, 43, 47, 51, 53, 55, 57,
        59, 61, 65, 67, 69, 71, 73, 77, 79, 83, 85, 89, 91, 93, 95, 97,
    ]
    .into_iter()
    .max_by(|&left, &right| {
        let score = |k: u32| {
            let mut score = -0.5 * f64::from(k).ln();
            if residue(n, 8) * k % 8 == 1 {
                score += 2.0 * std::f64::consts::LN_2;
            }
            for &p in primes.iter().skip(1).take(48) {
                let v = mul_mod(residue(n, p), k, p);
                let log = f64::from(p).ln() / f64::from(p - 1);
                if v == 0 {
                    score += log;
                } else if pow_mod(v, (p - 1) / 2, p) == 1 {
                    score += 2.0 * log;
                }
            }
            score
        };
        score(left).total_cmp(&score(right))
    })
    .unwrap()
}
