use super::finite;
use super::polynomial::Quartic;
use crate::sieve_factor::SieveControl;
use num_bigint::{BigInt, BigUint};
use num_integer::Integer;
use num_traits::{Signed, ToPrimitive, Zero};

const SHORTLIST: usize = 48;
const SPECIAL_ROOTS: usize = 64;

struct Prime {
    p: u64,
    squared: u64,
    n_mod_squared: u64,
}

impl Prime {
    fn new(n: &BigUint, p: u32) -> Self {
        let p = u64::from(p);
        let squared = p * p;
        let n_mod_squared = n.iter_u64_digits().rev().fold(0u64, |r, limb| {
            ((u128::from(r) << 64 | u128::from(limb)) % u128::from(squared)) as u64
        });
        Self {
            p,
            squared,
            n_mod_squared,
        }
    }

    fn lifts(&self, leading: u32, center: i128) -> Vec<u64> {
        let p = self.p;
        if u64::from(leading).is_multiple_of(p) {
            return Vec::new();
        }
        let scale = 256 * u64::from(leading).pow(3);
        let target = finite::mul(self.n_mod_squared, scale, self.squared);
        if target.is_multiple_of(p) {
            return Vec::new();
        }
        let roots = if p % 4 == 3 {
            // In the odd-order subgroup, taking two square roots recovers x.
            let exponent = (p + 1) / 4;
            let root = finite::pow(finite::pow(target % p, exponent, p), exponent, p);
            if finite::pow(root, 4, p) != target % p {
                return Vec::new();
            }
            vec![root as u32, (p - root) as u32]
        } else {
            finite::roots(vec![p - target % p, 0, 0, 0, 1], p as u32)
        };
        let center = center.rem_euclid(i128::from(self.squared)) as u64;
        roots
            .into_iter()
            .map(|root| {
                let root = u64::from(root);
                let difference =
                    (target + self.squared - finite::pow(root, 4, self.squared)) % self.squared;
                let inverse = finite::pow(4 * finite::pow(root, 3, p) % p, p - 2, p);
                let lift = root + p * finite::mul(difference / p, inverse, p);
                (lift + self.squared - center) % self.squared
            })
            .collect()
    }
}

pub(super) fn quartics(
    n: &BigUint,
    small_primes: &[u32],
    _workers: usize,
    control: &dyn SieveControl,
) -> Vec<Quartic> {
    if control.checkpoint().is_none() {
        return Vec::new();
    }

    // Kleinjung search in the bounded degree-four range. The CRT search
    // offsets are represented with i128.
    let (first_prime, last_leading) = match n.bits() {
        200..=216 => (950, 22_000),
        217..=233 => (1800, 44_000),
        234..=250 => (3600, 84_000),
        251..=279 => (10_000, 50_000),
        280..=384 => (10_000, 100_000),
        _ => return Vec::new(),
    };
    let Some(primes) = crate::sieve_factor::controlled_primes(2 * first_prime, control) else {
        return Vec::new();
    };
    let primes: Vec<_> = primes
        .into_iter()
        .filter(|&p| p >= first_prime)
        .map(|p| Prime::new(n, p))
        .collect();
    let small: Vec<_> = small_primes
        .iter()
        .copied()
        .filter(|&p| p >= 3)
        .map(|p| Prime::new(n, p))
        .collect();
    let wide = n.bits() >= 280;
    let search = CollisionSearch {
        control,
        n,
        primes: &primes,
        small: &small,
        window: i64::from(2 * first_prime).pow(2),
        shortlist: if wide { 128 } else { SHORTLIST },
        wide,
    };
    let leading: Vec<_> = (60..=last_leading).step_by(60).collect();
    let best = search.candidates(&leading);
    let mut root_optimized = Vec::new();
    let mut size_optimized = Vec::new();
    for (_, mut candidate) in best {
        if control.checkpoint().is_none() {
            return Vec::new();
        }
        let span = candidate.skew;
        let mut best_size = size_score(&candidate).0;
        let mut translation = None;
        for i in (-8..=8).filter(|&i| i != 0) {
            let shifted = translate(&candidate, span * i / 8);
            if !shifted.m.is_positive() {
                continue;
            }
            let (size, _) = size_score(&shifted);
            if size < best_size {
                best_size = size;
                translation = Some(shifted);
            }
        }
        if let Some(shifted) = translation {
            candidate = shifted;
        }
        size_optimized.push(size_and_roots(candidate.clone(), small_primes));
        root_optimized.extend(rotations(&candidate, small_primes, wide));
    }
    size_optimized.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    root_optimized.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
    let mut tested = std::collections::HashSet::new();
    // Try both the balanced size/alpha score and the integrated
    // smoothness score. Restrict duplicate rotations of a given pair.
    size_optimized
        .into_iter()
        .take(if wide { 4 } else { 2 })
        .chain(root_optimized)
        .filter_map(|(_, mut polynomial)| {
            let key = (
                polynomial.leading,
                polynomial.denominator,
                polynomial.m.clone(),
            );
            if !tested.insert(key) {
                return None;
            }
            polynomial.inert_prime = small_primes
                .iter()
                .copied()
                .filter(|&p| p > 2 && !polynomial.leading.is_multiple_of(p))
                .find(|&p| finite::irreducible_quartic(polynomial.reduced_coefficients(p), p))?;
            Some(polynomial)
        })
        .take(if wide { 12 } else { 4 })
        .collect()
}

struct CollisionSearch<'a> {
    control: &'a dyn SieveControl,
    n: &'a BigUint,
    primes: &'a [Prime],
    small: &'a [Prime],
    window: i64,
    shortlist: usize,
    wide: bool,
}

impl CollisionSearch<'_> {
    fn candidates(&self, leading_values: &[u32]) -> Vec<(f64, Quartic)> {
        let mut hits = Vec::new();
        let mut best: Vec<(f64, Quartic)> = Vec::new();

        for &leading in leading_values {
            if self.control.checkpoint().is_none() {
                return Vec::new();
            }
            let scale = 256 * u64::from(leading).pow(3);
            let Some(center) = (self.n * scale).nth_root(4).to_i128() else {
                continue;
            };
            let lifts: Vec<_> = self
                .primes
                .iter()
                .map(|p| p.lifts(leading, center))
                .collect();
            let special = special_roots(self.small, leading, center, self.window, self.wide);
            for (q, residues) in special {
                if self.control.checkpoint().is_none() {
                    return Vec::new();
                }
                let q2 = q * q;
                let inverses: Vec<_> = self
                    .primes
                    .iter()
                    .map(|p| inverse_mod(q2, p.squared))
                    .collect();
                for residue in residues {
                    hits.clear();
                    for ((prime, roots), &inverse) in self.primes.iter().zip(&lifts).zip(&inverses)
                    {
                        let modulus = prime.squared as i64;
                        let bias = residue % prime.squared;
                        for &root in roots {
                            let shift =
                                finite::mul(root + prime.squared - bias, inverse, prime.squared);
                            let first =
                                (shift as i64 + self.window).rem_euclid(modulus) - self.window;
                            hits.extend(
                                (first..=self.window)
                                    .step_by(modulus as usize)
                                    .map(|i| (i, prime.p)),
                            );
                        }
                    }
                    hits.sort_unstable();
                    for pair in hits.windows(2) {
                        let [(i, p1), (j, p2)] = [pair[0], pair[1]];
                        if i != j || p1 == p2 {
                            continue;
                        }
                        let lifted = center + i128::from(residue) + i128::from(i) * i128::from(q2);
                        let Some(mut candidate) = expand(self.n, leading, p1 * p2 * q, lifted)
                        else {
                            continue;
                        };
                        let (score, skew) = size_score(&candidate);
                        candidate.skew = skew;
                        if best.iter().any(|(_, p)| {
                            p.denominator == candidate.denominator
                                && p.leading == candidate.leading
                                && p.m == candidate.m
                        }) {
                            continue;
                        }
                        if best.len() < self.shortlist || score < best[self.shortlist - 1].0 {
                            best.push((score, candidate));
                            best.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
                            best.truncate(self.shortlist);
                        }
                    }
                }
            }
        }

        best
    }
}

fn size_and_roots(mut polynomial: Quartic, primes: &[u32]) -> (f64, Quartic) {
    let score = |polynomial: &mut Quartic| {
        let (size, skew) = size_score(polynomial);
        polynomial.skew = skew;
        let gain: f64 = primes
            .iter()
            .copied()
            .take_while(|&p| p <= 199)
            .map(|p| {
                let count = polynomial
                    .roots(p)
                    .into_iter()
                    .filter(|&r| polynomial.derivative_mod(i64::from(r), i64::from(p)) != 0)
                    .count();
                let p = f64::from(p);
                count as f64 * p * p.log2() / (p * p - 1.0)
            })
            .sum();
        size - gain
    };
    let mut best = score(&mut polynomial);
    for degree in (0..=2).rev() {
        let mut best_rotation = None;
        for k in [-2, -1, 1, 2] {
            let mut coefficients = polynomial.coefficients.clone();
            coefficients[degree] -= &polynomial.m * k;
            coefficients[degree + 1] += BigInt::from(polynomial.denominator) * k;
            let mut rotated = Quartic::new(
                polynomial.m.clone(),
                polynomial.denominator,
                polynomial.leading,
                coefficients,
                polynomial.skew,
            );
            let next = score(&mut rotated);
            if next < best {
                best = next;
                best_rotation = Some(rotated);
            }
        }
        if let Some(rotation) = best_rotation {
            polynomial = rotation;
        }
    }
    (best, polynomial)
}

fn translate(polynomial: &Quartic, shift: i64) -> Quartic {
    let a = &polynomial.coefficients;
    let leading = BigInt::from(polynomial.leading);
    let x = BigInt::from(shift);
    let x2 = x.pow(2);
    let x3 = &x2 * &x;
    let coefficients = [
        &a[0] + &a[1] * &x + &a[2] * &x2 + &a[3] * &x3 + &leading * &x3 * &x,
        &a[1] + 2 * &a[2] * &x + 3 * &a[3] * &x2 + 4 * &leading * &x3,
        &a[2] + 3 * &a[3] * &x + 6 * &leading * &x2,
        &a[3] + 4 * &leading * &x,
    ];
    let m = &polynomial.m - &x * polynomial.denominator;
    Quartic::new(
        m,
        polynomial.denominator,
        polynomial.leading,
        coefficients,
        polynomial.skew,
    )
}

fn inverse_mod(a: u64, modulus: u64) -> u64 {
    let modulus = modulus as i64;
    let gcd = ((a % modulus as u64) as i64).extended_gcd(&modulus);
    debug_assert_eq!(gcd.gcd, 1);
    gcd.x.rem_euclid(modulus) as u64
}

fn special_roots(
    primes: &[Prime],
    leading: u32,
    center: i128,
    window: i64,
    wide: bool,
) -> Vec<(u64, Vec<u64>)> {
    let mut available: Vec<_> = primes
        .iter()
        .map(|p| (p.p, p.lifts(leading, center)))
        .filter(|(_, roots)| !roots.is_empty())
        .collect();
    available.sort_by_key(|(p, roots)| (std::cmp::Reverse(roots.len()), *p));
    let mut count = 0;
    let mut product = 1;
    for (prime, _) in available.iter().take(if wide { 4 } else { 3 }) {
        let next = product * prime;
        if i128::from(next) * i128::from(window).pow(2) >= center {
            break;
        }
        count += 1;
        product = next;
    }

    let mut result = vec![(1, vec![0])];
    if count != 0 {
        let mut remaining = if wide { 256 } else { SPECIAL_ROOTS };
        combine_special_roots(&available, count, 1, &[0], &mut remaining, &mut result);
        if wide && count == 4 {
            let mut shorter = SPECIAL_ROOTS;
            combine_special_roots(&available, count - 1, 1, &[0], &mut shorter, &mut result);
        }
    }
    result
}

fn combine_special_roots(
    primes: &[(u64, Vec<u64>)],
    count: usize,
    q: u64,
    residues: &[u64],
    remaining: &mut usize,
    output: &mut Vec<(u64, Vec<u64>)>,
) {
    if count == 0 {
        let take = residues.len().min(*remaining);
        output.push((q, residues[..take].to_vec()));
        *remaining -= take;
        return;
    }
    let q2 = q * q;
    for (index, (p, roots)) in primes.iter().enumerate() {
        if *remaining == 0 || primes.len() - index < count {
            break;
        }
        let p2 = p * p;
        let inverse = inverse_mod(q2, p2);
        let combined: Vec<_> = residues
            .iter()
            .flat_map(|&r| {
                roots
                    .iter()
                    .map(move |&s| r + q2 * finite::mul(s + p2 - r % p2, inverse, p2))
            })
            .collect();
        combine_special_roots(
            &primes[index + 1..],
            count - 1,
            q * p,
            &combined,
            remaining,
            output,
        );
    }
}

fn balanced(value: BigInt, modulus: &BigInt) -> BigInt {
    let value = value.mod_floor(modulus);
    if (&value << 1) >= *modulus {
        value - modulus
    } else {
        value
    }
}

fn expand(n: &BigUint, leading: u32, denominator: u64, lifted: i128) -> Option<Quartic> {
    let l = BigInt::from(denominator);
    let scale = BigInt::from(4 * leading);
    let lifted = BigInt::from(lifted);
    let c3 = balanced(&lifted * l.modinv(&scale)?, &scale);
    let m = (lifted - &c3 * &l) / &scale;
    if !m.is_positive() {
        return None;
    }
    let inverse = m.modinv(&l)?;
    let (mut t, remainder) = (BigInt::from(n.clone()) - m.pow(4) * leading).div_rem(&l);
    if !remainder.is_zero() {
        return None;
    }
    t -= &c3 * m.pow(3);
    let mut coefficients = std::array::from_fn(|_| BigInt::zero());
    coefficients[3] = c3;
    for degree in (1..=2).rev() {
        let (next, remainder) = t.div_rem(&l);
        if !remainder.is_zero() {
            return None;
        }
        t = next;
        let power = m.pow(degree as u32);
        let base = t.div_floor(&power);
        let correction = balanced(inverse.pow(degree as u32) * &t - &base, &l);
        coefficients[degree] = base + correction;
        t -= &coefficients[degree] * power;
    }
    coefficients[0] = t / &l;
    Some(Quartic::new(m, denominator, leading, coefficients, 1))
}

fn size_score(polynomial: &Quartic) -> (f64, i64) {
    let logs = polynomial
        .coefficients
        .each_ref()
        .map(|c| crate::sieve_factor::log2_big(c.magnitude()));
    let lead = f64::from(polynomial.leading).log2();
    let m = crate::sieve_factor::log2_big(polynomial.m.magnitude());
    let l = (polynomial.denominator as f64).log2();
    (0..=40)
        .map(|i| {
            let skew = f64::from(i) / 2.0;
            let algebraic = logs
                .iter()
                .enumerate()
                .fold(lead + 2.0 * skew, |value, (j, log)| {
                    value.max(log + (j as f64 - 2.0) * skew)
                });
            let rational = (l + skew / 2.0).max(m - skew / 2.0);
            (algebraic + rational, skew.exp2() as i64)
        })
        .min_by(|a, b| a.0.total_cmp(&b.0))
        .unwrap()
}

// A linear rotation f + (u*x+v)*g preserves the resultant. Sieve the
// (u,v) rectangle modulo each small prime before evaluating Murphy E.
fn rotations(polynomial: &Quartic, primes: &[u32], wide: bool) -> Vec<(f64, Quartic)> {
    let tables: Vec<_> = primes
        .iter()
        .copied()
        .take_while(|&p| p <= 47)
        .map(|p| {
            let p = i64::from(p);
            let (g1, g0) = polynomial.rational_coefficients_mod(p);
            let mut table = vec![0.0; (p * p) as usize];
            let weight = p as f64 * (p as f64).ln() / (p * p - 1) as f64;
            for r in 0..p {
                let g = (g1 * r + g0).rem_euclid(p);
                if g == 0 {
                    continue;
                }
                let k = (-polynomial.value_mod(r, p) * inverse_mod(g as u64, p as u64) as i64)
                    .rem_euclid(p);
                for u in 0..p {
                    let v = (k - u * r).rem_euclid(p);
                    table[(u * p + v) as usize] += weight;
                }
            }
            (p, table)
        })
        .collect();
    let m = polynomial.m.to_f64().unwrap();
    let l = polynomial.denominator as f64;
    let skew = polynomial.skew as f64;
    let [a0, a1, a2, a3] = polynomial
        .coefficients
        .each_ref()
        .map(|a| a.to_f64().unwrap());
    let fixed = (a3.abs() / skew).max(f64::from(polynomial.leading));
    let base_size = fixed
        .max(a2.abs() / skew.powi(2))
        .max(a1.abs() / skew.powi(3))
        .max(a0.abs() / skew.powi(4));
    let u_limit = (3.0 * base_size * skew.powi(3) / m).clamp(1.0, 16.0) as i64;
    let v_limit = (3.0 * base_size * skew.powi(4) / m).clamp(4.0, 128.0) as i64;
    let mut shortlist = Vec::new();
    for u in -u_limit..=u_limit {
        for v in -v_limit..=v_limit {
            let root_gain: f64 = tables
                .iter()
                .map(|(p, table)| table[(u.rem_euclid(*p) * p + v.rem_euclid(*p)) as usize])
                .sum();
            let norm = fixed
                .max((a2 + l * u as f64).abs() / skew.powi(2))
                .max((a1 + l * v as f64 - m * u as f64).abs() / skew.powi(3))
                .max((a0 - m * v as f64).abs() / skew.powi(4));
            shortlist.push((norm.ln() - root_gain, u, v));
        }
    }
    shortlist.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
    shortlist
        .into_iter()
        .take(8)
        .map(|(_, u, v)| {
            let mut coefficients = polynomial.coefficients.clone();
            coefficients[0] -= &polynomial.m * v;
            coefficients[1] += BigInt::from(polynomial.denominator) * v - &polynomial.m * u;
            coefficients[2] += BigInt::from(polynomial.denominator) * u;
            let mut candidate = Quartic::new(
                polynomial.m.clone(),
                polynomial.denominator,
                polynomial.leading,
                coefficients,
                polynomial.skew,
            );
            candidate.skew = size_score(&candidate).1;
            (murphy_e(&candidate, primes, wide), candidate)
        })
        .collect()
}

fn affine_valuation(p: u32, root: u32, value: impl Fn(i64, i64) -> i64) -> f64 {
    let p = i64::from(p);
    let mut roots = vec![i64::from(root)];
    let mut modulus = p;
    let mut valuation = 1.0 / (p + 1) as f64;
    // The unramified tail is a geometric series. Enumerate Hensel lifts
    // only for multiple roots, with a bounded prime-power cutoff.
    for _ in 0..4 {
        let next = p * modulus;
        if next > 65_536 {
            break;
        }
        roots = roots
            .into_iter()
            .flat_map(|r| (r..next).step_by(modulus as usize))
            .filter(|&r| value(r, next) == 0)
            .collect();
        if roots.is_empty() {
            break;
        }
        valuation += roots.len() as f64 / (next + modulus) as f64;
        modulus = next;
    }
    valuation
}

fn algebraic_alpha(polynomial: &Quartic, primes: &[u32]) -> f64 {
    primes
        .iter()
        .map(|&p| {
            let prime = f64::from(p);
            let simple = prime / (prime * prime - 1.0);
            let mut valuation: f64 = polynomial
                .roots(p)
                .into_iter()
                .map(|r| {
                    if polynomial.derivative_mod(i64::from(r), i64::from(p)) != 0 {
                        simple
                    } else {
                        affine_valuation(p, r, |root, modulus| polynomial.value_mod(root, modulus))
                    }
                })
                .sum();
            if polynomial.leading.is_multiple_of(p) {
                valuation += if polynomial.projective_derivative(p) != 0 {
                    simple
                } else {
                    affine_valuation(p, 0, |root, modulus| {
                        polynomial.reciprocal_mod(root, modulus)
                    })
                };
            }
            (1.0 / (prime - 1.0) - valuation) * prime.ln()
        })
        .sum()
}

fn dickman(u: f64) -> f64 {
    const SCALE: usize = 128;
    const LIMIT: usize = 12 * SCALE;
    static VALUES: std::sync::LazyLock<Vec<f64>> = std::sync::LazyLock::new(|| {
        let mut values = vec![1.0; SCALE + 1];
        let mut sum = (SCALE - 1) as f64;
        // Use u*rho(u) = integral over [u-1,u] to keep the estimate
        // positive even where the smoothness probability is very small.
        for i in SCALE + 1..=LIMIT {
            let left = values[i - SCALE];
            let previous = values[i - 1];
            sum += previous;
            let value = (sum + 0.5 * left) / (i as f64 - 0.5);
            sum -= left;
            values.push(value);
        }
        values
    });
    if u <= 1.0 {
        return 1.0;
    }
    let index = u * SCALE as f64;
    if index >= LIMIT as f64 {
        return 0.0;
    }
    let i = index as usize;
    VALUES[i] + (index - i as f64) * (VALUES[i + 1] - VALUES[i])
}

fn murphy_e(polynomial: &Quartic, primes: &[u32], wide: bool) -> f64 {
    const SAMPLES: usize = 64;
    // CADO's c90 integration area and large-prime bounds for the
    // wider quartic search, versus the c70 settings on smaller inputs.
    let (area, lpb_f, lpb_g) = if wide {
        (4.214e11, 23.0, 23.0)
    } else {
        (3.909e10, 21.0, 20.0)
    };
    let skew = polynomial.skew as f64;
    let x_scale = (area * skew).sqrt();
    let y_scale = (area / skew).sqrt();
    let alpha_f = algebraic_alpha(polynomial, primes);
    let alpha_g: f64 = primes
        .iter()
        .map(|&p| {
            let p = f64::from(p);
            p.ln() / (p * p - 1.0)
        })
        .sum();
    let coefficients = polynomial
        .coefficients
        .each_ref()
        .map(|a| a.to_f64().unwrap());
    let m = polynomial.m.to_f64().unwrap();
    let l = polynomial.denominator as f64;
    let log_bf = lpb_f * std::f64::consts::LN_2;
    let log_bg = lpb_g * std::f64::consts::LN_2;
    (0..SAMPLES)
        .map(|i| {
            let theta = std::f64::consts::PI * (i as f64 + 0.5) / SAMPLES as f64;
            let x = x_scale * theta.cos();
            let y = y_scale * theta.sin();
            let mut y_power = 1.0;
            let mut f = f64::from(polynomial.leading);
            for c in coefficients.into_iter().rev() {
                y_power *= y;
                f = f * x + c * y_power;
            }
            let g = l * x - m * y;
            dickman((f.abs().ln() + alpha_f) / log_bf) * dickman((g.abs().ln() + alpha_g) / log_bg)
        })
        .sum::<f64>()
        / SAMPLES as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(
        debug_assertions,
        ignore = "large polynomial-selection regression; run in release mode"
    )]
    fn native_selector_builds_a_quartic_pair_with_the_requested_resultant() {
        let n: BigUint = "254479179150651281948497257266921503379279642219684364056461561473119652990129254548202051".parse().unwrap();
        let polynomial = quartics(
            &n,
            &crate::sieve_factor::primes_up_to(257),
            1,
            &crate::sieve_factor::NoControl,
        )
        .pop()
        .unwrap();
        let l = BigInt::from(polynomial.denominator);
        let got = polynomial.coefficients.iter().enumerate().fold(
            BigInt::from(polynomial.leading) * polynomial.m.pow(4),
            |sum, (i, coefficient)| {
                sum + coefficient * polynomial.m.pow(i as u32) * l.pow((4 - i) as u32)
            },
        );
        assert_eq!(got, BigInt::from(n));
        let element = [123.into(), (-47).into(), 35.into(), 19.into()];
        let square = polynomial.multiply(&element, &element);
        let root = polynomial
            .square_root(&square, &crate::sieve_factor::NoControl)
            .unwrap();
        assert_eq!(polynomial.multiply(&root, &root), square);
    }
}
