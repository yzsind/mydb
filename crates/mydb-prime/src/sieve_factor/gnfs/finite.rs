type Poly = Vec<u64>;

/// Reuse the same odd-only sieve for all relation cofactors up to the
/// selected large-prime bound.
pub(crate) struct PrimeLookup {
    limit: u32,
    composite: Vec<u64>,
}

impl PrimeLookup {
    pub(crate) fn new(limit: u32) -> Self {
        let end = limit as usize / 2 + 1;
        let mut composite = vec![0; end.div_ceil(64)];
        for p in (3..=limit.isqrt() as usize).step_by(2) {
            let index = p / 2;
            if composite[index / 64] & (1 << (index % 64)) != 0 {
                continue;
            }
            for index in (p * p / 2..end).step_by(p) {
                composite[index / 64] |= 1 << (index % 64);
            }
        }
        Self { limit, composite }
    }

    #[inline]
    pub(crate) fn is_prime(&self, n: u64) -> bool {
        if n > u64::from(self.limit) {
            return is_prime(n);
        }
        if n < 3 || n.is_multiple_of(2) {
            return n == 2;
        }
        let index = n as usize / 2;
        self.composite[index / 64] & (1 << (index % 64)) == 0
    }
}

pub(super) fn mul(a: u64, b: u64, m: u64) -> u64 {
    if let Some(product) = a.checked_mul(b) {
        product % m
    } else {
        (u128::from(a) * u128::from(b) % u128::from(m)) as u64
    }
}

pub(super) fn pow(x: u64, exponent: u64, m: u64) -> u64 {
    pow_with(x, exponent, 1, |x, y| mul(x, y, m))
}

fn pow_with(
    mut x: u64,
    mut exponent: u64,
    mut value: u64,
    multiply: impl Fn(u64, u64) -> u64,
) -> u64 {
    while exponent != 0 {
        if exponent & 1 != 0 {
            value = multiply(value, x);
        }
        x = multiply(x, x);
        exponent >>= 1;
    }
    value
}

pub(super) fn is_prime(n: u64) -> bool {
    if n < 2 || n.is_multiple_of(2) {
        return n == 2;
    }
    let small = u32::try_from(n).is_ok();
    let witnesses: &[u64] = if small {
        &[2, 7, 61]
    } else {
        &[2, 325, 9_375, 28_178, 450_775, 9_780_504, 1_795_265_022]
    };
    if n < Montgomery::LIMIT {
        let field = Montgomery::new(n);
        let radix_squared = mul(field.one, field.one, n);
        return check_witnesses(
            n,
            witnesses,
            field.one,
            n - field.one,
            |x| field.mul(x, radix_squared),
            |x, y| field.mul(x, y),
        );
    }
    check_witnesses(n, witnesses, 1, n - 1, |x| x, |x, y| mul(x, y, n))
}

fn check_witnesses(
    n: u64,
    witnesses: &[u64],
    one: u64,
    minus_one: u64,
    encode: impl Fn(u64) -> u64,
    multiply: impl Fn(u64, u64) -> u64,
) -> bool {
    let twos = (n - 1).trailing_zeros();
    let odd = (n - 1) >> twos;
    witnesses
        .iter()
        .copied()
        .map(|a| if a < n { a } else { a % n })
        .all(|a| {
            if a == 0 {
                return true;
            }
            let mut x = pow_with(encode(a), odd, one, &multiply);
            x == one
                || x == minus_one
                || (1..twos).any(|_| {
                    x = multiply(x, x);
                    x == minus_one
                })
        })
}

/// Montgomery arithmetic for odd moduli below 2^48. The reduction sum fits
/// in u128, and both Miller–Rabin and Brent can stay in this representation.
pub(super) struct Montgomery {
    pub(super) n: u64,
    inverse: u64,
    pub(super) one: u64,
}

impl Montgomery {
    const LIMIT: u64 = 1 << 48;

    pub(super) fn new(n: u64) -> Self {
        debug_assert!(1 < n && n < Self::LIMIT && n % 2 == 1);
        let mut inverse = 1u64;
        for _ in 0..6 {
            inverse = inverse.wrapping_mul(2u64.wrapping_sub(n.wrapping_mul(inverse)));
        }
        // An odd n > 1 cannot divide 2^64, so the increment cannot reach n.
        Self {
            n,
            inverse: inverse.wrapping_neg(),
            one: u64::MAX % n + 1,
        }
    }

    pub(super) fn reduce_sum(&self, value: u64) -> u64 {
        if value >= self.n {
            value - self.n
        } else {
            value
        }
    }

    pub(super) fn mul(&self, a: u64, b: u64) -> u64 {
        let product = u128::from(a) * u128::from(b);
        let multiple = (product as u64).wrapping_mul(self.inverse);
        let result = (product + u128::from(multiple) * u128::from(self.n)) >> 64;
        self.reduce_sum(result as u64)
    }
}

fn trim(f: &mut Poly) {
    while f.last() == Some(&0) {
        f.pop();
    }
}

fn monic(mut f: Poly, p: u64) -> Poly {
    trim(&mut f);
    if let Some(&lead) = f.last()
        && lead != 1
    {
        let inverse = pow(lead, p - 2, p);
        for coefficient in &mut f {
            *coefficient = *coefficient * inverse % p;
        }
    }
    f
}

fn remainder(mut f: Poly, divisor: &[u64], p: u64) -> Poly {
    while f.len() >= divisor.len() {
        let offset = f.len() - divisor.len();
        let lead = f.pop().unwrap();
        for (slot, &coefficient) in f[offset..].iter_mut().zip(divisor) {
            *slot = (*slot + p - lead * coefficient % p) % p;
        }
        trim(&mut f);
    }
    f
}

fn gcd(mut a: Poly, mut b: Poly, p: u64) -> Poly {
    b = monic(b, p);
    while b.len() > 1 {
        let r = monic(remainder(a, &b, p), p);
        a = b;
        b = r;
    }
    if b.is_empty() { a } else { b }
}

fn multiply(a: &[u64], b: &[u64], f: &[u64], p: u64) -> Poly {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let mut result = vec![0; a.len() + b.len() - 1];
    for (i, &x) in a.iter().enumerate() {
        for (j, &y) in b.iter().enumerate() {
            result[i + j] += x * y;
        }
    }
    for x in &mut result {
        *x %= p;
    }
    remainder(result, f, p)
}

fn power(mut a: Poly, mut exponent: u64, f: &[u64], p: u64) -> Poly {
    let mut value = vec![1];
    while exponent != 0 {
        if exponent & 1 != 0 {
            value = multiply(&value, &a, f, p);
        }
        a = multiply(&a, &a, f, p);
        exponent >>= 1;
    }
    value
}

fn frobenius_gcd(f: &[u64], exponent: u64, p: u64) -> Poly {
    let mut x = power(vec![0, 1], exponent, f, p);
    x.resize(x.len().max(2), 0);
    x[1] = (x[1] + p - 1) % p;
    gcd(f.to_vec(), x, p)
}

/// A quartic is irreducible if it has no factor of degree one or two.
pub(super) fn irreducible_quartic(f: Poly, p: u32) -> bool {
    let p = u64::from(p);
    let f = monic(f, p);
    f.len() == 5 && frobenius_gcd(&f, p * p, p).len() == 1
}

pub(super) fn roots(f: Poly, p: u32) -> Vec<u32> {
    let p = u64::from(p);
    let f = monic(f, p);
    if f.len() <= 1 {
        return Vec::new();
    }
    if p <= 257 {
        return (0..p)
            .filter(|&x| f.iter().rev().fold(0, |v, &c| (v * x + c) % p) == 0)
            .map(|x| x as u32)
            .collect();
    }
    let mut pending = vec![frobenius_gcd(&f, p, p)];
    let mut roots = Vec::new();
    while let Some(part) = pending.pop() {
        if part.len() <= 1 {
            continue;
        }
        if part.len() == 2 {
            roots.push(((p - part[0]) % p) as u32);
            continue;
        }
        for shift in 0..p {
            let mut classes = power(vec![shift, 1], (p - 1) / 2, &part, p);
            classes.resize(classes.len().max(1), 0);
            classes[0] = (classes[0] + p - 1) % p;
            let positive = gcd(part.clone(), classes.clone(), p);
            let zero = (p - shift) % p;
            let has_zero = part.iter().rev().fold(0, |v, &c| (v * zero + c) % p) == 0;
            classes[0] = (classes[0] + 2) % p;
            let negative = gcd(part.clone(), classes, p);
            // The gcd computations partition the roots into the two quadratic
            // character classes, with x = -shift handled separately.
            if positive.len() < part.len() && negative.len() < part.len() {
                if has_zero {
                    roots.push(zero as u32);
                }
                pending.push(positive);
                pending.push(negative);
                break;
            }
        }
    }
    roots.sort_unstable();
    roots
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cofactor_prime_lookup_matches_primality_across_its_limit() {
        for limit in [0, 1, 2, 97, 128, 4096, 4097] {
            let lookup = PrimeLookup::new(limit);
            for n in 0..u64::from(limit) + 20 {
                assert_eq!(lookup.is_prime(n), is_prime(n), "limit={limit}, n={n}");
            }
        }
    }

    #[test]
    fn montgomery_primality_matches_division_for_cofactor_sized_inputs() {
        let bases = [2, 325, 9_375, 28_178, 450_775, 9_780_504, 1_795_265_022];
        for start in [(1 << 32) - 15, 19_899_999_999_999, Montgomery::LIMIT - 111] {
            for n in (start..start + 64).step_by(2) {
                let direct = check_witnesses(n, &bases, 1, n - 1, |x| x, |x, y| mul(x, y, n));
                assert_eq!(is_prime(n), direct, "n={n}");
            }
        }
    }

    #[test]
    fn finite_field_splitting_matches_brute_force() {
        for p in [263, 1009, 9973] {
            let modulus = u64::from(p);
            for c in 0..20 {
                let f = vec![c, 2 * c, 13, 40, u64::from(c % 3 != 0)];
                let expected: Vec<_> = (0..modulus)
                    .filter(|&x| {
                        f.iter()
                            .rev()
                            .fold(0, |v, &coefficient| (v * x + coefficient) % modulus)
                            == 0
                    })
                    .map(|x| x as u32)
                    .collect();
                assert_eq!(roots(f, p), expected);
            }
        }
    }
}
