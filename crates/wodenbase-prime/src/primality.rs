use crate::{Context, Error, check_width};
use num_bigint::{BigUint, RandBigInt};
use num_traits::{One, ToPrimitive, Zero};
use rand::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algorithm {
    Auto,
    Bpsw,
    Mr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum Primality {
    Composite = 0,
    Probable = 1,
    Proven = 2,
}

#[derive(Clone, Copy, Debug)]
pub struct PrimalityTest {
    pub algorithm: Algorithm,
    pub rounds: usize,
}
impl Default for PrimalityTest {
    fn default() -> Self {
        Self {
            algorithm: Algorithm::Auto,
            rounds: 32,
        }
    }
}
impl PrimalityTest {
    pub(crate) fn validate<E>(self) -> Result<(), Error<E>> {
        if !(1..=64).contains(&self.rounds) {
            Err(crate::range("rounds must be between 1 and 64"))
        } else {
            Ok(())
        }
    }
    pub fn check<C: Context, R: Rng + ?Sized>(
        self,
        n: &BigUint,
        context: &mut C,
        rng: &mut R,
    ) -> Result<Primality, Error<C::Error>> {
        self.validate()?;
        check_width(n)?;
        context.checkpoint().map_err(Error::Control)?;
        let _memory = context.reserve(128 * 1024).map_err(Error::Control)?;
        self.check_inner(n, context, rng)
    }
    pub(crate) fn check_inner<C: Context, R: Rng + ?Sized>(
        self,
        n: &BigUint,
        context: &mut C,
        rng: &mut R,
    ) -> Result<Primality, Error<C::Error>> {
        context.checkpoint().map_err(Error::Control)?;
        if let Some(n) = n.to_u64() {
            return Ok(if is_prime64(n) {
                Primality::Proven
            } else {
                Primality::Composite
            });
        }
        if !n.bit(0) {
            return Ok(Primality::Composite);
        }
        for p in [3u32, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
            if (n % p).is_zero() {
                return Ok(Primality::Composite);
            }
        }
        // Reuse one Montgomery modulus across all witnesses. The basic
        // arithmetic backend does not perform primality decisions itself.
        match n.bits() {
            65..=128 => {
                return fixed_check(
                    self,
                    n,
                    &crate::modular::Montgomery::<{ crypto_bigint::nlimbs(128) }>::new(n),
                    context,
                    rng,
                );
            }
            129..=192 => {
                return fixed_check(
                    self,
                    n,
                    &crate::modular::Montgomery::<{ crypto_bigint::nlimbs(192) }>::new(n),
                    context,
                    rng,
                );
            }
            193..=256 => {
                return fixed_check(
                    self,
                    n,
                    &crate::modular::Montgomery::<{ crypto_bigint::nlimbs(256) }>::new(n),
                    context,
                    rng,
                );
            }
            _ => {}
        }
        let minus_one = n - 1u8;
        let twos = minus_one.trailing_zeros().unwrap();
        let odd = &minus_one >> twos;
        if self.algorithm != Algorithm::Mr
            && (!sprp(n, &minus_one, &odd, twos, &2u8.into(), context)?
                || !strong_lucas(n, context)?)
        {
            return Ok(Primality::Composite);
        }
        if self.algorithm != Algorithm::Bpsw {
            for _ in 0..self.rounds {
                context.checkpoint().map_err(Error::Control)?;
                let witness = rng.gen_biguint_range(&2u8.into(), &minus_one);
                if !sprp(n, &minus_one, &odd, twos, &witness, context)? {
                    return Ok(Primality::Composite);
                }
            }
        }
        context.checkpoint().map_err(Error::Control)?;
        Ok(Primality::Probable)
    }
}

fn fixed_check<M: crate::modular::Residues, C: Context, R: Rng + ?Sized>(
    test: PrimalityTest,
    n: &BigUint,
    math: &M,
    context: &mut C,
    rng: &mut R,
) -> Result<Primality, Error<C::Error>> {
    let minus_one = n - 1u32;
    let twos = minus_one.trailing_zeros().unwrap();
    let odd = &minus_one >> twos;
    let one = math.one();
    let negative_one = math.sub(&math.encode(BigUint::ZERO), &one);
    if test.algorithm != Algorithm::Mr
        && !fixed_sprp(math, &odd, twos, &2u32.into(), &one, &negative_one, context)?
    {
        return Ok(Primality::Composite);
    }
    if test.algorithm != Algorithm::Mr && !strong_lucas(n, context)? {
        return Ok(Primality::Composite);
    }
    if test.algorithm != Algorithm::Bpsw {
        for _ in 0..test.rounds {
            let witness = rng.gen_biguint_range(&2u32.into(), &minus_one);
            if !fixed_sprp(math, &odd, twos, &witness, &one, &negative_one, context)? {
                return Ok(Primality::Composite);
            }
        }
    }
    context.checkpoint().map_err(Error::Control)?;
    Ok(Primality::Probable)
}

fn fixed_sprp<M: crate::modular::Residues, C: Context>(
    math: &M,
    odd: &BigUint,
    twos: u64,
    base: &BigUint,
    one: &M::Value,
    negative_one: &M::Value,
    context: &mut C,
) -> Result<bool, Error<C::Error>> {
    context.checkpoint().map_err(Error::Control)?;
    let base = math.encode(base.clone());
    let mut value = base.clone();
    for bit in (0..odd.bits() - 1).rev() {
        if bit & 63 == 0 {
            context.checkpoint().map_err(Error::Control)?;
        }
        value = math.square(&value);
        if odd.bit(bit) {
            value = math.mul(&value, &base);
        }
    }
    if &value == one || &value == negative_one {
        return Ok(true);
    }
    for _ in 1..twos {
        context.checkpoint().map_err(Error::Control)?;
        value = math.square(&value);
        if &value == negative_one {
            return Ok(true);
        }
        if &value == one {
            return Ok(false);
        }
    }
    Ok(false)
}

fn sprp<C: Context>(
    n: &BigUint,
    minus_one: &BigUint,
    odd: &BigUint,
    twos: u64,
    base: &BigUint,
    context: &mut C,
) -> Result<bool, Error<C::Error>> {
    context.checkpoint().map_err(Error::Control)?;
    // num-bigint supplies basic modular exponentiation, not primality testing.
    // One arithmetic operation is bounded by the public 4096-bit input domain.
    let mut x = base.modpow(odd, n);
    if x.is_one() || &x == minus_one {
        return Ok(true);
    }
    for _ in 1..twos {
        context.checkpoint().map_err(Error::Control)?;
        x = &x * &x % n;
        if &x == minus_one {
            return Ok(true);
        }
        if x.is_one() {
            return Ok(false);
        }
    }
    Ok(false)
}

/// Montgomery arithmetic for odd native moduli. All carries are explicit;
/// neither a near-2^64 modulus nor a 128-bit product can overflow a sum.
pub(crate) struct Montgomery64 {
    n: u64,
    inverse: u64,
    pub one: u64,
    r2: u64,
}
impl Montgomery64 {
    pub fn new(n: u64) -> Self {
        debug_assert!(n > 1 && n & 1 == 1);
        let mut inverse = 1u64;
        for _ in 0..6 {
            inverse = inverse.wrapping_mul(2u64.wrapping_sub(n.wrapping_mul(inverse)));
        }
        let one = ((1u128 << 64) % n as u128) as u64;
        let r2 = (one as u128 * one as u128 % n as u128) as u64;
        Self {
            n,
            inverse,
            one,
            r2,
        }
    }
    #[inline]
    pub fn mul(&self, a: u64, b: u64) -> u64 {
        let t = a as u128 * b as u128;
        // Subtraction REDC: low(t) == low(m*n), so no low-word carry
        // is needed. The signed high-word difference lies in (-n,n).
        let m = (t as u64).wrapping_mul(self.inverse);
        let high_product = ((m as u128 * self.n as u128) >> 64) as u64;
        let high = (t >> 64) as u64;
        let (difference, negative) = high.overflowing_sub(high_product);
        if negative {
            difference.wrapping_add(self.n)
        } else {
            difference
        }
    }
    #[inline]
    pub fn encode(&self, a: u64) -> u64 {
        self.mul(a, self.r2)
    }
    #[inline]
    pub fn add(&self, a: u64, b: u64) -> u64 {
        let sum = a as u128 + b as u128;
        if sum >= self.n as u128 {
            (sum - self.n as u128) as u64
        } else {
            sum as u64
        }
    }
    fn pow(&self, a: u64, mut exponent: u64) -> u64 {
        let mut a = self.encode(a);
        let mut result = self.one;
        while exponent != 0 {
            if exponent & 1 != 0 {
                result = self.mul(result, a);
            }
            exponent >>= 1;
            if exponent != 0 {
                a = self.mul(a, a);
            }
        }
        result
    }
}

/// Deterministic for every unsigned 64-bit integer.
pub fn is_prime64(n: u64) -> bool {
    for p in [2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
        if n.is_multiple_of(p) {
            return n == p;
        }
    }
    if n < 41 * 41 {
        return n > 1;
    }
    let arithmetic = Montgomery64::new(n);
    if let Ok(n32) = u32::try_from(n) {
        let base = crate::witnesses32::witness(n32);
        return !base.is_multiple_of(n) && native_sprp(n, &arithmetic, base);
    }
    native_sprp(n, &arithmetic, 2) && native_lucas(n, &arithmetic)
}

fn native_sprp(n: u64, arithmetic: &Montgomery64, a: u64) -> bool {
    let a = a % n;
    if a == 0 {
        return true;
    }
    let minus_one = n - arithmetic.one;
    let twos = (n - 1).trailing_zeros();
    let mut x = arithmetic.pow(a, (n - 1) >> twos);
    if x == arithmetic.one || x == minus_one {
        return true;
    }
    for _ in 1..twos {
        x = arithmetic.mul(x, x);
        if x == minus_one {
            return true;
        }
        if x == arithmetic.one {
            return false;
        }
    }
    false
}
fn jacobi64(mut a: u64, mut n: u64) -> i8 {
    let mut sign = 1;
    a %= n;
    while a != 0 {
        let twos = a.trailing_zeros();
        a >>= twos;
        if twos & 1 != 0 && matches!(n & 7, 3 | 5) {
            sign = -sign;
        }
        if a & n & 2 != 0 {
            sign = -sign;
        }
        (a, n) = (n % a, a);
    }
    if n == 1 { sign } else { 0 }
}
// BPSW has been exhaustively verified for n < 2^64. This finite-domain
// guarantee does not extend to BigUint. See Forisek/Jancina, section 1.5:
// https://ceur-ws.org/Vol-1326/020-Forisek.pdf
fn native_lucas(n: u64, math: &Montgomery64) -> bool {
    let root = n.isqrt();
    if root * root == n {
        return false;
    }
    let residue = |a: i64| {
        let x = a.unsigned_abs() % n;
        if a < 0 && x != 0 { n - x } else { x }
    };
    let mut d = 5i64;
    loop {
        match jacobi64(residue(d), n) {
            -1 => break,
            0 if d.unsigned_abs() != n => return false,
            _ => {
                let next = d.checked_neg().and_then(|v| {
                    if d > 0 {
                        v.checked_sub(2)
                    } else {
                        v.checked_add(2)
                    }
                });
                let Some(next) = next else {
                    return [2, 325, 9375, 28178, 450775, 9780504, 1795265022]
                        .iter()
                        .all(|&a| native_sprp(n, math, a));
                };
                d = next;
            }
        }
    }
    let q = math.encode(residue(if d > 0 {
        -(d / 4)
    } else {
        d.unsigned_abs().div_ceil(4) as i64
    }));
    let Some(index) = n.checked_add(1) else {
        return false;
    };
    let twos = index.trailing_zeros();
    let odd = index >> twos;
    let subtract = |a: u64, b: u64| if a >= b { a - b } else { n - (b - a) };
    // V_k,V_(k+1) needs two products per index bit when Q=-1.
    // Since Jacobi(D,n)=-1, D is invertible and U_k=0 iff 2V_(k+1)=V_k.
    let unit_q = q == math.one || q == n - math.one;
    let times_q = |a| {
        if unit_q {
            if q == math.one || a == 0 { a } else { n - a }
        } else {
            math.mul(a, q)
        }
    };
    let (mut v, mut next, mut qk) = (math.add(math.one, math.one), math.one, math.one);
    for bit in (0..=odd.ilog2()).rev() {
        let cross = subtract(math.mul(v, next), qk);
        if odd & (1 << bit) == 0 {
            v = subtract(math.mul(v, v), math.add(qk, qk));
            next = cross;
            qk = if unit_q { math.one } else { math.mul(qk, qk) };
        } else {
            v = cross;
            let qnext = times_q(qk);
            next = subtract(math.mul(next, next), math.add(qnext, qnext));
            qk = times_q(if unit_q { math.one } else { math.mul(qk, qk) });
        }
    }
    if v == 0 || math.add(next, next) == v {
        return true;
    }
    for _ in 1..twos {
        v = subtract(math.mul(v, v), math.add(qk, qk));
        qk = if unit_q { math.one } else { math.mul(qk, qk) };
        if v == 0 {
            return true;
        }
    }
    false
}

fn subtract(a: BigUint, b: BigUint, n: &BigUint) -> BigUint {
    if a >= b { a - b } else { n - (b - a) }
}
fn signed_residue(a: i64, n: &BigUint) -> BigUint {
    let v = BigUint::from(a.unsigned_abs()) % n;
    if a < 0 && !v.is_zero() { n - v } else { v }
}

fn jacobi(mut a: BigUint, mut n: BigUint) -> i8 {
    let mut sign = 1;
    a %= &n;
    while !a.is_zero() {
        let twos = a.trailing_zeros().unwrap();
        a >>= twos;
        if twos & 1 != 0 && (n.bit(1) ^ n.bit(2)) {
            sign = -sign;
        }
        if a.bit(1) && n.bit(1) {
            sign = -sign;
        }
        std::mem::swap(&mut a, &mut n);
        a %= &n;
    }
    if n.is_one() { sign } else { 0 }
}

/// Strong Lucas probable-prime test with Selfridge's D=5,-7,9,-11,...,
/// P=1 and Q=(1-D)/4. Square rejection guarantees parameter search terminates.
fn strong_lucas<C: Context>(n: &BigUint, context: &mut C) -> Result<bool, Error<C::Error>> {
    let root = n.sqrt();
    if &root * &root == *n {
        return Ok(false);
    }
    let mut d = 5i64;
    loop {
        context.checkpoint().map_err(Error::Control)?;
        match jacobi(signed_residue(d, n), n.clone()) {
            -1 => break,
            0 => return Ok(false),
            _ => {
                d = d
                    .checked_neg()
                    .and_then(|v| {
                        if d > 0 {
                            v.checked_sub(2)
                        } else {
                            v.checked_add(2)
                        }
                    })
                    .ok_or_else(|| crate::range("Lucas parameter exceeds integer range"))?
            }
        }
    }
    let q = signed_residue(
        if d > 0 {
            -(d / 4)
        } else {
            d.unsigned_abs().div_ceil(4) as i64
        },
        n,
    );
    let index = n + 1u8;
    let twos = index.trailing_zeros().unwrap();
    let odd = index >> twos;
    let one = BigUint::one();
    let negative_one = n - &one;
    let unit_q = q == one || q == negative_one;
    let times_q = |a: BigUint| {
        if unit_q {
            if q == one || a.is_zero() { a } else { n - a }
        } else {
            a * &q % n
        }
    };
    let double = |a: &BigUint| {
        let mut value = a << 1usize;
        if &value >= n {
            value -= n;
        }
        value
    };
    // Adjacent V values avoid division by two and multiplication by D.
    // Jacobi(D,n)=-1 makes D invertible, so U_k=0 iff 2V_(k+1)=V_k.
    // For Q=+/-1, its powers need no modular multiplications at all.
    let (mut v, mut next, mut qk) = (BigUint::from(2u32), one.clone(), one.clone());
    for bit in (0..odd.bits()).rev() {
        context.checkpoint().map_err(Error::Control)?;
        let cross = subtract(&v * &next % n, qk.clone(), n);
        if !odd.bit(bit) {
            v = subtract(&v * &v % n, double(&qk), n);
            next = cross;
            qk = if unit_q { one.clone() } else { &qk * &qk % n };
        } else {
            v = cross;
            let qnext = times_q(qk.clone());
            next = subtract(&next * &next % n, double(&qnext), n);
            qk = times_q(if unit_q { one.clone() } else { &qk * &qk % n });
        }
    }
    if v.is_zero() || double(&next) == v {
        return Ok(true);
    }
    for _ in 1..twos {
        context.checkpoint().map_err(Error::Control)?;
        v = subtract(&v * &v % n, double(&qk), n);
        qk = if unit_q { one.clone() } else { &qk * &qk % n };
        if v.is_zero() {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
pub(crate) fn test_small_lucas_and_sprp() {
    for n in (41u64..20000).step_by(2) {
        let value = BigUint::from(n);
        let minus_one = &value - 1u32;
        let twos = minus_one.trailing_zeros().unwrap();
        let mr = sprp(
            &value,
            &minus_one,
            &(&minus_one >> twos),
            twos,
            &2u8.into(),
            &mut crate::Unrestricted,
        )
        .unwrap();
        let lucas = strong_lucas(&value, &mut crate::Unrestricted).unwrap();
        assert_eq!(native_lucas(n, &Montgomery64::new(n)), lucas, "Lucas {n}");
        assert_eq!(mr && lucas, is_prime64(n), "{n}");
    }
}
