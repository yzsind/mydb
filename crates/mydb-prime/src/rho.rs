//! Brent cycle search with batched GCDs and collision backtracking. A search
//! attempt owns its cycle state and checks the caller inside polynomial loops.
use crate::{Context, Error, primality::Montgomery64};
use num_bigint::BigUint;
use num_integer::Integer;
use num_traits::{One, ToPrimitive};

struct Montgomery128 {
    n: u128,
    inverse: u64,
    one: u128,
    r2: u128,
}
impl Montgomery128 {
    fn new(n: u128) -> Self {
        let mut inverse = 1u64;
        for _ in 0..6 {
            inverse = inverse.wrapping_mul(2u64.wrapping_sub((n as u64).wrapping_mul(inverse)));
        }
        let one = (u128::MAX % n + 1) % n;
        let mut r2 = one;
        for _ in 0..128 {
            r2 = Self::add_mod(r2, r2, n);
        }
        Self {
            n,
            inverse: inverse.wrapping_neg(),
            one,
            r2,
        }
    }
    #[inline]
    fn add_mod(a: u128, b: u128, n: u128) -> u128 {
        let (sum, overflow) = a.overflowing_add(b);
        if overflow || sum >= n {
            sum.wrapping_sub(n)
        } else {
            sum
        }
    }
    #[inline]
    fn add_product(t: &mut [u64; 5], index: usize, product: u128) {
        let sum = t[index] as u128 + (product as u64) as u128;
        t[index] = sum as u64;
        let sum = t[index + 1] as u128 + (product >> 64) + (sum >> 64);
        t[index + 1] = sum as u64;
        let mut carry = (sum >> 64) as u64;
        let mut i = index + 2;
        while carry != 0 {
            let (sum, overflow) = t[i].overflowing_add(carry);
            t[i] = sum;
            carry = u64::from(overflow);
            i += 1;
        }
    }
    #[inline]
    fn mul(&self, a: u128, b: u128) -> u128 {
        let a = [a as u64, (a >> 64) as u64];
        let b = [b as u64, (b >> 64) as u64];
        let n = [self.n as u64, (self.n >> 64) as u64];
        let mut t = [0u64; 5];
        for (i, &a) in a.iter().enumerate() {
            for (j, &b) in b.iter().enumerate() {
                Self::add_product(&mut t, i + j, a as u128 * b as u128);
            }
        }
        for i in 0..2 {
            let m = t[i].wrapping_mul(self.inverse);
            for (j, &n) in n.iter().enumerate() {
                Self::add_product(&mut t, i + j, m as u128 * n as u128);
            }
        }
        let value = t[2] as u128 | ((t[3] as u128) << 64);
        if t[4] != 0 || value >= self.n {
            value.wrapping_sub(self.n)
        } else {
            value
        }
    }
    fn encode(&self, a: u128) -> u128 {
        self.mul(a, self.r2)
    }
}

trait Ring {
    type Element: Clone;
    fn one(&self) -> Self::Element;
    fn step(&self, a: &Self::Element) -> Self::Element;
    fn product(&self, a: &Self::Element, b: &Self::Element) -> Self::Element;
    fn distance(&self, a: &Self::Element, b: &Self::Element) -> Self::Element;
    fn gcd(&self, a: &Self::Element) -> BigUint;
}
struct Native64 {
    math: Montgomery64,
    n: u64,
    offset: u64,
}
impl Ring for Native64 {
    type Element = u64;
    fn one(&self) -> u64 {
        self.math.one
    }
    fn step(&self, a: &u64) -> u64 {
        self.math.add(self.math.mul(*a, *a), self.offset)
    }
    fn product(&self, a: &u64, b: &u64) -> u64 {
        self.math.mul(*a, *b)
    }
    fn distance(&self, a: &u64, b: &u64) -> u64 {
        a.abs_diff(*b)
    }
    fn gcd(&self, a: &u64) -> BigUint {
        a.gcd(&self.n).into()
    }
}
struct Native128 {
    math: Montgomery128,
    offset: u128,
}
impl Ring for Native128 {
    type Element = u128;
    fn one(&self) -> u128 {
        self.math.one
    }
    fn step(&self, a: &u128) -> u128 {
        Montgomery128::add_mod(self.math.mul(*a, *a), self.offset, self.math.n)
    }
    fn product(&self, a: &u128, b: &u128) -> u128 {
        self.math.mul(*a, *b)
    }
    fn distance(&self, a: &u128, b: &u128) -> u128 {
        a.abs_diff(*b)
    }
    fn gcd(&self, a: &u128) -> BigUint {
        a.gcd(&self.math.n).into()
    }
}
struct Wide<'a> {
    n: &'a BigUint,
    offset: BigUint,
}
impl Ring for Wide<'_> {
    type Element = BigUint;
    fn one(&self) -> BigUint {
        BigUint::one()
    }
    fn step(&self, a: &BigUint) -> BigUint {
        (a * a + &self.offset) % self.n
    }
    fn product(&self, a: &BigUint, b: &BigUint) -> BigUint {
        a * b % self.n
    }
    fn distance(&self, a: &BigUint, b: &BigUint) -> BigUint {
        if a >= b { a - b } else { b - a }
    }
    fn gcd(&self, a: &BigUint) -> BigUint {
        a.gcd(self.n)
    }
}

pub(crate) fn attempt<C: Context>(
    n: &BigUint,
    start: BigUint,
    offset: BigUint,
    budget: usize,
    context: &mut C,
) -> Result<Option<BigUint>, Error<C::Error>> {
    if let Some(n64) = n.to_u64() {
        let math = Montgomery64::new(n64);
        let start = math.encode(start.to_u64().unwrap());
        let offset = math.encode(offset.to_u64().unwrap());
        brent(
            &Native64 {
                math,
                n: n64,
                offset,
            },
            n,
            start,
            budget,
            context,
        )
    } else if let Some(n128) = n.to_u128() {
        let math = Montgomery128::new(n128);
        let start = math.encode(start.to_u128().unwrap());
        let offset = math.encode(offset.to_u128().unwrap());
        brent(&Native128 { math, offset }, n, start, budget, context)
    } else {
        brent(&Wide { n, offset }, n, start, budget, context)
    }
}

fn brent<C: Context, M: Ring>(
    math: &M,
    n: &BigUint,
    mut y: M::Element,
    budget: usize,
    context: &mut C,
) -> Result<Option<BigUint>, Error<C::Error>> {
    let mut used = 0usize;
    let mut cycle = 1usize;
    let batch = (64 / n.bits().div_ceil(64).max(1) as usize).max(1);
    while used < budget {
        let x = y.clone();
        for i in 0..cycle {
            if used == budget {
                return Ok(None);
            }
            if i % batch == 0 {
                context.checkpoint().map_err(Error::Control)?;
            }
            y = math.step(&y);
            used += 1;
        }
        let mut done = 0;
        while done < cycle && used < budget {
            context.checkpoint().map_err(Error::Control)?;
            let saved = y.clone();
            let steps = batch.min(cycle - done).min(budget - used);
            let mut product = math.one();
            for _ in 0..steps {
                y = math.step(&y);
                product = math.product(&product, &math.distance(&x, &y));
            }
            used += steps;
            done += steps;
            let divisor = math.gcd(&product);
            if !divisor.is_one() {
                if &divisor < n {
                    return Ok(Some(divisor));
                }
                // A batch can contain different factors or an exact collision.
                // Replay only that batch to recover the first proper divisor.
                let mut replay = saved;
                for _ in 0..steps {
                    context.checkpoint().map_err(Error::Control)?;
                    replay = math.step(&replay);
                    let divisor = math.gcd(&math.distance(&x, &replay));
                    if !divisor.is_one() && &divisor < n {
                        return Ok(Some(divisor));
                    }
                }
                return Ok(None);
            }
        }
        let Some(next) = cycle.checked_mul(2) else {
            return Ok(None);
        };
        cycle = next;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{Rng, SeedableRng};
    #[test]
    fn montgomery_carries_match_biguint() {
        let mut rng = rand::rngs::StdRng::seed_from_u64(18);
        for n in [
            u128::MAX,
            u128::MAX - 2,
            (1u128 << 127) + 1,
            (1u128 << 64) + 1,
            3,
        ] {
            let m = Montgomery128::new(n);
            for _ in 0..1000 {
                let a = rng.r#gen::<u128>() % n;
                let b = rng.r#gen::<u128>() % n;
                let result = m.mul(m.mul(m.encode(a), m.encode(b)), 1);
                assert_eq!(
                    BigUint::from(result),
                    BigUint::from(a) * BigUint::from(b) % BigUint::from(n)
                );
            }
        }
        for n in [u64::MAX, u64::MAX - 2, (1u64 << 63) + 1, 3] {
            let m = Montgomery64::new(n);
            for _ in 0..1000 {
                let a = rng.r#gen::<u64>() % n;
                let b = rng.r#gen::<u64>() % n;
                assert_eq!(
                    m.mul(m.mul(m.encode(a), m.encode(b)), 1),
                    (a as u128 * b as u128 % n as u128) as u64
                );
            }
        }
    }
}
