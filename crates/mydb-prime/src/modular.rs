pub(crate) fn sub_mod(
    a: &num_bigint::BigUint,
    b: &num_bigint::BigUint,
    n: &num_bigint::BigUint,
) -> num_bigint::BigUint {
    if a >= b { a - b } else { n - (b - a) }
}
use crypto_bigint::{
    Odd, Uint,
    modular::{FixedMontyForm, FixedMontyParams},
};
use num_bigint::BigUint;

pub(crate) trait Residues {
    type Value: Clone + PartialEq;

    fn encode(&self, value: BigUint) -> Self::Value;
    fn gcd_operand(&self, value: &Self::Value) -> BigUint;
    fn one(&self) -> Self::Value;
    fn add(&self, left: &Self::Value, right: &Self::Value) -> Self::Value;
    fn sub(&self, left: &Self::Value, right: &Self::Value) -> Self::Value;
    fn mul(&self, left: &Self::Value, right: &Self::Value) -> Self::Value;
    fn square(&self, value: &Self::Value) -> Self::Value;
    fn invert(&self, value: &Self::Value) -> Option<Self::Value>;
    fn write_raw(&self, value: &Self::Value, bytes: &mut [u8]);
    fn reduce_raw_product(&self, bytes: &[u8], n: &BigUint) -> Self::Value;
}

pub(crate) struct Montgomery<const LIMBS: usize>(FixedMontyParams<LIMBS>);

impl<const LIMBS: usize> Montgomery<LIMBS> {
    pub(crate) fn new(n: &BigUint) -> Self {
        let modulus =
            Odd::new(Self::integer(n)).expect("modular arithmetic requires an odd modulus");
        Self(FixedMontyParams::new_vartime(modulus))
    }

    fn integer(value: &BigUint) -> Uint<LIMBS> {
        debug_assert!(value.bits() <= u64::from(Uint::<LIMBS>::BITS));
        Uint::from_le_slice_truncated(&value.to_bytes_le(), Uint::<LIMBS>::BITS)
    }
}

impl<const LIMBS: usize> Residues for Montgomery<LIMBS> {
    type Value = FixedMontyForm<LIMBS>;

    fn encode(&self, value: BigUint) -> Self::Value {
        FixedMontyForm::new(&Self::integer(&value), &self.0)
    }

    fn gcd_operand(&self, value: &Self::Value) -> BigUint {
        // The Montgomery radix is coprime to the odd modulus, so the GCD
        // does not require converting out of Montgomery form.
        BigUint::from_bytes_le(value.as_montgomery().to_le_bytes().as_ref())
    }

    fn one(&self) -> Self::Value {
        FixedMontyForm::one(&self.0)
    }

    #[inline]
    fn add(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        left + right
    }

    #[inline]
    fn sub(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        left - right
    }

    #[inline]
    fn mul(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        left * right
    }

    #[inline]
    fn square(&self, value: &Self::Value) -> Self::Value {
        value.square()
    }

    fn invert(&self, value: &Self::Value) -> Option<Self::Value> {
        value.invert_vartime().into()
    }

    fn write_raw(&self, value: &Self::Value, bytes: &mut [u8]) {
        let encoded = value.as_montgomery().to_le_bytes();
        bytes.copy_from_slice(&encoded.as_ref()[..bytes.len()]);
    }

    fn reduce_raw_product(&self, bytes: &[u8], n: &BigUint) -> Self::Value {
        let width = Uint::<LIMBS>::BYTES;
        let reduced = if bytes.len() <= 2 * width {
            let (lo, hi) = bytes.split_at(bytes.len().min(width));
            let decode = |part| Uint::from_le_slice_truncated(part, Uint::<LIMBS>::BITS);
            Uint::rem_wide_vartime((decode(lo), decode(hi)), self.0.modulus().as_nz_ref())
        } else {
            Self::integer(&(BigUint::from_bytes_le(bytes) % n))
        };
        // A convolution of encoded coefficients has one extra Montgomery factor.
        let value = FixedMontyForm::from_montgomery(reduced, &self.0).retrieve();
        FixedMontyForm::from_montgomery(value, &self.0)
    }
}

pub(crate) struct BigResidues<'a>(pub &'a BigUint);

impl Residues for BigResidues<'_> {
    type Value = BigUint;

    fn encode(&self, value: BigUint) -> Self::Value {
        value
    }

    fn gcd_operand(&self, value: &Self::Value) -> BigUint {
        value.clone()
    }

    fn one(&self) -> Self::Value {
        1u32.into()
    }

    fn add(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        let mut sum = left + right;
        if &sum >= self.0 {
            sum -= self.0;
        }
        sum
    }

    fn sub(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        sub_mod(left, right, self.0)
    }

    fn mul(&self, left: &Self::Value, right: &Self::Value) -> Self::Value {
        (left * right) % self.0
    }

    fn square(&self, value: &Self::Value) -> Self::Value {
        self.mul(value, value)
    }

    fn invert(&self, value: &Self::Value) -> Option<Self::Value> {
        value.modinv(self.0)
    }

    fn write_raw(&self, value: &Self::Value, bytes: &mut [u8]) {
        let encoded = value.to_bytes_le();
        bytes[..encoded.len()].copy_from_slice(&encoded);
    }

    fn reduce_raw_product(&self, bytes: &[u8], n: &BigUint) -> Self::Value {
        BigUint::from_bytes_le(bytes) % n
    }
}
/// Share the scalar Montgomery kernel used by deterministic u64 primality and
/// rho. Curve points keep just the residue, rather than copying a modulus with
/// each coordinate. The same representation supports packed polynomial paths.
pub(crate) struct WordResidues<'a> {
    n: &'a BigUint,
    modulus: u64,
    math: crate::primality::Montgomery64,
}
impl<'a> WordResidues<'a> {
    pub(crate) fn new(n: &'a BigUint) -> Self {
        use num_traits::ToPrimitive;
        let modulus = n.to_u64().expect("word modulus");
        Self {
            n,
            modulus,
            math: crate::primality::Montgomery64::new(modulus),
        }
    }
}
impl Residues for WordResidues<'_> {
    type Value = u64;
    fn encode(&self, value: BigUint) -> u64 {
        use num_traits::ToPrimitive;
        self.math.encode(value.to_u64().expect("word residue"))
    }
    fn gcd_operand(&self, value: &u64) -> BigUint {
        (*value).into()
    }
    fn one(&self) -> u64 {
        self.math.one
    }
    #[inline]
    fn add(&self, left: &u64, right: &u64) -> u64 {
        self.math.add(*left, *right)
    }
    #[inline]
    fn sub(&self, left: &u64, right: &u64) -> u64 {
        if left >= right {
            left - right
        } else {
            self.modulus - (right - left)
        }
    }
    #[inline]
    fn mul(&self, left: &u64, right: &u64) -> u64 {
        self.math.mul(*left, *right)
    }
    #[inline]
    fn square(&self, value: &u64) -> u64 {
        self.math.mul(*value, *value)
    }
    fn invert(&self, value: &u64) -> Option<u64> {
        let decoded = BigUint::from(self.math.mul(*value, 1));
        decoded.modinv(self.n).map(|value| self.encode(value))
    }
    fn write_raw(&self, value: &u64, bytes: &mut [u8]) {
        let encoded = value.to_le_bytes();
        let count = bytes.len().min(encoded.len());
        bytes.fill(0);
        bytes[..count].copy_from_slice(&encoded[..count]);
    }
    fn reduce_raw_product(&self, bytes: &[u8], n: &BigUint) -> u64 {
        use num_traits::ToPrimitive;
        let reduced = (BigUint::from_bytes_le(bytes) % n).to_u64().unwrap();
        self.math.mul(reduced, 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use num_integer::Integer;
    use num_traits::{One, ToPrimitive, Zero};
    use rand::{RngCore, SeedableRng, rngs::StdRng};

    #[test]
    fn word_residues_match_exact_modular_arithmetic_and_packed_products() {
        let mut rng = StdRng::seed_from_u64(0x5ca1ab1e);
        for modulus in [
            3u64,
            15,
            4_294_967_291,
            (1u64 << 63) + 1,
            u64::MAX - 58,
            u64::MAX,
        ] {
            let n = BigUint::from(modulus);
            let math = WordResidues::new(&n);
            let decode = |value| math.math.mul(value, 1);
            for _ in 0..256 {
                let a = rng.next_u64() % modulus;
                let b = rng.next_u64() % modulus;
                let x = math.encode(a.into());
                let y = math.encode(b.into());
                assert_eq!(decode(x), a);
                assert_eq!(
                    decode(math.add(&x, &y)),
                    ((a as u128 + b as u128) % modulus as u128) as u64
                );
                assert_eq!(
                    decode(math.sub(&x, &y)),
                    ((a as u128 + modulus as u128 - b as u128) % modulus as u128) as u64
                );
                assert_eq!(
                    decode(math.mul(&x, &y)),
                    ((a as u128 * b as u128) % modulus as u128) as u64
                );
                assert_eq!(math.square(&x), math.mul(&x, &x));
                let raw = BigUint::from(x) * y;
                assert_eq!(
                    math.reduce_raw_product(&raw.to_bytes_le(), &n),
                    math.mul(&x, &y)
                );
                let mut bytes = [0xa5u8; 8];
                math.write_raw(&x, &mut bytes);
                assert_eq!(u64::from_le_bytes(bytes), x);
                let narrow = n.bits().div_ceil(8) as usize;
                math.write_raw(&x, &mut bytes[..narrow]);
                assert_eq!(BigUint::from_bytes_le(&bytes[..narrow]).to_u64(), Some(x));
                let expected = BigUint::from(a).modinv(&n);
                assert_eq!(
                    math.invert(&x).map(decode),
                    expected.map(|v| v.to_u64().unwrap())
                );
                assert_eq!(BigUint::from(a).gcd(&n), math.gcd_operand(&x).gcd(&n));
            }
            assert_eq!(decode(math.one()), 1);
            assert_eq!(math.encode(BigUint::ZERO), 0);
            assert!(math.invert(&0).is_none());
            assert_eq!(math.invert(&math.one()), Some(math.one()));
            assert!(BigUint::from(modulus).is_odd());
            assert!(!n.is_zero() && n > BigUint::one());
        }
    }
}
