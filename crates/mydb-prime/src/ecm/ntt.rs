use crate::modular::Residues;
use crate::sieve_factor::SieveControl;
use num_bigint::BigUint;
use num_traits::{One, ToPrimitive};
use std::{collections::HashMap, ops::Range};
mod transform;
use transform::Plan;

const RADIX: u64 = 1 << 62;
const MAX_SIZE: usize = 1 << 15;
// Differences from 2^62 of distinct primes congruent to 1 modulo 2^16.
const OFFSETS: [u64; 16] = [
    65_535, 1_572_863, 3_997_695, 4_325_375, 4_718_591, 6_094_847, 9_240_575, 11_272_191,
    14_221_311, 19_070_975, 19_267_583, 19_726_335, 20_250_623, 20_447_231, 20_709_375, 21_889_023,
];
const CRT_LIMBS: usize = OFFSETS.len() + 1;

#[derive(Clone, Copy)]
struct Prime {
    offset: u64,
}

impl Prime {
    fn modulus(self) -> u64 {
        RADIX - self.offset
    }

    fn rem(self, x: u128) -> u64 {
        // 2^62 = offset modulo p. For any u128 input, the first fold is
        // below 2^92 and the second below 2^62+2^55 < 2p. One
        // subtraction then suffices, including lazy transform products.
        let fold =
            |value| (value & u128::from(RADIX - 1)) + (value >> 62) * u128::from(self.offset);
        let reduced = fold(fold(x)) as u64;
        if reduced < self.modulus() {
            reduced
        } else {
            reduced - self.modulus()
        }
    }

    fn read(self, words: &[u64]) -> u64 {
        words.iter().rev().fold(0u64, |remainder, &word| {
            self.rem((u128::from(remainder) << 64) | u128::from(word))
        })
    }

    fn invert(self, base: u64) -> u64 {
        self.pow(base, self.modulus() - 2)
    }

    fn pow(self, mut base: u64, mut exponent: u64) -> u64 {
        let mut product = 1;
        while exponent != 0 {
            if exponent & 1 == 1 {
                product = self.rem(u128::from(product) * u128::from(base));
            }
            base = self.rem(u128::from(base) * u128::from(base));
            exponent >>= 1;
        }
        product
    }
}

struct CrtTerm {
    prime: Prime,
    basis: Vec<u64>,
    inverse: u64,
}

struct Crt {
    product: Vec<u64>,
    terms: Vec<CrtTerm>,
}

impl Crt {
    fn new(primes: usize) -> Self {
        let primes: Vec<_> = OFFSETS[..primes]
            .iter()
            .map(|&offset| Prime { offset })
            .collect();
        let product = primes
            .iter()
            .fold(BigUint::one(), |p, prime| p * prime.modulus());
        let terms = primes
            .into_iter()
            .map(|prime| {
                let basis = &product / prime.modulus();
                let remainder = (&basis % prime.modulus())
                    .to_u64()
                    .expect("one-word remainder");
                CrtTerm {
                    prime,
                    basis: basis.to_u64_digits(),
                    inverse: prime.invert(remainder),
                }
            })
            .collect();
        let mut product = product.to_u64_digits();
        product.push(0);
        Self { product, terms }
    }

    fn reconstruct(&self, remainders: &[u64], out: &mut [u8]) {
        let mut words = [0u64; CRT_LIMBS];
        for (&remainder, term) in remainders.iter().zip(&self.terms) {
            let multiplier = term
                .prime
                .rem(u128::from(remainder) * u128::from(term.inverse));
            let mut carry = 0;
            for (word, &basis) in words.iter_mut().zip(&term.basis) {
                let sum = u128::from(basis) * u128::from(multiplier) + u128::from(*word) + carry;
                *word = sum as u64;
                carry = sum >> 64;
            }
            for word in &mut words[term.basis.len()..] {
                let (next, overflow) = word.overflowing_add(carry as u64);
                *word = next;
                if !overflow {
                    break;
                }
                carry = 1;
            }
        }

        // Each CRT term is below the product of the primes. The sum is
        // bounded by the number of primes times that product.
        let words = &mut words[..self.product.len()];
        while words.iter().rev().cmp(self.product.iter().rev()).is_ge() {
            let mut borrow = false;
            for (word, &modulus) in words.iter_mut().zip(&self.product) {
                let (value, first) = word.overflowing_sub(modulus);
                let (value, second) = value.overflowing_sub(u64::from(borrow));
                *word = value;
                borrow = first || second;
            }
        }
        debug_assert!(out.len() <= 8 * words.len());
        for (bytes, &word) in out.chunks_mut(8).zip(words.iter()) {
            bytes.copy_from_slice(&word.to_le_bytes()[..bytes.len()]);
        }
    }
}

#[derive(Default)]
pub(super) struct Convolution {
    plans: HashMap<(usize, usize), Plan>,
    crt: HashMap<usize, Crt>,
}

impl Convolution {
    pub(super) fn multiply<R: Residues, C: SieveControl + ?Sized>(
        &mut self,
        residues: &R,
        n: &BigUint,
        a: &[R::Value],
        b: &[R::Value],
        range: Range<usize>,
        control: &C,
    ) -> Option<Vec<R::Value>> {
        control.checkpoint()?;
        let full_len = a.len() + b.len() - 1;
        // Cyclic wraparound can affect lower coefficients only. Choose
        // the shortest transform that keeps the requested middle terms exact.
        let size = a
            .len()
            .max(b.len())
            .max(range.end)
            .max(full_len - range.start)
            .max(16)
            .next_power_of_two();
        let terms = a.len().min(b.len());
        let bits = n.bits();
        let bound = 2 * bits + u64::from(terms.next_power_of_two().ilog2());
        // Each CRT prime exceeds 2^61, so the whole positive coefficient
        // is recovered whenever the product exceeds this conservative bound.
        let count = usize::try_from(bound.div_ceil(61)).ok()?;
        if size > MAX_SIZE || count > OFFSETS.len() {
            return None;
        }
        let payload = bits.div_ceil(8) as usize;
        let words_per_coefficient = payload.div_ceil(8);
        let encode = |values: &[R::Value]| {
            let mut words = Vec::with_capacity(values.len() * words_per_coefficient);
            let mut bytes = vec![0; 8 * words_per_coefficient];
            for (i, value) in values.iter().enumerate() {
                if i & 63 == 0 {
                    control.checkpoint()?;
                }
                bytes.fill(0);
                residues.write_raw(value, &mut bytes[..payload]);
                words.extend(bytes.chunks_exact(8).map(|word| {
                    u64::from_le_bytes(word.try_into().expect("word has eight bytes"))
                }));
            }
            Some(words)
        };
        let left = encode(a)?;
        let right = encode(b)?;
        let mut lhs = vec![0; size];
        let mut rhs = vec![0; size];
        let mut output = vec![0; range.len() * count];
        let crt = self.crt.entry(count).or_insert_with(|| Crt::new(count));
        for (i, term) in crt.terms.iter().enumerate() {
            control.checkpoint()?;
            let prime = term.prime;
            if let std::collections::hash_map::Entry::Vacant(entry) = self.plans.entry((size, i)) {
                entry.insert(Plan::try_new(size, prime, control)?);
            }
            let plan = &self.plans[&(size, i)];
            lhs[a.len()..].fill(0);
            rhs[b.len()..].fill(0);
            for (value, words) in lhs.iter_mut().zip(left.chunks_exact(words_per_coefficient)) {
                *value = prime.read(words);
            }
            for (value, words) in rhs
                .iter_mut()
                .zip(right.chunks_exact(words_per_coefficient))
            {
                *value = prime.read(words);
            }
            plan.fwd(&mut lhs, control)?;
            control.checkpoint()?;
            plan.fwd(&mut rhs, control)?;
            plan.mul_assign(&mut lhs, &rhs, control)?;
            control.checkpoint()?;
            plan.inv(&mut lhs, control)?;
            for (row, &value) in output.chunks_exact_mut(count).zip(&lhs[range.clone()]) {
                row[i] = value;
            }
        }

        let mut bytes = vec![0; bound.div_ceil(8) as usize];
        let mut coefficients = Vec::with_capacity(range.len());
        for (i, row) in output.chunks_exact(count).enumerate() {
            if i & 63 == 0 {
                control.checkpoint()?;
            }
            crt.reconstruct(row, &mut bytes);
            coefficients.push(residues.reduce_raw_product(&bytes, n));
        }
        Some(coefficients)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modular::{BigResidues, Montgomery};
    use crypto_bigint::nlimbs;

    fn matches_schoolbook<R: Residues>(n: &BigUint, residues: &R) {
        let encode = |i| residues.encode(n - BigUint::from(i));
        let a: Vec<_> = (1..=64u32).map(encode).collect();
        let b: Vec<_> = (1..=33u32).map(encode).collect();
        let mut convolution = Convolution::default();

        // The middle range also exercises a transform shorter than the
        // full product. Terms that wrap cannot reach this window.
        for range in [0..96, 32..64, 67..96] {
            let actual = convolution
                .multiply(
                    residues,
                    n,
                    &a,
                    &b,
                    range.clone(),
                    &crate::sieve_factor::NoControl,
                )
                .expect("fixture is within the CRT capacity");
            for (k, value) in range.zip(actual) {
                let start = (k + 1).saturating_sub(b.len());
                let expected = (start..(k + 1).min(a.len()))
                    .fold(residues.encode(BigUint::ZERO), |sum, i| {
                        residues.add(&sum, &residues.mul(&a[i], &b[k - i]))
                    });
                assert_eq!(
                    residues.gcd_operand(&value),
                    residues.gcd_operand(&expected),
                    "coefficient {k}",
                );
            }
        }
    }

    #[test]
    fn ntt_matches_schoolbook_with_wide_composite_moduli() {
        let n = ((BigUint::from(1u32) << 254u32) - 1u32) * 3u32;
        matches_schoolbook(&n, &Montgomery::<{ nlimbs(256) }>::new(&n));
        matches_schoolbook(&n, &BigResidues(&n));
    }

    #[test]
    fn prime_reduction_matches_integer_remainder() {
        for offset in OFFSETS {
            let prime = Prime { offset };
            let expected = u128::from(prime.modulus());
            assert_eq!(prime.modulus() % (2 * MAX_SIZE as u64), 1);
            assert!(crate::is_prime64(prime.modulus()));
            assert!(Plan::try_new(16, prime, &crate::sieve_factor::NoControl).is_some());
            for x in [
                0,
                u128::from(RADIX),
                (1u128 << 124) - 1,
                (1u128 << 126) - 1,
                u128::MAX,
            ] {
                assert_eq!(u128::from(prime.rem(x)), x % expected);
            }
        }
    }
}
