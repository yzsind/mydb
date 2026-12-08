//! In-place cyclic transforms over the fixed CRT prime catalogue.
//!
//! Forward DIF and inverse DIT share bit-reversed frequency order, avoiding
//! permutations. Shoup products and lazy ranges exploit p < 2^62; every sum
//! remains representable in u64. The inverse includes division by the length.
use super::{MAX_SIZE, Prime};
use crate::sieve_factor::SieveControl;

#[derive(Clone, Copy)]
struct Shoup {
    value: u64,
    quotient: u64,
}
impl Shoup {
    fn new(value: u64, modulus: u64) -> Self {
        debug_assert!(value < modulus);
        Self {
            value,
            quotient: ((u128::from(value) << 64) / u128::from(modulus)) as u64,
        }
    }

    #[inline]
    fn multiply_lazy(self, value: u64, modulus: u64) -> u64 {
        // The approximate quotient is at most one below floor(value*w/p).
        // The exact remainder therefore lies in [0,2p), even for value >= p.
        let quotient = ((u128::from(value) * u128::from(self.quotient)) >> 64) as u64;
        value
            .wrapping_mul(self.value)
            .wrapping_sub(quotient.wrapping_mul(modulus))
    }

    #[inline]
    fn negated(self, modulus: u64) -> Self {
        debug_assert_ne!(self.value, 0);
        // For nonzero w, ceil(w*2^64/p) = floor(w*2^64/p)+1.
        Self {
            value: modulus - self.value,
            quotient: !self.quotient,
        }
    }
}

pub(super) struct Plan {
    prime: Prime,
    size: usize,
    roots: Vec<Shoup>,
    inverse_size: Shoup,
}
impl Plan {
    pub(super) fn try_new<C: SieveControl + ?Sized>(
        size: usize,
        prime: Prime,
        control: &C,
    ) -> Option<Self> {
        if !(2..=MAX_SIZE).contains(&size) || !size.is_power_of_two() {
            return None;
        }
        let modulus = prime.modulus();
        if !(modulus - 1).is_multiple_of(size as u64) {
            return None;
        }
        control.checkpoint()?;
        // A root whose size/2 power is -1 has exact power-of-two order size.
        // All moduli come from the prime catalogue, verified independently.
        let mut root = None;
        for base in 2..modulus {
            control.checkpoint()?;
            let candidate = prime.pow(base, (modulus - 1) / size as u64);
            if prime.pow(candidate, size as u64 / 2) == modulus - 1 {
                root = Some(candidate);
                break;
            }
        }
        let root = root?;
        let mut roots = Vec::with_capacity(size - 1);
        let mut width = 2;
        while width <= size {
            let step = prime.pow(root, (size / width) as u64);
            let mut value = 1;
            for index in 0..width / 2 {
                if index & 1023 == 0 {
                    control.checkpoint()?;
                }
                roots.push(Shoup::new(value, modulus));
                value = prime.rem(u128::from(value) * u128::from(step));
            }
            width *= 2;
        }
        Some(Self {
            prime,
            size,
            roots,
            inverse_size: Shoup::new(prime.invert(size as u64), modulus),
        })
    }

    pub(super) fn fwd<C: SieveControl + ?Sized>(
        &self,
        values: &mut [u64],
        control: &C,
    ) -> Option<()> {
        debug_assert_eq!(values.len(), self.size);
        let modulus = self.prime.modulus();
        let twice = 2 * modulus;
        let mut width = self.size;
        // Inputs stay below 2p until the final unity-twiddle stage.
        while width > 2 {
            control.checkpoint()?;
            let half = width / 2;
            let roots = &self.roots[half - 1..width - 1];
            for chunk in values.chunks_exact_mut(width) {
                let (left, right) = chunk.split_at_mut(half);
                let (x, y) = (left[0], right[0]);
                let sum = x + y;
                let difference = x + twice - y;
                left[0] = if sum >= twice { sum - twice } else { sum };
                right[0] = if difference >= twice {
                    difference - twice
                } else {
                    difference
                };
                for ((left, right), root) in
                    left[1..].iter_mut().zip(&mut right[1..]).zip(&roots[1..])
                {
                    let sum = *left + *right;
                    let difference = *left + twice - *right;
                    *left = if sum >= twice { sum - twice } else { sum };
                    *right = root.multiply_lazy(difference, modulus);
                }
            }
            width /= 2;
        }
        control.checkpoint()?;
        for pair in values.chunks_exact_mut(2) {
            let (x, y) = (pair[0], pair[1]);
            pair[0] = x + y;
            pair[1] = x + twice - y;
        }
        // Final values are below 4p, so pointwise products fit in u128.
        Some(())
    }

    pub(super) fn mul_assign<C: SieveControl + ?Sized>(
        &self,
        left: &mut [u64],
        right: &[u64],
        control: &C,
    ) -> Option<()> {
        debug_assert_eq!(left.len(), self.size);
        debug_assert_eq!(right.len(), self.size);
        for (left, right) in left.chunks_mut(1024).zip(right.chunks(1024)) {
            control.checkpoint()?;
            for (left, &right) in left.iter_mut().zip(right) {
                *left = self.prime.rem(u128::from(*left) * u128::from(right));
            }
        }
        Some(())
    }

    pub(super) fn inv<C: SieveControl + ?Sized>(
        &self,
        values: &mut [u64],
        control: &C,
    ) -> Option<()> {
        debug_assert_eq!(values.len(), self.size);
        let modulus = self.prime.modulus();
        let twice = 2 * modulus;
        let mut width = 2;
        while width <= self.size {
            control.checkpoint()?;
            let half = width / 2;
            let roots = &self.roots[half - 1..width - 1];
            for chunk in values.chunks_exact_mut(width) {
                let (left, right) = chunk.split_at_mut(half);
                let (mut x, mut y) = (left[0], right[0]);
                if x >= twice {
                    x -= twice;
                }
                if y >= twice {
                    y -= twice;
                }
                left[0] = x + y;
                right[0] = x + twice - y;
                // Inverse powers are the negations of reversed forward powers.
                // Sharing their table bounds all cached plans by 16*size bytes.
                for ((left, right), root) in left[1..]
                    .iter_mut()
                    .zip(&mut right[1..])
                    .zip(roots[1..].iter().rev())
                {
                    let mut x = *left;
                    if x >= twice {
                        x -= twice;
                    }
                    let y = root.negated(modulus).multiply_lazy(*right, modulus);
                    *left = x + y;
                    *right = x + twice - y;
                }
            }
            width *= 2;
        }
        for chunk in values.chunks_mut(1024) {
            control.checkpoint()?;
            for value in chunk {
                let reduced = self.inverse_size.multiply_lazy(*value, modulus);
                *value = if reduced >= modulus {
                    reduced - modulus
                } else {
                    reduced
                };
            }
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ecm::ntt::OFFSETS;
    use crate::sieve_factor::NoControl;
    use rand::{RngCore, SeedableRng, rngs::StdRng};
    use std::cell::Cell;

    #[test]
    fn shoup_lazy_products_match_full_width_remainders() {
        let mut rng = StdRng::seed_from_u64(0x51_0a_77);
        for offset in OFFSETS {
            let prime = Prime { offset };
            let p = prime.modulus();
            for w in [0, 1, 2, p / 2, p - 1] {
                let shoup = Shoup::new(w, p);
                for x in [0, 1, p - 1, p, 2 * p - 1, 4 * p - 1, u64::MAX] {
                    let actual = shoup.multiply_lazy(x, p);
                    assert!(actual < 2 * p);
                    assert_eq!(
                        actual % p,
                        (u128::from(x) * u128::from(w) % u128::from(p)) as u64
                    );
                    if w != 0 {
                        let inverse = shoup.negated(p);
                        assert_eq!(inverse.quotient, Shoup::new(p - w, p).quotient);
                    }
                }
            }
            for _ in 0..256 {
                let x = rng.next_u64();
                let w = rng.next_u64() % p;
                let actual = Shoup::new(w, p).multiply_lazy(x, p);
                assert!(actual < 2 * p);
                assert_eq!(
                    actual % p,
                    (u128::from(x) * u128::from(w) % u128::from(p)) as u64
                );
            }
        }
    }

    #[test]
    fn transforms_match_an_independent_dft() {
        let mut rng = StdRng::seed_from_u64(0x000d_f762);
        for offset in OFFSETS {
            let prime = Prime { offset };
            let p = prime.modulus();
            for size in [2usize, 4, 8, 16, 32] {
                let plan = Plan::try_new(size, prime, &NoControl).unwrap();
                let root = if size == 2 {
                    p - 1
                } else {
                    plan.roots[size / 2].value
                };
                let input: Vec<_> = (0..size).map(|_| rng.next_u64() % p).collect();
                let mut actual = input.clone();
                plan.fwd(&mut actual, &NoControl).unwrap();
                for (index, value) in actual.iter().enumerate() {
                    let frequency = index.reverse_bits() >> (usize::BITS - size.ilog2());
                    let mut expected = 0;
                    for (j, &x) in input.iter().enumerate() {
                        let factor = prime.pow(root, (j * frequency) as u64);
                        let term = (u128::from(x) * u128::from(factor) % u128::from(p)) as u64;
                        expected =
                            ((u128::from(expected) + u128::from(term)) % u128::from(p)) as u64;
                    }
                    assert!(*value < 4 * p);
                    assert_eq!(*value % p, expected, "size={size}, frequency={frequency}");
                }
                plan.inv(&mut actual, &NoControl).unwrap();
                assert_eq!(actual, input);
            }
        }
    }

    #[test]
    fn roundtrips_cover_every_prime_and_the_transform_capacity() {
        let mut rng = StdRng::seed_from_u64(0x1e_67_45);
        for (index, offset) in OFFSETS.into_iter().enumerate() {
            let prime = Prime { offset };
            for size in [64, 1024, MAX_SIZE] {
                if size == MAX_SIZE && ![0, OFFSETS.len() / 2, OFFSETS.len() - 1].contains(&index) {
                    continue;
                }
                let plan = Plan::try_new(size, prime, &NoControl).unwrap();
                for edge in [false, true] {
                    let input: Vec<_> = (0..size)
                        .map(|i| {
                            if edge {
                                if i & 1 == 0 { 0 } else { prime.modulus() - 1 }
                            } else {
                                rng.next_u64() % prime.modulus()
                            }
                        })
                        .collect();
                    let mut actual = input.clone();
                    plan.fwd(&mut actual, &NoControl).unwrap();
                    plan.inv(&mut actual, &NoControl).unwrap();
                    assert_eq!(actual, input, "prime={index}, size={size}");
                }
            }
        }
    }

    struct Cancel(Cell<usize>);
    impl SieveControl for Cancel {
        fn checkpoint(&self) -> Option<()> {
            let left = self.0.get().checked_sub(1)?;
            self.0.set(left);
            Some(())
        }
        fn memory(&self, _: usize, _: usize) -> Option<()> {
            self.checkpoint()
        }
    }

    #[test]
    fn plan_creation_and_each_transform_preserve_cancellation() {
        let prime = Prime { offset: OFFSETS[0] };
        for invalid in [0, 1, 3, MAX_SIZE + 1, 2 * MAX_SIZE] {
            assert!(Plan::try_new(invalid, prime, &NoControl).is_none());
        }
        assert!(Plan::try_new(1024, prime, &Cancel(Cell::new(2))).is_none());
        let plan = Plan::try_new(1024, prime, &NoControl).unwrap();
        assert!(
            plan.fwd(&mut vec![1; 1024], &Cancel(Cell::new(2)))
                .is_none()
        );
        assert!(
            plan.inv(&mut vec![1; 1024], &Cancel(Cell::new(2)))
                .is_none()
        );
        assert!(
            plan.mul_assign(&mut vec![1; 1024], &vec![1; 1024], &Cancel(Cell::new(0)))
                .is_none()
        );
    }
}
