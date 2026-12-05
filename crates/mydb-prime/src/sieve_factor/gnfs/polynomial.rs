use super::finite;
use super::norm::NormEvaluator;
use crate::sieve_factor::SieveControl;
use num_bigint::{BigInt, BigUint};
use num_integer::Integer;
use num_traits::{One, Signed, Zero};

pub(super) type Element<const D: usize> = [BigInt; D];
pub(super) type Cubic = Polynomial<3>;
pub(super) type Quartic = Polynomial<4>;

/// The algebraic polynomial f and rational polynomial l*x - m.
#[derive(Clone)]
pub(super) struct Polynomial<const D: usize> {
    pub(super) m: BigInt,
    pub(super) denominator: u64,
    pub(super) leading: u32,
    pub(super) coefficients: Element<D>,
    pub(super) skew: i64,
    pub(super) inert_prime: u32,
    pub(super) monic: Element<D>,
}

impl Cubic {
    pub(super) fn select(n: &BigUint, primes: &[u32]) -> Option<Self> {
        let center = BigInt::from(n.cbrt());
        (-64..=64)
            .filter_map(|offset| {
                let m: BigInt = &center + offset;
                if m < BigInt::from(2u32) {
                    return None;
                }
                let base = m.magnitude();
                let half = base >> 1;
                let mut quotient = n.clone();
                let mut coefficients = std::array::from_fn(|_| BigInt::zero());
                for coefficient in &mut coefficients[..2] {
                    let (next, remainder) = quotient.div_rem(base);
                    quotient = next;
                    if remainder > half {
                        *coefficient = -BigInt::from(base - remainder);
                        quotient += 1u32;
                    } else {
                        *coefficient = BigInt::from(remainder);
                    }
                }
                coefficients[2] = BigInt::from(quotient) - &m;
                let mut polynomial = Self::new(m, 1, 1, coefficients, 1);
                polynomial.skew = polynomial.cubic_skew();
                // A cubic without a root modulo p is irreducible. For p = 3 mod 4
                // a square root in the residue field can be obtained by exponentiation.
                polynomial.inert_prime = primes
                    .iter()
                    .copied()
                    .filter(|p| p % 4 == 3)
                    .find(|&p| polynomial.roots(p).is_empty())?;
                let skew = polynomial.skew as f64;
                let [c0, c1, c2] = polynomial.coefficients.each_ref();
                // Approximate the log of the weighted coefficient sum without
                // converting the full coefficients to floating point.
                let logs = [
                    crate::sieve_factor::log2_big(c0.magnitude()),
                    crate::sieve_factor::log2_big(c1.magnitude()) + skew.log2(),
                    crate::sieve_factor::log2_big(c2.magnitude()) + 2.0 * skew.log2(),
                    3.0 * skew.log2(),
                ];
                let peak = logs.into_iter().fold(f64::NEG_INFINITY, f64::max);
                let size = (peak
                    + logs
                        .into_iter()
                        .map(|term| (term - peak).exp2())
                        .sum::<f64>()
                        .log2())
                    * std::f64::consts::LN_2;
                let root_score: f64 = primes
                    .iter()
                    .copied()
                    .take_while(|&p| p <= 197)
                    .map(|p| {
                        let roots = polynomial.roots(p);
                        let simple = roots
                            .iter()
                            .filter(|&&r| {
                                polynomial.derivative_mod(i64::from(r), i64::from(p)) != 0
                            })
                            .count();
                        let repeated = roots.len() - simple;
                        let p = f64::from(p);
                        (simple as f64 * p / (p * p - 1.0) - repeated as f64 / (p + 1.0)) * p.ln()
                    })
                    .sum();
                Some((size - root_score * 1.6, polynomial))
            })
            .min_by(|(left, _), (right, _)| left.total_cmp(right))
            .map(|(_, polynomial)| polynomial)
    }

    fn cubic_skew(&self) -> i64 {
        let [c0, c1, c2] = self
            .coefficients
            .each_ref()
            .map(|c| crate::sieve_factor::log2_big(c.magnitude()));
        (c0 / 3.0).max(c1 / 2.0).max(c2).clamp(0.0, 4.0).exp2() as i64
    }
}

impl<const D: usize> Polynomial<D> {
    pub(super) fn new(
        m: BigInt,
        denominator: u64,
        leading: u32,
        coefficients: Element<D>,
        skew: i64,
    ) -> Self {
        let scale = BigInt::from(leading);
        // theta = lc(f) * alpha has the following monic minimal polynomial.
        let monic = std::array::from_fn(|i| &coefficients[i] * scale.pow((D - 1 - i) as u32));
        Self {
            m,
            denominator,
            leading,
            coefficients,
            skew,
            inert_prime: 0,
            monic,
        }
    }

    pub(super) fn norms(&self, point_bounds: (u64, u64)) -> NormEvaluator<'_, D> {
        NormEvaluator::new(
            &self.m,
            self.denominator,
            self.leading,
            &self.coefficients,
            point_bounds,
        )
    }

    pub(super) fn rational_coefficients_mod(&self, modulus: i64) -> (i64, i64) {
        (
            (self.denominator % modulus as u64) as i64,
            -modulo(&self.m, modulus),
        )
    }

    pub(super) fn value_mod(&self, x: i64, modulus: i64) -> i64 {
        self.coefficients
            .iter()
            .rev()
            .fold(i64::from(self.leading), |value, coefficient| {
                (value * x + modulo(coefficient, modulus)).rem_euclid(modulus)
            })
    }

    pub(super) fn reciprocal_mod(&self, x: i64, modulus: i64) -> i64 {
        let value = self.coefficients.iter().fold(0, |value, coefficient| {
            (value * x + modulo(coefficient, modulus)).rem_euclid(modulus)
        });
        (value * x + i64::from(self.leading)).rem_euclid(modulus)
    }

    pub(super) fn projective_derivative(&self, p: u32) -> i64 {
        modulo(&self.coefficients[D - 1], i64::from(p))
    }

    pub(super) fn roots(&self, p: u32) -> Vec<u32> {
        finite::roots(self.reduced_coefficients(p), p)
    }

    pub(super) fn reduced_coefficients(&self, p: u32) -> Vec<u64> {
        self.coefficients
            .iter()
            .map(|coefficient| modulo(coefficient, i64::from(p)) as u64)
            .chain([u64::from(self.leading % p)])
            .collect()
    }

    pub(super) fn derivative_mod(&self, x: i64, modulus: i64) -> i64 {
        (1..D)
            .rev()
            .fold(D as i64 * i64::from(self.leading), |value, degree| {
                (value * x + degree as i64 * modulo(&self.coefficients[degree], modulus))
                    .rem_euclid(modulus)
            })
    }

    pub(super) fn derivative(&self) -> Element<D> {
        std::array::from_fn(|i| {
            if i + 1 == D {
                D.into()
            } else {
                &self.monic[i + 1] * (i + 1)
            }
        })
    }

    pub(super) fn evaluate(&self, element: &Element<D>, at: &BigInt) -> BigInt {
        element
            .iter()
            .rev()
            .fold(BigInt::zero(), |v, coefficient| v * at + coefficient)
    }

    pub(super) fn multiply(&self, left: &Element<D>, right: &Element<D>) -> Element<D> {
        // Both supported degrees fit in a seven-coefficient product.
        let mut product: [BigInt; 7] = std::array::from_fn(|_| BigInt::zero());
        for (i, l) in left.iter().enumerate() {
            for (j, r) in right.iter().enumerate() {
                product[i + j] += l * r;
            }
        }
        self.reduce_product(product)
    }

    pub(super) fn square(&self, element: &Element<D>) -> Element<D> {
        let mut product: [BigInt; 7] = std::array::from_fn(|_| BigInt::zero());
        for (i, left) in element.iter().enumerate() {
            product[2 * i] += left * left;
            for (j, right) in element.iter().enumerate().skip(i + 1) {
                product[i + j] += (left * right) << 1u32;
            }
        }
        self.reduce_product(product)
    }

    fn reduce_product(&self, mut product: [BigInt; 7]) -> Element<D> {
        for degree in (D..2 * D - 1).rev() {
            let leading = std::mem::take(&mut product[degree]);
            for (dst, coefficient) in product[degree - D..degree].iter_mut().zip(&self.monic) {
                *dst -= &leading * coefficient;
            }
        }
        std::array::from_fn(|i| std::mem::take(&mut product[i]))
    }

    fn pow_mod(&self, value: &Element<D>, mut exponent: u64, modulus: &BigInt) -> Element<D> {
        let mut value = reduce_ref(value, modulus);
        let mut result = one();
        while exponent != 0 {
            if exponent & 1 != 0 {
                result = reduce(self.multiply(&result, &value), modulus);
            }
            value = reduce(self.square(&value), modulus);
            exponent >>= 1;
        }
        result
    }

    /// Recover a square root in Z[alpha] by lifting an inverse square root
    /// at an inert prime. Accept only a root that squares to the exact input.
    pub(super) fn square_root(
        &self,
        value: &Element<D>,
        control: &dyn SieveControl,
    ) -> Option<Element<D>> {
        let p = u64::from(self.inert_prime);
        let mut modulus = BigInt::from(p);
        let mut inverse_root = if D == 3 {
            self.pow_mod(value, (p.pow(3) - 3) / 4, &modulus)
        } else {
            self.inverse_root_quartic(value, p, &modulus)?
        };
        let check = self.multiply(value, &self.square(&inverse_root));
        if reduce(check, &modulus) != one() {
            return None;
        }

        // Bound the coefficients of the root by interpolating its values on
        // the D conjugates; |disc(f)| >= 1 bounds the inverse Vandermonde.
        let radius_bits = 1 + self.monic.iter().map(BigInt::bits).max()?;
        let value_bits = value.iter().map(BigInt::bits).max()?;
        let limit = value_bits.div_ceil(2) + (D * D + D) as u64 * radius_bits + 16;
        let stop_power = ((limit as f64 + 1.0) / (p as f64).log2()).ceil() as u64;
        let mut power = 1u64;
        // A balanced candidate's coefficients have at most bits(modulus)-1
        // bits. Before polynomial reduction the square sums at most D
        // products per coefficient, then each reduction adds at most
        // radius_bits bits. A smaller candidate cannot square to this value.
        let square_growth = u64::from(D.next_power_of_two().ilog2()) + (D - 1) as u64 * radius_bits;
        loop {
            control.checkpoint()?;
            if 2 * (modulus.bits() - 1) + square_growth >= value_bits {
                let root = reduce(
                    self.multiply(&inverse_root, &reduce_ref(value, &modulus)),
                    &modulus,
                )
                .map(|coefficient| {
                    if &coefficient << 1 > modulus {
                        coefficient - &modulus
                    } else {
                        coefficient
                    }
                });
                if self.square(&root) == *value {
                    return Some(root);
                }
            }
            if modulus.bits() > limit {
                return None;
            }

            // A Newton step works at any precision up to twice the current
            // exponent. Cap the last lift near the reconstruction bound.
            let doubled = power.saturating_mul(2);
            if power < stop_power
                && stop_power < doubled
                && let Ok(increment) = u32::try_from(stop_power - power)
            {
                modulus *= BigInt::from(p).pow(increment);
                power = stop_power;
            } else {
                modulus = &modulus * &modulus;
                power = doubled;
            }
            let residue = reduce_ref(value, &modulus);
            let squared = reduce(self.square(&inverse_root), &modulus);
            let mut correction = reduce(self.multiply(&residue, &squared), &modulus).map(|c| -c);
            correction[0] += 3;
            inverse_root = reduce(self.multiply(&inverse_root, &correction), &modulus)
                .map(|c| half_mod(c, &modulus));
        }
    }

    fn inverse_root_quartic(
        &self,
        value: &Element<D>,
        p: u64,
        modulus: &BigInt,
    ) -> Option<Element<D>> {
        // Tonelli--Shanks in F_(p^4), followed by inversion of the root.
        let field_order = p.pow(4) - 1;
        let mut twos = field_order.trailing_zeros();
        let odd = field_order >> twos;
        let identity = one();
        if self.pow_mod(value, field_order / 2, modulus) != identity {
            return None;
        }
        let nonresidue = (p..=field_order).find_map(|mut encoding| {
            let candidate = std::array::from_fn(|_| {
                let digit = encoding % p;
                encoding /= p;
                BigInt::from(digit)
            });
            (self.pow_mod(&candidate, field_order / 2, modulus) != identity).then_some(candidate)
        })?;
        let mut c = self.pow_mod(&nonresidue, odd, modulus);
        let mut t = self.pow_mod(value, odd, modulus);
        let mut root = self.pow_mod(value, odd.div_ceil(2), modulus);
        while t != identity {
            let mut power = t.clone();
            let index = (1..twos).find(|_| {
                power = reduce(self.square(&power), modulus);
                power == identity
            })?;
            let b = self.pow_mod(&c, 1 << (twos - index - 1), modulus);
            root = reduce(self.multiply(&root, &b), modulus);
            c = reduce(self.square(&b), modulus);
            t = reduce(self.multiply(&t, &c), modulus);
            twos = index;
        }
        Some(self.pow_mod(&root, field_order - 1, modulus))
    }
}

fn modulo(value: &BigInt, modulus: i64) -> i64 {
    let remainder = i64::from(crate::sieve_factor::residue(
        value.magnitude(),
        modulus as u32,
    ));
    if value.is_negative() {
        (-remainder).rem_euclid(modulus)
    } else {
        remainder
    }
}

fn reduce<const D: usize>(value: Element<D>, modulus: &BigInt) -> Element<D> {
    value.map(|coefficient| coefficient.mod_floor(modulus))
}

fn reduce_ref<const D: usize>(value: &Element<D>, modulus: &BigInt) -> Element<D> {
    std::array::from_fn(|i| value[i].mod_floor(modulus))
}

fn half_mod(mut value: BigInt, modulus: &BigInt) -> BigInt {
    if value.is_odd() {
        value += modulus;
    }
    value >> 1u32
}

fn one<const D: usize>() -> Element<D> {
    std::array::from_fn(|i| {
        if i == 0 {
            BigInt::one()
        } else {
            BigInt::zero()
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sieve_factor::gnfs::norm::Norm;

    #[test]
    fn halving_reduced_coefficients_matches_inversion_modulo_an_odd_power() {
        let modulus = BigInt::from(3u32).pow(40);
        let inverse = (&modulus + 1u32) >> 1u32;
        for value in [
            BigInt::zero(),
            1.into(),
            2.into(),
            &modulus - 1u32,
            &modulus - 2u32,
        ] {
            assert_eq!(
                half_mod(value.clone(), &modulus),
                (value * &inverse).mod_floor(&modulus)
            );
        }
    }

    #[test]
    fn symmetric_squaring_matches_general_multiplication() {
        let polynomial = Quartic::new(16.into(), 3, 2, [1, 4, -2, 1].map(BigInt::from), 2);
        let element = [
            1.into(),
            BigInt::from(3u32).pow(50),
            (-17).into(),
            23.into(),
        ];
        assert_eq!(
            polynomial.square(&element),
            polynomial.multiply(&element, &element)
        );
    }

    #[test]
    fn selects_and_evaluates_a_polynomial_with_wide_coefficients() {
        let m = (BigUint::one() << 280usize) + 37u32;
        let n = m.pow(3) + (&m >> 1usize) * &m + (&m >> 2usize) + 19u32;
        let cubic = Cubic::select(&n, &crate::sieve_factor::primes_up_to(257)).unwrap();
        assert_eq!(
            cubic.m.pow(3) + cubic.evaluate(&cubic.coefficients, &cubic.m),
            BigInt::from(n)
        );

        let a = BigInt::from(7);
        let b = BigInt::from(3);
        let [c0, c1, c2] = &cubic.coefficients;
        let expected = a.pow(3) + c2 * a.pow(2) * &b + c1 * &a * b.pow(2) + c0 * b.pow(3);
        let norms = cubic.norms((7, 7));
        assert!(matches!(norms.algebraic(7, 3), Norm::Big(value) if value == expected));
        assert!(matches!(
            norms.rational(7, 3, f32::INFINITY),
            Some(Norm::Big(value)) if value == a - &cubic.m * b
        ));
        assert!(norms.rational(7, 3, 10.0).is_none());
    }
}
