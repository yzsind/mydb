use super::polynomial::Element;
use super::sieve::{log_score, score_floor};
use crypto_bigint::{Limb, NonZero, U256, Word};
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{One, ToPrimitive};

pub(super) struct NormEvaluator<'a, const D: usize> {
    m: &'a BigInt,
    denominator: u64,
    leading: u32,
    coefficients: &'a Element<D>,
    rational_word: Option<i128>,
    algebraic_word: Option<[i128; D]>,
    algebraic_wide: Option<[U256; D]>,
    rational_log_floor: f32,
}

impl<'a, const D: usize> NormEvaluator<'a, D> {
    pub(super) fn new(
        m: &'a BigInt,
        denominator: u64,
        leading: u32,
        coefficients: &'a Element<D>,
        (a_bound, b_bound): (u64, u64),
    ) -> Self {
        let a_bits = u64::from(64 - a_bound.leading_zeros());
        let b_bits = u64::from(64 - b_bound.leading_zeros());
        let leading_bits = u64::from(leading.ilog2() + 1);
        let degree = D as u64;
        let term_bits = coefficients
            .iter()
            .enumerate()
            .map(|(i, coefficient)| {
                coefficient.bits() + i as u64 * a_bits + (degree - i as u64) * b_bits
            })
            .max()
            .unwrap()
            .max(leading_bits + degree * a_bits);
        // Bound each homogeneous term separately. The extra bits cover the
        // signed sum of up to five terms and any separately computed power.
        let algebraic_word = (term_bits + 3 <= 127 && degree * b_bits <= 127)
            .then(|| coefficients.each_ref().map(|c| c.to_i128().unwrap()));
        let algebraic_wide =
            (algebraic_word.is_none() && term_bits + 3 <= 255 && degree * b_bits <= 255)
                .then(|| coefficients.each_ref().map(wide_coefficient));
        let m_bits = m.bits();
        let lead_bits = u64::from(denominator.ilog2() + 1);
        let rational_word =
            ((m_bits + b_bits).max(lead_bits + a_bits) < 127).then(|| m.to_i128().unwrap());
        let rational_log_floor = if m_bits >= 3 && lead_bits + a_bits < m_bits - 1 {
            // For b != 0, |l a - b m| >= m/2. Leave an extra bit for rounding.
            (m_bits - 3) as f32 * std::f32::consts::LN_2
        } else {
            f32::NEG_INFINITY
        };
        Self {
            m,
            denominator,
            leading,
            coefficients,
            rational_word,
            algebraic_word,
            algebraic_wide,
            rational_log_floor,
        }
    }

    pub(super) fn minimum_rational_score(&self, allowed_gap: f32) -> f32 {
        (self.rational_log_floor - allowed_gap).next_down()
    }

    pub(super) fn rational_word(&self, a: i64, b: i64) -> Option<i128> {
        let m = self.rational_word?;
        Some(i128::from(a) * i128::from(self.denominator) - i128::from(b) * m)
    }

    pub(super) fn rational(&self, a: i64, b: i64, max_log: f32) -> Option<Norm> {
        if let Some(value) = self.rational_word(a, b) {
            return Some(Norm::Word(value));
        }
        if self.rational_log_floor.is_finite() && b != 0 {
            let lower =
                self.rational_log_floor + b.unsigned_abs().ilog2() as f32 * std::f32::consts::LN_2;
            if lower > max_log + 0.01 {
                return None;
            }
        }
        Some(Norm::Big(
            i128::from(a) * i128::from(self.denominator) - self.m * b,
        ))
    }

    /// Evaluate the homogeneous algebraic polynomial b^D f(a/b).
    pub(super) fn algebraic(&self, a: i64, b: i64) -> Norm {
        if let Some(coefficients) = self.algebraic_word {
            let (a, b) = (i128::from(a), i128::from(b));
            let mut power = 1;
            let mut result = i128::from(self.leading);
            for coefficient in coefficients.into_iter().rev() {
                power *= b;
                result = result * a + coefficient * power;
            }
            return Norm::Word(result);
        }
        if let Some(coefficients) = &self.algebraic_wide {
            let a = wide_signed(a);
            let b = wide_signed(b);
            let mut power = U256::ONE;
            let mut result = U256::from_u32(self.leading);
            for coefficient in coefficients.iter().rev() {
                power = power.wrapping_mul(&b);
                result = result
                    .wrapping_mul(&a)
                    .wrapping_add(&coefficient.wrapping_mul(&power));
            }
            let negative = result.bit_width_vartime() == 256;
            let magnitude = if negative {
                result.wrapping_neg()
            } else {
                result
            };
            return Norm::Wide {
                negative,
                magnitude,
            };
        }
        let mut power = BigInt::one();
        let mut result = BigInt::from(self.leading);
        for coefficient in self.coefficients.iter().rev() {
            power *= b;
            result = result * a + coefficient * &power;
        }
        Norm::Big(result)
    }
}

pub(crate) fn wide_coefficient(coefficient: &BigInt) -> U256 {
    let (sign, magnitude) = coefficient.to_bytes_le();
    let mut bytes = [0u8; 32];
    bytes[..magnitude.len()].copy_from_slice(&magnitude);
    let magnitude = U256::from_le_slice(&bytes);
    if sign == Sign::Minus {
        magnitude.wrapping_neg()
    } else {
        magnitude
    }
}

fn wide_signed(value: i64) -> U256 {
    let magnitude = U256::from_u64(value.unsigned_abs());
    if value < 0 {
        magnitude.wrapping_neg()
    } else {
        magnitude
    }
}

fn wide_low(value: &U256) -> u128 {
    let bytes = value.to_le_bytes();
    u128::from_le_bytes(bytes.as_ref()[..16].try_into().unwrap())
}

pub(crate) enum Norm {
    Word(i128),
    Wide { negative: bool, magnitude: U256 },
    Big(BigInt),
}

const LOG_BOUNDS: [(f32, f32); 257] = {
    let mut values = [(0.0, 0.0); 257];
    let mut bits = 1;
    // Leave more than a rounding unit on either side for the f32
    // logarithm used by the exact comparison.
    while bits < values.len() {
        values[bits] = (
            (bits - 1) as f32 * std::f32::consts::LN_2 - 0.0002,
            bits as f32 * std::f32::consts::LN_2 + 0.0002,
        );
        bits += 1;
    }
    values
};

/// Integer score thresholds for the affine rational norm. Keep two
/// cutoffs per bit length so a conservative table can share the exact
/// comparison at the boundary.
pub(super) struct WordScore {
    limits: [(u32, u32); 129],
    gap: f32,
}

impl WordScore {
    pub(super) fn new(gap: f32) -> Self {
        let limits = std::array::from_fn(|bits| {
            let (low, high) = LOG_BOUNDS[bits];
            // Cover rounding in both the floating-point difference and the
            // conversion to the fixed-point sieve score.
            (
                score_floor(low - gap - 0.001),
                score_floor(high - gap + 0.001),
            )
        });
        Self { limits, gap }
    }

    #[inline]
    pub(super) fn fits(&self, norm: i128, score: u32) -> bool {
        let bits = (128 - norm.unsigned_abs().leading_zeros()) as usize;
        if bits == 0 {
            return false;
        }
        let (reject_below, accept_at) = self.limits[bits];
        score >= accept_at
            || (score >= reject_below && Norm::Word(norm).fits_gap(log_score(score), self.gap))
    }
}

impl Norm {
    /// Check a sieve threshold using the integer norm's bit length first.
    /// Use the original logarithm comparison at uncertain boundaries.
    #[inline]
    pub(super) fn fits_gap(&self, score: f32, gap: f32) -> bool {
        let bits = match self {
            Self::Word(value) => u64::from(u128::BITS - value.unsigned_abs().leading_zeros()),
            Self::Wide { magnitude, .. } => u64::from(magnitude.bit_width_vartime()),
            Self::Big(value) => value.bits(),
        };
        if bits == 0 {
            return false;
        }
        let (lower, upper) = if bits < LOG_BOUNDS.len() as u64 {
            LOG_BOUNDS[bits as usize]
        } else {
            let ln2 = std::f32::consts::LN_2;
            (
                ((bits - 1) as f32 * ln2).next_down().next_down(),
                (bits as f32 * ln2).next_up().next_up(),
            )
        };
        if lower - score > gap {
            return false;
        }
        if upper - score <= gap {
            return true;
        }
        self.log_abs() - score <= gap
    }

    /// The logarithm of zero is negative infinity.
    pub(super) fn log_abs(&self) -> f32 {
        match self {
            Self::Word(value) => (value.unsigned_abs() as f32).ln(),
            Self::Wide { magnitude, .. } => {
                let shift = magnitude.bit_width_vartime().saturating_sub(52);
                let top = wide_low(&magnitude.shr_vartime(shift));
                ((top as f64).ln() + f64::from(shift) * std::f64::consts::LN_2) as f32
            }
            Self::Big(value) => {
                (crate::sieve_factor::log2_big(value.magnitude()) * std::f64::consts::LN_2) as f32
            }
        }
    }

    pub(crate) fn into_parts(self) -> (bool, Cofactor) {
        match self {
            Self::Word(value) => (value < 0, Cofactor::Word(value.unsigned_abs())),
            Self::Wide {
                negative,
                magnitude,
            } => {
                let cofactor = if magnitude.bit_width_vartime() <= 128 {
                    Cofactor::Word(wide_low(&magnitude))
                } else {
                    Cofactor::Wide(magnitude)
                };
                (negative, cofactor)
            }
            Self::Big(value) => {
                let (sign, magnitude) = value.into_parts();
                let magnitude = match magnitude.to_u128() {
                    Some(value) => Cofactor::Word(value),
                    None => Cofactor::Big(magnitude),
                };
                (sign == Sign::Minus, magnitude)
            }
        }
    }
}

pub(crate) enum Cofactor {
    Word(u128),
    Wide(U256),
    Big(BigUint),
}

impl Cofactor {
    pub(crate) fn strip(&mut self, p: u32) -> u64 {
        let mut count = 0;
        match self {
            Self::Word(value) => {
                if let Ok(mut small) = u64::try_from(*value) {
                    let p = u64::from(p);
                    while small.is_multiple_of(p) {
                        small /= p;
                        count += 1;
                    }
                    *value = u128::from(small);
                } else {
                    let p = u128::from(p);
                    while (*value).is_multiple_of(p) {
                        *value /= p;
                        count += 1;
                    }
                }
            }
            Self::Wide(value) => {
                let limb = NonZero::new(Limb(p as Word)).unwrap();
                loop {
                    let (quotient, remainder) = value.div_rem_limb(limb);
                    if remainder != Limb::ZERO {
                        break;
                    }
                    count += 1;
                    if quotient.bit_width_vartime() <= 128 {
                        *self = Self::Word(wide_low(&quotient));
                        return count + self.strip(p);
                    }
                    *value = quotient;
                }
            }
            Self::Big(value) => {
                while crate::sieve_factor::residue(value, p) == 0 {
                    *value /= p;
                    count += 1;
                    if let Some(small) = value.to_u128() {
                        *self = Self::Word(small);
                        return count + self.strip(p);
                    }
                }
            }
        }
        count
    }

    pub(super) fn is_one(&self) -> bool {
        match self {
            Self::Word(value) => *value == 1,
            Self::Wide(_) => false,
            Self::Big(value) => value.is_one(),
        }
    }

    pub(crate) fn to_u64(&self) -> Option<u64> {
        match self {
            Self::Word(value) => u64::try_from(*value).ok(),
            Self::Wide(_) => None,
            Self::Big(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bit_length_prefilter_preserves_sieve_boundary_comparisons() {
        let mut cases = vec![Norm::Word(0), Norm::Word(i128::MIN)];
        for bits in [
            1usize, 2, 23, 31, 53, 63, 95, 112, 126, 128, 166, 220, 255, 500,
        ] {
            for offset in [-1i32, 0, 1] {
                let value: BigInt = (BigInt::one() << (bits - 1)) + offset;
                if let Some(word) = value.to_i128() {
                    cases.push(Norm::Word(word));
                }
                if value.bits() <= 255 {
                    cases.push(Norm::Wide {
                        negative: false,
                        magnitude: wide_coefficient(&value),
                    });
                }
                cases.push(Norm::Big(value));
            }
        }
        for norm in &cases {
            for score in [0.0f32, 0.17, 11.0, 59.53125] {
                let boundary = norm.log_abs() - score;
                for gap in [4.0, boundary.next_down(), boundary, boundary.next_up()] {
                    assert_eq!(
                        norm.fits_gap(score, gap),
                        boundary.is_finite() && boundary <= gap
                    );
                }
            }
        }
    }

    #[test]
    fn wide_norm_and_cofactor_agree_with_arbitrary_precision() {
        let m = BigInt::from(1u32);
        let coefficients = [
            BigInt::from(1u32) << 145usize,
            (-31).into(),
            12.into(),
            (-17).into(),
        ];
        let evaluator = NormEvaluator::new(&m, 1, 7, &coefficients, (40, 40));
        for a in [-13i64, 17] {
            for b in [-3i64, 5] {
                let expected = coefficients.iter().enumerate().fold(
                    BigInt::from(7) * BigInt::from(a).pow(4),
                    |sum, (i, c)| {
                        sum + c * BigInt::from(a).pow(i as u32) * BigInt::from(b).pow(4 - i as u32)
                    },
                );
                let Norm::Wide {
                    negative,
                    magnitude,
                } = evaluator.algebraic(a, b)
                else {
                    panic!("expected a fixed-width norm");
                };
                assert_eq!(
                    BigInt::from_bytes_le(
                        if negative { Sign::Minus } else { Sign::Plus },
                        magnitude.to_le_bytes().as_ref()
                    ),
                    expected
                );
            }
        }
        let n = BigInt::from(3u32).pow(140) * 7u32;
        let mut wide = Cofactor::Wide(wide_coefficient(&n));
        assert_eq!(wide.strip(5), 0);
        assert_eq!(wide.strip(3), 140);
        assert_eq!(wide.to_u64(), Some(7));
    }

    #[test]
    fn minimum_rational_score_is_conservative_for_word_and_big_norms() {
        let m = (BigInt::one() << 100) + 13;
        let coefficients = [0.into(), 0.into(), 0.into()];
        let allowed_gap = 12.0;
        for point_bound in [1 << 14, 1 << 35] {
            let evaluator = NormEvaluator::new(&m, 1, 1, &coefficients, (point_bound, point_bound));
            let cutoff = evaluator.minimum_rational_score(allowed_gap);
            assert!(cutoff.is_finite());
            for a in [-(point_bound as i64), 0, point_bound as i64] {
                for b in [-2, -1, 1, 2] {
                    let norm = evaluator.rational(a, b, f32::INFINITY).unwrap();
                    assert!(cutoff <= norm.log_abs() - allowed_gap);
                }
            }
        }
        let small_m = 17.into();
        let evaluator = NormEvaluator::new(&small_m, 1, 1, &coefficients, (32, 32));
        assert_eq!(
            evaluator.minimum_rational_score(allowed_gap),
            f32::NEG_INFINITY
        );
    }

    #[test]
    fn strips_all_prime_powers_across_the_word_boundary() {
        let mut cofactor = Cofactor::Big(BigUint::from(3u32).pow(140) * 7u32);
        assert_eq!(cofactor.strip(5), 0);
        assert_eq!(cofactor.strip(3), 140);
        assert_eq!(cofactor.to_u64(), Some(7));
        assert_eq!(cofactor.strip(7), 1);
        assert!(cofactor.is_one());
    }

    #[test]
    fn integer_cutoffs_match_exact_sieve_scores() {
        for gap in [0.0, 4.0, 17.2, 35.7, 78.0] {
            let table = WordScore::new(gap);
            for bits in 0..127 {
                let high = 1i128 << bits;
                for norm in [0, high, -high, high + high / 7, high - 1] {
                    let limit = score_floor(Norm::Word(norm).log_abs() - gap);
                    for score in limit.saturating_sub(3)..=limit + 3 {
                        assert_eq!(
                            table.fits(norm, score),
                            Norm::Word(norm).fits_gap(log_score(score), gap),
                            "norm={norm} score={score} gap={gap}"
                        );
                    }
                }
            }
        }
    }
}
