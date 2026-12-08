//! Initial search parameters selected from the current cofactor's magnitude.
//! These are starting heuristics, not work limits or a primality guarantee.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct EcmParams {
    pub b1: u32,
    pub b2: u32,
    pub curves: u32,
}
impl EcmParams {
    pub(super) fn next<E>(self) -> Result<Self, crate::Error<E>> {
        let grow = |value: u32| {
            value.checked_mul(5).ok_or_else(|| {
                super::range("ECM parameter limit exceeded; no complete result is available")
            })
        };
        Ok(Self {
            b1: grow(self.b1)?,
            b2: grow(self.b2)?,
            curves: grow(self.curves)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FactorProfile {
    pub trial_bound: u64,
    pub trial_chunk: u64,
    pub fermat_steps: usize,
    pub rho_batch: usize,
    pub rho_probes: usize,
    pub smooth_b1: u32,
    pub smooth_b2: u32,
    pub smooth_auto_starts: usize,
    pub smooth_starts: usize,
    pub ecm: EcmParams,
}
impl FactorProfile {
    pub(super) fn for_bits(bits: u64) -> Self {
        let bits = bits.max(2);
        let words = bits.div_ceil(64).max(1);
        let trial_bound = bits.saturating_mul(bits).clamp(64, 65_536);
        let fermat_steps =
            (bits.saturating_mul(16) / words.saturating_mul(words)).clamp(16, 1024) as usize;
        // Scale automatic probe effort by arithmetic width.
        // Small native operands start with a shorter useful cycle search.
        let rho_quantum = (131_072 / words).max(256) as usize;
        let rho_batch = (1usize << (bits.div_ceil(4) + 2).min(17))
            .max(64)
            .min(rho_quantum);
        let rho_probes = if words <= 2 {
            bits.div_ceil(8).clamp(2, 16) as usize
        } else {
            4
        };
        // The unknown factor may be small even when its cofactor is huge.
        // Start with inexpensive standard smoothness bounds, then expand after
        // a miss rather than charging for a presumed balanced factor up front.
        let smooth_b1 = (bits.saturating_mul(bits) / 4).clamp(128, 2_000) as u32;
        let smooth_auto_starts = if words == 1 { 3 } else { 2 };
        let b1 = (bits.saturating_mul(bits) / 2).clamp(128, 2_000) as u32;
        let curves = bits.div_ceil(8).clamp(2, 8) as u32;
        Self {
            trial_bound,
            trial_chunk: trial_bound
                .saturating_mul(16)
                .clamp(4096, super::SIEVE_CHUNK),
            fermat_steps,
            rho_batch,
            rho_probes,
            smooth_b1,
            smooth_b2: smooth_b1 * 12 + smooth_b1 / 2,
            smooth_auto_starts,
            smooth_starts: 4,
            ecm: EcmParams {
                b1,
                b2: b1 * 50,
                curves,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prime_profiles_adapt_to_magnitude_and_arithmetic_cost() {
        let small = FactorProfile::for_bits(32);
        let native = FactorProfile::for_bits(64);
        let medium = FactorProfile::for_bits(163);
        let wide = FactorProfile::for_bits(4096);
        assert!(small.trial_bound < medium.trial_bound);
        assert!(small.rho_batch < native.rho_batch);
        assert!(native.rho_batch > wide.rho_batch);
        assert!(native.fermat_steps > wide.fermat_steps);
        assert!(small.smooth_b1 < medium.smooth_b1);
        assert!(small.smooth_auto_starts > wide.smooth_auto_starts);
        assert_eq!(small.smooth_starts, wide.smooth_starts);
        assert!(small.ecm.b1 < medium.ecm.b1);
        assert_eq!(medium.ecm.curves, wide.ecm.curves);
    }

    #[test]
    fn prime_profiles_cover_every_supported_input_width() {
        for bits in 1..=super::super::MAX_BITS {
            let p = FactorProfile::for_bits(bits);
            assert!(p.trial_bound >= 2 && p.trial_chunk > 0);
            assert!(p.fermat_steps > 0 && p.rho_batch > 0 && p.rho_probes > 0);
            assert!(p.smooth_b2 > p.smooth_b1 && p.smooth_b1 >= 2);
            assert!(p.smooth_starts >= p.smooth_auto_starts && p.smooth_auto_starts > 0);
            assert!(p.ecm.b2 > p.ecm.b1 && p.ecm.b1 >= 2 && p.ecm.curves > 0);
            let next = p.ecm.next::<std::convert::Infallible>().unwrap();
            assert!(next.b1 > p.ecm.b1 && next.b2 > p.ecm.b2 && next.curves > p.ecm.curves);
        }
    }
}
