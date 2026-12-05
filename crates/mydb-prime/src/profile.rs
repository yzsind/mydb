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
        let rho_probes = bits.div_ceil(8).clamp(2, 16) as usize;
        let smooth_b1 = (bits.saturating_mul(bits) / 4).clamp(128, 16_384) as u32;
        let stage2_ratio = (8 + 4 * bits.ilog2().saturating_sub(4)).clamp(8, 32);
        let arithmetic_tier = words.ilog2() + 1;
        let smooth_auto_starts = 3usize.div_ceil(arithmetic_tier as usize);

        // Published GMP-ECM fits depend on the unknown factor size, not N.
        // Start below a balanced factor and cap the initial target so a wide
        // cofactor with a small factor does not force a huge initial table.
        // https://members.loria.fr/pzimmermann/records/ecm/params.html
        let target_bits = bits.div_ceil(3).clamp(30, 65) as f64;
        let log_b1 = 0.075 * target_bits + 5.332;
        let b1 = log_b1.exp().ceil() as u32;
        let log_effort = -0.000203 * target_bits * target_bits + 0.177 * target_bits + 3.097;
        let expected_curves = (log_effort - log_b1).exp().ceil() as u32;
        let curves = expected_curves.div_ceil(arithmetic_tier).max(1);
        Self {
            trial_bound,
            trial_chunk: trial_bound
                .saturating_mul(16)
                .clamp(4096, super::SIEVE_CHUNK),
            fermat_steps,
            rho_batch,
            rho_probes,
            smooth_b1,
            smooth_b2: smooth_b1 * stage2_ratio,
            smooth_auto_starts,
            smooth_starts: smooth_auto_starts + arithmetic_tier as usize,
            // This implementation advances stage 2 linearly; GMP-ECM's B2
            // defaults for its faster stage 2 are not directly transferable.
            ecm: EcmParams {
                b1,
                b2: b1 * stage2_ratio,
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
        assert!(small.smooth_starts < wide.smooth_starts);
        assert!(small.ecm.b1 < medium.ecm.b1);
        assert_ne!(medium.ecm.curves, wide.ecm.curves);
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
