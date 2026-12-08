use super::*;
use crate::sieve_factor::{Governed, NoControl};
use crate::tests::{Failure, TestContext};
use crate::{Error, Unrestricted};
use num_traits::Zero;

fn primes(bound: u32) -> Vec<u32> {
    let mut table = crate::sieve::PrimeTable::new();
    table.extend(bound.into(), &mut Unrestricted).unwrap();
    table
        .iter()
        .filter(|&&p| p <= u64::from(bound))
        .map(|&p| p as u32)
        .collect()
}

#[test]
fn paired_and_polynomial_windows_preserve_direct_splits() {
    for (p, q) in [(13u32, 17u32), (53, 59), (103, 173), (379, 1009)] {
        let n = BigUint::from(p * q);
        let residues = Montgomery::<{ nlimbs(64) }>::new(&n);
        for coefficient in 2..10u32 {
            let curve = Curve {
                n: &n,
                residues: &residues,
                a24: residues.encode(coefficient.into()),
            };
            for x in 2..12u32 {
                let point = Point {
                    x: residues.encode(x.into()),
                    z: residues.one(),
                };
                for indices in [&[17u32, 19, 907][..], &[107, 113, 44_101][..]] {
                    let direct =
                        curve.check_prime_multiples(&point, indices.iter().copied(), &NoControl);
                    for stage in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
                        let found = curve.stage_two(&point, indices, stage, &NoControl, 0);
                        assert!(
                            direct.is_none() || found.is_some(),
                            "n={n}, a24={coefficient}, x={x}, indices={indices:?}"
                        );
                        if let Some(d) = found {
                            assert!(d > BigUint::one() && d < n && (&n % d).is_zero());
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn second_stage_admission_fails_before_allocating_its_workspace() {
    let n = (BigUint::one() << 127usize) - 1u32;
    let table = primes(25_000);
    let end = table.partition_point(|&p| p <= 2000);
    for stage in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
        let first = workspace::<()>(&n, &table[..end], 2000, stage).unwrap();
        let mut ctx = TestContext {
            limit: first,
            ..Default::default()
        };
        let control = Governed::new(&mut ctx, first).unwrap();
        let found = find_factor_on_curves(
            &n,
            &table,
            2000,
            25_000,
            std::iter::once(6u32.into()),
            stage,
            &control,
        );
        assert!(matches!(
            control.finish(found),
            Err(Error::Control(Failure::Memory))
        ));
        assert!(ctx.checks > end);
        assert_eq!(ctx.used.get(), 0);
    }
}

#[test]
fn batched_polls_never_defer_admission_or_lose_errors() {
    for (limit, cancel_after, expected) in [
        (0, usize::MAX, Failure::Memory),
        (usize::MAX, 1, Failure::Cancelled),
    ] {
        let mut ctx = TestContext {
            limit,
            cancel_after,
            ..Default::default()
        };
        let control = Governed::new(&mut ctx, 0).unwrap();
        let admitted = {
            let polling = Polling::new(&control, 128);
            polling.checkpoint().unwrap();
            let result = polling.memory(0, 1);
            assert!(polling.checkpoint().is_none());
            result
        };
        assert!(admitted.is_none());
        assert!(matches!(control.finish(()), Err(Error::Control(e)) if e == expected));
        assert_eq!(ctx.used.get(), 0);
    }
    let mut ctx = TestContext {
        cancel_after: 1,
        ..Default::default()
    };
    let control = Governed::new(&mut ctx, 0).unwrap();
    assert!(Polling::new(&control, 4096).checkpoint().is_none());
    assert!(matches!(
        control.finish(()),
        Err(Error::Control(Failure::Cancelled))
    ));
    assert_eq!(ctx.used.get(), 0);
}

#[test]
fn every_fixed_width_and_arbitrary_width_recovers_prime_power_splits() {
    for bits in [64usize, 65, 128, 129, 192, 193, 256, 257, 521, 1024, 4090] {
        let n = ((BigUint::one() << (bits - 6)) - 1u32) * 59u32;
        for stage in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
            let found = find_factor_on_curves(
                &n,
                &primes(19),
                19,
                19,
                std::iter::once(9u32.into()),
                stage,
                &NoControl,
            )
            .unwrap();
            assert!(found > BigUint::one() && found < n && (&n % found).is_zero());
        }
    }
}

#[test]
fn ecm_stages_preserve_cancellation_admission_and_release() {
    let n = (BigUint::one() << 127usize) - 1u32;
    let table = primes(25_000);
    for stage in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
        let bytes = workspace::<()>(&n, &table, 2000, stage).unwrap();
        let mut ctx = TestContext {
            limit: bytes - 1,
            ..Default::default()
        };
        assert!(matches!(
            Governed::new(&mut ctx, bytes),
            Err(Error::Control(Failure::Memory))
        ));
        assert_eq!(ctx.used.get(), 0);
        for cancel_after in [1, 16, 650, 900, 1100] {
            let mut ctx = TestContext {
                limit: bytes,
                cancel_after,
                ..Default::default()
            };
            let governed = Governed::new(&mut ctx, bytes).unwrap();
            let found = find_factor_on_curves(
                &n,
                &table,
                2000,
                25_000,
                (6u32..10).map(BigUint::from),
                stage,
                &governed,
            );
            assert!(
                matches!(
                    governed.finish(found),
                    Err(Error::Control(Failure::Cancelled))
                ),
                "limit={cancel_after}"
            );
            assert_eq!(ctx.used.get(), 0);
        }
    }
}
