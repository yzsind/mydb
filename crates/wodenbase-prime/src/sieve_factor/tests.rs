use crate::tests::{Failure, TestContext};
use crate::{BigUint, Error, FactorMethod, Unrestricted, factor};
use num_traits::One;
use rand::{SeedableRng, rngs::StdRng};

fn random() -> StdRng {
    StdRng::seed_from_u64(42)
}
fn check(method: FactorMethod, p: &str, q: &str) {
    let p = p.parse::<BigUint>().unwrap();
    let q = q.parse::<BigUint>().unwrap();
    let n = &p * &q;
    let result = factor(n.clone(), method, &mut Unrestricted, &mut random()).unwrap();
    assert_eq!(result, [(p, 1), (q, 1)].into_iter().collect());
    assert_eq!(
        result
            .iter()
            .fold(BigUint::one(), |v, (p, e)| v * p.pow(*e)),
        n
    );
}

#[test]
fn prime_native_siqs_and_gnfs_split_balanced_eighty_bit_inputs() {
    for method in [FactorMethod::Siqs, FactorMethod::Gnfs] {
        check(method, "550223813911", "1099511973103");
    }
}

#[test]
fn prime_native_sieve_errors_preserve_cancellation_and_release_reservations() {
    let n = ((BigUint::one() << 127usize) - 1u32) * ((BigUint::one() << 107usize) - 1u32);
    for method in [FactorMethod::Siqs, FactorMethod::Gnfs] {
        for cancel_after in [5, 20, 500] {
            let mut context = TestContext {
                cancel_after,
                ..Default::default()
            };
            let result = factor(n.clone(), method, &mut context, &mut random());
            assert!(
                matches!(result, Err(Error::Control(Failure::Cancelled))),
                "{method:?}: {result:?}"
            );
            assert_eq!(context.used.get(), 0);
        }
        for limit in [1, 1024 * 1024, 32 * 1024 * 1024] {
            let mut context = TestContext {
                limit,
                ..Default::default()
            };
            let result = factor(n.clone(), method, &mut context, &mut random());
            assert!(
                matches!(result, Err(Error::Control(Failure::Memory))),
                "{method:?}: {result:?}"
            );
            assert_eq!(context.used.get(), 0);
        }
    }
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "large native sieve regression; run in release mode"
)]
fn prime_native_gnfs_splits_a_balanced_120_bit_input() {
    check(
        FactorMethod::Gnfs,
        "1066834291018617767",
        "1071069728130663977",
    );
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "large native sieve regression; run in release mode"
)]
fn prime_native_gnfs_splits_a_229_bit_input() {
    check(
        FactorMethod::Gnfs,
        "239183109307833838628741322539",
        "2527563198447780050744292090974291128901",
    );
}

#[test]
fn prime_gnfs_rounds_expand_search_space_and_check_representations() {
    let next = super::gnfs::round_options::<()>(80, 1, 8192).unwrap();
    assert_eq!(next.gnfs_bound, Some(12000));
    assert_eq!(next.gnfs_rational_bound, Some(12000));
    assert!(super::gnfs::round_options::<()>(4096, 32, u32::MAX).is_err());
}

#[test]
fn prime_matrix_kernel_preserves_resource_errors_before_returning_dependencies() {
    use crate::Context;
    use std::cell::RefCell;
    let rows: Vec<_> = (0..500)
        .map(|i| super::gnfs::filter::MatrixRow {
            columns: vec![i % 350, (i + 1) % 350],
            sources: vec![i],
        })
        .collect();
    for (limit, cancel_after, expected) in [
        (100_000, usize::MAX, Failure::Memory),
        (usize::MAX, 7, Failure::Cancelled),
    ] {
        let mut context = TestContext {
            limit,
            cancel_after,
            ..Default::default()
        };
        let memory = context.reserve(0).unwrap();
        let control = super::Governed {
            context: RefCell::new(&mut context),
            memory: RefCell::new(memory),
            regions: RefCell::new([0; 8]),
            failure: RefCell::new(None),
        };
        assert!(super::gnfs::wiedemann::kernel(&rows, 350, 1, 42, false, &control).is_none());
        let error = control.failure.borrow_mut().take().unwrap();
        assert!(matches!(error,Error::Control(ref failure) if *failure==expected));
        drop(control);
        assert_eq!(context.used.get(), 0);
    }
}
