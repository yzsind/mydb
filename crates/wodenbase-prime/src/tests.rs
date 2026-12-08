use crate::*;
use num_traits::{One, Zero};
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::{cell::Cell, rc::Rc};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    Cancelled,
    Memory,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
pub(crate) struct TestContext {
    pub limit: usize,
    pub used: Rc<Cell<usize>>,
    pub checks: usize,
    pub cancel_after: usize,
}
impl Default for TestContext {
    fn default() -> Self {
        Self {
            limit: usize::MAX,
            used: Rc::new(Cell::new(0)),
            checks: 0,
            cancel_after: usize::MAX,
        }
    }
}
pub(crate) struct Reservation {
    limit: usize,
    used: Rc<Cell<usize>>,
    bytes: usize,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.used.set(self.used.get() - self.bytes);
    }
}
impl MemoryReservation for Reservation {
    type Error = Failure;
    fn grow_to(&mut self, bytes: usize) -> Result<(), Failure> {
        let extra = bytes.saturating_sub(self.bytes);
        let total = self
            .used
            .get()
            .checked_add(extra)
            .filter(|&v| v <= self.limit)
            .ok_or(Failure::Memory)?;
        self.used.set(total);
        self.bytes += extra;
        Ok(())
    }
}
impl Context for TestContext {
    type Error = Failure;
    type Memory = Reservation;
    fn checkpoint(&mut self) -> Result<(), Failure> {
        self.checks += 1;
        if self.checks >= self.cancel_after {
            Err(Failure::Cancelled)
        } else {
            Ok(())
        }
    }
    fn reserve(&mut self, bytes: usize) -> Result<Reservation, Failure> {
        let mut memory = Reservation {
            limit: self.limit,
            used: self.used.clone(),
            bytes: 0,
        };
        memory.grow_to(bytes)?;
        Ok(memory)
    }
}

fn rng() -> StdRng {
    StdRng::seed_from_u64(42)
}
fn big(n: &str) -> BigUint {
    n.parse().unwrap()
}

#[test]
fn deterministic_primality_matches_independent_sieve() {
    let end = 2_000_000;
    let mut prime = vec![true; end];
    prime[0] = false;
    prime[1] = false;
    for p in 2..end {
        if prime[p] && p <= (end - 1) / p {
            for i in (p * p..end).step_by(p) {
                prime[i] = false;
            }
        }
    }
    for (n, &expected) in prime.iter().enumerate() {
        assert_eq!(is_prime64(n as u64), expected, "{n}");
    }
    let mut table = crate::sieve::PrimeTable::new();
    for bound in [
        2, 3, 7, 8, 63, 64, 65, 8191, 8192, 65_537, 1_048_576, 1_999_999,
    ] {
        table.extend(bound, &mut Unrestricted).unwrap();
        let expected: Vec<_> = (0..=bound).filter(|&n| prime[n as usize]).collect();
        assert_eq!(
            table
                .iter()
                .copied()
                .filter(|&p| p <= bound)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn known_pseudoprimes_and_unsigned_boundaries() {
    for n in [
        0,
        1,
        4,
        561,
        1105,
        1729,
        2047,
        1_373_653,
        3_215_031_751,
        4_759_123_141,
        341_550_071_728_321,
        3_825_123_056_546_413_051,
        u64::MAX,
    ] {
        assert!(!is_prime64(n), "{n}");
    }
    for n in [2, 3, 41, 65537, 4_294_967_291, 18_446_744_073_709_551_557] {
        assert!(is_prime64(n), "{n}");
    }
    // Compare the strong Lucas recurrence and MR directly below u64 too;
    // normal public calls use the deterministic route in this domain.
    crate::primality::test_small_lucas_and_sprp();
}

#[test]
fn probable_primality_across_wide_domains() {
    for n in [
        "18446744073709551629",
        "170141183460469231731687303715884105727",
        "6864797660130609714981900799081393217269435300143305409394463459185543183397656052122559640661454554977296311391480858037121987999716643812574028291115057151",
    ] {
        for algorithm in [Algorithm::Auto, Algorithm::Bpsw, Algorithm::Mr] {
            let test = PrimalityTest {
                algorithm,
                rounds: 32,
            };
            let p = big(n);
            assert_eq!(
                test.check(&p, &mut Unrestricted, &mut rng()).unwrap(),
                Primality::Probable,
                "{n}/{algorithm:?}"
            );
            for composite in [&p * &p, &p * 1009u32] {
                assert_eq!(
                    test.check(&composite, &mut Unrestricted, &mut rng())
                        .unwrap(),
                    Primality::Composite
                );
            }
        }
    }
    for n in ["318665857834031151167461", "3317044064679887385961981"] {
        assert_eq!(
            PrimalityTest::default()
                .check(&big(n), &mut Unrestricted, &mut rng())
                .unwrap(),
            Primality::Composite
        );
    }
}

#[test]
fn exact_generation_and_nth_boundaries() {
    for (n, p) in [
        (1, 2),
        (100, 541),
        (1_000_000, 15_485_863),
        (1_000_001, 15_485_867),
    ] {
        assert_eq!(nth_prime(n, &mut Unrestricted).unwrap(), p);
    }
    for bits in [2u64, 3, 64, 65, 128, 256, 1024] {
        let p = generate(
            bits.into(),
            GenerateMode::Random,
            PrimalityTest::default(),
            &mut Unrestricted,
            &mut rng(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(p.bits(), bits);
    }
    assert_eq!(
        generate(
            2u8.into(),
            GenerateMode::Previous,
            PrimalityTest::default(),
            &mut Unrestricted,
            &mut rng()
        )
        .unwrap(),
        None
    );
    assert_eq!(
        generate(
            13u8.into(),
            GenerateMode::Next,
            PrimalityTest::default(),
            &mut Unrestricted,
            &mut rng()
        )
        .unwrap(),
        Some(17u8.into())
    );
}

#[test]
fn factorization_matches_independent_trial_division() {
    let mut random = rng();
    for _ in 0..150 {
        let n = random.gen_range(1..1_000_000u64);
        let mut remaining = n;
        let mut expected = std::collections::BTreeMap::new();
        let mut p = 2u64;
        while p <= remaining / p {
            while remaining % p == 0 {
                *expected.entry(BigUint::from(p)).or_insert(0) += 1;
                remaining /= p;
            }
            p += 1;
        }
        if remaining > 1 {
            *expected.entry(remaining.into()).or_insert(0) += 1;
        }
        for method in [FactorMethod::Auto, FactorMethod::Trial, FactorMethod::Rho] {
            assert_eq!(
                factor(n.into(), method, &mut Unrestricted, &mut random).unwrap(),
                expected,
                "{n}/{method:?}"
            );
        }
    }
}

#[test]
fn complete_factor_products_all_algorithms_and_widths() {
    for (method, p, q) in [
        (FactorMethod::Fermat, "1000000007", "1000000103"),
        (
            FactorMethod::Pm1,
            "91974502621",
            "1267650600228229401496703235413",
        ),
        (
            FactorMethod::Pp1,
            "10007",
            "5192296858534827628530496329230221",
        ),
        (
            FactorMethod::Ecm,
            "10007",
            "5192296858534827628530496329230221",
        ),
        (FactorMethod::Rho, "1000000007", "1000000103"),
        (
            FactorMethod::Rho,
            "10007",
            "170141183460469231731687303715884105727",
        ),
        (
            FactorMethod::Rho,
            "10007",
            "1267650600228229401496703235413",
        ),
    ] {
        let n = big(p) * big(q);
        let result = factor(n.clone(), method, &mut Unrestricted, &mut rng()).unwrap();
        assert_eq!(
            result,
            [(big(p), 1), (big(q), 1)].into_iter().collect(),
            "{method:?}"
        );
        assert_eq!(
            result
                .iter()
                .fold(BigUint::one(), |a, (p, e)| a * p.pow(*e)),
            n
        );
    }
    for method in [
        FactorMethod::Auto,
        FactorMethod::Trial,
        FactorMethod::Rho,
        FactorMethod::Fermat,
        FactorMethod::Pm1,
        FactorMethod::Pp1,
        FactorMethod::Ecm,
    ] {
        let p = BigUint::from(1_000_000_007u32);
        assert_eq!(
            factor(p.pow(4), method, &mut Unrestricted, &mut rng()).unwrap(),
            [(p, 4)].into_iter().collect()
        );
    }
}

#[test]
fn reservations_and_inner_cancellation_are_preserved() {
    let n = (BigUint::one() << 127usize) - 1u32;
    for limit in [1, 128 * 1024] {
        let mut ctx = TestContext {
            limit,
            ..Default::default()
        };
        assert!(nth_prime(1_000_000, &mut ctx).is_err());
        assert_eq!(ctx.used.get(), 0);
    }
    for width in [64, 128, 521, 4096] {
        let mut ctx = TestContext {
            cancel_after: 2,
            ..Default::default()
        };
        let number = (BigUint::one() << width) - 1u32;
        let result = crate::rho::attempt(&number, 2u8.into(), 1u8.into(), 65536, &mut ctx);
        assert!(matches!(result, Err(Error::Control(Failure::Cancelled))));
    }
    for method in [
        FactorMethod::Auto,
        FactorMethod::Trial,
        FactorMethod::Rho,
        FactorMethod::Fermat,
        FactorMethod::Pm1,
        FactorMethod::Pp1,
        FactorMethod::Ecm,
    ] {
        let mut ctx = TestContext {
            cancel_after: 20,
            ..Default::default()
        };
        let hard = &n * ((BigUint::one() << 107usize) - 1u32);
        assert!(
            factor(hard, method, &mut ctx, &mut rng()).is_err(),
            "{method:?}"
        );
        assert_eq!(ctx.used.get(), 0);
    }
}

#[test]
fn public_inputs_fail_explicitly() {
    assert!(nth_prime(0, &mut Unrestricted).is_err());
    assert!(
        factor(
            BigUint::zero(),
            FactorMethod::Auto,
            &mut Unrestricted,
            &mut rng()
        )
        .is_err()
    );
    assert!(
        factor(
            BigUint::one() << 4096usize,
            FactorMethod::Auto,
            &mut Unrestricted,
            &mut rng()
        )
        .is_err()
    );
    for rounds in [0, 65, usize::MAX] {
        assert!(
            PrimalityTest {
                algorithm: Algorithm::Mr,
                rounds
            }
            .check(&23u8.into(), &mut Unrestricted, &mut rng())
            .is_err()
        );
    }
    for bits in [0u32, 1, 4097] {
        assert!(
            generate(
                bits.into(),
                GenerateMode::Random,
                PrimalityTest::default(),
                &mut Unrestricted,
                &mut rng()
            )
            .is_err()
        );
    }
}

#[test]
fn independent_sympy_corpus_covers_two_to_4096_bits() {
    for line in include_str!("../tests/fixtures/primality.txt")
        .lines()
        .filter(|s| !s.starts_with('#'))
    {
        let (expected, n) = line.split_once(' ').unwrap();
        let n = big(n);
        for algorithm in [Algorithm::Auto, Algorithm::Bpsw, Algorithm::Mr] {
            let test = PrimalityTest {
                algorithm,
                rounds: 32,
            };
            let result = test.check(&n, &mut Unrestricted, &mut rng()).unwrap();
            assert_eq!(
                result != Primality::Composite,
                expected == "1",
                "{n}/{algorithm:?}"
            );
            if expected == "1" {
                assert_eq!(
                    result,
                    if n.bits() <= 64 {
                        Primality::Proven
                    } else {
                        Primality::Probable
                    }
                );
            }
        }
    }
}

#[test]
fn native_bpsw_matches_seven_base_reference() {
    fn power(mut a: u64, mut e: u64, n: u64) -> u64 {
        let mut result = 1;
        while e != 0 {
            if e & 1 != 0 {
                result = (result as u128 * a as u128 % n as u128) as u64;
            }
            a = (a as u128 * a as u128 % n as u128) as u64;
            e >>= 1;
        }
        result
    }
    fn reference(n: u64) -> bool {
        if n < 2 {
            return false;
        }
        for p in [2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
            if n.is_multiple_of(p) {
                return n == p;
            }
        }
        let twos = (n - 1).trailing_zeros();
        'witness: for a in [2, 325, 9375, 28178, 450775, 9780504, 1795265022] {
            if a % n == 0 {
                continue;
            }
            let mut x = power(a % n, (n - 1) >> twos, n);
            if x == 1 || x == n - 1 {
                continue;
            }
            for _ in 1..twos {
                x = (x as u128 * x as u128 % n as u128) as u64;
                if x == n - 1 {
                    continue 'witness;
                }
            }
            return false;
        }
        true
    }
    let mut random = rng();
    for _ in 0..100_000 {
        let n = random.r#gen::<u64>();
        assert_eq!(is_prime64(n), reference(n), "{n}");
    }
    for center in [1_373_653, 4_759_123_141, u32::MAX as u64, u64::MAX - 1000] {
        for n in center - 100..=center + 100 {
            assert_eq!(is_prime64(n), reference(n), "{n}");
        }
    }
}

#[test]
fn explicit_ecm_strategy_retains_complete_factorization_contract() {
    let n = BigUint::from(53u32 * 59);
    for stage in [EcmStageTwo::Pairing, EcmStageTwo::Polynomial] {
        let mut ctx = TestContext::default();
        let result = factor_with_options(
            n.clone(),
            FactorOptions {
                method: FactorMethod::Ecm,
                ecm_stage_two: stage,
            },
            &mut ctx,
            &mut rng(),
        )
        .unwrap();
        assert_eq!(
            result,
            [(53u32.into(), 1), (59u32.into(), 1)].into_iter().collect()
        );
        assert_eq!(ctx.used.get(), 0);
    }
    let bad = FactorOptions {
        method: FactorMethod::Rho,
        ecm_stage_two: EcmStageTwo::Polynomial,
    };
    assert!(matches!(
        factor_with_options(n, bad, &mut Unrestricted, &mut rng()),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn explicit_rho_completes_balanced_eighty_bit_factors() {
    let p = big("550223813911");
    let q = big("1099511973103");
    let mut ctx = TestContext {
        cancel_after: 500_000,
        ..Default::default()
    };
    let actual = factor(&p * &q, FactorMethod::Rho, &mut ctx, &mut rng()).unwrap();
    assert_eq!(actual, [(p, 1), (q, 1)].into_iter().collect());
    assert_eq!(ctx.used.get(), 0);
}

#[test]
fn automatic_near_factors_use_the_deterministic_probe_before_randomness() {
    struct NoRandom;
    impl rand::RngCore for NoRandom {
        fn next_u32(&mut self) -> u32 {
            panic!("near factors must not require random probes")
        }
        fn next_u64(&mut self) -> u64 {
            panic!("near factors must not require random probes")
        }
        fn fill_bytes(&mut self, _dest: &mut [u8]) {
            panic!("near factors must not require random probes")
        }
        fn try_fill_bytes(&mut self, _dest: &mut [u8]) -> Result<(), rand::Error> {
            panic!("near factors must not require random probes")
        }
    }
    let p = 1_099_511_973_103u64;
    let mut q = p + 2;
    while !is_prime64(q) {
        q += 2;
    }
    let mut ctx = TestContext::default();
    let result = factor(
        BigUint::from(p) * q,
        FactorMethod::Auto,
        &mut ctx,
        &mut NoRandom,
    )
    .unwrap();
    assert_eq!(result, [(p.into(), 1), (q.into(), 1)].into_iter().collect());
    assert_eq!(ctx.used.get(), 0);
}
