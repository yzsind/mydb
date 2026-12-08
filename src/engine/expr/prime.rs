//! SQL adaptation for the independent wodenbase-prime arithmetic crate.
use super::expect_arg_range;
use crate::engine::{cancel::check_cancelled, executor::mem_budget};
use crate::types::{QueryError, Value};
use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};
#[cfg(test)]
use rand::SeedableRng;
use wodenbase_prime::{Algorithm, FactorMethod, GenerateMode, PrimalityTest};

const MAX_BITS: u64 = wodenbase_prime::MAX_BITS;
const MAX_DIGITS: usize = 1234;
// Each factor contributes at most log2(p) digits and one delimiter. The
// maximum is attained by 2^4095: 4095 digits and 4094 commas.
pub(crate) const MAX_FACTOR_TEXT_BYTES: usize = MAX_BITS as usize * 2 - 3;

#[derive(Clone, Copy, Default)]
struct SearchOptions {
    #[cfg(test)]
    seed: Option<u64>,
}
impl SearchOptions {
    fn factor(
        self,
        n: BigUint,
        method: FactorMethod,
        context: &mut SqlContext,
    ) -> Result<std::collections::BTreeMap<BigUint, u32>, wodenbase_prime::Error<QueryError>> {
        #[cfg(test)]
        if let Some(seed) = self.seed {
            return wodenbase_prime::factor(
                n,
                method,
                context,
                &mut rand::rngs::StdRng::seed_from_u64(seed),
            );
        }
        wodenbase_prime::factor(n, method, context, &mut rand::thread_rng())
    }
}

fn invalid(name: &str, reason: &str) -> QueryError {
    crate::error::catalog::ER_WRONG_ARGUMENTS.error(format!("{name}: {reason}"))
}
fn range(name: &str, reason: &str) -> QueryError {
    crate::error::catalog::ER_DATA_OUT_OF_RANGE.error(format!("{name}: {reason}"))
}
pub(crate) fn is_function(name: &str) -> bool {
    matches!(name, "IS_PRIME" | "PRIME" | "PRIME_FACTORS")
}
pub(crate) fn check_arity<T>(name: &str, args: &[T]) -> Result<(), QueryError> {
    let max = match name {
        "IS_PRIME" => 3,
        "PRIME" => 4,
        _ => 2,
    };
    expect_arg_range(name, args, 1, max)
}

// Reserve before parsing and entering numerical code. The base covers bounded 4096-bit
// arithmetic temporaries, the split queue, factor map and string formatting.
// Sieve growth is admitted separately. A SELECT's budget already accounts for
// process memory; standalone expression evaluation uses the governor directly.
struct Workspace {
    query: mem_budget::ScopedCharge,
    standalone: Option<mem_budget::ControlledMemoryCharge>,
    bytes: usize,
}
impl Workspace {
    fn new() -> Result<Self, QueryError> {
        Self::with_bytes(128 * 1024)
    }
    fn with_bytes(bytes: usize) -> Result<Self, QueryError> {
        let standalone = if mem_budget::current_budget().is_none() {
            Some(mem_budget::ControlledMemoryCharge::try_new(
                mem_budget::ControlledMemoryCategory::Executor,
                0,
            )?)
        } else {
            None
        };
        let mut workspace = Self {
            query: mem_budget::ScopedCharge::new(0),
            standalone,
            bytes: 0,
        };
        workspace.grow_to(bytes)?;
        Ok(workspace)
    }
    fn grow_to(&mut self, bytes: usize) -> Result<(), QueryError> {
        let extra = bytes.saturating_sub(self.bytes);
        if let Some(charge) = &mut self.standalone {
            charge.try_grow(extra)?;
        } else {
            self.query.add(extra)?;
        }
        self.bytes = self.bytes.max(bytes);
        Ok(())
    }
}

fn text<'a>(name: &str, value: &'a Value) -> Result<&'a str, QueryError> {
    match value {
        Value::String(s) => Ok(s),
        Value::Bytes(s) => std::str::from_utf8(s)
            .map_err(|_| invalid(name, "expected an ASCII decimal integer or option name")),
        Value::SmallString(s) => std::str::from_utf8(s)
            .map_err(|_| invalid(name, "expected an ASCII decimal integer or option name")),
        _ => Err(invalid(name, "expected a string option")),
    }
}

fn parse_digits(name: &str, input: &str, decimal: bool) -> Result<(bool, BigUint), QueryError> {
    let input = input.trim_matches(|c: char| c.is_ascii_whitespace());
    let (negative, input) = match input.as_bytes().first() {
        Some(b'-') => (true, &input[1..]),
        Some(b'+') => (false, &input[1..]),
        _ => (false, input),
    };
    let integer = if decimal {
        if let Some((integer, fraction)) = input.split_once('.') {
            if fraction.is_empty() || !fraction.bytes().all(|c| c == b'0') {
                return Err(invalid(
                    name,
                    "expected an exact integer, without a fractional part",
                ));
            }
            integer
        } else {
            input
        }
    } else {
        input
    };
    if integer.is_empty() || !integer.bytes().all(|c| c.is_ascii_digit()) {
        return Err(invalid(name, "expected a decimal integer"));
    }
    let digits = integer.trim_start_matches('0');
    if digits.len() > MAX_DIGITS {
        return Err(range(name, "integer exceeds 4096 bits"));
    }
    let magnitude = if digits.is_empty() {
        BigUint::zero()
    } else {
        BigUint::parse_bytes(digits.as_bytes(), 10)
            .ok_or_else(|| invalid(name, "expected a decimal integer"))?
    };
    if magnitude.bits() > MAX_BITS {
        return Err(range(name, "integer exceeds 4096 bits"));
    }
    Ok((negative && !magnitude.is_zero(), magnitude))
}

fn integer(name: &str, value: &Value) -> Result<(bool, BigUint), QueryError> {
    match value {
        Value::Int(n) => Ok((*n < 0, BigUint::from(n.unsigned_abs()))),
        Value::UInt(n) => Ok((false, BigUint::from(*n))),
        Value::Decimal(s) => parse_digits(name, s, true),
        Value::DecimalCompact(..) | Value::Decimal128(..) | Value::DecimalWide(_) => {
            parse_digits(name, &value.to_display_string(), true)
        }
        Value::String(_) | Value::Bytes(_) | Value::SmallString(_) => {
            parse_digits(name, text(name, value)?, false)
        }
        _ => Err(invalid(
            name,
            "expected an exact integer or decimal integer string",
        )),
    }
}

#[derive(Clone, Copy)]
struct Test {
    algorithm: Algorithm,
    rounds: usize,
}
impl Test {
    fn options(name: &str, args: &[Value]) -> Result<Self, QueryError> {
        let algorithm = if let Some(value) = args.first() {
            let option = text(name, value)?;
            if option.eq_ignore_ascii_case("auto") {
                Algorithm::Auto
            } else if option.eq_ignore_ascii_case("bpsw") {
                Algorithm::Bpsw
            } else if option.eq_ignore_ascii_case("mr") {
                Algorithm::Mr
            } else {
                return Err(invalid(name, "algorithm must be auto, bpsw or mr"));
            }
        } else {
            Algorithm::Auto
        };
        let rounds = if let Some(value) = args.get(1) {
            if algorithm == Algorithm::Bpsw {
                return Err(invalid(name, "bpsw does not accept rounds"));
            }
            let (negative, rounds) = integer(name, value)?;
            rounds
                .to_usize()
                .filter(|n| !negative && (1..=64).contains(n))
                .ok_or_else(|| range(name, "rounds must be between 1 and 64"))?
        } else {
            32
        };
        Ok(Self { algorithm, rounds })
    }

    fn core(self) -> PrimalityTest {
        PrimalityTest {
            algorithm: self.algorithm,
            rounds: self.rounds,
        }
    }
}

// The SQL adapter retains its base charge through output construction. The
// first numerical reservation shares that base; nested reservations are fully
// charged, and their growth/drop remains owned by the numerical operation.
struct SqlContext {
    base: Workspace,
    first: bool,
}
struct SqlReservation {
    memory: Workspace,
    included: usize,
}
impl wodenbase_prime::MemoryReservation for SqlReservation {
    type Error = QueryError;
    fn grow_to(&mut self, bytes: usize) -> Result<(), QueryError> {
        self.memory.grow_to(bytes.saturating_sub(self.included))
    }
}
impl wodenbase_prime::Context for SqlContext {
    type Error = QueryError;
    type Memory = SqlReservation;
    fn checkpoint(&mut self) -> Result<(), QueryError> {
        check_cancelled()
    }
    fn reserve(&mut self, bytes: usize) -> Result<Self::Memory, QueryError> {
        let included = if self.first {
            self.first = false;
            128 * 1024
        } else {
            0
        };
        Ok(SqlReservation {
            memory: Workspace::with_bytes(bytes.saturating_sub(included))?,
            included,
        })
    }
}
fn core_error(name: &str, error: wodenbase_prime::Error<QueryError>) -> QueryError {
    match error {
        wodenbase_prime::Error::InvalidInput(reason) => invalid(name, &reason),
        wodenbase_prime::Error::OutOfRange(reason) => range(name, &reason),
        wodenbase_prime::Error::Control(error) => error,
        wodenbase_prime::Error::Annotated(error, detail) => {
            core_error(name, *error).map_message(|message| format!("{message}; {detail}"))
        }
    }
}

pub(crate) fn call(name: &str, args: &[Value]) -> Result<Value, QueryError> {
    call_with_options(name, args, SearchOptions::default())
}

fn call_with_options(
    name: &str,
    args: &[Value],
    options: SearchOptions,
) -> Result<Value, QueryError> {
    check_arity(name, args)?;
    check_cancelled()?;
    if args.iter().any(|arg| matches!(arg, Value::Null)) {
        return Ok(Value::Null);
    }
    let mut context = SqlContext {
        base: Workspace::new()?,
        first: true,
    };
    let (negative, n) = integer(name, &args[0])?;
    match name {
        "IS_PRIME" => {
            let test = Test::options(name, &args[1..])?;
            Ok(Value::Int(if negative {
                0
            } else {
                test.core()
                    .check(&n, &mut context, &mut rand::thread_rng())
                    .map_err(|e| core_error(name, e))? as i64
            }))
        }
        "PRIME" => {
            if negative {
                return Err(range(name, "input must be nonnegative"));
            }
            let mode = args
                .get(1)
                .map(|v| text(name, v))
                .transpose()?
                .unwrap_or("next");
            if mode.eq_ignore_ascii_case("nth") {
                if args.len() > 2 {
                    return Err(invalid(name, "nth does not accept an algorithm or rounds"));
                }
                let n = n.to_usize().filter(|n| *n > 0).ok_or_else(|| {
                    range(
                        name,
                        "nth index must be positive and fit the platform index range",
                    )
                })?;
                return wodenbase_prime::nth_prime(n, &mut context)
                    .map(|n| Value::String(n.to_string()))
                    .map_err(|e| core_error(name, e));
            }
            let test = Test::options(name, args.get(2..).unwrap_or_default())?;
            let mode = if mode.eq_ignore_ascii_case("next") {
                GenerateMode::Next
            } else if mode.eq_ignore_ascii_case("prev") {
                GenerateMode::Previous
            } else if mode.eq_ignore_ascii_case("random") {
                GenerateMode::Random
            } else {
                return Err(invalid(name, "mode must be next, prev, nth or random"));
            };
            wodenbase_prime::generate(n, mode, test.core(), &mut context, &mut rand::thread_rng())
                .map(|n| {
                    n.map(|n| Value::String(n.to_str_radix(10)))
                        .unwrap_or(Value::Null)
                })
                .map_err(|e| core_error(name, e))
        }
        "PRIME_FACTORS" => {
            if negative || n.is_zero() {
                return Err(range(name, "input must be positive"));
            }
            let algorithm = args
                .get(1)
                .map(|v| text(name, v))
                .transpose()?
                .unwrap_or("auto");
            let method = factor_method(algorithm)?;
            let factors = options
                .factor(n, method, &mut context)
                .map_err(|e| core_error(name, e))?;
            let mut terms = Vec::with_capacity(factors.len());
            let mut bytes = 0usize;
            for (prime, exponent) in factors {
                check_cancelled()?;
                let text = prime.to_str_radix(10);
                bytes += (text.len() + 1) * exponent as usize;
                terms.push((text, exponent));
            }
            bytes = bytes.saturating_sub(1);
            if bytes > MAX_FACTOR_TEXT_BYTES {
                return Err(range(name, "factor output exceeds supported string width"));
            }
            context
                .base
                .grow_to(128 * 1024 + terms.len() * 1024 + bytes)?;
            let mut output = String::with_capacity(bytes);
            for (text, exponent) in terms {
                for index in 0..exponent {
                    if index.is_multiple_of(64) {
                        check_cancelled()?;
                    }
                    if !output.is_empty() {
                        output.push(',');
                    }
                    output.push_str(&text);
                }
            }
            check_cancelled()?;
            Ok(Value::String(output))
        }
        _ => Err(invalid(name, "unknown prime function")),
    }
}

fn factor_method(name: &str) -> Result<FactorMethod, QueryError> {
    for (text, method) in [
        ("auto", FactorMethod::Auto),
        ("trial", FactorMethod::Trial),
        ("rho", FactorMethod::Rho),
        ("fermat", FactorMethod::Fermat),
        ("pm1", FactorMethod::Pm1),
        ("pp1", FactorMethod::Pp1),
        ("ecm", FactorMethod::Ecm),
        ("siqs", FactorMethod::Siqs),
        ("gnfs", FactorMethod::Gnfs),
    ] {
        if name.eq_ignore_ascii_case(text) {
            return Ok(method);
        }
    }
    Err(invalid(
        "PRIME_FACTORS",
        "algorithm must be auto, trial, rho, fermat, pm1, pp1, ecm, siqs or gnfs",
    ))
}
#[cfg(test)]
mod tests {
    use super::*;
    use num_traits::One;
    use std::sync::Arc;

    fn s(n: &str) -> Value {
        Value::String(n.into())
    }
    fn run(name: &str, args: &[Value]) -> Value {
        call(name, args).unwrap()
    }

    #[test]
    fn prime_primality_domains_and_algorithms() {
        for (n, expected) in [
            ("-17", 0),
            ("0", 0),
            ("1", 0),
            ("2", 2),
            ("3", 2),
            ("561", 0),
            ("3215031751", 0),
            ("18446744073709551557", 2),
            ("18446744073709551615", 0),
            ("170141183460469231731687303715884105727", 1),
            ("318665857834031151167461", 0),
        ] {
            for algorithm in ["auto", "bpsw", "mr"] {
                assert_eq!(
                    run("IS_PRIME", &[s(n), s(algorithm)]),
                    Value::Int(expected),
                    "{n}/{algorithm}"
                );
            }
        }
        for value in [
            Value::Int(23),
            Value::UInt(23),
            Value::Bytes(b"23".to_vec()),
            Value::SmallString(b"23".iter().copied().collect()),
            Value::Decimal("23.000".into()),
            Value::DecimalCompact(2300, 2),
            Value::Decimal128(23000, 3),
            Value::DecimalWide(Box::new(crate::types::DecimalWide {
                magnitude: 23000.into(),
                scale: 3,
            })),
            s(" +00023 "),
        ] {
            assert_eq!(run("IS_PRIME", &[value]), Value::Int(2));
        }
        let maximum = (BigUint::one() << MAX_BITS) - 1u8;
        assert_eq!(
            run("IS_PRIME", &[s(&maximum.to_str_radix(10))]),
            Value::Int(0)
        );
        assert!(call("IS_PRIME", &[s(&(maximum + 1u8).to_str_radix(10))]).is_err());
    }

    #[test]
    fn prime_generation_boundaries_and_exact_random_width() {
        for (n, mode, expected) in [
            (0, "next", Some("2")),
            (1, "next", Some("2")),
            (2, "next", Some("3")),
            (13, "next", Some("17")),
            (13, "prev", Some("11")),
            (3, "prev", Some("2")),
            (2, "prev", None),
            (0, "prev", None),
            (1, "nth", Some("2")),
            (100, "nth", Some("541")),
            (1_000_000, "nth", Some("15485863")),
            (1_000_001, "nth", Some("15485867")),
        ] {
            assert_eq!(
                run("PRIME", &[Value::Int(n), s(mode)]),
                expected.map(s).unwrap_or(Value::Null)
            );
        }
        for bits in [2, 3, 64, 65, 128, 256] {
            let prime = run("PRIME", &[Value::Int(bits), s("RaNdOm")]);
            let (_, n) = integer("test", &prime).unwrap();
            assert_eq!(n.bits(), bits as u64);
            assert_ne!(run("IS_PRIME", &[prime]), Value::Int(0));
        }
        assert_eq!(
            run("PRIME", &[s("18446744073709551557")]),
            s("18446744073709551629")
        );
        assert!(call(
            "PRIME",
            &[s(&((BigUint::one() << MAX_BITS) - 1u8).to_str_radix(10))]
        )
        .is_err());
    }

    #[test]
    fn prime_factorization_reconstructs_and_orders_all_modes() {
        for algorithm in ["auto", "trial", "rho", "siqs", "gnfs"] {
            for n in [1u64, 2, 12, 360, 8051, 59049] {
                let Value::String(text) = run("PRIME_FACTORS", &[Value::UInt(n), s(algorithm)])
                else {
                    panic!("expected text")
                };
                let mut product = BigUint::one();
                let mut last = BigUint::zero();
                for factor in text.split(',').filter(|s| !s.is_empty()) {
                    let p = factor.parse::<BigUint>().unwrap();
                    assert!(p >= last);
                    assert!(wodenbase_prime::is_prime64(p.to_u64().unwrap()));
                    product *= &p;
                    last = p;
                }
                assert_eq!(product, BigUint::from(n));
            }
        }
        let p = "170141183460469231731687303715884105727";
        let n = p.parse::<BigUint>().unwrap() * 12u8;
        assert_eq!(
            run("PRIME_FACTORS", &[s(&n.to_string())]),
            s(&format!("2,2,3,{p}"))
        );
    }

    #[test]
    fn prime_factor_text_expands_repetitions_and_covers_the_full_output_width() {
        for method in [
            "auto", "trial", "rho", "fermat", "pm1", "pp1", "ecm", "siqs", "gnfs",
        ] {
            assert_eq!(
                run("PRIME_FACTORS", &[Value::Int(2571276), s(method)]),
                s("2,2,3,47,47,97")
            );
        }
        assert_eq!(run("PRIME_FACTORS", &[Value::Int(1)]), s(""));
        assert_eq!(run("PRIME_FACTORS", &[Value::Int(22)]), s("2,11"));
        let n = BigUint::one() << 4095usize;
        let result = run("PRIME_FACTORS", &[s(&n.to_string())]);
        assert_eq!(result, s(&vec!["2"; 4095].join(",")));
        assert_eq!(result.to_display_string().len(), MAX_FACTOR_TEXT_BYTES);
    }

    #[test]
    fn prime_adaptive_auto_handles_different_factor_shapes_at_the_same_width() {
        let near = BigUint::from(1_000_000_007u64) * 1_000_000_103u64;
        let mut far_prime = (near.to_u64().unwrap() / 1009) | 1;
        while !wodenbase_prime::is_prime64(far_prime) {
            far_prime += 2;
        }
        let far = BigUint::from(1009u64) * far_prime;
        assert_eq!(near.bits(), far.bits());
        for (n, p, q) in [
            (near, 1_000_000_007u64, 1_000_000_103u64),
            (far, 1009, far_prime),
        ] {
            let value = call_with_options(
                "PRIME_FACTORS",
                &[s(&n.to_str_radix(10))],
                SearchOptions { seed: Some(42) },
            )
            .unwrap();
            assert_eq!(value.to_display_string(), format!("{p},{q}"));
        }
    }

    #[test]
    fn prime_adaptive_profiles_reconstruct_reduced_cofactors() {
        let p = 1_000_003u64;
        let q = 1_000_033u64;
        for power in [0u32, 64, 512, 2048] {
            let n = (BigUint::one() << power as usize) * p * q;
            for method in ["auto", "rho"] {
                let quota = Arc::new(mem_budget::MemBudget::new(1024 * 1024));
                let value = mem_budget::with_query_budget(quota.clone(), || {
                    call_with_options(
                        "PRIME_FACTORS",
                        &[s(&n.to_str_radix(10)), s(method)],
                        SearchOptions { seed: Some(42) },
                    )
                })
                .unwrap();
                let mut expected = vec!["2".to_owned(); power as usize];
                expected.extend([p.to_string(), q.to_string()]);
                assert_eq!(value.to_display_string(), expected.join(","));
                assert_eq!(quota.used(), 0);
            }
        }
    }

    #[test]
    fn prime_regression_trial_covers_initial_table_gap() {
        for (p, q) in [
            (8167u64, 8171u64),
            (10007, 10009),
            (65521, 65537),
            (65537, 65539),
        ] {
            let quota = Arc::new(mem_budget::MemBudget::new(4 * 1024 * 1024));
            let value = mem_budget::with_query_budget(quota.clone(), || {
                call("PRIME_FACTORS", &[Value::UInt(p * q), s("trial")])
            })
            .unwrap();
            assert_eq!(value.to_display_string(), format!("{p},{q}"));
            assert_eq!(quota.used(), 0);
        }
    }

    #[test]
    fn prime_withdrawn_algorithms_are_rejected_even_for_trivial_inputs() {
        for name in ["gmp-ecm", "gmp-pm1", "nfs"] {
            for n in ["1", "12", "23"] {
                assert_eq!(
                    call("PRIME_FACTORS", &[s(n), s(name)]).unwrap_err().code(),
                    1210
                );
            }
        }
    }

    #[test]
    fn prime_light_factor_methods_return_complete_products_and_release_memory() {
        for (method, p, q) in [
            ("fermat", "1000000007", "1000000103"),
            ("pm1", "91974502621", "1267650600228229401496703235413"),
            ("pp1", "10007", "5192296858534827628530496329230221"),
            ("ecm", "10007", "5192296858534827628530496329230221"),
        ] {
            let n = p.parse::<BigUint>().unwrap() * q.parse::<BigUint>().unwrap();
            let quota = Arc::new(mem_budget::MemBudget::new(1024 * 1024));
            let value = mem_budget::with_query_budget(quota.clone(), || {
                call_with_options(
                    "PRIME_FACTORS",
                    &[s(&n.to_str_radix(10)), s(method)],
                    SearchOptions { seed: Some(42) },
                )
            })
            .unwrap();
            assert_eq!(value.to_display_string(), format!("{p},{q}"));
            assert_eq!(quota.used(), 0);
        }
    }

    #[test]
    fn prime_ecm_deadline_on_reported_input_releases_memory() {
        let quota = Arc::new(mem_budget::MemBudget::new(4 * 1024 * 1024));
        let _deadline =
            crate::engine::cancel::install_statement_deadline(std::time::Duration::from_millis(50));
        let error = mem_budget::with_query_budget(quota.clone(), || {
            call_with_options(
                "PRIME_FACTORS",
                &[
                    s("7656029858654462593606148692624046289469567004069"),
                    s("ecm"),
                ],
                SearchOptions { seed: Some(42) },
            )
        })
        .unwrap_err();
        assert_eq!(error.code(), 3024, "{error}");
        assert_eq!(quota.used(), 0);
    }

    #[test]
    fn prime_fermat_continues_past_the_former_candidate_limit() {
        let value = call("PRIME_FACTORS", &[Value::UInt(1009 * 100003), s("fermat")]).unwrap();
        assert_eq!(value.to_display_string(), "1009,100003");
    }

    #[test]
    fn prime_rho_repeated_interruptible_attempts_return_complete_factors() {
        let n = BigUint::from(1_000_000_007u32) * 1_000_000_103u32;
        let value = call_with_options(
            "PRIME_FACTORS",
            &[s(&n.to_str_radix(10)), s("rho")],
            SearchOptions { seed: Some(42) },
        )
        .unwrap();
        assert_eq!(value.to_display_string(), "1000000007,1000000103");
    }

    #[test]
    fn prime_square_preprocessing_preserves_multiplicity() {
        let n = BigUint::from(1_000_000_007u32).pow(4);
        for method in ["auto", "trial", "rho", "fermat", "pm1", "pp1", "ecm"] {
            let value = call("PRIME_FACTORS", &[s(&n.to_str_radix(10)), s(method)]).unwrap();
            assert_eq!(
                value.to_display_string(),
                "1000000007,1000000007,1000000007,1000000007"
            );
        }
    }

    #[test]
    fn prime_auto_and_trial_reclassify_cofactors_after_small_factor_removal() {
        let p = BigUint::parse_bytes(b"170141183460469231731687303715884105727", 10).unwrap();
        for power in [2u32, 4, 8] {
            let n = p.pow(power) * 3u32;
            for method in ["auto", "trial"] {
                let value = call("PRIME_FACTORS", &[s(&n.to_str_radix(10)), s(method)]).unwrap();
                assert_eq!(
                    value.to_display_string(),
                    format!("3,{}", vec![p.to_string(); power as usize].join(","))
                );
            }
        }
    }

    #[test]
    fn prime_rho_inner_deadline_releases_query_memory() {
        let quota = Arc::new(mem_budget::MemBudget::new(256 * 1024));
        let _deadline =
            crate::engine::cancel::install_statement_deadline(std::time::Duration::from_millis(5));
        let error = mem_budget::with_query_budget(quota.clone(), || {
            let n = ((BigUint::one() << 127usize) - 1u32) * ((BigUint::one() << 107usize) - 1u32);
            call_with_options(
                "PRIME_FACTORS",
                &[s(&n.to_str_radix(10)), s("rho")],
                SearchOptions { seed: Some(42) },
            )
        })
        .unwrap_err();
        assert_eq!(error.code(), 3024);
        assert_eq!(quota.used(), 0);
    }

    #[test]
    fn prime_invalid_arguments_and_nulls_are_explicit() {
        for name in ["IS_PRIME", "PRIME", "PRIME_FACTORS"] {
            assert_eq!(run(name, &[Value::Null]), Value::Null);
            assert_eq!(run(name, &[Value::Int(2), Value::Null]), Value::Null);
            assert_eq!(call(name, &[]).unwrap_err().code(), 1582);
            for value in [
                s(""),
                s("12x"),
                s("1.0"),
                s("1e3"),
                s("++2"),
                s("１２"),
                Value::Double(2.0),
                Value::Float(2.0),
                Value::DecimalCompact(21, 1),
                Value::Bytes(vec![255]),
            ] {
                assert!(call(name, &[value]).is_err(), "{name}");
            }
        }
        for (name, args) in [
            ("IS_PRIME", vec![s("23"), s("no")]),
            ("IS_PRIME", vec![s("23"), s("bpsw"), Value::Int(32)]),
            ("IS_PRIME", vec![s("23"), s("mr"), Value::Int(0)]),
            ("IS_PRIME", vec![s("23"), s("mr"), Value::Int(65)]),
            ("PRIME", vec![s("-1")]),
            ("PRIME", vec![s("1"), s("random")]),
            ("PRIME", vec![s("4097"), s("random")]),
            ("PRIME", vec![s("0"), s("nth")]),
            ("PRIME", vec![s("1"), s("nth"), s("auto")]),
            ("PRIME", vec![s("1"), s("bad")]),
            ("PRIME_FACTORS", vec![s("0")]),
            ("PRIME_FACTORS", vec![s("-1")]),
            ("PRIME_FACTORS", vec![s("12"), s("bpsw")]),
        ] {
            assert!(call(name, &args).is_err(), "{name}/{args:?}");
        }
    }

    #[test]
    fn prime_memory_limits_are_released() {
        let budget = Arc::new(mem_budget::MemBudget::new(256 * 1024));
        for name in ["IS_PRIME", "PRIME", "PRIME_FACTORS"] {
            let quota = Arc::new(mem_budget::MemBudget::new(1));
            assert!(
                mem_budget::with_query_budget(quota.clone(), || call(name, &[s("23")])).is_err()
            );
            assert_eq!(quota.used(), 0);
        }
        for limit in [1, 256 * 1024] {
            let budget = Arc::new(mem_budget::MemBudget::new(limit));
            let result = mem_budget::with_query_budget(budget.clone(), || {
                call("PRIME", &[s("1000000"), s("nth")])
            });
            assert!(result.is_err());
            assert_eq!(budget.used(), 0);
        }
        let value =
            mem_budget::with_query_budget(budget.clone(), || call("PRIME_FACTORS", &[s("360")]));
        assert!(value.is_ok());
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn prime_respects_query_cancellation_and_deadline() {
        let token = crate::engine::cancel::QueryCancelToken::noop();
        token.cancel_local();
        {
            let _scope = crate::engine::cancel::enter(token);
            for name in ["IS_PRIME", "PRIME", "PRIME_FACTORS"] {
                assert_eq!(call(name, &[s("23")]).unwrap_err().code(), 1317);
            }
        }
        {
            let _deadline = crate::engine::cancel::install_statement_deadline(
                std::time::Duration::from_nanos(1),
            );
            assert_eq!(
                call("PRIME", &[s("1000000"), s("nth")]).unwrap_err().code(),
                3024
            );
        }
        assert_eq!(run("IS_PRIME", &[s("23")]), Value::Int(2));
    }

    #[test]
    fn prime_native_sieves_preserve_query_deadlines_and_memory_errors() {
        let n = ((BigUint::one() << 127usize) - 1u32) * ((BigUint::one() << 107usize) - 1u32);
        for method in ["siqs", "gnfs"] {
            let quota = Arc::new(mem_budget::MemBudget::new(512 * 1024 * 1024));
            {
                let _deadline = crate::engine::cancel::install_statement_deadline(
                    std::time::Duration::from_millis(5),
                );
                let error = mem_budget::with_query_budget(quota.clone(), || {
                    call("PRIME_FACTORS", &[s(&n.to_str_radix(10)), s(method)])
                })
                .unwrap_err();
                assert_eq!(error.code(), 3024, "{method}: {error}");
            }
            assert_eq!(quota.used(), 0);
            let limited = Arc::new(mem_budget::MemBudget::new(1024 * 1024));
            assert!(mem_budget::with_query_budget(limited.clone(), || call(
                "PRIME_FACTORS",
                &[s(&n.to_str_radix(10)), s(method)]
            ))
            .is_err());
            assert_eq!(limited.used(), 0);
        }
    }
}
