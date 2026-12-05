//! Bounded prime arithmetic shared by interpreted and compiled expressions.
mod factor_methods;
use super::expect_arg_range;
use crate::engine::json;
use crate::engine::{cancel::check_cancelled, executor::mem_budget};
use crate::types::{QueryError, Value};
use num_bigint::{BigUint, RandBigInt};
use num_prime::{buffer::NaiveBuffer, PrimalityUtils, PrimeBuffer};
use num_traits::{One, ToPrimitive, Zero};
use rand::SeedableRng;
use std::collections::BTreeMap;

const MAX_BITS: u64 = 4096;
const MAX_DIGITS: usize = 1234;
const MAX_NTH: u64 = 1_000_000;
const SIEVE_CHUNK: u64 = 1_048_576;

#[derive(Clone, Copy)]
struct Limits {
    candidates: usize,
    trial_steps: usize,
    rho_steps: usize,
    rho_attempts: usize,
    factor_work: usize,
    #[cfg(test)]
    seed: Option<u64>,
}
const LIMITS: Limits = Limits {
    candidates: 65_536,
    trial_steps: 1_048_576,
    rho_steps: 1_048_576,
    rho_attempts: 256,
    factor_work: 64 * 1024 * 1024,
    #[cfg(test)]
    seed: None,
};

impl Limits {
    fn factor_seed(self) -> u64 {
        #[cfg(test)]
        if let Some(seed) = self.seed {
            return seed;
        }
        rand::random()
    }
}

fn invalid(name: &str, reason: &str) -> QueryError {
    crate::error::catalog::ER_WRONG_ARGUMENTS.error(format!("{name}: {reason}"))
}
fn range(name: &str, reason: &str) -> QueryError {
    crate::error::catalog::ER_DATA_OUT_OF_RANGE.error(format!("{name}: {reason}"))
}
fn exhausted(name: &str) -> QueryError {
    crate::error::catalog::ER_UNKNOWN_ERROR.error(format!(
        "{name}: work limit exceeded; no complete result is available"
    ))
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

// Reserve before entering third-party code. The base covers bounded 4096-bit
// arithmetic temporaries, the split queue, factor map and JSON construction.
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Algorithm {
    Auto,
    Bpsw,
    Mr,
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

    fn check(self, n: &BigUint) -> Result<i64, QueryError> {
        check_cancelled()?;
        if let Some(n) = n.to_u64() {
            return Ok(if num_prime::nt_funcs::is_prime64(n) {
                2
            } else {
                0
            });
        }
        if !n.bit(0) {
            return Ok(0);
        }
        for p in [3u32, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37] {
            if (n % p).is_zero() {
                return Ok(0);
            }
        }
        if self.algorithm != Algorithm::Mr {
            if !n.is_sprp(BigUint::from(2u8)) {
                return Ok(0);
            }
            check_cancelled()?;
            if !n.is_slprp(None, None) {
                return Ok(0);
            }
            check_cancelled()?;
        }
        if self.algorithm != Algorithm::Bpsw {
            let mut rng = rand::thread_rng();
            let lower = BigUint::from(2u8);
            let upper = n - 1u8;
            for _ in 0..self.rounds {
                check_cancelled()?;
                // Sample the entire witness domain, not only u64 bases.
                let witness = rng.gen_biguint_range(&lower, &upper);
                if !n.is_sprp(witness) {
                    return Ok(0);
                }
            }
        }
        check_cancelled()?;
        Ok(1)
    }
}

pub(crate) fn call(name: &str, args: &[Value]) -> Result<Value, QueryError> {
    call_with_limits(name, args, LIMITS)
}

fn call_with_limits(name: &str, args: &[Value], limits: Limits) -> Result<Value, QueryError> {
    check_arity(name, args)?;
    check_cancelled()?;
    if args.iter().any(|arg| matches!(arg, Value::Null)) {
        return Ok(Value::Null);
    }
    let mut workspace = Workspace::new()?;
    let (negative, n) = integer(name, &args[0])?;
    match name {
        "IS_PRIME" => {
            let test = Test::options(name, &args[1..])?;
            Ok(Value::Int(if negative { 0 } else { test.check(&n)? }))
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
                let n = n
                    .to_u64()
                    .filter(|n| (1..=MAX_NTH).contains(n))
                    .ok_or_else(|| range(name, "nth index must be between 1 and 1000000"))?;
                return nth_prime(n, &mut workspace).map(|n| Value::String(n.to_string()));
            }
            let test = Test::options(name, args.get(2..).unwrap_or_default())?;
            generate(n, mode, test, limits)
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
            factor(n, algorithm, limits, &mut workspace)
        }
        _ => Err(invalid(name, "unknown prime function")),
    }
}

fn generate(mut n: BigUint, mode: &str, test: Test, limits: Limits) -> Result<Value, QueryError> {
    let name = "PRIME";
    let random = mode.eq_ignore_ascii_case("random");
    let previous = mode.eq_ignore_ascii_case("prev");
    if !random && !previous && !mode.eq_ignore_ascii_case("next") {
        return Err(invalid(name, "mode must be next, prev, nth or random"));
    }
    let bits = if random {
        n.to_u64()
            .filter(|n| (2..=MAX_BITS).contains(n))
            .ok_or_else(|| range(name, "random bit count must be between 2 and 4096"))?
    } else {
        0
    };
    let two = BigUint::from(2u8);
    if previous && n <= two {
        return Ok(Value::Null);
    }
    if !random {
        if previous {
            n -= 1u8;
        } else {
            n += 1u8;
        }
        if n < two {
            n = two.clone();
        }
        if n > two && !n.bit(0) {
            if previous {
                n -= 1u8;
            } else {
                n += 1u8;
            }
        }
    }
    let mut rng = rand::thread_rng();
    for _ in 0..limits.candidates {
        check_cancelled()?;
        if random {
            n = rng.gen_biguint(bits);
            n.set_bit(bits - 1, true);
            if bits > 2 {
                n.set_bit(0, true);
            }
        }
        if n.bits() > MAX_BITS {
            return Err(range(name, "generated integer exceeds 4096 bits"));
        }
        if test.check(&n)? != 0 {
            return Ok(Value::String(n.to_str_radix(10)));
        }
        if !random {
            if previous {
                if n <= BigUint::from(3u8) {
                    n = two.clone();
                } else {
                    n -= 2u8;
                }
            } else {
                n += 2u8;
            }
        }
    }
    Err(exhausted(name))
}

fn nth_prime(n: u64, workspace: &mut Workspace) -> Result<u64, QueryError> {
    let mut buffer = NaiveBuffer::new();
    let mut limit = 0;
    loop {
        check_cancelled()?;
        if let Some(prime) = buffer.iter().nth(n as usize - 1) {
            return Ok(*prime);
        }
        limit += SIEVE_CHUNK;
        // At these limits pi(x) < x/8. Allow doubling of Vec capacity,
        // the initial table, the bounded sieve and arithmetic workspace.
        workspace.grow_to((limit as usize / 8 + 8192) * 16 + 256 * 1024)?;
        buffer.reserve(limit);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FactorMethod {
    Auto,
    Trial,
    Rho,
    Fermat,
    Pm1,
    Pp1,
    Ecm,
}
impl FactorMethod {
    fn parse(name: &str) -> Result<Self, QueryError> {
        for (text, method) in [
            ("auto", Self::Auto),
            ("trial", Self::Trial),
            ("rho", Self::Rho),
            ("fermat", Self::Fermat),
            ("pm1", Self::Pm1),
            ("pp1", Self::Pp1),
            ("ecm", Self::Ecm),
        ] {
            if name.eq_ignore_ascii_case(text) {
                return Ok(method);
            }
        }
        Err(invalid(
            "PRIME_FACTORS",
            "algorithm must be auto, trial, rho, fermat, pm1, pp1 or ecm",
        ))
    }
}

struct FactorBudget {
    limits: Limits,
    weight: usize,
    used: usize,
}
impl FactorBudget {
    fn work(&mut self, units: usize) -> Result<(), QueryError> {
        let cost = units.saturating_mul(self.weight);
        if self.limits.factor_work < cost {
            return Err(exhausted("PRIME_FACTORS"));
        }
        self.limits.factor_work -= cost;
        let previous = self.used;
        self.used = self.used.saturating_add(cost);
        if units == 0 || previous / 256 != self.used / 256 {
            check_cancelled()?;
        }
        Ok(())
    }
    fn trial(&mut self) -> Result<(), QueryError> {
        self.work(1)?;
        if self.limits.trial_steps == 0 {
            return Err(exhausted("PRIME_FACTORS"));
        }
        self.limits.trial_steps -= 1;
        Ok(())
    }
    fn primality(&mut self, test: Test, n: &BigUint) -> Result<i64, QueryError> {
        self.work(if n.to_u64().is_some() {
            1
        } else {
            32 * n.bits() as usize
        })?;
        test.check(n)
    }
    fn rho(&mut self, n: &BigUint, short: bool) -> Result<Option<BigUint>, QueryError> {
        check_cancelled()?;
        let mut rng = rand::rngs::StdRng::seed_from_u64(self.limits.factor_seed());
        let one = BigUint::one();
        // The library exposes bounded attempts, not a resumable state. Allow
        // longer native-word attempts and shorten larger BigUint calls so
        // cancellation is checked between bounded library operations.
        let batch = (131_072 / self.weight).max(256);
        let mut allowance = if short {
            self.limits
                .rho_steps
                .min(self.limits.factor_work / self.weight / 4)
        } else {
            self.limits.rho_steps
        };
        while self.limits.rho_attempts > 0 && self.limits.rho_steps > 0 {
            check_cancelled()?;
            let iterations = batch
                .min(self.limits.rho_steps)
                .min(allowance)
                .min(self.limits.factor_work / self.weight);
            if iterations == 0 {
                break;
            }
            self.limits.rho_attempts -= 1;
            let start = rng.gen_biguint_range(&one, n);
            let offset = rng.gen_biguint_range(&one, n);
            let (divisor, used) = if let Some(number) = n.to_u64() {
                let (factor, used) = num_prime::factor::pollard_rho(
                    &number,
                    start.to_u64().unwrap(),
                    offset.to_u64().unwrap(),
                    iterations,
                );
                (factor.map(BigUint::from), used)
            } else if let Some(number) = n.to_u128() {
                let (factor, used) = num_prime::factor::pollard_rho(
                    &number,
                    start.to_u128().unwrap(),
                    offset.to_u128().unwrap(),
                    iterations,
                );
                (factor.map(BigUint::from), used)
            } else {
                num_prime::factor::pollard_rho(n, start, offset, iterations)
            };
            self.limits.rho_steps -= used;
            allowance -= used;
            self.work(used)?;
            check_cancelled()?;
            if let Some(d) = divisor {
                if d <= one || &d >= n || !(n % &d).is_zero() {
                    return Err(invalid(
                        "PRIME_FACTORS",
                        "factor search returned an invalid divisor",
                    ));
                }
                return Ok(Some(d));
            }
        }
        Ok(None)
    }
}

fn remove_factor(
    n: &mut BigUint,
    p: u64,
    multiplicity: u32,
    factors: &mut BTreeMap<BigUint, u32>,
    budget: &mut FactorBudget,
) -> Result<bool, QueryError> {
    let mut removed = false;
    loop {
        budget.trial()?;
        if !(&*n % p).is_zero() {
            break;
        }
        *n /= p;
        removed = true;
        *factors.entry(BigUint::from(p)).or_default() += multiplicity;
        if n.is_one() {
            break;
        }
    }
    Ok(removed)
}

fn factor(
    n: BigUint,
    algorithm: &str,
    limits: Limits,
    workspace: &mut Workspace,
) -> Result<Value, QueryError> {
    let method = FactorMethod::parse(algorithm)?;
    let test = Test {
        algorithm: Algorithm::Auto,
        rounds: 32,
    };
    let mut budget = FactorBudget {
        limits,
        weight: n.bits().div_ceil(64).max(1) as usize,
        used: 0,
    };
    let mut factors = BTreeMap::new();
    let mut todo = vec![(n.clone(), 1u32)];
    while let Some((mut remaining, multiplicity)) = todo.pop() {
        check_cancelled()?;
        if remaining.is_one() {
            continue;
        }
        budget.work(remaining.bits() as usize)?;
        let root = remaining.sqrt();
        if &root * &root == remaining {
            todo.push((root, multiplicity * 2));
            continue;
        }
        if budget.primality(test, &remaining)? != 0 {
            *factors.entry(remaining).or_default() += multiplicity;
            continue;
        }
        let removed = remove_factor(&mut remaining, 2, multiplicity, &mut factors, &mut budget)?;
        if removed {
            todo.push((remaining, multiplicity));
            continue;
        }
        if matches!(method, FactorMethod::Auto | FactorMethod::Trial) {
            let mut buffer = NaiveBuffer::new();
            let mut limit = 65_536u64;
            let mut last = 2;
            let mut changed = false;
            'division: loop {
                check_cancelled()?;
                if limit > 65_536 {
                    workspace.grow_to((limit as usize / 8 + 8192) * 16 + 256 * 1024)?;
                    buffer.reserve(limit);
                }
                for &p in buffer.iter().filter(|&&p| p > last) {
                    budget.work(1)?;
                    if remaining.is_one() || BigUint::from(p).pow(2) > remaining {
                        break 'division;
                    }
                    if remove_factor(&mut remaining, p, multiplicity, &mut factors, &mut budget)? {
                        // Reclassify a changed cofactor before spending more trial
                        // work: it may now be a prime or an exact square.
                        changed = true;
                        break 'division;
                    }
                }
                if method == FactorMethod::Auto {
                    break;
                }
                last = limit - 1;
                limit += SIEVE_CHUNK;
            }
            if changed {
                todo.push((remaining, multiplicity));
                continue;
            }
            if method == FactorMethod::Trial {
                return Err(exhausted("PRIME_FACTORS"));
            }
        }
        let mut divisor = None;
        let methods: &[FactorMethod] = if method == FactorMethod::Auto {
            &[
                FactorMethod::Fermat,
                FactorMethod::Rho,
                FactorMethod::Pm1,
                FactorMethod::Pp1,
                FactorMethod::Ecm,
            ]
        } else {
            std::slice::from_ref(&method)
        };
        for &candidate in methods {
            let found = if candidate == FactorMethod::Rho {
                budget.rho(&remaining, method == FactorMethod::Auto)?
            } else {
                factor_methods::find(
                    &remaining,
                    candidate,
                    method == FactorMethod::Auto,
                    &mut budget,
                )?
            };
            if let Some(d) = found {
                if d <= BigUint::one() || d >= remaining || !(&remaining % &d).is_zero() {
                    return Err(invalid(
                        "PRIME_FACTORS",
                        "factor search returned an invalid divisor",
                    ));
                }
                divisor = Some(d);
                break;
            }
        }
        let divisor = divisor.ok_or_else(|| {
            if method == FactorMethod::Ecm {
                factor_methods::ecm_search_exhausted()
            } else {
                exhausted("PRIME_FACTORS")
            }
        })?;
        todo.push((&remaining / &divisor, multiplicity));
        todo.push((divisor, multiplicity));
    }
    check_cancelled()?;
    // Verify the complete product without materializing powers or trusting a backend.
    let mut remaining = n;
    for (prime, exponent) in &factors {
        for _ in 0..*exponent {
            budget.work(1)?;
            if !(&remaining % prime).is_zero() {
                return Err(invalid("PRIME_FACTORS", "factor product mismatch"));
            }
            remaining /= prime;
        }
    }
    if !remaining.is_one() {
        return Err(invalid("PRIME_FACTORS", "incomplete factor product"));
    }
    workspace.grow_to(128 * 1024 + factors.len() * 1024 + MAX_DIGITS * 4)?;
    let result = factors.into_iter().map(|(prime, exponent)| {
        serde_json::json!({"prime": prime.to_str_radix(10), "exponent": exponent})
    }).collect::<Vec<_>>();
    check_cancelled()?;
    Ok(Value::Json(json::from_serde(&serde_json::Value::Array(
        result,
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;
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
        for algorithm in ["auto", "trial", "rho"] {
            for n in [1u64, 2, 12, 360, 8051, 59049] {
                let value = run("PRIME_FACTORS", &[Value::UInt(n), s(algorithm)]);
                let factors: serde_json::Value =
                    serde_json::from_str(&value.to_display_string()).unwrap();
                let mut product = BigUint::one();
                let mut last = BigUint::zero();
                for factor in factors.as_array().unwrap() {
                    let p = BigUint::parse_bytes(factor["prime"].as_str().unwrap().as_bytes(), 10)
                        .unwrap();
                    let exponent = factor["exponent"].as_u64().unwrap();
                    assert!(p > last);
                    assert!(num_prime::nt_funcs::is_prime64(p.to_u64().unwrap()));
                    assert!(exponent > 0);
                    product *= p.pow(exponent as u32);
                    last = p;
                }
                assert_eq!(product, BigUint::from(n));
            }
        }
        let p = "170141183460469231731687303715884105727";
        let n = BigUint::parse_bytes(p.as_bytes(), 10).unwrap() * 12u8;
        let value = run("PRIME_FACTORS", &[s(&n.to_str_radix(10))]);
        let factors: serde_json::Value = serde_json::from_str(&value.to_display_string()).unwrap();
        assert_eq!(
            factors,
            serde_json::json!([
                {"prime":"2","exponent":2}, {"prime":"3","exponent":1}, {"prime":p,"exponent":1},
            ])
        );
    }

    #[test]
    fn prime_withdrawn_algorithms_are_rejected_even_for_trivial_inputs() {
        for name in ["siqs", "gnfs", "gmp-ecm", "nfs"] {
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
                call_with_limits(
                    "PRIME_FACTORS",
                    &[s(&n.to_str_radix(10)), s(method)],
                    Limits {
                        seed: Some(42),
                        ..LIMITS
                    },
                )
            })
            .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&value.to_display_string()).unwrap(),
                serde_json::json!([{"prime":p,"exponent":1},{"prime":q,"exponent":1}])
            );
            assert_eq!(quota.used(), 0);
            let error = mem_budget::with_query_budget(quota.clone(), || {
                call_with_limits(
                    "PRIME_FACTORS",
                    &[s(&n.to_str_radix(10)), s(method)],
                    Limits {
                        factor_work: 1,
                        seed: Some(42),
                        ..LIMITS
                    },
                )
            })
            .unwrap_err();
            assert!(error.to_string().contains("work limit exceeded"));
            assert_eq!(quota.used(), 0);
        }
    }

    #[test]
    fn prime_ecm_distinguishes_search_limits_from_total_work_on_reported_input() {
        let n =
            BigUint::parse_bytes(b"7656029858654462593606148692624046289469567004069", 10).unwrap();
        let mut budget = FactorBudget {
            limits: Limits {
                seed: Some(42),
                ..LIMITS
            },
            weight: n.bits().div_ceil(64) as usize,
            used: 0,
        };
        let result = factor_methods::find(&n, FactorMethod::Ecm, false, &mut budget).unwrap();
        assert!(result.is_none());
        assert!(budget.limits.factor_work > 0);
        eprintln!(
            "ECM exhausted its curve profile: work_used={}, work_remaining={}",
            budget.used, budget.limits.factor_work
        );
        let error = call_with_limits(
            "PRIME_FACTORS",
            &[s(&n.to_str_radix(10)), s("ecm")],
            Limits {
                seed: Some(42),
                ..LIMITS
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("ECM search limits"), "{error}");
        assert!(error.to_string().contains("B1=2000, B2=100000, curves=8"));
    }

    #[test]
    fn prime_rho_admits_a_long_bounded_library_attempt() {
        let n = BigUint::from(1_000_000_007u32) * 1_000_000_103u32;
        let value = call_with_limits(
            "PRIME_FACTORS",
            &[s(&n.to_str_radix(10)), s("rho")],
            Limits {
                rho_steps: 131_072,
                rho_attempts: 1,
                seed: Some(42),
                ..LIMITS
            },
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&value.to_display_string()).unwrap(),
            serde_json::json!([{"prime":"1000000007","exponent":1},{"prime":"1000000103","exponent":1}])
        );
    }

    #[test]
    fn prime_square_preprocessing_preserves_multiplicity_and_shared_work() {
        let n = BigUint::from(1_000_000_007u32).pow(4);
        for method in ["auto", "trial", "rho", "fermat", "pm1", "pp1", "ecm"] {
            let args = [s(&n.to_str_radix(10)), s(method)];
            let limits = Limits {
                trial_steps: 0,
                rho_steps: 0,
                rho_attempts: 0,
                ..LIMITS
            };
            let value = call_with_limits("PRIME_FACTORS", &args, limits).unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&value.to_display_string()).unwrap(),
                serde_json::json!([{"prime":"1000000007","exponent":4}])
            );
            // A fresh quota for each square root would incorrectly succeed.
            assert!(call_with_limits(
                "PRIME_FACTORS",
                &args,
                Limits {
                    factor_work: 350,
                    ..limits
                }
            )
            .is_err());
        }
    }

    #[test]
    fn prime_auto_and_trial_reclassify_cofactors_after_small_factor_removal() {
        let p = BigUint::parse_bytes(b"170141183460469231731687303715884105727", 10).unwrap();
        for power in [2u32, 4, 8] {
            let n = p.pow(power) * 3u32;
            for method in ["auto", "trial"] {
                let value = call_with_limits(
                    "PRIME_FACTORS",
                    &[s(&n.to_str_radix(10)), s(method)],
                    Limits {
                        trial_steps: 16,
                        rho_steps: 0,
                        rho_attempts: 0,
                        ..LIMITS
                    },
                )
                .unwrap();
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&value.to_display_string()).unwrap(),
                    serde_json::json!([{"prime":"3","exponent":1},{"prime":p.to_str_radix(10),"exponent":power}])
                );
            }
        }
    }

    #[test]
    fn prime_rho_inner_work_failure_releases_query_memory() {
        let budget = Arc::new(mem_budget::MemBudget::new(256 * 1024));
        let error = mem_budget::with_query_budget(budget.clone(), || {
            call_with_limits(
                "PRIME_FACTORS",
                &[s("1000000110000000721"), s("rho")],
                Limits {
                    factor_work: 2_000,
                    seed: Some(42),
                    ..LIMITS
                },
            )
        })
        .unwrap_err();
        assert!(error.to_string().contains("work limit exceeded"));
        assert_eq!(budget.used(), 0);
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
            ("PRIME", vec![s("1000001"), s("nth")]),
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
    fn prime_work_limits_and_memory_are_released() {
        let budget = Arc::new(mem_budget::MemBudget::new(256 * 1024));
        for (name, args, limits) in [
            (
                "PRIME",
                vec![s("2")],
                Limits {
                    candidates: 0,
                    ..LIMITS
                },
            ),
            (
                "PRIME_FACTORS",
                vec![s("15")],
                Limits {
                    trial_steps: 0,
                    ..LIMITS
                },
            ),
            (
                "PRIME_FACTORS",
                vec![s("8051"), s("rho")],
                Limits {
                    rho_steps: 0,
                    ..LIMITS
                },
            ),
            (
                "PRIME_FACTORS",
                vec![s("8051"), s("rho")],
                Limits {
                    rho_attempts: 0,
                    ..LIMITS
                },
            ),
        ] {
            let error = mem_budget::with_query_budget(budget.clone(), || {
                call_with_limits(name, &args, limits)
            })
            .unwrap_err();
            assert!(
                error.to_string().contains("work limit exceeded"),
                "{name}/{args:?}: {error}"
            );
            assert_eq!(budget.used(), 0);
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
}
