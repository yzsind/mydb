use crate::{
    Context, Error, MemoryReservation, Primality, PrimalityTest, check_width, invalid, range,
};
use crate::{
    factor_methods,
    profile::FactorProfile,
    sieve::{PrimeTable, workspace_bytes},
};
use num_bigint::{BigUint, RandBigInt};
use num_traits::{One, ToPrimitive, Zero};
use rand::Rng;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FactorMethod {
    Auto,
    Trial,
    Rho,
    Fermat,
    Pm1,
    Pp1,
    Ecm,
    Siqs,
    Gnfs,
}

pub(crate) struct FactorControl<'a, C: Context, R: Rng> {
    pub context: &'a mut C,
    pub rng: R,
    pub(crate) weight: usize,
    pub(crate) pending: usize,
}
impl<C: Context, R: Rng> FactorControl<'_, C, R> {
    pub(crate) fn checkpoint(&mut self, units: usize) -> Result<(), Error<C::Error>> {
        self.pending = self
            .pending
            .saturating_add(units.saturating_mul(self.weight));
        if units == 0 || self.pending >= 256 {
            self.pending = 0;
            self.context.checkpoint().map_err(Error::Control)?;
        }
        Ok(())
    }
    fn trial(&mut self) -> Result<(), Error<C::Error>> {
        self.checkpoint(1)
    }
    fn primality(
        &mut self,
        test: PrimalityTest,
        n: &BigUint,
    ) -> Result<Primality, Error<C::Error>> {
        self.checkpoint(if n.to_u64().is_some() {
            1
        } else {
            32 * n.bits() as usize
        })?;
        test.check_inner(n, self.context, &mut self.rng)
    }
    fn rho(&mut self, n: &BigUint, short: bool) -> Result<Option<BigUint>, Error<C::Error>> {
        let profile = FactorProfile::for_bits(n.bits());
        let mut probes = 0usize;
        loop {
            self.checkpoint(0)?;
            if short && probes == profile.rho_probes {
                return Ok(None);
            }
            probes = probes.saturating_add(1);
            let start = self.rng.gen_biguint_range(&BigUint::one(), n);
            let offset = self.rng.gen_biguint_range(&BigUint::one(), n);
            if let Some(d) = crate::rho::attempt(n, start, offset, profile.rho_batch, self.context)?
            {
                return Ok(Some(d));
            }
        }
    }
}

fn remove_factor<C: Context, R: Rng>(
    n: &mut BigUint,
    p: u64,
    multiplicity: u32,
    factors: &mut BTreeMap<BigUint, u32>,
    control: &mut FactorControl<'_, C, R>,
) -> Result<bool, Error<C::Error>> {
    if let Some(mut native) = n.to_u64() {
        let mut count = 0;
        loop {
            control.trial()?;
            if native % p != 0 {
                break;
            }
            native /= p;
            count += multiplicity;
            if native == 1 {
                break;
            }
        }
        if count != 0 {
            *factors.entry(BigUint::from(p)).or_default() += count;
            *n = BigUint::from(native);
        }
        return Ok(count != 0);
    }
    let mut removed = false;
    loop {
        control.trial()?;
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

pub fn factor<C: Context, R: Rng + ?Sized>(
    n: BigUint,
    method: FactorMethod,
    context: &mut C,
    rng: &mut R,
) -> Result<BTreeMap<BigUint, u32>, Error<C::Error>> {
    check_width(&n)?;
    if n.is_zero() {
        return Err(invalid("input must be positive"));
    }
    context.checkpoint().map_err(Error::Control)?;
    let mut workspace = context.reserve(128 * 1024).map_err(Error::Control)?;
    let test = PrimalityTest::default();
    let mut control = FactorControl {
        context,
        rng,
        weight: n.bits().div_ceil(64).max(1) as usize,
        pending: 0,
    };
    let mut factors = BTreeMap::new();
    let mut todo = vec![(n.clone(), 1u32)];
    while let Some((mut remaining, multiplicity)) = todo.pop() {
        control.checkpoint(0)?;
        if remaining.is_one() {
            continue;
        }
        control.weight = remaining.bits().div_ceil(64).max(1) as usize;
        control.checkpoint(remaining.bits() as usize)?;
        let root = remaining.sqrt();
        if &root * &root == remaining {
            todo.push((root, multiplicity * 2));
            continue;
        }
        if control.primality(test, &remaining)? != Primality::Composite {
            *factors.entry(remaining).or_default() += multiplicity;
            continue;
        }
        let removed = remove_factor(&mut remaining, 2, multiplicity, &mut factors, &mut control)?;
        if removed {
            todo.push((remaining, multiplicity));
            continue;
        }
        if matches!(method, FactorMethod::Auto | FactorMethod::Trial) {
            let profile = FactorProfile::for_bits(remaining.bits());
            let mut buffer = PrimeTable::new();
            let mut limit = profile.trial_bound.min(root.to_u64().unwrap_or(u64::MAX));
            let trial_root = root.to_u64();
            let mut last = 2;
            let mut changed = false;
            'division: loop {
                control.checkpoint(0)?;
                if limit > buffer.bound() {
                    workspace
                        .grow_to(workspace_bytes(limit)?)
                        .map_err(Error::Control)?;
                    buffer.extend(limit, control.context)?;
                }
                for &p in buffer
                    .iter()
                    .take_while(|&&p| p <= limit)
                    .filter(|&&p| p > last)
                {
                    control.checkpoint(1)?;
                    if remaining.is_one() || trial_root.is_some_and(|root| p > root) {
                        break 'division;
                    }
                    if remove_factor(&mut remaining, p, multiplicity, &mut factors, &mut control)? {
                        // Reclassify a changed cofactor before spending more trial
                        // work: it may now be a prime or an exact square.
                        changed = true;
                        break 'division;
                    }
                }
                if method == FactorMethod::Auto {
                    break;
                }
                // Advance only past primes that were actually available for division.
                last = limit;
                limit = last
                    .checked_add(profile.trial_chunk)
                    .ok_or_else(|| range("prime sieve exceeds supported integer range"))?;
            }
            if changed {
                todo.push((remaining, multiplicity));
                continue;
            }
            if method == FactorMethod::Trial {
                // Complete trial division through sqrt proves this cofactor prime.
                *factors.entry(remaining).or_default() += multiplicity;
                continue;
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
            let found = if matches!(candidate, FactorMethod::Siqs | FactorMethod::Gnfs) {
                Some(crate::sieve_factor::find(
                    &remaining,
                    candidate,
                    control.context,
                    &mut control.rng,
                )?)
            } else if candidate == FactorMethod::Rho {
                control.rho(&remaining, method == FactorMethod::Auto)?
            } else {
                factor_methods::find(
                    &remaining,
                    candidate,
                    method == FactorMethod::Auto,
                    &mut control,
                )?
            };
            if let Some(d) = found {
                if d <= BigUint::one() || d >= remaining || !(&remaining % &d).is_zero() {
                    return Err(invalid("factor search returned an invalid divisor"));
                }
                divisor = Some(d);
                break;
            }
        }
        let divisor = divisor.ok_or_else(|| invalid("factor search found no divisor"))?;
        todo.push((&remaining / &divisor, multiplicity));
        todo.push((divisor, multiplicity));
    }
    control.checkpoint(0)?;
    // Verify the complete product without materializing powers or trusting a backend.
    let mut remaining = n;
    for (prime, exponent) in &factors {
        for _ in 0..*exponent {
            control.checkpoint(1)?;
            if !(&remaining % prime).is_zero() {
                return Err(invalid("factor product mismatch"));
            }
            remaining /= prime;
        }
    }
    if !remaining.is_one() {
        return Err(invalid("incomplete factor product"));
    }
    Ok(factors)
}
