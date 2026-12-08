//! Native SIQS and GNFS kernels adapted from the user's prime-factor project.
//! Execution policy and complete-result semantics belong to wodenbase-prime.
mod gf2;
mod gnfs;
mod siqs;
#[cfg(test)]
mod tests;

use crate::{Context, Error, FactorMethod, MemoryReservation};
use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::cell::RefCell;

/// A sticky failure lets numerical Option-returning searches stop without
/// losing the caller's original error or confusing interruption with a miss.
pub(crate) trait SieveControl {
    fn checkpoint(&self) -> Option<()>;
    fn memory(&self, region: usize, bytes: usize) -> Option<()>;
}
pub(super) struct Governed<'a, C: Context> {
    context: RefCell<&'a mut C>,
    memory: RefCell<C::Memory>,
    regions: RefCell<[usize; 8]>,
    failure: RefCell<Option<Error<C::Error>>>,
}
impl<'a, C: Context> Governed<'a, C> {
    pub(crate) fn new(context: &'a mut C, bytes: usize) -> Result<Self, Error<C::Error>> {
        let memory = context.reserve(bytes).map_err(Error::Control)?;
        Ok(Self {
            context: RefCell::new(context),
            memory: RefCell::new(memory),
            regions: RefCell::new([bytes, 0, 0, 0, 0, 0, 0, 0]),
            failure: RefCell::new(None),
        })
    }
    pub(crate) fn finish<T>(self, value: T) -> Result<T, Error<C::Error>> {
        match self.failure.into_inner() {
            Some(e) => Err(e),
            None => Ok(value),
        }
    }
}
impl<C: Context> SieveControl for Governed<'_, C> {
    fn checkpoint(&self) -> Option<()> {
        if self.failure.borrow().is_some() {
            return None;
        }
        if let Err(error) = self.context.borrow_mut().checkpoint() {
            *self.failure.borrow_mut() = Some(Error::Control(error));
            return None;
        }
        Some(())
    }
    fn memory(&self, region: usize, bytes: usize) -> Option<()> {
        self.checkpoint()?;
        self.regions.borrow_mut()[region] = bytes;
        let bytes = self
            .regions
            .borrow()
            .iter()
            .try_fold(0usize, |a, &b| a.checked_add(b));
        let Some(bytes) = bytes else {
            *self.failure.borrow_mut() =
                Some(crate::range("sieve workspace exceeds addressable memory"));
            return None;
        };
        if let Err(error) = self.memory.borrow_mut().grow_to(bytes) {
            *self.failure.borrow_mut() = Some(Error::Control(error));
            return None;
        }
        Some(())
    }
}
#[cfg(test)]
pub(crate) struct NoControl;
#[cfg(test)]
impl SieveControl for NoControl {
    fn checkpoint(&self) -> Option<()> {
        Some(())
    }
    fn memory(&self, _: usize, _: usize) -> Option<()> {
        Some(())
    }
}

pub(crate) fn find<C: Context, R: Rng + ?Sized>(
    n: &BigUint,
    method: FactorMethod,
    context: &mut C,
    rng: &mut R,
) -> Result<BigUint, Error<C::Error>> {
    // Cheap factors must not require admission of a large sieve workspace.
    // This is shared preprocessing for both native sieve methods.
    for (index, &p) in crate::sieve::SMALL_PRIMES
        .iter()
        .take_while(|&&p| p <= 1000)
        .enumerate()
    {
        if index.is_multiple_of(16) {
            context.checkpoint().map_err(Error::Control)?;
        }
        if (n % p).is_zero() && n > &BigUint::from(p) {
            return Ok(p.into());
        }
    }
    let mut random = StdRng::seed_from_u64(rng.r#gen());
    let mut budget = 4096u32;
    let mut round = 0u32;
    loop {
        context.checkpoint().map_err(Error::Control)?;
        let charge = context.reserve(0).map_err(Error::Control)?;
        let control = Governed {
            context: RefCell::new(&mut *context),
            memory: RefCell::new(charge),
            regions: RefCell::new([0; 8]),
            failure: RefCell::new(None),
        };
        let options = if method == FactorMethod::Gnfs {
            gnfs::round_options(n.bits(), round, budget)?
        } else {
            gnfs::GnfsOptions::default()
        };
        let found = run_round(n, method, &mut random, budget, &options, &control);
        if let Some(error) = control.failure.into_inner() {
            return Err(error);
        }
        if let Some(divisor) = found {
            return Ok(divisor);
        }
        round += 1;
        budget = budget.checked_mul(2).ok_or_else(|| {
            crate::range(
                "sieve search parameter exceeds integer range; no complete result is available",
            )
        })?;
    }
}

fn distance(a: &BigUint, b: &BigUint) -> BigUint {
    if a >= b { a - b } else { b - a }
}
fn log2_big(n: &BigUint) -> f64 {
    let bits = n.bits();
    if bits <= 53 {
        (n.to_u64().unwrap_or(0) as f64).log2()
    } else {
        ((n >> (bits - 53)).to_u64().unwrap() as f64).log2() + (bits - 53) as f64
    }
}
fn residue(n: &BigUint, p: u32) -> u32 {
    (n % p).to_u32().unwrap()
}
#[cfg(test)]
fn primes_up_to(bound: u32) -> Vec<u32> {
    let mut table = crate::sieve::PrimeTable::new();
    table
        .extend(bound.into(), &mut crate::Unrestricted)
        .unwrap();
    table
        .iter()
        .copied()
        .take_while(|&p| p <= u64::from(bound))
        .map(|p| p as u32)
        .collect()
}

fn run_round(
    n: &BigUint,
    method: FactorMethod,
    random: &mut StdRng,
    budget: u32,
    options: &gnfs::GnfsOptions,
    control: &dyn SieveControl,
) -> Option<BigUint> {
    if method == FactorMethod::Siqs {
        control.memory(0, siqs::PRIME_LIMIT as usize * 16 + 1024 * 1024)?;
        let primes = controlled_primes(siqs::PRIME_LIMIT, control)?;
        siqs::find_factor(n, &primes, random, budget, 1, false, control)
    } else {
        control.memory(0, options.prime_limit() as usize * 128 + 1024 * 1024)?;
        let primes = controlled_primes(options.prime_limit(), control)?;
        gnfs::find_factor(n, &primes, options, control)
    }
}

// Table allocations are covered by the search's retained setup reservation.
// This adapter forwards cancellation into each bounded sieve marking batch.
struct PrimeControl<'a>(&'a dyn SieveControl);
struct TableMemory;
impl MemoryReservation for TableMemory {
    type Error = ();
    fn grow_to(&mut self, _: usize) -> Result<(), ()> {
        Ok(())
    }
}
impl Context for PrimeControl<'_> {
    type Error = ();
    type Memory = TableMemory;
    fn checkpoint(&mut self) -> Result<(), ()> {
        self.0.checkpoint().ok_or(())
    }
    fn reserve(&mut self, _: usize) -> Result<TableMemory, ()> {
        Ok(TableMemory)
    }
}
fn controlled_primes(bound: u32, control: &dyn SieveControl) -> Option<Vec<u32>> {
    control.checkpoint()?;
    let mut table = crate::sieve::PrimeTable::new();
    table
        .extend(bound.into(), &mut PrimeControl(control))
        .ok()?;
    Some(
        table
            .iter()
            .copied()
            .take_while(|&p| p <= u64::from(bound))
            .map(|p| p as u32)
            .collect(),
    )
}
