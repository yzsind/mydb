//! Prime arithmetic implemented in Rust over `num-bigint` basic arithmetic.
//!
//! The caller supplies execution controls and randomness. All searches are
//! single-threaded, keep no global caches, and release reservations on return.
//! Integers above `u64` receive probable-prime tests, not primality proofs.
#![forbid(unsafe_code)]

mod control;
mod ecm;
mod factor;
mod factor_methods;
mod modular;
mod pp1;
mod primality;
mod profile;
mod rho;
mod sieve;
mod sieve_factor;
mod witnesses32;

pub use control::{Context, Error, MemoryReservation, Unrestricted};
pub use ecm::EcmStageTwo;
pub use factor::{FactorMethod, FactorOptions, factor, factor_with_options};
pub use num_bigint::BigUint;
pub use primality::{Algorithm, Primality, PrimalityTest, is_prime64};

use num_bigint::RandBigInt;
use num_traits::ToPrimitive;
use rand::Rng;
use sieve::PrimeTable;

/// The arithmetic workspace and SQL string widths are bounded by this domain.
pub const MAX_BITS: u64 = 4096;
const SIEVE_CHUNK: u64 = 1_048_576;

fn range<E>(reason: &str) -> Error<E> {
    Error::OutOfRange(reason.into())
}
fn invalid<E>(reason: &str) -> Error<E> {
    Error::InvalidInput(reason.into())
}
fn check_width<E>(n: &BigUint) -> Result<(), Error<E>> {
    if n.bits() > MAX_BITS {
        Err(range("integer exceeds 4096 bits"))
    } else {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GenerateMode {
    Next,
    Previous,
    Random,
}

/// Navigate strictly past `n`, or use `n` as the requested random bit width.
pub fn generate<C: Context, R: Rng + ?Sized>(
    mut n: BigUint,
    mode: GenerateMode,
    test: PrimalityTest,
    context: &mut C,
    rng: &mut R,
) -> Result<Option<BigUint>, Error<C::Error>> {
    check_width(&n)?;
    test.validate()?;
    context.checkpoint().map_err(Error::Control)?;
    let _memory = context.reserve(128 * 1024).map_err(Error::Control)?;
    let random = mode == GenerateMode::Random;
    let previous = mode == GenerateMode::Previous;
    let bits = if random {
        n.to_u64()
            .filter(|n| (2..=MAX_BITS).contains(n))
            .ok_or_else(|| range("random bit count must be between 2 and 4096"))?
    } else {
        0
    };
    let two = BigUint::from(2u8);
    if previous && n <= two {
        return Ok(None);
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
    loop {
        context.checkpoint().map_err(Error::Control)?;
        if random {
            n = rng.gen_biguint(bits);
            n.set_bit(bits - 1, true);
            if bits > 2 {
                n.set_bit(0, true);
            }
        }
        check_width(&n)?;
        if test.check_inner(&n, context, rng)? != Primality::Composite {
            return Ok(Some(n));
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
}

/// Return the exact Nth prime (one-based). Enumeration is segmented.
pub fn nth_prime<C: Context>(n: usize, context: &mut C) -> Result<u64, Error<C::Error>> {
    if n == 0 {
        return Err(invalid("nth index must be positive"));
    }
    context.checkpoint().map_err(Error::Control)?;
    let mut memory = context.reserve(128 * 1024).map_err(Error::Control)?;
    if let Some(&p) = sieve::SMALL_PRIMES.get(n - 1) {
        return Ok(p);
    }
    let mut table = PrimeTable::new();
    // Small requests should not sieve an entire million integers.
    let mut limit = 64u64;
    loop {
        memory
            .grow_to(sieve::workspace_bytes(limit)?)
            .map_err(Error::Control)?;
        table.extend(limit, context)?;
        if let Some(&p) = table.iter().as_slice().get(n - 1) {
            return Ok(p);
        }
        limit = limit
            .checked_add(limit.min(SIEVE_CHUNK))
            .ok_or_else(|| range("prime sieve exceeds supported integer range"))?;
    }
}

#[cfg(test)]
mod tests;
