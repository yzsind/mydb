use crate::{Context, Error, SIEVE_CHUNK, range};

#[derive(Default)]
pub(crate) struct PrimeTable {
    primes: Vec<u64>,
    bound: u64,
}
impl PrimeTable {
    pub fn new() -> Self {
        Self {
            primes: SMALL_PRIMES.to_vec(),
            bound: SMALL_BOUND,
        }
    }
    pub fn bound(&self) -> u64 {
        self.bound
    }
    pub fn iter(&self) -> std::slice::Iter<'_, u64> {
        self.primes.iter()
    }
    pub fn extend<C: Context>(
        &mut self,
        limit: u64,
        context: &mut C,
    ) -> Result<(), Error<C::Error>> {
        if limit <= self.bound {
            return Ok(());
        }
        context.checkpoint().map_err(Error::Control)?;
        if self.bound < 2 {
            self.primes.push(2);
            self.bound = 2;
        }
        let root = limit.isqrt();
        if root > self.bound {
            self.extend(root, context)?;
        }
        while self.bound < limit {
            context.checkpoint().map_err(Error::Control)?;
            let high = self.bound.saturating_add(SIEVE_CHUNK).min(limit);
            let low = self
                .bound
                .checked_add(1)
                .ok_or_else(|| range("sieve range overflow"))?
                | 1;
            if low > high {
                self.bound = high;
                continue;
            }
            let count = ((high - low) / 2 + 1) as usize;
            let mut composite = vec![0u64; count.div_ceil(64)];
            for &p in self.primes.iter().skip(1).take_while(|&&p| p <= high / p) {
                let square = p * p;
                // Compute the first odd multiple without overflowing high+p.
                let remainder = low % p;
                let delta = if remainder == 0 { 0 } else { p - remainder };
                let Some(mut first) = low.checked_add(delta) else {
                    continue;
                };
                first = first.max(square);
                if first & 1 == 0 {
                    let Some(next) = first.checked_add(p) else {
                        continue;
                    };
                    first = next;
                }
                if first > high {
                    continue;
                }
                let mut index = ((first - low) / 2) as usize;
                let stride = p as usize;
                let mut work = 0;
                while index < count {
                    composite[index / 64] |= 1u64 << (index % 64);
                    index += stride;
                    work += 1;
                    if work == 4096 {
                        context.checkpoint().map_err(Error::Control)?;
                        work = 0;
                    }
                }
                context.checkpoint().map_err(Error::Control)?;
            }
            for (word_index, &marked) in composite.iter().enumerate() {
                if word_index & 255 == 0 {
                    context.checkpoint().map_err(Error::Control)?;
                }
                let mut candidates = !marked;
                while candidates != 0 {
                    let index = word_index * 64 + candidates.trailing_zeros() as usize;
                    if index < count {
                        self.primes.push(low + 2 * index as u64);
                    }
                    candidates &= candidates - 1;
                }
            }
            self.bound = high;
        }
        Ok(())
    }
}

pub(crate) fn workspace_bytes<E>(limit: u64) -> Result<usize, Error<E>> {
    // For x>=64, pi(x) <= x/2; above 8192 the tighter x/8 bound
    // covers both Vec capacity doubling and the sieve's temporary bitset.
    let units = if limit < 8192 {
        limit / 2 + 1
    } else {
        limit / 8 + 8192
    };
    usize::try_from(units)
        .ok()
        .and_then(|n| n.checked_mul(16))
        .and_then(|n| n.checked_add(256 * 1024))
        .ok_or_else(|| range("prime sieve exceeds addressable memory"))
}

const SMALL_BOUND: u64 = 8191;
const fn small_flags() -> [bool; SMALL_BOUND as usize + 1] {
    let mut flags = [true; SMALL_BOUND as usize + 1];
    flags[0] = false;
    flags[1] = false;
    let mut p = 2;
    while p * p <= SMALL_BOUND as usize {
        if flags[p] {
            let mut k = p * p;
            while k <= SMALL_BOUND as usize {
                flags[k] = false;
                k += p;
            }
        }
        p += 1;
    }
    flags
}
const SMALL_FLAGS: [bool; SMALL_BOUND as usize + 1] = small_flags();
const fn small_primes() -> [u64; 1028] {
    let mut primes = [0; 1028];
    let (mut i, mut n) = (0, 2);
    while n <= SMALL_BOUND as usize {
        if SMALL_FLAGS[n] {
            primes[i] = n as u64;
            i += 1;
        }
        n += 1;
    }
    assert!(i == primes.len());
    primes
}
pub(crate) const SMALL_PRIMES: [u64; 1028] = small_primes();
