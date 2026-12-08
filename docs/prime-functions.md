# Prime functions

wodenbase provides three scalar number-theory functions backed by the independent
`wodenbase-prime` crate. Prime sieving, deterministic native primality, Baillie–PSW,
random Miller–Rabin, Pollard–Brent rho, Fermat, p−1, p+1, ECM, SIQS and native
GNFS are implemented
in Rust within that crate. `num-bigint` supplies basic arbitrary-precision
arithmetic; `crypto-bigint` supplies fixed-width arithmetic for native sieve
norms. The SQL adapter supplies query cancellation and memory admission.
These are wodenbase extensions, not MySQL built-ins.

```sql
SELECT IS_PRIME(23);                         -- 2 (proven prime)
SELECT IS_PRIME('170141183460469231731687303715884105727'); -- 1 (probable prime)
SELECT PRIME(13);                            -- '17'
SELECT PRIME(13, 'prev');                    -- '11'
SELECT PRIME(100, 'nth');                    -- '541'
SELECT PRIME(128, 'random');                 -- a 128-bit probable prime string
SELECT PRIME_FACTORS(12);                    -- '2,2,3'
```

## Input and result types

Inputs may be signed or unsigned SQL integers, exact integer-valued DECIMALs,
decimal integer strings, or ASCII decimal integer byte strings. Strings permit
surrounding ASCII whitespace, an optional sign and leading zeroes. String
fractions, exponent notation, trailing junk, FLOAT/DOUBLE and unrelated SQL
types are rejected. Native DECIMAL fractions must be exactly zero; values are
never rounded, truncated, or passed through floating point.

Integer magnitude is limited to 4096 binary bits. Use decimal strings for
integers beyond SQL's native numeric range. `PRIME` always returns a character
string of at most 1234 decimal digits. `PRIME_FACTORS` returns an ASCII character
string of at most 8189 bytes. Factors retain their full decimal precision
without client-side integer conversion.

All three functions propagate SQL NULL, including explicit NULL options.
Argument count is checked first. Option names are case-insensitive. Invalid
options, types and ranges raise errors independently of SQL strict mode.

## Primality testing

```sql
IS_PRIME(n [, algorithm [, rounds]])
```

The nullable signed integer result has three possible non-NULL values:

| Result | Meaning |
|---|---|
| `0` | Composite, or an integer less than 2 |
| `1` | Probable prime; no primality proof is claimed |
| `2` | Proven prime by the deterministic unsigned 64-bit test |

Use `IS_PRIME(n) > 0` to accept probable primes, or `IS_PRIME(n) = 2` when a
deterministic result is required. All nonnegative integers fitting in `u64`
use the deterministic test, regardless of the selected algorithm.

For larger integers:

| Algorithm | Tests |
|---|---|
| `auto` (default) | Baillie–PSW followed by random Miller–Rabin rounds |
| `bpsw` | Base-2 strong probable-prime and strong Lucas tests |
| `mr` | Random Miller–Rabin rounds |

`rounds` defaults to 32 and accepts integers from 1 through 64. It is valid for
`auto` and `mr` only. Each random witness is sampled across the complete interval
`[2, n-2]`. A probable-prime result is not a mathematical certificate.

## Prime navigation and generation

```sql
PRIME(n [, mode [, algorithm [, rounds]]])
```

| Mode | Meaning of `n` and result |
|---|---|
| `next` (default) | First accepted prime strictly greater than nonnegative `n` |
| `prev` | First accepted prime strictly less than nonnegative `n`; NULL for `n <= 2` |
| `nth` | The Nth prime, indexed from 1; `n >= 1`, within the platform index range |
| `random` | Random accepted prime with exactly `n` binary bits; `2 <= n <= 4096` |

Navigation and random generation use the same `algorithm` and `rounds` options
as `IS_PRIME`. Results above `u64` are probable primes. `nth` uses exact sieve
enumeration and accepts only `n` and `mode`; supplying algorithm or round options
is an error. A generated result exceeding 4096 bits is an error.

## Prime factorization

```sql
PRIME_FACTORS(n [, algorithm])
```

`n` must be positive. The result is a comma-separated character string sorted
by numeric factor, with each factor repeated according to its multiplicity.
There are no spaces, brackets or exponent objects. `PRIME_FACTORS(1)` returns
the empty string; SQL NULL still returns SQL NULL.

```sql
SELECT PRIME_FACTORS(2571276); -- '2,2,3,47,47,97'
SELECT PRIME_FACTORS(22);      -- '2,11'
SELECT PRIME_FACTORS(1);       -- ''
```

| Algorithm | Factor search |
|---|---|
| `auto` (default) | Small-factor and Fermat probes, bounded p−1/p+1/ECM/rho searches, then a size-appropriate sieve or continued ECM |
| `trial` | Trial division |
| `rho` | Native interruptible Pollard–Brent rho with batched GCDs and collision recovery |
| `fermat` | Interruptible difference-of-squares search |
| `pm1` | Adaptive two-stage Pollard p−1 with an admitted prime-gap power cache |
| `pp1` | Adaptive Williams p+1 with random starts, batched stage-1 GCDs and paired stage 2 |
| `ecm` | Adaptive Lenstra ECM with fixed-width Montgomery arithmetic, batched GCDs and paired stage 2 |
| `siqs` | Native self-initializing quadratic sieve, double-large-prime relations and GF(2) solving |
| `gnfs` | Native cubic/quartic polynomial selection, special-q lattice sieving and verified algebraic square roots |

Initial parameters are recomputed from the binary bit length of each current
cofactor, including after square preprocessing, factor removal and splitting.
Leading zeroes and SQL text representation do not affect parameter selection.
Input length cannot reveal the unknown factor size, so these are conservative
starting heuristics, not a guarantee of optimal parameters for every integer.

| Algorithm | Initial choices |
|---|---|
| Trial division | Magnitude-dependent bound and sieve chunk; auto limits its initial trial pass to 1000 |
| Fermat | Magnitude-dependent automatic probe length; native 128-bit candidate arithmetic when it fits, with exact BigUint continuation on overflow |
| Rho | Work per probe scales with arithmetic width; native Montgomery paths through 256 bits and a full 64-element GCD batch |
| p−1 / p+1 | Cheap initial B1/B2 bounds; three p−1 starts, four explicit p+1 starts, fewer p+1 starts for automatic probes |
| ECM | Cheap initial bounds and up to eight curves; unknown factors are not assumed to be large solely because N is wide |

These are initial schedules, not total search limits. Explicit rho doubles its
work per attempt after four failed starts instead of repeating a permanently
short cycle search. Representative values are:

| Cofactor bits | Explicit trial bound | Fermat auto candidates | Rho work per probe / auto probes | Smooth B1 / B2 | ECM B1 / B2 / curves |
|---:|---:|---:|---:|---:|---:|
| 32 | 1024 | 512 | 1024 / 4 | 256 / 3200 | 512 / 25600 / 4 |
| 64 | 4096 | 1024 | 131072 / 8 | 1024 / 12800 | 2000 / 100000 / 8 |
| 128 | 16384 | 512 | 65536 / 16 | 2000 / 25000 | 2000 / 100000 / 8 |
| 163 | 26569 | 289 | 43690 / 4 | 2000 / 25000 | 2000 / 100000 / 8 |
| 512 | 65536 | 128 | 16384 / 4 | 2000 / 25000 | 2000 / 100000 / 8 |
| 4096 | 65536 | 16 | 2048 / 4 | 2000 / 25000 | 2000 / 100000 / 8 |

After an unsuccessful explicit ECM round, B1, B2 and the number of curves each
increase by five. Explicit p−1 doubles B1, quadruples B2 and adds one start per
round. Explicit p+1 multiplies B1/B2 by five while keeping four starts per round.
Changing a Lucas seed changes its discriminant and element order, but does not
sample independent curve orders as ECM does. All growth uses checked arithmetic.

ECM uses scalar u64 Montgomery residues, fixed-width residues through 256
bits and BigUint arithmetic above that width. The scalar representation shares
the native arithmetic used by u64 primality and rho; curve coordinates do not
carry their own copy of the modulus. Stage 1 batches GCDs and replays a collapsed batch, including
individual prime-power steps. Pairing stage 2 uses baby/giant steps, batch affine
normalization and direct-prime replay for reflected-index collisions. The native
polynomial alternative includes product/remainder trees, packed convolution and
NTT/CRT, with a packed fallback beyond the NTT capacity. Both paths preserve
cancellation, memory admission and inclusive stage-2 bounds.

p−1 uses successive small-prime bases and then random bases if needed; its
second stage reuses powers for repeated prime gaps. p+1 uses fresh random starts
and batches stage-1 GCDs with prime-power recovery. Its second stage caches
Lucas baby steps and advances
giant steps by recurrence, with direct replay when a reflected-index collision
produces a GCD equal to the entire cofactor. The cache is separately admitted
against the caller's memory budget. Automatic p−1/p+1 probe only their selected
initial profile before the scheduler moves on. Finding a divisor restarts
selection for the resulting smaller cofactors.

There is no cumulative work budget. Search continues until a divisor is found,
the statement times out, the query is cancelled, memory admission fails, or a
search parameter exceeds its integer representation. Errors raised inside an
ECM round include its configured parameters. Expansion does not guarantee
successful factorization.

All modes share exact square preprocessing, multiplicity tracking and removal
of factors of two. Changed cofactors are classified again before further
search. Square roots and split cofactors retain the statement deadline, cancellation
context and query/process memory admission.
Every returned divisor and the final factor product are checked. Incomplete
factorization raises an error and never produces a partial factor string.

SIQS and native GNFS are available as explicit modes. SIQS starts with 4096
polynomials and selects its factor base and sieve interval from the cofactor's
bit length. GNFS starts with 4096 special-q lattices and magnitude-dependent
factor bases and sieve geometry. An unsuccessful round doubles the work
parameter; GNFS also expands its factor bases and adjusts its sieve geometry.
These round parameters are scheduling choices, not a cumulative work ceiling.
Growth uses checked arithmetic and remains subject to query memory admission.

The native sieve implementations include polynomial construction, relation
collection, double-large-prime combination, sparse filtering and GF(2) solving.
Large matrices use Block Wiedemann with verified null-space candidates. GNFS
verifies its recovered algebraic square roots and the resulting congruence
before returning a divisor. Searches run on the current SQL worker; they do not
create an independent worker pool. Automatic ECM probes are bounded, allowing
later methods to run. After its initial probes, `auto` uses SIQS through 192 bits,
native GNFS from 193 through 384 bits, and continued ECM for wider cofactors.
Above 64 bits, a short Fermat probe precedes a short rho probe; expensive rho probes
follow the smooth methods and ECM instead of delaying them.

No external executable or factorization backend is used. Names such as `nfs`,
`gmp-ecm` and `gmp-pm1` raise explicit argument errors, including on trivial
inputs. Native GNFS does not invoke CADO-NFS.

All modes use the default `auto` primality test to recognize prime factors.
Consequently, factors above `u64` are probable primes. A successful result has
no unresolved cofactor and reconstructs the input exactly; it does not certify
the primality of arbitrary-size factors. Incomplete factorization raises an
error and never returns a partial factor list.

## Resource and execution boundaries

- There are no candidate-count, trial-step, rho-attempt, rho-total-iteration,
  or cumulative factorization-work limits. Explicit search modes continue
  until they finish or are interrupted by timeout, cancellation or memory
  admission. The Nth-prime index has no fixed one-million ceiling. The 4096-bit
  integer domain, primality-test option validation and checked parameter
  arithmetic still apply.
- `auto` schedules magnitude-dependent probes before trying later methods.
  Probe completion selects the next method; it does not raise a work-limit
  error. Explicit modes continue without an automatic-probe cutoff.
- Rho attempts start with a magnitude-dependent main-loop quantum bounded
  by `max(256, 131072 / ceil(current_cofactor_bits / 64))` polynomial steps,
  plus at most one batch of collision recovery. Explicit searches double this
  quantum after each four unsuccessful starts; automatic probes retain their
  bounded initial schedule. Cancellation is checked inside
  the polynomial loops and collision recovery, rather than only between
  attempts. Native Montgomery arithmetic is used through 256-bit cofactors;
  wider cofactors use arbitrary-precision arithmetic. The route is selected from
  the current cofactor. There is no limit on total explicit rho attempts.
- There is no function-private wall-clock timeout. Existing
  `max_execution_time`, KILL and cancellation apply, with checkpoints between
  witnesses, candidates, sieve marking batches, modular powers, curve steps and
  rho polynomial batches. A bounded basic arithmetic operation completes before
  its next cancellation checkpoint. With no statement timeout, a difficult search
  can continue until it succeeds, is cancelled or reaches a memory limit.
- Scratch memory and prime tables use the existing query/process memory
  admission. Insufficient admission raises an error; these functions do not
  spill. The p−1/p+1/ECM prime-table reservation includes a fixed allowance,
  input-width scratch space and four bytes per unit of the current B2.
  Additional caches and ECM stage workspaces are admitted before allocation;
  ECM accounts for the selected residue width, stage-1 powers, baby/giant
  buffers and polynomial/NTT trees. The prime table is extended in bounded
  sieve chunks with cancellation checkpoints.
  SIQS and GNFS additionally admit setup and candidate buffers, retained
  relations, filtering matrices, Block Wiedemann caches and algebraic-product
  workspaces. Their reservations grow with the current phase and relation
  counts. Sieve marking, polynomial families, lattice rows, filtering, Krylov
  iteration, generator construction, product trees and square-root lifting have
  cancellation checkpoints. Reservations are released on completion, error and
  cancellation.
- The integration does not spawn independent numerical workers or retain
  algorithm caches across calls. The SQL engine's normal worker and cancellation
  mechanisms apply to each scalar call.
- All three entry points are conservatively classified as volatile. Their
  computations are not constant-folded during planning, and random results
  are not reused across executions. They are unsuitable for contexts that
  require immutable expressions, including functional index expressions.
- Text queries, prepared statements and batch execution retain the same
  integer, character-string result metadata, including empty or
  entirely NULL result sets.

## Rust crate controls

The `wodenbase-prime` crate keeps its execution policy in the caller-provided
`Context` and `MemoryReservation`. The existing `factor` function uses paired
ECM. Callers can explicitly select polynomial stage 2 without invoking an
external factorization backend:

```rust
use wodenbase_prime::{BigUint, EcmStageTwo, FactorMethod, FactorOptions, Unrestricted,
                 factor_with_options};
use rand::{SeedableRng, rngs::StdRng};

let options = FactorOptions {
    method: FactorMethod::Ecm,
    ecm_stage_two: EcmStageTwo::Polynomial,
};
let factors = factor_with_options(
    BigUint::from(53u32 * 59), options,
    &mut Unrestricted, &mut StdRng::seed_from_u64(42),
).unwrap();
```

An explicit nondefault ECM strategy requires the `Ecm` or `Auto` method; other
methods return an argument error. SQL keeps the algorithm names listed above
and uses paired ECM. Primality, factor searches, polynomial scheduling,
NTT/CRT and reconstruction are implemented in this crate. The native NTT uses
controlled in-place radix-2 transforms, cached Shoup twiddles and exact CRT
reconstruction. No `num-prime` dependency or external transform backend is used.
