# Prime functions

MyDB provides three scalar number-theory functions backed by the independent
`mydb-prime` crate. Prime sieving, deterministic native primality, Baillie–PSW,
random Miller–Rabin, Pollard–Brent rho, Fermat, p−1, p+1, ECM, SIQS and native
GNFS are implemented
in Rust within that crate. `num-bigint` supplies basic arbitrary-precision
arithmetic; `crypto-bigint` supplies fixed-width arithmetic for native sieve
norms. The SQL adapter supplies query cancellation and memory admission.
These are MyDB extensions, not MySQL built-ins.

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
| `auto` (default) | Small-prime trial division, short Fermat, bounded rho, p−1, p+1, then ECM |
| `trial` | Trial division |
| `rho` | Native interruptible Pollard–Brent rho with batched GCDs and collision recovery |
| `fermat` | Interruptible difference-of-squares search |
| `pm1` | Adaptive two-stage Pollard p−1 with magnitude-dependent bounds and starts |
| `pp1` | Adaptive two-stage Williams p+1 with magnitude-dependent bounds and random starts |
| `ecm` | Adaptive two-stage Lenstra ECM with magnitude-dependent bounds and curve count |
| `siqs` | Native self-initializing quadratic sieve, double-large-prime relations and GF(2) solving |
| `gnfs` | Native cubic/quartic polynomial selection, special-q lattice sieving and verified algebraic square roots |

Initial parameters are recomputed from the binary bit length of each current
cofactor, including after square preprocessing, factor removal and splitting.
Leading zeroes and SQL text representation do not affect parameter selection.
Input length cannot reveal the unknown factor size, so these are conservative
starting heuristics, not a guarantee of optimal parameters for every integer.

| Algorithm | Magnitude-dependent initial choices |
|---|---|
| Trial division | Trial bound and sieve growth chunk; small cofactors also stop at their exact square root |
| Fermat | Automatic probe length, reduced for more expensive wide arithmetic; explicit search remains continuous |
| Rho | Batch length from current magnitude and native-word width; number of automatic probes |
| p−1 / p+1 | B1/B2 and number of starts; automatic probes use fewer starts as arithmetic gets wider |
| ECM | B1/B2 and curve count from an initial target factor size and arithmetic width |

ECM starts with a target of one third of the cofactor's bits, constrained to
30–65 bits to avoid assuming that a very wide integer has only large factors.
Its B1 and expected-curve scales use the published
[GMP-ECM parameter fits](https://members.loria.fr/pzimmermann/records/ecm/params.html).
This implementation's stage 2 advances linearly, so its B2 ratio and initial
curve count also account for arithmetic cost rather than copying GMP-ECM's
stage-2 defaults. Some initial choices are:

| Cofactor bits | Trial bound | Fermat auto candidates | Rho batch / probes | Smooth B1 / B2 | ECM B1 / B2 / curves |
|---:|---:|---:|---:|---:|---:|
| 32 | 1024 | 512 | 1024 / 4 | 256 / 3072 | 1963 / 23556 / 2 |
| 64 | 4096 | 1024 | 131072 / 8 | 1024 / 16384 | 1963 / 31408 / 2 |
| 128 | 16384 | 512 | 65536 / 16 | 4096 / 81920 | 5204 / 104080 / 3 |
| 163 | 26569 | 289 | 43690 / 16 | 6642 / 132840 | 12798 / 255960 / 8 |
| 512 | 65536 | 128 | 16384 / 16 | 16384 / 458752 | 27093 / 758604 / 9 |
| 4096 | 65536 | 16 | 2048 / 16 | 16384 / 524288 | 27093 / 866976 / 5 |

After an unsuccessful ECM round, B1, B2 and the number of curves each grow by
five. Explicit p−1 likewise grows B1, B2 and the number of starts by five.
Explicit p+1 grows B1 and B2 by five while keeping the selected number of
starts per round constant. Changing a Lucas seed changes its discriminant
and element order, but does not sample independent curve orders as ECM does;
after a few seeds, wider bounds usually offer more useful coverage than
exponentially more seeds at the same bounds.

p−1 uses successive small-prime bases and then random bases if needed; p+1
uses fresh random starts. Its second stage caches Lucas baby steps and advances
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
create an independent worker pool. `auto` retains its existing sequence through
ECM; it does not implicitly start SIQS or GNFS.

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
- Individual rho attempts have a magnitude-dependent main-loop quantum bounded
  by `max(256, 131072 / ceil(current_cofactor_bits / 64))` polynomial steps,
  plus at most one batch of collision recovery. Cancellation is checked inside
  the polynomial loops and collision recovery, rather than only between
  attempts. Native Montgomery arithmetic is used for `u64` and `u128` cofactors;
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
  spill. The p−1/p+1/ECM workspace is conservatively admitted as 256 KiB plus
  256 times the input byte width and four bytes per unit of the current B2
  for prime tables and their growth. The prime table is extended in bounded
  sieve chunks with cancellation checkpoints.
  SIQS and GNFS additionally admit setup and candidate buffers, retained
  relations, filtering matrices, Block Wiedemann caches and algebraic-product
  workspaces. Their reservations grow with the current phase and relation
  counts. Sieve marking, polynomial families, lattice rows, filtering, Krylov
  iteration, generator construction, product trees and square-root lifting have
  cancellation checkpoints. Reservations are released on completion, error and
  cancellation.
- The integration does not spawn independent numerical workers or keep its
  own algorithm cache. The SQL engine's normal worker and cancellation
  mechanisms apply to each scalar call.
- All three entry points are conservatively classified as volatile. Their
  computations are not constant-folded during planning, and random results
  are not reused across executions. They are unsuitable for contexts that
  require immutable expressions, including functional index expressions.
- Text queries, prepared statements and batch execution retain the same
  integer, character-string result metadata, including empty or
  entirely NULL result sets.
