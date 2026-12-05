# Prime functions

MyDB provides three scalar number-theory functions. Primality, prime buffers
and Pollard rho use the `num-prime` Cargo dependency. Small native routines
provide Fermat, p−1, p+1 and ECM with the same SQL resource controls.
These are MyDB extensions, not MySQL built-ins.

```sql
SELECT IS_PRIME(23);                         -- 2 (proven prime)
SELECT IS_PRIME('170141183460469231731687303715884105727'); -- 1 (probable prime)
SELECT PRIME(13);                            -- '17'
SELECT PRIME(13, 'prev');                    -- '11'
SELECT PRIME(100, 'nth');                    -- '541'
SELECT PRIME(128, 'random');                 -- a 128-bit probable prime string
SELECT PRIME_FACTORS(12);                    -- [{"exponent":2,"prime":"2"},{"exponent":1,"prime":"3"}]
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
string of at most 1234 decimal digits. JSON factors are also strings, preserving
their exact value in clients that cannot represent large JSON numbers.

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
| `nth` | The Nth prime, indexed from 1; `1 <= n <= 1000000` |
| `random` | Random accepted prime with exactly `n` binary bits; `2 <= n <= 4096` |

Navigation and random generation use the same `algorithm` and `rounds` options
as `IS_PRIME`. Results above `u64` are probable primes. `nth` uses exact sieve
enumeration and accepts only `n` and `mode`; supplying algorithm or round options
is an error. A generated result exceeding 4096 bits is an error.

## Prime factorization

```sql
PRIME_FACTORS(n [, algorithm])
```

`n` must be positive. The JSON result is an array of objects with a decimal
string `prime` and positive integer `exponent`, sorted by the numeric factor.
`PRIME_FACTORS(1)` returns `[]`.

| Algorithm | Factor search |
|---|---|
| `auto` (default) | Small-prime trial division, short Fermat, bounded rho, p−1, p+1, then ECM |
| `trial` | Trial division |
| `rho` | Bounded Pollard–Brent rho provided by `num-prime` |
| `fermat` | Difference of squares, at most 25000 candidates |
| `pm1` | Two-stage Pollard p−1, B1=2000, B2=25000, bases 2/3/5 |
| `pp1` | Two-stage Williams p+1, B1=2000, B2=25000, four random starts |
| `ecm` | Two-stage Lenstra ECM, B1=2000, B2=100000, eight curves |

All modes share exact square preprocessing, multiplicity tracking and removal
of factors of two. Changed cofactors are classified again before further
search. Square roots and split cofactors retain the same call-wide quotas.
Every returned divisor and the final factor product are checked. Incomplete
factorization raises an error and never produces partial JSON.

SIQS and GNFS are not included. Selecting them raises an explicit argument
error, even for trivial input. No external program, private numerical crate,
polynomial/NTT engine or independent numerical worker pool is used.

All modes use the default `auto` primality test to recognize prime factors.
Consequently, factors above `u64` are probable primes. A successful result has
no unresolved cofactor and reconstructs the input exactly; it does not certify
the primality of arbitrary-size factors. Incomplete factorization raises an
error and never returns a partial factor list.

## Resource and execution boundaries

- Each navigation or random call checks at most 65,536 candidates.
- Each factorization shares 67,108,864 work units across preprocessing,
  primality checks, every search algorithm, and all split cofactors. Bounded
  loop steps and declared batches are charged in proportion to
  `ceil(original_input_bits / 64)`. This is an admission policy, not a runtime
  estimate or a promise that every input will be factored.
- Automatic Fermat probes check at most 512 candidates and use at most 1/32
  of the remaining work allowance. Automatic rho uses at most 1/4 of the
  remaining work allowance, preserving quota for subsequent methods; the
  shared rho counter still applies. Automatic p+1 uses two starts.
- Additional shared caps are 1,048,576 trial-division steps, 1,048,576 rho
  iterations and 256 rho attempts. Individual library calls are bounded to
  at most `max(256, 131072 / ceil(original_input_bits / 64))` iterations,
  further reduced by the remaining work and rho allowances. Native u64/u128
  operands use the corresponding library integer path; larger inputs use
  BigUint. Cancellation is checked before and after each library call.
  The library does not expose resumable state across those calls.
- Work-limit exhaustion is an explicit error. There is no additional per-call
  wall-clock timeout. Existing `max_execution_time`, KILL and cancellation
  apply, with checkpoints between witnesses, candidates, bounded prime-table
  construction, modular powers, curve steps and rho attempts. A bounded individual library operation completes
  before its next cancellation checkpoint.
- Scratch memory and prime tables use the existing query/process memory
  admission. Insufficient admission raises an error; these functions do not
  spill. The p−1/p+1/ECM workspace is conservatively admitted as 256 KiB plus
  256 times the input byte width. Reservations are released on completion,
  error and cancellation.
- The integration does not spawn independent numerical workers or keep its
  own algorithm cache. The SQL engine's normal worker and cancellation
  mechanisms apply to each scalar call.
- All three entry points are conservatively classified as volatile. Their
  computations are not constant-folded during planning, and random results
  are not reused across executions. They are unsuitable for contexts that
  require immutable expressions, including functional index expressions.
- Text queries, prepared statements and batch execution retain the same
  integer, character-string and JSON result metadata, including empty or
  entirely NULL result sets.
