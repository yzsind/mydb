# wodenbase-prime

Single-threaded prime arithmetic in Rust, independent of SQL and the database
engine. The crate implements its own segmented sieve, deterministic 64-bit
Miller–Rabin/Baillie–PSW, strong Lucas–Selfridge and Miller–Rabin tests, prime navigation
and generation, and complete factorization using trial division, Pollard–Brent
rho, Fermat, p−1, p+1, two-stage Montgomery-curve ECM, SIQS and native GNFS. Basic big-integer
arithmetic comes from `num-bigint`; fixed-width sieve norm arithmetic uses
`crypto-bigint`. Published FJ32_256 witness parameters select a single
Miller–Rabin witness for 32-bit inputs; the hash, modular arithmetic and tests
are implemented in this crate. See the [original parameter description](https://ceur-ws.org/Vol-1326/020-Forisek.pdf).

```rust
use wodenbase_prime::{factor, is_prime64, FactorMethod, Unrestricted};
use rand::{rngs::StdRng, SeedableRng};

assert!(is_prime64(18_446_744_073_709_551_557));
let mut rng = StdRng::seed_from_u64(42);
let factors = factor(360u32.into(), FactorMethod::Auto,
    &mut Unrestricted, &mut rng).unwrap();
assert_eq!(factors[&2u32.into()], 3);
assert_eq!(factors[&3u32.into()], 2);
assert_eq!(factors[&5u32.into()], 1);
```

`PrimalityTest::check`, `generate`, `nth_prime` and `factor` accept a caller
`Context`. It checks cancellation/deadlines and admits scratch-memory
reservations before use. Each `MemoryReservation` owns its accounting until
drop, including error paths. Admission amounts are conservative upper bounds
for algorithm workspaces; the caller owns the input and returned values and
must account for their lifetimes separately. `Unrestricted` explicitly disables
these policies. RNGs are supplied by the caller; the algorithms keep no global
caches and create no background workers.

The supported integer domain is 4096 bits. `is_prime64` is deterministic across
the entire `u64` domain. Larger accepted integers are **probable primes**, not
certified primes. A successful factorization reconstructs its input exactly
and has no unresolved cofactor, but factors above `u64` remain probable primes.
Factorization cost depends on factor structure; there is no general fast
completion guarantee for arbitrary 4096-bit composites. Explicit searches
continue until success, interruption, memory rejection or checked parameter
overflow, and errors never return partial factors.

The caller is checked between modular powers and inside sieve marking,
Lucas, rho, p−1/p+1 ECM, SIQS and GNFS loops. An individual `num-bigint` arithmetic
operation completes before the next checkpoint; input width bounds that work.
`Error::Control` preserves the caller's error value, with optional numerical
context in `Error::Annotated`.

Run `cargo nextest run -p wodenbase-prime` from the repository root. SQL and wire
regressions belong to the parent `wodenbase` package.

`FactorMethod::Siqs` and `FactorMethod::Gnfs` are explicit choices. `Auto`
continues through ECM. Native sieve searches expand unsuccessful rounds using
checked parameters and never return unresolved cofactors as completed factors.
Their setup, relation storage, filtering, linear algebra and algebraic products
share the caller's memory admission and interruption policy. GNFS includes
in-process polynomial selection, special-q lattice sieving, Block Wiedemann and
verified algebraic square roots. Neither method launches external programs or
numerical worker pools.

The numerical algorithms follow established number theory. The native SIQS and
GNFS kernels were adapted from the user's `prime-factor` implementation, with
execution controls, complete-result semantics and serial scheduling added here.
Run the optimized large-sieve regressions with
`cargo test --release -p wodenbase-prime --lib`. The independent full 32-bit odd-domain
verification is `cargo test --release -p wodenbase-prime --test exhaustive_u32 -- --ignored`.
