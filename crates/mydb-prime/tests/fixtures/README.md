# Independent primality corpus

`primality.txt` contains 495 cases generated independently with SymPy 1.14.0
(`isprime` and `nextprime`), Python `Random(20261205)`, and widths from 2 to
4096 bits. Each line contains `0` or `1` followed by a decimal integer.

The corpus combines generated primes, adjacent composites, multiples, squares
within the input domain, and 300 random unsigned 64-bit values. Large expected
primes provide cross-implementation verification; this file does not claim
arbitrary-precision primality certificates. The crate separately verifies known
pseudoprimes, an independent sieve through two million, random comparisons with
a seven-base reference, and the exhaustive unsigned 32-bit odd domain.
