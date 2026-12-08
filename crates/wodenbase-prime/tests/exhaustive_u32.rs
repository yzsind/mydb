//! Independent exhaustive verification of the hashed native witness path.
use wodenbase_prime::is_prime64;

#[test]
#[ignore = "exhaustive u32-domain verification; run in release mode"]
fn exhaustive_u32_primality() {
    let mut base = vec![true; 65536];
    for p in 2usize..256 {
        if base[p] {
            for multiple in (p * p..base.len()).step_by(p) {
                base[multiple] = false;
            }
        }
    }
    let primes: Vec<u64> = (3..65536).filter(|&p| base[p]).map(|p| p as u64).collect();
    const COUNT: usize = 1 << 20;
    let mut low = 3u64;
    let mut checked = 0u64;
    while low <= u64::from(u32::MAX) {
        let high = (low + 2 * (COUNT as u64 - 1)).min(u64::from(u32::MAX));
        let count = ((high - low) / 2 + 1) as usize;
        let mut composite = vec![false; count];
        for &p in primes.iter().take_while(|&&p| p * p <= high) {
            let mut first = (low.div_ceil(p) * p).max(p * p);
            if first & 1 == 0 {
                first += p;
            }
            for index in ((first - low) / 2..count as u64).step_by(p as usize) {
                composite[index as usize] = true;
            }
        }
        for (index, &marked) in composite.iter().enumerate() {
            let n = low + 2 * index as u64;
            assert_eq!(is_prime64(n), !marked, "{n}");
        }
        checked += count as u64;
        low = high + 2;
    }
    assert_eq!(checked, 2_147_483_647);
    assert!(!is_prime64(0));
    assert!(!is_prime64(1));
    assert!(is_prime64(2));
}
