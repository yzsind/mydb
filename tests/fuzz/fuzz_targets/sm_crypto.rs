#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| wodenbase::fuzzing::sm_crypto(bytes));
