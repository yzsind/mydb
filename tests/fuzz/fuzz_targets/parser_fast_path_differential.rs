#![no_main]
use libfuzzer_sys::fuzz_target;
fuzz_target!(|bytes: &[u8]| wodenbase::fuzzing::parser_fast_path_differential(bytes));
