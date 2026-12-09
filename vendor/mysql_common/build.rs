// Copyright (c) 2020 Anatoly Ikorsky
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

mod build_test_libs;

fn main() {
    // Without explicit inputs Cargo fingerprints the entire path package,
    // including files that cannot affect this normally empty build script.
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=build_test_libs.rs");
    #[cfg(all(feature = "test", unix))]
    {
        println!("cargo:rerun-if-changed=wrapper.cc");
        println!("cargo:rerun-if-changed=wrapper.hh");
        build_test_libs::build_test_libs();
    }
}
