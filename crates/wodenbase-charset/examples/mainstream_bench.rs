//! Allocation and throughput probe. Build the same file against the baseline
//! and candidate libraries; run on an otherwise idle machine, in alternation.
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;
use wodenbase_charset::*;

struct CountingAllocator;
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
// SAFETY: Every operation forwards the original pointer and Layout to System.
// Counters neither allocate nor access the allocated memory.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(size as u64, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, size) }
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn bench(name: &str, input_bytes: usize, mut work: impl FnMut()) {
    let iterations = (2_000_000 / input_bytes.max(16)).clamp(500, 20_000);
    for _ in 0..2 {
        for _ in 0..iterations {
            work();
        }
    }
    ALLOCATIONS.store(0, Ordering::Relaxed);
    BYTES.store(0, Ordering::Relaxed);
    COUNTING.store(true, Ordering::Relaxed);
    for _ in 0..iterations {
        work();
    }
    COUNTING.store(false, Ordering::Relaxed);
    let allocations = ALLOCATIONS.load(Ordering::Relaxed) as f64 / iterations as f64;
    let bytes = BYTES.load(Ordering::Relaxed) as f64 / iterations as f64;
    let mut samples = Vec::new();
    for _ in 0..9 {
        let start = Instant::now();
        for _ in 0..iterations {
            work();
        }
        samples.push(start.elapsed().as_nanos() as f64 / iterations as f64);
    }
    samples.sort_by(f64::total_cmp);
    println!("{{\"name\":\"{name}\",\"bytes\":{input_bytes},\"iterations\":{iterations},\"median_ns\":{},\"p95_ns\":{},\"allocations_per_op\":{allocations},\"allocated_bytes_per_op\":{bytes}}}",samples[4],samples[8]);
}

fn main() {
    for size in [16, 64, 256, 4096] {
        for (kind, seed) in [
            ("ascii", "AbcDef0123456789/"),
            ("mixed", "数据/Abcé/中文/测试"),
        ] {
            let text: String = seed
                .chars()
                .cycle()
                .scan(0, |len, ch| {
                    *len += ch.len_utf8();
                    (*len <= size).then_some(ch)
                })
                .collect();
            for charset in ["utf8mb4", "utf8mb3", "ascii", "latin1", "gbk", "gb18030"] {
                if validate_text_for_charset(charset, &text).is_err() {
                    continue;
                }
                let raw = encode_string(charset, &text).unwrap();
                let descriptor = resolve_charset(charset).unwrap();
                bench(
                    &format!("validate/{charset}/{kind}/{size}"),
                    text.len(),
                    || {
                        black_box(
                            validate_text_for_charset(black_box(charset), black_box(&text))
                                .unwrap(),
                        );
                    },
                );
                bench(
                    &format!("validate_bytes/{charset}/{kind}/{size}"),
                    raw.len(),
                    || {
                        black_box(
                            validate_bytes_for_charset(black_box(charset), black_box(&raw))
                                .unwrap(),
                        );
                    },
                );
                bench(
                    &format!("encode/{charset}/{kind}/{size}"),
                    text.len(),
                    || {
                        black_box(encode_string(black_box(charset), black_box(&text)).unwrap());
                    },
                );
                bench(
                    &format!("decode/{charset}/{kind}/{size}"),
                    raw.len(),
                    || {
                        black_box(decode_bytes(black_box(charset), black_box(&raw)).unwrap());
                    },
                );
                bench(
                    &format!("result/{charset}/{kind}/{size}"),
                    text.len(),
                    || {
                        black_box(encode_string_lossy_cow_info(
                            Some(black_box(descriptor)),
                            black_box(&text),
                        ));
                    },
                );
            }
            let other = format!("{text}z");
            for collation in [
                "utf8mb4_0900_ai_ci",
                "utf8mb4_bin",
                "utf8mb4_general_ci",
                "utf8mb4_unicode_ci",
                "ascii_general_ci",
                "gbk_chinese_ci",
                "gb18030_chinese_ci",
                "latin1_swedish_ci",
                "latin1_bin",
                "gbk_bin",
                "gb18030_bin",
            ] {
                let Ok(info) = resolve_collation(collation) else {
                    continue;
                };
                if validate_text_for_charset(info.charset, &text).is_err() {
                    continue;
                }
                bench(
                    &format!("compare/{collation}/{kind}/{size}"),
                    text.len(),
                    || {
                        black_box(compare_strings_for_info(
                            black_box(info),
                            black_box(&text),
                            black_box(&other),
                        ));
                    },
                );
                let mut key = Vec::new();
                bench(
                    &format!("key/{collation}/{kind}/{size}"),
                    text.len(),
                    || {
                        collation_key_for_info_into(
                            black_box(info),
                            black_box(&text),
                            black_box(&mut key),
                        );
                        black_box(&key);
                    },
                );
            }
        }
        let text = "éÀÿµ€".repeat(size / 10 + 1);
        let info = resolve_collation("latin1_swedish_ci").unwrap();
        let other = format!("{text}z");
        bench(
            &format!("compare/latin1_swedish_ci/latin/{size}"),
            text.len(),
            || {
                black_box(compare_strings_for_info(
                    black_box(info),
                    black_box(&text),
                    black_box(&other),
                ));
            },
        );
    }
}
