use super::*;

#[test]
fn pagination_exclusive_prefix_seeks_skip_long_duplicate_runs_in_both_directions() {
    let (_dir, index) = index_fixture(
        (0..24_000)
            .map(|i| {
                IndexKey::from(vec![
                    if i / 6000 == 0 {
                        KeyPart::Null
                    } else {
                        KeyPart::String(format!("group-{}", i / 6000))
                    },
                    KeyPart::Int(i),
                ])
            })
            .collect(),
    );
    let index = Arc::new(parking_lot::RwLock::new(index));
    for (part, next, previous) in [
        (KeyPart::Null, Some("group-1"), None),
        (
            KeyPart::String("group-1".into()),
            Some("group-2"),
            Some("NULL"),
        ),
        (KeyPart::String("group-3".into()), None, Some("group-2")),
    ] {
        let bound = IndexBound {
            key: IndexKey::from(vec![part]),
            inclusive: false,
        };
        let hits = index.read().buffer_pool.buffer_stats().hits;
        let mut forward =
            IndexRangeCursor::new(index.clone(), false, Some(bound.clone()), None).unwrap();
        let rows = forward.next_chunk(1).unwrap();
        let label = |key: &IndexKey| match &key.0[0] {
            KeyPart::Null => "NULL".to_string(),
            KeyPart::String(s) => s.clone(),
            _ => panic!("unexpected key"),
        };
        assert_eq!(
            rows.first().map(|(key, _)| label(key)),
            next.map(str::to_string)
        );
        let mut reverse =
            IndexRangeReverseCursor::new(index.clone(), false, None, Some(bound)).unwrap();
        let rows = reverse.next_chunk(1).unwrap();
        assert_eq!(
            rows.first().map(|(key, _)| label(key)),
            previous.map(str::to_string)
        );
        assert!(
            index.read().buffer_pool.buffer_stats().hits - hits < 24,
            "prefix seeks must descend instead of walking a 6000-entry duplicate run"
        );
    }
}

#[test]
fn point_lookup_consumes_the_routed_leaf_without_repinning() {
    let (_dir, index) = index_fixture(
        (0..32)
            .map(|v| IndexKey::from(vec![KeyPart::Int(v)]))
            .collect(),
    );
    let key = IndexKey::from(vec![KeyPart::Int(12)]);
    let expected = RowId {
        page_id: 0,
        slot_id: 12,
    };
    let leaf = index
        .buffer_pool
        .lookup_frame(&index.page_key(index.root_page.load(Ordering::Acquire)))
        .unwrap()
        .unwrap();
    for operation in 0..5 {
        leaf.usage_count.store(0, Ordering::Relaxed);
        let before = index.buffer_pool.buffer_stats().hits;
        match operation {
            0 => assert_eq!(index.get_unique_one(&key).unwrap(), Some(expected)),
            1 => assert_eq!(index.get(&key, true).unwrap(), vec![expected]),
            2 => assert_eq!(index.prefix(&key, true).unwrap(), vec![expected]),
            3 => assert_eq!(
                index.get_entries(&key, true).unwrap(),
                vec![(key.clone(), expected)]
            ),
            _ => assert_eq!(
                index.prefix_entries(&key, true).unwrap(),
                vec![(key.clone(), expected)]
            ),
        }
        assert_eq!(
            index.buffer_pool.buffer_stats().hits - before,
            1,
            "a one-page tree should need only one buffer acquisition per lookup"
        );
        assert_eq!(
            leaf.usage_count.load(Ordering::Relaxed),
            2,
            "pin reuse must preserve the routing and consumption CLOCK accesses"
        );
        assert_eq!(index.buffer_pool.snapshot().pinned_pages, 0);
    }
}

fn index_fixture(keys: Vec<IndexKey>) -> (tempfile::TempDir, IndexFile) {
    index_fixture_with_durability(keys, DurabilityMode::Memory)
}

fn index_fixture_with_durability(
    keys: Vec<IndexKey>,
    durability: DurabilityMode,
) -> (tempfile::TempDir, IndexFile) {
    let dir = tempfile::tempdir().unwrap();
    let log = Arc::new(parking_lot::Mutex::new(
        LogManager::open(dir.path()).unwrap(),
    ));
    let pool = BufferPool::new(
        1024,
        log.clone(),
        durability,
        Duration::from_millis(DEFAULT_LOCK_WAIT_MS),
    );
    let index =
        IndexFile::open_with_durability(dir.path().join("lookup.idx"), log, durability, pool)
            .unwrap();
    let mut entries: Vec<_> = keys
        .into_iter()
        .enumerate()
        .map(|(i, key)| IndexEntry {
            key,
            row_id: RowId {
                page_id: (i / 32) as u32,
                slot_id: (i % 32) as u16,
            },
        })
        .collect();
    entries.sort();
    index.bulk_load_sorted(1, entries).unwrap();
    (dir, index)
}

// Process-level A/B: run this exact ignored test with old/new binaries, and
// with WB_INLJ_ENABLE_ROUTED_BATCH_LOOKUP=0 to isolate the environment cache.
// Setup, key construction, warmup and thread creation are outside timing.
#[test]
#[ignore = "release microbenchmark; run explicitly with --nocapture"]
fn small_batch_lookup_benchmark() {
    use std::hint::black_box;
    for rows in [32, 20_000] {
        for kind in [0, 1] {
            let make = |n: i64| {
                IndexKey::from(if kind == 0 {
                    vec![KeyPart::Int(n)]
                } else {
                    vec![
                        KeyPart::Int(n / 1000),
                        KeyPart::String(format!("key-{n:08}")),
                    ]
                })
            };
            let (_dir, index) = index_fixture((0..rows).map(make).collect());
            for scattered in [false, true] {
                for count in [1, 2, 5, 15, 63, 64, 200] {
                    let probes: Vec<Vec<_>> = (0..16)
                        .map(|offset| {
                            let mut keys: Vec<_> = (0..count)
                                .map(|i| {
                                    let n = if scattered {
                                        (i * 7919 + offset * 101) % (rows + 10)
                                    } else {
                                        (rows / 3 + offset + i) % (rows + 10)
                                    };
                                    make(n)
                                })
                                .collect();
                            keys.sort();
                            keys.dedup();
                            keys
                        })
                        .collect();
                    // Small fixtures intentionally include repeated and missing keys.
                    for keys in &probes {
                        black_box(index.lookup_entries_many_sorted(keys, true, true).unwrap());
                    }
                    for threads in [1, 24] {
                        if threads > 1
                            && (rows == 32
                                || kind != 0
                                || !scattered
                                || ![1, 2, 15, 63].contains(&count))
                        {
                            continue;
                        }
                        let iterations = (2000 / count).max(40) as usize;
                        let mut samples = Vec::new();
                        for _ in 0..5 {
                            let barrier = std::sync::Barrier::new(threads + 1);
                            let elapsed = std::thread::scope(|scope| {
                                for thread in 0..threads {
                                    let (index, probes, barrier) = (&index, &probes, &barrier);
                                    scope.spawn(move || {
                                        barrier.wait();
                                        for i in 0..iterations {
                                            black_box(
                                                index
                                                    .lookup_entries_many_sorted(
                                                        black_box(
                                                            &probes[(i + thread) % probes.len()],
                                                        ),
                                                        true,
                                                        true,
                                                    )
                                                    .unwrap(),
                                            );
                                        }
                                        barrier.wait();
                                    });
                                }
                                let start = Instant::now();
                                barrier.wait();
                                barrier.wait();
                                start.elapsed()
                            });
                            samples.push(elapsed.as_nanos() as f64 / (threads * iterations) as f64);
                        }
                        samples.sort_by(f64::total_cmp);
                        println!("BATCH rows={rows} kind={kind} scattered={scattered} requested={count} actual={} threads={threads} ns={:.1}", probes[0].len(), samples[2]);
                    }
                }
            }
        }
    }
}

fn compare_paths(index: &IndexFile, keys: &[IndexKey], exact: bool, dedup: bool) {
    let _structure = index.structure_lock.read_recursive();
    let fallback = index
        .lookup_entries_many_sorted_fallback(keys, exact, dedup)
        .unwrap();
    let routed = index
        .lookup_entries_many_sorted_routed(keys, exact, dedup, &|_, key, row| (key, row))
        .unwrap();
    let mut scalar = Vec::new();
    let mut seen = dedup.then(crate::util::fast_hash::ah_hash_set);
    for key in keys {
        let found = if exact {
            index.get_entries(key, false)
        } else {
            index.prefix_entries(key, false)
        }
        .unwrap();
        let mut expected_rows = Vec::new();
        let mut row_seen = dedup.then(crate::util::fast_hash::ah_hash_set);
        for (_, row) in &found {
            push_row_id(&mut expected_rows, &mut row_seen, *row);
        }
        let rows = if exact {
            assert_eq!(
                index.get_unique_one(key).unwrap(),
                expected_rows.first().copied()
            );
            index.get(key, dedup).unwrap()
        } else {
            index.prefix(key, dedup).unwrap()
        };
        assert_eq!(rows, expected_rows);
        assert_eq!(index.buffer_pool.snapshot().pinned_pages, 0);
        for (key, row) in found {
            push_index_entry_tuple(&mut scalar, &mut seen, key, row);
        }
    }
    assert_eq!(
        routed, scalar,
        "routed: exact={exact}, dedup={dedup}, keys={keys:?}"
    );
    assert_eq!(fallback, scalar, "fallback: exact={exact}, dedup={dedup}");
    assert_eq!(
        index
            .lookup_entries_many_sorted(keys, exact, dedup)
            .unwrap(),
        scalar
    );
}

fn lookup_key_makers() -> Vec<Box<dyn Fn(i64) -> Vec<KeyPart>>> {
    vec![
        Box::new(|n| vec![KeyPart::Int(n - 100)]),
        Box::new(|n| vec![KeyPart::Int(n * 100_000)]),
        Box::new(|n| vec![KeyPart::UInt((1 << 63) + n as u64)]),
        Box::new(|n| vec![KeyPart::UInt(n as u64 * 100_000)]),
        Box::new(|n| vec![KeyPart::Int(n / 7), KeyPart::Int(n % 7)]),
        Box::new(|n| vec![KeyPart::Date(18_000 + n as i32)]),
        Box::new(|n| vec![KeyPart::DateTime(n * 1_000_000)]),
        Box::new(|n| vec![KeyPart::Time(n * 1_000_000)]),
        Box::new(|n| vec![KeyPart::Year((n % 100) as u8)]),
        Box::new(|n| {
            vec![KeyPart::Decimal {
                value: n as i128 - 100,
                scale: 2,
            }]
        }),
        Box::new(|n| {
            vec![KeyPart::Decimal {
                value: n as i128 * 1_000_000_000,
                scale: 4,
            }]
        }),
        Box::new(|n| {
            vec![KeyPart::DecimalWide {
                value: num_bigint::BigInt::from(n) << 160,
                scale: 20,
            }]
        }),
        Box::new(|n| vec![KeyPart::String(format!("键-{n:08}"))]),
        Box::new(|n| vec![KeyPart::Bytes(n.to_be_bytes().to_vec())]),
        Box::new(|n| {
            vec![KeyPart::CollatedString {
                collation_id: 45,
                value: format!("Été-{n:08}"),
            }]
        }),
        Box::new(|n| vec![KeyPart::Float32(f32_to_order_u32((n - 100) as f32 / 3.0))]),
        Box::new(|n| vec![KeyPart::Float64(f64_to_order_u64((n - 100) as f64 / 7.0))]),
        Box::new(|n| vec![KeyPart::Null, KeyPart::Int(n)]),
        Box::new(|n| vec![KeyPart::Int(n / 7), KeyPart::String(format!("v-{n:08}"))]),
        // More than four parts exercises heap-backed IndexKey storage too.
        Box::new(|n| vec![KeyPart::Int(n); 5]),
    ]
}

#[test]
fn small_batch_lookup_matches_scalar_and_fallback_across_key_types() {
    let makers = lookup_key_makers();
    let mut layouts = std::collections::BTreeSet::new();
    for make in makers {
        let (_dir, index) = index_fixture(
            (0..2400)
                .step_by(2)
                .map(|n| IndexKey::from(make(n)))
                .collect(),
        );
        let page = index.read_page(index.leftmost_leaf().unwrap()).unwrap();
        let IndexPage::Leaf(leaf) = page.as_ref() else {
            unreachable!()
        };
        layouts.insert(leaf.key_layout);
        for count in [0, 1, 2, 3, 5, 15, 31, 63, 64, 65, 200] {
            let mut keys: Vec<_> = (0..count)
                .map(|i| IndexKey::from(make((i * 97) % 2600)))
                .collect();
            keys.sort();
            keys.dedup(); // Match the sorted, unique probes supplied by database callers.
            for dedup in [false, true] {
                compare_paths(&index, &keys, true, dedup);
            }
        }
    }
    for layout in 0..=9 {
        assert!(layouts.contains(&layout), "missing layout {layout}");
    }
}

#[test]
fn small_batch_lookup_spanning_prefixes_duplicates_and_empty_tree() {
    let (_dir, empty) = index_fixture(Vec::new());
    compare_paths(&empty, &[], true, true);
    compare_paths(
        &empty,
        &[
            IndexKey::from(vec![KeyPart::Int(1)]),
            IndexKey::from(vec![KeyPart::Int(2)]),
        ],
        true,
        false,
    );
    let (_dir, mut index) = index_fixture(
        (0..9000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n / 3000), KeyPart::Int(n % 1500)]))
            .collect(),
    );
    for count in [1, 2, 3, 5, 15, 63, 64, 200] {
        for exact in [false, true] {
            let mut keys: Vec<_> = (0..count)
                .map(|i| {
                    IndexKey::from(if exact {
                        vec![KeyPart::Int(i % 5 - 1), KeyPart::Int(i * 137 % 1500)]
                    } else {
                        vec![KeyPart::Int(i % 5 - 1)]
                    })
                })
                .collect();
            keys.sort();
            keys.dedup();
            for dedup in [false, true] {
                compare_paths(&index, &keys, exact, dedup);
            }
        }
    }
    // Mutated pages, deleted records, and missing boundary keys.
    for n in (0..9000).step_by(13) {
        index
            .delete(
                IndexKey::from(vec![KeyPart::Int(n / 3000), KeyPart::Int(n % 1500)]),
                RowId {
                    page_id: (n / 32) as u32,
                    slot_id: (n % 32) as u16,
                },
            )
            .unwrap();
    }
    compare_paths(
        &index,
        &[
            IndexKey::from(vec![KeyPart::Int(0)]),
            IndexKey::from(vec![KeyPart::Int(1)]),
        ],
        false,
        true,
    );
}

#[test]
fn covering_prefixes_keep_duplicate_runs_across_separator_fences() {
    let key_for = |n| {
        IndexKey::from(vec![
            KeyPart::UInt(1),
            KeyPart::UInt((n / 6000) as u64 * 2),
            KeyPart::UInt((n % 1200) as u64),
            KeyPart::UInt(n as u64),
        ])
    };
    let (_dir, mut index) = index_fixture((0..18_000).map(key_for).collect());
    let keys: Vec<_> = (0..=6)
        .map(|anchor| IndexKey::from(vec![KeyPart::UInt(1), KeyPart::UInt(anchor)]))
        .collect();

    for delete in [false, true] {
        if delete {
            for n in (0..18_000).step_by(7) {
                index
                    .delete(
                        key_for(n),
                        RowId {
                            page_id: (n / 32) as u32,
                            slot_id: (n % 32) as u16,
                        },
                    )
                    .unwrap();
            }
        }
        let mut expected: Vec<_> = keys
            .iter()
            .flat_map(|key| index.prefix_entries(key, false).unwrap())
            .collect();
        let (mut actual, _) = index
            .lookup_prefix_entries_many_prefetched(&keys, 18_000)
            .unwrap()
            .unwrap();
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert!(index
            .lookup_prefix_entries_many_prefetched(&keys, 12)
            .unwrap()
            .is_none());
    }
}

#[test]
fn small_batch_lookup_routes_through_multiple_internal_levels() {
    let make = |n| IndexKey::from(vec![KeyPart::String(format!("{n:08}-{}", "x".repeat(200)))]);
    let (_dir, index) = index_fixture((0..20_000).map(make).collect());
    let root = index
        .read_page(index.root_page.load(Ordering::Acquire))
        .unwrap();
    let IndexPage::Internal(root) = root.as_ref() else {
        panic!("expected internal root")
    };
    assert!(matches!(
        index.read_page(root.children[0]).unwrap().as_ref(),
        IndexPage::Internal(_)
    ));
    for count in [2, 5, 15, 63, 64, 200] {
        let mut keys: Vec<_> = (0..count).map(|i| make(i * 7919 % 21_000)).collect();
        keys.sort();
        compare_paths(&index, &keys, true, true);
    }
}

#[test]
fn small_batch_lookup_generic_prefixes_match_scalar() {
    let (_dir, index) = index_fixture(
        (0..9000)
            .map(|n| {
                IndexKey::from(vec![
                    KeyPart::String(format!("prefix-{}", n / 3000)),
                    KeyPart::UInt(n % 1500),
                ])
            })
            .collect(),
    );
    for keys in [
        vec![IndexKey::from(vec![])],
        vec![
            IndexKey::from(vec![KeyPart::String("prefix-0".into())]),
            IndexKey::from(vec![KeyPart::String("prefix-1".into())]),
        ],
        vec![
            IndexKey::from(vec![KeyPart::String("prefix-2".into())]),
            IndexKey::from(vec![KeyPart::String("prefix-3".into())]),
        ],
    ] {
        for dedup in [false, true] {
            compare_paths(&index, &keys, false, dedup);
        }
    }
}

#[test]
fn small_batch_lookup_dense_prefixes_and_shared_rowids() {
    for strings in [false, true] {
        let part = |n: i64| {
            if strings {
                KeyPart::String(format!("prefix-{n:02}"))
            } else {
                KeyPart::Int(n)
            }
        };
        let (_dir, index) = index_fixture(
            (0..32)
                .map(|n| IndexKey::from(vec![part(n / 2), KeyPart::Int(n % 2)]))
                .collect(),
        );
        // Two index keys can refer to the same row, e.g. across versions.
        index
            .insert_with_txn(
                2,
                IndexKey::from(vec![part(7), KeyPart::Int(9)]),
                RowId {
                    page_id: 0,
                    slot_id: 0,
                },
            )
            .unwrap();
        for count in [2, 5, 15, 16, 32, 63] {
            let keys: Vec<_> = (0..count).map(|n| IndexKey::from(vec![part(n)])).collect();
            for dedup in [false, true] {
                compare_paths(&index, &keys, false, dedup);
            }
        }
        // A page-local repeated probe must retain the previous lower bound.
        let keys = vec![
            IndexKey::from(vec![part(0)]),
            IndexKey::from(vec![part(0)]),
            IndexKey::from(vec![part(1)]),
        ];
        for dedup in [false, true] {
            compare_paths(&index, &keys, false, dedup);
        }
    }
}

#[test]
fn root_routing_cache_retires_payload_on_eviction_and_raw_mutation() {
    let (_dir, index) = index_fixture_with_durability(
        (0..6000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
        DurabilityMode::Relaxed,
    );
    let key = IndexKey::from(vec![KeyPart::Int(1234)]);
    let expected = warm_root_routing(&index, &key);
    assert!(expected.is_some());
    let token = index.root_routing.get().unwrap().load_full().unwrap();
    let payload = Arc::downgrade(token.image.load().as_ref().unwrap());
    let page = index.page_key(token.page_id);
    let root = index.buffer_pool.lookup_frame(&page).unwrap().unwrap();
    assert_eq!(root.pin_count.load(Ordering::Acquire), 0);
    root.ref_bit.store(false, Ordering::Release);
    root.usage_count.store(0, Ordering::Release);
    for _ in 0..20 {
        assert_eq!(index.get_unique_one(&key).unwrap(), expected);
    }
    root.refresh_root_routing_reference();
    assert!(root.ref_bit.load(Ordering::Acquire));
    assert_eq!(
        root.usage_count.load(Ordering::Acquire),
        Frame::MAX_NORMAL_USAGE_COUNT
    );
    // A failed/no-op writer must invalidate before receiving mutable bytes.
    {
        let _bytes = root.write_bytes().unwrap();
        assert!(token.image.load().is_none());
    }
    assert!(payload.upgrade().is_none());
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
    let token = index.root_routing.get().unwrap().load_full().unwrap();
    let payload = Arc::downgrade(token.image.load().as_ref().unwrap());
    index.buffer_pool.flush_and_evict_all().unwrap();
    assert!(token.image.load().is_none());
    assert!(payload.upgrade().is_none());
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
    let root = index.buffer_pool.lookup_frame(&page).unwrap().unwrap();
    drop(root.write_bytes().unwrap());
    crate::engine::executor::mem_budget::with_test_effective_memory_limit(1, || {
        assert_eq!(index.get_unique_one(&key).unwrap(), expected);
        assert!(index.root_routing.get().unwrap().load().is_none());
    });
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
    index.buffer_pool.discard_file(&index.file_key).unwrap();
    assert!(index
        .root_routing
        .get()
        .unwrap()
        .load()
        .as_ref()
        .unwrap()
        .image
        .load()
        .is_none());
}

#[test]
fn root_routing_cache_follows_root_replacement_and_small_tree_collapse() {
    let (_dir, mut index) = index_fixture(
        (0..6000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
    );
    let key = IndexKey::from(vec![KeyPart::Int(12)]);
    assert!(warm_root_routing(&index, &key).is_some());
    let old = index.root_routing.get().unwrap().load_full().unwrap();
    index
        .bulk_load_sorted(
            2,
            vec![IndexEntry {
                key: key.clone(),
                row_id: RowId {
                    page_id: 99,
                    slot_id: 1,
                },
            }],
        )
        .unwrap();
    assert_eq!(
        index.get_unique_one(&key).unwrap(),
        Some(RowId {
            page_id: 99,
            slot_id: 1
        })
    );
    assert!(old.image.load().is_none());
    index
        .delete(
            key.clone(),
            RowId {
                page_id: 99,
                slot_id: 1,
            },
        )
        .unwrap();
    assert_eq!(index.get_unique_one(&key).unwrap(), None);
    index
        .insert(
            key.clone(),
            RowId {
                page_id: 100,
                slot_id: 2,
            },
            true,
        )
        .unwrap();
    assert_eq!(
        index.get_unique_one(&key).unwrap(),
        Some(RowId {
            page_id: 100,
            slot_id: 2
        })
    );
}

#[test]
fn root_routing_cache_matches_oracle_across_key_layouts() {
    for make in lookup_key_makers() {
        let keys: Vec<_> = (0..6000).map(|n| IndexKey::from(make(n))).collect();
        let (_dir, index) = index_fixture(keys.clone());
        for n in [0, 17, 999, 3000, 5999] {
            let key = &keys[n];
            let expected: Vec<_> = keys
                .iter()
                .enumerate()
                .filter_map(|(i, k)| {
                    (k == key).then_some(RowId {
                        page_id: (i / 32) as u32,
                        slot_id: (i % 32) as u16,
                    })
                })
                .collect();
            for _ in 0..2 {
                assert_eq!(index.get(key, false).unwrap(), expected);
            }
        }
        assert!(index.root_routing.get().unwrap().load().is_some());
        assert_eq!(index.buffer_pool.snapshot().pinned_pages, 0);
    }
}

#[test]
fn root_routing_cache_readers_race_republication_without_retaining_pins() {
    let (_dir, index) = index_fixture(
        (0..6000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
    );
    let key = IndexKey::from(vec![KeyPart::Int(42)]);
    let expected = warm_root_routing(&index, &key);
    let page = index.page_key(index.root_page.load(Ordering::Acquire));
    let frame = index.buffer_pool.lookup_frame(&page).unwrap().unwrap();
    let index = Arc::new(index);
    let barrier = Arc::new(std::sync::Barrier::new(5));
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let index = Arc::clone(&index);
            let barrier = Arc::clone(&barrier);
            let key = key.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..200 {
                    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
                }
            })
        })
        .collect();
    barrier.wait();
    for _ in 0..200 {
        drop(frame.write_bytes().unwrap());
    }
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(index.buffer_pool.snapshot().pinned_pages, 0);
    index.buffer_pool.discard_file(&index.file_key).unwrap();
    assert!(index
        .root_routing
        .get()
        .unwrap()
        .load()
        .as_ref()
        .unwrap()
        .image
        .load()
        .is_none());
}

fn warm_root_routing(index: &IndexFile, key: &IndexKey) -> Option<RowId> {
    let mut result = None;
    for _ in 0..=ROOT_ROUTING_MIN_READS {
        result = index.get_unique_one(key).unwrap();
    }
    result
}

#[test]
fn root_routing_cache_avoids_copying_single_use_handles() {
    let (_dir, index) = index_fixture(
        (0..6000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
    );
    assert!(index
        .get_unique_one(&IndexKey::from(vec![KeyPart::Int(20)]))
        .unwrap()
        .is_some());
    assert!(index.root_routing.get().is_none());
}

#[test]
fn root_routing_cache_rejects_another_files_same_page_number() {
    let (_a, index) = index_fixture(
        (0..6000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
    );
    let (_b, other) = index_fixture(
        (10000..16000)
            .map(|n| IndexKey::from(vec![KeyPart::Int(n)]))
            .collect(),
    );
    let key = IndexKey::from(vec![KeyPart::Int(1234)]);
    let expected = warm_root_routing(&index, &key);
    let old = index.root_routing.get().unwrap().load_full().unwrap();
    let page = index.root_page.load(Ordering::Acquire);
    assert_eq!(other.root_page.load(Ordering::Acquire), page);
    let unrelated = other.pin_tree_page(page).unwrap();
    index.remember_root_routing(&unrelated).unwrap();
    assert!(Arc::ptr_eq(
        &old,
        &index.root_routing.get().unwrap().load_full().unwrap()
    ));
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
}

#[test]
fn dense_pair_lookup_preserves_first_duplicate_and_sparse_boundaries() {
    let key = |a, b| IndexKey::from(vec![KeyPart::Int(a), KeyPart::Int(b)]);
    // At suffix delta 3 the guessed slot is the second duplicate. A single
    // equality test would skip the first match. The final prefix also wraps
    // back to the smallest suffix on this page.
    let entries: Vec<_> = [(5, -2), (5, -1), (5, 1), (5, 1), (5, 2), (6, -2)]
        .into_iter()
        .enumerate()
        .map(|(i, (a, b))| IndexEntry {
            key: key(a, b),
            row_id: RowId {
                page_id: 7,
                slot_id: i as u16,
            },
        })
        .collect();
    let leaf = IndexLeafPage::new_with_resolved_layout(entries.clone(), None);
    assert_eq!(leaf.key_layout, KEY_LAYOUT_COMPACT_INT2);
    let bytes = encode_index_tree_page(&IndexPage::Leaf(leaf)).unwrap();
    for a in 4..=7 {
        for b in -3..=4 {
            let target = key(a, b);
            let rows: Vec<_> = entries
                .iter()
                .filter(|e| e.key == target)
                .map(|e| e.row_id)
                .collect();
            assert_eq!(lookup_leaf_page_bytes(&bytes, &target).unwrap().rows, rows);
            assert_eq!(
                lookup_leaf_page_bytes_one(&bytes, &target).unwrap().row,
                rows.first().copied()
            );
        }
    }
}

#[test]
fn cached_integer_routes_match_decoded_separators_and_row_id_ties() {
    let row = |page_id, slot_id| RowId { page_id, slot_id };
    for pair in [false, true] {
        for span in [30, 100_000] {
            let key = |n| {
                if pair {
                    IndexKey::from(vec![KeyPart::Int(-7), KeyPart::Int(n)])
                } else {
                    IndexKey::from(vec![KeyPart::Int(n)])
                }
            };
            let keys = [-span, -1, -1, 0, span]
                .into_iter()
                .enumerate()
                .map(|(i, n)| IndexEntry {
                    key: key(n),
                    row_id: row(4, i as u16),
                })
                .collect();
            let page = IndexInternalPage::new_generic(keys, (10..=15).collect());
            let encoded = encode_index_tree_page(&IndexPage::Internal(page.clone())).unwrap();
            let raw = parse_raw_internal_route_page(&encoded).unwrap().unwrap();
            let cached = IntegerRouting::try_build(&raw).unwrap();
            for n in [i64::MIN, -span, -2, -1, 0, 1, span, i64::MAX] {
                for id in [row(0, 0), row(4, 1), row(4, 2), row(u32::MAX, u16::MAX)] {
                    let child_idx = internal_child_index_by_key(&page, &key(n), id);
                    assert_eq!(
                        cached.route(&key(n), id),
                        Some(RawIndexPageRoute::Child {
                            page_id: page.children[child_idx],
                            child_idx,
                        })
                    );
                }
            }
            for parts in [
                vec![KeyPart::Null],
                vec![KeyPart::UInt(1)],
                vec![KeyPart::Int(-7), KeyPart::Null],
                vec![KeyPart::Int(1); if pair { 1 } else { 2 }],
            ] {
                assert!(cached.route(&IndexKey::from(parts), row(0, 0)).is_none());
            }
        }
    }
}

#[test]
fn alternating_subtrees_keep_hot_internal_routes_without_pins() {
    let key =
        |n: usize| IndexKey::from(vec![KeyPart::String(format!("{n:06}{}", "x".repeat(256)))]);
    let (_dir, index) = index_fixture((0..12000).map(key).collect());
    let root = index.root_page.load(Ordering::Acquire);
    let first_child = |key: &IndexKey| {
        let RawIndexPageRoute::Child { page_id, .. } = index
            .route_page_for_key(
                root,
                key,
                RowId {
                    page_id: 0,
                    slot_id: 0,
                },
            )
            .unwrap()
        else {
            panic!("expected at least three tree levels")
        };
        page_id
    };
    let left = key(10);
    let a = first_child(&left);
    let right = (500..12000)
        .step_by(500)
        .map(key)
        .find(|key| first_child(key) != a)
        .unwrap();
    let b = first_child(&right);
    let rows = [
        index.get(&left, false).unwrap(),
        index.get(&right, false).unwrap(),
    ];
    assert_eq!(rows.iter().map(Vec::len).sum::<usize>(), 2);
    for _ in 0..=ROOT_ROUTING_MIN_READS {
        assert_eq!(index.get_unique_one(&left).unwrap(), Some(rows[0][0]));
        assert_eq!(index.get_unique_one(&right).unwrap(), Some(rows[1][0]));
    }
    for page in [a, b] {
        assert!(index.with_cached_root(page, |_| Ok(())).unwrap().is_some());
    }
    assert_eq!(index.buffer_pool.snapshot().pinned_pages, 0);
}

#[test]
fn hot_internal_routing_image_follows_mutation_and_eviction() {
    let (_dir, index) = index_fixture_with_durability(
        (0..12000)
            .map(|n| IndexKey::from(vec![KeyPart::String(format!("{n:06}{}", "x".repeat(256)))]))
            .collect(),
        DurabilityMode::Relaxed,
    );
    let key = IndexKey::from(vec![KeyPart::String(format!("005000{}", "x".repeat(256)))]);
    let expected = warm_root_routing(&index, &key);
    assert!(expected.is_some());
    let token = index
        .internal_routing
        .iter()
        .find_map(|s| s.token.get()?.load_full())
        .unwrap();
    assert_ne!(token.page_id, index.root_page.load(Ordering::Acquire));
    let parent = index
        .buffer_pool
        .lookup_frame(&index.page_key(token.page_id))
        .unwrap()
        .unwrap();
    assert_eq!(parent.pin_count.load(Ordering::Acquire), 0);
    let payload = Arc::downgrade(token.image.load().as_ref().unwrap());
    drop(parent.write_bytes().unwrap());
    assert!(token.image.load().is_none());
    assert!(payload.upgrade().is_none());
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
    let token = index
        .internal_slot(token.page_id)
        .token
        .get()
        .unwrap()
        .load_full()
        .unwrap();
    assert!(token.image.load().is_some());
    index.buffer_pool.flush_and_evict_all().unwrap();
    assert!(token.image.load().is_none());
    assert_eq!(index.get_unique_one(&key).unwrap(), expected);
}

#[test]
fn covering_exact_composite_probes_keep_input_slots_and_row_ids() {
    let key = |n: u64| {
        IndexKey::from(vec![
            KeyPart::UInt(n / 8192),
            KeyPart::Bytes(format!("group-{}", (n / 512) % 3).into_bytes()),
            KeyPart::Int(n as i64 - 8192),
        ])
    };
    let stored = (0..8192).map(|n| key(2 * n)).collect::<Vec<_>>();
    let (_dir, index) = index_fixture(stored);
    let mut requested = (0..16384)
        .step_by(7)
        .map(|n| (key(n), n))
        .collect::<Vec<_>>();
    requested.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    let keys = requested
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    let expected = requested
        .iter()
        .enumerate()
        .filter(|(_, (_, n))| n % 2 == 0)
        .map(|(slot, (_, n))| {
            let stored_slot = n / 2;
            (
                slot as u32,
                RowId {
                    page_id: (stored_slot / 32) as u32,
                    slot_id: (stored_slot % 32) as u16,
                },
            )
        })
        .collect::<Vec<_>>();
    let (mut actual, _) = index
        .lookup_exact_rows_many_prefetched(&keys, expected.len())
        .unwrap()
        .unwrap();
    actual.sort_unstable();
    assert_eq!(actual, expected);
    assert!(index
        .lookup_exact_rows_many_prefetched(&keys, expected.len() - 1)
        .unwrap()
        .is_none());
}

#[test]
fn prefetched_inclusive_ranges_match_sorted_prefix_oracle() {
    let key = |a: u64, b: u64| IndexKey::from(vec![KeyPart::UInt(a), KeyPart::UInt(b)]);
    let keys = (0..20_000)
        .map(|i| key(i / 4000, i % 4000))
        .collect::<Vec<_>>();
    let (_dir, index) = index_fixture(keys.clone());
    let low = vec![key(0, 100), key(0, 200), key(1, 3999), key(3, 5), key(6, 1)];
    let high = vec![
        key(0, 3550),
        key(0, 500),
        IndexKey::from(vec![KeyPart::UInt(2)]),
        key(3, 5),
        key(6, 9),
    ];
    let mut expected = Vec::new();
    for (lo, hi) in low.iter().zip(&high) {
        expected.extend(
            keys.iter()
                .filter(|k| {
                    compare_index_entry_to_lookup_key(k, lo, false) != std::cmp::Ordering::Less
                        && compare_index_entry_to_lookup_key(k, hi, false)
                            != std::cmp::Ordering::Greater
                })
                .cloned(),
        );
    }
    expected.sort();
    let mut got = index
        .lookup_ranges_many(&low, &high, 20_000)
        .unwrap()
        .unwrap()
        .0
        .into_iter()
        .map(|(k, _)| k)
        .collect::<Vec<_>>();
    got.sort();
    assert_eq!(got, expected);
    assert!(index.lookup_ranges_many(&low, &high, 4).unwrap().is_none());
    let mut numeric = index
        .lookup_bounded_unsigned_many::<2>(&low, Some(&high), 20_000)
        .unwrap()
        .unwrap()
        .0
        .into_iter()
        .map(|([a, b], _)| key(a, b))
        .collect::<Vec<_>>();
    numeric.sort();
    assert_eq!(numeric, expected);
}
