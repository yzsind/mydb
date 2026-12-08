#[test]
fn audit_five_lob_old_generation_cannot_free_copied_chain() {
    for durability in [DurabilityMode::Memory, DurabilityMode::Relaxed] {
        let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
        let db = m4_open_db(dir.path(), durability);
        let id = m3_lob_table(&db);
        let old = db
            .with_overflow_mut(id, |lob| {
                lob.allocate_chain_compressible(b"old physical generation", false)
            })
            .unwrap();
        db.create_table(
            "shadow",
            vec![
                lob_col("id", DataType::Int, true),
                lob_col(
                    "data",
                    DataType::Blob(crate::storage::schema::MEDIUM_LOB_MAX),
                    false,
                ),
            ],
            vec!["id".into()],
            vec![],
        )
        .unwrap();
        let shadow_id = db.table("test.shadow").unwrap().id;
        let new = db
            .with_overflow_mut(shadow_id, |lob| {
                lob.allocate_chain_compressible(b"new physical generation", false)
            })
            .unwrap();
        assert_eq!(old.first_page_id, new.first_page_id);
        assert_ne!(
            old.generation, new.generation,
            "COPY allocation identities must not alias old undo"
        );
        db.with_overflow_mut(shadow_id, |lob| {
            lob.free_chain(old)?;
            assert_eq!(lob.free_count(), 0);
            assert_eq!(lob.read_chain(new)?, b"new physical generation");
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn audit_five_lob_shrink_requires_durable_wal() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    let id = m3_lob_table(&db);
    db.buffer_pool.shutdown_flusher();
    db.with_overflow_mut(id, |lob| {
        let live = lob.allocate_chain_compressible(b"live", false)?;
        let tail = lob.allocate_chain_compressible(&vec![7; OVFL_PAGE_PAYLOAD * 5], false)?;
        lob.free_chain(tail)?;
        assert_eq!(lob.shrink_to_fit(1)?, 5);
        let meta = lob.read_raw_page(0)?;
        assert!(lob.log.lock().durable_lsn() >= crate::wal::page_lsn(&meta));
        assert_eq!(lob.read_chain(live)?, b"live");
        Ok(())
    })
    .unwrap();
}

#[test]
fn audit_five_lob_extent_meta_failure_preserves_free_chain() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    let id = m3_lob_table(&db);
    db.with_overflow_mut(id, |lob| {
        let extent = lob.allocate_chain_compressible(&vec![8; OVFL_PAGE_PAYLOAD * 5], false)?;
        let prefix = lob.allocate_chain_compressible(b"prefix", false)?;
        lob.free_chain(extent)?;
        lob.free_chain(prefix)?;
        let head = lob.free_head;
        FAIL_LOB_META_ONCE.with(|flag| flag.set(true));
        assert!(lob.reserve_chain_pages(5).is_err());
        assert_eq!(lob.free_head, head);
        assert_eq!(lob.free_count, 6);
        assert_eq!(
            lob.count_free_list()?,
            6,
            "failed reservation must not unlink durable free pages"
        );
        let value = vec![9; OVFL_PAGE_PAYLOAD * 5];
        let reused = lob.allocate_chain_compressible(&value, false)?;
        assert_eq!(reused.first_page_id, extent.first_page_id);
        assert_eq!(lob.read_chain(reused)?, value);
        assert_eq!(lob.count_free_list()?, 1);
        Ok(())
    })
    .unwrap();
    db.flush_dirty_data().unwrap();
}

#[test]
fn audit_20261207_failed_lob_chain_returns_every_reserved_page() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    let id = m3_lob_table(&db);
    db.with_overflow_mut(id, |lob| {
        let live = lob.allocate_chain_compressible(b"keep live", false)?;
        let original_pages = lob.page_count;
        for failed_page in [1, 2, 5] {
            FAIL_LOB_CHAIN_PAGE.with(|page| page.set(failed_page));
            assert!(lob
                .allocate_chain_compressible(&vec![8; OVFL_PAGE_PAYLOAD * 5], false)
                .is_err());
            assert_eq!(
                lob.free_count, 5,
                "reservation leaked at page {failed_page}"
            );
            assert_eq!(lob.count_free_list()?, 5);
            assert_eq!(lob.page_count, original_pages + 5);
            assert_eq!(lob.read_chain(live)?, b"keep live");
        }
        let value = vec![9; OVFL_PAGE_PAYLOAD * 5];
        let reused = lob.allocate_chain_compressible(&value, false)?;
        assert_eq!(lob.page_count, original_pages + 5);
        assert_eq!(lob.free_count, 0);
        assert_eq!(lob.read_chain(reused)?, value);
        Ok(())
    })
    .unwrap();
    db.flush_dirty_data().unwrap();
}

#[test]
fn release_report_lob_reclaim_survives_queue_loss_and_restart() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let (id, lob, live) = {
        let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
        let id = m3_lob_table(&db);
        let (lob, live) = db
            .with_overflow_mut(id, |ovf| {
                Ok((
                    ovf.allocate_chain_compressible(b"dead chain", false)?,
                    ovf.allocate_chain_compressible(b"live chain", false)?,
                ))
            })
            .unwrap();
        db.enqueue_lob_reclaim(LobReclaimEntry {
            table_id: id,
            lob,
            attempts: 1,
        });
        db.lob_reclaim_queue
            .lock()
            .as_mut()
            .unwrap()
            .entries
            .clear();
        db.flush_dirty_data().unwrap();
        (id, lob, live)
    };
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    db.retry_lob_reclaims();
    db.with_overflow_mut(id, |ovf| {
        assert!(ovf.free_list_contains(lob.first_page_id)?);
        assert_eq!(ovf.read_chain(live)?, b"live chain");
        Ok(())
    })
    .unwrap();
}

#[test]
fn release_report_lob_spool_progresses_without_memory_queue() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    let id = m3_lob_table(&db);
    *db.lob_reclaim_queue.lock() = None;
    let refs = db
        .with_overflow_mut(id, |ovf| {
            (0..70)
                .map(|_| ovf.allocate_chain_compressible(b"retired chain", false))
                .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    let bad = LobReclaimEntry {
        table_id: id,
        lob: LobRef {
            first_page_id: 999999,
            last_page_id: 999999,
            total_len: 1,
            generation: 1,
        },
        attempts: u8::MAX,
    };
    db.enqueue_lob_reclaim(bad);
    for lob in &refs {
        db.enqueue_lob_reclaim(LobReclaimEntry {
            table_id: id,
            lob: *lob,
            attempts: u8::MAX,
        });
    }
    for _ in 0..4 {
        db.retry_lob_reclaims();
    }
    assert!(
        db.lob_reclaim_path(&bad).exists(),
        "failed intent must remain durable"
    );
    db.with_overflow_mut(id, |ovf| {
        for lob in &refs {
            assert!(ovf.free_list_contains(lob.first_page_id)?);
        }
        Ok(())
    })
    .unwrap();
    for lob in &refs {
        let entry = LobReclaimEntry {
            table_id: id,
            lob: *lob,
            attempts: 1,
        };
        assert!(
            !db.lob_reclaim_path(&entry).exists(),
            "completed intent must be retired"
        );
    }
}

#[test]
fn release_report_lob_failed_intent_publication_cannot_be_checkpointed_away() {
    let dir = tempfile::tempdir_in(crate::util::file::test_temp_dir()).unwrap();
    let (entry, path) = {
        let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
        let id = m3_lob_table(&db);
        let entry = LobReclaimEntry {
            table_id: id,
            lob: LobRef {
                first_page_id: 999999,
                last_page_id: 999999,
                total_len: 1,
                generation: 1,
            },
            attempts: 1,
        };
        let path = db.lob_reclaim_path(&entry);
        // Force publication to fail after the system FileCreate is durable.
        std::fs::create_dir_all(path.with_extension("tmp")).unwrap();
        db.enqueue_lob_reclaim(entry);
        assert!(
            !db.is_operational(),
            "failed publication requires restart recovery"
        );
        assert!(
            db.checkpoint().is_err(),
            "unpublished intent must block checkpoint"
        );
        assert!(!path.exists());
        std::fs::remove_dir(path.with_extension("tmp")).unwrap();
        (entry, path)
    };
    let db = m4_open_db(dir.path(), DurabilityMode::Relaxed);
    assert!(
        path.exists(),
        "checkpoint discarded the unpublished reclaim intent"
    );
    let recovered: LobReclaimEntry = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(recovered.lob, entry.lob);
    assert!(db.lob_reclaim_spool.lock().pending);
}
