use p3_kvraft::storage::{Store, StoreOptions};
use std::fs::{self, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("p3-kvraft-test-{}-{sequence}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn options() -> StoreOptions {
    StoreOptions {
        memtable_bytes: 1024 * 1024,
        compact_after_tables: 8,
    }
}

fn wal_path(directory: &Path) -> PathBuf {
    fs::read_dir(directory)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("wal-") && name.ends_with(".log"))
        })
        .max()
        .expect("active WAL segment")
}

#[test]
fn second_store_open_cannot_overwrite_the_active_wal() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    assert_eq!(store.put(b"a", b"one")?, 1);
    let owner = store.clone();
    drop(store);

    let staged_manifest = directory.path().join("MANIFEST.tmp");
    fs::write(&staged_manifest, b"owned by the first store")?;
    let error = Store::open(directory.path(), options())
        .err()
        .expect("a second writable store must be rejected");
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    assert_eq!(fs::read(staged_manifest)?, b"owned by the first store");
    drop(owner);

    let recovered = Store::open(directory.path(), options())?;
    assert_eq!(recovered.get(b"a")?.as_deref(), Some(b"one".as_slice()));
    assert_eq!(recovered.put(b"b", b"two")?, 2);
    drop(recovered);
    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(b"a")?.as_deref(), Some(b"one".as_slice()));
    assert_eq!(reopened.get(b"b")?.as_deref(), Some(b"two".as_slice()));
    Ok(())
}

#[test]
fn compaction_preserves_disjoint_files_and_removes_deleted_ranges() -> io::Result<()> {
    let directory = TempDir::new();
    let opts = StoreOptions {
        compact_after_tables: 2,
        ..options()
    };
    let store = Store::open(directory.path(), opts)?;
    for key in [b"a", b"b"] {
        store.put(key, key)?;
        store.flush()?;
    }
    let original = fs::read_dir(directory.path())?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with("-L1.sst"))
        .unwrap();
    for key in [b"x", b"z"] {
        store.put(key, key)?;
        store.flush()?;
    }
    assert!(original.exists());
    assert_eq!(store.stats()?.sstable_count, 2);
    for key in [b"x", b"z"] {
        store.delete(key)?;
        store.flush()?;
    }
    assert!(original.exists());
    let stats = store.stats()?;
    assert_eq!(stats.sstable_count, 1);
    assert_eq!(stats.maintenance.flush_count, 6);
    assert_eq!(stats.maintenance.compaction_count, 3);
    assert!(stats.maintenance.compaction_input_bytes > stats.maintenance.compaction_output_bytes);
    drop(store);
    let reopened = Store::open(directory.path(), opts)?;
    assert_eq!(reopened.stats()?.maintenance.compaction_count, 0);
    assert_eq!(
        reopened.scan(b"", None, 10)?,
        vec![
            (b"a".to_vec(), b"a".to_vec()),
            (b"b".to_vec(), b"b".to_vec())
        ]
    );
    for key in [b"a", b"b"] {
        reopened.delete(key)?;
        reopened.flush()?;
    }
    assert_eq!(reopened.stats()?.sstable_count, 0);
    drop(reopened);
    let empty = Store::open(directory.path(), opts)?;
    assert_eq!(empty.stats()?.sequence, 8);
    assert!(empty.scan(b"", None, 10)?.is_empty());
    Ok(())
}

#[test]
fn level_zero_compaction_preserves_level_one_files_in_gaps() -> io::Result<()> {
    let directory = TempDir::new();
    let opts = StoreOptions {
        compact_after_tables: 2,
        ..options()
    };
    let store = Store::open(directory.path(), opts)?;
    for key in [b"m", b"n"] {
        store.put(key, key)?;
        store.flush()?;
    }
    let middle = fs::read_dir(directory.path())?
        .collect::<io::Result<Vec<_>>>()?
        .into_iter()
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with("-L1.sst"))
        .expect("the middle range has compacted to Level 1");

    for key in [b"a", b"z"] {
        store.put(key, key)?;
        store.flush()?;
    }
    assert!(middle.exists());
    assert_eq!(store.stats()?.sstable_count, 3);
    store.delete(b"a")?;
    store.flush()?;
    store.put(b"z", b"updated")?;
    store.flush()?;
    assert!(middle.exists());
    assert_eq!(store.stats()?.sstable_count, 2);
    drop(store);

    let reopened = Store::open(directory.path(), opts)?;
    assert_eq!(
        reopened.scan(b"", None, 10)?,
        vec![
            (b"m".to_vec(), b"m".to_vec()),
            (b"n".to_vec(), b"n".to_vec()),
            (b"z".to_vec(), b"updated".to_vec()),
        ]
    );
    assert_eq!(reopened.get(b"a")?, None);
    Ok(())
}

#[test]
fn split_compaction_reopens_and_resolves_updates_on_both_sides() -> io::Result<()> {
    let directory = TempDir::new();
    let opts = StoreOptions {
        compact_after_tables: 2,
        ..options()
    };
    let store = Store::open(directory.path(), opts)?;
    let large = vec![42; 2 * 1024 * 1024];
    for key in [b"left", b"rght"] {
        store.put(key, &large)?;
        store.flush()?;
    }
    assert_eq!(store.stats()?.sstable_count, 2);
    assert!(!store.stats()?.compaction_failed);
    drop(store);
    let reopened = Store::open(directory.path(), opts)?;
    assert_eq!(reopened.get(b"left")?.as_ref(), Some(&large));
    assert_eq!(reopened.get(b"rght")?.as_ref(), Some(&large));
    reopened.delete(b"left")?;
    reopened.flush()?;
    reopened.put(b"rght", b"new")?;
    reopened.flush()?;
    drop(reopened);
    let final_store = Store::open(directory.path(), opts)?;
    assert_eq!(
        final_store.scan(b"", None, 10)?,
        vec![(b"rght".to_vec(), b"new".to_vec())]
    );
    Ok(())
}

#[test]
fn promotion_preserves_deeper_values_and_deletes_across_reopen() -> io::Result<()> {
    let directory = TempDir::new();
    let opts = StoreOptions {
        memtable_bytes: 8 * 1024 * 1024,
        compact_after_tables: 2,
    };
    let store = Store::open(directory.path(), opts)?;
    let value = vec![17; 4 * 1024 * 1024];
    // Ten singleton outputs plus their metadata cross the 40 MiB L1 budget.
    for key in 0..10 {
        store.put(&[key], &value)?;
        store.flush()?;
    }
    let promoted = fs::read_dir(directory.path())?
        .collect::<io::Result<Vec<_>>>()?
        .into_iter()
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with("-L2.sst"))
        .expect("oldest L1 output was promoted");
    assert_eq!(store.stats()?.maintenance.compaction_count, 6);
    assert_eq!(store.get(&[0])?.as_ref(), Some(&value));
    // The L0 merge must leave a tombstone over key 0 in the promoted file.
    store.delete(&[0])?;
    store.flush()?;
    store.put(&[0, 1], b"marker")?;
    store.flush()?;
    assert!(promoted.exists());
    assert_eq!(store.get(&[0])?, None);
    drop(store);
    let store = Store::open(directory.path(), opts)?;
    let rows = vec![(vec![0, 1], b"marker".to_vec())];
    assert_eq!(store.scan(&[0], Some(&[1]), 2)?, rows);
    assert_eq!(store.get(&[9])?.as_ref(), Some(&value));
    store.compact()?;
    assert!(!promoted.exists());
    drop(store);
    let reopened = Store::open(directory.path(), opts)?;
    assert_eq!(reopened.get(&[0])?, None);
    assert_eq!(reopened.scan(&[0], Some(&[1]), 2)?, rows);
    assert_eq!(reopened.stats()?.sequence, 12);
    Ok(())
}

#[test]
fn wal_recovers_records_and_truncates_an_incomplete_tail() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"alpha", b"one")?;
    store.put(b"beta", b"two")?;
    let large = vec![17; 96 * 1024];
    store.put(b"large", &large)?;
    let active_wal = wal_path(directory.path());
    let valid_length = fs::metadata(&active_wal)?.len() as usize;
    store.put(b"unfinished", &large)?;
    drop(store);

    let wal = fs::read(&active_wal)?;
    for end in [valid_length + 3, valid_length + 40, wal.len() - 1] {
        fs::write(&active_wal, &wal[..end])?;
        let recovered = Store::open(directory.path(), options())?;
        assert_eq!(recovered.get(b"alpha")?, Some(b"one".to_vec()));
        assert_eq!(recovered.get(b"beta")?, Some(b"two".to_vec()));
        assert_eq!(recovered.get(b"large")?.as_ref(), Some(&large));
        assert_eq!(recovered.get(b"unfinished")?, None);
        assert_eq!(fs::metadata(&active_wal)?.len(), valid_length as u64);
        assert_eq!(recovered.put(b"gamma", b"three")?, 4);
        drop(recovered);

        let reopened = Store::open(directory.path(), options())?;
        assert_eq!(reopened.get(b"gamma")?, Some(b"three".to_vec()));
        assert_eq!(reopened.get(b"unfinished")?, None);
    }
    Ok(())
}

#[test]
fn wal_checksums_checkpointed_segments_before_skipping_their_records() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"deleted", b"old")?;
    let retired_path = wal_path(directory.path());
    let mut retired_segment = fs::read(&retired_path)?;
    store.delete(b"deleted")?;
    store.flush()?;
    store.put(b"live", b"new")?;
    drop(store);

    // A retired segment can still exist after a crash following publication.
    fs::write(&retired_path, &retired_segment)?;
    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(b"deleted")?, None);
    assert_eq!(reopened.get(b"live")?, Some(b"new".to_vec()));
    assert_eq!(reopened.stats()?.sequence, 3);
    drop(reopened);

    *retired_segment.last_mut().unwrap() ^= 1;
    fs::write(&retired_path, &retired_segment)?;
    let error = Store::open(directory.path(), options()).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("checksum"));
    assert_eq!(fs::read(&retired_path)?, retired_segment);
    Ok(())
}

#[test]
fn wal_checksum_corruption_is_rejected() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"key", b"value")?;
    let active_wal = wal_path(directory.path());
    drop(store);

    let mut file = OpenOptions::new().read(true).write(true).open(active_wal)?;
    file.seek(SeekFrom::End(-1))?;
    let mut byte = [0u8; 1];
    use std::io::Read;
    file.read_exact(&mut byte)?;
    file.seek(SeekFrom::End(-1))?;
    file.write_all(&[byte[0] ^ 0xff])?;
    file.sync_all()?;

    let error = Store::open(directory.path(), options()).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("checksum"));
    Ok(())
}

#[test]
fn flush_compaction_and_reopen_preserve_tombstones() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(
        directory.path(),
        StoreOptions {
            memtable_bytes: 1,
            compact_after_tables: 100,
        },
    )?;
    store.put(b"keep", b"value")?;
    store.put(b"gone", b"old")?;
    store.flush()?;
    store.put(b"gone", b"new")?;
    store.delete(b"gone")?;
    store.flush()?;
    store.compact()?;

    assert_eq!(store.get(b"keep")?, Some(b"value".to_vec()));
    assert_eq!(store.get(b"gone")?, None);
    assert_eq!(store.stats()?.sstable_count, 1);
    drop(store);

    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(b"keep")?, Some(b"value".to_vec()));
    assert_eq!(reopened.get(b"gone")?, None);
    Ok(())
}

#[test]
fn replacing_with_snapshot_removes_stale_keys_and_recovers_atomically() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"stale", b"old")?;
    store.put(b"shared", b"before")?;
    store.flush()?;

    store.replace_with_snapshot(&[
        (b"shared".to_vec(), b"after".to_vec()),
        (b"snapshot-only".to_vec(), b"present".to_vec()),
    ])?;
    assert_eq!(store.get(b"stale")?, None);
    assert_eq!(store.get(b"shared")?, Some(b"after".to_vec()));
    assert_eq!(store.stats()?.sstable_count, 1);
    let active_table_files = fs::read_dir(directory.path())?
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
        .count();
    assert_eq!(active_table_files, 1);
    drop(store);

    let recovered = Store::open(directory.path(), options())?;
    assert_eq!(recovered.get(b"stale")?, None);
    assert_eq!(recovered.get(b"shared")?, Some(b"after".to_vec()));
    assert_eq!(recovered.get(b"snapshot-only")?, Some(b"present".to_vec()));
    Ok(())
}

#[test]
fn scans_merge_active_and_flushed_keys_in_order() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"a", b"1")?;
    store.put(b"ab", b"2")?;
    store.put(b"b", b"3")?;
    store.flush()?;
    store.put(b"ac", b"4")?;

    assert_eq!(
        store.scan(b"a", Some(b"b"), 10)?,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"ab".to_vec(), b"2".to_vec()),
            (b"ac".to_vec(), b"4".to_vec())
        ]
    );
    assert_eq!(
        store.scan(b"", None, 10)?,
        vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"ab".to_vec(), b"2".to_vec()),
            (b"ac".to_vec(), b"4".to_vec()),
            (b"b".to_vec(), b"3".to_vec())
        ]
    );
    Ok(())
}

#[test]
fn sstable_byte_blocks_handle_exact_fit_oversize_and_bad_index() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    let sizes = [8192 - 26, 8192 - 26, 1, 20_000, 4];
    for (i, size) in sizes.iter().enumerate() {
        store.put(&[i as u8], &vec![7; *size])?;
    }
    store.flush()?;
    drop(store);
    let path = directory.path().join("table-00000000000000000001-L0.sst");
    let mut bytes = fs::read(&path)?;
    assert_eq!(&bytes[..8], b"P3SST002");
    let footer = bytes.len() - 24;
    let index = u64::from_be_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    assert_eq!(&bytes[index..index + 8], &4u64.to_be_bytes());
    let reopened = Store::open(directory.path(), options())?;
    for (i, size) in sizes.iter().enumerate() {
        assert_eq!(reopened.get(&[i as u8])?, Some(vec![7; *size]));
    }
    assert_eq!(reopened.scan(&[1], Some(&[4]), 10)?.len(), 3);
    drop(reopened);
    // Shift the second indexed offset by one byte within the data area.
    bytes[index + 8 + 13 + 12] ^= 1;
    fs::write(path, bytes)?;
    let err = Store::open(directory.path(), options()).err().unwrap();
    assert!(err.to_string().contains("sparse index"));
    Ok(())
}

#[test]
fn concurrent_sstable_reads_keep_independent_offsets() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    let value = |key: u8| vec![key; if key.is_multiple_of(2) { 65_536 } else { 64 }];
    const KEYS: u8 = 24;
    for key in 0..KEYS {
        store.put(&[key], &value(key))?;
    }
    store.flush()?;
    drop(store);

    let store = Store::open(directory.path(), options())?;
    let start = std::sync::Barrier::new(6);
    thread::scope(|scope| -> io::Result<()> {
        let mut readers = Vec::new();
        for worker in 0..6 {
            let store = &store;
            let start = &start;
            readers.push(scope.spawn(move || -> io::Result<()> {
                start.wait();
                for step in 0..2 * KEYS {
                    let key = (worker * 4 + step) % KEYS;
                    let end = (key + 3).min(KEYS);
                    assert_eq!(store.get(&[key])?, Some(value(key)));
                    let expected = (key..end)
                        .map(|key| (vec![key], value(key)))
                        .collect::<Vec<_>>();
                    assert_eq!(store.scan(&[key], Some(&[end]), 3)?, expected);
                }
                Ok(())
            }));
        }
        for reader in readers {
            reader.join().unwrap()?;
        }
        Ok(())
    })
}

#[test]
fn buffered_sstable_reads_detect_record_corruption_after_open() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    store.put(b"a", b"first")?;
    store.put(b"b", b"second")?;
    store.flush()?;
    assert_eq!(store.get(b"b")?, Some(b"second".to_vec()));
    assert_eq!(
        store.scan(b"b", None, 1)?,
        vec![(b"b".to_vec(), b"second".to_vec())]
    );

    let path = directory.path().join("table-00000000000000000001-L0.sst");
    let mut file = OpenOptions::new().write(true).open(path)?;
    let header = 25;
    let value_offset = 4 + 17 + 1;
    file.seek(SeekFrom::Start(header + value_offset))?;
    file.write_all(b"F")?;
    assert!(
        store
            .get(b"b")
            .unwrap_err()
            .to_string()
            .contains("checksum"),
        "a corrupt preceding record must fail the point lookup"
    );
    assert!(
        store
            .scan(b"b", None, 1)
            .unwrap_err()
            .to_string()
            .contains("checksum")
    );
    Ok(())
}

#[test]
fn oversized_sstable_records_are_validated_on_lookup_and_reopen() -> io::Result<()> {
    for size in [65_536, 256 * 1024] {
        let directory = TempDir::new();
        let store = Store::open(directory.path(), options())?;
        let value = vec![17; size];
        store.put(b"k", &value)?;
        store.flush()?;
        drop(store);

        let store = Store::open(directory.path(), options())?;
        assert_eq!(store.get(b"k")?, Some(value));
        let path = directory.path().join("table-00000000000000000001-L0.sst");
        let mut file = OpenOptions::new().write(true).open(path)?;
        // Leave the frame shape intact and change its final payload byte.
        let value_start = 25 + 4 + 17 + 1;
        file.seek(SeekFrom::Start(value_start + size as u64 - 1))?;
        file.write_all(&[18])?;
        assert!(
            store
                .get(b"k")
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );
        drop(store);
        let error = Store::open(directory.path(), options()).err().unwrap();
        assert!(error.to_string().contains("checksum"));
    }
    Ok(())
}

#[test]
fn legacy_stride_tables_merge_with_byte_blocks() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    for key in 0..40u8 {
        store.put(&[key], &[key])?;
    }
    store.flush()?;
    drop(store);
    // With small rows the two formats share the same 32-row index layout.
    let path = directory.path().join("table-00000000000000000001-L0.sst");
    OpenOptions::new()
        .write(true)
        .open(path)?
        .write_all(b"P3SST001")?;
    let store = Store::open(directory.path(), options())?;
    assert_eq!(store.get(&[32])?, Some(vec![32]));
    store.delete(&[31])?;
    store.put(&[32], &vec![42; 20_000])?;
    store.compact()?;
    drop(store);
    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(&[31])?, None);
    assert_eq!(reopened.get(&[32])?, Some(vec![42; 20_000]));
    assert_eq!(reopened.scan(b"", None, 50)?.len(), 39);
    Ok(())
}

#[test]
fn range_scans_respect_sparse_index_stride_boundaries() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    for index in 0..96 {
        store.put(
            format!("item-{index:03}").as_bytes(),
            format!("value-{index:03}").as_bytes(),
        )?;
    }
    store.flush()?;

    let rows = store.scan(b"item-031", Some(b"item-035"), 100)?;
    assert_eq!(
        rows,
        (31..35)
            .map(|index| (
                format!("item-{index:03}").into_bytes(),
                format!("value-{index:03}").into_bytes(),
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        store.scan(b"item-032", Some(b"item-032"), 10)?,
        Vec::<(Vec<u8>, Vec<u8>)>::new()
    );
    assert_eq!(
        store.scan(b"item-034", Some(b"item-032"), 10)?,
        Vec::<(Vec<u8>, Vec<u8>)>::new()
    );
    assert_eq!(
        store.scan(b"item-032", Some(b"item-033"), 10)?,
        vec![(b"item-032".to_vec(), b"value-032".to_vec())]
    );
    Ok(())
}

#[test]
fn range_scan_merges_versions_tombstones_and_limit() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;

    store.put(b"a", b"old-a")?;
    store.put(b"b", b"old-b")?;
    store.put(b"c", b"old-c")?;
    store.flush()?;

    store.put(b"a", b"new-a")?;
    store.delete(b"b")?;
    store.put(b"d", b"new-d")?;
    store.flush()?;
    store.put(b"e", b"active-e")?;

    assert_eq!(
        store.scan(b"a", None, 2)?,
        vec![
            (b"a".to_vec(), b"new-a".to_vec()),
            (b"c".to_vec(), b"old-c".to_vec()),
        ]
    );
    assert_eq!(
        store.scan(b"a", Some(b"e"), 10)?,
        vec![
            (b"a".to_vec(), b"new-a".to_vec()),
            (b"c".to_vec(), b"old-c".to_vec()),
            (b"d".to_vec(), b"new-d".to_vec()),
        ]
    );
    Ok(())
}

#[test]
fn concurrent_same_key_writes_keep_the_highest_sequence() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Arc::new(Store::open(directory.path(), options())?);
    let expected = Arc::new(Mutex::new((0u64, Vec::new())));
    thread::scope(|scope| {
        for worker in 0..4 {
            let store = Arc::clone(&store);
            let expected = Arc::clone(&expected);
            scope.spawn(move || {
                for operation in 0..16 {
                    let value = format!("{worker}:{operation}").into_bytes();
                    let sequence = store.put(b"shared", &value).unwrap();
                    let mut highest = expected.lock().unwrap();
                    if sequence > highest.0 {
                        *highest = (sequence, value);
                    }
                }
            });
        }
    });
    let stats = store.stats()?;
    assert_eq!(stats.wal_records_synced, 64);
    assert!(stats.wal_write_syncs > 0 && stats.wal_write_syncs <= 64);
    store.flush()?;
    let expected_value = expected.lock().unwrap().1.clone();
    assert_eq!(store.get(b"shared")?, Some(expected_value.clone()));
    drop(store);

    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(b"shared")?, Some(expected_value));
    Ok(())
}

#[test]
fn apply_batch_syncs_and_recovers_all_records() -> io::Result<()> {
    let directory = TempDir::new();
    let store = Store::open(directory.path(), options())?;
    let operations = vec![
        (b"batch-a".to_vec(), Some(b"one".to_vec())),
        (b"batch-b".to_vec(), Some(b"two".to_vec())),
        (b"batch-c".to_vec(), None),
    ];
    store.apply_batch(&operations)?;
    let stats = store.stats()?;
    assert_eq!(stats.wal_records_synced, operations.len() as u64);
    assert!(stats.wal_write_syncs > 0 && stats.wal_write_syncs <= operations.len() as u64);
    assert_eq!(
        stats.wal_bytes,
        fs::metadata(wal_path(directory.path()))?.len()
    );
    assert_eq!(store.get(b"batch-a")?, Some(b"one".to_vec()));
    assert_eq!(store.get(b"batch-b")?, Some(b"two".to_vec()));
    assert_eq!(store.get(b"batch-c")?, None);
    drop(store);

    let reopened = Store::open(directory.path(), options())?;
    assert_eq!(reopened.get(b"batch-a")?, Some(b"one".to_vec()));
    assert_eq!(reopened.get(b"batch-b")?, Some(b"two".to_vec()));
    assert_eq!(reopened.get(b"batch-c")?, None);
    assert_eq!(reopened.stats()?.wal_bytes, stats.wal_bytes);
    reopened.flush()?;
    assert_eq!(reopened.stats()?.wal_bytes, 0);
    reopened.put(b"rotated", b"value")?;
    assert_eq!(
        reopened.stats()?.wal_bytes,
        fs::metadata(wal_path(directory.path()))?.len()
    );
    Ok(())
}
