use p3_kvraft::storage::{Store, StoreOptions};
use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

const WORKERS: usize = 8;
const KEYS_PER_WORKER: usize = 64;
const OPERATIONS_PER_WORKER: usize = 640;
const VALUE_BYTES: usize = 64 * 1024;

fn key(worker: usize, slot: usize) -> [u8; 2] {
    ((worker * KEYS_PER_WORKER + slot) as u16).to_be_bytes()
}

fn fill(value: &mut [u8], key: [u8; 2], version: usize) {
    value.fill((version as u8) ^ key[1]);
    value[..2].copy_from_slice(&key);
    value[2..6].copy_from_slice(&(version as u32).to_be_bytes());
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let usage = || {
        io::Error::other(
            "usage: compaction-pressure <new data directory> [promotion|sparse|tombstones]",
        )
    };
    let path = args.next().ok_or_else(usage)?;
    let path = Path::new(&path);
    let probe: fn(&Path) -> io::Result<()> = match args.next().as_deref() {
        Some(mode) if mode == "promotion" => measure_flush_during_promotion,
        Some(mode) if mode == "sparse" => measure_sparse_compaction,
        Some(mode) if mode == "tombstones" => measure_tombstone_reclamation,
        None => measure_sustained_writes,
        _ => return Err(usage()),
    };
    if args.next().is_some() {
        return Err(usage());
    }
    fs::create_dir(path)?;
    probe(path)
}

fn tombstone_probe_key(region: u8, row: u16) -> Vec<u8> {
    let mut key = vec![0; 512];
    key[0] = region;
    key[1..3].copy_from_slice(&row.to_be_bytes());
    key
}

fn measure_tombstone_reclamation(path: &Path) -> io::Result<()> {
    const DEEP_ROWS: u16 = 672;
    const ROWS_PER_BATCH: u16 = 512;
    let options = StoreOptions {
        memtable_bytes: 2 * 1024 * 1024,
        compact_after_tables: 4,
    };
    let store = Store::open(path, options)?;
    // A 42 MiB snapshot crosses the Level 1 budget. Promotion leaves the
    // middle region in Level 2 while later edge writes stay in Level 1.
    let middle: Vec<_> = (0..DEEP_ROWS)
        .map(|row| {
            let mut value = vec![0; VALUE_BYTES];
            fill(&mut value, row.to_be_bytes(), 0);
            (tombstone_probe_key(1, row), value)
        })
        .collect();
    store.replace_with_snapshot(&middle)?;
    wait_before_deadline(|| Ok(store.stats()?.maintenance.compaction_count == 1))?;

    let edge_batches: Vec<Vec<_>> = [0, 2]
        .into_iter()
        .flat_map(|region| {
            [0, ROWS_PER_BATCH].into_iter().map(move |start| {
                (start..start + ROWS_PER_BATCH)
                    .map(|row| tombstone_probe_key(region, row))
                    .collect()
            })
        })
        .collect();
    for keys in &edge_batches {
        let puts: Vec<_> = keys
            .iter()
            .map(|key| (key.clone(), Some(vec![1; 64])))
            .collect();
        store.apply_batch(&puts)?;
        store.flush()?;
    }

    let before = store.stats()?.maintenance;
    let masked = [&middle[0].0, &middle[middle.len() - 1].0];
    let started = Instant::now();
    for (index, keys) in edge_batches.iter().enumerate() {
        let mut deletes: Vec<_> = keys.iter().map(|key| (key.clone(), None)).collect();
        if index == 0 || index == edge_batches.len() - 1 {
            deletes.push((masked[usize::from(index != 0)].clone(), None));
        }
        store.apply_batch(&deletes)?;
        store.flush()?;
    }
    let elapsed = started.elapsed();
    let stats = store.stats()?;
    assert_eq!(
        stats.maintenance.compaction_count - before.compaction_count,
        1
    );
    drop(store);

    let reopened = Store::open(path, options)?;
    for key in edge_batches.iter().flatten() {
        assert_eq!(reopened.get(key)?, None);
    }
    for (key, value) in &middle {
        let expected = (!masked.contains(&key)).then_some(value.as_slice());
        assert_eq!(reopened.get(key)?.as_deref(), expected);
    }
    let removed = edge_batches.len() * usize::from(ROWS_PER_BATCH) + masked.len();
    println!(
        concat!(
            "deleted_keys={} verified_keys={} wal_backend={} elapsed_ms={:.3} ",
            "compaction_ms={:.3} compaction_input_bytes={} compaction_output_bytes={}"
        ),
        removed,
        removed + middle.len() - masked.len(),
        stats.wal_backend,
        millis(elapsed),
        (stats.maintenance.compaction_micros - before.compaction_micros) as f64 / 1000.0,
        stats.maintenance.compaction_input_bytes - before.compaction_input_bytes,
        stats.maintenance.compaction_output_bytes - before.compaction_output_bytes,
    );
    Ok(())
}

fn measure_sparse_compaction(path: &Path) -> io::Result<()> {
    const MIDDLE_KEYS: u16 = 512;
    const ROUNDS: usize = 16;
    const EDGE_KEYS: [[u8; 2]; 2] = [0u16.to_be_bytes(), u16::MAX.to_be_bytes()];
    let options = StoreOptions {
        memtable_bytes: 2 * 1024 * 1024,
        compact_after_tables: 4,
    };
    let store = Store::open(path, options)?;
    let seed = (1..=MIDDLE_KEYS)
        .map(|n| {
            let key = n.to_be_bytes();
            let mut value = vec![0; VALUE_BYTES];
            fill(&mut value, key, 0);
            (key.to_vec(), value)
        })
        .collect::<Vec<_>>();
    store.replace_with_snapshot(&seed)?;
    let mut value = vec![0; VALUE_BYTES];
    let started = Instant::now();
    for version in 1..=ROUNDS * 2 {
        for key in EDGE_KEYS {
            fill(&mut value, key, version);
            store.put(&key, &value)?;
            store.flush()?;
        }
    }
    let elapsed = started.elapsed();
    let stats = store.stats()?;
    drop(store);

    let reopened = Store::open(path, options)?;
    for (key, expected) in &seed {
        assert_eq!(reopened.get(key)?.as_deref(), Some(expected.as_slice()));
    }
    for key in EDGE_KEYS {
        fill(&mut value, key, ROUNDS * 2);
        assert_eq!(reopened.get(&key)?.as_deref(), Some(value.as_slice()));
    }
    let operations = ROUNDS * 2 * EDGE_KEYS.len();
    println!(
        concat!(
            "sparse_writes={} verified_keys={} value_bytes={} wal_backend={} ",
            "elapsed_ms={:.3} ops_per_s={:.2} flushes={} compactions={} ",
            "compaction_ms={:.3} compaction_input_bytes={} compaction_output_bytes={}"
        ),
        operations,
        usize::from(MIDDLE_KEYS) + EDGE_KEYS.len(),
        VALUE_BYTES,
        stats.wal_backend,
        millis(elapsed),
        operations as f64 / elapsed.as_secs_f64(),
        stats.maintenance.flush_count,
        stats.maintenance.compaction_count,
        stats.maintenance.compaction_micros as f64 / 1000.0,
        stats.maintenance.compaction_input_bytes,
        stats.maintenance.compaction_output_bytes
    );
    Ok(())
}

fn measure_sustained_writes(path: &Path) -> io::Result<()> {
    let options = StoreOptions {
        memtable_bytes: 2 * 1024 * 1024,
        compact_after_tables: 4,
    };
    let store = Store::open(path, options)?;
    let seed: Vec<_> = (0..WORKERS)
        .flat_map(|worker| (0..KEYS_PER_WORKER).map(move |slot| key(worker, slot)))
        .map(|key| {
            let mut value = vec![0; VALUE_BYTES];
            fill(&mut value, key, 0);
            (key.to_vec(), value)
        })
        .collect();
    store.replace_with_snapshot(&seed)?;
    drop(seed);

    let ready = Barrier::new(WORKERS + 1);
    let (started, mut latencies, expected) = thread::scope(|scope| {
        let mut threads = Vec::with_capacity(WORKERS);
        for worker in 0..WORKERS {
            let store = &store;
            let ready = &ready;
            threads.push(scope.spawn(move || -> io::Result<_> {
                let mut value = vec![0; VALUE_BYTES];
                let mut expected = [Some(0); KEYS_PER_WORKER];
                let mut latencies = Vec::with_capacity(OPERATIONS_PER_WORKER);
                ready.wait();
                for version in 1..=OPERATIONS_PER_WORKER {
                    let slot = version * 37 % KEYS_PER_WORKER;
                    let key = key(worker, slot);
                    let started = Instant::now();
                    if (version + worker).is_multiple_of(11) {
                        store.delete(&key)?;
                        expected[slot] = None;
                    } else {
                        fill(&mut value, key, version);
                        store.put(&key, &value)?;
                        expected[slot] = Some(version);
                    }
                    latencies.push(started.elapsed());
                }
                Ok((latencies, expected))
            }));
        }
        let started = Instant::now();
        ready.wait();
        let mut latencies = Vec::with_capacity(WORKERS * OPERATIONS_PER_WORKER);
        let mut expected = Vec::with_capacity(WORKERS);
        for worker in threads {
            let (samples, versions) = worker.join().expect("write worker panicked")?;
            latencies.extend(samples);
            expected.push(versions);
        }
        Ok::<_, io::Error>((started, latencies, expected))
    })?;
    let foreground = started.elapsed();
    store.compact()?;
    let through_compaction = started.elapsed();
    let stats = store.stats()?;
    drop(store);

    let store = Store::open(path, options)?;
    let mut expected_value = vec![0; VALUE_BYTES];
    for (worker, versions) in expected.into_iter().enumerate() {
        for (slot, version) in versions.into_iter().enumerate() {
            let key = key(worker, slot);
            let expected = match version {
                Some(version) => {
                    fill(&mut expected_value, key, version);
                    Some(expected_value.as_slice())
                }
                None => None,
            };
            assert_eq!(store.get(&key)?.as_deref(), expected, "key {key:?}");
        }
    }
    latencies.sort_unstable();
    let percentile =
        |percent: usize| millis(latencies[(latencies.len() * percent).div_ceil(1000) - 1]);
    println!(
        concat!(
            "workers={} operations={} verified_keys={} value_bytes={} wal_backend={} ",
            "ops_per_s={:.2} foreground_ms={:.2} through_compaction_ms={:.2} ",
            "p50_ms={:.3} p99_ms={:.3} p999_ms={:.3} flushes={} compactions={} ",
            "compaction_input_bytes={} compaction_output_bytes={}"
        ),
        WORKERS,
        latencies.len(),
        WORKERS * KEYS_PER_WORKER,
        VALUE_BYTES,
        stats.wal_backend,
        latencies.len() as f64 / foreground.as_secs_f64(),
        millis(foreground),
        millis(through_compaction),
        percentile(500),
        percentile(990),
        percentile(999),
        stats.maintenance.flush_count,
        stats.maintenance.compaction_count,
        stats.maintenance.compaction_input_bytes,
        stats.maintenance.compaction_output_bytes
    );
    Ok(())
}

fn measure_flush_during_promotion(path: &Path) -> io::Result<()> {
    const ROWS: u16 = 2_560;
    let options = StoreOptions {
        memtable_bytes: 32 * 1024,
        ..StoreOptions::default()
    };
    let store = Store::open(path, options)?;
    let seed: Vec<_> = (0..ROWS)
        .map(|row| {
            let key = row.to_be_bytes();
            let mut value = vec![0; VALUE_BYTES];
            fill(&mut value, key, 0);
            (key.to_vec(), value)
        })
        .collect();
    store.replace_with_snapshot(&seed)?;
    drop(seed);

    wait_before_deadline(|| {
        let has_output = fs::read_dir(path)?
            .collect::<io::Result<Vec<_>>>()?
            .iter()
            .any(|entry| entry.file_name().to_string_lossy().ends_with("-L2.sst"));
        Ok(has_output)
    })?;
    let before = store.stats()?.maintenance;
    if before.compaction_count != 0 {
        return Err(io::Error::other(
            "promotion finished before the probe could issue a write",
        ));
    }
    let marker = vec![71; VALUE_BYTES];
    let started = Instant::now();
    store.put(b"flush-marker", &marker)?;
    wait_before_deadline(|| Ok(store.stats()?.maintenance.flush_count > before.flush_count))?;
    let flush_finished = started.elapsed();
    let promoted_at_flush = store.stats()?.maintenance.compaction_count > before.compaction_count;
    wait_before_deadline(|| {
        Ok(store.stats()?.maintenance.compaction_count > before.compaction_count)
    })?;
    let promotion_finished = started.elapsed();
    drop(store);

    let store = Store::open(path, options)?;
    assert_eq!(
        store.get(b"flush-marker")?.as_deref(),
        Some(marker.as_slice())
    );
    let mut expected = vec![0; VALUE_BYTES];
    for row in 0..ROWS {
        let key = row.to_be_bytes();
        fill(&mut expected, key, 0);
        assert_eq!(store.get(&key)?.as_deref(), Some(expected.as_slice()));
    }
    println!(
        "wal_backend={} flush_ms={:.3} promotion_ms={:.3} promotion_published_at_flush={} verified_keys={}",
        store.stats()?.wal_backend,
        millis(flush_finished),
        millis(promotion_finished),
        promoted_at_flush,
        usize::from(ROWS) + 1
    );
    Ok(())
}

fn wait_before_deadline(mut ready: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready()? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "maintenance did not finish",
            ));
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_secs_f64() * 1000.0
}
