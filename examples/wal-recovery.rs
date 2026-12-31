use p3_kvraft::storage::{Store, StoreOptions};
use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::time::Instant;

struct Workload {
    keys: u32,
    rounds: u32,
    value_bytes: usize,
}

impl Workload {
    fn value(&self, key: u32, round: u32) -> Option<Vec<u8>> {
        if (key + round).is_multiple_of(17) {
            return None;
        }
        let mut value = vec![(key ^ round) as u8; self.value_bytes];
        value[..4].copy_from_slice(&key.to_be_bytes());
        value[4..8].copy_from_slice(&round.to_be_bytes());
        Some(value)
    }

    fn record_count(&self) -> u64 {
        u64::from(self.keys) * u64::from(self.rounds)
    }
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let usage = || io::Error::other("usage: wal-recovery <directory> <seed|reopen> <small|large>");
    let path = args.next().ok_or_else(usage)?;
    let path = Path::new(&path);
    let command = args.next().ok_or_else(usage)?;
    let workload = match args.next().as_deref() {
        Some(shape) if shape == "small" => Workload {
            keys: 512,
            rounds: 512,
            value_bytes: 64,
        },
        Some(shape) if shape == "large" => Workload {
            keys: 256,
            rounds: 4,
            value_bytes: 64 * 1024,
        },
        _ => return Err(usage()),
    };
    if args.next().is_some() {
        return Err(usage());
    }

    let options = StoreOptions {
        memtable_bytes: 128 * 1024 * 1024,
        ..StoreOptions::default()
    };
    if command == "seed" {
        fs::create_dir(path)?;
        let store = Store::open(path, options)?;
        for round in 1..=workload.rounds {
            let rows: Vec<_> = (0..workload.keys)
                .map(|key| (key.to_be_bytes().to_vec(), workload.value(key, round)))
                .collect();
            store.apply_batch(&rows)?;
        }
        let stats = store.stats()?;
        assert_eq!(stats.sstable_count, 0);
        assert_eq!(stats.sequence, workload.record_count());
        println!(
            "seeded_records={} wal_bytes={}",
            stats.sequence, stats.wal_bytes
        );
    } else if command == "reopen" {
        if !path.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "seed the fixture first",
            ));
        }
        let started = Instant::now();
        let store = Store::open(path, options)?;
        let elapsed = started.elapsed();
        let stats = store.stats()?;
        assert_eq!(stats.sstable_count, 0);
        assert_eq!(stats.sequence, workload.record_count());
        for key in 0..workload.keys {
            let expected = workload.value(key, workload.rounds);
            assert_eq!(store.get(&key.to_be_bytes())?, expected, "key {key}");
        }
        println!(
            "records={} verified_keys={} value_bytes={} wal_bytes={} wal_backend={} recovery_ms={:.3}",
            stats.sequence,
            workload.keys,
            workload.value_bytes,
            stats.wal_bytes,
            stats.wal_backend,
            elapsed.as_secs_f64() * 1000.0,
        );
    } else {
        return Err(usage());
    }
    Ok(())
}
