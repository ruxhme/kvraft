use p3_kvraft::storage::{Store, StoreOptions};
use std::env;
use std::io;
use std::path::Path;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

const KEYS: usize = 512;
const VALUE_BYTES: usize = 65_536;

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    if !matches!(args.len(), 3..=4) {
        eprintln!("usage: sstable-read-probe <directory> seed");
        eprintln!("       sstable-read-probe <directory> open <iterations>");
        eprintln!("       sstable-read-probe <directory> <workers> <reads>");
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid probe arguments",
        ));
    }
    let path = Path::new(&args[1]);
    let options = StoreOptions {
        memtable_bytes: 64 * 1024 * 1024,
        ..StoreOptions::default()
    };
    let dataset: Vec<_> = (0..KEYS)
        .map(|i| {
            let key = (i as u16).to_be_bytes();
            let mut value = vec![i as u8; VALUE_BYTES];
            value[..2].copy_from_slice(&key);
            (key, value)
        })
        .collect();
    if args[2] == "open" {
        let iterations = positive_count(args.get(3))?;
        let mut elapsed = std::time::Duration::ZERO;
        for i in 0..iterations {
            let started = Instant::now();
            let store = Store::open(path, options)?;
            elapsed += started.elapsed();
            let (key, value) = &dataset[i % KEYS];
            assert_eq!(store.stats()?.sstable_count, 1);
            assert_eq!(store.get(key)?.as_deref(), Some(value.as_slice()));
        }
        show_result("open", 1, iterations, elapsed.as_secs_f64());
        return Ok(());
    }
    if args[2] == "seed" {
        std::fs::create_dir(path)?;
        let store = Store::open(path, options)?;
        for (key, value) in &dataset {
            store.put(key, value)?;
        }
        store.flush()?;
        assert_eq!(store.stats()?.sstable_count, 1);
        return Ok(());
    }

    let workers = positive_count(args.get(2))?;
    let operations = positive_count(args.get(3))?;
    if !operations.is_multiple_of(workers) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "reads must be a multiple of workers",
        ));
    }
    let store = Store::open(path, options)?;
    assert_eq!(store.stats()?.sstable_count, 1);
    for (key, value) in &dataset {
        assert_eq!(store.get(key)?.as_deref(), Some(value.as_slice()));
    }
    let gate = Barrier::new(workers + 1);
    let elapsed = thread::scope(|scope| -> io::Result<_> {
        let mut jobs = Vec::new();
        for worker in 0..workers {
            let store = &store;
            let dataset = &dataset;
            let gate = &gate;
            jobs.push(scope.spawn(move || -> io::Result<()> {
                gate.wait();
                for step in 0..operations / workers {
                    let (key, value) = &dataset[(worker * 47 + step * 73) % KEYS];
                    assert_eq!(store.get(key)?.as_deref(), Some(value.as_slice()));
                }
                Ok(())
            }));
        }
        let started = Instant::now();
        gate.wait();
        for job in jobs {
            job.join().unwrap()?;
        }
        Ok(started.elapsed())
    })?;
    show_result("get", workers, operations, elapsed.as_secs_f64());
    Ok(())
}

fn positive_count(argument: Option<&String>) -> io::Result<usize> {
    argument
        .and_then(|text| text.parse().ok())
        .filter(|count| *count > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "expected a positive count"))
}

fn show_result(operation: &str, workers: usize, operations: usize, seconds: f64) {
    println!(
        "{operation},{workers},{operations},{seconds:.6},{:.2}",
        operations as f64 / seconds
    );
}
