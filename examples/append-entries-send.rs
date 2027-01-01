use p3_kvraft::protocol::{Message, write_frame};
use p3_kvraft::raft::{Command, LogEntry};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::time::{Duration, Instant};

const ENTRIES: usize = 256;

fn main() -> io::Result<()> {
    let fixture = std::env::args().nth(1);
    let (fixture, value_bytes, frames) = match fixture.as_deref() {
        Some("small") => ("small", 1024, 32),
        Some("large") => ("large", 192 * 1024, 1),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: append-entries-send small|large",
            ));
        }
    };
    let request = Message::AppendEntries {
        term: 1,
        leader_id: 2,
        previous_index: 0,
        previous_term: 0,
        leader_commit: 0,
        entries: (0..ENTRIES)
            .map(|index| LogEntry {
                term: 1,
                command: Command::Put(
                    (index as u64).to_be_bytes().to_vec(),
                    vec![(index % 251) as u8; value_bytes],
                ),
            })
            .collect(),
    };
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut sender = TcpStream::connect(listener.local_addr()?)?;
    sender.set_nodelay(true)?;
    sender.set_read_timeout(Some(Duration::from_secs(10)))?;
    sender.set_write_timeout(Some(Duration::from_secs(10)))?;
    let (receiver, _) = listener.accept()?;
    receiver.set_read_timeout(Some(Duration::from_secs(10)))?;
    let payload_len = 45 + ENTRIES * (25 + value_bytes);
    let receiver = std::thread::spawn(move || receive(receiver, frames, payload_len));
    let started = Instant::now();
    for _ in 0..frames {
        write_frame(&mut sender, &request)?;
    }
    let mut drained = [0u8; 1];
    sender.read_exact(&mut drained)?;
    let elapsed = started.elapsed();
    let peak_rss_kib = peak_rss_kib()?;
    // Verify a second pass so hashing can't pace the socket during the timed pass.
    for _ in 0..frames {
        write_frame(&mut sender, &request)?;
    }
    sender.shutdown(Shutdown::Write)?;
    let digest = receiver
        .join()
        .map_err(|_| io::Error::other("benchmark receiver panicked"))??;
    let wire_bytes = frames * (payload_len + 4);
    let write_ms = elapsed.as_secs_f64() * 1000.0;
    println!(
        "{{\"fixture\":\"{fixture}\",\"entries_per_frame\":{ENTRIES},\"value_bytes\":{value_bytes},\"frames\":{frames},\"wire_bytes\":{wire_bytes},\"wire_sha256\":\"{digest}\",\"write_ms\":{write_ms:.3},\"peak_rss_kib\":{peak_rss_kib}}}"
    );
    Ok(())
}

fn receive(mut stream: TcpStream, frames: usize, payload_len: usize) -> io::Result<String> {
    read_frames(&mut stream, frames, payload_len, |_| {})?;
    stream.write_all(&[1])?;
    let mut digest = Sha256::new();
    read_frames(&mut stream, frames, payload_len, |bytes| {
        digest.update(bytes)
    })?;
    if stream.read(&mut [0])? != 0 {
        return Err(io::Error::other("unexpected bytes after the final frame"));
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn read_frames(
    stream: &mut TcpStream,
    frames: usize,
    payload_len: usize,
    mut on_bytes: impl FnMut(&[u8]),
) -> io::Result<()> {
    let mut buffer = [0u8; 64 * 1024];
    for _ in 0..frames {
        let mut length = [0u8; 4];
        stream.read_exact(&mut length)?;
        if u32::from_be_bytes(length) as usize != payload_len {
            return Err(io::Error::other("unexpected benchmark frame length"));
        }
        on_bytes(&length);
        let mut remaining = payload_len;
        while remaining != 0 {
            let count = remaining.min(buffer.len());
            stream.read_exact(&mut buffer[..count])?;
            on_bytes(&buffer[..count]);
            remaining -= count;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn peak_rss_kib() -> io::Result<u64> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::other("missing RSS high-water mark"))
}

#[cfg(target_os = "macos")]
fn peak_rss_kib() -> io::Result<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initializes the supplied structure on success.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { usage.assume_init() }.ru_maxrss as u64 / 1024)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn peak_rss_kib() -> io::Result<u64> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the RSS probe supports macOS and Linux",
    ))
}
