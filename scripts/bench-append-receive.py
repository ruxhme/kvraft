#!/usr/bin/env python3
"""Measure a local follower receiving and durably acknowledging one AppendEntries batch."""

import argparse
from contextlib import suppress
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time


ENTRY_COUNT = 256
APPEND_HEADER = struct.Struct("!BQQQQQI")
PUT_HEADER = struct.Struct("!QBIQI")
APPEND_RESPONSE = struct.Struct("!BQBQQ")


def append_frame(count, value_bytes, previous_index=0):
    length = APPEND_HEADER.size + count * (PUT_HEADER.size + value_bytes)
    frame = bytearray(struct.pack("!I", length))
    frame.extend(APPEND_HEADER.pack(0x12, 1, 2, previous_index, int(previous_index > 0), 0, count))
    for index in range(count):
        frame.extend(PUT_HEADER.pack(1, 1, 8, index, value_bytes))
        frame.extend(bytes([index % 251]) * value_bytes)
    return frame


def append(connection, frame, expected_index):
    connection.sendall(frame)
    with connection.makefile("rb") as replies:
        length = struct.unpack("!I", replies.read(4))[0]
        if length != APPEND_RESPONSE.size:
            raise RuntimeError(f"unexpected response length {length}")
        response = APPEND_RESPONSE.unpack(replies.read(length))
    if response != (0x13, 1, 1, expected_index, 0):
        raise RuntimeError(f"unexpected append response {response}")


def run_follower(binary, backend, directory, work):
    log_path = directory / "follower.log"
    with socket.socket() as clients, socket.socket() as peers, log_path.open("wb") as log:
        for listener in (clients, peers):
            listener.bind(("127.0.0.1", 0))
            listener.listen(8)
        address = peers.getsockname()
        client_fd, peer_fd = clients.fileno(), peers.fileno()
        process = subprocess.Popen(
            [binary, "node", "--id", "1", "--listen-fd", str(client_fd),
             "--peer-listen-fd", str(peer_fd), "--peers", "2=127.0.0.1:1",
             "--data-dir", directory / "node"],
            pass_fds=(client_fd, peer_fd),
            stdout=log,
            stderr=subprocess.STDOUT,
            env=os.environ | {
                "KVRAFT_WAL_BACKEND": backend,
                "KVRAFT_ELECTION_TIMEOUT_BASE_MS": "60000",
            },
        )
    try:
        with socket.create_connection(address, timeout=10) as connection:
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            result = work(connection)
        if sys.platform == "linux":
            # Read the high-water mark of the follower after exec. Linux wait4
            # can include the Python parent's RSS from fork before exec.
            status_lines = Path(f"/proc/{process.pid}/status").read_text().splitlines()
            peak_rss_kib = int(next(line for line in status_lines
                                    if line.startswith("VmHWM:")).split()[1])
    except Exception:
        print(log_path.read_text(), file=sys.stderr)
        raise
    finally:
        with suppress(ProcessLookupError):
            os.kill(process.pid, signal.SIGKILL)
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
    if sys.platform == "darwin":
        peak_rss_kib = usage.ru_maxrss // 1024
    return result, peak_rss_kib


def probe(binary, backend, directory, value_bytes):
    empty = append_frame(0, 0)
    batch = append_frame(ENTRY_COUNT, value_bytes)

    def receive(connection):
        append(connection, empty, 0)
        start = time.monotonic_ns()
        append(connection, batch, ENTRY_COUNT)
        return time.monotonic_ns() - start

    elapsed_ns, max_rss = run_follower(binary, backend, directory, receive)

    def verify_restart(connection):
        append(connection, append_frame(0, 0, ENTRY_COUNT), ENTRY_COUNT)

    run_follower(binary, backend, directory, verify_restart)
    journal = directory / "node" / "raft.log"
    with journal.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    return {
        "entries": ENTRY_COUNT,
        "value_bytes": value_bytes,
        "wire_bytes": len(batch),
        "ack_ms": round(elapsed_ns / 1_000_000, 3),
        "peak_rss_kib": max_rss,
        "journal_bytes": journal.stat().st_size,
        "journal_sha256": digest,
        "verified_restart": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda path: Path(path).resolve())
    parser.add_argument("--wal", choices=("blocking", "io_uring"), default="blocking")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    if sys.platform not in ("darwin", "linux"):
        parser.error("RSS accounting supports macOS and Linux")
    for value_bytes in (1024, 192 * 1024):
        with tempfile.TemporaryDirectory(prefix="kvraft-append-", dir=args.scratch) as temp:
            print(json.dumps(probe(args.binary, args.wal, Path(temp), value_bytes)), flush=True)


if __name__ == "__main__":
    main()
