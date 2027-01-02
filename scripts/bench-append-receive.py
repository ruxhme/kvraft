#!/usr/bin/env python3
"""Measure local follower append acknowledgements, conflict hints, and application latency."""

import argparse
from contextlib import suppress
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import socket
from statistics import median
import struct
import subprocess
import sys
import tempfile
import time


ENTRY_COUNT = 256
APPEND_HEADER = struct.Struct("!BQQQQQI")
PUT_HEADER = struct.Struct("!QBIQI")
APPEND_RESPONSE = struct.Struct("!BQBQQ")


def append_frame(count, value_bytes, previous_index=0, *, leader_commit=0):
    length = APPEND_HEADER.size + count * (PUT_HEADER.size + value_bytes)
    frame = bytearray(struct.pack("!I", length))
    frame.extend(APPEND_HEADER.pack(0x12, 1, 2, previous_index, int(previous_index > 0), leader_commit, count))
    for index in range(count):
        frame.extend(PUT_HEADER.pack(1, 1, 8, previous_index + index, value_bytes))
        frame.extend(bytes([index % 251]) * value_bytes)
    return frame


def exchange(connection, replies, frame):
    connection.sendall(frame)
    payload = read_frame(replies)
    if len(payload) != APPEND_RESPONSE.size:
        raise RuntimeError(f"unexpected response length {len(payload)}")
    return APPEND_RESPONSE.unpack(payload)


def read_frame(replies):
    length = struct.unpack("!I", replies.read(4))[0]
    return replies.read(length)


def append(connection, frame, expected_index):
    with connection.makefile("rb") as replies:
        response = exchange(connection, replies, frame)
    if response != (0x13, 1, 1, expected_index, 0):
        raise RuntimeError(f"unexpected append response {response}")


def run_follower(binary, backend, directory, work):
    log_path = directory / "follower.log"
    with socket.socket() as clients, socket.socket() as peers, log_path.open("wb") as log:
        for listener in (clients, peers):
            listener.bind(("127.0.0.1", 0))
            listener.listen(8)
        address = peers.getsockname()
        client_address = clients.getsockname()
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
            result = work(connection, client_address)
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

    def receive(connection, _client_address):
        append(connection, empty, 0)
        start = time.monotonic_ns()
        append(connection, batch, ENTRY_COUNT)
        return time.monotonic_ns() - start

    elapsed_ns, max_rss = run_follower(binary, backend, directory, receive)

    def verify_restart(connection, _client_address):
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


def conflict_probe(binary, backend, directory, conflicting_entries):
    prefix_entries = 17
    tail = prefix_entries + conflicting_entries
    requests = 128

    def frame(previous_index, previous_term, count=0, entries=b""):
        header = APPEND_HEADER.pack(0x12, 2, 2, previous_index, previous_term, 0, count)
        return struct.pack("!I", len(header) + len(entries)) + header + entries

    def check(response, expected):
        if response != expected:
            raise RuntimeError(f"unexpected append response {response}, expected {expected}")

    mismatch = frame(tail, 1)
    reject = (0x13, 2, 0, 0, prefix_entries + 1)
    heartbeat = frame(tail, 2)
    accept = (0x13, 2, 1, tail, 0)

    def receive(connection, _client_address):
        with connection.makefile("rb") as replies:
            # Seed all retained entries before timing the heartbeat rejections.
            entries = struct.pack("!QB", 1, 0) * prefix_entries
            entries += struct.pack("!QB", 2, 0) * conflicting_entries
            check(exchange(connection, replies, frame(0, 0, tail, entries)), accept)
            check(exchange(connection, replies, mismatch), reject)
            samples = []
            for _ in range(requests):
                started = time.monotonic_ns()
                response = exchange(connection, replies, mismatch)
                samples.append(time.monotonic_ns() - started)
                check(response, reject)
        return samples

    def verify_restart(connection, _client_address):
        with connection.makefile("rb") as replies:
            check(exchange(connection, replies, heartbeat), accept)
            check(exchange(connection, replies, mismatch), reject)

    samples, _ = run_follower(binary, backend, directory, receive)
    run_follower(binary, backend, directory, verify_restart)
    return {
        "conflicting_entries": conflicting_entries,
        "requests": requests,
        "median_round_trip_us": round(median(samples) / 1000, 3),
        "conflict_index": prefix_entries + 1,
        "verified_restart": True,
    }


def apply_probe(binary, backend, directory):
    count = 64

    def applied_index(client, replies):
        client.sendall(b"\0\0\0\1\x01")
        reply = read_frame(replies)
        if not reply.startswith(b"\x81") or len(reply) < 5:
            raise RuntimeError("unexpected follower status response")
        status = dict(item.split("=", 1) for item in reply[5:].decode().split())
        return int(status["applied"])

    def measure(peer, client_address):
        samples = []
        with socket.create_connection(client_address, timeout=5) as client, client.makefile("rb") as replies:
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if applied_index(client, replies) != 0:
                raise RuntimeError("expected a fresh follower")
            for index in range(1, count + 1):
                append(peer, append_frame(1, 1024, index - 1), index)
                # Sample different phases of the worker's ten-millisecond idle interval.
                time.sleep((index % 10) / 1000)
                commit = append_frame(0, 0, index, leader_commit=index)
                started = time.monotonic_ns()
                append(peer, commit, index)
                deadline = time.monotonic() + 3
                while applied_index(client, replies) < index:
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"follower did not apply index {index}")
                    time.sleep(0.00025)
                samples.append((time.monotonic_ns() - started) / 1000)
        return samples

    def verify_restart(peer, client_address):
        append(peer, append_frame(0, 0, count), count)
        with socket.create_connection(client_address, timeout=5) as client, client.makefile("rb") as replies:
            if applied_index(client, replies) != count:
                raise RuntimeError("restart did not recover the applied checkpoint")

    samples, _ = run_follower(binary, backend, directory, measure)
    run_follower(binary, backend, directory, verify_restart)
    return {
        "requests": count,
        "applied_index": count,
        "median_apply_us": round(median(samples), 3),
        "p95_apply_us": round(sorted(samples)[math.ceil(0.95 * count) - 1], 3),
        "verified_restart": True,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda path: Path(path).resolve())
    parser.add_argument("--wal", choices=("blocking", "io_uring"), default="blocking")
    parser.add_argument("--scratch", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--conflict-hints", action="store_true",
                      help="time conflicting heartbeats against short and long retained terms")
    mode.add_argument("--commit-wake", action="store_true",
                      help="time application after a commit-only heartbeat")
    args = parser.parse_args()
    if sys.platform not in ("darwin", "linux"):
        parser.error("RSS accounting supports macOS and Linux")
    if args.commit_wake:
        with tempfile.TemporaryDirectory(prefix="kvraft-apply-", dir=args.scratch) as temp:
            print(json.dumps(apply_probe(args.binary, args.wal, Path(temp))), flush=True)
        return
    measure, fixtures = ((conflict_probe, (256, 524288)) if args.conflict_hints
                         else (probe, (1024, 192 * 1024)))
    for size in fixtures:
        with tempfile.TemporaryDirectory(prefix="kvraft-append-", dir=args.scratch) as temp:
            print(json.dumps(measure(args.binary, args.wal, Path(temp), size)), flush=True)


if __name__ == "__main__":
    main()
