"""Drive a verified mixed workload against a Raft cluster."""

import asyncio
from collections import Counter
import hashlib
import json
import math
import random
import struct
import time
from contextlib import closing


MAX_FRAME_BYTES = 64 * 1024 * 1024
KEYS_PER_WORKER = 24
RETRYABLE_ERRORS = (
    "this node is not the leader",
    "did not reach a Raft majority",
    "client request result unavailable",
)


class ServerError(RuntimeError):
    pass


def u32(number):
    return struct.pack(">I", number)


def field(value):
    return u32(len(value)) + value


def unpack_field(payload, offset):
    if offset + 4 > len(payload):
        raise ValueError("truncated response field length")
    size = struct.unpack_from(">I", payload, offset)[0]
    start = offset + 4
    end = start + size
    if end > len(payload):
        raise ValueError("truncated response field")
    return payload[start:end], end


class Wire:
    def __init__(self, endpoints):
        self.endpoints = endpoints
        self.node = None
        self.writer = None

    def close(self):
        if self.writer is not None:
            self.writer.close()
            self.writer = None

    async def exchange(self, node, payload):
        if self.writer is None or self.node != node:
            self.close()
            self.reader, self.writer = await asyncio.open_connection(*self.endpoints[node])
            self.node = node
        self.writer.write(field(payload))
        await self.writer.drain()
        size = struct.unpack(">I", await self.reader.readexactly(4))[0]
        if not 1 <= size <= MAX_FRAME_BYTES:
            raise ValueError(f"invalid response frame size {size}")
        return await self.reader.readexactly(size)

    async def request(self, node, payload):
        try:
            reply = await asyncio.wait_for(self.exchange(node, payload), timeout=4)
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
            self.close()
            raise
        if reply[0] == 0x83:
            raise ServerError(self.text(reply))
        return reply

    @staticmethod
    def text(reply):
        message, end = unpack_field(reply, 1)
        if end != len(reply):
            raise ValueError("unexpected trailing bytes in text response")
        return message.decode()

    @staticmethod
    def ack(reply):
        if reply[0] != 0x81:
            raise ValueError(f"expected write acknowledgement, received tag {reply[0]}")
        message = Wire.text(reply)
        prefix = "committed index "
        if not message.startswith(prefix) or int(message[len(prefix):]) < 1:
            raise ValueError(f"invalid write acknowledgement {message!r}")
        return int(message[len(prefix):])

    @staticmethod
    def value(reply):
        if reply == b"\x82\x00":
            return None
        if not reply.startswith(b"\x82\x01"):
            raise ValueError("invalid GET response")
        value, end = unpack_field(reply, 2)
        if end != len(reply):
            raise ValueError("unexpected trailing bytes in GET response")
        return value

    @staticmethod
    def rows(reply):
        if len(reply) < 5 or reply[0] != 0x84:
            raise ValueError("invalid SCAN response")
        count = struct.unpack_from(">I", reply, 1)[0]
        if count > 1000:
            raise ValueError("invalid SCAN row count")
        rows = []
        offset = 5
        for _ in range(count):
            key, offset = unpack_field(reply, offset)
            value, offset = unpack_field(reply, offset)
            rows.append((key, value))
        if offset != len(reply):
            raise ValueError("unexpected trailing bytes in SCAN response")
        return rows


class Worker:
    def __init__(self, worker_id, value_bytes):
        self.id = worker_id
        self.value_bytes = value_bytes
        self.sequence = 0
        self.last = None
        self.oracle = {f"mixed/{self.id:04d}/{row:04d}".encode(): None
                       for row in range(KEYS_PER_WORKER)}

    def mutation(self, key, delete):
        seq = self.sequence + 1
        header = struct.pack(">QQQ", 0, self.id, seq)
        if delete:
            return b"\x07" + header + field(key), None
        # A distinct value for every write makes a stale acknowledged version observable.
        value = hashlib.shake_256(header + key).digest(self.value_bytes)
        return b"\x06" + header + field(key) + field(value), value

    async def write(self, route, key, delete):
        request, value = self.mutation(key, delete)
        response, node, attempts = await route(request)
        index = Wire.ack(response)
        if self.last and index <= self.last[1]:
            raise RuntimeError(f"non-increasing commit index for client {self.id}")
        self.sequence += 1
        self.oracle[key] = value
        self.last = request, index
        return node, attempts


def percentile(samples, quantile):
    return round(sorted(samples)[math.ceil(len(samples) * quantile) - 1] * 1000, 2)


def add_workload_arguments(parser):
    parser.add_argument("--workers", type=int, default=8, help="concurrent mixed workload clients")
    parser.add_argument("--rate", type=int, default=240, help="target mixed operations per second")
    parser.add_argument("--value-bytes", type=int, default=65536, help="mixed workload PUT value size")


def validate_workload(parser, options):
    if not 1 <= options.workers <= 12 or not options.workers <= options.rate <= 10000:
        parser.error("mixed failover requires 1 to 12 workers and a rate at least equal to workers")
    if not 1 <= options.value_bytes <= 65536 or options.seconds < 6 * (options.rounds + 1):
        parser.error("mixed failover requires values of 1 to 65536 bytes and at least six seconds per interval")


async def run_mixed(directory, options, endpoints, initial_leader, elected, start, kill, stop_all, status):
    nodes = tuple(endpoints)
    leader = initial_leader
    counters = Counter()
    ack_by_node = Counter()
    latencies = {"get": [], "put": [], "delete": []}
    failures = []
    workers = [Worker(i + 1, options.value_bytes) for i in range(options.workers)]
    active_writes = 0
    first_replacement_ack = None

    def router(wire):
        async def route(payload):
            attempts = 0
            deadline = time.monotonic() + 15
            while True:
                node = leader
                try:
                    return await wire.request(node, payload), node, attempts
                except ServerError as error:
                    if not any(reason in str(error) for reason in RETRYABLE_ERRORS):
                        raise
                    failure = error
                    counters["server_retries"] += 1
                except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError) as error:
                    failure = error
                    counters["transport_retries"] += 1
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"operation {payload[0]} exceeded retry window") from failure
                attempts += 1
                await asyncio.sleep(0.04)
        return route

    with closing(Wire(endpoints)) as wire:
        route = router(wire)
        for worker in workers:
            for key in worker.oracle:
                await worker.write(route, key, delete=False)
    print(f"seeded_keys={sum(len(w.oracle) for w in workers)} leader={leader}", flush=True)
    measured_start = time.monotonic()
    end = measured_start + options.seconds

    async def workload(worker):
        nonlocal active_writes
        randomizer = random.Random(worker.id)
        keys = tuple(worker.oracle)
        interval = options.workers / options.rate
        due = measured_start + (worker.id - 1) / options.rate
        with closing(Wire(endpoints)) as wire:
            route = router(wire)
            while due < end and time.monotonic() < end:
                await asyncio.sleep(max(0, due - time.monotonic()))
                began = time.monotonic()
                key = randomizer.choice(keys)
                op = randomizer.randrange(10)
                if op < 5:
                    kind = "get"
                    reply, _, attempts = await route(b"\x03" + field(key))
                    if Wire.value(reply) != worker.oracle[key]:
                        raise RuntimeError(f"read disagrees with the acknowledged value for {key!r}")
                else:
                    kind = "put" if op < 9 else "delete"
                    active_writes += 1
                    try:
                        node, attempts = await worker.write(route, key, delete=kind == "delete")
                    finally:
                        active_writes -= 1
                    ack_by_node[node] += 1
                    if first_replacement_ack is not None:
                        replacement, acknowledgement = first_replacement_ack
                        if node == replacement and not acknowledgement.done():
                            acknowledgement.set_result(time.monotonic())
                counters[kind] += 1
                counters["retried_operations"] += int(attempts > 0)
                latencies[kind].append(time.monotonic() - began)
                due = max(due + interval, time.monotonic())

    async def faults():
        nonlocal leader, first_replacement_ack
        for ordinal in range(1, options.rounds + 1):
            due = measured_start + options.seconds * ordinal / (options.rounds + 1)
            await asyncio.sleep(max(0, due - time.monotonic()))
            wait_until = time.monotonic() + 2
            while not active_writes and time.monotonic() < wait_until:
                await asyncio.sleep(0.001)
            if not active_writes:
                raise RuntimeError("no concurrent mutation available at the scheduled fault")
            old = leader
            in_flight = active_writes
            survivors = tuple(node for node in nodes if node != old)
            acks_before = ack_by_node.copy()
            began = time.monotonic()
            await kill(old)
            replacement = await elected(survivors)
            election_ms = 1000 * (time.monotonic() - began)
            acknowledgement = asyncio.get_running_loop().create_future()
            first_replacement_ack = replacement, acknowledgement
            leader = replacement
            # Require writes on the replacement with the original leader still down.
            minimum = min(600, max(3, options.rate * 3))
            write_deadline = min(time.monotonic() + 20, end)
            while ack_by_node[leader] - acks_before[leader] < minimum:
                if time.monotonic() >= write_deadline:
                    raise RuntimeError("replacement leader did not acknowledge enough writes during outage")
                await asyncio.sleep(0.02)
            acks = ack_by_node[leader] - acks_before[leader]
            first_write_ms = 1000 * (acknowledgement.result() - began)
            first_replacement_ack = None
            checkpoint = max(worker.last[1] for worker in workers if worker.last)
            await start(old)
            await elected(nodes, applied=checkpoint, expected=leader)
            healed = await status(old)
            event = dict(round=ordinal, killed_leader=old, elected_leader=leader,
                         in_flight_mutations=in_flight, election_ms=round(election_ms, 2),
                         first_write_ms=round(first_write_ms, 2),
                         writes_while_down=acks, recovered_applied=int(healed["applied"]),
                         recovered_snapshot=int(healed["snapshot_index"]),
                         elapsed_s=round(time.monotonic() - measured_start, 2))
            failures.append(event)
            print(json.dumps(event), flush=True)

    tasks = [asyncio.create_task(workload(worker)) for worker in workers]
    tasks.append(asyncio.create_task(faults()))
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.monotonic() - measured_start
    if any(not latencies[kind] for kind in latencies):
        raise RuntimeError("the measured interval did not exercise every operation")
    if not counters["retried_operations"]:
        raise RuntimeError("no workload operation retried across the faults")

    checkpoint = max(worker.last[1] for worker in workers if worker.last)
    await elected(nodes, applied=checkpoint, expected=leader)

    async def verify():
        totals = Counter()
        with closing(Wire(endpoints)) as wire:
            for worker in workers:
                request, index = worker.last
                if Wire.ack(await wire.request(leader, request)) != index:
                    raise RuntimeError(f"retry returned a different index for client {worker.id}")
                totals["replays"] += 1
            for node in nodes:
                for worker in workers:
                    for key, expected in worker.oracle.items():
                        if Wire.value(await wire.request(node, b"\x03" + field(key))) != expected:
                            raise RuntimeError(f"recovered node {node} disagrees on {key!r}")
                        totals["gets"] += 1
                        totals["missing"] += int(expected is None)
                    first = next(iter(worker.oracle))
                    last = first.rsplit(b"/", 1)[0] + b"0"
                    scan = b"\x05" + field(first) + b"\x01" + field(last) + u32(KEYS_PER_WORKER + 1)
                    expected_rows = [(key, value) for key, value in worker.oracle.items() if value is not None]
                    if Wire.rows(await wire.request(node, scan)) != expected_rows:
                        raise RuntimeError(f"recovered node {node} scan disagrees with client {worker.id}")
                    totals["scans"] += 1
        return dict(totals)

    healed = await verify()
    await stop_all()
    for node in nodes:
        await start(node)
    leader = await elected(nodes, applied=checkpoint)
    restarted = await verify()
    states = {node: await status(node) for node in nodes}
    if any(state["connection_rejections"] != "0" or state["peer_connection_rejections"] != "0"
           for state in states.values()):
        raise RuntimeError("connection admission rejected benchmark traffic")
    total = sum(counters[kind] for kind in latencies)
    report = dict(
        duration_s=round(elapsed, 2), workers=options.workers, target_ops_per_s=options.rate,
        value_bytes=options.value_bytes, keys=options.workers * KEYS_PER_WORKER,
        operations=total, ops_per_s=round(total / elapsed, 2), counts=dict(counters),
        latency_ms={kind: {f"p{label}": percentile(times, quantile)
                           for label, quantile in ((50, .5), (99, .99), (999, .999))}
                    for kind, times in latencies.items()},
        faults=failures, highest_acknowledged_index=checkpoint, after_heal=healed,
        after_restart=restarted, final_nodes=states,
    )
    (directory / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k not in ("final_nodes", "faults")}), flush=True)
