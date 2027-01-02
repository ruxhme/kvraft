"""Exercise a live Raft partition on loopback using six directed TCP relays."""

import argparse
import asyncio
import json
import math
import os
import socket
import tempfile
import time
from contextlib import AsyncExitStack, closing, contextmanager
from pathlib import Path

from mixed_failover import Wire, add_workload_arguments, field, run_mixed, u32, validate_workload

BIN = Path(__file__).resolve().parents[1] / "target/release/kvraft"
NODES = (1, 2, 3)
FOLLOWER_READ_REFUSALS = (
    b"this node is not the leader", b"could not confirm read index",
    b"leader did not confirm a read index", b"read index confirmation timed out",
    b"replica did not apply the confirmed read index", b"follower read queue is full",
)


class Redirect(RuntimeError):
    pass


async def copy_stream(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()


class Link:
    def __init__(self, port):
        self.port = port
        self.enabled = True
        self.connections = set()
        self.stall = None
        self.stall_entered = asyncio.Event()
        self.hold_ack = None
        self.ack_held = asyncio.Event()

    def cut(self):
        self.enabled = False
        for task in list(self.connections):
            task.cancel()

    async def relay_until_held_ack(self, reader, writer, remote, upstream):
        while True:
            header = await reader.readexactly(4)
            request = await reader.readexactly(int.from_bytes(header, "big"))
            upstream.write(header + request)
            await upstream.drain()
            header = await remote.readexactly(4)
            response = await remote.readexactly(int.from_bytes(header, "big"))
            if ((request[0], response[0]) == self.hold_ack and response[9] == 1
                    and not self.ack_held.is_set()):
                self.ack_held.set()
                await asyncio.Future()
            writer.write(header + response)
            await writer.drain()

    async def relay(self, reader, writer):
        if not self.enabled:
            writer.close()
            return
        task = asyncio.current_task()
        self.connections.add(task)
        upstream = None
        pumps = []
        try:
            if self.stall is not None:
                self.stall_entered.set()
                await self.stall.wait()
                return
            remote, upstream = await asyncio.open_connection("127.0.0.1", self.port)
            if self.hold_ack is not None and not self.ack_held.is_set():
                await self.relay_until_held_ack(reader, writer, remote, upstream)
                return
            pumps = [asyncio.create_task(copy_stream(reader, upstream)),
                     asyncio.create_task(copy_stream(remote, writer))]
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            self.connections.discard(task)
            writer.close()
            if upstream:
                upstream.close()
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)


async def stop(process):
    if process.returncode is None:
        process.kill()
    await process.wait()


async def measure_append_catch_up(directory, options, endpoints, leader, elected, links):
    count = options.append_catch_up_entries
    follower = next(node for node in NODES if node != leader)
    await elected(NODES, applied=1, expected=leader)

    def row(index):
        key = f"catch-up/{index:08d}".encode()
        value = u32(index).ljust(options.value_bytes, b"x")
        return key, value

    async def status(wire, node):
        return dict(item.split("=", 1) for item in Wire.text(await wire.request(node, b"\x01")).split())

    async def seed(worker):
        indexes = []
        with closing(Wire(endpoints)) as wire:
            for index in range(worker, count, options.workers):
                key, value = row(index)
                indexes.append(Wire.ack(await wire.request(leader, b"\x02" + field(key) + field(value))))
        return indexes

    with closing(Wire(endpoints)) as follower_wire, closing(Wire(endpoints)) as leader_wire:
        start = await status(follower_wire, follower)
        follower_wire.close()
        paused = [link for edge, link in links.items() if follower in edge]
        for link in paused:
            link.cut()
        try:
            batches = await asyncio.gather(*(seed(worker) for worker in range(options.workers)))
            indexes = sorted(index for batch in batches for index in batch)
            before = await status(follower_wire, follower)
            leader_status = await status(leader_wire, leader)
            first_index = int(start["applied"]) + 1
            assert indexes == list(range(first_index, first_index + count)), indexes[-8:]
            assert before["applied"] == start["applied"], before
            assert leader_status["commit"] == str(indexes[-1]), leader_status
            assert leader_status["term"] == start["term"], leader_status
        finally:
            began = time.monotonic()
            for link in paused:
                link.enabled = True

        deadline = began + 12
        journal_ready = None
        synced_before = int(before["log_entries_synced"])
        while True:
            after = await status(follower_wire, follower)
            observed = time.monotonic()
            if journal_ready is None and int(after["log_entries_synced"]) >= synced_before + count:
                journal_ready = observed
            if int(after["applied"]) >= indexes[-1]:
                break
            if observed >= deadline:
                raise RuntimeError(f"follower stalled at index {after['applied']} of {indexes[-1]}")
            await asyncio.sleep(0.005)
        assert after["snapshot_index"] == "0", after
        assert int(after["log_entries_synced"]) - synced_before == count, after
        assert journal_ready is not None, after
        assert after["leader"] == str(leader) and after["term"] == start["term"], after

        page_size = 128
        for offset in range(0, count, page_size):
            end = min(offset + page_size, count)
            page = [row(index) for index in range(offset, end)]
            scan = b"\x05" + field(page[0][0]) + b"\x01" + field(row(end)[0]) + u32(len(page))
            assert Wire.rows(await follower_wire.request(follower, scan)) == page, offset

    result = {
        "entries": count, "value_bytes": options.value_bytes, "workers": options.workers,
        "first_index": indexes[0], "last_index": indexes[-1], "term": int(after["term"]),
        "follower_start_index": int(start["applied"]), "follower_applied": int(after["applied"]),
        "follower_log_syncs": int(after["log_syncs"]) - int(before["log_syncs"]),
        "snapshot_index": int(after["snapshot_index"]), "wal_backend": after["wal_backend"],
        "journal_catch_up_ms": round((journal_ready - began) * 1000, 3),
        "applied_catch_up_ms": round((observed - began) * 1000, 3), "verified_rows": count,
    }
    (directory / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)


async def run(directory, options):
    async with AsyncExitStack() as stack:
        reservations = {node: [] for node in NODES}

        def reserve_ports():
            ports = {}
            for node in NODES:
                sock = stack.enter_context(closing(socket.socket()))
                if options.inherited_listeners:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind(("127.0.0.1", 0))
                ports[node] = sock.getsockname()[1]
                reservations[node].append(sock)
            return ports

        ports = reserve_ports()
        peer_ports = reserve_ports() if options.split_peer_listeners else ports
        peers = {node: [] for node in NODES}
        links = {}
        for src in NODES:
            for dst in NODES:
                if src == dst:
                    continue
                link = links[src, dst] = Link(peer_ports[dst])
                server = await asyncio.start_server(link.relay, "127.0.0.1", 0)
                await stack.enter_async_context(server)
                peers[src].append(f"{dst}=127.0.0.1:{server.sockets[0].getsockname()[1]}")
        processes = {}

        logs = {n: stack.enter_context((directory / f"{n}.log").open("ab")) for n in NODES}

        async def stop_all():
            await asyncio.gather(*(stop(proc) for proc in processes.values()))

        stack.push_async_callback(stop_all)

        async def start(node):
            env = os.environ.copy()
            if options.mixed_failover:
                env["KVRAFT_PRE_VOTE"] = "1"
                env.setdefault("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "600")
            if options.snapshot_every is not None:
                env["KVRAFT_SNAPSHOT_AFTER_ENTRIES"] = str(options.snapshot_every)
            if options.verify_follower_reads:
                env["KVRAFT_FOLLOWER_READS"] = "1"
            if options.check_follower_read:
                env.update(KVRAFT_FOLLOWER_READS="1", KVRAFT_PRE_VOTE="1")
                env.setdefault("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "3000")
            if options.check_small_snapshot_retry:
                env.update(KVRAFT_SNAPSHOT_AFTER_ENTRIES="8", KVRAFT_PRE_VOTE="1",
                           KVRAFT_SNAPSHOT_FRAME_LIMIT_BYTES="1048576")
                env.setdefault("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "2000")
            if options.check_transfer_reply_loss:
                env["KVRAFT_PRE_VOTE"] = "1"
                env.setdefault("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "3000")
            if options.append_catch_up_entries is not None:
                env.update(KVRAFT_PRE_VOTE="1", KVRAFT_FOLLOWER_READS="1")
                env.setdefault("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "1500")
            reserved = reservations.pop(node, ())
            spawn_options = {}
            if options.inherited_listeners and reserved:
                descriptors = tuple(sock.fileno() for sock in reserved)
                listener_flags = ["--listen-fd", str(descriptors[0])]
                if options.split_peer_listeners:
                    listener_flags += ["--peer-listen-fd", str(descriptors[1])]
                spawn_options["pass_fds"] = descriptors
            else:
                listener_flags = ["--listen", f"127.0.0.1:{ports[node]}"]
                if options.split_peer_listeners:
                    listener_flags += ["--peer-listen", f"127.0.0.1:{peer_ports[node]}"]
                for sock in reserved:
                    sock.close()
            memtable_bytes = "4194304" if options.mixed_failover else "4096"
            if options.append_catch_up_entries is not None:
                memtable_bytes = str(16 * 1024 * 1024)
            try:
                proc = await asyncio.create_subprocess_exec(
                    options.binary, "node", "--id", str(node), *listener_flags,
                    "--peers", ",".join(peers[node]), "--data-dir", directory / str(node),
                    "--memtable-bytes", memtable_bytes,
                    "--compact-after-tables", "4" if options.mixed_failover else "2",
                    env=env, stdout=logs[node], stderr=logs[node], **spawn_options)
            finally:
                for sock in reserved:
                    sock.close()
            processes[node] = proc

        async def client(node, op, *args, reject=False, reply_loss_port=None, expected_errors=()):
            port = ports[node] if reply_loss_port is None else reply_loss_port
            proc = await asyncio.create_subprocess_exec(
                options.binary, op, f"127.0.0.1:{port}", *args,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            try:
                out, err = await asyncio.wait_for(proc.communicate(), 6)
            finally:
                await stop(proc)
            if reply_loss_port is not None:
                if proc.returncode == 0 or out or b"failed to fill whole buffer" not in err:
                    raise RuntimeError(f"expected the client to see EOF: {out!r} {err!r}")
            elif expected_errors:
                if proc.returncode == 0 or not any(error in err for error in expected_errors):
                    raise RuntimeError(f"expected {op} to fail with {expected_errors!r}: {out!r} {err!r}")
            elif reject:
                refused = b"did not reach a Raft majority" in err or (
                    os.environ.get("KVRAFT_PRE_VOTE") == "1"
                    and b"this node is not the leader" in err
                )
                if options.verify_follower_reads and op in ("get", "scan"):
                    refused |= any(message in err for message in FOLLOWER_READ_REFUSALS)
                if proc.returncode == 0 or not refused:
                    raise RuntimeError(f"expected quorum refusal for {op}: {out!r} {err!r}")
            elif proc.returncode and b"this node is not the leader" in err:
                raise Redirect(err.decode().strip())
            elif proc.returncode:
                raise RuntimeError(f"{node} {op}: {err.decode().strip()}")
            return out.decode().strip()

        async def elected(nodes, applied=0, expected=None):
            deadline = time.monotonic() + 12
            states = []
            while time.monotonic() < deadline:
                if any(processes[n].returncode is not None for n in nodes):
                    raise RuntimeError("node exited during election")
                try:
                    replies = await asyncio.gather(*(client(n, "ping") for n in nodes))
                except RuntimeError:
                    await asyncio.sleep(0.05)
                    continue
                states = [dict(item.split("=", 1) for item in row.split()) for row in replies]
                leaders = [s for s in states if s["role"] == "leader"]
                if len(leaders) == 1 and (expected is None or int(leaders[0]["node"]) == expected) and all(
                    s["term"] == leaders[0]["term"] and s["leader"] == leaders[0]["node"]
                    and int(s["applied"]) >= applied for s in states
                ):
                    return int(leaders[0]["node"])
                await asyncio.sleep(0.05)
            raise RuntimeError(f"no convergence for {nodes} at index {applied}, expected leader {expected}: {states}")

        redirects = 0
        follower_read_retries = 0

        async def routed(nodes, node, op, *args):
            nonlocal redirects
            for _ in range(4):
                try:
                    return node, await client(node, op, *args)
                except Redirect:
                    redirects += 1
                    node = await elected(nodes)
            raise RuntimeError(f"repeated redirects for {op} in {nodes}")

        async def check(node, key, expected, nodes=NODES):
            node, actual = await routed(nodes, node, "get", key)
            if actual != expected:
                raise RuntimeError(f"node {node} returned {actual!r}, expected {expected!r}")
            return node

        async def check_follower_read(node, op, key, expected, *args):
            nonlocal follower_read_retries
            for attempt in range(3):
                try:
                    actual = await client(node, op, key, *args)
                except RuntimeError as error:
                    if attempt == 2 or not any(message in str(error).encode() for message in FOLLOWER_READ_REFUSALS):
                        raise
                    follower_read_retries += 1
                    continue
                if actual != expected:
                    raise RuntimeError(f"follower {node} returned {actual!r} for {key}, expected {expected!r}")
                return

        def sequenced_args(iteration, key):
            return (f"{iteration % 64 + 1:x}", str(iteration), key, "before")

        async def check_retry(nodes, node, iteration, key, expected_ack):
            node, result = await routed(nodes, node, "put-once", *sequenced_args(iteration, key))
            if result != expected_ack:
                raise RuntimeError(f"retry for {key} returned {result!r}, expected {expected_ack!r}")
            return node

        for node in NODES:
            await start(node)
        leader = await elected(NODES)
        if options.append_catch_up_entries is not None:
            endpoints = {node: ("127.0.0.1", port) for node, port in ports.items()}
            await measure_append_catch_up(directory, options, endpoints, leader, elected, links)
            return
        if options.mixed_failover:
            async def status(node):
                return dict(field.split("=", 1) for field in (await client(node, "ping")).split())

            async def kill(node):
                await stop(processes[node])

            endpoints = {node: ("127.0.0.1", port) for node, port in ports.items()}
            await run_mixed(directory, options, endpoints, leader, elected, start, kill,
                            stop_all, status)
            return
        if options.check_transfer_reply_loss:
            target = next(node for node in NODES if node != leader)
            route = links[leader, target]
            original = await client(leader, "put-once", "c41", "1", "handoff-reply", "before")
            index = int(original.split()[-1])
            await elected(NODES, index, expected=leader)
            status = dict(field.split("=", 1) for field in (await client(leader, "ping")).split())
            route.cut()
            route.hold_ack = (0x1e, 0x1f)
            route.enabled = True
            began = time.monotonic()
            transfer = asyncio.create_task(client(leader, "transfer-leadership", str(target)))
            try:
                await asyncio.wait_for(route.ack_held.wait(), 4)
                result = await transfer
                assert result == f"leadership transferred to node {target} in term {int(status['term']) + 1}"
                elapsed_ms = 1000 * (time.monotonic() - began)
                await elected(NODES, index, expected=target)
                await client(target, "put", "handoff-reply", "after")
                assert await client(target, "put-once", "c41", "1", "handoff-reply", "before") == original
                assert await client(target, "get", "handoff-reply") == "after"
            finally:
                route.cut()
                transfer.cancel()
                await asyncio.gather(transfer, return_exceptions=True)
            print(f"leader={leader} target={target} held_timeout_now_ack=true "
                  f"handoff_confirmed_ms={elapsed_ms:.1f} retry_preserved_new_value=true", flush=True)
            return
        if options.check_small_snapshot_retry:
            follower = next(node for node in NODES if node != leader)
            replication = links[leader, follower]
            replication.cut()
            await stop(processes[follower])
            for offset in range(12):
                ack = await client(leader, "put", f"snapshot-{offset}", "committed")
            index = int(ack.split()[-1])
            status = dict(field.split("=", 1) for field in (await client(leader, "ping")).split())
            assert 8 <= int(status["snapshot_index"]) < index, status

            replication.hold_ack = (0x14, 0x15)
            replication.enabled = True
            try:
                await start(follower)
                await asyncio.wait_for(replication.ack_held.wait(), 5)
                began = time.monotonic()
                await asyncio.wait_for(elected(NODES, index, expected=leader), 5)
                elapsed_ms = 1000 * (time.monotonic() - began)
            finally:
                replication.cut()
            print(f"leader={leader} recovered_follower={follower} held_snapshot_ack=true "
                  f"applied_index={index} catchup_after_stall_ms={elapsed_ms:.1f}", flush=True)
            return
        if options.check_follower_read:
            key = "follower-read"
            follower = next(node for node in NODES if node != leader)
            starting_ack = await client(leader, "put", key, "before")
            leader = await elected(NODES, int(starting_ack.split()[-1]), expected=leader)
            assert await client(follower, "get", key) == "before"
            assert await client(follower, "scan", key, "1") == f"{key}\tbefore"
            await client(follower, "put", key, "invalid", expected_errors=(b"this node is not the leader",))

            # The follower can request ReadIndex while the leader's replication
            # stream to that follower is cut. Keep the other voter available.
            replication = links[leader, follower]
            replication.cut()
            index = int((await client(leader, "put", key, "after")).split()[-1])
            stale = dict(field.split("=", 1) for field in (await client(follower, "ping")).split())
            assert int(stale["applied"]) < index, stale
            await client(follower, "get", key, expected_errors=(b"replica did not apply the confirmed read index",))

            waiting = asyncio.create_task(client(follower, "get", key))
            try:
                await asyncio.sleep(0.1)
                assert not waiting.done(), "the follower completed a read before replication resumed"
            finally:
                replication.enabled = True
            assert await waiting == "after"

            for edge, link in links.items():
                if follower in edge:
                    link.cut()
            next_index = int((await client(leader, "put", key, "latest")).split()[-1])
            await client(follower, "get", key,
                         expected_errors=FOLLOWER_READ_REFUSALS)
            for link in links.values():
                link.enabled = True
            await elected(NODES, next_index, expected=leader)
            await stop(processes[leader])
            survivors = [node for node in NODES if node != leader]
            replacement = await elected(survivors, next_index)
            remaining_follower = next(node for node in survivors if node != replacement)
            assert await client(remaining_follower, "get", key) == "latest"
            print(f"initial_leader={leader} replacement={replacement} read_waited_for_apply=true "
                  "lagging_read_timed_out=true isolated_read_refused=true follower_write_refused=true", flush=True)
            return
        if options.check_reply_loss:
            dropped = asyncio.get_running_loop().create_future()

            async def discard_reply(reader, writer):
                upstream = None
                try:
                    remote, upstream = await asyncio.open_connection("127.0.0.1", ports[leader])
                    header = await reader.readexactly(4)
                    upstream.write(header + await reader.readexactly(int.from_bytes(header, "big")))
                    await upstream.drain()
                    size = int.from_bytes(await remote.readexactly(4), "big")
                    if not 5 <= size <= 4096:
                        raise RuntimeError(f"unexpected Raft reply size {size}")
                    dropped.set_result(await remote.readexactly(size))
                    # Close both ends without sending any bytes to the client.
                except Exception as error:
                    dropped.set_exception(error)
                finally:
                    if upstream is not None:
                        upstream.close()
                    writer.close()

            proxy = await asyncio.start_server(discard_reply, "127.0.0.1", 0)
            async with proxy:
                request = ("c71e17", "1", "lost-reply", "before")
                await client(leader, "put-once", *request,
                             reply_loss_port=proxy.sockets[0].getsockname()[1])
                reply = await asyncio.wait_for(dropped, 2)
            if reply[0] != 0x81 or int.from_bytes(reply[1:5], "big") != len(reply) - 5:
                raise RuntimeError(f"expected a successful Raft reply at the proxy: {reply!r}")
            original_ack = reply[5:].decode()
            if not original_ack.startswith("committed index "):
                raise RuntimeError(f"unexpected write acknowledgement {original_ack!r}")
            index = int(original_ack.split()[-1])
            if await elected(NODES, index) != leader:
                raise RuntimeError("leader changed before the retry partition")
            for edge, link in links.items():
                if leader in edge:
                    link.cut()
            await client(leader, "put-once", *request, reject=True)
            await stop(processes[leader])
            survivors = [n for n in NODES if n != leader]
            replacement = await elected(survivors, index)
            replacement = await check(replacement, "lost-reply", "before", survivors)
            replacement, _ = await routed(survivors, replacement, "put", "lost-reply", "after")
            replacement, retry_ack = await routed(survivors, replacement, "put-once", *request)
            if retry_ack != original_ack:
                raise RuntimeError(f"retry returned {retry_ack!r}, expected {original_ack!r}")
            await check(replacement, "lost-reply", "after", survivors)
            print(f"original_leader={leader} replacement={replacement} original_index={index} "
                  "dropped_reply=true minority_retry_refused=true retry_preserved_new_value=true", flush=True)
            return
        if options.check_follower_rejoin:
            ack = await client(leader, "put", "rejoin", "before")
            index = int(ack.split()[-1])
            leader = await elected(NODES, index)
            initial = dict(field.split("=", 1) for field in (await client(leader, "ping")).split())
            follower = next(n for n in NODES if n != leader)
            for edge, link in links.items():
                if follower in edge:
                    link.cut()
            await asyncio.sleep(2.0)
            isolated = dict(field.split("=", 1) for field in (await client(follower, "ping")).split())
            ack = await client(leader, "put", "rejoin", "after")
            index = int(ack.split()[-1])
            for link in links.values():
                link.enabled = True
            healed = await elected(NODES, index)
            status = dict(field.split("=", 1) for field in (await client(healed, "ping")).split())
            print(f"initial_term={initial['term']} isolated_term={isolated['term']} "
                  f"healed_term={status['term']} initial_leader={leader} healed_leader={healed}", flush=True)
            if isolated["term"] != initial["term"] or status["term"] != initial["term"] or healed != leader:
                raise RuntimeError("isolated follower advanced the term or disrupted the healthy leader")
            await check(healed, "rejoin", "after")
            await stop(processes[healed])
            survivors = [n for n in NODES if n != healed]
            replacement = await elected(survivors, index)
            await check(replacement, "rejoin", "after", survivors)
            print(f"replacement={replacement} preserved_value=true", flush=True)
            return
        if options.check_asymmetric_failover:
            ack = await client(leader, "put", "asymmetric", "before")
            leader = await elected(NODES, int(ack.split()[-1]))
            candidate = next(n for n in NODES if n != leader)
            for edge, link in links.items():
                if edge != (candidate, leader):
                    link.cut()
            began = time.monotonic()
            reachable = [candidate, leader]
            replacement = await elected(reachable, int(ack.split()[-1]), expected=candidate)
            await check(replacement, "asymmetric", "before", reachable)
            await routed(reachable, replacement, "put", "asymmetric", "after")
            await check(replacement, "asymmetric", "after", reachable)
            elapsed_ms = (time.monotonic() - began) * 1000
            print(f"initial_leader={leader} replacement={replacement} elapsed_ms={elapsed_ms:.1f} "
                  "preserved_value=true committed_new_value=true", flush=True)
            return
        if options.stalled_peer:
            # Leave the majority path healthy. The old leader-to-follower
            # stream is closed, and reconnects are accepted without responses.
            lagging = next(n for n in NODES if n != leader)
            for edge, link in links.items():
                if lagging in edge:
                    link.cut()
            stalled = links[leader, lagging]
            stalled.stall = asyncio.Event()
            stalled.enabled = True
            try:
                await asyncio.wait_for(stalled.stall_entered.wait(), 2)
                began = time.monotonic()
                ack = await client(leader, "put", "stalled-peer", "committed")
                write_ms = 1000 * (time.monotonic() - began)
                began = time.monotonic()
                actual = await client(leader, "get", "stalled-peer")
                read_ms = 1000 * (time.monotonic() - began)
                assert actual == "committed", actual
                print(f"stalled_peer_write_ms={write_ms:.2f} stalled_peer_read_ms={read_ms:.2f}", flush=True)
                if max(write_ms, read_ms) >= options.max_ms:
                    raise RuntimeError(f"healthy quorum exceeded {options.max_ms} ms")
            finally:
                stalled.stall.set()
                stalled.stall = None
                for link in links.values():
                    link.enabled = True
            leader = await elected(NODES, int(ack.split()[-1]))
            await check(leader, "stalled-peer", "committed")
            return
        started = time.monotonic()
        iteration = 0
        election_times = []
        retry_acks = {}
        while iteration < options.rounds or time.monotonic() - started < options.seconds:
            iteration += 1
            old = leader
            key = f"key-{iteration % 64}"
            value = f"round-{iteration}"
            if options.sequenced:
                _, before = await routed(NODES, old, "put-once", *sequenced_args(iteration, key))
                retry_acks[key] = before
            else:
                _, before = await routed(NODES, old, "put", key, "before")
            old = await elected(NODES, int(before.split()[-1]))
            for edge, link in links.items():
                if old in edge:
                    link.cut()
            majority = [n for n in NODES if n != old]
            began = time.monotonic()
            leader = await elected(majority)
            election_ms = 1000 * (time.monotonic() - began)
            election_times.append(election_ms)
            leader = await check(leader, key, "before", majority)
            leader, ack = await routed(majority, leader, "put", key, value)
            if options.sequenced:
                leader = await check_retry(majority, leader, iteration, key, before)
                leader = await check(leader, key, value, majority)
            if options.verify_follower_reads:
                follower = next(node for node in majority if node != leader)
                await check_follower_read(follower, "get", key, value)
            await client(old, "get", key, reject=True)
            await client(old, "put", key, "minority", reject=True)
            if options.scan:
                await client(old, "scan", key, "1", reject=True)
            for link in links.values():
                link.enabled = True
            leader = await elected(NODES, int(ack.split()[-1]))
            leader = await check(leader, key, value)
            if options.scan:
                leader, row = await routed(NODES, leader, "scan", key, "1")
                if row != f"{key}\t{value}":
                    raise RuntimeError(f"scan returned {row!r} for key {key}")
                if options.verify_follower_reads:
                    follower = next(node for node in NODES if node != leader)
                    await check_follower_read(follower, "scan", key, f"{key}\t{value}", "1")
            # Force the former minority to participate in the next read quorum.
            other = next(n for n in NODES if n not in (old, leader))
            await stop(processes[other])
            leader = await check(leader, key, value, [n for n in NODES if n != other])
            await start(other)
            leader = await elected(NODES, int(ack.split()[-1]))
            leader = await check(leader, key, value)
            if iteration <= 5 or iteration % 50 == 0:
                print(f"round={iteration} isolated={old} leader={leader} "
                      f"election_ms={election_ms:.1f} redirects={redirects} {ack}", flush=True)
        for node in NODES:
            await stop(processes[node])
        for node in NODES:
            await start(node)
        leader = await elected(NODES, int(ack.split()[-1]))
        for i in range(max(1, iteration - 63), iteration + 1):
            key = f"key-{i % 64}"
            if options.sequenced:
                leader = await check_retry(NODES, leader, i, key, retry_acks[key])
            leader = await check(leader, key, f"round-{i}")
        election_times.sort()
        median = election_times[math.ceil(iteration * 0.50) - 1]
        tail = election_times[math.ceil(iteration * 0.99) - 1]
        print(f"passed rounds={iteration} elapsed_s={time.monotonic() - started:.1f} "
              f"redirects={redirects} restart_keys={min(iteration, 64)} "
              f"election_p50_ms={median:.1f} election_p99_ms={tail:.1f} "
              f"election_max_ms={election_times[-1]:.1f}", flush=True)
        if options.verify_follower_reads:
            print(f"verified_follower_gets={iteration} verified_follower_scans={iteration if options.scan else 0} "
                  f"follower_read_retries={follower_read_retries}", flush=True)


@contextmanager
def closing_output(output_dir):
    if output_dir is not None:
        output_dir.mkdir(parents=True)
        yield output_dir.resolve()
    else:
        with tempfile.TemporaryDirectory(prefix="kvraft-partition-") as root:
            yield Path(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--seconds", type=int, default=0)
    parser.add_argument("--output-dir", type=Path, help="retain logs and node data in a new directory")
    add_workload_arguments(parser)
    parser.add_argument("--binary", type=lambda path: Path(path).resolve(), default=BIN)
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument("--mixed-failover", action="store_true", help="run concurrent verified reads and writes while killing leaders")
    scenario.add_argument("--stalled-peer", action="store_true", help="exercise a healthy quorum with one silent peer")
    scenario.add_argument("--check-follower-rejoin", action="store_true", help="check pre-vote during follower isolation and genuine failover")
    scenario.add_argument("--check-asymmetric-failover", action="store_true", help="check leader stepdown when only its successor can reach it")
    scenario.add_argument("--check-reply-loss", action="store_true", help="discard an acknowledged client reply, kill the leader, and retry")
    scenario.add_argument("--check-follower-read", action="store_true", help="check follower read barriers while replication is lagging or partitioned")
    scenario.add_argument("--append-catch-up-entries", type=int, metavar="COUNT",
                          help="measure a follower catching up on a retained AppendEntries backlog")
    scenario.add_argument("--check-small-snapshot-retry", action="store_true", help="hold one small snapshot acknowledgement until the leader reconnects")
    scenario.add_argument("--check-transfer-reply-loss", action="store_true", help="hold a TimeoutNow acknowledgement during a planned handoff")
    parser.add_argument("--max-ms", type=float, default=250, help="stalled peer latency check per operation")
    parser.add_argument("--scan", action="store_true", help="verify scans during quorum loss and after healing")
    parser.add_argument("--sequenced", action="store_true", help="verify durable write retries after failover and restart")
    parser.add_argument("--split-peer-listeners", action="store_true", help="route Raft traffic to dedicated peer ports")
    parser.add_argument("--inherited-listeners", action="store_true", help="pass bound listeners to the initial Unix node processes")
    parser.add_argument("--verify-follower-reads", action="store_true", help="verify follower reads during partition rounds")
    parser.add_argument("--snapshot-every", type=int, help="override the retained-entry snapshot threshold")
    opts = parser.parse_args()
    if opts.rounds < 1 or opts.seconds < 0 or opts.max_ms <= 0:
        parser.error("rounds and max-ms must be positive and seconds nonnegative")
    if opts.snapshot_every is not None and opts.snapshot_every < 1:
        parser.error("snapshot-every must be positive")
    if opts.inherited_listeners and os.name != "posix":
        parser.error("inherited listeners require Unix")
    if opts.mixed_failover:
        validate_workload(parser, opts)
        opts.verify_follower_reads = True
        opts.split_peer_listeners = True
        opts.inherited_listeners = os.name == "posix"
    if opts.append_catch_up_entries is not None:
        count = opts.append_catch_up_entries
        if not 1 <= count <= 16_384 or not 1 <= opts.workers <= 12 or not 4 <= opts.value_bytes <= 65_536:
            parser.error("append catch-up requires 1 to 16,384 entries, 1 to 12 workers, and 4 to 65,536 bytes per value")
        if opts.snapshot_every is None:
            opts.snapshot_every = count + 1024
        elif opts.snapshot_every <= count + 1:
            parser.error("append catch-up requires a snapshot threshold above the backlog")
        opts.split_peer_listeners = True
        opts.inherited_listeners = os.name == "posix"
    with closing_output(opts.output_dir) as root:
        try:
            asyncio.run(run(root, opts))
        except Exception:
            for path in sorted(root.glob("*.log")):
                print(path.name, path.read_text()[-1200:])
            raise
