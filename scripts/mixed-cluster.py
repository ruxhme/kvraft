"""Verify mixed-workload failover on three separately managed replicas."""

import argparse
import asyncio
import json
import os
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

from mixed_failover import Wire, add_workload_arguments, run_mixed, validate_workload


def endpoint(address):
    try:
        parts = urlsplit(f"//{address}")
        if parts.hostname and parts.port and not any(
            (parts.path, parts.query, parts.fragment, parts.username is not None)
        ):
            return parts.hostname, parts.port
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected HOST:PORT or [IPv6]:PORT")


async def run(options, endpoints):
    started = set()

    async def control(action, node):
        process = await asyncio.create_subprocess_exec(options.controller, action, str(node))
        try:
            code = await asyncio.wait_for(process.wait(), options.control_timeout)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        if code:
            raise RuntimeError(f"controller {action} {node} exited with status {code}")

    async def start(node):
        started.add(node)
        await control("start", node)

    async def stop_all():
        stopping = sorted(started)
        results = await asyncio.gather(*(control("stop", node) for node in stopping),
                                       return_exceptions=True)
        errors = []
        for node, result in zip(stopping, results):
            if isinstance(result, BaseException):
                errors.append(str(result))
            else:
                started.remove(node)
        if errors:
            raise RuntimeError("controller cleanup failed: " + ", ".join(errors))

    async def status(node):
        with closing(Wire(endpoints)) as wire:
            reply = await wire.request(node, b"\x01")
        if reply[0] != 0x81:
            raise ValueError(f"invalid ping response from endpoint for node {node}")
        state = dict(field.split("=", 1) for field in Wire.text(reply).split())
        if state["node"] != str(node):
            raise RuntimeError(f"endpoint for node {node} reported node {state['node']}")
        if state["follower_reads"] != "true":
            raise RuntimeError(f"node {node} must enable follower reads")
        if options.wal_backend and state["wal_backend"] != options.wal_backend:
            raise RuntimeError(f"node {node} reported WAL backend {state['wal_backend']}")
        return state

    async def elected(nodes, applied=0, expected=None):
        deadline = time.monotonic() + 12
        states = []
        while time.monotonic() < deadline:
            try:
                states = await asyncio.gather(*(status(node) for node in nodes))
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError):
                await asyncio.sleep(0.05)
                continue
            leaders = [state for state in states if state["role"] == "leader"]
            if len(leaders) == 1:
                leader = leaders[0]
                node = int(leader["node"])
                if (expected is None or expected == node) and all(
                    state["term"] == leader["term"] and state["leader"] == leader["node"]
                    and int(state["applied"]) >= applied for state in states
                ):
                    return node
            await asyncio.sleep(0.05)
        raise RuntimeError(f"no convergence for {nodes} at index {applied}: {states}")

    async def kill(node):
        await control("kill", node)

    nodes = tuple(endpoints)
    try:
        for node in nodes:
            await start(node)
        leader = await elected(nodes)
        await run_mixed(options.output_dir, options, endpoints, leader, elected, start, kill,
                        stop_all, status)
    finally:
        await stop_all()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", action="append", type=endpoint, required=True,
                        help="client endpoint, repeated in node ID order (1, 2, 3)")
    parser.add_argument("--controller", type=Path, required=True,
                        help="executable accepting start, kill or stop followed by a node ID")
    parser.add_argument("--control-timeout", type=int, default=90,
                        help="maximum seconds allowed per controller invocation")
    parser.add_argument("--wal-backend", choices=("blocking", "io_uring"),
                        help="require the named backend on all replicas")
    parser.add_argument("--output-dir", type=Path, required=True, help="new evidence directory")
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--rounds", type=int, default=5)
    add_workload_arguments(parser)
    options = parser.parse_args()
    if len(options.node) != 3 or len(set(options.node)) != 3:
        parser.error("provide three distinct --node endpoints in node ID order")
    if options.rounds < 1 or options.control_timeout < 1:
        parser.error("rounds and control timeout must be positive")
    validate_workload(parser, options)
    options.controller = options.controller.resolve()
    if not options.controller.is_file() or not os.access(options.controller, os.X_OK):
        parser.error("controller must be an executable file")
    try:
        options.output_dir.mkdir(parents=True)
    except FileExistsError:
        parser.error("output directory must be new")
    endpoints = dict(enumerate(options.node, 1))
    settings = dict(endpoints=endpoints, seconds=options.seconds, rounds=options.rounds,
                    workers=options.workers, rate=options.rate, value_bytes=options.value_bytes,
                    wal_backend=options.wal_backend)
    (options.output_dir / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
    asyncio.run(run(options, endpoints))


if __name__ == "__main__":
    main()
