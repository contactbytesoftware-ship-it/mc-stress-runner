#!/usr/bin/env python3
"""Minecraft Java stress tool (asyncio). For servers you own or may test."""

import argparse
import asyncio
import os
import random
import socket
import string
import struct
import sys
import time

MAGIC = None


def varint(value: int) -> bytes:
    value &= 0xFFFFFFFF
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def mc_string(text: str) -> bytes:
    data = text.encode()
    return varint(len(data)) + data


def frame(body: bytes) -> bytes:
    return varint(len(body)) + body


def handshake(host: str, port: int, next_state: int) -> bytes:
    body = varint(0) + varint(47) + mc_string(host) + struct.pack(">H", port) + varint(next_state)
    return frame(body)


def status_request() -> bytes:
    return frame(varint(0))


def login_start() -> bytes:
    name = "bot_" + "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(7))
    return frame(varint(0) + mc_string(name))


class Stats:
    def __init__(self) -> None:
        self.connections = 0
        self.packets = 0
        self.errors = 0
        self.held = 0
        self.running = True


async def one_status(host: str, port: int, stats: Stats) -> None:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, limit=4096), timeout=3.0
        )
    except Exception:
        stats.errors += 1
        await asyncio.sleep(0)
        return
    stats.connections += 1
    try:
        writer.write(handshake(host, port, 1))
        writer.write(status_request())
        stats.packets += 2
        await asyncio.wait_for(writer.drain(), timeout=2.0)
        await asyncio.wait_for(reader.read(1024), timeout=0.5)
    except Exception:
        stats.errors += 1
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def one_login(host: str, port: int, stats: Stats) -> None:
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, limit=4096), timeout=3.0
        )
    except Exception:
        stats.errors += 1
        return
    stats.connections += 1
    try:
        writer.write(handshake(host, port, 2))
        writer.write(login_start())
        stats.packets += 2
        await asyncio.wait_for(writer.drain(), timeout=2.0)
        await asyncio.sleep(0.15)
    except Exception:
        stats.errors += 1
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def status_worker(host: str, port: int, stats: Stats) -> None:
    while stats.running:
        await one_status(host, port, stats)


async def login_worker(host: str, port: int, stats: Stats) -> None:
    while stats.running:
        await one_login(host, port, stats)


async def hold_worker(host: str, port: int, stats: Stats, limit: int, held: list) -> None:
    while stats.running and len(held) < limit:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, limit=4096), timeout=3.0
            )
        except Exception:
            stats.errors += 1
            await asyncio.sleep(0.01)
            continue
        try:
            writer.write(handshake(host, port, 2))
            writer.write(login_start())
            stats.packets += 2
            await asyncio.wait_for(writer.drain(), timeout=2.0)
        except Exception:
            stats.errors += 1
            writer.close()
            continue
        stats.connections += 1
        held.append(writer)
        stats.held = len(held)
    while stats.running:
        await asyncio.sleep(0.2)


def resolve(host: str) -> str:
    try:
        return socket.gethostbyname(host)
    except Exception:
        return host


async def main_async(args: argparse.Namespace) -> int:
    stats = Stats()
    host = args.host
    port = args.port

    if args.mode == "srv" and MAGIC is None:
        pass

    print(f"target {host}:{port} mode={args.mode} conns={args.conns} duration={args.duration}", flush=True)

    held = []
    tasks = []
    if args.mode == "hold":
        limit = args.conns
        tasks = [asyncio.create_task(hold_worker(host, port, stats, limit, held))]
    else:
        worker = status_worker if args.mode == "status" else login_worker
        tasks = [asyncio.create_task(worker(host, port, stats)) for _ in range(args.conns)]

    started = time.time()
    last_conn = 0
    last_packets = 0
    last_time = started
    try:
        while True:
            await asyncio.sleep(1.0)
            now = time.time()
            if args.duration > 0 and now - started >= args.duration:
                break
            elapsed = max(now - last_time, 0.001)
            print(
                f"conn/s={int((stats.connections - last_conn) / elapsed)} "
                f"total={stats.connections} packets={stats.packets} "
                f"errors={stats.errors} held={stats.held}",
                flush=True,
            )
            last_conn = stats.connections
            last_packets = stats.packets
            last_time = now
    finally:
        stats.running = False
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for writer in held:
            writer.close()
        print(f"done total={stats.connections} packets={stats.packets} errors={stats.errors}", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Minecraft Java stress tool (owner-permitted tests only).")
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", type=int, default=25565)
    parser.add_argument("--mode", choices=["status", "login", "hold"], default="status")
    parser.add_argument("--conns", type=int, default=200, help="workers for status/login, socket cap for hold")
    parser.add_argument("--duration", type=int, default=60)
    args = parser.parse_args()
    if args.conns < 1:
        args.conns = 1
    if args.mode != "hold":
        args.conns = min(args.conns, 5000)
    print(f"resolved {args.host} -> {resolve(args.host)}", flush=True)
    try:
        return asyncio.run(main_async(args))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
