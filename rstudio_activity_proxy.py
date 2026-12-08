#!/usr/bin/env python3
"""RStudio TCP proxy exposing Jupyter-compatible workspace activity status."""

import asyncio
import glob
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Set


def iso8601(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace("+00:00", "Z")


class ActivityState:
    def __init__(self, now=time.time):
        self._now = now
        self.started = now()
        self.last_activity = self.started
        self.connections = 0

    def mark(self) -> None:
        self.last_activity = self._now()

    def payload(self) -> dict:
        return {
            "started": iso8601(self.started),
            "last_activity": iso8601(self.last_activity),
            "connections": self.connections,
        }


def process_cpu_ticks(pid_dir: Path, activity_uid: int) -> Optional[int]:
    """Return user+system CPU ticks for a process owned by activity_uid."""
    try:
        status = (pid_dir / "status").read_text()
        uid_line = next(line for line in status.splitlines() if line.startswith("Uid:"))
        effective_uid = int(uid_line.split()[2])
        if effective_uid != activity_uid:
            return None

        stat = (pid_dir / "stat").read_text()
        # The command in /proc/PID/stat is parenthesized and may contain spaces.
        fields = stat[stat.rfind(")") + 2 :].split()
        return int(fields[11]) + int(fields[12])
    except (FileNotFoundError, IndexError, StopIteration, ValueError, PermissionError):
        return None


def total_cpu_ticks(proc_root: Path, activity_uid: int) -> int:
    total = 0
    for path in glob.glob(str(proc_root / "[0-9]*")):
        ticks = process_cpu_ticks(Path(path), activity_uid)
        if ticks is not None:
            total += ticks
    return total


async def monitor_cpu(
    state: ActivityState,
    proc_root: Path,
    activity_uid: int,
    interval: float,
    threshold_ticks: int,
) -> None:
    previous = total_cpu_ticks(proc_root, activity_uid)
    while True:
        await asyncio.sleep(interval)
        current = total_cpu_ticks(proc_root, activity_uid)
        if current - previous >= threshold_ticks:
            state.mark()
        previous = current


class ActivityProxy:
    def __init__(
        self,
        state: ActivityState,
        listen_host: str,
        listen_port: int,
        upstream_host: str,
        upstream_port: int,
        ignored_activity_paths: Optional[Set[bytes]] = None,
    ):
        self.state = state
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.ignored_activity_paths = ignored_activity_paths or set()
        self.server: Optional[asyncio.AbstractServer] = None

    async def start(self) -> asyncio.AbstractServer:
        self.server = await asyncio.start_server(
            self.handle_client,
            self.listen_host,
            self.listen_port,
            limit=64 * 1024,
        )
        return self.server

    async def handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        upstream_writer = None
        try:
            request_head = await reader.readuntil(b"\r\n\r\n")
            request_line = request_head.split(b"\r\n", 1)[0].split()
            request_target = (
                request_line[1].split(b"?", 1)[0] if len(request_line) >= 2 else b""
            )

            if request_target == b"/api/status":
                await self.write_status(writer)
                return

            mark_activity = request_target not in self.ignored_activity_paths
            if mark_activity:
                self.state.mark()
            upstream_reader, upstream_writer = await asyncio.open_connection(
                self.upstream_host, self.upstream_port
            )
            self.state.connections += 1
            upstream_writer.write(request_head)
            await upstream_writer.drain()

            client_to_upstream = asyncio.create_task(
                self.relay(reader, upstream_writer, mark_activity=mark_activity)
            )
            upstream_to_client = asyncio.create_task(
                self.relay(upstream_reader, writer, mark_activity=False)
            )
            tasks = {client_to_upstream, upstream_to_client}
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*done, *pending, return_exceptions=True)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            if upstream_writer is not None:
                self.state.connections = max(0, self.state.connections - 1)
                upstream_writer.close()
                await upstream_writer.wait_closed()
            writer.close()
            await writer.wait_closed()

    async def relay(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        mark_activity: bool,
    ) -> None:
        while data := await reader.read(64 * 1024):
            if mark_activity:
                self.state.mark()
            writer.write(data)
            await writer.drain()

    async def write_status(self, writer: asyncio.StreamWriter) -> None:
        body = json.dumps(self.state.payload(), separators=(",", ":")).encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: application/json\r\n"
            + f"Content-Length: {len(body)}\r\n".encode()
            + b"Cache-Control: no-store\r\nConnection: close\r\n\r\n"
            + body
        )
        await writer.drain()


async def main() -> None:
    state = ActivityState()
    ignored_paths = {
        path.strip().encode()
        for path in os.getenv(
            "ACTIVITY_IGNORED_PATHS", "/unsupported_browser.htm"
        ).split(",")
        if path.strip()
    }
    proxy = ActivityProxy(
        state=state,
        listen_host=os.getenv("ACTIVITY_LISTEN_HOST", "0.0.0.0"),
        listen_port=int(os.getenv("ACTIVITY_LISTEN_PORT", "8787")),
        upstream_host=os.getenv("RSTUDIO_UPSTREAM_HOST", "127.0.0.1"),
        upstream_port=int(os.getenv("RSTUDIO_UPSTREAM_PORT", "8788")),
        ignored_activity_paths=ignored_paths,
    )
    server = await proxy.start()
    cpu_task = asyncio.create_task(
        monitor_cpu(
            state=state,
            proc_root=Path(os.getenv("ACTIVITY_PROC_ROOT", "/proc")),
            activity_uid=int(os.getenv("ACTIVITY_UID", "1000")),
            interval=float(os.getenv("ACTIVITY_CPU_INTERVAL_SECONDS", "5")),
            threshold_ticks=int(os.getenv("ACTIVITY_CPU_THRESHOLD_TICKS", "25")),
        )
    )
    try:
        async with server:
            await server.serve_forever()
    finally:
        cpu_task.cancel()
        await asyncio.gather(cpu_task, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
