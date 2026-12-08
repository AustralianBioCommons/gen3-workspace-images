import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from rstudio_activity_proxy import ActivityProxy, ActivityState, process_cpu_ticks


async def http_request(port: int, path: str) -> tuple[str, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(
        f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode()
    )
    await writer.drain()
    response = await reader.read()
    writer.close()
    await writer.wait_closed()
    head, body = response.split(b"\r\n\r\n", 1)
    return head.decode(), body


class ActivityProxyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        async def backend(reader, writer):
            await reader.readuntil(b"\r\n\r\n")
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\n"
                b"rstudio"
            )
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        self.backend = await asyncio.start_server(backend, "127.0.0.1", 0)
        backend_port = self.backend.sockets[0].getsockname()[1]
        self.now = 1000.0
        self.state = ActivityState(now=lambda: self.now)
        self.proxy = ActivityProxy(
            self.state,
            "127.0.0.1",
            0,
            "127.0.0.1",
            backend_port,
            ignored_activity_paths={b"/unsupported_browser.htm"},
        )
        self.server = await self.proxy.start()
        self.port = self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.server.close()
        self.backend.close()
        await self.server.wait_closed()
        await self.backend.wait_closed()

    async def test_status_is_jupyter_compatible_and_does_not_mark_activity(self):
        self.now = 2000.0
        head, body = await http_request(self.port, "/api/status")
        payload = json.loads(body)
        self.assertIn("200 OK", head)
        self.assertEqual(payload["last_activity"], "1970-01-01T00:16:40Z")
        self.assertEqual(self.state.last_activity, 1000.0)

    async def test_rstudio_requests_are_forwarded_and_mark_activity(self):
        self.now = 2000.0
        head, body = await http_request(self.port, "/")
        self.assertIn("200 OK", head)
        self.assertEqual(body, b"rstudio")
        self.assertEqual(self.state.last_activity, 2000.0)

    async def test_readiness_probes_are_forwarded_without_marking_activity(self):
        self.now = 2000.0
        head, body = await http_request(self.port, "/unsupported_browser.htm")
        self.assertIn("200 OK", head)
        self.assertEqual(body, b"rstudio")
        self.assertEqual(self.state.last_activity, 1000.0)


class ProcStatTests(unittest.TestCase):
    def test_reads_cpu_ticks_for_configured_uid(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_dir = Path(directory)
            (pid_dir / "status").write_text(
                "Name:\trsession\nUid:\t1000\t1000\t1000\t1000\n"
            )
            fields = ["S"] + ["0"] * 10 + ["41", "1"] + ["0"] * 10
            (pid_dir / "stat").write_text("123 (R worker) " + " ".join(fields))
            self.assertEqual(process_cpu_ticks(pid_dir, 1000), 42)
            self.assertIsNone(process_cpu_ticks(pid_dir, 1001))


if __name__ == "__main__":
    unittest.main()
