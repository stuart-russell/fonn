import asyncio
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fonn import Client


class ClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.subscribed = asyncio.Event()
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]
        self.endpoint = f"tcp://127.0.0.1:{port}"

    async def asyncTearDown(self) -> None:
        self.server.close()
        await self.server.wait_closed()

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                request = json.loads(line)
                method = request["method"]
                if method == "hello":
                    result = {
                        "protocol": 1,
                        "server": "test-engine",
                        "session_active": False,
                        "capabilities": ["core", "events"],
                    }
                    await self.respond(writer, request["id"], result)
                elif method == "ping":
                    await self.respond(writer, request["id"], {"pong": True})
                elif method == "subscribe":
                    await self.respond(writer, request["id"], {"subscribed": True})
                    event = {
                        "event": "message.create",
                        "seq": 1,
                        "session": "default",
                        "data": {"message": {"content": "hello"}},
                    }
                    writer.write(json.dumps(event).encode() + b"\n")
                    await writer.drain()
                else:
                    writer.write(
                        json.dumps(
                            {
                                "id": request["id"],
                                "error": {"code": "unknown_method", "message": method},
                            }
                        ).encode()
                        + b"\n"
                    )
                    await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async def respond(
        self, writer: asyncio.StreamWriter, request_id: int, result: dict
    ) -> None:
        writer.write(json.dumps({"id": request_id, "result": result}).encode() + b"\n")
        await writer.drain()

    async def test_hello_ping_and_events(self) -> None:
        client = await Client.connect(self.endpoint)
        try:
            hello = await client.hello("tests")
            self.assertEqual(hello.protocol, 1)
            self.assertEqual(hello.server, "test-engine")
            self.assertFalse(hello.session_active)

            pong = await client.request("ping")
            self.assertEqual(pong, {"pong": True})

            await client.subscribe(["*"])
            event = await asyncio.wait_for(anext(client.events()), timeout=2)
            self.assertEqual(event["event"], "message.create")
            self.assertEqual(event["data"]["message"]["content"], "hello")
        finally:
            await client.close()


if __name__ == "__main__":
    unittest.main()
