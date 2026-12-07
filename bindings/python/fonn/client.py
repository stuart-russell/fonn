"""Async and blocking clients for the Fonn engine protocol."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Optional

from .protocol import PROTOCOL_VERSION


class FonnError(Exception):
    """An error returned by the engine, or a transport failure."""

    def __init__(self, code: str, message: str, data: Any = None) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.data = data


@dataclass
class HelloResult:
    protocol: int
    server: str
    session_active: bool
    capabilities: list[str]


def default_endpoint() -> str:
    """Return the default engine endpoint for this platform."""
    if os.name == "nt":
        return "tcp://127.0.0.1:8765"
    base = os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir()
    return str(Path(base) / "fonn" / "engine.sock")


class Client:
    """Async client. Use as an async context manager."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._next_id = 1
        self._pending: dict[int, asyncio.Future] = {}
        self._events: asyncio.Queue[Optional[dict]] = asyncio.Queue()
        self._closed = False
        self._reader_task = asyncio.create_task(self._read_loop())

    @classmethod
    async def connect(cls, endpoint: Optional[str] = None) -> "Client":
        endpoint = endpoint or default_endpoint()
        if endpoint.startswith("tcp://"):
            address = endpoint[len("tcp://") :]
            host, _, port = address.rpartition(":")
            if not host:
                host = "127.0.0.1"
            reader, writer = await asyncio.open_connection(host, int(port))
        else:
            path = endpoint[len("unix://") :] if endpoint.startswith("unix://") else endpoint
            reader, writer = await asyncio.open_unix_connection(path)
        return cls(reader, writer)

    async def hello(
        self,
        client: str = "python",
        token: Optional[str] = None,
        capabilities: Optional[list[str]] = None,
    ) -> HelloResult:
        result = await self.request(
            "hello",
            {
                "client": client,
                "protocol": PROTOCOL_VERSION,
                "capabilities": capabilities or ["events"],
                "token": token,
            },
        )
        return HelloResult(
            protocol=result["protocol"],
            server=result["server"],
            session_active=result["session_active"],
            capabilities=result.get("capabilities", []),
        )

    async def request(
        self,
        method: str,
        params: Optional[dict] = None,
        timeout: float = 30.0,
    ) -> Any:
        if self._closed:
            raise FonnError("closed", "client is closed")
        request_id = self._next_id
        self._next_id += 1
        future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        line = json.dumps({"id": request_id, "method": method, "params": params or {}})
        self._writer.write(line.encode() + b"\n")
        await self._writer.drain()
        try:
            response = await asyncio.wait_for(future, timeout)
        except asyncio.TimeoutError:
            self._pending.pop(request_id, None)
            raise FonnError("timeout", f"{method} timed out") from None
        if "error" in response:
            error = response["error"]
            raise FonnError(
                error.get("code", "error"),
                error.get("message", "unknown error"),
                error.get("data"),
            )
        return response.get("result")

    async def _read_loop(self) -> None:
        try:
            while True:
                line = await self._reader.readline()
                if not line:
                    break
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if "id" in message:
                    future = self._pending.pop(message["id"], None)
                    if future is not None and not future.done():
                        future.set_result(message)
                else:
                    await self._events.put(message)
        finally:
            self._closed = True
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(FonnError("closed", "engine connection closed"))
            self._pending.clear()
            await self._events.put(None)

    async def events(self) -> AsyncIterator[dict]:
        while True:
            event = await self._events.get()
            if event is None:
                return
            yield event

    async def subscribe(self, topics: list[str]) -> Any:
        return await self.request("subscribe", {"topics": topics})

    async def home(self) -> Any:
        return await self.request("home")

    async def channels(self, guild_id: str) -> Any:
        return await self.request("channels", {"guild_id": guild_id})

    async def messages(self, channel_id: str) -> Any:
        return await self.request("messages", {"channel_id": channel_id})

    async def send_message(self, channel_id: str, content: str) -> Any:
        return await self.request(
            "message.send", {"channel_id": channel_id, "content": content}
        )

    async def friends(self) -> Any:
        return await self.request("friends")

    async def presences(self) -> Any:
        return await self.request("presences")

    async def dm_channels(self) -> Any:
        return await self.request("dm.list")

    async def create_dm(self, recipient_id: str) -> Any:
        return await self.request("dm.create", {"recipient_id": recipient_id})

    async def set_status(self, status: str) -> Any:
        return await self.request("status.set", {"status": status})

    async def rest_request(
        self, method: str, path: str, body: Optional[dict] = None
    ) -> Any:
        """Call an arbitrary relative Discord API path through the engine."""
        return await self.request(
            "rest.request", {"method": method, "path": path, "body": body}
        )

    async def qr_login(
        self,
        on_qr: Optional[Callable[[str], None]] = None,
        poll_interval: float = 2.0,
    ) -> bool:
        started = await self.request("auth.qr.start")
        url = started.get("qr_payload", "")
        if on_qr is not None:
            on_qr(url)
        session_id = started.get("session_id")
        while True:
            result = await self.request("auth.qr.poll", {"session_id": session_id})
            if isinstance(result, dict) and result.get("Success") is not None:
                return True
            if result in ("Expired", "Cancelled"):
                return False
            await asyncio.sleep(poll_interval)

    async def close(self) -> None:
        self._closed = True
        self._reader_task.cancel()
        try:
            await self._reader_task
        except asyncio.CancelledError:
            pass
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except Exception:
            pass

    async def __aenter__(self) -> "Client":
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.close()


class SyncClient:
    """Blocking wrapper around :class:`Client`.

    A background thread owns the event loop. ``watch`` blocks until the
    connection closes; callbacks run on the background thread.
    """

    def __init__(self, endpoint: Optional[str] = None, token: Optional[str] = None) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self._client = self._submit(Client.connect(endpoint))
        self._submit(self._client.hello("python-sync", token=token))

    def _submit(self, coroutine: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result()

    def hello(
        self,
        client: str = "python-sync",
        token: Optional[str] = None,
        capabilities: Optional[list[str]] = None,
    ) -> HelloResult:
        return self._submit(self._client.hello(client, token, capabilities))

    def request(self, method: str, params: Optional[dict] = None, timeout: float = 30.0) -> Any:
        return self._submit(self._client.request(method, params, timeout))

    def watch(self, callback: Callable[[dict], None]) -> None:
        async def run() -> None:
            async for event in self._client.events():
                callback(event)

        self._submit(run())

    def rest_request(self, method: str, path: str, body: Optional[dict] = None) -> Any:
        return self.request("rest.request", {"method": method, "path": path, "body": body})

    def qr_login(self, on_qr: Optional[Callable[[str], None]] = None) -> bool:
        return self._submit(self._client.qr_login(on_qr))

    def close(self) -> None:
        try:
            self._submit(self._client.close())
        finally:
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join(timeout=5)

    def __enter__(self) -> "SyncClient":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()
