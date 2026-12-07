# Fonn Python client

A dependency-free Python client for the Fonn engine protocol.

```bash
pip install -e bindings/python
```

Start the engine first:

```bash
cargo run -p fonn-engine -- --socket /tmp/fonn.sock --data-dir /tmp/fonn-data
```

## Async

```python
import asyncio
from fonn import Client

async def main():
    async with await Client.connect("/tmp/fonn.sock") as client:
        hello = await client.hello()
        print(hello.server, hello.session_active)
        await client.qr_login(on_qr=print)
        async for event in client.events():
            if event["event"] == "message.create":
                print(event["data"]["message"]["content"])

asyncio.run(main())
```

## Blocking

```python
from fonn import SyncClient

with SyncClient("/tmp/fonn.sock") as client:
    if client.qr_login(on_qr=print):
        client.watch(lambda event: print(event["event"]))
```

TCP endpoints use `tcp://127.0.0.1:8765`; Unix sockets use a path or `unix:///path`.
The client never stores or prints your Discord token; the engine owns the session.
