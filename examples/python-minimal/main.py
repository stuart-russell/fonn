"""Minimal async Fonn client: QR login, then print message events."""

import asyncio
import os
import sys

from fonn import Client, default_endpoint


async def main() -> None:
    endpoint = sys.argv[1] if len(sys.argv) > 1 else default_endpoint()
    async with await Client.connect(endpoint) as client:
        hello = await client.hello("python-minimal")
        print(f"connected to {hello.server} (protocol {hello.protocol})")

        if not hello.session_active:
            print("Scan this URL with the Discord mobile app:")
            if not await client.qr_login(on_qr=print):
                print("login failed or expired")
                return

        await client.subscribe(["message.create", "presence.update"])
        async for event in client.events():
            if event["event"] == "message.create":
                message = event["data"]["message"]
                print(f"{message['author']['name']}: {message['content']}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
