"""Echo "Hello, World!" from an SMP server."""

import argparse
import asyncio
import logging
import sys
from typing import Final

from smpclient import SMPClient
from smpclient.generics import success
from smpclient.requests.os_management import EchoWrite
from smpclient.transport.wirepas import SMPWirepasTransport

logging.basicConfig(level=logging.DEBUG)


async def main() -> int:
    parser = argparse.ArgumentParser(description="Echo 'Hello, World!' from an SMP server")
    parser.add_argument("address", type=int, help="The Wirepas Node address to connect to")
    address = parser.parse_args().address

    async with SMPClient(SMPWirepasTransport(), address) as client:
        print("Sending request...", flush=True)
        response: Final = await client.request(EchoWrite(d="Hello, World!"))
        if not success(response):
            print(f"Received error: {response}", file=sys.stderr)
            return 1
        print(f"Received response: {response}")
        return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
