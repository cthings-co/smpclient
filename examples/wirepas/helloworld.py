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
    parser.add_argument("--sink-id", default="sink0", help="Local Wirepas sink ID")
    parser.add_argument(
        "--csma-hops",
        type=int,
        choices=range(1, 16),
        metavar="1..15",
        help="Use unacknowledged CSMA-CA with this hop limit",
    )
    args = parser.parse_args()
    transport = SMPWirepasTransport(sink_id=args.sink_id, csma_hops=args.csma_hops)

    async with SMPClient(transport, args.address) as client:
        print("Sending request...", flush=True)
        response: Final = await client.request(EchoWrite(d="Hello, World!"))
        if not success(response):
            print(f"Received error: {response}", file=sys.stderr)
            return 1
        print(f"Received response: {response}")
        return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
