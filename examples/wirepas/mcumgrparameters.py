"""Get the "MCUmgr" (AKA SMP) parameters."""

import argparse
import asyncio
import sys
from typing import Final

from smpclient import SMPClient
from smpclient.generics import success
from smpclient.requests.os_management import MCUMgrParametersRead
from smpclient.transport.wirepas import SMPWirepasTransport


async def main() -> int:
    parser = argparse.ArgumentParser(description="Read MCUmgr parameters from an SMP server")
    parser.add_argument("address", type=int, help="The Wirepas Node address to connect to")
    address = parser.parse_args().address

    async with SMPClient(SMPWirepasTransport(), address) as client:
        print(f"Client MTU is {client._transport.mtu}B")
        print(f"Client max unencoded size is {client._transport.max_unencoded_size}B")

        print("Sending request...", flush=True)
        response: Final = await client.request(MCUMgrParametersRead())
        if not success(response):
            print(f"Received error: {response}", file=sys.stderr)
            return 1
        print(f"Received response: {response}")
        return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
