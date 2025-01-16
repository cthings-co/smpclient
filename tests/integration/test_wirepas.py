"""Opt-in SMP round trip through a Wirepas sink to a WMB."""

import os
from uuid import uuid4

import pytest

from smpclient import SMPClient
from smpclient.generics import success
from smpclient.requests.os_management import EchoWrite, MCUMgrParametersRead
from smpclient.transport.wirepas import SMPWirepasTransport

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_wirepas_round_trip() -> None:
    node = os.environ.get("SMP_WIREPAS_NODE")
    if node is None:
        pytest.skip("set SMP_WIREPAS_NODE to a WMB reachable through the local Wirepas sink")

    transport = SMPWirepasTransport()
    async with SMPClient(transport, node, timeout_s=15) as client:
        params = await client.request(MCUMgrParametersRead())
        assert success(params) and params.buf_size > 0
        assert transport.max_unencoded_size == min(transport.mtu, params.buf_size)
        payload = uuid4().hex
        echo = await client.request(EchoWrite(d=payload))
        assert success(echo) and echo.r == payload
