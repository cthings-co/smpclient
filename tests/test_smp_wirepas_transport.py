"""Wirepas SMP request matching after timeouts and device restarts."""

import asyncio
import subprocess
import sys
import threading
from dataclasses import replace
from types import SimpleNamespace
from typing import NamedTuple
from unittest.mock import MagicMock

import pytest

from smpclient.exceptions import SMPClientException
from smpclient.requests.os_management import EchoWrite
from smpclient.transport import SMPTransportDisconnected
from smpclient.transport.wirepas import SMPWirepasTransport


def test_import_does_not_load_optional_native_wirepas_dependencies() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import smpclient.transport.wirepas; "
            "import sys; assert 'wsctrl' not in sys.modules; "
            "assert 'dbusCExtension' not in sys.modules",
        ],
        check=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("address", [21, "21"])
async def test_connect_loads_and_initializes_controller(
    monkeypatch: pytest.MonkeyPatch, address: int | str
) -> None:
    factory = MagicMock()
    monkeypatch.setitem(sys.modules, "wsctrl", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    value = SMPWirepasTransport()
    await value.connect(address, 5)
    factory.assert_called_once_with(21, ep_src=70, ep_dst=84)
    factory.return_value.initialize_sink.assert_called_once_with()
    value.initialize(256)
    await value.disconnect()
    assert value.max_unencoded_size == value.mtu
    factory.return_value.deinitialize_sink.assert_not_called()
    with pytest.raises(SMPTransportDisconnected):
        await value.send(b"closed")


class Packet(NamedTuple):
    payload: bytes
    src: int = 21
    src_ep: int = 84
    dst_ep: int = 70


class ConnectedTransport(NamedTuple):
    transport: SMPWirepasTransport
    queue: asyncio.Queue[Packet]
    send: MagicMock


@pytest.fixture
def transport() -> ConnectedTransport:
    queue: asyncio.Queue[Packet] = asyncio.Queue()
    value = SMPWirepasTransport()
    value._address = 21
    sink = MagicMock()
    sink.async_receive = queue.get
    value._client = sink
    return ConnectedTransport(value, queue, sink.send)


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["sequence", "group_id", "command_id", "op"])
async def test_ignore_unrelated_reply(transport: ConnectedTransport, field: str) -> None:
    value, queue, _ = transport
    request = EchoWrite(d="current")
    reply = request._Response(r="current", sequence=request.header.sequence)
    wrong_header = replace(reply.header, **{field: (getattr(reply.header, field) + 1) % 4})
    queue.put_nowait(Packet(bytes(wrong_header) + reply.BYTES[8:]))
    queue.put_nowait(Packet(reply.BYTES))
    assert await value.send_and_receive(request.BYTES) == reply.BYTES
    transport.send.assert_called_once_with(request.BYTES)


@pytest.mark.asyncio
async def test_timeout_does_not_poison_next_request(transport: ConnectedTransport) -> None:
    value, queue, _ = transport
    expired = EchoWrite(d="expired")
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(value.send_and_receive(expired.BYTES), 0.01)
    current = EchoWrite(d="current")
    queue.put_nowait(Packet(expired._Response(r="expired", sequence=expired.header.sequence).BYTES))
    reply = current._Response(r="current", sequence=current.header.sequence).BYTES
    queue.put_nowait(Packet(reply))
    assert await asyncio.wait_for(value.send_and_receive(current.BYTES), 0.1) == reply


@pytest.mark.asyncio
async def test_source_and_endpoint_filtering_during_fragment_reassembly(
    transport: ConnectedTransport,
) -> None:
    value, queue, _ = transport
    request = EchoWrite(d="fragmented")
    reply = request._Response(r="fragmented", sequence=request.header.sequence).BYTES
    queue.put_nowait(Packet(reply, src=22))
    queue.put_nowait(Packet(reply, src_ep=66))
    queue.put_nowait(Packet(reply, dst_ep=77))
    queue.put_nowait(Packet(reply[:10]))
    queue.put_nowait(Packet(b"unrelated fragment", src=22))
    queue.put_nowait(Packet(reply[10:]))
    assert await value.send_and_receive(request.BYTES) == reply


@pytest.mark.asyncio
async def test_overlapping_requests_are_serialized(transport: ConnectedTransport) -> None:
    value, queue, _ = transport
    first, second = EchoWrite(d="first"), EchoWrite(d="second")
    replies = [
        req._Response(r=req.d, sequence=req.header.sequence).BYTES for req in (first, second)
    ]
    first_sent, second_sent = asyncio.Event(), asyncio.Event()
    loop = asyncio.get_running_loop()
    transport.send.side_effect = lambda data: loop.call_soon_threadsafe(
        (first_sent if data == first.BYTES else second_sent).set
    )
    first_task = asyncio.create_task(value.send_and_receive(first.BYTES))
    await asyncio.sleep(0)
    second_task = asyncio.create_task(value.send_and_receive(second.BYTES))
    await asyncio.sleep(0)
    await asyncio.wait_for(first_sent.wait(), 2)
    assert transport.send.call_count == 1
    queue.put_nowait(Packet(replies[0]))
    assert await first_task == replies[0]
    await asyncio.sleep(0)
    await asyncio.wait_for(second_sent.wait(), 2)
    assert transport.send.call_count == 2
    queue.put_nowait(Packet(replies[1]))
    assert await second_task == replies[1]


def test_mtu() -> None:
    assert SMPWirepasTransport().mtu == 512
    with pytest.raises(ValueError, match="MTU"):
        SMPWirepasTransport(mtu=1024)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address", [False, 0, -1, 0x80000000, 0x80FFFFFF, 0xFFFFFFFE, 0xFFFFFFFF, 0x100000000]
)
async def test_invalid_node_is_rejected_before_opening_sink(
    monkeypatch: pytest.MonkeyPatch, address: int
) -> None:
    factory = MagicMock()
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    with pytest.raises(ValueError, match="32-bit"):
        await SMPWirepasTransport().connect(address, 1)
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_missing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "wsctrl", None)
    monkeypatch.delitem(sys.modules, "wsctrl.sink_ctrl", raising=False)
    with pytest.raises(ModuleNotFoundError, match="wirepas.*extra"):
        await SMPWirepasTransport().connect(21, 1)


@pytest.mark.asyncio
async def test_failed_initialization_leaves_transport_disconnected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = MagicMock()
    factory.return_value.initialize_sink.side_effect = OSError("no bus")
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    value = SMPWirepasTransport()
    with pytest.raises(OSError, match="no bus"):
        await value.connect(21, 1)
    with pytest.raises(SMPTransportDisconnected):
        await value.receive()


@pytest.mark.asyncio
@pytest.mark.parametrize(("advertised", "limit"), [(256, 256), (512, 512), (2048, 512)])
async def test_send_requires_a_complete_request_per_packet(
    transport: ConnectedTransport, advertised: int, limit: int
) -> None:
    transport.transport.initialize(advertised)
    assert transport.transport.max_unencoded_size == limit
    packet = bytes(limit)
    await transport.transport.send(packet)
    with pytest.raises(SMPClientException, match="maximum"):
        await transport.transport.send(packet + b"x")
    transport.send.assert_called_once_with(packet)


@pytest.mark.asyncio
async def test_reject_oversized_response(transport: ConnectedTransport) -> None:
    request = EchoWrite(d="hello")
    reply = request._Response(r="hello", sequence=request.header.sequence).BYTES
    transport.queue.put_nowait(Packet(reply + b"extra"))
    with pytest.raises(SMPClientException, match="more data than expected"):
        await transport.transport.receive()


@pytest.mark.asyncio
async def test_cancelled_submission_finishes_before_next_send(
    transport: ConnectedTransport,
) -> None:
    loop = asyncio.get_running_loop()
    entered, release = asyncio.Event(), threading.Event()

    def hold(data: bytes) -> None:
        if data == b"first":
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)

    transport.send.side_effect = hold
    first = asyncio.create_task(transport.transport.send(b"first"))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(transport.transport.send(b"second"))
        await asyncio.sleep(0)
        assert transport.send.call_count == 1
    finally:
        release.set()
    await asyncio.wait_for(second, 2)
    assert transport.send.call_count == 2


@pytest.mark.asyncio
async def test_disconnect_wakes_receiver(transport: ConnectedTransport) -> None:
    waiting = asyncio.create_task(transport.transport.receive())
    await asyncio.sleep(0)
    await transport.transport.disconnect()
    with pytest.raises(SMPTransportDisconnected):
        await asyncio.wait_for(waiting, 1)
