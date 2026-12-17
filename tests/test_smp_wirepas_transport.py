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

from smpclient import SMPClient
from smpclient.exceptions import SMPClientException, SMPUploadError
from smpclient.requests.image_management import ImageUploadWrite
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
    factory.assert_called_once_with(21, ep_src=70, ep_dst=84, sink_ids=("sink0",))
    factory.return_value.initialize_sink.assert_called_once_with()
    value.initialize(256)
    await value.disconnect()
    assert value.max_unencoded_size == value.mtu
    await value.disconnect()
    factory.return_value.close.assert_called_once_with()
    factory.return_value.deinitialize_sink.assert_not_called()
    with pytest.raises(SMPTransportDisconnected):
        await value.send(b"closed")


@pytest.mark.asyncio
@pytest.mark.parametrize("hops", [None, 1, 2, 15])
async def test_selected_sink_survives_reconnect(
    monkeypatch: pytest.MonkeyPatch, hops: int | None
) -> None:
    factory = MagicMock()
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    transport = SMPWirepasTransport(sink_id="sink1", csma_hops=hops)
    for node in (21, 22):
        await transport.connect(node, 5)
        route = {} if hops is None else {"is_unack_csma_ca": True, "hop_limit": hops}
        factory.assert_called_with(node, ep_src=70, ep_dst=84, sink_ids=("sink1",), **route)
        await transport.disconnect()


@pytest.mark.parametrize("hops", [0, -1, 16, True, 2.5, "2"])
def test_invalid_csma_hop_limit(hops: int) -> None:
    with pytest.raises(ValueError, match="hop limit"):
        SMPWirepasTransport(csma_hops=hops)


@pytest.mark.parametrize("sink", ["", " ", ["sink0", "sink1"]])
def test_invalid_sink_id(sink: str) -> None:
    with pytest.raises(ValueError, match="sink ID"):
        SMPWirepasTransport(sink_id=sink)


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
    "address", [True, False, 0, -1, 0x80000000, 0x80FFFFFF, 0xFFFFFFFE, 0xFFFFFFFF, 0x100000000]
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
    factory.return_value.close.assert_called_once_with()
    factory.return_value.deinitialize_sink.assert_not_called()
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


@pytest.mark.asyncio
async def test_partial_reply_survives_cancelled_receive(transport: ConnectedTransport) -> None:
    client, queue, _ = transport
    request = EchoWrite(d="fragmented")
    reply = request._Response(r=request.d, sequence=request.header.sequence).BYTES
    queue.put_nowait(Packet(reply[:10]))
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(client.receive(), 0.02)
    queue.put_nowait(Packet(reply[10:]))
    assert await asyncio.wait_for(client.receive(), 1) == reply


@pytest.mark.asyncio
@pytest.mark.parametrize("old_tail", [b"x", bytes([255]) * 10, b"", None])
async def test_incomplete_timed_out_reply_allows_next_request(
    transport: ConnectedTransport, old_tail: bytes | None
) -> None:
    client, queue, _ = transport
    old = EchoWrite(d="old")
    prefix = bytes(replace(old._Response(r=old.d, sequence=old.header.sequence).header, length=64))
    queue.put_nowait(Packet(prefix))
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(client.send_and_receive(old.BYTES), 0.05)
    if old_tail is not None:
        queue.put_nowait(Packet(old_tail))
    queue.put_nowait(Packet(prefix))  # delayed header with no continuation
    new = EchoWrite(d="fresh")
    reply = new._Response(r=new.d, sequence=new.header.sequence).BYTES
    queue.put_nowait(Packet(reply))
    assert await asyncio.wait_for(client.send_and_receive(new.BYTES), 1) == reply


@pytest.mark.asyncio
async def test_late_constructor_does_not_initialize_abandoned_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    abandoned, current = MagicMock(), MagicMock()

    def create(node: int, **kwargs: int) -> MagicMock:
        if node == 21:
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
            return abandoned
        return current

    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=create))
    value = SMPWirepasTransport()
    first = asyncio.create_task(value.connect(21, 0.1))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        with pytest.raises(asyncio.TimeoutError):
            await first
    finally:
        release.set()
    await value.connect(22, 2)
    abandoned.close.assert_called_once_with()
    abandoned.initialize_sink.assert_not_called()
    abandoned.deinitialize_sink.assert_not_called()
    current.initialize_sink.assert_called_once_with()
    await value.disconnect()


@pytest.mark.asyncio
async def test_disconnect_waits_for_reader_cleanup(transport: ConnectedTransport) -> None:
    client, _, _ = transport
    started, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def read() -> Packet:
        started.set()
        try:
            await asyncio.Future[None]()
        finally:
            cancelled.set()
            await release.wait()
        raise AssertionError("cancelled reader resumed")

    assert client._client is not None
    sink = MagicMock()
    sink.async_receive = read
    client._client = sink
    reader = asyncio.create_task(client.receive())
    await asyncio.wait_for(started.wait(), 1)
    disconnect = asyncio.create_task(client.disconnect())
    try:
        await asyncio.wait_for(cancelled.wait(), 1)
        assert not disconnect.done()
    finally:
        release.set()
    await asyncio.wait_for(disconnect, 1)
    with pytest.raises(SMPTransportDisconnected):
        await reader


@pytest.mark.asyncio
async def test_missing_native_library_reports_actual_missing_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def missing_backend(name: str) -> None:
        raise ModuleNotFoundError("No module named 'gi'", name="gi")

    monkeypatch.setattr("smpclient.transport.wirepas.import_module", missing_backend)
    with pytest.raises(ModuleNotFoundError) as error:
        await SMPWirepasTransport().connect(21, 1)
    assert error.value.name == "gi"


@pytest.mark.asyncio
async def test_disconnect_invalidates_queued_senders_and_receivers(
    transport: ConnectedTransport,
) -> None:
    client, _, send = transport
    sink = client._client
    assert isinstance(sink, MagicMock)
    entered, finish = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    def hold(data: bytes) -> None:
        loop.call_soon_threadsafe(entered.set)
        assert finish.wait(5)

    send.side_effect = hold
    request = EchoWrite(d="first")
    active = asyncio.create_task(client.send_and_receive(request.BYTES))
    await asyncio.wait_for(entered.wait(), 2)
    queued = [
        asyncio.create_task(client.send(b"queued")),
        asyncio.create_task(client.send_and_receive(request.BYTES)),
        asyncio.create_task(client.receive()),
        asyncio.create_task(client.receive()),
    ]
    try:
        await asyncio.sleep(0)
        await asyncio.wait_for(client.disconnect(), 1)
        sink.close.assert_not_called()
    finally:
        finish.set()
    results = await asyncio.wait_for(asyncio.gather(active, *queued, return_exceptions=True), 2)
    assert all(isinstance(result, SMPTransportDisconnected) for result in results)
    send.assert_called_once_with(request.BYTES)
    sink.close.assert_called_once_with()
    sink.deinitialize_sink.assert_not_called()


@pytest.mark.asyncio
async def test_cancelled_initialization_detaches_after_bus_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    first, second = MagicMock(), MagicMock()

    def initialize() -> None:
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5)
        first.close.assert_not_called()

    first.initialize_sink.side_effect = initialize
    factory = MagicMock(side_effect=[first, second])
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    transport = SMPWirepasTransport()
    pending = asyncio.create_task(transport.connect(21, 5))
    try:
        await asyncio.wait_for(started.wait(), 2)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        first.close.assert_not_called()
    finally:
        release.set()
    await transport.connect(22, 2)
    first.close.assert_called_once_with()
    first.deinitialize_sink.assert_not_called()
    second.close.assert_not_called()
    await transport.disconnect()
    second.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_executor_rejection_does_not_lock_out_next_send(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _, send = transport
    with monkeypatch.context() as patch:
        patch.setattr(
            asyncio.get_running_loop(),
            "run_in_executor",
            MagicMock(side_effect=RuntimeError("worker unavailable")),
        )
        with pytest.raises(RuntimeError, match="worker unavailable"):
            await client.send(b"failed")
    await asyncio.wait_for(client.send(b"retry"), 1)
    send.assert_called_once_with(b"retry")


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", ["request", "reply"])
async def test_image_upload_recovers_packet_loss(
    transport: ConnectedTransport, lost: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Drop the first, tenth and final exchanges, including a late reply."""
    value, _, send = transport
    client = SMPClient(value, "21", timeout_s=0.1)
    firmware = bytes(range(256)) * 30
    written = bytearray()
    delayed: bytes | None = None
    attempts: list[ImageUploadWrite] = []
    dropped: list[int] = []

    async def receive() -> Packet:
        nonlocal delayed
        request = ImageUploadWrite.loads(send.call_args.args[0])
        if delayed is not None:
            packet, delayed = Packet(delayed), None
            return packet
        attempts.append(request)
        new_chunk = len(attempts) == 1 or attempts[-2].off != request.off
        drop = new_chunk and (
            len(attempts) in (1, 10) or request.off + len(request.data) == len(firmware)
        )
        if drop:
            dropped.append(request.off)
        if drop and lost == "request":
            raise asyncio.TimeoutError
        if request.off == len(written):
            written.extend(request.data)
        reply = request._Response(sequence=request.header.sequence, off=len(written)).BYTES
        if drop:
            delayed = reply
            raise asyncio.TimeoutError
        return Packet(reply)

    monkeypatch.setattr(value._client, "async_receive", receive)
    offsets = [off async for off in client.upload(firmware, image=1)]
    assert len(dropped) == 3
    assert written == firmware
    assert offsets == sorted(set(offsets)) and offsets[-1] == len(firmware)
    for off in dropped:
        first, retry = (r for r in attempts if r.off == off)
        assert first.BYTES[8:] == retry.BYTES[8:]
        assert first.header.sequence != retry.header.sequence


@pytest.mark.asyncio
async def test_image_upload_timeout_budget(transport: ConnectedTransport) -> None:
    value, _, send = transport
    send.side_effect = asyncio.TimeoutError
    client = SMPClient(value, "21")
    with pytest.raises(TimeoutError):
        await anext(client.upload(bytes(1024)))
    assert send.call_count == 4
    send.reset_mock()
    with pytest.raises(TimeoutError):
        await client.request(EchoWrite(d="no retry"))
    send.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("off", [-1, 0, 1025])
async def test_image_upload_rejects_invalid_or_stalled_offset(
    transport: ConnectedTransport, off: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport
    client = SMPClient(value, "21")

    async def receive() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=off).BYTES)

    monkeypatch.setattr(value._client, "async_receive", receive)
    with pytest.raises(SMPUploadError, match="offset"):
        async for _ in client.upload(bytes(1024)):
            assert send.call_count <= 4


@pytest.mark.asyncio
async def test_upload_does_not_follow_reconnect(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport
    client = SMPClient(value, "21")

    # End the session between chunks while the caller handles the progress update.
    async def acknowledge() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=32).BYTES)

    monkeypatch.setattr(value._client, "async_receive", acknowledge)
    upload = client.upload(bytes(1024))
    assert await anext(upload) == 32
    await client.disconnect()
    # Attach a usable new sink. The old iterator must never send into it.
    replacement = MagicMock()
    value._client = replacement
    with pytest.raises(SMPTransportDisconnected):
        await anext(upload)
    send.assert_called_once()
    replacement.send.assert_not_called()


@pytest.mark.asyncio
async def test_device_restart_restores_upload_metadata(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport
    client = SMPClient(value, "21")
    firmware = bytes(600)
    offsets = iter([400, 0, len(firmware)])

    async def receive() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=next(offsets)).BYTES)

    monkeypatch.setattr(value._client, "async_receive", receive)
    assert [off async for off in client.upload(firmware, image=2)] == [400, 0, len(firmware)]
    first, _, restart = send.call_args_list
    assert first.args[0][8:] == restart.args[0][8:]


@pytest.mark.asyncio
async def test_image_upload_cancellation_is_terminal(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport
    client = SMPClient(value, "21")
    started = asyncio.Event()

    async def receive() -> Packet:
        started.set()
        return await transport.queue.get()

    monkeypatch.setattr(value._client, "async_receive", receive)
    task = asyncio.ensure_future(anext(client.upload(bytes(1024))))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    send.assert_called_once()


@pytest.mark.asyncio
async def test_upload_stops_if_transport_reconnects_between_chunks(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport

    async def acknowledge() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=32).BYTES)

    monkeypatch.setattr(value._client, "async_receive", acknowledge)
    upload = SMPClient(value, "21").upload(bytes(1024))
    assert await anext(upload) == 32
    # Another user of the transport selects a different radio.
    factory = MagicMock()
    monkeypatch.setitem(sys.modules, "wsctrl.sink_ctrl", SimpleNamespace(SinkController=factory))
    await value.connect(22, 3)
    with pytest.raises(SMPTransportDisconnected):
        await anext(upload)
    factory.return_value.send.assert_not_called()


@pytest.mark.asyncio
async def test_stalled_ack_does_not_reset_retry_budget(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport

    async def receive() -> Packet:
        if send.call_count % 2:
            raise asyncio.TimeoutError
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=request.off).BYTES)

    monkeypatch.setattr(value._client, "async_receive", receive)
    with pytest.raises(SMPUploadError, match="offset"):
        async for _ in SMPClient(value, "21").upload(bytes(2048)):
            pytest.fail("No progress was made")
    assert send.call_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("with_digest", [False, True])
async def test_cannot_skip_unsent_data(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch, with_digest: bool
) -> None:
    value, _, send = transport
    firmware = bytes(4096)

    async def receive() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        # Only a digest-bearing initial request can resume an existing upload.
        off = len(request.data) if request.sha else len(firmware)
        return Packet(request._Response(sequence=request.header.sequence, off=off).BYTES)

    monkeypatch.setattr(value._client, "async_receive", receive)
    with pytest.raises(SMPUploadError, match="offset"):
        async for off in SMPClient(value, "21").upload(firmware, use_sha=with_digest):
            assert off < len(firmware)


@pytest.mark.asyncio
async def test_bad_image_digest_never_reports_completion(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch
) -> None:
    value, _, send = transport

    async def receive() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(
            request._Response(sequence=request.header.sequence, off=64, match=False).BYTES
        )

    monkeypatch.setattr(value._client, "async_receive", receive)
    with pytest.raises(SMPUploadError, match="SHA256"):
        await anext(SMPClient(value, "21").upload(bytes(64)))
    send.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("rc", [0, 8])
async def test_legacy_upload_result_precedes_offset(
    transport: ConnectedTransport, monkeypatch: pytest.MonkeyPatch, rc: int
) -> None:
    value, _, send = transport

    async def receive() -> Packet:
        request = ImageUploadWrite.loads(send.call_args.args[0])
        return Packet(request._Response(sequence=request.header.sequence, off=64, rc=rc).BYTES)

    monkeypatch.setattr(value._client, "async_receive", receive)
    upload = SMPClient(value, "21").upload(bytes(64))
    if rc:
        with pytest.raises(SMPUploadError, match="rc=8"):
            await anext(upload)
    else:
        assert [off async for off in upload] == [64]
    send.assert_called_once()
