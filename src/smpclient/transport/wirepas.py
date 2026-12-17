"""A Wirepas DualMCU SMP transport."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import ExitStack
from contextvars import copy_context
from importlib import import_module
from typing import Any, Protocol, TypeVar

from smp import header as smphdr
from typing_extensions import override

from smpclient.exceptions import SMPClientException
from smpclient.transport import SMPTransport, SMPTransportDisconnected


class _WirepasResponse(Protocol):
    src: int
    src_ep: int
    dst_ep: int
    payload: bytes


class _Sink(Protocol):
    """The wsctrl operations needed by this transport."""

    def initialize_sink(self) -> None: ...
    def close(self) -> None: ...
    def send(self, payload_coded: bytes) -> None: ...
    async def async_receive(self) -> _WirepasResponse: ...


class SMPWirepasTransportException(SMPClientException):
    """Base class for SMP Wirepas transport exceptions."""


class SMPWirepasTransportDeviceNotFound(SMPWirepasTransportException):
    """Raised when a Wirepas Dualmcu device is not found."""


class SMPWirepasTransportNotSMPServer(SMPWirepasTransportException):
    """Raised when the SMP server is not found on remote device."""


logger = logging.getLogger(__name__)
_T = TypeVar("_T")


class SMPWirepasTransport(SMPTransport):
    """Send and receive SMP messages through the default Wirepas endpoints."""

    WIREPAS_CMESH_FOTA_ENDPOINT_SRC = 70
    WIREPAS_CMESH_FOTA_ENDPOINT_DST = 84

    def __init__(
        self, mtu: int = 512, *, sink_id: str = "sink0", csma_hops: int | None = None
    ) -> None:
        """Select one local sink and optionally limit unacknowledged CSMA-CA to 1–15 hops."""
        if not isinstance(sink_id, str) or not sink_id.strip():
            raise ValueError("Wirepas requires one nonempty sink ID")
        if csma_hops is not None and (type(csma_hops) is not int or not 1 <= csma_hops <= 15):
            raise ValueError("Wirepas CSMA-CA hop limit must be an integer from 1 to 15")
        self._route: dict[str, object] = {"sink_ids": (sink_id,)}
        if csma_hops is not None:
            self._route.update(is_unack_csma_ca=True, hop_limit=csma_hops)
        self._client: _Sink | None = None
        self._address: int | None = None
        self._request_lock = asyncio.Lock()
        self._receive_lock = asyncio.Lock()
        self._partial = bytearray()
        self._expected_length = 0
        self._bus_lock = asyncio.Lock()
        self._bus_call: asyncio.Future[Any] | None = None
        self._generation = 0
        self._reader: asyncio.Task[_WirepasResponse] | None = None
        if mtu != 512:
            raise ValueError("Wirepas requires an MTU of 512 bytes")
        self._mtu = mtu

    @override
    async def connect(self, address: str | int, timeout_s: float) -> None:
        # Loading wsctrl also loads native D-Bus support. Keep this optional
        # until a real Wirepas connection is requested.
        if isinstance(address, bool):
            raise ValueError("Wirepas SMP requires a 32-bit unicast node address")
        node = int(address)
        if not (1 <= node <= 0x7FFFFFFF or 0x81000000 <= node <= 0xFFFFFFFD):
            raise ValueError("Wirepas SMP requires a 32-bit unicast node address")

        try:
            controller = import_module("wsctrl.sink_ctrl").SinkController
        except ModuleNotFoundError as e:
            if e.name not in ("wsctrl", "wsctrl.sink_ctrl"):
                raise
            raise ModuleNotFoundError(
                "Install the 'wirepas' extra on Linux with Python 3.11–3.13"
            ) from e

        generation = await self._end_session()
        cleanup = ExitStack()

        def create_controller() -> _Sink:
            client: _Sink = controller(
                node,
                ep_src=self.WIREPAS_CMESH_FOTA_ENDPOINT_SRC,
                ep_dst=self.WIREPAS_CMESH_FOTA_ENDPOINT_DST,
                **self._route,
            )
            # A timeout can abandon the constructor before it returns to the loop.
            cleanup.callback(client.close)
            return client

        async def open_sink() -> _Sink:
            client = await self._on_bus(create_controller, generation)
            await self._on_bus(client.initialize_sink, generation)
            return client

        try:
            client = await asyncio.wait_for(open_sink(), timeout_s)
            if generation != self._generation:
                raise SMPTransportDisconnected("Wirepas session changed")
        except BaseException:
            self._after_bus_call(cleanup.close)
            raise
        cleanup.pop_all()
        self._client = client
        self._address = node
        self._smp_server_transport_buffer_size = None

    @override
    async def disconnect(self) -> None:
        await self._end_session()

    async def _end_session(self) -> int:
        # The sink service is shared by other D-Bus clients.
        self._generation += 1
        client, self._client = self._client, None
        self._address = None
        self._smp_server_transport_buffer_size = None
        self._partial.clear()
        generation = self._generation
        reader = self._reader
        try:
            if reader is not None:
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
        finally:
            if client is not None:
                self._after_bus_call(client.close)
        return generation

    def _after_bus_call(self, close: Callable[[], None]) -> None:
        # Detach the subscription without stopping the physical sink. A worker
        # can still be using the private D-Bus connection after cancellation.
        call = self._bus_call
        if call is None or call.done():
            close()
        else:
            call.add_done_callback(lambda _: close())

    async def _on_bus(self, operation: Callable[[], _T], generation: int) -> _T:
        # A cancelled caller cannot stop a D-Bus call already running in a thread.
        # Keep the bus occupied until that call actually returns.
        await self._bus_lock.acquire()
        if generation != self._generation:
            self._bus_lock.release()
            raise SMPTransportDisconnected("Wirepas session changed")
        try:
            task = asyncio.get_running_loop().run_in_executor(None, copy_context().run, operation)
        except BaseException:
            self._bus_lock.release()
            raise
        self._bus_call = task

        def finished(done: asyncio.Future[_T]) -> None:
            self._bus_call = None
            self._bus_lock.release()
            if not done.cancelled():
                done.exception()

        task.add_done_callback(finished)
        result = await asyncio.shield(task)
        if generation != self._generation:
            raise SMPTransportDisconnected("Wirepas session changed")
        return result

    @override
    async def send(self, data: bytes) -> None:
        if self._client is None:
            raise SMPTransportDisconnected("Wirepas transport is not connected")
        if len(data) > self.max_unencoded_size:
            raise SMPClientException(
                f"Wirepas SMP request is {len(data)} bytes; maximum is {self.max_unencoded_size}"
            )
        send = self._client.send
        await self._on_bus(lambda: send(data), self._generation)
        logger.debug("Sent %d bytes", len(data))

    @override
    async def receive(self) -> bytes:
        return await self._receive(None, self._generation)

    async def _receive(self, request: smphdr.Header | None, generation: int) -> bytes:
        async with self._receive_lock:
            if generation != self._generation:
                raise SMPTransportDisconnected("Wirepas session changed")
            if request is not None:
                # Any previously buffered prefix belongs to the expired request.
                self._partial.clear()
            while True:
                packet = (await self._receive_from_peer()).payload
                if not packet:
                    continue
                if not self._partial:
                    if len(packet) < smphdr.Header.SIZE:
                        continue
                    try:
                        header = smphdr.Header.loads(packet[: smphdr.Header.SIZE])
                    except ValueError:
                        continue
                    if header.op not in (smphdr.OP.READ_RSP, smphdr.OP.WRITE_RSP):
                        continue
                    if request is not None and (
                        header.sequence != request.sequence
                        or header.group_id != request.group_id
                        or header.command_id != request.command_id
                        or header.op != request.op + 1
                    ):
                        continue
                    self._expected_length = header.length + smphdr.Header.SIZE

                size = len(self._partial) + len(packet)
                if size > self._expected_length:
                    self._partial.clear()
                    raise SMPClientException(
                        f"Received more data than expected: {size} B > {self._expected_length} B"
                    )
                self._partial.extend(packet)
                if size == self._expected_length:
                    response = bytes(self._partial)
                    self._partial.clear()
                    return response

    async def _receive_from_peer(self) -> _WirepasResponse:
        if self._client is None:
            raise SMPTransportDisconnected("Wirepas transport is not connected")
        while True:
            reader = asyncio.create_task(self._client.async_receive())
            self._reader = reader
            generation = self._generation
            try:
                response = await reader
            except asyncio.CancelledError:
                if generation != self._generation:
                    raise SMPTransportDisconnected("Wirepas session changed") from None
                raise
            finally:
                self._reader = None
            if generation != self._generation:
                raise SMPTransportDisconnected("Wirepas session changed")
            if (
                response.src == self._address
                and response.src_ep == self.WIREPAS_CMESH_FOTA_ENDPOINT_DST
                and response.dst_ep == self.WIREPAS_CMESH_FOTA_ENDPOINT_SRC
            ):
                return response

    @override
    async def send_and_receive(self, data: bytes) -> bytes:
        request = smphdr.Header.loads(data[: smphdr.Header.SIZE])
        # Keep one request in flight so a reply cannot be consumed by a sibling request.
        # The caller's request timeout bounds both this lock and the receive loop.
        generation = self._generation
        async with self._request_lock:
            if generation != self._generation:
                raise SMPTransportDisconnected("Wirepas session changed")
            await self.send(data)
            return await self._receive(request, generation)

    @property
    def session_generation(self) -> int:
        """Identify the current session, even when reconnecting to the same node."""
        return self._generation

    @property
    @override
    def mtu(self) -> int:
        return self._mtu

    @property
    @override
    def max_unencoded_size(self) -> int:
        """A WMB receives one complete SMP request per Wirepas message."""
        return min(self.mtu, super().max_unencoded_size)
