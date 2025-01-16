"""A Wirepas DualMCU SMP transport."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from importlib import import_module
from typing import Final, Protocol, TypeVar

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

    def __init__(self, mtu: int = 512) -> None:
        self._client: _Sink | None = None
        self._address: int | None = None
        self._request_lock = asyncio.Lock()
        self._bus_lock = asyncio.Lock()
        self._generation = 0
        self._readers: set[asyncio.Task[_WirepasResponse]] = set()
        if mtu != 512:
            raise ValueError("Wirepas requires an MTU of 512 bytes")
        self._mtu = mtu

    @override
    async def connect(self, address: str | int, timeout_s: float) -> None:
        # Loading wsctrl also loads native D-Bus support. Keep this optional
        # until a real Wirepas connection is requested.
        node = int(address)
        if isinstance(address, bool) or not (
            1 <= node <= 0x7FFFFFFF or 0x81000000 <= node <= 0xFFFFFFFD
        ):
            raise ValueError("Wirepas SMP requires a 32-bit unicast node address")

        try:
            controller = import_module("wsctrl.sink_ctrl").SinkController
        except ModuleNotFoundError as e:
            if e.name not in ("wsctrl", "wsctrl.sink_ctrl"):
                raise
            raise ModuleNotFoundError(
                "Install the 'wirepas' extra on Linux with Python 3.11–3.13"
            ) from e

        def open_sink() -> _Sink:
            client: _Sink = controller(
                node,
                ep_src=self.WIREPAS_CMESH_FOTA_ENDPOINT_SRC,
                ep_dst=self.WIREPAS_CMESH_FOTA_ENDPOINT_DST,
            )
            client.initialize_sink()
            return client

        await self.disconnect()
        generation = self._generation
        client = await asyncio.wait_for(self._on_bus(open_sink, generation), timeout_s)
        if generation != self._generation:
            raise SMPTransportDisconnected("Wirepas session changed")
        self._client = client
        self._address = node
        self._smp_server_transport_buffer_size = None

    @override
    async def disconnect(self) -> None:
        # The sink service is shared by other D-Bus clients.
        self._generation += 1
        self._client = None
        for reader in self._readers:
            reader.cancel()
        self._address = None
        self._smp_server_transport_buffer_size = None

    async def _on_bus(self, operation: Callable[[], _T], generation: int) -> _T:
        # A cancelled caller cannot stop a D-Bus call already running in a thread.
        # Keep the bus occupied until that call actually returns.
        await self._bus_lock.acquire()
        if generation != self._generation:
            self._bus_lock.release()
            raise SMPTransportDisconnected("Wirepas session changed")
        task = asyncio.create_task(asyncio.to_thread(operation))

        def finished(done: asyncio.Task[_T]) -> None:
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
        response = await self._receive_from_peer()
        first_packet: Final = response.payload
        logger.debug(f"Received {len(first_packet)} B")

        header: Final = smphdr.Header.loads(first_packet[: smphdr.Header.SIZE])
        logger.debug(f"Received {header=}")

        message_length: Final = header.length + smphdr.Header.SIZE
        message: Final = bytearray(first_packet)

        if len(message) != message_length:
            logger.debug(f"Waiting for the rest of the {message_length} B response")
            while len(message) < message_length:
                response = await self._receive_from_peer()
                logger.debug(f"Received {len(response.payload)} B")
                message.extend(response.payload)
            if len(message) > message_length:
                error: Final = (
                    f"Received more data than expected: {len(message)} B > {message_length} B"
                )
                logger.error(error)
                raise SMPClientException(error)

        logger.debug(f"Finished receiving message of length {message_length} B")
        return bytes(message)

    async def _receive_from_peer(self) -> _WirepasResponse:
        if self._client is None:
            raise SMPTransportDisconnected("Wirepas transport is not connected")
        while True:
            reader = asyncio.create_task(self._client.async_receive())
            self._readers.add(reader)
            generation = self._generation
            try:
                response = await reader
            except asyncio.CancelledError:
                if generation != self._generation:
                    raise SMPTransportDisconnected("Wirepas session changed") from None
                raise
            finally:
                self._readers.discard(reader)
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
            while True:
                response = await self.receive()
                header = smphdr.Header.loads(response[: smphdr.Header.SIZE])
                if (
                    header.sequence == request.sequence
                    and header.group_id == request.group_id
                    and header.command_id == request.command_id
                    and header.op == request.op + 1
                ):
                    return response
                # A timed-out request can still finish after the device rejoins the mesh.
                logger.debug("Discarding delayed or unrelated Wirepas SMP reply: %s", header)

    @property
    @override
    def mtu(self) -> int:
        return self._mtu

    @property
    @override
    def max_unencoded_size(self) -> int:
        """A WMB receives one complete SMP request per Wirepas message."""
        return min(self.mtu, super().max_unencoded_size)
