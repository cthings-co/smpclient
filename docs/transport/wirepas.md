# Wirepas

Install the `wirepas` or `all` extra on Linux with Python 3.11–3.13.
The transport uses the local Wirepas gateway D-Bus service and defaults to `sink0`. Pass the decimal node address to `SMPClient`. The client sends SMP
packets from endpoint 70 to endpoint 84 and expects replies in the reverse
direction.

Use `sink_id` to select one local sink. For a low-latency WMB outside that
sink’s routing tree, `csma_hops` enables unacknowledged CSMA-CA and limits the
transmission to 1–15 hops. Omit it for normal routing.

```python
from smpclient.transport.wirepas import SMPWirepasTransport

transport = SMPWirepasTransport(sink_id="sink1", csma_hops=2)
```

The same sink handles the request and its reply. Set `SMPClient(..., timeout_s=15)`
for a slower route. The initial image write allows 40 seconds by default.

`SMPClient.upload()` retries each timed-out Wirepas image chunk up to three
times. A reply requesting the same offset counts toward this limit. Each
attempt uses a new SMP sequence number and the same offset and bytes.
Explicit device and sink errors stop the upload. Reconnecting the transport
ends an active transfer, even when the new session targets the same node.

A digest-bearing first chunk allows the device to resume an existing upload.
If the device has forgotten the transfer, it can request offset zero. This
can cause a full retransmission after a lost final reply. The client follows
at most three backwards offset changes per upload.

Other operations, including marking an image and resetting the device, are
sent once. Check device state before repeating one after a timeout.

The WMB firmware must enable its Wirepas MCUmgr transport
(`CONFIG_MCUMGR_TRANSPORT_WIREPAS=y`). A complete request must fit in one
Wirepas message and in the server's advertised SMP buffer.

To run the hardware test on a Linux host with a local sink and a commissioned
WMB, set its decimal node address and run:

```sh
SMP_WIREPAS_NODE=22 uv run --locked --python 3.12 --extra wirepas pytest tests/integration/test_wirepas.py
```

The test reads the server parameters and echoes a fresh payload. The hosted
native_sim and QEMU fixtures exercise their own supported transports.

::: smpclient.transport.wirepas
