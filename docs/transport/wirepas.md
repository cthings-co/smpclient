# Wirepas

Install the `wirepas` or `all` extra on Linux with Python 3.11–3.13.
The transport uses the local Wirepas gateway D-Bus service and its `sink0`
sink. Pass the decimal node address to `SMPClient`. The client sends SMP
packets from endpoint 70 to endpoint 84 and expects replies in the reverse
direction.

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
