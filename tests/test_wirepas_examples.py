"""Exercise the process exit status of the Wirepas examples with a simulated SMP peer."""

import runpy
import sys
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock

import pytest
from smp.error import MGMT_ERR, ErrorV1
from smp.image_management import ImageStatesReadResponse
from smp.message import Response
from smp.os_management import EchoWriteResponse, MCUMgrParametersReadResponse


@pytest.mark.parametrize(
    ("example", "reply"),
    [
        ("helloworld", EchoWriteResponse(r="Hello, World!")),
        ("imagestate", ImageStatesReadResponse(images=[])),
        ("mcumgrparameters", MCUMgrParametersReadResponse(buf_size=512, buf_count=2)),
    ],
)
@pytest.mark.parametrize("accepted", [False, True])
def test_wirepas_example_exit_status(
    example: str,
    reply: Response,
    accepted: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    session = MagicMock()
    peer = session.return_value.__aenter__.return_value
    # The canonical CBOR payload for an unsupported request is {"rc": 8}.
    peer.request = AsyncMock(
        return_value=reply
        if accepted
        else ErrorV1(header=replace(reply.header, length=5), rc=MGMT_ERR.ENOTSUP)
    )
    monkeypatch.setattr("smpclient.SMPClient", session)
    monkeypatch.setattr(sys, "argv", [example, "22"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module(f"examples.wirepas.{example}", run_name="__main__")
    assert exc.value.code == (0 if accepted else 1)
    peer.request.assert_awaited_once()
    session.return_value.__aexit__.assert_awaited_once()
    out, err = capsys.readouterr()
    if accepted:
        assert "Received response:" in out
        assert err == ""
    else:
        assert "ENOTSUP" in err
        assert "OK" not in out
        assert "Received response:" not in out
