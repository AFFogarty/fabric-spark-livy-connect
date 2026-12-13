"""Reachable ambiguity and encoding paths the full suite never exercised.

Coverage measurement showed these guards never ran, although nearby tests passed
because an earlier check raised the same generic error first.
"""

import base64
import json
from typing import Any

import pytest
from pyspark.sql.types import IntegerType, StructField, StructType
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as ready_hc
from test_results import stream

from fabric.spark.livy.connect.errors import FabricResultError, FabricUnknownOutcomeError
from fabric.spark.livy.connect.results import decode_dataframe_result
from fabric.spark.livy.connect.writes import CompiledWrite

WRITE = CompiledWrite(("spark.write_once()",))
UNKNOWN = "The write outcome could not be confirmed. Data may have changed"


def deadline_passes(client_setup: Any) -> Any:
    def running(transport: Any) -> Response:
        client_setup.clock.now += client_setup.config.execution_timeout + 1
        return Response({"state": "running"})
    return running


def statement_posts(transport: Any) -> int:
    return sum(
        method == "POST" and url.endswith("/statements") for method, url, _ in transport.calls
    )


def test_classic_write_accepted_then_deadline_reports_possible_change_without_replay(
    setup: Any,
) -> None:
    ready(setup, deadline_passes(setup), Response({}, 204))
    with pytest.raises(FabricUnknownOutcomeError, match=UNKNOWN) as caught:
        setup.client.execute_write(WRITE)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        setup.client.execute_write(WRITE)
    setup.client.close()
    assert statement_posts(setup.transport) == 1
    assert setup.transport.calls[-1][0] == "DELETE"


def test_hc_write_accepted_then_deadline_cancels_known_work_and_releases_allocation(
    hc: Any,
) -> None:
    ready_hc(hc, deadline_passes(hc), Response(raw=b""), Response({}, 200))
    with pytest.raises(FabricUnknownOutcomeError, match=UNKNOWN):
        hc.client.execute_write(WRITE)
    hc.client.close()
    assert statement_posts(hc.transport) == 1
    assert hc.transport.calls[-2][1].endswith(f"{EXECUTION_PATH}/statements/0/cancel")
    assert hc.transport.calls[-1][:2] == ("DELETE", hc.config.livy_url + HC_PATH)


@pytest.mark.parametrize("mutate", ["padding-bits", "missing-padding", "whitespace"])
def test_non_canonical_base64_arrow_is_rejected(mutate: str) -> None:
    schema = StructType([StructField("x", IntegerType())])
    arrow = stream(schema, [{"x": 1}])
    encoded = base64.b64encode(arrow).decode("ascii")
    if mutate == "padding-bits":
        # Append one byte so the encoding ends in "==", then set unused padding bits.
        arrow += b"\x00"
        encoded = base64.b64encode(arrow).decode("ascii")
        assert encoded.endswith("==")
        last = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
        encoded = encoded[:-3] + last[last.index(encoded[-3]) | 1] + "=="
        assert base64.b64decode(encoded) == arrow
    elif mutate == "missing-padding":
        encoded = base64.b64encode(arrow + b"\x00").decode("ascii").rstrip("=")
    else:
        encoded = encoded[:8] + "\n" + encoded[8:]
    text = json.dumps({"schema": schema.json(), "arrow": encoded, "row_count": 1})
    with pytest.raises(FabricResultError, match="invalid or exceeds its limits"):
        decode_dataframe_result(text, max_rows=1, max_bytes=len(text))


def test_canonical_base64_arrow_control_is_accepted() -> None:
    schema = StructType([StructField("x", IntegerType())])
    arrow = stream(schema, [{"x": 1}])
    text = json.dumps({
        "schema": schema.json(), "arrow": base64.b64encode(arrow).decode("ascii"),
        "row_count": 1,
    })
    assert decode_dataframe_result(text, max_rows=1, max_bytes=len(text)).row_count == 1
