"""Offline execution and result bounds for allowlisted ML defaults helpers."""

import io
from contextlib import redirect_stdout
from types import SimpleNamespace
from typing import Any

import pytest

from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricResultError
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.ml import MlHelper


@pytest.mark.parametrize("expression,expected", [
    ("'en_US'", '"en_US"'),
    ("['a', 'the']", '["a", "the"]'),
])
def test_ml_helper_generated_code_and_envelope(expression: str, expected: str) -> None:
    config = FabricConfig(
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
        livy_client="custom",
    )
    client = LivyClient(config, SimpleNamespace())
    calls: list[Any] = []

    def execute(build: Any, decode: Any, **kwargs: Any) -> str:
        code = build("nonce")
        calls.append((code, kwargs))
        output = io.StringIO()
        with redirect_stdout(output):
            exec(code, {})
        return decode(output.getvalue(), "nonce")

    client._execute = execute
    assert client.execute_ml_helper(MlHelper(expression, "string")) == expected
    assert calls[0][1] == {}
    assert "json.dumps(" in calls[0][0]
    assert "setCurrentDatabase" not in calls[0][0]
    client.close()


def test_ml_helper_decode_is_bounded() -> None:
    import base64

    client = LivyClient(FabricConfig(
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
        livy_client="custom", max_result_bytes=4,
    ), SimpleNamespace())

    def execute(build: Any, decode: Any, **kwargs: Any) -> str:
        payload = base64.b64encode(b'"too long"').decode("ascii")
        return decode(
            "FABRIC_ML_HELPER_BEGIN_nonce\n" + payload + "\nFABRIC_ML_HELPER_END_nonce\n",
            "nonce",
        )

    client._execute = execute
    with pytest.raises(FabricResultError, match="byte limit"):
        client.execute_ml_helper(MlHelper("'too long'", "string"))
    client.close()
