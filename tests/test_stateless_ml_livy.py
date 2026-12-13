import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from pyspark.sql.connect import proto as pb
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import remote

from fabric.spark.livy.connect.errors import FabricLivyError, FabricResultError
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.ml import compile_ml_helper, ml_helper_result


def helper(method: str, language: str | None = None):
    command = pb.MlCommand()
    command.fetch.obj_ref.id = "______ML_CONNECT_HELPER______"
    call = command.fetch.methods.add(method=method)
    if language is not None:
        call.args.add().param.string = language
    return compile_ml_helper(command)


class StopWords:
    words = ["a", "the"]

    def getLocale(self) -> str:
        return "en_US"

    @staticmethod
    def loadDefaultStopWords(language: str) -> list[str]:
        assert language == "english"
        return StopWords.words


@pytest.mark.parametrize("locale", [True, False])
def test_livy_executes_only_compiled_helper_with_bounded_envelope(setup, monkeypatch, locale):
    monkeypatch.setattr("pyspark.ml.feature.StopWordsRemover", StopWords)
    plan = helper(
        "stopWordsRemoverGetDefaultOrUS" if locale else "stopWordsRemoverLoadDefaultStopWords",
        None if locale else "english",
    )
    ready(setup, remote(SimpleNamespace()))
    value = setup.client.execute_ml_helper(plan)
    assert json.loads(value) == ("en_US" if locale else ["a", "the"])
    result = ml_helper_result(plan, value)
    assert result.HasField("string" if locale else "array")
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET"]


def test_ml_helper_remote_error_blocks_client_without_retry(setup):
    plan = helper("stopWordsRemoverGetDefaultOrUS")
    ready(setup, Response({
        "state": "available",
        "output": {"status": "error", "ename": "RuntimeError", "evalue": "private backend detail"},
    }))
    with pytest.raises(FabricLivyError) as caught:
        setup.client.execute_ml_helper(plan)
    assert "private backend detail" not in str(caught.value)
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        setup.client.execute_ml_helper(plan)
    assert setup.transport.methods().count("POST") == 2


def test_ml_helper_result_bytes_are_bounded(setup, monkeypatch):
    monkeypatch.setattr("pyspark.ml.feature.StopWordsRemover", StopWords)
    monkeypatch.setattr(StopWords, "words", ["x" * 1000])
    client = LivyClient(replace(setup.config, max_result_bytes=64), setup.credential)
    def overflow(transport):
        with pytest.raises(ValueError, match="configured byte limit") as error:
            remote(SimpleNamespace())(transport)
        return Response({
            "state": "available",
            "output": {"status": "error", "ename": "ValueError", "evalue": str(error.value)},
        })

    ready(setup, overflow)
    with pytest.raises(FabricResultError, match="byte|bytes"):
        client.execute_ml_helper(helper("stopWordsRemoverLoadDefaultStopWords", "english"))
