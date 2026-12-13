"""Session discovery must not accidentally enable serialized Python UDF execution."""

from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession as PublicSparkSession
from pyspark.sql import functions as F
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StringType
from test_bridge_analytics import analytics as analytics
from test_session import dependencies as dependencies

from fabric.spark.livy.connect import FabricSparkSession


@pytest.mark.parametrize("default", [False, True])
def test_udf_configuration_reports_capability_without_backend(
    analytics: Any, default: bool,
) -> None:
    spark, backend = analytics
    with pytest.raises(PySparkException, match="Python UDFs are unsupported"):
        if default:
            spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled", "false")
        else:
            spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled")
    assert backend.config_calls == []


def test_default_udf_construction_reports_capability_with_active_session(
    analytics: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    spark, backend = analytics
    monkeypatch.setattr(SparkSession._active_session, "session", spark, raising=False)
    with pytest.raises(PySparkException, match="Python UDFs are unsupported"):
        F.udf(lambda value: value, "string")
    assert backend.config_calls == []
    assert backend.analyses == []
    assert backend.plans == []


def test_explicit_udf_execution_is_still_rejected_before_backend(analytics: Any) -> None:
    spark, backend = analytics
    udf = F.udf(lambda value: value, StringType(), useArrow=False)
    with pytest.raises(PySparkException, match="Python UDFs are unsupported"):
        spark.range(1).select(udf("id")).collect()
    assert backend.config_calls == []
    assert backend.plans == []


def test_scalar_pandas_udf_is_rejected_before_backend(analytics: Any) -> None:
    spark, backend = analytics
    udf = F.pandas_udf(lambda series: series, LongType())
    with pytest.raises(PySparkException, match="allow_python_udfs=True"):
        spark.range(1).select(udf("id")).collect()
    assert backend.config_calls == []
    assert backend.analyses == []
    assert backend.plans == []


def test_reported_public_session_example_has_explicit_udf_error(dependencies: Any) -> None:
    credential, backend = dependencies
    with FabricSparkSession(
        workspace_id="11111111-1111-4111-8111-111111111111",
        lakehouse_id="22222222-2222-4222-8222-222222222222",
        debugger_safe=False,
    ) as spark:
        assert PublicSparkSession.getActiveSession() is spark
        with pytest.raises(PySparkException, match="Python UDFs are unsupported"):
            F.udf(lambda value: value, "string")
        assert backend.mock_calls == []
        credential.get_token.assert_not_called()
