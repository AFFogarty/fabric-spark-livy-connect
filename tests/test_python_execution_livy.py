"""Python guard failures cross Livy only through static, allowlisted messages."""

import pytest
from test_livy import Response, ready
from test_livy import setup as setup
from test_python_execution import project

from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import FabricLivyError, FabricPythonError
from fabric.spark.livy.connect.python_execution import PYTHON_CONTROLLED_ERRORS


@pytest.mark.parametrize("marker,message", PYTHON_CONTROLLED_ERRORS.items())
def test_python_guard_has_safe_actionable_client_message(setup, marker, message):
    plan = compile_dataframe(project(), allow_python_udfs=True)
    ready(setup, Response({
        "state": "available",
        "output": {"status": "error", "ename": "ValueError", "evalue": marker},
    }))
    with pytest.raises(FabricPythonError) as error:
        setup.client.collect_dataframe(plan)
    assert str(error.value) == message
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        setup.client.collect_dataframe(plan)
    assert setup.transport.methods().count("POST") == 2


@pytest.mark.parametrize("ename,evalue", [
    ("RuntimeError", "Fabric Python UDF Python version mismatch"),
    ("ValueError", "Fabric Python UDF Python version mismatch: SECRET_REMOTE_PAYLOAD"),
    ("ValueError", "SECRET_REMOTE_PAYLOAD"),
])
def test_non_allowlisted_remote_errors_are_redacted_and_never_retried(setup, ename, evalue):
    plan = compile_dataframe(project(), allow_python_udfs=True)
    ready(setup, Response({
        "state": "available",
        "output": {"status": "error", "ename": ename, "evalue": evalue},
    }))
    with pytest.raises(FabricLivyError, match="remote Spark preview failed") as error:
        setup.client.collect_dataframe(plan)
    assert evalue not in str(error.value)
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        setup.client.collect_dataframe(plan)
    assert setup.transport.methods().count("POST") == 2
