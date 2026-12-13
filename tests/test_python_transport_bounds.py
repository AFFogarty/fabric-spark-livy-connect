"""Closure bytes have independent compiler and transport budgets."""

from types import SimpleNamespace
from uuid import uuid4

from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from test_bridge import LAKEHOUSE, WORKSPACE, FakeBackend
from test_python_execution import function, project

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient


def test_grpc_accepts_closure_beyond_old_structural_and_local_budget() -> None:
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, allow_python_udfs=True,
        max_local_bytes=128, max_python_udf_bytes=1_100_000,
    )
    backend = FakeBackend()
    bridge = LocalBridge(backend, config)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    try:
        request = pb.ExecutePlanRequest(session_id=str(uuid4()), operation_id=str(uuid4()))
        request.plan.root.show_string.input.CopyFrom(
            project(function(command=b"x" * config.max_python_udf_bytes))
        )
        request.plan.root.show_string.num_rows = 1
        assert request.ByteSize() > config.max_local_bytes + 1_048_576
        responses = list(rpc.SparkConnectServiceStub(channel).ExecutePlan(request, timeout=15))
        assert responses[-1].HasField("result_complete")
        assert len(backend.dataframe_calls) == 1
    finally:
        channel.close()
        bridge.close()


def test_livy_echo_budget_includes_maximum_local_and_closure_encoding() -> None:
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, livy_client="custom", allow_python_udfs=True,
        max_local_bytes=1_048_576, max_python_udf_bytes=16_777_216,
    )
    client = LivyClient(config, SimpleNamespace())
    try:
        encoded_inputs = 4 * ((config.max_local_bytes + config.max_python_udf_bytes + 2) // 3)
        encoded_result = 4 * (
            (max(config.max_display_bytes, config.max_result_bytes) + 2) // 3
        )
        assert client._response_limit >= (
            6 * (256_000 + encoded_inputs) + encoded_result + 65_536
        )
    finally:
        client.close()
