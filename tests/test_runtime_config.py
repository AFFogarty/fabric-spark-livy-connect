"""Session SQL configuration writes use the same bounded, fail-closed Livy lifecycle."""

import json
from typing import Any

import grpc
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.session import SparkSession
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.runtime_config import (
    MUTABLE_SQL_CONFIG_KEYS,
    validate_config_updates,
)

KEY = "spark.sql.shuffle.partitions"


class SessionConfig:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.changes: list[tuple[str, str | None]] = []
        self.modifiable = True

    def isModifiable(self, key: str) -> bool:
        return self.modifiable

    def get(self, key: str, *default: str | None) -> str | None:
        return self.values.get(key, default[0] if default else "200")

    def set(self, key: str, value: str) -> None:
        if value == "invalid-zone":
            raise ValueError("Invalid time zone")
        self.changes.append((key, value))
        self.values[key] = value

    def unset(self, key: str) -> None:
        self.changes.append((key, None))
        self.values.pop(key, None)


def runtime() -> NamespaceSpark:
    remote = NamespaceSpark()
    remote.conf = SessionConfig()
    return remote


@pytest.mark.parametrize("key,value", [
    (KEY, "1"), (KEY, str(2**31 - 1)),
    ("spark.sql.adaptive.enabled", "false"),
    ("spark.sql.ansi.enabled", "true"),
    ("spark.sql.autoBroadcastJoinThreshold", "-1"),
    ("spark.sql.autoBroadcastJoinThreshold", "10485760"),
    ("spark.sql.session.timeZone", "America/Los_Angeles"),
    ("spark.materialized.lake.views.dv.auto.create.enabled", "true"),
    ("spark.sql.sources.partitionOverwriteMode", "static"),
    ("spark.sql.sources.partitionOverwriteMode", "dynamic"),
    ("spark.sql.sources.partitionOverwriteMode", "DYNAMIC"),
])
def test_supported_config_round_trip(setup: Any, key: str, value: str) -> None:
    remote = runtime()
    with connection(setup, remote, 5) as spark:
        assert spark.conf.set(key, value) is None
        assert spark.conf.get(key) == value
        assert spark.conf.isModifiable(key) is True
        assert spark.conf.unset(key) is None
        assert spark.conf.get(key, None) is None
    assert remote.conf.changes == [(key, value), (key, None)]
    assert remote.calls == []  # Updating SQLConf does not select a namespace.


@pytest.mark.parametrize("key,value", [
    (KEY, "0"), (KEY, "-1"), (KEY, "1.5"), (KEY, str(2**31)),
    ("spark.sql.adaptive.enabled", "yes"),
    ("spark.sql.ansi.enabled", "1"),
    ("spark.materialized.lake.views.dv.auto.create.enabled", "yes"),
    ("spark.sql.autoBroadcastJoinThreshold", "-2"),
    ("spark.sql.autoBroadcastJoinThreshold", str(2**63)),
    ("spark.sql.session.timeZone", "${zone}"),
    ("spark.sql.session.timeZone", "\x00"),
    ("spark.sql.session.timeZone", ""),
    ("spark.hadoop.secret", "secret"),
    ("spark.sql.extensions", "custom.Class"),
    ("spark.sql.session.localRelationCacheThreshold", "0"),
    ("spark.sql.sources.partitionOverwriteMode", "overwrite"),
    ("spark.sql.sources.partitionOverwriteMode", "true"),
    ("spark.sql.sources.partitionOverwriteMode", " dynamic"),
    ("spark.sql.sources.partitionOverwriteMode", "dynamic "),
])
def test_invalid_updates_fail_before_livy(setup: Any, key: str, value: str) -> None:
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException):
            spark.conf.set(key, value)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


def test_mutability_failure_does_not_apply_updates(setup: Any) -> None:
    remote = runtime()
    remote.conf.modifiable = False
    with connection(setup, remote, 2) as spark:
        assert spark.conf.isModifiable(KEY) is False
        with pytest.raises(PySparkException, match="write failed"):
            spark.conf.set(KEY, "2")
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.conf.get(KEY)
    assert remote.conf.changes == []


def test_unregistered_fabric_key_skips_only_its_mutability_check(setup: Any) -> None:
    key = "spark.materialized.lake.views.dv.auto.create.enabled"
    remote = runtime()
    remote.conf.modifiable = False
    with connection(setup, remote, 3) as spark:
        assert spark.conf.isModifiable(key) is False
        assert spark.conf.set(key, "true") is None
        assert spark.conf.get(key) == "true"
    assert remote.conf.changes == [(key, "true")]


def test_applied_update_with_invalid_ack_is_uncertain_not_replayed(setup: Any) -> None:
    remote = runtime()

    def invalid_ack(transport: Any) -> Response:
        response = remote.execute(transport)
        value = json.loads(response.raw_bytes)
        value["output"]["data"]["text/plain"] = (
            value["output"]["data"]["text/plain"].replace("e30=", "W10=")
        )
        return Response(value)

    ready(setup, invalid_ack, Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="outcome could not be confirmed"):
            spark.conf.set(KEY, "2")
        assert remote.conf.values[KEY] == "2"
        with pytest.raises(PySparkException, match="prior operation has an unknown outcome"):
            spark.conf.unset(KEY)
    finally:
        spark.stop()
        bridge.close()
    assert remote.conf.changes == [(KEY, "2")]
    assert setup.transport.methods().count("POST") == 2


@pytest.mark.parametrize("target", ["root", "operation", "set"])
def test_unknown_configuration_fields_rejected_before_livy(setup: Any, target: str) -> None:
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        request = pb.ConfigRequest(session_id=spark.session_id)
        request.operation.set.pairs.add(key=KEY, value="2")
        message = {"root": request, "operation": request.operation,
                   "set": request.operation.set}[target]
        message.MergeFromString(b"\xf8\x7f\x01")
        with pytest.raises(grpc.RpcError, match="Unknown fields"):
            stub.Config(request)
        assert not setup.transport.calls
    finally:
        channel.close()
        spark.stop()
        bridge.close()


@pytest.mark.parametrize("updates", [
    (), ((KEY, "1"), (KEY, "2")), ((KEY, None),) * 65,
    ((KEY, "1"), ("spark.secret", "value")),
    (("spark.sql.session.timeZone", "x" * 256_000),),
])
def test_update_batch_validation(updates: Any) -> None:
    with pytest.raises(UnsupportedOperationError):
        validate_config_updates(updates)


def test_all_supported_keys_can_be_unset() -> None:
    validate_config_updates(tuple((key, None) for key in MUTABLE_SQL_CONFIG_KEYS))


def test_configuration_update_uses_owned_hc_repl(hc: Any) -> None:
    remote = runtime()
    hc_ready(hc, remote.execute, Response({}))
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        spark.conf.set(KEY, 4)
        assert remote.conf.values[KEY] == "4"
    finally:
        spark.stop()
        bridge.close()
    requests = [(method, url.removeprefix(hc.config.livy_url))
                for method, url, _ in hc.transport.calls]
    assert ("POST", f"{EXECUTION_PATH}/statements") in requests
    assert requests[-1] == ("DELETE", HC_PATH)
