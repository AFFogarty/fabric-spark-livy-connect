"""Exercise reader/catalog integration over real Connect gRPC with simulated Livy."""

from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import LongType, StructField, StructType
from test_catalog import RemoteSpark, connected
from test_livy import setup as setup
from test_livy_analytics import Frame


class NativeReader:
    def __init__(self) -> None:
        self.provider: str | None = None
        self.read_schema: str | StructType | None = None
        self.settings: dict[str, Any] = {}
        self.paths: Any = None

    def format(self, source: str) -> "NativeReader":
        self.provider = source
        return self

    def schema(self, schema: str | StructType) -> "NativeReader":
        self.read_schema = schema
        return self

    def option(self, key: str, value: Any) -> "NativeReader":
        self.settings[key] = value
        return self

    def options(self, **options: Any) -> "NativeReader":
        self.settings.update(options)
        return self

    def load(self, path: Any = None, **options: Any) -> Frame:
        self.paths = path
        self.settings.update(options)
        return Frame(StructType([StructField("id", LongType())]), [{"id": 7}])


class ReaderSpark(RemoteSpark):
    def __init__(self) -> None:
        super().__init__([], [])
        self.readers: list[NativeReader] = []

    @property
    def read(self) -> NativeReader:
        reader = NativeReader()
        self.readers.append(reader)
        return reader


@pytest.mark.parametrize("provider", ["csv", "json", "parquet", "text"])
def test_reader_traverses_real_grpc_livy_and_arrow(setup: Any, provider: str) -> None:
    remote = ReaderSpark()
    paths = [f"Files/input-a.{provider}", f"Files/input-b.{provider}"]
    with connected(setup, remote, config_reads=1) as spark:
        rows = (
            spark.read.format(provider).option("recursiveFileLookup", "true")
            .load(paths).collect()
        )
        assert [row.id for row in rows] == [7]
    assert len(remote.readers) == 1
    reader = remote.readers[0]
    assert reader.provider == provider
    assert reader.paths == paths
    assert reader.settings == {"recursiveFileLookup": "true"}
    assert reader.read_schema is None


@pytest.mark.parametrize("as_ddl", [False, True])
def test_reader_explicit_schema_is_preserved_across_backend(setup: Any, as_ddl: bool) -> None:
    remote = ReaderSpark()
    schema = StructType([StructField("id", LongType(), False)])
    expected = "id BIGINT" if as_ddl else schema
    with connected(setup, remote, config_reads=1) as spark:
        assert spark.read.schema(expected).csv("Files/input.csv", header=True).collect()[0].id == 7
    reader = remote.readers[0]
    assert reader.read_schema == expected
    assert reader.settings == {"header": "true"}


def test_local_reader_validation_does_not_poison_session(setup: Any) -> None:
    remote = ReaderSpark()
    with connected(setup, remote, config_reads=1) as spark:
        with pytest.raises(PySparkException):
            spark.read.format("jdbc").load().collect()
        assert setup.transport.calls == []
        assert spark.read.parquet("Files/approved").collect()[0].id == 7
