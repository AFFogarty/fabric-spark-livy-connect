import pytest

from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.query import validate_query

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


def test_valid_config() -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, default_schema="sf1")
    assert config.high_concurrency is False
    assert config.session_tag is None
    assert config.livy_url == (
        f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE}"
        f"/lakehouses/{LAKEHOUSE}/livyapi/versions/2023-12-01"
    )


@pytest.mark.parametrize("value", [None, 0, 1, "true", "false", [], {}])
def test_high_concurrency_requires_boolean(value: object) -> None:
    with pytest.raises(ValueError, match="high_concurrency must be boolean"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=value)


@pytest.mark.parametrize("tag", [None, "tag", "  Keep Case \t", "a" * 256, "\u00e9" * 128])
def test_high_concurrency_preserves_optional_tag(tag: str | None) -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag=tag)
    assert config.high_concurrency is True
    assert config.session_tag == tag
    assert config.livy_session_reuse is False


@pytest.mark.parametrize("tag", ["", " \t\r\n", "\u2003", 1, True, [], {}])
def test_high_concurrency_rejects_invalid_tag(tag: object) -> None:
    with pytest.raises(ValueError, match="session_tag must be a non-empty, non-blank string"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag=tag)


@pytest.mark.parametrize("tag", ["a" * 257, "\u00e9" * 129, "a" * 255 + "\u00e9"])
def test_session_tag_adapter_safety_bound_counts_utf8_bytes(tag: str) -> None:
    with pytest.raises(ValueError, match="adapter safety bound of 256 UTF-8 bytes"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag=tag)


def test_session_tag_requires_valid_utf8() -> None:
    with pytest.raises(ValueError, match="session_tag must be encodable as UTF-8"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag="\ud800")


def test_session_tag_requires_high_concurrency() -> None:
    with pytest.raises(ValueError, match="session_tag requires high_concurrency=True"):
        FabricConfig(WORKSPACE, LAKEHOUSE, session_tag="tag")


@pytest.mark.parametrize(("high_concurrency", "reuse"), [
    (False, False), (False, True), (True, False), (True, True),
])
def test_high_concurrency_reuse_combinations(high_concurrency: bool, reuse: bool) -> None:
    if high_concurrency and reuse:
        with pytest.raises(ValueError, match="high_concurrency=True.*livy_session_reuse=True"):
            FabricConfig(
                WORKSPACE, LAKEHOUSE, high_concurrency=high_concurrency, livy_session_reuse=reuse,
            )
    else:
        config = FabricConfig(
            WORKSPACE, LAKEHOUSE, high_concurrency=high_concurrency, livy_session_reuse=reuse,
        )
        assert config.high_concurrency is high_concurrency
        assert config.livy_session_reuse is reuse


@pytest.mark.parametrize(
    "kwargs",
    [
        {"workspace_id": "../other"},
        {"lakehouse_id": ""},
        {"environment_id": "not-a-uuid"},
        {"livy_session_reuse": "true"},
        {"livy_session_reuse": 1},
        {"default_schema": ""},
        {"request_timeout": 0},
        {"execution_timeout": float("nan")},
        {"session_timeout": float("inf")},
        {"poll_interval": True},
        {"max_display_rows": -1},
        {"max_display_bytes": False},
        {"max_result_rows": 0},
        {"max_result_rows": True},
        {"max_result_bytes": -1},
        {"max_result_bytes": 1.5},
    ],
)
def test_invalid_config(kwargs: dict[str, object]) -> None:
    values = {"workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE, **kwargs}
    with pytest.raises(ValueError):
        FabricConfig(**values)


@pytest.mark.parametrize("name", [
    "session_timeout", "execution_timeout", "request_timeout", "poll_interval",
])
def test_time_limits_require_representable_positive_finite_numbers(name: str) -> None:
    for value in (None, "1", False, 0, -1, float("nan"), float("inf"), -float("inf"), 10**400):
        with pytest.raises(ValueError, match=f"{name} must be a positive finite number"):
            FabricConfig(WORKSPACE, LAKEHOUSE, **{name: value})
    for value in (1, 0.001):
        assert getattr(FabricConfig(WORKSPACE, LAKEHOUSE, **{name: value}), name) == value


@pytest.mark.parametrize("name", [
    "max_display_rows", "max_display_bytes", "max_result_rows", "max_result_bytes",
    "max_local_rows", "max_local_bytes",
])
def test_row_and_byte_limits_are_positive_integers(name: str) -> None:
    for value in (None, "1", True, 0, -1, 1.0):
        with pytest.raises(ValueError, match=f"{name} must be a positive integer"):
            FabricConfig(WORKSPACE, LAKEHOUSE, **{name: value})
    assert getattr(FabricConfig(WORKSPACE, LAKEHOUSE, **{name: 1}), name) == 1


@pytest.mark.parametrize("name", ["workspace_id", "lakehouse_id", "environment_id"])
def test_uuid_fields_normalize_and_reject_non_strings(name: str) -> None:
    values = {"workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE}
    normalized = "abcdefab-1234-4567-89ab-abcdefabcdef"
    assert getattr(FabricConfig(**{**values, name: normalized.upper()}), name) == normalized
    for value in (True, 123, [], {}, b"abcdefab-1234-4567-89ab-abcdefabcdef"):
        with pytest.raises(ValueError, match=f"{name} must be a UUID string"):
            FabricConfig(**{**values, name: value})


def test_config_default_limits_and_schema_preservation() -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, default_schema="  Keep Case  ")
    assert config.default_schema == "  Keep Case  "
    assert config.environment_id is None
    assert (config.session_timeout, config.execution_timeout) == (600.0, 600.0)
    assert (config.request_timeout, config.poll_interval) == (30.0, 2.0)
    assert (config.max_display_rows, config.max_display_bytes) == (1000, 1_000_000)
    assert (config.max_result_rows, config.max_result_bytes) == (10_000, 1_000_000)
    assert (config.max_local_rows, config.max_local_bytes) == (10_000, 1_048_576)
    for value in (" \t", False, 1, [], {}):
        with pytest.raises(ValueError, match="default_schema must be a non-empty string"):
            FabricConfig(WORKSPACE, LAKEHOUSE, default_schema=value)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1",
        "SELECT ';' AS quoted",
        "/* comment */ SELECT customer_id, SUM(amount) AS total_amount, COUNT(*) AS order_count "
        "FROM sales.orders WHERE status = 'COMPLETE' AND amount > 100 "
        "GROUP BY customer_id HAVING SUM(amount) > 1000 ORDER BY total_amount DESC",
        "SELECT ss_customer_sk, SUM(ss_sales_price) AS total_amount, COUNT(*) AS order_count "
        "FROM sf1.store_sales WHERE ss_customer_sk IS NOT NULL AND ss_sales_price > 100 "
        "GROUP BY ss_customer_sk HAVING SUM(ss_sales_price) > 1000 ORDER BY total_amount DESC",
        "WITH orders AS (SELECT 1 AS amount) SELECT SUM(amount) FROM orders",
    ],
)
def test_supported_select(query: str) -> None:
    validate_query(query)


@pytest.mark.parametrize(
    "query",
    [
        "",
        "SELECT 1; DROP TABLE orders",
        "DELETE FROM orders",
        "INSERT INTO orders SELECT 1",
        "CREATE TABLE orders AS SELECT 1",
        "SELECT * INTO copied FROM orders",
        "USE sf1",
        "SHOW TABLES",
        "SELECT (",
        pytest.param("SELECT " + "x" * 256_001, id="oversized-sql"),
    ],
)
def test_unsupported_query(query: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        validate_query(query)
