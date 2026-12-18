"""Validated configuration for one application-owned Fabric session."""

import re
from dataclasses import dataclass
from math import isfinite
from uuid import UUID

REATTACH_MODES = ("off", "auto", "require", "new")
_REATTACH_SLOT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
# The smallest result bound with which every pipeline poll and start result can fit.
MIN_PIPELINE_RESULT_BYTES = 16_384


@dataclass(frozen=True)
class FabricConfig:
    workspace_id: str
    lakehouse_id: str
    default_schema: str | None = None
    environment_id: str | None = None
    livy_session_reuse: bool = False
    session_timeout: float = 600.0
    execution_timeout: float = 600.0
    request_timeout: float = 30.0
    poll_interval: float = 2.0
    max_display_rows: int = 1000
    max_display_bytes: int = 1_000_000
    max_result_rows: int = 10_000
    max_result_bytes: int = 1_000_000
    max_local_rows: int = 10_000
    max_local_bytes: int = 1_048_576
    high_concurrency: bool = False
    session_tag: str | None = None
    checkpoint_storage_root: str | None = None
    max_remote_objects: int = 128
    max_remote_plan_bytes: int = 1_048_576
    allow_python_udfs: bool = False
    max_python_udf_bytes: int = 262_144
    livy_client: str = "sdk"
    sql_passthrough: bool = False
    allow_streaming: bool = False
    reattach: str = "off"
    reattach_slot: str = "default"
    keepalive_interval: float | None = None
    detach_on_interrupt: bool = False
    allow_pipelines: bool = False
    pipeline_error_detail: str = "sanitized"
    allow_fabric_streaming_tables: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.livy_client, str) or self.livy_client not in {"custom", "sdk"}:
            raise ValueError("livy_client must be 'custom' or 'sdk'.")
        if not isinstance(self.reattach, str) or self.reattach not in REATTACH_MODES:
            raise ValueError("reattach must be 'off', 'auto', 'require' or 'new'.")
        if not isinstance(self.reattach_slot, str) or not _REATTACH_SLOT.fullmatch(
            self.reattach_slot,
        ):
            raise ValueError(
                "reattach_slot must be 1-64 ASCII letters, digits, '_', '.' or '-', "
                "starting with a letter or digit."
            )
        if self.reattach == "off" and self.reattach_slot != "default":
            raise ValueError("reattach_slot requires reattach other than 'off'.")
        if type(self.detach_on_interrupt) is not bool:
            raise ValueError("detach_on_interrupt must be boolean.")
        if self.detach_on_interrupt and self.reattach == "off":
            raise ValueError("detach_on_interrupt=True requires reattach other than 'off'.")
        if self.keepalive_interval is not None:
            value = self.keepalive_interval
            try:
                valid = (
                    not isinstance(value, bool) and isinstance(value, (int, float))
                    and isfinite(value) and 60 <= value <= 1800
                )
            except OverflowError:
                valid = False
            if not valid:
                raise ValueError("keepalive_interval must be None or 60-1800 seconds.")
        if type(self.allow_python_udfs) is not bool:
            raise ValueError("allow_python_udfs must be boolean.")
        if type(self.sql_passthrough) is not bool:
            raise ValueError("sql_passthrough must be boolean.")
        if type(self.allow_streaming) is not bool:
            raise ValueError("allow_streaming must be boolean.")
        if type(self.allow_pipelines) is not bool:
            raise ValueError("allow_pipelines must be boolean.")
        if not isinstance(self.pipeline_error_detail, str) or self.pipeline_error_detail not in {
            "sanitized", "full",
        }:
            raise ValueError("pipeline_error_detail must be 'sanitized' or 'full'.")
        if type(self.allow_fabric_streaming_tables) is not bool:
            raise ValueError("allow_fabric_streaming_tables must be boolean.")
        for name, maximum in (
            ("max_remote_objects", 4096), ("max_remote_plan_bytes", 16_777_216),
            ("max_python_udf_bytes", 16_777_216),
        ):
            value = getattr(self, name)
            if type(value) is not int or not 0 < value <= maximum:
                raise ValueError(f"{name} must be a positive integer no greater than {maximum}.")
        if self.checkpoint_storage_root is not None:
            from urllib.parse import urlsplit

            root = self.checkpoint_storage_root
            if (
                not isinstance(root, str) or not root or len(root.encode("utf-8")) > 4096
                or any(ord(c) < 32 for c in root)
            ):
                raise ValueError("checkpoint_storage_root must be a bounded storage URI.")
            parsed = urlsplit(root)
            if (
                parsed.scheme not in {"abfss", "hdfs", "s3a"}
                or not parsed.netloc or parsed.query or parsed.fragment
                or ".." in parsed.path.split("/")
            ):
                raise ValueError("checkpoint_storage_root requires an abfss, hdfs, or s3a URI.")
        if type(self.livy_session_reuse) is not bool:
            raise ValueError("livy_session_reuse must be boolean.")
        if type(self.high_concurrency) is not bool:
            raise ValueError("high_concurrency must be boolean.")
        if self.high_concurrency and self.livy_session_reuse:
            raise ValueError(
                "high_concurrency=True cannot be combined with livy_session_reuse=True."
            )
        if self.high_concurrency and self.allow_streaming:
            raise ValueError(
                "allow_streaming=True requires a dedicated session; it cannot be combined "
                "with high_concurrency=True."
            )
        if self.reattach != "off" and self.livy_session_reuse:
            raise ValueError(
                "reattach cannot be combined with livy_session_reuse=True; the two "
                "session lifecycles conflict."
            )
        if self.keepalive_interval is not None and self.high_concurrency:
            raise ValueError(
                "keepalive_interval cannot be combined with high_concurrency=True: activity "
                "in one REPL would also extend the shared HC compute."
            )
        if self.high_concurrency and self.allow_pipelines:
            raise ValueError(
                "allow_pipelines=True requires a dedicated session; it cannot be combined "
                "with high_concurrency=True."
            )
        # Pipeline start/stop are not journaled as mutations and runs have no reattach
        # handle; journal them and design detached runs before lifting this rule.
        if self.allow_pipelines and self.reattach != "off":
            raise ValueError(
                "allow_pipelines=True cannot be combined with reattach yet; a running "
                "pipeline has no reattach handle."
            )
        if self.session_tag is not None:
            if not isinstance(self.session_tag, str) or not self.session_tag.strip():
                raise ValueError("session_tag must be a non-empty, non-blank string when supplied.")
            if not self.high_concurrency:
                raise ValueError("session_tag requires high_concurrency=True.")
            try:
                tag_bytes = self.session_tag.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("session_tag must be encodable as UTF-8.") from None
            if len(tag_bytes) > 256:
                raise ValueError("session_tag exceeds the adapter safety bound of 256 UTF-8 bytes.")
        for name in ("workspace_id", "lakehouse_id", "environment_id"):
            value = getattr(self, name)
            if value is None and name == "environment_id":
                continue
            if not isinstance(value, str):
                raise ValueError(f"{name} must be a UUID string.")
            try:
                normalized = str(UUID(value))
            except ValueError:
                raise ValueError(f"{name} must be a UUID string.") from None
            object.__setattr__(self, name, normalized)
        if self.default_schema is not None and (
            not isinstance(self.default_schema, str) or not self.default_schema.strip()
        ):
            raise ValueError("default_schema must be a non-empty string when supplied.")
        for name in ("session_timeout", "execution_timeout", "request_timeout", "poll_interval"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{name} must be a positive finite number.")
            try:
                finite = isfinite(value)
            except OverflowError:
                raise ValueError(f"{name} must be a positive finite number.") from None
            if not finite or value <= 0:
                raise ValueError(f"{name} must be a positive finite number.")
        for name in (
            "max_display_rows", "max_display_bytes", "max_result_rows", "max_result_bytes",
            "max_local_rows", "max_local_bytes",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer.")
        if self.allow_pipelines and self.max_result_bytes < MIN_PIPELINE_RESULT_BYTES:
            raise ValueError(
                "allow_pipelines=True requires max_result_bytes of at least "
                f"{MIN_PIPELINE_RESULT_BYTES} so every pipeline event poll fits."
            )

    @property
    def livy_url(self) -> str:
        return (
            "https://api.fabric.microsoft.com/v1/workspaces/"
            f"{self.workspace_id}/lakehouses/{self.lakehouse_id}"
            "/livyapi/versions/2023-12-01"
        )
