"""Allowlisted, session-scoped SQL configuration changes."""

from .errors import UnsupportedOperationError

MUTABLE_SQL_CONFIG_KEYS = frozenset({
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.session.timeZone",
    "spark.sql.ansi.enabled",
    "spark.sql.sources.partitionOverwriteMode",
    # Fabric requires this before creating a materialized lake view with REFRESH_HINT.
    "spark.materialized.lake.views.dv.auto.create.enabled",
})
# Fabric reads these session keys without registering them in SQLConf, so Spark's
# isModifiable() reports False even though spark.conf.set() is the documented usage.
# Values are still validated locally; Spark still rejects static or core settings.
UNREGISTERED_SQL_CONFIG_KEYS = frozenset({
    "spark.materialized.lake.views.dv.auto.create.enabled",
})


def validate_config_updates(items: tuple[tuple[str, str | None], ...]) -> None:
    if not isinstance(items, tuple) or not items or len(items) > 64:
        raise UnsupportedOperationError("Supply between 1 and 64 SQL configuration updates.")
    seen = set()
    for item in items:
        if not isinstance(item, tuple) or len(item) != 2:
            raise UnsupportedOperationError("Invalid SQL configuration update.")
        key, value = item
        if not isinstance(key, str) or key not in MUTABLE_SQL_CONFIG_KEYS:
            raise UnsupportedOperationError("Only allowlisted session SQL settings can be changed.")
        if key in seen:
            raise UnsupportedOperationError("Duplicate SQL configuration key.")
        seen.add(key)
        if value is None:
            continue
        if not isinstance(value, str) or not value or "\x00" in value or "${" in value:
            raise UnsupportedOperationError("SQL configuration values must be non-empty strings.")
        if key.endswith(".enabled") and value.lower() not in {"true", "false"}:
            raise UnsupportedOperationError("Boolean SQL settings require true or false.")
        if (
            key == "spark.sql.sources.partitionOverwriteMode"
            and value.lower() not in {"static", "dynamic"}
        ):
            raise UnsupportedOperationError("Partition overwrite mode requires static or dynamic.")
        if key in {"spark.sql.shuffle.partitions", "spark.sql.autoBroadcastJoinThreshold"}:
            try:
                number = int(value)
            except ValueError:
                raise UnsupportedOperationError("This SQL setting requires an integer.") from None
            minimum, maximum = (
                (1, 2**31 - 1) if key.endswith(".partitions") else (-1, 2**63 - 1)
            )
            if not minimum <= number <= maximum:
                raise UnsupportedOperationError("SQL configuration integer is outside its range.")
    if len(repr(items).encode("utf-8")) > 256_000:
        raise UnsupportedOperationError("SQL configuration updates exceed 256 KB.")
