# Generated-data Spark Declarative Pipelines project

This project combines SQL materialized/streaming datasets with a Python
`@dp.materialized_view` aggregate. It uses two generated rows, no business tables
and no Python UDFs. SDP streaming tables are **not** Fabric Kafka streaming tables
or the standalone finite-trigger Structured Streaming API.

## Recommended: guarded runner

From the repository root, after SDK-first installation and Azure CLI sign-in:

```powershell
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --help
# Obtain authorization before either remote command:
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --allow-writes --dry-run
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --allow-writes
```

Provide Fabric IDs in the root `.env`. A schema-enabled lakehouse on a compatible
Fabric runtime is required. The runner copies this project to a temporary local
directory, replaces all dataset/storage names with a UUID prefix, refuses
existing resources, verifies both two-row tables and the Python aggregate
`(items=2, quantity=5)`, closes its workload session, and removes only its generated
tables and storage. If closure cannot be confirmed, it does not delete checkpoints.
Cleanup errors propagate. `--livy-client custom` selects explicit fallback.

`--dry-run` is a **remote** graph validation, not an offline check: it still
consumes capacity and requires authorization. Import and `--help` are inert.

## Direct CLI / borrowed session

For a dedicated disposable lakehouse, the installed CLI can use this static spec:

```powershell
.\.venv\Scripts\spark-pipelines.exe dry-run --spec examples\sdp_pipeline\spark-pipeline.yml
.\.venv\Scripts\spark-pipelines.exe run --spec examples\sdp_pipeline\spark-pipeline.yml
```

The CLI reads target IDs from flags, environment or `.env` and owns its session.
These commands have **no example approval guard**, use fixed dataset/storage
names and retain outputs/checkpoints. Obtain authorization and edit the names
before using them; do not point them at production data.

Applications can instead call `run_pipeline(spark, spec)` with an existing
`FabricSparkSession(..., allow_pipelines=True)`; the helper does not close the
borrowed session. Runs block while events are delivered. HC, reattachment,
detached runs and cross-lakehouse dataset writes are not supported.

These examples have offline contracts, **not new live Fabric qualification**.
See the [API guide](../../docs/api-guide.md#spark-declarative-pipelines-opt-in)
and [examples guide](../../docs/examples.md).
