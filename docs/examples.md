# Examples and sample applications

[Back to the quick start](../README.md)

Examples are optional; your own application needs only the two installed wheels.
To run these samples, download or clone the repository and run the commands from
its root folder after following the [installation guide](installation.md#install).

For two independent, copyable DataFrame and Spark SQL applications without a
checkout, use [step 4 of the quick start](../README.md#4-provide-your-fabric-ids).
The December 11 repeat passed all 14 Python entry points and the SQL example
within 46 expanded example/check/cleanup stages. This does not include full
trusted-answer benchmark datasets; see [qualification scope](development.md#current-validation).
That is a historical run, not acceptance of subsequently added examples or features.

For the newer opt-ins, use the [SQL pass-through reference](api-guide.md#dataframe-api-equivalent)
and the [finite-trigger streaming example](api-guide.md#structured-streaming-phase-1-opt-in).
Streaming requires a dedicated session and an explicit remote checkpoint; these
snippets consume Fabric capacity when run. The separate
[live streaming tests](../tests/test_live_streaming.py) create disposable tables,
files and checkpoints and require explicit authorization; they are not an
ordinary quick-start script. See [live validation](development.md#running-live-validation)
for the opt-in flag and cleanup responsibilities.

## Examples

| Example | Purpose |
| --- | --- |
| [pyspark_multiple.py](../examples/pyspark_multiple.py) | Generated ranges and local sales aggregation in one context-managed session |
| [batch_analytics.py](../examples/batch_analytics.py) | Generated-data transformations, typed results, joins, aggregation, and windows |
| [stateless_ml.py](../examples/stateless_ml.py) | Generated text tokenization/stop-word removal and numeric binarization |
| [catalog_discovery.py](../examples/catalog_discovery.py) | Read-only Spark schema listing and tables/views in each schema, with metadata checks and owned-session cleanup |
| [catalog_queries.py](../examples/catalog_queries.py) | Discover a non-temporary table/view and preview five rows using its qualified name with SQL and DataFrame APIs |
| [catalog_sql.py](../examples/catalog_sql.py) | Read-only SQL SHOW SCHEMAS/DATABASES/NAMESPACES/TABLES, optional qualified IN/FROM and LIKE, tabular display and typed collection |
| [catalog_metadata.py](../examples/catalog_metadata.py) | Paired PySpark catalog and SQL metadata inspection: catalogs, schemas, functions, one discovered table, columns, DDL, properties, and applicable partitions |
| [milestone1_analytics.py](../examples/milestone1_analytics.py) | Generated-data analytics, remote reader fixtures, and local-SQL benchmark checks against supplied reference answers |
| [milestone2_3_analytics.py](../examples/milestone2_3_analytics.py) | Generated analytics, scoped SQL settings and session views; explicit opt-in persistent view/Delta table lifecycle validation |
| [high_concurrency.py](../examples/high_concurrency.py) | Two HC clients with one packing tag, concurrent generated-data checks, and independent cleanup |
| [high_concurrency_extended.py](../examples/high_concurrency_extended.py) | Three HC clients, repeated typed-result checks, a deliberate query failure, and survivor checks after failure/close |
| [customer_analysis.py](../examples/customer_analysis.py) | Five-row SQL preview of `sf1.store_sales`, followed by its customer summary |
| [customer_summary_pyspark.py](../examples/customer_summary_pyspark.py) | Equivalent DataFrame query against the same table |
| [batch_writes.py](../examples/batch_writes.py) | Small local Delta write; requires `--table <schema.table>`, defaults to error-if-exists |
| [materialized_lake_views.py](../examples/materialized_lake_views.py) | Create a grouped materialized lake view if absent, refresh it, and show its definition and rows; requires plain-identifier `--source`, `--view`, `--key` (quoted in SQL) and a schema-enabled lakehouse |
| [materialized_lake_views_validation.py](../examples/materialized_lake_views_validation.py) | Self-contained generated-data MLV validation: initial aggregation, refresh after inserts, full refresh after an update, metadata and verified cleanup; requires `--allow-writes` |
| [structured_streaming.py](../examples/structured_streaming.py) | Generated-data finite-trigger streaming: Delta table copy with incremental checkpoint restart, and explicit-schema Parquet input to a JSON path; requires `--allow-writes` |
| [spark_declarative_pipelines.py](../examples/spark_declarative_pipelines.py) | Guarded UUID-named SQL/Python SDP project: materialized seed, streaming copy and Python aggregate; exact outputs and scoped cleanup; requires `--allow-writes` even for remote dry-run |
| [sdp_pipeline](../examples/sdp_pipeline/README.md) | Companion `spark-pipeline.yml`, SQL/Python definitions and CLI/borrowed-session instructions; direct CLI uses fixed names and retains outputs |

### Run the Spark Declarative Pipelines examples

Use a dedicated schema-enabled lakehouse on a compatible runtime, Azure CLI
sign-in and Fabric IDs in the root `.env`. With explicit authorization:

```powershell
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --help
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --allow-writes --dry-run
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --allow-writes
.\.venv\Scripts\python.exe examples\spark_declarative_pipelines.py --allow-writes --livy-client custom
```

The runner copies the [companion project](../examples/sdp_pipeline/README.md) to
a local temporary directory and UUID-prefixes its three `dbo` datasets and
OneLake storage. It refuses existing resources, verifies two exact two-row tables
and the Python aggregate `(2, 5)`, then closes the workload session before deleting
only those resources. Unconfirmed close prevents checkpoint removal; cleanup
errors propagate. `--help`/import are inert. **Dry-run is remote and billable.**

SDP uses `allow_pipelines=True`, not `allow_streaming`, requires dedicated sessions
and cannot reattach or use HC. The direct installed `spark-pipelines` CLI and
borrowed-session API are documented in the companion README. Direct CLI commands
have no example authorization guard and retain fixed-name outputs; use a
disposable lakehouse and edit names first. The new examples have offline
contracts only, **not live qualification**. They do not test Kafka ingestion.

### Run the finite-trigger streaming examples

Use the installed wheel pair, Azure CLI authentication and Fabric IDs in the
root `.env`, with a lakehouse on a streaming-capable Fabric runtime. These examples
consume capacity and require `--allow-writes`; copying them or running `--help`
does not authorize a live run. Obtain approval before an agent runs them.

```powershell
# Run both scenarios using the default SDK backend:
.\.venv\Scripts\python.exe examples\structured_streaming.py --allow-writes
# Or select one scenario:
.\.venv\Scripts\python.exe examples\structured_streaming.py --allow-writes --scenario table
.\.venv\Scripts\python.exe examples\structured_streaming.py --allow-writes --scenario files
# Explicit custom-client fallback, as a separate run:
.\.venv\Scripts\python.exe examples\structured_streaming.py --allow-writes --livy-client custom
```

The **table** scenario creates a two-row Delta source, copies it with
`availableNow=True`, appends one new row, then restarts the same query with its
checkpoint. It verifies all three rows without duplicates, the stable query ID
and a new run ID. The **files** scenario generates Parquet files, reads them as a
stream with an explicit schema, writes JSON with its own checkpoint and verifies
the exact output rows. Neither scenario requires Python UDFs or `foreachBatch`.

All names are UUID-generated and printed before work starts; existing-name
collisions are refused. A separate owned Livy session checks resource absence
and performs narrowly scoped table/folder cleanup using `notebookutils.fs`.
Both sessions disable warm reuse; the workload session enables streaming and
disables HC. Every wait is limited to 600 seconds; a timeout explicitly stops the
query and raises rather than reporting success. Starts and failed writes are
never replayed automatically.

The workload session must close successfully before cleanup removes generated
tables and the exact generated folder, including its checkpoints. If closure is
unconfirmed, cleanup is not attempted: inspect the reported session and printed
resource names in Fabric before removing anything manually. Cleanup failures
propagate, preserving any workload exception as context. Success is printed only
after resource removal is verified and both sessions close. Checkpoints are
removed here because these are disposable examples, not production restart state.
These new examples have local offline tests; the historical live results above
do not qualify them.

### Validate materialized lake views with generated data

Fabric materialized lake views (FMLV) use native SQL, independently of the
streaming opt-in; notebook `@fmlv` definitions are not supported. Use a dedicated
**schema-enabled** lakehouse with an MLV-capable Fabric runtime,
the installed wheel pair, Azure CLI authentication, and Fabric IDs in the root
`.env`. This example consumes Fabric capacity and creates a five-row Delta source
and a materialized lake view under UUID-named `dbo` objects. It never uses an
existing business table.

```powershell
.\.venv\Scripts\python.exe examples\materialized_lake_views_validation.py --allow-writes
# Explicit custom-client fallback, as a separate validation run:
.\.venv\Scripts\python.exe examples\materialized_lake_views_validation.py --allow-writes --livy-client custom
```

The default backend is SDK. Importing the module, requesting `--help`, or omitting
`--allow-writes` does not start a session. The example verifies exact aggregate
rows before and after each refresh, prints the generated object names and view
definition, and uses a fresh owned session for cleanup even after a workload
failure. Existing-name collisions are refused before any mutation. Both sessions
disable warm reuse. Success is printed only after generated-object removal and
session closure; cleanup failures propagate, retaining any original exception
as context. Use the printed exact names for follow-up if cleanup fails.

### Other example behavior

The two customer-summary modules create their session on import, but execute the
query only through `main()`. If imported without calling `main()`, close
`module.spark` explicitly. Their `main()` is intended to run once. Other examples
create sessions inside their entry points. No demo executable is installed.

The current classic read examples (`pyspark_multiple.py`, `batch_analytics.py`,
and both customer-summary scripts) explicitly enable `livy_session_reuse=True`.
They can leave healthy Spark sessions running after clean exit. Change that
constructor argument to `False` for per-run cleanup; the library default remains
`False`. Both HC examples explicitly disable classic reuse.
