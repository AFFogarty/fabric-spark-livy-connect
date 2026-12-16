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

### Validate materialized lake views with generated data

Use a dedicated **schema-enabled** lakehouse with an MLV-capable Fabric runtime,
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
