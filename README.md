# Fabric Spark Livy Connect

A preview Python connector for **Spark SQL, Fabric materialized lake views (FMLV),
batch DataFrames, finite-trigger streaming and Spark Declarative Pipelines (SDP)
on Microsoft Fabric**. Streaming and SDP are separate opt-ins.
Spark processing runs in Fabric and consumes capacity.

Use PySpark for analytics, remote reads/writes and typed results. No local Java,
Spark installation, hosted gateway or remote adapter deployment is required.

> **Personal community project - not an official Microsoft release.** I created this
> connector to give Spark developers a Spark Connect-like experience when working
> with Microsoft Fabric Spark from their own machines. This connector is not
> supported by Microsoft.
>
> Community members are welcome to fork this repository, extend its capabilities,
> submit pull requests, or report issues. I will do my best to review contributions
> and address reported issues in future releases. Support is provided on a best-effort
> basis, without guaranteed response times or release commitments.

For a visual overview, [view the presentation PDF](presentations/fabric-spark-livy-connect/Fabric-Spark-Livy-Connect.pdf)
directly on GitHub, [download PowerPoint](presentations/fabric-spark-livy-connect/Fabric-Spark-Livy-Connect.pptx),
or explore the [presentation guide and browser slides](presentations/fabric-spark-livy-connect/README.md).

**You do not need to clone or download this repository to use the connector.**
Download the two wheels below and use them in your own project. The SDK remains
separate; the connector uses it by default (`livy_client="sdk"`).

## What you need

- Python **3.13 recommended**.
  See [supported Python versions](docs/installation.md#install) for other use cases.
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli) if using the
  CLI sign-in shown below; other authentication methods are also supported.
- Access to a Fabric workspace and lakehouse with active Spark capacity,
  tenant-admin-enabled Livy, and **Fabric Runtime 2.0 (Spark 4.1)**.
- Permission to use the target data; writes also require modification permissions.

**Preview:** not full Spark Connect parity; see [APIs and limits](docs/api-guide.md).
[SDP examples](examples/sdp_pipeline/README.md) require authorization and dedicated sessions.
[Experimental Kafka SQL](docs/api-guide.md#fabric-streaming-tables-opt-in) remains Livy-blocked.
This handoff adds **no live Fabric qualification**.

## Get started

These commands use Windows PowerShell. Run them in your own application folder.

### 1. Download both wheels and verify them

Open [dist](dist/) and use **Download raw file** for each file:

| File | Download |
| --- | --- |
| Fabric Livy SDK | [SDK wheel](dist/microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl) |
| Connector | [Connector wheel](dist/fabric_spark_livy_connect-1.0.1.dev8-py3-none-any.whl) |
| Checksums | [SHA256SUMS](dist/SHA256SUMS) |

Keep the files together and use the same approved handoff for both wheels.
Compare the following hashes with the trusted checksum file before installing:

```powershell
Get-FileHash .\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl -Algorithm SHA256
Get-FileHash .\fabric_spark_livy_connect-1.0.1.dev8-py3-none-any.whl -Algorithm SHA256
```

### 2. Create an environment and install SDK first

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install .\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install .\fabric_spark_livy_connect-1.0.1.dev8-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip check
```

Pip installs the other dependencies automatically; internet/package-index access
is needed. Do not separately install `pyspark` in this environment. Installing
only the connector does **not** install the SDK.

### 3. Sign in

This quick start uses Azure CLI. Sign in with an account that has access to your
Fabric workspace:

```powershell
az login
```

Azure CLI is one option. The connector also supports interactive browser sign-in,
client secrets, client certificates, and supplied access tokens. See
[authentication methods](docs/installation.md#authentication) for required settings.

### 4. Provide your Fabric IDs

Choose either example below and save it as `app.py` in your application folder.
Replace the workspace and lakehouse IDs with the values from your Fabric
lakehouse's browser URL. Each example runs independently.

**Example 1: DataFrame API**

```python
from fabric.spark.livy.connect import FabricSparkSession

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
) as spark:
    spark.range(1, 4).show()
```

**Example 2: Spark SQL**

```python
from fabric.spark.livy.connect import FabricSparkSession

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
) as spark:
    spark.sql("SELECT 1 AS example_value").show()
```

For FMLV, streaming and SDP samples, see [examples](docs/examples.md).

For a specific published Fabric Environment, also pass `environment_id="<environment-id>"`.
You can keep IDs in your own configuration instead; see the
[configuration-file example](docs/installation.md#quick-start). Never put tokens
or secrets in source code.

### 5. Run your application

```powershell
.\.venv\Scripts\python.exe app.py
```

The DataFrame example displays `1`, `2`, and `3`; the Spark SQL example displays
`example_value = 1`. Neither needs existing tables. Each `with` block closes the
owned session when finished.

Replace the sample with your own query or DataFrame operations. For example,
inside the same `with` block, use `spark.sql("SELECT * FROM dbo.orders LIMIT 5").show()`
with a table you can access.

## Agentic workflow

[Instructions](AGENTS.md), [skill](.github/skills/setup-fabric-spark-client/SKILL.md),
[guide](docs/agent-setup.md).

> Set up a new client application using
> https://github.com/arshadali-dev/fabric-spark-livy-connect.
> Read its AGENTS.md and follow the setup-fabric-spark-client skill. Preserve
> existing files, guide me through authentication, and obtain approval before
> running a billable Fabric test.

Append neither, either, or both:

**Optional #1 - create `.env`:**

```dotenv
FABRIC_WORKSPACE_ID=<workspace-id>
FABRIC_LAKEHOUSE_ID=<lakehouse-id>
FABRIC_ENVIRONMENT_ID=<environment-id>
```

Environment ID: optional; blank uses default.

**Optional #2:** Copy public examples locally.

## More information

| Need | Guide |
| --- | --- |
| Installation options, authentication, SDK updates/fallback, configuration and limits | [Installation and configuration](docs/installation.md) |
| Supported FMLV SQL, streaming, catalog, DataFrame and write APIs | [API guide](docs/api-guide.md) |
| Cache/checkpoints, Python/pandas UDFs, stateless ML and file readers | [Advanced workloads](docs/advanced-usage.md) |
| High concurrency and optional warm-session reuse | [Session modes](docs/sessions.md) |
| Runnable examples and their prerequisites | [Examples](docs/examples.md) |
| Cleanup, errors, logging and VS Code debugging | [Troubleshooting](docs/troubleshooting.md) |
| Compatibility evidence, contributor setup and live-test instructions | [Development and validation](docs/development.md) |

For help, see [support](SUPPORT.md), [security reporting](SECURITY.md), and
[contributing](CONTRIBUTING.md). The detailed installation guide records the
[preview handoff and publication status](docs/installation.md#install).

## License

Released under the [MIT License](LICENSE).
