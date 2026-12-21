# Installation and configuration

[Back to the quick start](../README.md)

For a wheel-only introduction with independent DataFrame and Spark SQL examples,
see the [quick start](../README.md#4-provide-your-fabric-ids). The
[qualification record](development.md#current-validation) distinguishes tested
configurations from declared support and remaining release gates.

## Install

Requirements:

- The owner-approved Microsoft Fabric Livy SDK, now the default backend.
  Both wheels are provided in [dist](../dist); install the SDK wheel first as
  shown below. See [SDK installation and migration](#fabric-livy-sdk-default).
  It is not downloaded automatically from a public index. Explicit
  `livy_client="custom"` remains available without the SDK.
- Pinned `pyspark-client==4.1.1`, installed automatically with this package.
- Local Python 3.11+ for non-UDF use; Python execution must match the remote
  Python 3.13 major/minor. See [tested configurations](development.md#current-validation).
- A Fabric workspace/lakehouse with active Spark capacity and Livy enabled by
  the tenant administrator, configured for Fabric Runtime 2.0 (Spark 4.1,
  Python 3.13), directly or through an existing published Fabric Environment.
- An authorized identity, network access to Fabric/Microsoft Entra ID, and
  permission to open a local loopback listener. Writes also require destination
  modification permissions.

**The supported default installation is the two-wheel procedure below.**
Installing only the connector, whether from PyPI or a wheel, does not install
the SDK. `pip check` can pass in that state because the SDK is an optional
dependency for custom-only users; creating a default SDK session will fail.
Do not install `.[sdk]` or the published `[sdk]` extra until the approved SDK
wheel is installed locally. Do not substitute an unverified public-index package.

Version `1.0.1.dev9` is a development preview. Installing the exact wheel file shown
below does not require `--pre`. The documented preview scope and limitations still apply.

Download both wheels from the intended release's [dist](../dist) directory using
**Download raw file** for each:

| Package | Download |
| --- | --- |
| Connector | [prebuilt 1.0.1.dev9 wheel](../dist/fabric_spark_livy_connect-1.0.1.dev9-py3-none-any.whl) |
| Microsoft Fabric Livy SDK | [SDK 0.1.0.dev2 wheel](../dist/microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl) |
| SHA-256 checksums | [SHA256SUMS](../dist/SHA256SUMS) |

Keep both wheels together. From the directory containing the downloaded files,
compare their hashes against the checksums from your trusted repository/handoff,
then create a dedicated environment and install the SDK first:

```powershell
Get-FileHash .\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl -Algorithm SHA256
Get-FileHash .\fabric_spark_livy_connect-1.0.1.dev9-py3-none-any.whl -Algorithm SHA256
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install .\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install .\fabric_spark_livy_connect-1.0.1.dev9-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip check
```

For a repository checkout, the same files are under `.\dist\`. These are two
separate distributions, not vendored code. Other dependencies are downloaded
automatically from your configured package index; the two-wheel handoff is not
a complete offline dependency bundle.

To install from a repository checkout, run this from its root in your environment:

```powershell
.\.venv\Scripts\python.exe -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install .
```

The connector wheel contains this connector, not the SDK or other dependencies.
After installing the SDK wheel separately, pip downloads the remaining
required dependencies during installation. The wheel has the same preview
scope and Fabric/runtime prerequisites as installation from source.

The connector wheel is a development handoff (`1.0.1.dev9`), not an official Microsoft
release or a new PyPI publication. Use the wheel pair and checksums from the same
handoff. A future published connector release must use a new version for changed bytes.

The public distribution home is
[fabric-spark-livy-connect](https://github.com/arshadali-dev/fabric-spark-livy-connect).
It is a reviewed snapshot destination, separate from private development history.
The repository preview provides the wheel pair and checksums in `dist`;
this is not a PyPI publication or an official Microsoft release. Before any
future promotion, verify anonymous access to the exact wheel pair, checksums
and support routes; local preparation alone does not establish publication.

Dependencies are installed automatically, including `pyspark-client==4.1.1`.
Use a dedicated environment: `pyspark` and `databricks-connect` conflict with
this client's namespace, and a regular `fabric` package can shadow the implicit
`fabric.spark.livy.connect` namespace. The installed client requires pandas >= 2.2
and PyArrow >= 15 for its pandas/Arrow paths.

## Quick start

Create a `.env` file in your application directory with the settings below.
If you cloned the repository, you can copy the provided template:

```powershell
Copy-Item .env.example .env
```

Set your workspace and lakehouse IDs. `FABRIC_ENVIRONMENT_ID` is optional;
leave it blank to use the target's default environment.

```dotenv
FABRIC_WORKSPACE_ID=<workspace-id>
FABRIC_LAKEHOUSE_ID=<lakehouse-id>
FABRIC_ENVIRONMENT_ID=<environment-id>
ADAPTER_LOGGING=false
```

For Azure CLI authentication, run `az login` first. Save and run this minimal
application from the directory containing your `.env` file:

```python
import os

from dotenv import load_dotenv
from fabric.spark.livy.connect import FabricSparkSession

load_dotenv(".env")

with FabricSparkSession(
    workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
    lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
    environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
    authentication="azure-cli",
) as spark:
    spark.range(1, 4).show()
```

With a repository checkout, you can also run the table-independent example:

```powershell
.\.venv\Scripts\python.exe examples\pyspark_multiple.py
```

Use the constructor, not a Fabric-specific `.builder` API. Always use a context
manager or call `spark.stop()` in `finally`; cleanup failures are surfaced.
Successful construction registers the session using the pinned Spark Connect
builder's active/default-session rules: thread-local active and process-wide
default slots are populated only when empty. An existing session is not replaced,
and stopping a session clears only its own registrations. This allows standard
`SparkSession.getActiveSession()` / `SparkSession.active()` lookup; registration
alone does not enable Python execution. With the default `allow_python_udfs=False`,
default `F.udf(...)` construction reports that Python UDFs are unsupported rather
than a missing-session/configuration error. Explicitly typed, non-Arrow UDF objects
can be constructed but remain rejected on execution unless the session opts in.
The library does not load `.env` itself. Repository examples load the root file
regardless of their launch directory; existing environment values take precedence.
Keep secrets and tokens out of `.env`, source code, arguments, and logs.

## Authentication

Select a method and pass credentials **explicitly to the constructor**.
Authentication settings are never read from `.env` or process environment
variables, and there is no fallback to another provider.

| `authentication` | Constructor details | Token lifecycle |
| --- | --- | --- |
| `azure-cli` | Existing `az login`; optional `tenant_id` | Azure Identity acquisition and refresh |
| `interactive` | `tenant_id`, `client_id` for an approved public-client app | Browser sign-in and managed refresh |
| `client-secret` | `tenant_id`, `client_id`, `client_secret` value (not secret ID) | Managed client-credential acquisition and refresh |
| `client-certificate` | `tenant_id`, `client_id`, `certificate_path`; optional `certificate_password`, `send_certificate_chain` | Managed certificate acquisition and refresh |
| `access-token` | Raw `access_token`, without an authorization scheme prefix | Caller-managed; no automatic renewal or required expiry metadata |

Retrieve sensitive values from an approved secret manager or secure prompt at
runtime. Credentials do not grant permissions: the identity/app registration must
already be authorized for the Fabric target. Tenant/client IDs must be UUIDs;
incompatible options fail locally.

- Method names are case-insensitive and accept underscores in place of hyphens.
  Aliases: `BROWSER_BASED`, `CLIENT_CREDENTIAL`, `CLIENT_SECRET_CREDENTIAL`,
  `CLIENT_CERTIFICATE_CREDENTIAL`, and `AUTH_ACCESS_TOKEN`. `FILE_TOKEN` and
  managed identity are not implemented.
- Managed tokens are cached only in memory and renewed within 120 seconds of
  expiry. CLI/application credentials request the Fabric `.default` scope;
  interactive authentication requires an approved public-client registration.
- Certificates must be PEM or PKCS12/PFX with an **RSA private key**, not only a
  public `.cer`. Register the public certificate with Entra; protect the local
  private-key file. Use a password only for encrypted files, and enable
  `send_certificate_chain` only when subject-name/issuer authentication is
  configured. Prefer absolute paths; relative paths use the working directory.
- Supplied tokens are trimmed; empty, non-ASCII, embedded-whitespace, or >32 KB
  values are rejected. Fabric determines validity; after expiry/rejection,
  obtain another token and create a new session. Opaque tokens require reuse
  disabled because reuse needs tenant/object identity claims.

Live CLI and supplied-token flows have been checked. Browser and service-principal
flows still need live certification with suitable registrations and permissions.

## Configuration

Pass target settings and execution options directly to `FabricSparkSession`.
Authentication options are listed [above](#authentication); limits and timeouts
are listed [below](#limits-and-safety).

- `livy_client="sdk"`: use the approved Microsoft Fabric Livy SDK (the default,
  including when this argument is omitted). Select `livy_client="custom"` only
  for the retained REST fallback; see
  [SDK installation and migration](#fabric-livy-sdk-default).
- `workspace_id`, `lakehouse_id`: required UUIDs from the lakehouse URL. The
  endpoint is the public Fabric API, not the portal hostname.
- `default_schema`: optional remote default namespace.
- `environment_id`: optional existing Fabric Environment UUID; missing/blank
  example configuration omits it. This selects an Environment when creating a
  classic session or acquiring HC; it does not modify a running session.
  With classic reuse, stop the retained classic session
  after publishing changes to the same Environment to force fresh creation.
  Releasing an HC allocation does not force shared compute to restart.
- Limits/timeouts: positive constructor values listed [below](#limits-and-safety);
  see [how to override result limits and the execution timeout](#adjusting-result-limits-and-execution-timeout).
- `high_concurrency=False`, `session_tag=None`: opt into isolated REPLs on
  Fabric-managed shared compute; see [high concurrency](sessions.md#optional-high-concurrency).
- `sql_passthrough=False`: opt into eager forwarding of otherwise unsupported SQL
  with `sql_passthrough=True`. Local denied-family checks and result bounds still
  apply; even a forwarded read is treated as possibly mutating. Remote failures
  require closing the client, not replaying the statement. See
  [SQL pass-through](api-guide.md#dataframe-api-equivalent).
- `allow_streaming=False`: opt into finite-trigger Structured Streaming with
  `allow_streaming=True` on a dedicated, non-HC session. Every query requires
  `availableNow` or `once` and an explicit writer `checkpointLocation`; the batch
  `checkpoint_storage_root` setting does not supply it. `foreachBatch` also needs
  `allow_python_udfs=True` and compatible remote Python dependencies. See
  [Structured Streaming](api-guide.md#structured-streaming-phase-1-opt-in).
  These feature switches are constructor-only Booleans, not environment flags;
  SQL pass-through does not enable streaming or Python execution.
- Fabric materialized lake view SQL (FMLV) needs a schema-enabled lakehouse,
  permissions and a capable Fabric runtime, not another constructor opt-in.
  Native refresh is independent of streaming. See the
  [FMLV SQL contract](api-guide.md#fabric-materialized-lake-views);
  notebook `@fmlv` definitions and refresh scheduling are not connector APIs.
- Reuse is constructor-only: pass `livy_session_reuse=True` for classic mode;
  it defaults to `False`. The `LIVY_SESSION_REUSE` environment variable is not
  read. Use a Boolean, not `"true"`, `1`, or `None`. HC mode and its optional
  tag are also constructor settings, not environment flags.
- Logging and debugger isolation are opt-in. Their environment flags are
  read at session creation; only case-insensitive `true`, ignoring surrounding
  whitespace, enables them. Other/missing values disable them. Explicit
  `debugger_safe` overrides its environment flag.

### Fabric Livy SDK (default)

The connector supports the owner-approved
[Microsoft Fabric Livy SDK](https://github.com/microsoft/fabric-livy-sdk)
as the default REST service implementation. Omitting `livy_client` selects SDK
mode in both in-process and debugger-safe worker sessions. The custom client
is retained only as an explicit fallback; SDK mode never silently falls back.
Both modes retain the same Spark Connect translation, generated PySpark code,
bounded Arrow-over-JSON results, detailed remote errors, ownership, and
no-replay protections. Native SDK Arrow support is not required.

This handoff qualifies SDK `0.1.0.dev2` as an engineering candidate; it does not
automatically track or certify newer upstream releases. The
[SDK wheel in dist](../dist/microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl)
is built from the owner-approved source used for this integration; its MIT license
is included in the wheel. Do not resolve a similarly named package from a public index.
The source-qualified candidate for this integration is commit
`949236fd96750f7229e6aa6c485995ce9dbe71cb`. Different engineering builds may share
the same version, so retain the commit, wheel hash, and resolved dependencies.
SHA-256 checksums for both wheels are listed in [SHA256SUMS](../dist/SHA256SUMS).
Use the [two-wheel installation instructions](#install) above for a manual
handoff. For installation from source, install that same SDK wheel first,
then the connector's optional extra:

```powershell
Get-FileHash .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl -Algorithm SHA256
# Compare the hash with the trusted handoff before installing.
.\.venv\Scripts\python.exe -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install ".[sdk]"
.\.venv\Scripts\python.exe -m pip check
```

The optional packaging extra pins the SDK version; its wheel declares HTTPX
and HTTPcore dependencies. It remains an extra because the approved candidate
is owner-supplied, and explicit custom mode must remain installable without it.
SDK source is not copied into the connector. Default SDK mode requires the SDK
to be installed and fails explicitly if it is missing; it does not switch to
custom mode. In an approved source checkout the owner can also build/install
the pinned SDK commit before installing the extra.

The existing connector `LivyClient` remains the execution/ownership coordinator.
`SdkLivyService` routes API operations through Microsoft's SDK instead of the
custom Requests transport; it does not replace Spark translation or result
validation. This backend choice is separate from classic versus HC session mode.

```python
with FabricSparkSession(
    workspace_id=workspace_id,
    lakehouse_id=lakehouse_id,
    authentication="azure-cli",
    # livy_client="sdk",  # Default; no selection is needed.
    # debugger_safe=True,  # Also supported in the isolated worker.
) as spark:
    assert spark.range(3).count() == 3
```

Classic sessions, optional warm reuse, and HC all support this selection.
Warm-session caches are partitioned by implementation; the existing custom
cache remains unchanged. SDK mode uses explicit Fabric API version `2023-12-01`,
the existing credential scopes and `pyspark` interpreter, and the connector's
calculated transport response allowance. Per-request SDK facades share one HTTP
transport but receive the remaining absolute operation budget. SDK retries are
disabled: the connector retains bounded safe-read/cleanup-DELETE retries and
never retries POST. Polling still inspects raw statement output so controlled
errors and recoverable analysis conditions are not lost through SDK `wait()`.
SDK JSON validation additionally requires JSON content types and rejects compressed
or nonstandard JSON responses, including malformed cancellation acknowledgements.
These failures are explicit, not treated as successful execution or cleanup.

For fallback, close/reconcile the SDK session and construct a **new** session
with `livy_client="custom"`. Never replay an uncertain write or statement with
the other implementation: the first operation may already have executed.
The pre-migration tag `baseline/pre-livy-sdk-2026-12-07` preserves the old source;
retain its wheel and dependency versions for deployment rollback.

For an SDK update, obtain a uniquely identified approved artifact, update the
extra's pin if needed, and run the complete offline suite with the SDK installed:

```powershell
.\.venv\Scripts\python.exe -c "import microsoft.fabric.livy"
.\.venv\Scripts\python.exe -m pytest tests -q
.\.venv\Scripts\python.exe -m ruff check src tests
.\.venv\Scripts\python.exe -m mypy src\fabric\spark\livy\connect
```

The real-SDK contract tests skip only when the optional dependency is absent.
The shared SDK validation workflow verifies the exact approved wheel already in
`dist`; no private SDK clone or token is needed. Ordinary CI, the manual rehearsal,
and publication use this gate, with separate SDK-free custom jobs. SDK tests
are required on the installed-SDK matrix rather than silently skipped. Verify
passing hosted results for the exact release revision before publication.
Before deploying an SDK update, also run the opt-in live suites on
an authorized disposable target with `FABRIC_CONNECT_LIVE_LIVY_CLIENT=sdk`.
Live gates must still be enabled individually. Hosted tests and offline
conformance do not certify every deployment or authentication method.

## Limits and safety

Three independent feature gates default to `False`: `allow_streaming` for
finite-trigger Structured Streaming, `allow_pipelines` for driver-side SDP and
`allow_fabric_streaming_tables` for experimental normal-mode Kafka SQL.
No gate enables another or bypasses strict SQL validation. SDP requires a
schema-enabled lakehouse, a compatible Spark 4.1 driver and a dedicated session;
HC and reattachment are rejected before acquisition. A minimum 16,384-byte
`max_result_bytes` is required for bounded pipeline controls.

Installing the current handoff also provides the `spark-pipelines` console command; no local JVM,
Spark server or extra SDK version is needed. Its `init` is local, but `dry-run`
and `run` are remote/billable. SQL-only SDP does not require Python UDF opt-in;
trusted Python payloads retain the separately documented runtime/cloudpickle
compatibility checks. Keep `pipeline_error_detail="sanitized"` by default:
`"full"` may expose data, paths and logs and is for trusted development only.
See [SDP prerequisites and limits](api-guide.md#spark-declarative-pipelines-opt-in).
Kafka connection resolution from Livy remains [service-blocked](api-guide.md#fabric-streaming-tables-opt-in).
This release adds no new maintainer live qualification.

| Constructor settings | Defaults |
| --- | --- |
| `max_display_rows`, `max_display_bytes` | 1,000 requested rows; 1,000,000 UTF-8 display bytes (`show()` requests 20 rows by default) |
| `max_result_rows`, `max_result_bytes` | 10,000 rows; 1,000,000 bytes for typed results |
| `max_local_rows`, `max_local_bytes` | 10,000 rows; 1,048,576 serialized Arrow IPC bytes for local input |
| `max_python_udf_bytes` | 262,144 bytes for aggregate serialized closures in a plan; Python execution requires separate opt-in |
| `max_remote_objects` | 128 owned remote-object identities per session |
| `max_remote_plan_bytes` | 1,048,576 bytes for retained remote-object plans |
| `session_timeout`, `execution_timeout` | 600 seconds each |
| `request_timeout`, `poll_interval` | 30 seconds; 2 seconds |

Input, typed-output, and display limits are independent. Oversized results fail
explicitly rather than returning a partial table; use `limit(...)` for an intended
subset and `truncate=False` to preserve displayed values within the byte cap.
Typed collection checks one extra row for overflow; metadata/framing also consumes
transport space. `toLocalIterator` iterates a bounded, materialized result, not an
incremental Livy cursor. Limits do not cap remote table/write size, scan/shuffle
cost, individual value size, or peak memory. Fabric execution consumes capacity.

SQL and nonlocal plan/source structure are capped at 256,000 bytes, with separate
encoding allowances for bounded local data and opt-in Python payloads;
maximum traversal depth is 64 and node
count is 4,096. At most 4,096 operation identities are tracked per local session;
response buffers have separate limits and are released by completed operations.

The bridge uses loopback and a random per-session credential, separate from the
Fabric token. Default diagnostics omit SQL, tokens, and remote error text. Avoid
enabling upstream PySpark/HTTP/Azure SDK debug logging when payloads are sensitive.

### Adjusting result limits and execution timeout

For larger typed results or longer-running operations, override the defaults when
creating a session. Replace the target IDs below and use an existing `az login`
session for Azure CLI authentication:

```python
from fabric.spark.livy.connect import FabricSparkSession

WORKSPACE = "<workspace-id>"
LAKEHOUSE = "<lakehouse-id>"

with FabricSparkSession(
    workspace_id=WORKSPACE,
    lakehouse_id=LAKEHOUSE,
    authentication="azure-cli",
    max_result_rows=100_000,
    max_result_bytes=16 * 1024 * 1024,  # 16 MiB
    execution_timeout=1800,  # 30 minutes
) as spark:
    table = spark.range(100_000).toArrow()
```

- `max_result_rows` bounds the rows returned by typed collection, including
  `collect()`, `toArrow()`, and `toPandas()`. It does not limit remote table size.
- `max_result_bytes` bounds typed-result data, serialized Arrow, and the JSON
  envelope containing base64-encoded Arrow. Encoding and schema overhead mean
  that a 16 MiB setting does not allow 16 MiB of raw table data.
- `execution_timeout` is the per-operation deadline in seconds for statement
  submission, polling, and result retrieval. It does not reset on progress or
  change the separate `session_timeout` and per-request `request_timeout`.

These are optional per-session overrides, not new defaults or Fabric/Livy service
limits. Both result limits must be satisfied; raising them does not change the
independent display or local-input limits. Use positive integers for result limits
and a positive finite timeout; zero does not mean unlimited.

Increase values gradually and validate your workload. Results are still buffered
in memory, and larger overrides do not bypass transport limits or guarantee that
every 100,000-row result fits or finishes within 30 minutes.

The 600-second execution default is an **adapter deadline**, not a fixed Livy
service limit. The adapter polls statements for completion (normally every two
seconds); it does not submit once and wait without polling. Increasing
`execution_timeout` does not increase the 30-second per-request timeout, keep a
session alive indefinitely, or guarantee that a timed-out write was rolled back.
HC uses the same bounded result path; native binary Arrow transport and
incremental result retrieval are not implemented.
