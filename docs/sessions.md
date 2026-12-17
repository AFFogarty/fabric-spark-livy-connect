# High concurrency and session reuse

[Back to the quick start](../README.md)

## Optional High Concurrency

Use `high_concurrency=True` to acquire an isolated execution context (REPL)
instead of a classic Livy session. Fabric can pack compatible clients onto shared
Spark compute. Existing supported DataFrame/SQL code and result limits are unchanged:

```python
from fabric.spark.livy.connect import FabricSparkSession

with FabricSparkSession(
    workspace_id="<workspace-id>",
    lakehouse_id="<lakehouse-id>",
    authentication="azure-cli",
    high_concurrency=True,
    session_tag="sales-analytics",
    livy_session_reuse=False,
) as spark:
    spark.range(10).show()
```

- `session_tag` is optional. Matching tags request packing, not guaranteed
  affinity, deduplication, or an authorization boundary. Supplied tags must be
  nonblank strings of at most 256 UTF-8 bytes (an adapter safety bound), and are
  valid only with HC enabled. Raw tags are not included in lifecycle logs.
- Each client owns a new HC allocation and REPL. Parallel execution is across
  clients; actions within one client remain serialized. Shared storage and
  compute capacity are not isolated, even though REPL variables are. Unlike
  classic reuse, acquiring another HC client does not resume the previous REPL's
  variables or SQL settings.
- Fabric controls packing eligibility and capacity. The current Livy contract
  describes up to five REPLs per underlying session; incompatible settings,
  full sessions, or simultaneous cold acquisitions can create additional compute.
- `environment_id` is passed during acquisition. Existing authentication options,
  `session_timeout`, `execution_timeout`, `request_timeout`, and `poll_interval`
  still apply.
- HC does not use the classic cross-process session cache. Leave
  `livy_session_reuse=False` (the default); explicitly combining HC and classic
  reuse is rejected rather than silently ignored.
- HC cannot run Structured Streaming. Combining `high_concurrency=True` with
  `allow_streaming=True` is rejected locally before acquisition. Use a dedicated
  classic session for the [finite-trigger streaming subset](api-guide.md#structured-streaming-phase-1-opt-in).
- Always close the client. Cleanup attempts cancellation of a known unfinished
  statement and requests deletion of only its HC allocation, never the underlying
  shared Spark session. Cleanup failures are explicit; Fabric controls completion
  and shared-compute lifetime. Abrupt termination can leave an allocation active.
  Transient failures of the owned-allocation DELETE may retry within the cleanup
  deadline; acquisition and statement POSTs never do. See
  [cleanup and troubleshooting](troubleshooting.md#session-cleanup-and-troubleshooting) for how
  simultaneous operation and cleanup failures are reported.
- Acquisition and statement POSTs are not retried. An expired context, lost
  acknowledgement, or uncertain write requires explicit application handling;
  no automatic REPL replacement, classic fallback, or rollback is promised.

See [Fabric's HC contract](https://learn.microsoft.com/en-us/fabric/data-engineering/high-concurrency-livy)
and [sharing requirements](https://learn.microsoft.com/en-us/fabric/data-engineering/high-concurrency-overview).
HC is a compute-sharing feature, not incremental Arrow transport.

### Run the HC validation example

[high_concurrency.py](../examples/high_concurrency.py) uses generated ranges only;
it does not require existing tables or write data, but it **consumes Fabric
capacity**. Use the installed project environment and an authorized Azure CLI
login. Set `FABRIC_WORKSPACE_ID` and `FABRIC_LAKEHOUSE_ID` in the root `.env`;
optionally set `FABRIC_ENVIRONMENT_ID`. Then run from the repository root:

```powershell
.\.venv\Scripts\python.exe examples\high_concurrency.py
```

The example loads the root `.env` regardless of the launch directory, preserving
existing environment values. It explicitly passes `livy_session_reuse=False`;
session reuse is configured only through the constructor.

It creates two clients with the same generated tag, warms the first before the
second, and submits concurrent client calls that validate distinct expected row
values. It then closes client A and verifies client B can still execute. Both
clients are closed on success or failure; query, result, and cleanup failures
propagate rather than printing success.

A successful run ends with `HC checks passed; both clients closed.` This checks
client operation and cleanup independence, **not guaranteed compute packing,
REPL-state isolation, or measured server-side execution overlap**. Tiny workloads
can finish too quickly to demonstrate overlap.

To inspect actual packing, set `ADAPTER_LOGGING=true` before running and compare
the `livy_hc_ready` events in the [adapter logs](troubleshooting.md#optional-adapter-logging):
different `hc_session_id` and `repl_id` values with the same `livy_session_id`
indicate packed contexts. Different underlying IDs can be valid because packing
is best-effort. Logs also contain generated workload text; treat them as sensitive.
Fabric monitoring provides another view of shared compute.

### Run the extended HC example

[high_concurrency_extended.py](../examples/high_concurrency_extended.py) adds success
and deliberate-failure coverage using **three clients and generated data only**.
It uses the same Azure CLI login and root `.env` target/optional Environment as
the basic example. It consumes Fabric capacity but does not write business data.

```powershell
.\.venv\Scripts\python.exe examples\high_concurrency_extended.py
# Shorter smoke check:
.\.venv\Scripts\python.exe examples\high_concurrency_extended.py --rounds 1 --rows 10
# Optional managed helper-process mode:
.\.venv\Scripts\python.exe examples\high_concurrency_extended.py --debugger-safe
```

Defaults are three rounds and ten range rows per client. `--rounds` accepts 1-10
and `--rows` accepts 1-1,000; these bound the example workload, not the adapter's
result limits. Each client explicitly enables HC and disables classic reuse.

The example checks:

1. Sequential warm-up of three clients with the same generated packing tag.
2. Repeated concurrent rounds with exact ordered rows, schema, SQL aggregates,
   Arrow, pandas, and client-specific small local inputs.
3. A deliberately invalid-column query on client A. Only controlled
   `UNRESOLVED_COLUMN.WITH_SUGGESTION` / `WITHOUT_SUGGESTION` diagnostics or the
   exact legacy generic failure count as success, including their expected
   Spark Connect wrappers. Transport, authentication, timeout, unknown-outcome,
   unrelated analysis errors, and unexpected wrappers still fail the run.
4. Clients B and C remain usable after A's failed query and after A closes.
5. Client C remains usable after healthy client B closes early.
6. Cleanup of all entered clients through `ExitStack`, with success printed only
   after cleanup completes. Concurrent failures are reported together with
   client labels, including local conversion failures, not hidden behind the
   first failed future. Worker interruptions are preserved in a
   `BaseExceptionGroup`; ordinary failures use `ExceptionGroup`.

The script does **not** automatically retry failed workloads or deliberately
break network connections. It does not prove physical packing, measured remote
execution overlap, general REPL-state isolation, or terminal server-side resource
release. Inspect HC lifecycle IDs and Fabric monitoring when diagnosing those
behaviors.

The December 11 repeat passed this example with SDK and custom backends in
normal and helper modes. Separate post-run checks confirmed release of the
15 exact example-owned HC allocations. That external observation does not add
terminal-state polling to the example itself. See
[current validation](development.md#current-validation).

## Optional Livy session reuse

For classic mode, pass `livy_session_reuse=True` when constructing
`FabricSparkSession`. There is no environment-variable fallback.
By default (`False`), close deletes the owned Livy session.
With reuse enabled, a successful, healthy session is retained for later processes.

```python
with FabricSparkSession(
    workspace_id=WORKSPACE,
    lakehouse_id=LAKEHOUSE,
    authentication="azure-cli",
    livy_session_reuse=True,
) as spark:
    spark.range(10).show()
```

Use the same explicit option in subsequent clients that should reuse the context.

**Every script must close its session.** Use a context manager or `stop()` in
`finally`. Reaching process exit without closing does not publish its session for
reuse, even after successful queries. Different script filenames do not matter.

- Reuse applies only to library-created sessions, not arbitrary notebook/ODBC
  sessions. It matches identity/application/scopes, workspace/lakehouse,
  Environment, and default schema; identity changes during a client lifetime fail.
- An exclusive lease lets one matching client use the session at a time. Another
  waits until close or its deadline; close the first before opening another
  matching session in the same program.
- The adapter checks remote state. Busy/starting sessions are awaited; expired
  or missing sessions are replaced. Authentication/network errors and unknown
  states do not silently create replacements.
- Metadata is removed during use and republished only after healthy closure.
  Failed/uncertain operations are not cached. Forced termination can leave remote
  work without a reusable local record; reuse is not operation recovery.

Reuse does not retain a failed or uncertain Livy context: close attempts to delete
that owned session instead. This applies even when `livy_session_reuse=True`;
the setting is not a request to keep failed work alive. See
[cleanup and troubleshooting](troubleshooting.md#session-cleanup-and-troubleshooting).

Starting a streaming query also makes the session ineligible for warm retention,
even after the query terminates and even with `livy_session_reuse=True`. Healthy,
idle close stops owned active queries and deletes the session; an unhealthy or
uncertain session is deleted directly. Checkpoint files remain in remote storage.
After a clean stop, a new dedicated client can start a compatible query using the
same checkpoint; it cannot reattach to an old running query or recover its handle.
See [streaming lifetime and limits](api-guide.md#lifetime-cost-and-limits).

Windows metadata lives under `%LOCALAPPDATA%\fabric-spark-livy-connect\sessions`;
elsewhere it uses `$XDG_CACHE_HOME/fabric-spark-livy-connect/sessions` or
`~/.cache/fabric-spark-livy-connect/sessions`. It stores only a version and session ID,
not credentials or results. Do not remove lease files while clients are running.

Remote Spark state persists and may consume capacity. Fabric controls expiry;
the adapter does not send keepalive heartbeats. Stop retained sessions in Fabric
monitoring when finished. Turning reuse off affects new clients, not sessions
retained earlier. With logging enabled, compare `livy_session_reused`,
`livy_session_retained`, and `livy_session_expired` events and their remote IDs.
