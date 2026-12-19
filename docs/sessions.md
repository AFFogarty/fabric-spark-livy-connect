# High concurrency, session reuse and reattach

[Back to the quick start](../README.md)

## Dedicated SDP sessions

[Spark Declarative Pipelines](api-guide.md#spark-declarative-pipelines-opt-in)
requires `allow_pipelines=True` and a dedicated schema-enabled lakehouse session.
Combining pipelines with HC or `reattach != "off"` fails before acquisition:
pipeline mutations are not journaled and no detached run/handle API is provided.
The CLI owns/closes its session; `run_pipeline(spark, ...)` borrows yours and never
closes it. Runs block while bounded events are returned. Explicit SDK/custom
selection is unchanged; failed starts and uncertain writes are never replayed.

Ctrl-C requests bounded driver stop. If stop cannot be confirmed, the helper
raises an explicit error; inspect Fabric and close the owning session before
retrying or deleting checkpoints. Do not interpret an interruption or a lost
acknowledgement as rollback. Closing a session does not delete pipeline outputs.
The separate experimental Fabric Kafka streaming-table gate does not enable SDP;
its service-owned ingestion may outlive connector close.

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
warm reuse alone never enables keepalive heartbeats. Stop retained sessions in Fabric
monitoring when finished. Turning reuse off affects new clients, not sessions
retained earlier. With logging enabled, compare `livy_session_reused`,
`livy_session_retained`, and `livy_session_expired` events and their remote IDs.

## Reattach after client termination

Every option in this section is opt-in and **off by default**. With the defaults,
the connector behaves exactly as before: the Livy session is created lazily on
first use, nothing is written locally, and close deletes the session.

### All options default off

| Option | Default | What enabling it does |
| --- | --- | --- |
| `reattach="auto"`, `"require"` or `"new"` | `"off"` | Tracks the Livy session in a private local record so a later process can attach to it |
| `reattach_slot` | `"default"` | Names an independent tracked session; valid only with a tracked mode |
| `spark.detach()` | not called | Ends this client but keeps the Livy session and its state |
| `detach_on_interrupt=True` | `False` | `KeyboardInterrupt`/`SystemExit` inside a `with` block detaches instead of closing |
| `keepalive_interval` | `None` | A live client sends a no-op statement after this many idle seconds (60-1800) |
| `spark.detach(keep_alive_for=...)` | `None` | A detached keeper process sends keepalives for up to 24 hours |
| `reattach` with `high_concurrency=True` | both off | Tracks only this client's HC allocation and REPL; see [High-concurrency reattach](#high-concurrency-reattach) |

### Modes

| Mode | Behavior |
| --- | --- |
| `"off"` | Today's behavior; no tracking |
| `"auto"` | Attach when the slot holds a healthy, verified session. Create a new one only when the slot is empty, or its session is confirmed gone and the record is clean. Every other case raises `FabricReattachError` and keeps the record |
| `"require"` | Attach or raise; never creates, deletes or discards anything |
| `"new"` | Abandon the slot's previous session, then create and track a new one. The previous session is deleted only when its creation name and ownership marker both verify; otherwise it is left running and its ID is reported. A busy previous session gets up to `request_timeout` to become idle before it is left running; the replacement then has its own full `session_timeout` |

```python
from fabric.spark.livy.connect import FabricSparkSession

spark = FabricSparkSession(
    workspace_id=WORKSPACE,
    lakehouse_id=LAKEHOUSE,
    authentication="azure-cli",
    reattach="auto",
    reattach_slot="nightly-etl",
)
print(spark.reattach_info)
spark.sql("CREATE OR REPLACE TEMPORARY VIEW recent AS SELECT 1 AS id")
spark.detach()  # The Livy session and the temporary view survive.

# Later, in another process:
spark = FabricSparkSession(
    workspace_id=WORKSPACE,
    lakehouse_id=LAKEHOUSE,
    authentication="azure-cli",
    reattach="require",
    reattach_slot="nightly-etl",
)
spark.table("recent").show()
spark.stop()  # Deletes the tracked session and removes its record.
```

Tracked sessions attach or are created **eagerly** during construction, within
`session_timeout` (`"new"` budgets its abandon and creation steps separately, as
above), before the first Spark Connect request.
`spark.reattach_info` reports the mode, whether the session was attached or
created, its Livy ID, any previous ID and why it was discarded, the classified
outcome of an operation the previous client did not finish, verified restored
state (objects, functions, active and terminal streams), whether the client is
fenced, and keepalive details.

### Lifecycle

- **`stop()`/`close()`** keep their destructive semantics. The record is first
  marked as closing; it is removed only after the deletion is confirmed.
  Otherwise a non-attachable cleanup record is kept, and a later
  `reattach="new"` retries the cleanup.
- **`spark.detach()`** waits for the running operation, persists the record and
  ends this client. It never stops streams, removes owned state or deletes the
  session.
- **A killed or crashing process** runs no cleanup code, so the record stays
  attachable. In debugger-safe mode, the helper process sees the parent's EOF,
  stops accepting work, leaves the journal as it is and exits without remote
  cleanup. A tracked helper runs in its own process group, so a terminal Ctrl+C
  reaches only the owning process, which decides between close and detach. Only
  an explicit close deletes the session; a broken pipe or an invalid control
  message is treated like the parent's EOF.
- **Context manager:** a normal exit or an ordinary exception runs `close()`.
  Without `detach_on_interrupt=True`, **Ctrl-C inside a `with` block deletes the
  session**, exactly as today. With it, `KeyboardInterrupt` and `SystemExit`
  call `detach()` instead.
- Interpreter exit without `stop()` leaves the record attachable.
- If construction fails while attaching an existing session, that session or HC
  allocation is not adopted or deleted. Fix the local failure and retry the same slot.

### Outcomes, the fence and acknowledgement

Before every statement, the record journals an operation identifier, its kind
and the statement's random envelope nonce; never code, SQL, plans or results.
When a later process attaches, an unfinished statement is classified as
`succeeded`, `failed` or `unknown` from Fabric's statement state, by re-decoding
its output with the original nonce. **Nothing is ever re-executed.**

A write or other mutation whose outcome is `failed` or `unknown`, or a previous
client that ended unhealthy, **fences** the attached client: every operation
raises `FabricUnknownOutcomeError` until you check the affected destination and
call `spark.acknowledge_reattach()`. A failed outcome is not proof that no side
effects happened.

### What is restored

The remote session keeps its temporary views, SQL settings, current database,
connector-owned cached and checkpointed DataFrames, registered Python functions
and finite streaming query runs. Ownership is recorded **inside the remote
session** in the same statement as each change, and a verification statement
returns it for local comparison. Only state that is both registered and still
present is restored:

- the logical database selection and registered Python function names;
- streaming runs: `spark.streams.active` and `get(id)` return active restored
  runs, and terminal runs are counted in `reattach_info`;
- owned cached objects stay owned and count against `max_remote_objects`, but the
  new client cannot address them; they are cleaned up at close.

Spark Connect identity is not restored: old DataFrame and `StreamingQuery`
objects from the previous process do not carry over. Attached sessions disable
the read-analysis recovery path.

If the previous client used Python functions or streaming, the new client must
enable `allow_python_udfs` or `allow_streaming`; otherwise attach is refused.

### Keepalives

Keepalives keep Spark compute running and **consume Fabric capacity** for as long
as they run. They are opt-in and bounded.

- **`keepalive_interval`** (60-1800 seconds) starts a daemon thread in the owner
  (the helper process in debugger-safe mode). After that many idle seconds, it
  submits a no-op statement through the normal envelope, only when no operation
  holds the client. It never creates a session, never runs while closing,
  detached or fenced, and stops on close or detach. If a keepalive finds the
  session gone or failed, the next operation raises a clear error and the thread
  stops. It also works with `reattach="off"`.
- **`spark.detach(keep_alive_for=seconds)`** (at most 86,400, 24 hours) starts a
  small detached **keeper** process. It receives only non-secret data over a
  pipe, acquires its own credential, holds the slot, sends journaled keepalives
  (every `keepalive_interval`, or 300 seconds), and exits at its deadline.
  It supports Azure CLI, or certificate authentication without a password;
  other credentials are rejected because they would require passing a secret.
- The keeper's environment is an allowlist: `PATH`, system, temporary, home and
  profile directories, `XDG_CACHE_HOME`/`XDG_CONFIG_HOME`, `AZURE_CONFIG_DIR`,
  `LANG`/`LC_*`, and `SSL_CERT_FILE`, `SSL_CERT_DIR`, `REQUESTS_CA_BUNDLE` and
  `CURL_CA_BUNDLE`. Everything else is dropped, including proxies. If the keeper
  needs a proxy, set `FABRIC_KEEPER_PROXY=true`: it then receives only the
  scheme, host and port of `HTTPS_PROXY`/`HTTP_PROXY` (any user name, password,
  path or query is removed, so an authenticating proxy is not supported) and a
  plain `NO_PROXY` host list.
- A reattaching client (`auto`, `require` or `new`) asks the keeper to stop,
  then waits within `session_timeout`. `reattach_info.keeper_deadline` reports
  the keeper it followed.
- Keeper requests share the remaining keeper lifetime, rather than starting a
  fresh execution timeout near its deadline. A credential refresh that changes
  identity stops the keeper before any request uses that identity.
- If startup is not confirmed within 90 seconds, the launcher attempts to stop
  and reap the keeper with bounded waits before reporting `keeper_failed`. The session
  remains detached; Fabric's normal inactivity timeout applies.
- If the keeper is killed, Fabric's normal inactivity timeout applies again.
- Whether a running stream by itself counts as activity for Fabric's inactivity
  timeout has not been verified.

### High-concurrency reattach

With `high_concurrency=True`, a tracked client owns one HC allocation: a REPL in
a Fabric-managed shared Livy session. Reattach tracks that allocation, never the
shared session:

- The record holds the allocation ID, the shared session ID and the REPL ID, all
  UUID-validated. HC and classic records for one slot name are kept separately.
- Verification requires `GET /highConcurrencySessions/{allocation}` to report the
  same allocation, shared session and REPL in the `Idle` state. The ownership
  marker and registry live in that REPL's globals and are compared locally.
- `close()` and `reattach="new"` release **only the allocation**, and only when
  its IDs and marker verify; otherwise the allocation is left as it is and its
  ID is reported. The shared session is never deleted.
- `session_tag` is a packing hint, never an identity binding.
  `reattach_info.livy_session_id` is the shared session and
  `reattach_info.hc_allocation_id` the allocation.
- REPL state is private: temporary views, SQL settings and globals of one REPL
  are not visible from another REPL of the same shared session.
- The usual HC limits apply: no cache/persist, durable checkpoints or streaming.
- Fabric offers no way to list HC allocations (`GET /highConcurrencySessions`
  returns HTTP 405) and does not echo a name. A crash between journaling an
  acquisition and Fabric's reply therefore always leaves an unresolved creation:
  `auto` and `require` raise, and `reattach="new"` abandons the slot.
- Keepalives are rejected with HC (`keepalive_interval` and `keep_alive_for`).
  Keeping our REPL active would also keep the shared session running when no
  other REPL uses it, extending shared compute beyond Fabric's own rules.

Live probes on a test workspace found that after its client process was killed,
an idle allocation kept its shared session and REPL IDs; a new process could
submit statements to its REPL and read its earlier statements; and its globals,
temporary views and settings survived. Releasing one allocation left the shared
session and another REPL on it idle and usable. An allocation that nobody used
was ended by Fabric (state `Dead`) about 20 minutes after its last statement,
even while another REPL of the same shared session stayed active. Reattach
within that window: afterwards, `auto` on a clean record acquires a new
allocation without the old state, and `require` raises.

### The local record

- Location: `<user cache>/fabric-spark-livy-connect/reattach/<sha256>.json`,
  with a `.lock` lease file. The key hashes the reuse identity scope (endpoint,
  environment, schema, tenant, principal, application, scopes and backend) and
  the slot, so another identity never sees the record.
- Content: the creation and Livy IDs, the creation binding, the journal, health,
  capabilities used and keeper metadata. **No credential, token, SQL, plan or
  result is stored.** Reads are strict; a modified record is refused and kept.
- The directory is created user-only. On POSIX a directory with a foreign owner
  or group/other access is refused; links and reparse points are refused.
- Record replacements use fresh, exclusively created staging files with
  user-only permissions, so interrupted or concurrent writes never reuse a
  previous staging file.
- The lease is exclusive between processes on one host. It does **not** fence
  other hosts, or other clients that use the Livy API directly.

### Limitations

- `reattach` cannot be combined with `livy_session_reuse=True`.
- Tracked classic sessions are created with a `fabric-connect-<uuid>` Livy name,
  which Fabric may show in monitoring.
- In classic mode, a crash between journaling a creation and receiving Fabric's
  reply is recovered by finding the unique session with that name. Fabric lists
  a new session only after a short delay, so an empty listing is not treated as
  proof; `auto` and `require` raise, and `reattach="new"` abandons the slot.
  HC acquisitions cannot be recovered this way (see above).
- Results that were never delivered are not re-delivered; operation-level
  Spark Connect `ReattachExecute` is not provided.
- Only finite stream triggers are supported, as elsewhere.
