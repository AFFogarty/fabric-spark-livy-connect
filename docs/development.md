# Contributor and validation guide

[Back to the quick start](../README.md)

## Development and validation

These contributor commands install development tools, run offline tests and
static checks, and build the package. Install the approved SDK wheel first so
the real-SDK contract tests run rather than skip. Development tools are not
needed to run the examples.

```powershell
.\.venv\Scripts\python.exe -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install -e ".[dev,sdk]"
$env:FABRIC_CONNECT_REQUIRE_SDK_TESTS = "1"
.\.venv\Scripts\python.exe -m pytest tests -q --ignore=tests\test_live_batch_analytics.py --ignore=tests\test_live_hc.py --ignore=tests\test_live_writes.py --ignore=tests\test_live_advanced.py --ignore=tests\test_live_materialized_views.py --ignore=tests\test_live_streaming.py --ignore=tests\test_live_reattach.py --ignore=tests\test_live_pipelines.py
.\.venv\Scripts\python.exe -m ruff check src tests examples tools
.\.venv\Scripts\python.exe -m mypy src\fabric\spark\livy\connect tools\log_dashboard.py examples\high_concurrency_extended.py examples\catalog_discovery.py examples\milestone1_analytics.py examples\milestone2_3_analytics.py examples\stateless_ml.py examples\materialized_lake_views_validation.py examples\structured_streaming.py examples\spark_declarative_pipelines.py hatch_build.py
.\.venv\Scripts\python.exe -m build
```

### Current validation

The `1.0.1.dev9` handoff integrates the four original commits from
[MLV PR 29](https://github.com/arshadali-dev/fabric-spark-livy-connect/pull/29).
Fabric MLV condition identifiers and known-condition hints remain redacted;
failed writes still fence the client. Batch SQL writes accept up to four named
identifier parts without admitting table functions, five-part or arbitrary
struct/function `Dot` syntax. Expanded offline scenarios check exact SQL forwarding,
single execution and refresh-metric results.

**No live Fabric validation is run for dev9, explicitly by owner request.**
The contributor's live MLV/write results remain attributed to the original PR
head and do not qualify this refreshed artifact. All eight live modules remain
excluded from offline commands and live CI flags stay disabled. The SDK is
unchanged at `0.1.0.dev2`; canonical builds, installed-wheel regressions, static
checks and required hosted checks gate private-first/public promotion.
The focused MLV/Livy/write/pass-through selection passed **660 offline cases**.

#### Historical dev8 qualification

The `1.0.1.dev8` handoff adds the reviewed public SDP contribution, its installed
CLI and generated SQL/Python examples. Independent feature gates preserve strict
defaults, dedicated-session ownership and no uncertain-write replay. Failed
Ctrl-C cancellation now reports unconfirmed driver stop explicitly.

**Dev8 scope is offline and required hosted checks only. No live Fabric/Kafka
validation was run for this update, by owner request.** The Livy Kafka connection
failure remains a service limitation, not a connector-fixed issue. Contributor
live results in [PR 27](https://github.com/arshadali-dev/fabric-spark-livy-connect/pull/27)
remain contributor evidence and do not qualify this refreshed wheel.

Focused source tests passed **258 cases** across pipeline compiler/driver,
streaming-table/redaction, generated examples and bridge/remote-error regressions.
Ruff passed; mypy checked **42 source files**, including the new runner and build
hook. The examples use the actual pinned Connect pipeline registration in the
offline fake-driver harness; no Fabric credentials/capacity are used. Installed
SDK/custom, canonical handoff and hosted checks gate promotion separately.
All **eight live modules** are excluded from offline SDK commands, including
`test_live_pipelines.py`; every live environment flag remains disabled in CI.
The approved SDK remains `0.1.0.dev2`.

| Dev8 offline surface | Verified result |
| --- | --- |
| Fresh installed SDK runtime, Windows/Python 3.13 | **5,132 passed, one expected POSIX-only skip**; all eight live modules excluded |
| Fresh SDK-free custom compatibility selection | **2,576 passed, 54 expected SDK/platform skips**; includes SDP, Kafka SQL/redaction and new example contracts |
| Static/documentation/presentation | Ruff passed; mypy checked 42 files; current 13-slide notes/accessibility and README contracts passed |
| Handoff | Independent sdist-derived wheels match; strict Twine, exact approved SDK and manifest, isolated imports and dependency checks pass |

The final documentation-only rebuild retains identical package-module bytes;
final installed metadata/entry-point and documentation checks are run again.
Hosted gates test the exact final wheel separately on Windows/Linux with SDK
Python 3.11-3.13 and SDK-free compatibility. No offline number is a live result.

#### Historical dev7 qualification

The `1.0.1.dev7` handoff integrates Decimal precision preservation, large-integer
fills, numeric unary and approximate-count fixes, and opt-in session reattachment.
Resource recovery does not replay uncertain operations. The approved SDK remains
`0.1.0.dev2`.

**Recorded December 18, 2026, for the dev7 wheel pair:**

| Validation surface | Verified result |
| --- | --- |
| Fresh installed SDK + connector, Windows/Python 3.13.17 | **4,922 passed, one expected POSIX-only skip**; all seven live modules excluded; 11 upstream pandas warnings |
| Fresh SDK-free compatibility environment | **2,397 passed, 54 expected SDK/platform skips** |
| Static checks | Ruff passed; mypy checked 37 source files |
| Canonical handoff | Two independent sdist-derived wheels matched; strict Twine, approved SDK identity, exact handoff, isolated installed imports and dependency checks passed |
| Authorized SDK live, exact installed wheel | **72 passed, one expected runtime-profile skip** across all seven live modules |
| Authorized SDK-free custom live, exact installed wheel | **72 unique cases passed, one expected runtime-profile skip**, combined from the initial run and a five-case recovery rerun |

The connector wheel SHA-256 is
`51552eed3907ce47f8f550a112da5938ea8e2cb307b57fec71625708c935249b`.
Both backends verified numeric reads and disposable writes, HC, FMLV, streaming,
active-stream crash recovery, uncertain-write fencing, helper survival, HC
reattachment, two 25-minute keepalive observations, takeover and natural keeper
expiry. Successful fixtures verified owned-resource cleanup; shared HC Spark
sessions were not deleted.

The initial concurrent SDK attempt encountered Fabric capacity admission
`TooManyRequestsForCapacity` (HTTP 430); the complete SDK run then passed
sequentially. The initial custom run exposed a cleanup-observer mismatch:
released HC allocations report `Killed`. The observer was corrected without
changing runtime or wheel bytes; the affected HC case and all remaining keeper
cases passed in the five-case rerun. These are aggregate successful custom
cases, not a claim that the initial run had no harness failures.
Hosted PR/main checks independently gate publication; local live success does
not replace the cross-platform installed-wheel matrix.

The preceding `1.0.1.dev6` Decimal-only refresh passed **4,589 SDK offline tests**
and **2,105 SDK-free tests with 47 expected skips**. Ruff and mypy passed
(35 source files), canonical builds matched and strict handoff checks passed.
Two explicitly authorized SDK live cases verified exact Decimal literals,
filtering and arithmetic, plus disposable Delta merge and conditional overwrite
with owned-resource cleanup. Its connector SHA-256 is
`e2c511052501a7229c6c59881dbcabdc880b4d6149511dc133ec2c145534711a`.
Those targeted live results are not full dev7 live qualification.

The `1.0.1.dev5` handoff refreshes README metadata, feature documentation,
presentations and generated-data streaming examples. Package runtime bytes are
unchanged from dev4 except for `__version__`; its qualification is recorded
separately rather than renaming the earlier results below. No new Fabric tests
are implied by this documentation/example release.

**Recorded December 17, 2026, for the dev5 wheel pair:**

| Validation surface | Verified result |
| --- | --- |
| Fresh installed SDK + connector, Windows/Python 3.13.17 | **4,590 passed**, including documentation contracts; all six live modules excluded, zero skips; 11 upstream pandas warnings |
| Fresh SDK-free compatibility environment | **2,105 passed, 47 expected SDK-only skips**; includes the new streaming example contracts |
| Static checks and editable metadata | Ruff passed; mypy checked 35 source files; refreshed dev5 editable metadata passed 40 packaging tests |
| Canonical handoff | Two independent sdist-derived wheels matched; package runtime files differ from dev4 only in the version string; strict Twine, approved SDK identity, exact handoff, isolated installed imports and dependency checks passed |

These are local offline results, not hosted cross-platform or new live
qualification. Hosted PR/main checks independently gate publication. The
SDK remains `0.1.0.dev2`; the generated-data streaming example still requires
explicit write authorization before creating Fabric resources.

The `1.0.1.dev4` repository handoff adds opt-in `allow_streaming=True` for finite
`availableNow`/`once` Structured Streaming on dedicated sessions. Streaming remains
disabled by default and incompatible with HC; SQL streaming relations stay
rejected, including with SQL pass-through enabled. It retains strict SQL defaults,
bounded results, no uncertain-write replay and the earlier batch/MLV capabilities.
It is merged into public `main` through
[PR 16](https://github.com/arshadali-dev/fabric-spark-livy-connect/pull/16).
The Microsoft Livy SDK remains the same approved `0.1.0.dev2` wheel.

**Recorded December 16, 2026, for the committed dev4 handoff:**

| Validation surface | Verified result |
| --- | --- |
| Fresh installed SDK + connector, Windows/Python 3.13.17 | **4,551 passed**, zero failures or skips; 11 upstream pandas deprecation warnings |
| Fresh SDK-free compatibility environment | **2,078 passed, 47 expected SDK-only skips**, zero failures; includes streaming regressions |
| Static checks and focused regressions | Ruff passed; mypy checked 34 source files; 684 focused tests passed |
| Canonical handoff | Two independent clean sdist-derived wheels were byte-identical; strict Twine, approved SDK, exact handoff, isolated imports and `pip check` passed |
| Public post-merge CI | **All 11 checks passed** on Windows/Linux, SDK Python 3.11-3.13 and SDK-free compatibility, plus canonical build, static checks and dependency audit |

The [public post-merge run](https://github.com/arshadali-dev/fabric-spark-livy-connect/actions/runs/49895169552)
qualifies commit `3bdd85361d228f3e4e33c34110d29c284cb36e00` and its wheel pair,
not arbitrary later edits. PR 16 also records the fix for Windows pytest names
exceeding the environment-variable limit; the original oversized inputs and
timing assertions remain intact.

**Live evidence is separate.** The earlier `1.0.1.dev2` MLV/issue-fix handoff
passed **50 live tests and one expected skip per backend**, SDK and custom,
including all four MLV cases and the three issue-specific regressions. The
generated-data MLV example also passed separately on both backends with verified
cleanup; see the [MLV integration record](https://github.com/arshadali-dev/fabric-spark-livy-connect/pull/14).
Those results are not fresh live qualification of dev4's new streaming path.
Contributor-reported SDK live streaming results remain attributed in PR 16;
no new maintainer billable tests were run for SQL pass-through or the dev4 refresh.
Separately authorize any new live validation.

The December 17 presentation refresh covers Fabric materialized lake views
(FMLV), finite-trigger streaming and their limits in PowerPoint, browser and PDF
formats. It does not rerun or expand these recorded acceptance results. The
generated-data streaming examples have separate offline checks, not new live
qualification. See the [examples guide](examples.md) for authorization and cleanup.

The root README is embedded in wheel metadata. Documentation edits to it after
the qualified dev4 handoff require a new versioned artifact before promotion;
do not overwrite the approved dev4 wheel merely to refresh its description.

#### Historical December 11/12 qualification

**Earlier recorded qualification, December 12, 2026:** the complete offline suite
passed **3,868 tests** with SDK-required collection on Windows/Python **3.13.17**.
All four live modules were excluded, not counted as skipped. Ruff passed and
mypy found no issues in the **23 source modules**. Eleven upstream pandas
deprecation warnings remain; these are not connector test failures.

The separately authorized **December 11** repeat ran all four live modules
against **each** backend: SDK **43 passed / one expected skip**, custom
**43 passed / one expected skip**; **86 passed, two expected skips, zero failures
or errors** overall. The skipped case requires an incompatible Python target;
ordinary compatible Python workloads executed.

| Validation surface | Recorded result |
| --- | --- |
| Windows/Python 3.13.17, `pyspark-client==4.1.1` | 3,868 offline tests passed with the SDK installed and required; Ruff and mypy passed |
| SDK and explicit custom live suites | Per backend: analytics 5, HC 6, advanced 24, disposable writes 8 passed; owned-resource cleanup completed |
| Examples and expanded modes | 46 example/check/cleanup stages passed, including all 14 Python entry points and the SQL example; helper, HC survivor, reader, write, token, reuse and optional lifecycle modes covered |
| Shared diagnostic logging | 794 JSONL records parsed with zero malformed lines in the repeat; 15 exact example-owned HC allocations independently confirmed released |
| Default selection, parameter omitted | Live normal and debugger-safe sessions both executed generated-data checks and closed successfully |
| Two-wheel handoff | SDK-first clean installation and `pip check` passed; then-qualified connector rebuilds reproduced the committed wheel bytes and both checksum entries |
| Hosted SDK Windows/Linux, Python 3.11-3.13 | At this December 12 snapshot, the shared mandatory workflow was configured but release-revision results had not yet been verified |

The HC example accepts only its deliberate missing-column error, including
controlled Spark Connect wrappers. Cross-process diagnostic writers use a
bounded sidecar lock, retaining Windows reader access; logging failures are
explicit. The repeat exercised both fixes without malformed diagnostic output.
See [session modes](sessions.md#run-the-extended-hc-example) and
[logging](troubleshooting.md#optional-adapter-logging).

SDK mode remains the default; custom mode is an explicit new-session fallback,
not replay or failover. Private `main` incorporated the migration on December 12.
The earlier migration record also described a locally prepared one-root-commit
candidate; that preparation did not establish public publication. The later
merged public preview is described above. Later source/documentation edits still
require review; wheel-affecting changes require a new versioned artifact.

#### Earlier SDK snapshots

The **December 7** SDK-default run passed **3,788 offline tests with 44 live skips**;
its separate F8 SDK live run passed **43 with one expected skip**. These historical
counts were superseded by the December 11/12 qualification, and the current dev4
offline evidence is listed above. Counts from different runs are not added together.

**Release gate update, December 10, 2026:** ordinary CI and publication now share
mandatory installed-SDK wheel validation on Windows/Linux and Python 3.11-3.13.
They use the hash-qualified SDK wheel, not a private SDK clone or token. Separate
custom-only jobs verify the SDK remains optional for explicit custom mode. The
runtime audit includes SDK dependencies such as HTTPX/HTTPcore. Hosted execution
must be verified for the exact release revision; configuration alone is not a
passing result.

These are recorded qualification snapshots, not fresh test runs performed by
reading or rebuilding documentation. Focused documentation, packaging, and
installed-wheel checks overlap the full suite and are not added to its total.
Earlier custom-backend results, including Windows Python 3.11/3.12 wheel tests,
remain historical evidence; custom-only results are not SDK certification.
The current hosted SDK offline matrix is recorded separately above.
The repeat covered Azure CLI and supplied-token paths. Interactive browser and
client-secret/certificate registrations still require separate qualification.
Full trusted-answer TPC-H/coffee/CTAS acceptance, sustained load/cost testing, and
other identity/provider combinations remain outside this recorded acceptance.

Live tests check selected operations on an authorized target; passing them does
not certify arbitrary UDFs or all provider/runtime combinations.

Python 3.11 remains the declared minimum for non-UDF use. Local dev4 offline
qualification used Python 3.13; hosted offline tests also passed on Windows/Linux
with Python 3.11-3.13. Live authentication flows, provider options and
performance/cost profiles still require validation for your
deployment. The connector remains in preview and does not provide full Spark
Connect parity. Check the [supported scope](api-guide.md#supported-scope),
[limits](installation.md#limits-and-safety), and [Python prerequisites](advanced-usage.md#opt-in-python-and-pandas-execution)
before adopting it for a workload.

#### What real-gRPC bridge validation means

Offline integration tests exercise the real local gRPC bridge with a simulated
Fabric backend. They verify protocol handling, result limits, error reporting,
and response replay without creating Fabric sessions. They do not establish
Fabric availability, authentication, compute packing, or throughput.

### Running live validation

Live tests require a repository checkout, development dependencies, an authorized
Azure CLI login, and target settings in the environment or root `.env`.
**They consume Fabric capacity.** Write tests create disposable tables, views,
and files. The write suite also validates generated
read-limit rejection/recovery, Delta history/version restore, and dynamic/static
partition overwrite, using only its own UUID-named tables. Advanced tests write a
durable checkpoint beneath a UUID-named
directory in the lakehouse's `Files` area. Materialized lake view tests create
disposable source tables and views in the `dbo` schema and one UUID-named schema,
and files under `Files`; they require a schema-enabled lakehouse. Tests whose
statements Fabric is expected to reject run them in short-lived extra sessions.
Two optional settings name other lakehouses in the same workspace that receive only
generated source tables: `FABRIC_CONNECT_LIVE_MLV_SECOND_LAKEHOUSE` (schema-enabled,
for cross-lakehouse sources) and `FABRIC_CONNECT_LIVE_MLV_SCHEMALESS_LAKEHOUSE`
(without schemas); without the latter, its test skips. Streaming tests run finite
`availableNow` queries between UUID-named tables, keeping checkpoints and path
sinks beneath one UUID-named `Files` folder that teardown removes. Reattach
tests start child clients under UUID-named slots, end them with `Process.kill()`
and reattach from the test process; teardown deletes every session they created
and only their UUID-named tables and folder. Their two keepalive cases each idle
for about 25 minutes and additionally require
`FABRIC_CONNECT_LIVE_REATTACH_SLOW_TESTS=1`.
Pipeline tests run
SQL and Python declarative pipelines in the default schema and one UUID-named schema,
create one UUID-named materialized lake view, start extra sessions (full error detail,
a `spark-pipelines` child process and a short-lived session for a failing Fabric
statement), and keep storage roots and a Delta sink beneath one UUID-named `Files`
folder; teardown removes the tables, views, schema and folder. They require a
schema-enabled lakehouse. Use a
dedicated test target with appropriate permissions, not a production workload.

The reattach harness also includes a six-row **active** finite-stream crash case:
a test-only driver callback holds the batch behind a gate for at most 300 seconds,
the parent kills the client and verifies the restored query is still active, then
releases the gate and checks all six rows. This exercises the Livy lifecycle and
ownership registry directly, not serialized public `foreachBatch` compatibility.
A separate public streaming case still covers view/cache/stream restoration.
The natural keeper-expiry case uses a 60-second heartbeat and a 75-second lifetime,
allowing another 30 seconds to observe process exit; it verifies a heartbeat,
natural exit, surviving session and final session deletion. Neither requires the
slow-test opt-in. The short takeover case still waits 150 seconds.

Write-crash cases default to **10,000 generated rows**, with an intentional
15-second remote delay before the write instead of a 150-million-row workload.
The kill case waits for the accepted statement's journal before terminating its
client. `FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS` accepts only ASCII integers from
1,000 through 1,000,000. These defaults and bounds have offline harness coverage;
they are not a claim of new live validation. Run each backend separately with
`FABRIC_CONNECT_LIVE_LIVY_CLIENT=sdk` or `custom`. Useful `-k` selectors include
`active_finite_stream`, `kill_during_write`, `hc_kill`, and `naturally_expires`.
HC cleanup now waits up to 300 seconds for allocation `Killed`, `Deleted`, or HTTP 404.
Fabric can retain a successfully released allocation as `Killed` rather than remove
its API record. `Deleting`, `Dead`, and `Failed` alone are not proof of release. Teardown never
deletes a shared HC session, and reports unconfirmed cleanup as a failure.

The fixtures default to SDK mode, matching the public constructor. To select a
backend explicitly, set `FABRIC_CONNECT_LIVE_LIVY_CLIENT` to `sdk` or `custom`;
this selector is for tests, not production configuration. Production code uses
the `livy_client` constructor argument.

To opt into the full suite, run the following in a separate PowerShell session:

```powershell
$env:FABRIC_CONNECT_LIVE_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_HC_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_WRITE_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_ADVANCED_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_MLV_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_STREAMING_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_REATTACH_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_PIPELINE_TESTS = "1"
$env:FABRIC_CONNECT_LIVE_LIVY_CLIENT = "sdk"
.\.venv\Scripts\python.exe -m pytest tests\test_live_batch_analytics.py tests\test_live_hc.py tests\test_live_writes.py tests\test_live_advanced.py tests\test_live_materialized_views.py tests\test_live_streaming.py tests\test_live_reattach.py tests\test_live_pipelines.py -q -x
```

Fixtures attempt to remove their exact generated resources and surface cleanup
failures. If a run is interrupted or teardown fails, inspect the reported owned
resources in Fabric; never delete shared compute or unrelated storage.
Python cases skip when their runtime prerequisites are unmet. The incompatible-
runtime rejection test skips on a compatible target. The streaming `foreachBatch`
case skips unless the client's Python major/minor matches the remote runtime.
A skip is not a passing check of that case.
