# Fabric Spark Livy Connect presentation

A refreshed 13-slide, approximately 12-14 minute presentation for developers and
leaders, covering SQL/batch workloads, Fabric materialized lake views (FMLV) and
opt-in finite-trigger Structured Streaming, plus dev8 Spark Declarative Pipelines
(SDP), as of December 18, 2026.

The PowerPoint, browser deck and PDF share one source. Slides 9 and 10 explain
FMLV SQL and finite streaming respectively; slide 11 introduces SDP, slide 12
distinguishes three streaming contracts, and slide 13 closes with scope and
qualification limits. The deck is a supported-subset overview, not full Spark Connect parity.
Use the [API guide](../../docs/api-guide.md#supported-scope) for exact coverage.

The visual deck retains its December 18 dev8 snapshot. The current dev9 handoff
adds redacted MLV condition hints, four-part batch SQL write names and expanded
MLV scenarios; see the current [API guide](../../docs/api-guide.md#fabric-materialized-lake-views).
No new live validation is performed for either refresh.

**Current dev8 story:** `livy_client="sdk"` is the default; custom is an explicit
fresh-session fallback, never automatic retry. SDP is opt-in and uses the existing
Fabric Livy driver, not a hosted Connect server. **No dev8 live tests were run:
the user explicitly prohibited them.** Offline/CI qualification is separate;
this presentation does not invent new counts.

**Historical dev7 evidence, December 18:** 72 live passes and one expected
runtime-profile skip per backend for the dev7 wheel pair; custom combines the
initial run and recovery rerun. This does **not** qualify new dev8 functionality.

**Historical dev4 qualification, December 16:** `livy_client="sdk"` remained the
default; **4,551 SDK offline passes**, **2,078 SDK-free passes / 47 expected
skips**, and **all 11 public hosted checks passed**. Earlier dual-backend FMLV
live evidence and contributor streaming results are separately attributed in
[current validation](../../docs/development.md#current-validation).
This presentation refresh does not run new live tests, qualify the new streaming
examples on Fabric or change the approved wheel bytes. The historical December
11/12 record below remains preserved, not added to current totals.

- **[View PDF on GitHub](Fabric-Spark-Livy-Connect.pdf):** all 13 slides, with selectable
  text; no download or PowerPoint installation needed for GitHub's PDF preview.
- **[PowerPoint](Fabric-Spark-Livy-Connect.pptx):** editable text/shapes and speaker notes.
- **[Browser presentation](index.html):** opens locally and works offline without
  a server or external assets.

GitHub previews the PDF, not an interactive HTML deck. Open the browser version
locally or serve it on a static site. Speaker notes remain in PowerPoint and
the browser version, not in the audience-facing PDF.

## The developer story

**Two lines of change:** the session import and session creation. Slide 2 shows
two-line OSS Spark Connect, Databricks Connect, and Fabric entry points.
Supported downstream Spark batch logic can remain unchanged. Targets,
credentials, dependencies, compatible compute, and supported operations remain
prerequisites; arbitrary Spark or Databricks-specific applications are not
guaranteed to migrate unchanged.

The target is [Fabric Runtime 2.0](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime-2-0)
with Spark 4.1 and Python 3.13, using pinned `pyspark-client==4.1.1`. Local
Python >= 3.11 remains suitable for non-UDF use; executable Python must match the
remote Python 3.13 major/minor.

Slide 2's `fabric_options` is an application-defined mapping of constructor
options, including workspace/lakehouse IDs, not a separate API. Slide 7 shows
classic `livy_session_reuse=True` beside `high_concurrency=True`; both can select
an existing **published Fabric Environment** using `environment_id=ENVIRONMENT`.

The Databricks example assumes externally configured authentication and
compatible compute. Its two-line form follows the
[official cluster-configuration documentation](https://docs.databricks.com/aws/en/dev-tools/databricks-connect/cluster-config):
`DATABRICKS_CONFIG_PROFILE` can select a profile containing authentication settings
and `cluster_id`. Never put tokens in slides or shared demo output.

One client-facing connector, with the separate SDK dependency, uses existing
Fabric Livy/Spark execution without a separately hosted Spark Connect server
tier or Fabric platform modification. The deck does not promise quantified
cost, startup-time, or throughput improvements.

## Install and SDK selection

The approved engineering-candidate SDK and connector wheels are co-located in
[dist](../../dist/), not vendored into one package. Verify both against
[SHA256SUMS](../../dist/SHA256SUMS) from the trusted handoff, then install from
the repository root in a dedicated environment:

```powershell
python -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
python -m pip install .\dist\fabric_spark_livy_connect-1.0.1.dev9-py3-none-any.whl
python -m pip check
```

Other dependencies still download from the configured index; this is not a
complete offline bundle. The connector's `1.0.1.dev9` development candidate is not an
official Microsoft release or a new PyPI publication. Source identity and upgrades are in
the [SDK guide](../../docs/installation.md#fabric-livy-sdk-default).

Omitting `livy_client` now selects the SDK in both normal and debugger-safe
sessions, independently of classic/HC mode. The connector's existing
`LivyClient` retains orchestration, translation, result bounds, ownership, and
no-replay protections; `SdkLivyService` invokes Microsoft's API library in place
of the custom Requests transport.

Explicit `livy_client="custom"` remains available on a new session after
reconciling uncertain work. Missing SDK dependencies produce an error; no silent
fallback or automatic replay is allowed. The SDK's engineering-candidate status
and support limitations remain unchanged by including its wheel.

## Current capabilities

The thirteen-slide visual design is shared by all three formats. Slides 1-7 cover
the developer workflow, architecture, value, and session modes; slide 8 covers
catalog/readers, slide 9 covers FMLV, slide 10 covers finite streaming, slide 11
covers SDP, slide 12 distinguishes streaming engines and lifetimes, and slide 13
closes with a focused evaluation. The capability reference
below also covers supported functionality beyond the shortened slide sequence.

- **Schema, typed results, and local DataFrames:** schema/explain requests,
  typed rows, pandas and Arrow results, and small Python/pandas/NumPy/Arrow inputs.
  Typed results default to **10,000 rows / 1,000,000 bytes** and
  `execution_timeout=600` seconds. Small local inputs independently default to
  **10,000 rows / 1 MiB** of serialized Arrow. Limits fail explicitly rather than
  silently truncating remote write inputs. Explicit result overrides are
  supported; encoding overhead, buffering, and independent input/display limits
  still apply.
  Typed Arrow responses are normalized to one record batch for client 4.1.1,
  preserving schema, rows, and byte bounds without adding incremental retrieval.
- **SQL, catalog, and readers:** SELECT and logical Fabric namespace discovery
  through SQL/Livy; catalog lists, metadata, existence checks, and current
  namespace operations. Validated SHOW forms cover catalogs, schemas/databases,
  tables/views, columns, table definitions/properties/partitions, functions, and
  extended table metadata. Namespace `USE` and plain `CREATE SCHEMA` /
  `CREATE DATABASE` are supported. Remote CSV, JSON, Parquet, and text readers
  support options, explicit schema, inference, and multiple paths. Paths must be
  authorized and visible from Fabric, not just the client machine.
- **Batch analytics and settings:** joins, windows, aggregation, generated
  expressions (`rand`, `sequence`, `create_map` / SQL `map`, `element_at`, `sha2`),
  multi-output generator aliases, and broadcast hints. Runtime configuration
  supports `get` / `set` / `unset` / `isModifiable` for
  `spark.sql.shuffle.partitions`, `spark.sql.adaptive.enabled`,
  `spark.sql.autoBroadcastJoinThreshold`, `spark.sql.session.timeZone`, and
  `spark.sql.ansi.enabled`. Broadcast is a hint, not a speedup guarantee.
  Client-4.1.1 read-only binary-result/chunking compatibility settings are
  separate. Immutable local compression threshold `-1` / algorithm `NONE`
  preserves bounded uncompressed plans.
- **Views, writes, and table lifecycle:** session views, SQL view aliases,
  supported V1/V2/merge/SQL batch writes, and bounded DROP, TRUNCATE, and ALTER
  operations. Top-level column rename/drop requires runtime/catalog support;
  Delta requires column mapping. View `IF NOT EXISTS` applies only to persistent,
  non-replacing creation. Supported forms do not imply every provider/runtime
  combination is compatible.
- **Fabric materialized lake view SQL (FMLV):** create/replace, refresh including
  `FULL`, inspect, rename and drop through `spark.sql()`. Supported constraints,
  refresh hints, partitions and the OneLake_Files subset retain the
  [SQL contract](../../docs/api-guide.md#fabric-materialized-lake-views).
  Requires a schema-enabled lakehouse, capable runtime and permissions.
  Fabric owns lineage and refresh; notebook `@fmlv` definitions and refresh
  scheduling are not connector APIs. FMLV SQL does not require streaming opt-in.
- **Finite-trigger Structured Streaming:** independent `allow_streaming=True`
  opt-in, dedicated classic sessions, `availableNow`/`once` triggers, explicit
  remote checkpoints, supported Delta/file sources and table/path sinks.
  Owned query status/progress/wait/stop is supported; trusted `foreachBatch`
  additionally requires `allow_python_udfs=True` and compatible dependencies.
  No HC or unbounded triggers; SQL `STREAM` relations are pipeline-only, not
  normal SQL. A wait timeout does not
  stop a query; streaming sessions are never warm-retained. See the
  [streaming contract](../../docs/api-guide.md#structured-streaming-phase-1-opt-in).
- **SQL pass-through:** independent `sql_passthrough=True` opt-in for otherwise
  unsupported SQL. Commands execute eagerly, once, with bounded materialized
  results and denied-family checks, even when they look read-only. This is not
  an authorization sandbox or automatic retry mechanism.
- **Classic reuse and High Concurrency:** explicit healthy classic warm reuse,
  or HC with an owned allocation and isolated REPL per client. Fabric controls
  shared compute and packing; matching optional tags do not guarantee affinity.
  HC rejects classic reuse and never uses the classic session cache.
  It also rejects `allow_streaming=True`; a classic session that started a
  stream is never retained for reuse, even after the query terminates.
- **Debugger-safe execution and logging:** a managed helper process can host
  the local bridge; logging and Log Explorer support diagnosis. These do not
  alter remote execution or retry semantics.
- **Cache, checkpoints, and stateless ML:** live-verified classic-only
  cache/persist/unpersist, local checkpoints in classic and HC, durable
  checkpoints, and `Tokenizer`, `RegexTokenizer`,
  `StopWordsRemover`, and `Binarizer`. Durable checkpoints require configured
  remote storage. These four transformers are not a blanket Spark ML claim.
- **Explicit Python/pandas opt-in:** disabled by default and compatibility-gated.
  Execution requires trusted code and compatible preinstalled remote
  dependencies; it is not a sandbox. The implemented profile requires remote
  **PySpark 4.1.x**, matching local/remote **Python 3.13** major/minor and exact
  bundled **cloudpickle 3.1.2** to match client 4.1.1; vectorized paths additionally
  require **pandas >=2.2 / PyArrow >=15**. All 11 previously blocked Python
  execution cases now passed live with the aligned client on unchanged Fabric
  Runtime 2.0.

See the [root README](../../README.md) and
[supported API guide](../../docs/api-guide.md#supported-scope) for exact API coverage.

### Dev8 pipelines and native Fabric streaming tables

- **SDP:** `allow_pipelines=False` by default. Dedicated classic only; no HC,
  session reattach, detached runs or cross-lakehouse dataset writes.
  Schema-enabled lakehouses and same-lakehouse Delta datasets are required.
  Unmodified Python `@dp` decorators and SQL definitions support multiple target
  schemas; reads may span schemas and authorized lakehouses.
- **Ownership:** `run_pipeline(spark, spec)` borrows the session and never stops
  it; `spark-pipelines init/run/dry-run` provides the project workflow, with run
  commands owning and closing their session. Runs block while streaming events;
  dry-run uses the engine, not a guarantee of no remote execution.
- **Three distinct contracts:** SDP streaming tables use the Spark graph engine.
  `allow_streaming` governs finite-trigger Structured Streaming queries owned
  by the session. Separate normal-mode `allow_fabric_streaming_tables=False`
  gates Fabric Kafka `CREATE`/`REFRESH` outside pipelines; Fabric-managed
  ingestion can outlive session closure.
- **Backend blocker:** Fabric Kafka `CREATE`/`REFRESH` through Livy fails with
  `MLV_STREAMING_INVALID_CONNECTION`. Failed `CREATE` may leave a draft table.
  Use a notebook for these operations until Fabric lifts the blocker; existing
  tables remain readable. [Issue 25](https://github.com/arshadali-dev/fabric-spark-livy-connect/issues/25)
  tracks the blocker; [issue 26](https://github.com/arshadali-dev/fabric-spark-livy-connect/issues/26)
  was implemented by [public PR 27](https://github.com/arshadali-dev/fabric-spark-livy-connect/pull/27),
  not a promised backend fix.

See the [pipeline contract](../../docs/api-guide.md#spark-declarative-pipelines-opt-in),
[Python example](../../examples/spark_declarative_pipelines.py) and
[SQL/Python project](../../examples/sdp_pipeline/). No dev8 live tests were run.

## Ownership and execution boundaries

- Always use a context manager or `stop()` in `finally`; the Fabric session
  finalizer does not perform cleanup. Classic reuse is a constructor-only bool,
  default `False`; `LIVY_SESSION_REUSE` is ignored. Only healthy remote work and
  clean closure permit retention. Retained settings/views may outlive a client.
  State-touched or Python-registering classic sessions are not warm-retained;
  ordinary analytics-only reuse is unchanged.
- HC defaults to `False`. Close releases only the owned allocation, never the
  underlying shared session. It attempts best-effort cancellation of known
  unfinished work; this does not add a public cancellation API.
- Mutations execute eagerly once and return materialized results. Reading or
  reattaching to results must not rerun them. Failed/uncertain work blocks reuse.
  Creation, statement submission, and HC cancellation POSTs are never
  automatically replayed; no replay is not rollback or proof of no remote change.
- Transient owned-resource DELETE failures have bounded retries within the
  cleanup budget. Cleanup failures surface. If operation and cleanup both fail,
  both errors are preserved, operation first, in `ExceptionGroup` or
  `BaseExceptionGroup` as appropriate.
- Persistent example mutations require the example's explicit `allow_writes=True`
  or `--allow-writes` authorization and UUID-based disposable targets. Failed
  mutations are not replayed; the streaming example preserves checkpoints when
  workload-session closure is unconfirmed. Optional `run_persistent_lifecycle(...,
  column_mapping=True)` creates only a new UUID-named Delta table with name
  column mapping and reader/writer protocols **2/5**; it never upgrades an
  existing table.

## Verification and runtime qualification

### Current dev8 qualification boundary

No live Fabric tests were run for this update: the user explicitly prohibited
them. Parent-owned offline/CI validation is separate. Historical dev7 live
evidence is 72 passes and one expected runtime-profile skip per backend; it
qualifies only that installed-wheel handoff, not SDP or native Kafka support.
All new paths preserve no uncertain-write replay. Reattach cannot combine with
`allow_pipelines=True`; pipelines do not support detached runs.

### Historical dev4 evidence

The December 16 handoff passed the recorded installed-wheel SDK/custom offline
suites, two matching canonical builds and all 11 public post-merge hosted checks.
Earlier dev2 FMLV validation passed **50 live cases and one expected skip per
backend**; its generated-data example also passed with SDK and custom and
verified cleanup. This is not fresh live acceptance of dev4's streaming path.
Contributor streaming live evidence remains attributed in the
[current validation record](../../docs/development.md#current-validation).
Rebuilding this deck does not run Fabric. The root README is embedded in wheel
metadata, so its later edits require a new versioned artifact before promotion;
do not overwrite the approved dev4 handoff.

### December 12 qualification snapshot

The December 12 full offline run passed **3,868**, with SDK-required collection,
all four live modules excluded, and 11 upstream pandas deprecation warnings.
Ruff and mypy passed for all 23 source modules.
The December 11 live repeat ran both transports separately:

| Live suite | SDK passed | Custom passed |
| --- | ---: | ---: |
| Analytics | 5 | 5 |
| High concurrency | 6 | 6 |
| Advanced | 24 | 24 |
| Disposable writes | 8 | 8 |
| Total | 43 | 43 |

One incompatible-runtime negative test skipped per backend: **86 passes,
two expected skips, zero failures/errors** overall, with owned cleanup.
The 46 expanded example/check/cleanup stages include all 14 Python entry points,
the SQL example, normal/helper, supplied-token, reader, write, reuse, optional
lifecycle and extended HC survivor modes. Live SDK execution with its selector
omitted passed in normal and debugger-safe modes.

The extended HC example now recognizes only controlled missing-column errors
and their exact wrappers. Diagnostic writers use a bounded sidecar lock across
processes without preventing Windows readers. The repeat parsed **794 valid
JSONL records with zero malformed**; 15 exact example-owned HC allocations were
independently confirmed released. These are scoped observations, not promises
of universal filesystem semantics or terminal polling inside the example.

The two-wheel handoff passed clean installation, `pip check`, SDK/default and
explicit custom startup/cleanup in both process modes, and checksums, archive
integrity, embedded-license and metadata validation. Ruff, mypy, source and wheel
builds passed. These checks overlap the full-suite snapshot and are not added
to its total. Rebuilding this presentation does not rerun live workloads.

Local qualification in this snapshot is **Windows/Python 3.13.17**. Azure CLI and supplied-token
paths were exercised, not every identity registration. Passing hosted SDK
**Windows/Linux x Python 3.11-3.13** results for that release revision were still
unverified then; other identity/provider combinations and sustained load/cost qualification
remain separate. Baseline/custom-backend evidence does not certify SDK behavior
on untested platforms.

At that snapshot, private integration was complete and a separate local
independent-history candidate was prepared but not published. SDK redistribution
approval, release-version selection, verified hosted results and public setup
were still gates in that preparation record. The later public dev4 integration
and verified hosted results are recorded in
[current validation](../../docs/development.md#current-validation); future
publication still follows the [release policy](../../RELEASE.md).

### Historical initial SDK evidence

The December 7 SDK-default snapshot passed **3,788**, with **44 live skips**;
its separate F8 SDK run passed **43 with one expected skip**. These historical
results are superseded by the recorded December 11/12 qualification above,
not additive totals.

### Historical pre-SDK evidence

The following rebrand and runtime-alignment results predate the SDK migration.
They remain historical records, not its current test totals.

Client 4.1.1 local editable installation, `pip check`, and Windows import passed
without a monkey-patch. The broad same-client live rerun reported **43 passed,
1 deselected, zero skips, 9 upstream warnings, 1469.41s**, including all 11
previously blocked scalar/registered/pandas/map/group/cogroup Python cases.
Only the incompatible-runtime negative test was deliberately deselected on the
now-compatible target. Disposable-resource cleanup succeeded, including the
exact durable checkpoint directory. No remote runtime, package, or Environment
changes were made.

The client used Python **3.13.15**, PySpark **4.1.1**, bundled cloudpickle
**3.1.2**, pandas **3.0.5**, and PyArrow **25.0.1**. The remote used Python
**3.13.11**, PySpark **4.1.1**, Spark **4.1.1.5.5.20260930.238388267**,
cloudpickle **3.1.2**, pandas **2.3.3**, and PyArrow **24.0.0**.
The updated-client offline runtime gate passed **3,626 tests, zero skips,
zero xfails, 11 upstream pandas warnings, 222.58s**, excluding all four live
modules and `test_readme_contract.py`. Final isolated wheel/source builds and
unpacked-wheel imports passed; **713 focused wheel regressions passed with
4 upstream warnings**. Ruff, mypy (28 files), pip check and editor diagnostics
passed, along with diff-check. All 22 wheel modules matched final source
byte-for-byte. **95 documentation checks passed in a separate, disjoint
offline run**; they are not included in the 3,626 runtime count.
The earlier focused Python run (11 passed, 11 deselected, two upstream UDF-style
warnings, 82.35s) overlaps with the broad 43-case run. Neither those 11 nor the
old 29 are added again. Runtime, live, wheel and documentation counts stay separate.

The following supplied results are **historical client-4.0.1 evidence**,
not updated-client certification or tests rerun by the presentation build:

| Validation surface | Recorded result |
| --- | --- |
| Full offline suite | **3,446 passed**, **1 known strict upstream xfail**, **11 pandas warnings** |
| Distinct live checks | **29 passed**: 5 classic analytics/session, 6 HC, 7 writes/readers/metadata/lifecycle, 10 cache/checkpoint/stateless ML, 1 Python compatibility rejection |
| Python execution | **11 blocked/skipped** under the former PySpark 4.0.x/cloudpickle 3.1.1 contract, despite matching Python 3.13 |
| Built-wheel tests | **263 passed** |
| Static/package checks | **Ruff, mypy (28 files), pip check, and builds passed** |

The successful Python rejection check verifies the guard, **not** Python
workload execution. Offline and built-wheel results are separate surfaces, not
additive totals. The historical xfail tracked the former client's release-executor
defect. Client 4.1.1 fixes reentrant shutdown; the obsolete strict marker was
removed and the retained regression now passes normally.

Real local gRPC tests send Spark Connect messages through the actual bridge to
a simulated Fabric backend. They complement rather than replace live checks.
Scoped live results do not establish full Spark parity, universal runtime/OS/
identity/provider compatibility, a performance SLA, or production certification.
Full trusted-answer acceptance remains pending for **22 TPC-H queries,
17 coffee queries, and 3 CTAS cases**. Benchmark answers must be trusted, and
Delta writes require explicit opt-in.

Broader load/cost/memory validation and Log Explorer real-browser
rendering/accessibility remain separate qualifications; fake-DOM script checks
are not browser certification. See the
[validation record](../../docs/development.md#current-validation) for connector evidence.

## Presenting and demonstrating

In PowerPoint, use Slide Show and Presenter View for notes. In the browser:

| Control | Action |
| --- | --- |
| Arrow keys / Page Up / Page Down / Space | Navigate |
| Home / End | First / last slide |
| N or Notes | Show/hide speaker notes |
| F or Full screen | Toggle full screen |
| Print / PDF | Print all slides or save as PDF |

The URL retains the slide number, for example `index.html#slide-2`. Notes contain
the talk track, prerequisites, source references, and claim qualifications.

The demo uses [milestone2_3_analytics.py](../../examples/milestone2_3_analytics.py)
for generated-data known-answer expressions, broadcast, and a session view by
default. The filename is retained as an existing example reference. Rehearse
the exact example on an authorized compatible target; scoped live capability
checks do not guarantee every demo configuration. Persistent mutations remain
explicitly opt-in.

[batch_analytics.py](../../examples/batch_analytics.py) is a generated-data
alternative. Catalog discovery/metadata examples and
[milestone1_analytics.py](../../examples/milestone1_analytics.py) cover discovery,
readers, and benchmark workflows. Add `--preflight-only` to that example's chosen
workload arguments for local argument/SQL/reference validation without dotenv,
authentication, or session creation. This does not check remote permissions or
availability. [customer_analysis.py](../../examples/customer_analysis.py)
requires an accessible `sf1.store_sales` table.

For the newer feature demos, use the generated-data applications after explicit
approval; both consume Fabric capacity and create disposable data:

```powershell
python examples\materialized_lake_views_validation.py --allow-writes
python examples\structured_streaming.py --allow-writes
```

The [FMLV validation](../../examples/materialized_lake_views_validation.py)
checks exact aggregates across refreshes. The
[streaming examples](../../examples/structured_streaming.py) verify Delta-table
checkpoint restart and explicit-schema Parquet-to-JSON output. They print
generated names and verify cleanup; `--scenario table` or `--scenario files`
selects one streaming scenario. Neither importing these modules nor `--help`
creates a session. The new streaming sample has offline checks, not a new
maintainer live acceptance result.

Dev8 adds the [SDP Python example](../../examples/spark_declarative_pipelines.py)
and [SDP SQL/Python project](../../examples/sdp_pipeline/). Review their
prerequisites and explicit write authorization before any later approved run.
No dev8 live runs were performed for this presentation, and native Kafka
creation/refresh through Livy remains blocked; do not present it as a working demo.

For an HC survivor-and-cleanup demo:

```powershell
python examples\high_concurrency_extended.py --rounds 1 --rows 10
```

This checks three clients, typed/local results, deliberate query failure, and
survivors after closure. Optional `--debugger-safe` enables the helper process.
It does not prove every workload size, physical packing, or measured overlap.
All live demos consume capacity; classic examples opting into reuse can retain
healthy sessions. Configure identity and targets before presenting, and do not
expose credentials or private target IDs on screen.

## Editing and rebuilding

PowerPoint and HTML are generated from [build.mjs](build.mjs). Edit this source to keep
content, design, and notes synchronized; manual PowerPoint edits are overwritten.
Use Node.js 22 and the existing installed dependencies:

```powershell
Set-Location presentations\fabric-spark-livy-connect
npm run build
```

Then open the generated PowerPoint in desktop PowerPoint and use **File > Export >
Create PDF/XPS** to replace [the checked-in PDF](Fabric-Spark-Livy-Connect.pdf).
Export all 13 visible slides, not speaker-note pages; preserve selectable text
and document structure tags. The current PDF uses native PowerPoint export.
The browser's **Print / PDF** button is an alternative; verify all-slide print
layout and page size if using it. `npm run build` alone does not refresh the PDF.

The generator checks slide bounds and nonempty notes. Validate that both outputs
contain **13 slides and 13 notes**, and that PowerPoint XML/relationship parts
parse. Browser checks should cover text fit, navigation, notes, and print layout.
The build also marks visible PowerPoint titles for screen readers, places them
first in reading order, and marks non-text decorative shapes; these metadata
changes do not alter the visible slide design.
These presentation checks do not execute connector tests or contact Fabric.
Check the exported PDF for 13 landscape pages, readable non-clipped text, and
the retained slide order. Native export and structural audits do not
constitute full accessibility certification or physical-printing qualification.

The December 18 dev8 presentation refresh passed:

- Build geometry and nonempty-note checks: **13 slides**, **13 matching HTML/PPTX
  notes**, and **68 parsed XML/relationship parts**.
- Native PowerPoint bounds: **188 text boxes**, no issues with a three-point
  font-bearing tolerance. Native PowerPoint exported **13 landscape PDF pages**
  with selectable text; every visible PowerPoint text line was retained.
- Browser: **188 text boxes**, no overflow with a three-design-pixel
  font-bearing tolerance; Home/End/arrows, notes toggling and all-13-slide print
  visibility passed. A stricter one-screen-pixel check flags the unchanged
  architecture label's font bearing, not a new SDP layout issue.
- Skill accessibility audit: **no issues**. Browser text/background contrast
  checks passed; these structural and sampled-background checks are not full
  accessibility certification.

PowerPoint automation opened only this deck, closed it, and quit its application
only when no other presentations were open. No Fabric execution, Python library
builds, staging, commits or publication were involved.

The historical December 17 refresh passed the generator's geometry/notes checks and native
PowerPoint text bounds with a three-point font-bearing tolerance. All **11
landscape PDF pages** retain every visible PowerPoint text line; all **60
OOXML/relationship parts** parse. Browser checks found **no text-box overflow
across 162 text boxes**; Home/End/arrows, notes toggling and all-11-slide print
visibility passed. Feature slides were also inspected in native PNG renders.
Titles, reading order and decorative-shape metadata passed structural checks;
this is not full accessibility certification. No Fabric execution was involved.

Historical SDK-refresh presentation checks passed: 14 slides and notes in each output,
no browser text-box overflow across 209 text boxes, no detected text-range
collisions, Home/End/arrow navigation, notes toggling, and all-slide print CSS.
The PowerPoint accessibility metadata audit found no issues after adding title
and decorative-shape metadata to the generator. This audit is not full
accessibility certification or native PowerPoint rendering validation.

Historical presentation validation before the SDK documentation refresh:
`npm run build` passed with existing dependencies.
Both outputs contain **14 slides and 14 nonempty notes**; all **72 PowerPoint
XML/relationship parts** parse, and visible text and notes match between formats.
Browser checks found **no text-box overflow across 209 text boxes**; Home/End/
arrow navigation, notes toggling, and all-slide print visibility passed. A
text-range check flagged an approximately one-pixel intersection between the
unchanged architecture labels "Existing Livy APIs" and "Classic + High
Concurrency"; their original layout was retained. Native PowerPoint rendering
was not performed. Source and README editor diagnostics were clean.

The isolated presentation build uses PptxGenJS 4.0.1 and JSZip 3.10.1, with a scoped
image-size 2.0.3 override. JSZip adds PowerPoint accessibility metadata after
generation. The deck uses editable text/shapes and notes rather
than image-loading APIs; revalidate image handling before introducing images
or changing dependencies.
