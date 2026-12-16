# Fabric Spark Livy Connect presentation

A 9-slide, approximately 9-11 minute presentation for developers and leaders,
organized around current capabilities and their runtime requirements.

**Current qualification, December 12, 2026:** `livy_client="sdk"` remains the
default; the recorded full offline acceptance passed **3,868 tests** with the
SDK installed and required. The separate December 11 live repeat passed
**43 SDK and 43 custom cases**, with one expected incompatible-runtime skip per
backend, plus **46 expanded example/check/cleanup stages**. All 14 Python entry
points and the SQL example ran; owned-resource cleanup completed.
Hosted release-revision results remain unverified here. Historical evidence
below is explicitly labeled, not added to current totals.
See [current validation](../../docs/development.md#current-validation).

- **[View PDF on GitHub](Fabric-Spark-Livy-Connect.pdf):** all 9 slides, with selectable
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
python -m pip install .\dist\fabric_spark_livy_connect-1.0.1.dev3-py3-none-any.whl
python -m pip check
```

Other dependencies still download from the configured index; this is not a
complete offline bundle. The connector's `1.0.1.dev3` development handoff is not an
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

The nine-slide visual design is shared by all three formats. Slides 1-7 cover
the developer workflow, architecture, value, and session modes; slide 8 covers
catalog/readers, and slide 9 closes with a focused pilot. The capability reference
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
- **Classic reuse and High Concurrency:** explicit healthy classic warm reuse,
  or HC with an owned allocation and isolated REPL per client. Fabric controls
  shared compute and packing; matching optional tags do not guarantee affinity.
  HC rejects classic reuse and never uses the classic session cache.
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
- Persistent example mutations require `allow_writes=True`, a dedicated
  namespace, and UUID-based names. There is no speculative cleanup after a failed
  or uncertain mutation. Optional `run_persistent_lifecycle(...,
  column_mapping=True)` creates only a new UUID-named Delta table with name
  column mapping and reader/writer protocols **2/5**; it never upgrades an
  existing table.

## Verification and runtime qualification

### Current qualification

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

Local qualification is **Windows/Python 3.13.17**. Azure CLI and supplied-token
paths were exercised, not every identity registration. Passing hosted SDK
**Windows/Linux x Python 3.11-3.13** results for the release revision remain
unverified here; other identity/provider combinations and sustained load/cost qualification
remain separate. Baseline/custom-backend evidence does not certify SDK behavior
on untested platforms.

Private integration is complete. A separate local independent-history candidate
was prepared but not published; these later edits require a fresh reviewed
snapshot. SDK redistribution approval, release-version selection, verified hosted
results and public setup remain gates in the [release policy](../../RELEASE.md).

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
Export all 9 visible slides, not speaker-note pages; preserve selectable text
and document structure tags. The current PDF uses native PowerPoint export.
The browser's **Print / PDF** button is an alternative; verify all-slide print
layout and page size if using it. `npm run build` alone does not refresh the PDF.

The generator checks slide bounds and nonempty notes. Validate that both outputs
contain **9 slides and 9 notes**, and that PowerPoint XML/relationship parts
parse. Browser checks should cover text fit, navigation, notes, and print layout.
The build also marks visible PowerPoint titles for screen readers, places them
first in reading order, and marks non-text decorative shapes; these metadata
changes do not alter the visible slide design.
These presentation checks do not execute connector tests or contact Fabric.
Check the exported PDF for 9 landscape pages, readable non-clipped text, and
the retained slide order. Native export and structural audits do not
constitute full accessibility certification or physical-printing qualification.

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
