import { writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import JSZip from "jszip";
import pptxgen from "pptxgenjs";

const directory = dirname(fileURLToPath(import.meta.url));
const W = 1280;
const H = 720;
const FONT = "Segoe UI";
const MONO = "Consolas";
const mint = "52E0B6";
const blue = "91B9FF";
const purple = "C9B5F5";
const themes = {
  dark: { bg: "0C1626", ink: "F4F8FC", muted: "AABDD3", card: "15263B", line: "30465F", accent: mint },
  light: { bg: "F3F6F9", ink: "152B42", muted: "4F667D", card: "FFFFFF", line: "D9E3EC", accent: "087C65" },
};
const slides = [];

function shape(s, kind, x, y, w, h, fill, line = fill, extra = {}) {
  s.items.push({ kind, x, y, w, h, fill, line, ...extra });
}

function text(s, x, y, w, h, value, size = 24, extra = {}) {
  s.items.push({
    kind: "text", x, y, w, h, value, size, color: s.theme.ink,
    font: FONT, bold: false, align: "left", lineHeight: 1.16, ...extra,
  });
}

function slide(section, title, subtitle, notes, theme = "light") {
  notes = `Dev8 capability refresh, December 18, 2026. Evidence reference, not the spoken talk track:
Microsoft Fabric Livy SDK is the default (livy_client="sdk"); livy_client="custom" is an explicit fresh-session fallback, never automatic retry. Install the separate SDK first and verify both wheels against dist/SHA256SUMS. This community preview is not an official Microsoft release.
Dev8 adds opt-in Spark Declarative Pipelines (SDP) through the existing Fabric Livy driver, with no hosted Connect server. allow_pipelines=False by default; dedicated classic only, incompatible with reattach. Python @dp definitions and SQL pipeline definitions create same-lakehouse Delta datasets on a schema-enabled lakehouse; reads can span schemas. run_pipeline(spark, spec) borrows the session; spark-pipelines init/run/dry-run owns and closes its run session. No detached runs or cross-lakehouse dataset writes.
SDP streaming tables, finite-trigger Structured Streaming (allow_streaming), and native Fabric Kafka streaming tables (allow_fabric_streaming_tables=False by default, normal mode) are distinct. FabricKafka CREATE/REFRESH through Livy is blocked by MLV_STREAMING_INVALID_CONNECTION; failed CREATE can leave a draft. Issue 25 tracks the backend blocker; issue 26's connector support was implemented by public PR 27, not a backend fix.
Historical dev7 installed-wheel live evidence recorded 72 passes and one expected runtime-profile skip per backend (custom combines initial and recovery runs). It does not qualify dev8. No new dev8 live tests were run: the user explicitly prohibited them. Offline/CI qualification is separate; no new counts are claimed here.
Historical dev4 and December 11/12 totals remain in the presentation guide, not additive totals. Rebuilding slides does not run Fabric or authorize publication. Source/evidence: docs/api-guide.md and docs/development.md#current-validation.

` + notes;
  const s = { section, title, notes, theme: themes[theme], items: [] };
  slides.push(s);
  shape(s, "rect", 64, 42, 32, 5, s.theme.accent);
  text(s, 108, 32, 900, 28, section.toUpperCase(), 14, { bold: true, color: s.theme.muted });
  text(s, 64, 88, 1152, 126, title, 50, { bold: true, lineHeight: 1.08, title: true });
  if (subtitle) text(s, 64, 215, 1152, 50, subtitle, 23, { color: s.theme.muted });
  shape(s, "rect", 64, 676, 1152, 1, s.theme.line);
  text(s, 64, 689, 750, 21, "FABRIC SPARK LIVY CONNECT  /  CURRENT CAPABILITIES", 11, { color: s.theme.muted });
  text(s, 1136, 686, 80, 25, String(slides.length).padStart(2, "0"), 14, {
    color: s.theme.muted, align: "right",
  });
  return s;
}

function card(s, x, y, w, h, label, heading, body, accent = s.theme.accent) {
  shape(s, "roundRect", x, y, w, h, s.theme.card, s.theme.line);
  shape(s, "rect", x + 24, y + 25, 28, 4, accent);
  text(s, x + 24, y + 44, w - 48, 25, label.toUpperCase(), 13, { bold: true, color: accent });
  text(s, x + 24, y + 81, w - 48, 77, heading, 29, { bold: true, lineHeight: 1.08 });
  text(s, x + 24, y + 174, w - 48, h - 188, body, 21, { color: s.theme.muted });
}

function footnote(s, value) {
  text(s, 64, 630, 1152, 34, value, 14, { color: s.theme.muted });
}

function code(s, x, y, w, h, label, value, accent = blue, fontSize = 19) {
  const compact = h < 100;
  const dense = h >= 100 && h <= 120;
  shape(s, "roundRect", x, y, w, h, "111F32", "30465F");
  text(s, x + 24, y + (compact ? 10 : dense ? 12 : 18), w - 48, compact ? 20 : 24, label, 13, { color: accent, bold: true });
  text(s, x + 24, y + (compact ? 36 : dense ? 40 : 56), w - 48, h - (compact ? 44 : dense ? 50 : 66), value, fontSize, {
    color: "F0F5FB", font: MONO, lineHeight: 1.28,
  });
}

{
  const s = slide(
    "Developer simplicity. Platform leverage.",
    "Fabric Spark\nLivy Connect",
    "",
    `Open with the promise: bring a familiar Spark Connect developer experience to Fabric without deploying a separate Spark Connect server tier.
This is a preview client-side connector, built on the real OSS Spark Connect Python client. For supported batch workloads, the message is two lines of change: the session import and session creation. Supported downstream Spark transformation logic can remain unchanged. This does not promise that arbitrary Spark or Databricks-specific applications migrate in two lines; target, credentials, dependencies, and workload compatibility remain prerequisites.
The leadership story is reuse: existing Fabric Spark execution and Livy APIs do the remote work. The connector now uses Microsoft's Fabric Livy SDK by default for API operations, while retaining its own translation, ownership and safety policies. We are not asking for a new remotely hosted gateway, server fleet, or Fabric platform modification.
Both existing Livy modes matter: classic sessions, with optional healthy warm reuse across matching runs, and opt-in High Concurrency, with per-client REPL isolation and Fabric-controlled compute packing.
Current capabilities include opt-in Spark Declarative Pipelines, Fabric materialized lake view SQL (FMLV), opt-in finite-trigger Structured Streaming, bounded SQL pass-through, schema and typed results, local DataFrames, catalog/readers, batch analytics/writes and session modes. Native Fabric Kafka streaming-table support is separate and currently backend-blocked through Livy. The client is pinned to 4.1.1 for Fabric Runtime 2.0 (Spark 4.1, Python 3.13). These opt-ins retain separate compatibility and ownership limits.
This presentation is intended for a mixed engineering and leadership audience, approximately 12-14 minutes.
Source: README.md introduction; docs/api-guide.md#supported-scope; docs/api-guide.md#how-it-works.`,
    "dark",
  );
  text(s, 64, 281, 660, 116, "Familiar Spark.\nBuilt on Fabric.", 42, { color: mint, bold: true });
  text(s, 64, 420, 640, 100, "SQL + batch + FMLV + SDP.\nStreaming paths, distinct opt-ins.", 26);
  text(s, 64, 569, 630, 46, "No additional Spark Connect server tier.", 24, { color: s.theme.muted });
  shape(s, "ellipse", 850, 130, 304, 304, "transparent", "30465F", { lineWidth: 2 });
  shape(s, "ellipse", 892, 172, 220, 220, "transparent", "366979", { lineWidth: 2 });
  shape(s, "roundRect", 786, 258, 370, 113, "20374D", "416477");
  text(s, 816, 278, 310, 72, "Your Spark code", 33, { bold: true, align: "center" });
  shape(s, "roundRect", 806, 389, 330, 95, "163D3D", "397F72");
  text(s, 830, 403, 282, 36, "Existing Fabric Livy", 25, { color: mint, bold: true, align: "center" });
  text(s, 820, 447, 302, 25, "Classic + High Concurrency", 17, { align: "center" });
  shape(s, "roundRect", 826, 502, 290, 86, "15263B", "30465F");
  text(s, 840, 520, 262, 50, "Fabric Spark", 28, { bold: true, align: "center" });
}

{
  const s = slide(
    "The developer promise",
    "Two lines of change.\nKeep supported Spark logic.",
    "The session import + session creation. Three familiar entry points.",
    `This is the most important slide. Each panel contains two executable lines: a session import and session creation. These are alternatives in separate compatible environments, not three sessions to create in one script.
OSS Spark Connect: import SparkSession and use its remote builder to address an existing authorized Spark Connect server.
Databricks Connect: import DatabricksSession and call builder.getOrCreate(), assuming externally configured authentication and a compatible compute profile. For example, DATABRICKS_CONFIG_PROFILE selects a profile containing authentication settings and cluster_id, as documented in the official source below. Never embed or display tokens in the example. The abbreviated example does not eliminate Databricks prerequisites or imply Databricks-specific APIs work on Fabric.
Fabric: import FabricSparkSession as SparkSession, then construct it with an application-defined fabric_options mapping. It includes workspace_id=WORKSPACE and lakehouse_id=LAKEHOUSE, and can include environment_id=ENVIRONMENT, authentication="azure-cli", and the explicit session-mode options shown on slide seven. This is preconfigured application data, not an extra library API or a way around credentials.
WORKSPACE, LAKEHOUSE, and ENVIRONMENT are valid existing target UUIDs, not credentials. environment_id selects an existing published Fabric Environment. Azure CLI authentication requires an authorized CLI sign-in already available. Other supported credentials are explicit constructor arguments.
The rest of the supported Spark Connect application can keep its DataFrame, Column, functions, SQL, and action code. This is not a claim that every classic PySpark or OSS Connect API is currently supported.
Install this package and its pinned pyspark-client 4.1.1 in a clean environment; do not mix competing pyspark namespace distributions. The target is Fabric Runtime 2.0 with Spark 4.1 and Python 3.13. Local Python >=3.11 remains supported for non-UDF use; Python execution requires matching remote Python 3.13 major/minor.
Sources: README.md quick start; docs/installation.md authentication/configuration; docs/api-guide.md; official Databricks Connect for Python cluster configuration (https://docs.databricks.com/aws/en/dev-tools/databricks-connect/cluster-config); src/fabric/spark/livy/connect/session.py.`,
  );
  code(s, 64, 279, 1152, 110, "OSS SPARK CONNECT  /  EXISTING SERVER", [
    "from pyspark.sql.connect.session import SparkSession",
    'spark = SparkSession.builder.remote("sc://server:15002").getOrCreate()',
  ].join("\n"), blue, 21);
  code(s, 64, 396, 1152, 110, "DATABRICKS CONNECT  /  CONFIGURED AUTH + COMPUTE PROFILE", [
    "from databricks.connect import DatabricksSession",
    "spark = DatabricksSession.builder.getOrCreate()",
  ].join("\n"), purple, 21);
  code(s, 64, 513, 1152, 110, "FABRIC SPARK LIVY CONNECT  /  OPTIONS SHOWN ON SLIDE 7", [
    "from fabric.spark.livy.connect import FabricSparkSession as SparkSession",
    "spark = SparkSession(**fabric_options)",
  ].join("\n"), mint, 21);
  footnote(s, "Databricks: configured profile / auth / compute assumed. Fabric: targets + credentials required. Supported batch subset only.");
}

{
  const s = slide(
    "The code you keep",
    "Same DataFrames. Same expressions.\nSame transformation logic.",
    "The real OSS Spark Connect client still builds your plans.",
    `The code in this panel is shared application logic; it does not need a Fabric-specific DataFrame API.
The functions import remains the OSS Connect functions import. Table access, filtering, grouping, aggregation, sorting, and show use familiar APIs.
The named table in this example is the existing sf1.store_sales table used by the repository's customer analysis examples. It must exist in the selected target and be accessible to the caller. examples/customer_analysis.py previews SELECT * FROM sf1.store_sales before running the summary.
DataFrames are upstream client objects. The adapter validates and translates supported plans rather than reimplementing every public method.
Keep normal explicit session cleanup, preferably a context manager or stop in a finally block. This is particularly important when demonstrating reuse across processes.
For a table-independent live demo, use batch_analytics.py or pyspark_multiple.py rather than assuming an audience workspace contains the customer-summary table.
Sources: examples/customer_summary_pyspark.py; examples/customer_analysis.py; docs/api-guide.md#dataframe-api-equivalent.`,
  );
  code(s, 64, 282, 827, 343, "UNCHANGED APPLICATION CODE", [
    "from pyspark.sql.connect import functions as F",
    "",
    "summary = (",
    '    spark.table("sf1.store_sales")',
    '    .filter(F.col("ss_sales_price") > 100)',
    '    .groupBy("ss_customer_sk")',
    '    .agg(F.sum("ss_sales_price").alias("total_amount"))',
    '    .orderBy(F.col("total_amount").desc())',
    ")",
    "summary.show()",
  ].join("\n"), mint, 18);
  [["01", "Familiar APIs", "Keep the Spark vocabulary."],
    ["02", "Familiar logic", "Keep supported transformations."],
    ["03", "Familiar workflow", "Code and debug locally."]].forEach(([n, h, b], i) => {
    const y = 304 + i * 104;
    text(s, 925, y, 50, 29, n, 19, { color: s.theme.accent, bold: true });
    text(s, 925, y + 31, 291, 34, h, 25, { bold: true });
    text(s, 925, y + 69, 291, 32, b, 16, { color: s.theme.muted });
  });
  footnote(s, "Existing data, permissions, and supported operations still apply. Close the session normally when finished.");
}

{
  const s = slide(
    "Common developer scenarios",
    "Built for everyday batch workflows.",
    "Explore, transform, analyze, and write with a familiar client experience.",
    `Present this as useful breadth, not as a count of every Spark API.
The enabled profile includes SQL SELECT, logical Fabric catalog discovery, remote CSV/JSON/Parquet/text readers, table-based transformations, joins and windows, supported schema and explain requests, bounded rows/pandas/Arrow results, small local DataFrames, and validated batch writes.
Analytics include rand, sequence, create_map/map, element_at, sha2, multi-output generator aliases, broadcast hints, and five mutable SQLConf keys. Session views and a validated lifecycle-DDL subset support intermediate results and table management. Slides eight through ten group these capabilities and their safety boundaries.
Debugger-safe mode uses a managed helper process for the local bridge. Logging and Log Explorer support diagnosis without changing remote execution semantics. Owned cache/checkpoints and selected stateless ML support reusable batch computations; serialized Python/pandas execution requires explicit opt-in and runtime compatibility.
Write coverage includes V1, all six V2 operations, merge, and supported SQL writes. Remote provider, catalog, permissions, and runtime support still determine which combinations work.
Small local createDataFrame inputs default to 10,000 rows and 1 MiB of serialized Arrow. Typed client results have their own unchanged 10,000-row and 1,000,000-byte defaults; execution_timeout defaults to 600 seconds. These limits fail explicitly and do not truncate remote write inputs.
Typed Arrow responses are normalized to one record batch for client 4.1.1's per-response row-count contract. Schema, rows, and byte bounds are preserved; this is not incremental retrieval or relaxed result validation.
Larger workloads can explicitly set max_result_rows=100_000, max_result_bytes=16 * 1024 * 1024, and execution_timeout=1800 on the constructor. These are supported overrides, not new defaults or service limits. Both result limits still apply, with encoding overhead and in-memory buffering; the independent display/local-input limits and request_timeout do not change. HC uses the same bounded result path, not native binary Arrow or incremental retrieval.
Do not turn this into a gap inventory. The purpose is to connect the current implementation to common client-side batch development needs.
Sources: docs/api-guide.md DataFrame, local-data and batch-write contracts.`,
  );
  const cards = [
    ["SQL + CATALOG", "Discover and query", "Logical namespaces,\nmetadata and SELECT"],
    ["TRANSFORM", "Shape and combine", "Joins, windows, generators,\nexpressions and broadcast"],
    ["REMOTE FILES", "Read in Fabric", "CSV, JSON, Parquet, text;\noptions, schema, inference"],
    ["SCHEMA + RESULTS", "Bring results local", "Schema and typed rows,\npandas and Arrow"],
    ["LOCAL INPUT", "Start with small data", "Python, pandas,\nNumPy and Arrow inputs"],
    ["VIEWS + BATCH OUTPUT", "Manage views and tables", "Session views, scoped DDL,\nand supported batch writes"],
  ];
  cards.forEach(([label, title, body], i) => {
    const x = 64 + (i % 3) * 392;
    const y = 281 + Math.floor(i / 3) * 166;
    shape(s, "roundRect", x, y, 368, 146, s.theme.card, s.theme.line);
    text(s, x + 22, y + 17, 324, 23, label, 12, { bold: true, color: s.theme.accent });
    text(s, x + 22, y + 48, 324, 35, title, 25, { bold: true });
    text(s, x + 22, y + 91, 324, 50, body, 19, { color: s.theme.muted });
  });
  footnote(s, "Debugger-safe mode + logging. Typed results: 10,000 rows / 1,000,000 bytes; execution timeout: 600s. Overrides supported.");
}

{
  const s = slide(
    "Architecture",
    "A new client experience.\nNot a new server tier.",
    "Connector + SDK dependency. Existing Fabric execution.",
    `Read the diagram left to right. Your Python application uses the real OSS Connect client. An automatically managed local adapter accepts supported plans and translates them into ordinary PySpark.
The connector's LivyClient remains the execution/ownership coordinator. SdkLivyService invokes Microsoft Fabric Livy SDK session, statement and HC APIs instead of the custom Requests transport. The SDK calls existing Fabric Livy APIs, which execute on existing Fabric Spark capacity and access the authorized lakehouse/storage.
The SDK is a separate installed dependency, not copied into our package. The default is livy_client="sdk". Explicit custom mode creates a fresh session only after uncertain work is reconciled; there is no silent fallback or statement replay. Missing SDK dependencies produce an explicit error.
There is still a small local protocol bridge; it is packaged with the connector and is not a separately deployed hosted Spark Connect server. Debugger-safe mode can move that same local bridge into a managed helper process.
The OSS client talks to the local bridge using Spark Connect protocol messages over authenticated loopback gRPC. The adapter-to-Fabric hop is HTTPS to Livy, not a remote Spark Connect endpoint. Simulated local gRPC validation is distinct from live Fabric checks. Catalog metadata follows SQL/Livy discovery of logical Fabric namespaces; it is not a separate catalog service or a guarantee of arbitrary provider support.
Nothing is installed into Fabric as a custom remote adapter, and no new remote listener or Fabric platform modification is required.
Authentication and permissions remain real deployment prerequisites. The architecture reuses the existing remote execution path rather than creating a parallel one.
Opt-in high_concurrency=True changes acquisition and routing, not the local bridge architecture. Each client owns one new HC allocation and isolated REPL; Fabric controls whether compatible clients share Spark compute. An optional session_tag requests packing, not guaranteed affinity or an authorization boundary. REPL variables are isolated, but storage and compute capacity are shared. Parallel work is across clients; actions within one client remain serialized.
Sources: README.md introduction; docs/api-guide.md#how-it-works.`,
  );
  shape(s, "roundRect", 64, 285, 552, 279, s.theme.card, s.theme.line);
  shape(s, "roundRect", 720, 285, 496, 279, s.theme.card, s.theme.line);
  text(s, 89, 306, 495, 26, "DEVELOPER MACHINE  /  CONNECTOR + SDK", 14, { color: s.theme.accent, bold: true });
  text(s, 745, 306, 445, 26, "EXISTING MICROSOFT FABRIC", 14, { color: s.theme.accent, bold: true });
  shape(s, "roundRect", 89, 351, 502, 61, "EAF3F2", "C5DEDA");
  text(s, 110, 363, 460, 43, "Your Python application", 25, { bold: true, align: "center" });
  shape(s, "roundRect", 89, 438, 228, 89, "EAF0FA", "CEDCED");
  text(s, 102, 453, 202, 64, "OSS Connect\nclient", 23, { bold: true, align: "center" });
  shape(s, "chevron", 329, 466, 27, 27, s.theme.accent);
  text(s, 317, 418, 51, 19, "gRPC", 12, { align: "center", color: s.theme.muted });
  shape(s, "roundRect", 369, 438, 222, 89, "E4F5EE", "C5DEDA");
  text(s, 381, 453, 198, 64, "Bridge + SDK\nLivy backend", 23, { bold: true, align: "center" });
  shape(s, "chevron", 647, 438, 44, 44, s.theme.accent);
  text(s, 619, 395, 100, 31, "HTTPS", 15, { align: "center", color: s.theme.muted });
  shape(s, "roundRect", 745, 351, 446, 62, "E4F5EE", "C5DEDA");
  text(s, 762, 355, 412, 31, "Existing Livy APIs", 25, { bold: true, align: "center" });
  text(s, 762, 387, 412, 23, "Classic + High Concurrency", 17, { align: "center", color: s.theme.muted });
  shape(s, "roundRect", 745, 438, 212, 89, "EAF0FA", "CEDCED");
  text(s, 758, 453, 186, 64, "Fabric Spark\nexecution", 23, { bold: true, align: "center" });
  shape(s, "roundRect", 979, 438, 212, 89, "EAF0FA", "CEDCED");
  text(s, 992, 453, 186, 64, "Lakehouse /\nOneLake", 23, { bold: true, align: "center" });
  text(s, 64, 588, 1152, 43, "Microsoft Fabric Livy SDK by default; custom transport only when selected.", 25, {
    bold: true, align: "center", color: s.theme.accent,
  });
}

{
  const s = slide(
    "Leadership value",
    "Reuse code. Reuse compute.\nAvoid another service tier.",
    "Existing Livy investment. SDK-backed connector. No Fabric platform changes.",
    `The cost argument is architectural, not a fabricated savings estimate.
Development: avoid building and integrating a separately hosted Spark Connect server path for this supported workload profile.
Operations: avoid adding that extra service to deployment, monitoring, patching, incident response, and scaling processes.
Maintenance: avoid another server component and its release/upgrade lifecycle.
Infrastructure: avoid provisioning a dedicated additional Spark Connect server fleet or hosted gateway tier.
Developer value: retain supported Spark transformations instead of rewriting every workload around a new DataFrame API. This is a supported subset, not arbitrary Spark or Databricks feature parity.
Classic value: livy_session_reuse=True lets matching later clients retain warm remote Spark state after healthy clean close, avoiding a forced fresh context for every script. Retained state may include runtime settings and session views; do not assume a blank session. This is not a measured startup-time guarantee, concurrent sharing of the classic lease, or recovery of failed operations.
HC value: high_concurrency=True gives each client its own isolated REPL while Fabric can pack compatible allocations on existing shared compute. Fabric controls eligibility, capacity, and lifetime; neither physical co-location nor cost/throughput improvements are guaranteed.
Environment value: environment_id selects an existing published Fabric Environment so clients can use its remote runtime configuration consistently. It does not copy local packages, upload dependencies, or certify every package/provider combination.
One automatically managed local bridge keeps deployment client-side. Ownership-aware cleanup deletes only the client's classic session or HC allocation as appropriate, with explicit errors instead of silently hiding uncertain cleanup.
Existing Fabric capacity is still consumed. The connector itself requires engineering, compatibility work, validation, and support. We are avoiding the additional server tier, not claiming all costs disappear.
Invite leaders to evaluate these avoided work categories against their own architecture and operating model; do not quote percentages or dollar savings without measurement.
Source: docs/api-guide.md#how-it-works; docs/sessions.md ownership boundaries.`,
    "dark",
  );
  [
    ["SUPPORTED CODE", "Keep your\nSpark logic", "Retain supported\ntransformations.\nNo new DataFrame\nAPI.", mint],
    ["CLASSIC WARM REUSE", "Keep a warm\nSpark context", "Reuse healthy state\nacross matching runs.\nOpt in explicitly.", blue],
    ["HIGH CONCURRENCY", "Isolate REPLs.\nShare compute.", "One REPL per client.\nFabric controls packing\non shared compute.", purple],
    ["ENVIRONMENTS", "Use published\nconfiguration", "Select a published\nFabric Environment.", "FFD29A"],
  ].forEach(([label, h, b, accent], i) => card(s, 64 + 294 * i, 284, 270, 312, label, h, b, accent));
  footnote(s, "Avoids an additional server tier, not all cost: Fabric capacity and connector engineering/support remain.");
}

{
  const s = slide(
    "Both Fabric Livy modes",
    "Classic warm reuse.\nHigh Concurrency isolation.",
    "Both select an existing published Fabric Environment with environment_id.",
    `Install the approved SDK wheel first, then the connector wheel from dist into a dedicated Python environment. Verify both hashes against dist/SHA256SUMS. Other dependencies resolve from your configured package index. This public repository preview is not a PyPI publication or official Microsoft release; the SDK remains an engineering candidate. Provide an authorized identity and Fabric target before creating a session.
Both constructor examples omit livy_client and therefore use the default SDK backend. The backend selector is independent of classic versus HC mode. Select livy_client="custom" only for an intentional fallback on a new session after reconciling uncertain work; never automatically replay an ambiguous operation.
Classic defaults to high_concurrency=False and livy_session_reuse=False. Close deletes the owned classic session.
The two constructor panels are alternative clients, not a combined mode. Import FabricSparkSession from fabric.spark.livy.connect before either example. WORKSPACE, LAKEHOUSE, ENVIRONMENT, and TAG are application variables; ENVIRONMENT identifies an existing published Fabric Environment and TAG is an optional nonblank packing tag. Use the constructor keywords as the fabric_options mapping in slide two if using that compact form. Neither example uploads local packages. Both use default Azure CLI authentication and require an authorized sign-in. Omit environment_id to use the default configuration.
Classic reuse is a constructor-only bool, False by default. Set livy_session_reuse=True explicitly; the legacy LIVY_SESSION_REUSE environment variable is ignored. Only healthy remote work followed by clean closure publishes a reusable session ID. Failed or uncertain Livy contexts are deleted instead, even with reuse enabled. A Python exception outside Livy does not by itself make successful remote work unhealthy. Retained remote state can consume capacity and may include SQLConf settings and session views; do not assume a blank session. This is not process-restart operation recovery.
For HC, pass high_concurrency=True and optionally session_tag="sales-analytics". Each client gets one owned allocation and isolated REPL; Fabric controls shared compute and packing. Matching tags do not guarantee the same compute, restore prior REPL state, or create a security boundary. HC rejects livy_session_reuse=True and allow_streaming=True. Any classic session that started a stream is never warm-retained, even after termination.
Always close using a context manager or stop() in finally. HC close attempts best-effort cancellation of known unfinished work, then deletes only the owned allocation, never the underlying shared Spark session. Public cancellation remains unsupported.
The Fabric session finalizer deliberately does not close resources. Explicit stop/context exit is the supported cleanup path. Client 4.1.1 fixes the upstream release-executor reentrancy defect observed with 4.0.1, but that does not remove explicit cleanup or resource-ownership requirements.
Transient owned classic-session or HC-allocation DELETE failures have bounded retries within the request_timeout cleanup budget (30 seconds by default). Creation, statement submission, and HC cancellation POSTs are never automatically replayed. Authentication, permanent HTTP, and HTTPS-verification failures are not retried. Cleanup failures surface; release acknowledgement is not proof of compute reclamation or transaction rollback.
When a normal context-manager body and cleanup both fail, both errors are preserved, operation first and cleanup second. Normally the result is ExceptionGroup; a body interruption such as KeyboardInterrupt can require BaseExceptionGroup. A single failure keeps its normal type. Inspect both errors: a cleanup error does not identify the original workload failure.
Sources: docs/sessions.md; docs/troubleshooting.md#session-cleanup-and-troubleshooting.`,
  );
  text(s, 64, 280, 556, 37, "Classic: warm state across runs", 27, { bold: true, color: s.theme.accent });
  text(s, 644, 280, 572, 37, "HC: isolated REPL, shared compute", 27, { bold: true, color: s.theme.accent });
  text(s, 64, 322, 556, 26, "Match an existing healthy context; opt in to reuse.", 18, { color: s.theme.muted });
  text(s, 644, 322, 572, 26, "One owned allocation per client; Fabric controls packing.", 18, { color: s.theme.muted });
  code(s, 64, 354, 556, 241, "CLASSIC  /  CONSTRUCTOR-ONLY WARM REUSE", [
    "spark = FabricSparkSession(",
    "    workspace_id=WORKSPACE,",
    "    lakehouse_id=LAKEHOUSE,",
    "    environment_id=ENVIRONMENT,",
    "    livy_session_reuse=True,",
    ")",
  ].join("\n"), blue, 18);
  code(s, 644, 354, 572, 241, "HIGH CONCURRENCY  /  CLASSIC REUSE DEFAULTS TO FALSE", [
    "spark = FabricSparkSession(",
    "    workspace_id=WORKSPACE,",
    "    lakehouse_id=LAKEHOUSE,",
    "    environment_id=ENVIRONMENT,",
    "    high_concurrency=True, session_tag=TAG,",
    ")",
  ].join("\n"), mint, 18);
  text(s, 64, 604, 556, 25, "Warm state may retain settings/views; unhealthy work blocks reuse.", 16, { color: s.theme.muted });
  text(s, 644, 604, 572, 25, "Close releases only this allocation, never shared compute.", 17, { color: s.theme.muted });
  footnote(s, "Both examples use the SDK default. Classic reuse / HC default to False. Always close; cleanup errors surface.");
}

{
  const s = slide(
    "Catalog + readers",
    "Find the namespace.\nRead where the data lives.",
    "Logical Fabric metadata through SQL/Livy; remote batch file readers.",
    `Catalog discovery uses the logical Fabric namespace exposed through SQL/Livy. Do not infer the business namespace from the physical Spark catalog or promise arbitrary catalog-provider support.
The supported Catalog API surface includes listDatabases, listTables, listCatalogs, getDatabase, databaseExists, getTable, listColumns, listFunctions, getFunction, functionExists, currentDatabase, currentCatalog, setCurrentDatabase, tableExists, and dropTempView.
The validated SQL subset includes SHOW CATALOGS, SHOW SCHEMAS, SHOW DATABASES, SHOW TABLES, SHOW VIEWS, SHOW COLUMNS, SHOW CREATE TABLE, SHOW TBLPROPERTIES, SHOW PARTITIONS, SHOW FUNCTIONS, and SHOW TABLE EXTENDED. These are validated forms, not unrestricted Spark SQL grammar. Namespace USE and plain CREATE SCHEMA or CREATE DATABASE are supported. Namespace creation is a mutation and requires an authorized target; it is not discovery.
Remote CSV, JSON, Parquet, and text readers support options, explicit schema, inference, and multiple paths. Paths must be visible and authorized from Fabric.
The benchmark harness requires trusted expected answers. Merely running a query or producing rows is not acceptance. Delta writes are explicitly opt-in and require a dedicated authorized target.
Examples: catalog_discovery.py, catalog_queries.py, catalog_sql.py, and catalog_metadata.py cover discovery and metadata. milestone1_analytics.py covers analytics and trusted-answer benchmark workflows. Inspect example-specific prerequisites before running.
The current broad live rerun covers writes, readers, metadata, and lifecycle. This is not full trusted-answer acceptance for all 22 TPC-H queries, 17 coffee queries, and 3 CTAS cases; that acceptance remains pending.
Sources: docs/api-guide.md#supported-scope; docs/development.md#current-validation; the named examples.`,
  );
  card(s, 64, 282, 556, 300, "CATALOG + SQL", "Discover logical namespaces", "Catalog lists, metadata, existence checks.\nValidated SHOW forms + namespace USE.\nPlain CREATE SCHEMA / DATABASE.");
  card(s, 644, 282, 572, 300, "REMOTE READERS", "Read files in Fabric", "CSV / JSON / Parquet / text.\nOptions, schema, inference, multiple paths.\nBenchmark answers must be trusted.");
  shape(s, "roundRect", 64, 589, 1152, 36, "EAF0FA", "CEDCED");
  text(s, 85, 596, 1110, 27, "Live-verified readers and metadata. Remote paths and permissions remain prerequisites.", 19, { bold: true });
  footnote(s, "Remote access, permissions and runtime/provider requirements apply.");
}

{
  const s = slide(
    "Fabric materialized lake views",
    "FMLV through Spark SQL.\nCreate. Refresh. Inspect.",
    "Native Fabric lifecycle and lineage; no notebook deployment through this connector.",
    `Introduce Fabric materialized lake views, abbreviated FMLV here and MLV in the API guide. The connector supports native SQL create, replace, refresh, inspect, rename and drop on a schema-enabled lakehouse with a compatible Fabric runtime and permissions.
The code assumes an existing authorized dbo.orders table with product and quantity columns; it creates a persistent dbo.totals view and then refreshes it. These are billable mutations, not a read-only demo. Use materialized_lake_views_validation.py --allow-writes for UUID-generated source data, exact aggregate checks and scoped cleanup instead of running this against business objects.
Constraints, refresh hints, partitions and the documented OneLake_Files subset are supported. Incremental refresh needs source change data feed; file ingestion needs an absolute OneLake URI and FULL refresh. Fabric performs semantic checks, refresh and lineage.
This support does not run notebook @fmlv decorators or manage refresh schedules/REST lineage jobs. It does not need allow_streaming=True. SQL mutations run eagerly once; do not retry an uncertain result.
Sources: docs/api-guide.md#fabric-materialized-lake-views; docs/examples.md.`,
  );
  code(s, 64, 284, 694, 312, "FMLV SQL  /  EXISTING SOURCE + NEW VIEW", [
    'spark.sql("""',
    "CREATE MATERIALIZED LAKE VIEW dbo.totals AS",
    "SELECT product, SUM(quantity) AS quantity",
    "FROM dbo.orders GROUP BY product",
    '""")',
    'spark.sql("""',
    "REFRESH MATERIALIZED LAKE VIEW dbo.totals",
    '""")',
  ].join("\n"), blue, 19);
  card(s, 782, 284, 434, 312, "NATIVE FABRIC", "Fabric owns\nrefresh + lineage", "Schema-enabled lakehouse.\nPermissions + capable runtime.\nSQL runs eagerly, once.\nNo @fmlv notebook decorator.");
  footnote(s, "Demo safely: materialized_lake_views_validation.py --allow-writes uses generated data and verified cleanup.");
}

{
  const s = slide(
    "Finite-trigger Structured Streaming",
    "Process available data.\nResume from a checkpoint.",
    "Dedicated classic session with allow_streaming=True; no High Concurrency.",
    `Explain the deliberately bounded phase-one streaming contract. A dedicated classic client must opt in with allow_streaming=True. Only availableNow or the deprecated once trigger is supported; processingTime and continuous/default unbounded triggers stay rejected. SQL STREAM relations are pipeline-only; normal SQL pass-through does not enable them.
The code assumes that spark is already configured for streaming, dbo.orders is an authorized Delta source, dbo.orders_copy is the intended sink and CHECKPOINT is a dedicated remote path such as Files/checkpoints/orders_copy. The checkpoint must not overlap a source or sink. It belongs to this query and is not supplied by the batch checkpoint_storage_root setting.
A timed wait does not stop a query; this example explicitly stops on timeout and raises. No concurrent action should run during a wait. Healthy close stops owned active runs, then deletes the session; a session that started streaming is never warm-retained. The connector does not delete checkpoints or reattach across processes.
Show examples/structured_streaming.py for generated-data table/checkpoint restart and Parquet-to-JSON scenarios with exact results and disposable cleanup. Obtain explicit billable approval first. foreachBatch also requires trusted Python opt-in and compatible dependencies; no callback is needed for these examples.
Sources: docs/api-guide.md#structured-streaming-phase-1-opt-in; docs/examples.md.`,
  );
  code(s, 64, 284, 694, 312, "FINITE TRIGGER  /  DEDICATED REMOTE CHECKPOINT", [
    "query = (",
    '    spark.readStream.table("dbo.orders")',
    '    .writeStream.option("checkpointLocation", CHECKPOINT)',
    '    .trigger(availableNow=True).toTable("dbo.orders_copy")',
    ")",
    "if not query.awaitTermination(600):",
    "    query.stop()",
    '    raise TimeoutError("Stream timed out")',
  ].join("\n"), blue, 19);
  card(s, 782, 284, 434, 312, "EXPLICIT OPT-IN", "Finite triggers.\nOwned queries.", "availableNow / once only.\nDedicated classic; no HC.\nExplicit remote checkpoint.\nNever warm-retained.");
  footnote(s, "Demo safely: structured_streaming.py --allow-writes verifies table restart and Parquet-to-JSON output.");
}

{
  const s = slide(
    "Spark Declarative Pipelines  /  dev8",
    "Define a graph.\nRun on the Fabric driver.",
    "allow_pipelines=True; existing Livy execution, no hosted Connect server.",
    `SDP is opt-in: allow_pipelines defaults to False. The bridge validates Python and SQL definitions locally, then registers the graph with Spark 4.1's pipeline engine on the Fabric driver through one Livy statement. Events stream back during the blocking run.
Use unmodified pyspark.pipelines Python decorators such as @dp.materialized_view and @dp.table, or SQL CREATE MATERIALIZED VIEW, CREATE STREAMING TABLE and CREATE FLOW definitions. SDP materialized views are pipeline datasets, not Fabric materialized lake views; native FMLV remains spark.sql outside the pipeline.
A schema-enabled lakehouse is required. Delta datasets may target any schema in the session lakehouse; multi-schema reads are supported, including authorized cross-lakehouse reads. Cross-lakehouse dataset writes and non-Delta sinks are rejected.
run_pipeline(spark, spec) borrows the caller's existing session and never stops it. The spark-pipelines CLI supports init, run and dry-run; run commands own and close their session. Dry-run validates through the engine, not a promise of zero remote execution. Configure target, identity, remote storage and permissions first.
SDP requires a dedicated classic session, cannot combine with HC or session reattach, and does not support detached runs. Interrupt stops the run on the driver and leaves the session usable; uncertain writes are never replayed.
See examples/spark_declarative_pipelines.py and examples/sdp_pipeline. No dev8 live tests were run; user explicitly prohibited them. Sources: docs/api-guide.md#spark-declarative-pipelines-opt-in.`,
  );
  code(s, 64, 284, 694, 312, "PYTHON ENTRY POINT  /  CALLER-OWNED SESSION", [
    "from fabric.spark.livy.connect import FabricSparkSession",
    "from fabric.spark.livy.connect.pipeline_cli import run_pipeline",
    "",
    "with FabricSparkSession(",
    "    **fabric_options, allow_pipelines=True",
    ") as spark:",
    '    run_pipeline(spark, "sdp_pipeline/spark-pipeline.yml")',
  ].join("\n"), blue, 18);
  card(s, 782, 284, 434, 312, "PYTHON + SQL", "Same lakehouse.\nMultiple schemas.", "@dp decorators + SQL definitions.\nSchema-enabled; Delta datasets.\nCLI: init / run / dry-run.\nNo HC, reattach or detached runs.");
  footnote(s, "Examples: spark_declarative_pipelines.py + sdp_pipeline. New dev8 functionality is not live-qualified.");
}

{
  const s = slide(
    "Three streaming contracts",
    "Same words.\nDifferent engines and lifetimes.",
    "Independent flags default False. Never infer one opt-in from another.",
    `Distinguish these three contracts before choosing a workload. SDP CREATE STREAMING TABLE in a pipeline SQL file is Spark's graph-engine statement, backed by Delta and pipeline storage checkpoints. It is not Fabric Kafka streaming-table syntax, regardless of allow_fabric_streaming_tables.
Finite-trigger Structured Streaming uses allow_streaming=True, readStream/writeStream and explicit checkpoints. It is dedicated-classic only and session-owned; close stops owned active queries. Only availableNow and once triggers are supported.
Native Fabric Kafka streaming tables use a separate normal-mode allow_fabric_streaming_tables=True flag. CREATE and REFRESH execute outside pipelines through Fabric's parser and can start Fabric-managed ingestion that outlives close. SQL pass-through never bypasses the flag. Kafka credentials belong to a Fabric connection, not inline options.
Current Fabric Runtime 2.0 Livy CREATE/REFRESH is blocked by MLV_STREAMING_INVALID_CONNECTION, even for a connection working in a notebook. Failed CREATE can leave a draft table requiring deliberate OneLake cleanup. Use notebooks for creation/refresh until Fabric lifts the blocker; the connector can read existing tables. Do not demonstrate the Kafka mutation path or promise a fix.
Issue 25 tracks that backend blocker; issue 26 was implemented by public PR 27. Connector syntax support is not backend qualification.
No dev8 live tests were run, as explicitly prohibited. All paths retain no uncertain-write replay; no cross-lakehouse SDP dataset writes or detached pipeline runs. Sources: docs/api-guide.md#spark-declarative-pipelines-opt-in and #fabric-streaming-tables-opt-in.`,
  );
  card(s, 64, 284, 368, 312, "SDP", "Graph-engine\nstreaming tables", "allow_pipelines\nPython @dp + pipeline SQL.\nSame-lakehouse Delta datasets.\nBlocking, caller or CLI session.");
  card(s, 456, 284, 368, 312, "STRUCTURED STREAMING", "Finite-trigger\nowned queries", "allow_streaming\nreadStream / writeStream.\navailableNow / once only.\nClose stops owned queries.");
  card(s, 848, 284, 368, 312, "FABRIC KAFKA", "Backend-blocked\nthrough Livy", "allow_fabric_streaming_tables\nNormal-mode CREATE / REFRESH.\nFabric-managed ingestion.\nMay outlive session close.");
  footnote(s, "Kafka blocker: MLV_STREAMING_INVALID_CONNECTION (issue 25). Issue 26 / PR 27 adds support, not a Fabric fix.");
}

{
  const s = slide(
    "The opportunity",
    "Bring Spark Connect code\nto Fabric.",
    "",
    `Close on the combined developer and leadership proposition.
For developers: change the session import and creation, then retain supported Spark workload logic.
For leaders: use existing Livy and Fabric Spark investment instead of adding a separately hosted Spark Connect server tier.
The next step is a focused pilot, not a blanket migration promise. Download both wheels and trusted checksums without cloning, install SDK first then connector in a dedicated environment, sign in, set IDs, and run either independent DataFrame or SQL example from README.md. Azure CLI is one authentication option; interactive, client secret, client certificate and supplied-token methods are also implemented with their prerequisites.
Choose a representative supported application: batch analytics, native FMLV SQL, an SDP graph or a separately authorized finite-trigger stream. Select its runtime, published Fabric Environment and compatible Livy mode, verify outputs and measure operating implications. Keep the explicit custom fallback available, but never replay uncertain work by switching backends. Dev7's 72 passes and one expected skip per backend are historical only. Dev8 live tests were explicitly prohibited and were not run; offline/CI qualification remains separate. Do not pilot native Kafka CREATE/REFRESH as working through Livy while issue 25's backend blocker remains.
Ask: which existing client-side Spark workflow should we pilot first?
Do not suggest that Fabric capacity or connector support is free. The value is in avoiding a parallel server tier while improving access to existing execution capabilities.
Sources: README.md; docs/api-guide.md#supported-scope; docs/development.md#current-validation.`,
    "dark",
  );
  text(s, 64, 270, 1152, 100, "Not another server fleet.", 51, { bold: true, color: mint });
  [["2", "lines of change"], ["Same", "supported Spark code"], ["Both", "Classic + High Concurrency"]].forEach(([h, b], i) => {
    const x = 64 + i * 392;
    text(s, x, 406, 350, 70, h, 48, { bold: true });
    text(s, x, 487, 350, 38, b, 23, { color: s.theme.muted });
  });
  shape(s, "roundRect", 64, 571, 1152, 66, "173C3A", "397F72");
  text(s, 88, 587, 1104, 42, "Next: evaluate batch, FMLV, SDP or finite streams; Kafka remains blocked.", 25, {
    bold: true, color: mint,
  });
}

for (const [index, s] of slides.entries()) {
  for (const item of s.items) {
    if (item.x < 0 || item.y < 0 || item.x + item.w > W || item.y + item.h > H) {
      throw new Error(`Off-slide item on slide ${index + 1}: ${JSON.stringify(item)}`);
    }
    if (slides.length > 13) throw new Error("Presentation must not exceed 13 slides");
  }
  if (!s.notes.trim()) throw new Error(`Speaker notes missing on slide ${index + 1}`);
}

const pptx = new pptxgen();
pptx.layout = "LAYOUT_WIDE";
pptx.author = "Fabric Spark Livy Connect";
pptx.subject = "Developer simplicity and reuse of the existing Fabric Livy investment";
pptx.title = "Fabric Spark Livy Connect - Familiar Spark. Existing Fabric.";
pptx.company = "Fabric Spark Livy Connect";
pptx.lang = "en-US";
pptx.theme = { headFontFace: FONT, bodyFontFace: FONT, lang: "en-US" };
for (const s of slides) {
  const p = pptx.addSlide();
  p.background = { color: s.theme.bg };
  const ordered = [...s.items.filter(item => item.title), ...s.items.filter(item => !item.title)];
  for (const [index, item] of ordered.entries()) {
    const position = { x: item.x / 96, y: item.y / 96, w: item.w / 96, h: item.h / 96 };
    if (item.kind === "text") {
      p.addText(item.value, {
        ...position, fontFace: item.font, fontSize: item.size * 0.75,
        objectName: item.title ? "Slide title" : `Text ${index}`,
        bold: item.bold, color: item.color, margin: 0, breakLine: false,
        align: item.align, valign: "top", paraSpaceAfter: 0,
        lineSpacingMultiple: item.lineHeight, lang: "en-US",
      });
    } else {
      p.addShape(pptx.ShapeType[item.kind], {
        ...position,
        objectName: `Decorative ${index}`,
        fill: item.fill === "transparent" ? { color: s.theme.bg, transparency: 100 } : { color: item.fill },
        line: { color: item.line, width: (item.lineWidth ?? 1) * 0.75 },
        radius: 0.12,
      });
    }
  }
  p.addNotes(s.notes);
}
// Add accessibility metadata not exposed by PptxGenJS without changing visible content.
const archive = await JSZip.loadAsync(await pptx.write({ outputType: "nodebuffer" }));
for (let index = 1; index <= slides.length; index++) {
  const path = `ppt/slides/slide${index}.xml`;
  const part = archive.file(path);
  if (!part) throw new Error(`Missing generated slide: ${path}`);
  let titles = 0;
  const xml = (await part.async("string")).replace(/<p:sp>[\s\S]*?<\/p:sp>/g, shape => {
    if (shape.includes('name="Slide title"')) {
      titles++;
      const updated = shape.replace(/<p:nvPr(?:\/>|><\/p:nvPr>)/, '<p:nvPr><p:ph type="title"/></p:nvPr>');
      if (updated === shape) throw new Error(`Cannot mark title on slide ${index}`);
      return updated;
    }
    if (/name="Decorative \d+"/.test(shape)) {
      return shape.replace("</p:cNvPr>",
        '<a:extLst><a:ext uri="{C183D7F6-B498-43B3-948B-1728B52AA6E4}">' +
        '<adec:decorative xmlns:adec="http://schemas.microsoft.com/office/drawing/2017/decorative" val="1"/>' +
        '</a:ext></a:extLst></p:cNvPr>');
    }
    return shape;
  });
  if (titles !== 1) throw new Error(`Expected one title on slide ${index}, got ${titles}`);
  archive.file(path, xml);
}
await writeFile(join(directory, "Fabric-Spark-Livy-Connect.pptx"),
  await archive.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));

function escape(value) {
  return String(value).replace(/[&<>"']/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#43;",
  })[char]);
}
function renderItem(item) {
  const geometry = `left:${item.x}px;top:${item.y}px;width:${item.w}px;height:${item.h}px;`;
  if (item.kind === "text") {
    return `<div class="text" style="${geometry}font-family:'${item.font}',sans-serif;font-size:${item.size}px;font-weight:${item.bold ? 700 : 400};color:#${item.color};text-align:${item.align};line-height:${item.lineHeight}">${escape(item.value)}</div>`;
  }
  const fill = item.fill === "transparent" ? "transparent" : `#${item.fill}`;
  const radius = item.kind === "ellipse" ? "50%" : item.kind === "roundRect" ? "12px" : "0";
  const clip = item.kind === "chevron" ? "clip-path:polygon(0 0,55% 0,100% 50%,55% 100%,0 100%,45% 50%);" : "";
  return `<div class="shape" aria-hidden="true" style="${geometry}background:${fill};border:${item.lineWidth ?? 1}px solid #${item.line};border-radius:${radius};${clip}"></div>`;
}

const sections = slides.map((s, i) => `<section class="slide" role="group" aria-roledescription="slide" aria-label="${i + 1}: ${escape(s.title.replaceAll("\n", " "))}" style="background:#${s.theme.bg}" ${i ? "hidden" : ""}>${s.items.map(renderItem).join("")}</section>`).join("\n");
const notesData = JSON.stringify(slides.map(({ notes }) => notes)).replaceAll("<", "\\u003c");
const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="description" content="Fabric Spark Livy Connect dev8: opt-in Spark Declarative Pipelines, FMLV, finite-trigger streaming and the Fabric Kafka Livy blocker. Existing Livy, no hosted Connect server. Offline presentation with speaker notes; no new live qualification.">
<title>Fabric Spark Livy Connect | Presentation</title>
<style>
*{box-sizing:border-box}html,body{margin:0;width:100%;height:100%;background:#080f1b;font-family:"Segoe UI",Arial,sans-serif;color:#f4f8fc;overflow:hidden}
#viewport{position:absolute;inset:0 0 66px;overflow:hidden}#stage{position:absolute;left:50%;top:50%;width:1280px;height:720px;transform:translate(-50%,-50%) scale(var(--scale,1));transform-origin:center;box-shadow:0 24px 90px #0008}
.slide{position:absolute;inset:0;width:1280px;height:720px;overflow:hidden}.slide[hidden]{display:none}.text,.shape{position:absolute}.text{white-space:pre-wrap;overflow:visible}
.toolbar{position:fixed;bottom:0;left:0;right:0;height:66px;display:flex;align-items:center;justify-content:space-between;gap:16px;padding:0 22px;background:#0c1626;border-top:1px solid #30465f;font-size:13px}
.controls{display:flex;align-items:center;gap:8px}button{font:inherit;border:1px solid #3b516b;color:#eff7ff;background:#182a40;border-radius:7px;padding:8px 12px;cursor:pointer}button:hover,button[aria-pressed=true]{border-color:#52e0b6;background:#20413f}button:focus-visible{outline:3px solid #52e0b6;outline-offset:3px}button:disabled{opacity:.35;cursor:default}
#counter{min-width:58px;text-align:center;font-variant-numeric:tabular-nums}.hint{color:#aabdd3}#progress{position:fixed;bottom:65px;left:0;height:3px;background:#52e0b6;transition:width .15s}
#notes{position:fixed;top:0;right:0;bottom:66px;width:400px;background:#132339;border-left:1px solid #30465f;padding:22px;overflow:auto;line-height:1.65}#notes h2{margin:0 0 14px;font-size:19px;color:#52e0b6}#notesBody{white-space:pre-wrap;font-size:15px}#status{position:fixed;top:12px;left:50%;transform:translateX(-50%);padding:10px;background:#702f27;border-radius:6px}
@media(max-width:760px){.hint{display:none}.toolbar{padding:0 10px;gap:6px}button{padding:8px}#notes{width:min(400px,90vw)}}
@media print{@page{size:13.333in 7.5in;margin:0}html,body{height:auto;overflow:visible;background:white;print-color-adjust:exact;-webkit-print-color-adjust:exact}#viewport{position:static;overflow:visible}#stage{position:static;transform:none;width:1280px;height:auto;box-shadow:none}.slide,.slide[hidden]{display:block!important;position:relative;page-break-after:always;break-after:page}.slide:last-child{page-break-after:auto;break-after:auto}.toolbar,#notes,#status,#progress{display:none!important}}
</style>
</head>
<body>
<main id="viewport" aria-label="Fabric Spark Livy Connect presentation"><div id="stage">${sections}</div></main>
<aside id="notes" hidden aria-label="Speaker notes"><h2>Speaker notes</h2><div id="notesBody"></div></aside>
<div id="status" role="alert" hidden></div>
<div id="progress" aria-hidden="true"></div>
<nav class="toolbar" aria-label="Presentation controls">
 <div class="controls"><button id="prev" aria-label="Previous slide">Previous</button><span id="counter" aria-live="polite"></span><button id="next" aria-label="Next slide">Next</button></div>
 <span class="hint">Arrow keys: navigate &nbsp; N: notes &nbsp; F: full screen &nbsp; Home / End</span>
 <div class="controls"><button id="toggleNotes" aria-pressed="false">Notes</button><button id="fullscreen">Full screen</button><button id="print">Print / PDF</button></div>
</nav>
<script>
const notes=${notesData};
const slides=Array.from(document.querySelectorAll(".slide"));
const viewport=document.getElementById("viewport");
const panel=document.getElementById("notes");
let index=0;
function resize(){
 const gutter=!panel.hidden&&innerWidth>760?400:0;
 viewport.style.right=gutter+"px";
 const scale=Math.min((innerWidth-gutter-24)/1280,(innerHeight-90)/720);
 document.getElementById("stage").style.setProperty("--scale",Math.max(.05,scale));
}
function go(next){
 index=Math.max(0,Math.min(slides.length-1,next));
 slides.forEach((s,i)=>{s.hidden=i!==index;});
 document.getElementById("counter").textContent=(index+1)+" / "+slides.length;
 document.getElementById("notesBody").textContent=notes[index];
 document.getElementById("prev").disabled=index===0;
 document.getElementById("next").disabled=index===slides.length-1;
 document.getElementById("progress").style.width=((index+1)/slides.length*100)+"%";
 document.title="Fabric Spark Livy Connect | "+(index+1)+" / "+slides.length;
 location.hash="slide-"+(index+1);
}
function fromHash(){const match=location.hash.match(/^#slide-(\\d+)$/);go(match?Number(match[1])-1:0);}
function toggleNotes(){
 panel.hidden=!panel.hidden;
 document.getElementById("toggleNotes").setAttribute("aria-pressed",String(!panel.hidden));
 resize();
}
async function fullscreen(){
 try{if(document.fullscreenElement)await document.exitFullscreen();else await document.documentElement.requestFullscreen();}
 catch(error){const status=document.getElementById("status");status.textContent="Full screen unavailable: "+error.message;status.hidden=false;}
}
document.getElementById("prev").onclick=()=>go(index-1);
document.getElementById("next").onclick=()=>go(index+1);
document.getElementById("toggleNotes").onclick=toggleNotes;
document.getElementById("fullscreen").onclick=fullscreen;
document.getElementById("print").onclick=()=>print();
document.addEventListener("keydown",event=>{
 if(event.altKey||event.ctrlKey||event.metaKey||/^(INPUT|TEXTAREA|SELECT)$/.test(event.target.tagName))return;
 if(event.target.tagName==="BUTTON"&&[" ","Enter"].includes(event.key))return;
 if(["ArrowRight","PageDown"," "].includes(event.key)){event.preventDefault();go(index+1);}
 else if(["ArrowLeft","PageUp"].includes(event.key)){event.preventDefault();go(index-1);}
 else if(event.key==="Home"){event.preventDefault();go(0);}
 else if(event.key==="End"){event.preventDefault();go(slides.length-1);}
 else if(event.key.toLowerCase()==="n")toggleNotes();
 else if(event.key.toLowerCase()==="f")fullscreen();
 else if(event.key==="Escape"&&!panel.hidden)toggleNotes();
});
addEventListener("resize",resize);
addEventListener("hashchange",fromHash);
fromHash();resize();
</script>
</body>
</html>`;
await writeFile(join(directory, "index.html"), html, "utf8");
console.log(`Built ${slides.length} slides with speaker notes: Fabric-Spark-Livy-Connect.pptx and index.html`);
