---
name: setup-fabric-spark-client
description: >-
  Set up a client application using Fabric Spark Livy Connect from its public
  repository. Use for installing connector and Livy SDK wheels, configuring
  authentication, creating a starter app, optionally creating a local env file
  from Fabric IDs, optionally copying public examples, and checking readiness.
---

# Set up a Fabric Spark client

Set up the user's own application, not a connector development checkout. This
community connector is not supported by Microsoft. Do not build either library,
modify the connector source, or publish anything as part of this workflow.

## 1. Interpret the two independent options

Read the actual user request, not the sample options in this document or the
[prompt guide](../../../docs/agent-setup.md). The base prompt alone selects neither.

- **Option #1: local `.env`.** Selected when the user asks to create a local env
  file, including by appending the optional Fabric ID block for that purpose.
  Existing environment variables or IDs mentioned in unrelated context are not
  permission to write a file.
- **Option #2: public examples.** Selected only when the user asks to include or
  copy examples from the public repo. It does not imply Option #1.

| Option #1: local `.env` | Option #2: examples | `.env` action | Examples action |
| --- | --- | --- | --- |
| No | No | Do not create | Do not copy |
| Yes | No | Create from supplied valid IDs | Do not copy |
| No | Yes | Do not create | Copy public examples |
| Yes | Yes | Create from supplied valid IDs | Copy public examples |

Always prepare the minimal starter application. Unselected options must not be
performed implicitly. Incomplete inputs or destination conflicts block only the
affected step; explain the blocker rather than claiming that step succeeded.

## 2. Establish prerequisites and obtain one handoff

- Use <https://github.com/arshadali-dev/fabric-spark-livy-connect>, not the agent's
  current private remote. Confirm the application destination, OS, interpreter,
  authentication preference, and selected options. Preserve existing files and
  environments; agree on a fresh path or review conflicts before changing them.
- Prefer Python 3.13 and check the [installation requirements](../../../docs/installation.md#install).
  Local Java, a Spark server, and a source checkout are unnecessary. Live work
  requires compatible Fabric Runtime 2.0 (Spark 4.1), capacity, tenant-enabled Livy,
  and authorized workspace/lakehouse access. Python execution must match remote
  Python 3.13. Do not provision capacity or change tenant settings.
- Resolve the selected public tag or commit to a full commit SHA. If none was
  selected, resolve public `main` once and record its SHA. Fetch the
  [quick start](../../../README.md), installation guide, `dist/SHA256SUMS`, and both
  listed wheels from that same commit, not a mixture of moving branch downloads.
  Derive filenames and versions from the handoff rather than hardcoding "latest".
  A pinned download URL has this form:
  `https://raw.githubusercontent.com/arshadali-dev/fabric-spark-livy-connect/<commit>/dist/<filename>`.
- Parse the manifest as data, not shell input. Require exactly one connector wheel
  and one Microsoft Fabric Livy SDK wheel, unique basename-only filenames, and
  valid SHA-256 values. Reject unexpected entries and path traversal.
- Compute and compare both hashes automatically before installation. Stop on a
  missing file, failed download, or mismatch. Trust in the repository/handoff is
  still required: checksums are not signatures or independent compatibility proof.
  Never replace the SDK with a similarly named public-index package or upgrade
  either wheel independently.

## 3. Install and check locally

Follow the [two-wheel procedure](../../../docs/installation.md#install) with a
dedicated virtual environment and its interpreter explicitly. The quick start
shows Windows PowerShell; adapt commands to the user's OS.

1. Create a new environment, normally `.venv`. Do not recreate an existing one;
   agree to reuse it after inspection or choose a fresh path.
2. Install the verified SDK wheel first, then the connector wheel. Pip obtains
   remaining dependencies from the configured index; this is not a complete
   offline dependency bundle.
3. Do not separately install `pyspark`, `databricks-connect`, or the unrelated
   regular `fabric` package, which can conflict with this client's namespace.
4. Run `python -m pip check` with the environment's interpreter. Explicitly import
   `microsoft.fabric.livy` and `FabricSparkSession` from
   `fabric.spark.livy.connect`; verify both installed distribution versions against
   the selected wheels. `pip check` alone does not establish SDK availability.

Do not construct a session during local checks. Never silently switch to the custom
backend when SDK installation or initialization fails.

## 4. Apply Option #1 only when requested

When Option #1 is **not selected**, do not create a populated `.env`, even if
examples are requested. Existing user-approved configuration or process environment
variables can supply IDs. If required configuration is missing, report that it
remains to be supplied before running; do not fabricate it or imply readiness.

When Option #1 **is selected**:

1. Accept `FABRIC_WORKSPACE_ID`, `FABRIC_LAKEHOUSE_ID`, and optional
   `FABRIC_ENVIRONMENT_ID` from the request. Validate UUID formatting. Workspace and
   lakehouse IDs are required; ask for missing or placeholder values rather than
   writing `<workspace-id>` or `<lakehouse-id>` as working configuration.
2. A real existing Fabric Environment ID is optional. Leave its value blank when
   no override is wanted; ask whether a literal `<environment-id>` placeholder
   should be replaced or left blank. Do not invent an Environment.
3. Create `<application>/.env` from the non-authentication
   [template](../../../.env.example), filling only the supplied valid IDs.
   Keep `ADAPTER_LOGGING=false`. Do not place tokens, secrets, or authentication
   selections in the file. Select authentication explicitly in the constructor.
4. Preserve an existing `.env`: do not overwrite, append, or replace its values
   silently. Ask to reuse it or obtain approval for the specific update.
5. Ensure the file is ignored by version control, preserving existing ignore rules.
   Explain that ignoring a file is not encryption. Never commit local configuration.

Creating an env file neither validates Fabric access nor authorizes a live test.

## 5. Guide authentication and create the starter app

Follow [authentication](../../../docs/installation.md#authentication) and the
[configuration example](../../../docs/installation.md#quick-start).

- Use the selected authentication method; Azure CLI is the documented quick start.
  Check the account/tenant and guide interactive sign-in when needed. Do not
  silently switch identity or providers. Explain missing tools before offering to
  install them. Keep credentials out of chat, source, arguments, and logs.
- Create a minimal `app.py` based on a table-independent quick-start example.
  Read required IDs from process environment or an existing, user-approved `.env`.
  If using dotenv, locate it relative to the app file. Loading a missing `.env`
  must not create one. Surface missing required IDs clearly before session creation.
  The connector itself does not automatically load `.env` or authentication settings.
- Put session creation inside `main()` guarded by `if __name__ == "__main__":`.
  Use `FabricSparkSession`, explicit authentication, `livy_client="sdk"`,
  `livy_session_reuse=False`, and a context manager. Start with
  `SELECT 1 AS example_value` or a generated range, not an existing table.
  Do not enable diagnostic payload logging by default.

## 6. Apply Option #2 only when requested

When Option #2 is **not selected**, do not download an examples collection,
regardless of whether Option #1 was selected.

When Option #2 **is selected**:

1. Copy the entire public `examples/` tree, including SQL and other companion files,
   from the same commit used for the wheels to `<application>/examples/`.
   Preserve relative paths and file bytes. Copy repository files only, not private
   files, caches, virtual environments, credentials, or Git history.
2. Retain the public repository license as `<application>/examples/LICENSE`;
   do not replace the application's own license. If useful, copy the public
   `.env.example` to the application root only when that path is absent. A template
   is not a populated `.env` and does not select Option #1.
3. Never silently overwrite or merge an existing examples directory. Obtain a fresh
   destination from the user. If it has a different parent, explain that the scripts
   look for `.env` in the directory directly above `examples/`. Do not create or
   duplicate populated env files there without a separate explicit request.
4. With the default layout, the samples and starter app share the application-root
   `.env` if Option #1 was selected. If only examples were requested, do not create
   `.env`; explain how to supply the non-secret IDs through process environment
   variables or by later opting in to env-file creation.
5. Record the pinned public commit and copied paths. Use the application's virtual
   environment to run samples. Link the [examples guide](../../../docs/examples.md)
   from that pinned public commit for tables, fixture, and runtime prerequisites.

Copying is not permission to execute. Some examples write data, allocate multiple
sessions, or intentionally test failures. Do not import them as an offline check:
the two customer-summary modules create live sessions on import. Some classic
examples explicitly set `livy_session_reuse=True` and can leave compute running
after clean exit. Explain the selected sample's behavior and agree on cleanup
before an approved run. If per-run cleanup requires changing a local sample to
`False`, obtain permission and report that deviation; do not edit the source repo.

## 7. Verify and report readiness

1. Finish local dependency/import/version checks and compile the starter app
   without executing it. Syntax-check copied Python examples rather than importing.
2. Obtain explicit approval before starting a billable Fabric session, unless that
   specific live test was already authorized. Neither optional block, downloading
   files, nor network access authorizes compute use.
3. Once authorized and configured, run only the minimal read-only starter check.
   Verify the expected result and owned-session cleanup. Surface cleanup failures;
   do not claim compute was released when that is uncertain.
4. Do not run sample suites, writes, UDFs, or HC examples without separate approval.
   Never blindly replay a failed operation with uncertain submission status.

Report the application path, interpreter, public commit, wheel versions, hash
verification, SDK backend, and local checks. Report each option separately:
requested, completed/skipped/blocked, and its paths or missing inputs. Separately
state live-test authorization, observed result and cleanup, or the exact blocker.
Provide OS-appropriate run commands without exposing secrets. If live testing was
declined or blocked, say "local setup complete; Fabric connection unverified" and
identify any outstanding configuration. Local imports alone do not prove access.
