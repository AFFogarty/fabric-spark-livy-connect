# Contributing

Bug reports and focused pull requests are welcome. For larger behavior changes,
open an issue describing the intended supported use case before implementing it.
Do not attach private Fabric data or credentials. Use the
[security reporting process](SECURITY.md) for vulnerabilities.

## Local development

Use Python 3.11 or newer in a dedicated virtual environment. Do not install
`pyspark` or `databricks-connect` alongside the pinned `pyspark-client`.
The default backend is `livy_client="sdk"`. Obtain the approved SDK wheel from
[dist](dist/), verify it against [SHA256SUMS](dist/SHA256SUMS), and install it
before the connector extra. The SDK remains a separate distribution, not
vendored code or an automatically fetched public-index candidate.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install .\dist\microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl
.\.venv\Scripts\python.exe -m pip install -e ".[dev,sdk]"
$env:FABRIC_CONNECT_REQUIRE_SDK_TESTS = "1"
.\.venv\Scripts\python.exe -m pytest tests -q --ignore=tests\test_live_batch_analytics.py --ignore=tests\test_live_hc.py --ignore=tests\test_live_writes.py --ignore=tests\test_live_advanced.py --ignore=tests\test_live_materialized_views.py --ignore=tests\test_live_streaming.py --ignore=tests\test_live_reattach.py --ignore=tests\test_live_pipelines.py
.\.venv\Scripts\python.exe -m ruff check src tests examples tools
.\.venv\Scripts\python.exe -m mypy
```

On Linux, use `.venv/bin/python` and forward slashes in file paths. Some
documentation tests execute Node.js; use Node.js 22 when running the full suite.
CI checks the declared Python versions on Windows and Linux. A configured
matrix is not proof that a particular run passed.
The [SDK rehearsal](.github/workflows/sdk-validation.yml), ordinary CI and
publication share the same mandatory validation workflow. It verifies the pinned
SDK wheel in [dist](dist/), installs both wheels, and requires SDK tests on the
Windows/Linux and Python 3.11-3.13 matrix without private-source credentials.
Separate custom-only jobs intentionally omit the SDK. The dev4 post-merge run
passed all 11 hosted checks; see the exact revision and evidence in
[current validation](docs/development.md#current-validation). Later changes still
need their own checks. Local tests without the SDK can skip its tests;
that does not qualify the default backend. Set `FABRIC_CONNECT_REQUIRE_SDK_TESTS=1`
to make a missing SDK fail collection. Custom transport tests select
`livy_client="custom"` explicitly and must continue to pass.

To build a wheel in VS Code, run **Terminal > Run Build Task > Build wheel**.
The [build task](.vscode/tasks.json) uses the selected Python interpreter and
writes the package to `dist`. Install the development dependencies above first.
Honor [.gitattributes](.gitattributes): package text uses LF and wheels remain binary.
Existing Windows working copies may retain CRLF; use a fresh checkout for release
builds. CI rebuilds on both operating systems and rejects any byte difference from
the committed handoff. Build-tool pin changes also require handoff requalification.
Before sharing refreshed wheels, follow the
[two-wheel handoff procedure](RELEASE.md#manual-two-wheel-handoff) and regenerate
the checksum manifest. Updating the SDK requires qualifying the new exact
source/artifact, not merely retaining the shared `0.1.0.dev2` version.

Tests must use generated inputs and simulated Fabric responses unless explicitly
marked as live. The live suites require separate authorization and can incur
costs and create disposable remote resources; do not enable them in pull-request
CI. See [live validation](docs/development.md#running-live-validation) for the opt-ins and
cleanup responsibilities.

## Pull-request expectations

- Keep changes focused and add a regression test for changed behavior.
- Preserve explicit failures, result limits, authentication boundaries, and
  owned-resource cleanup. Do not automatically retry uncertain writes.
- Keep documentation and examples consistent with the supported API.
- Run the relevant tests, lint, and typing checks. Include their results and
  any platform or live-runtime gaps in the pull request.
- Do not commit virtual environments, logs, secrets, or third-party datasets.
  Submit only content you have the right to contribute under the project license.

Maintainers manage versions and release artifacts. Do not upload to PyPI from a
contribution branch. Follow the [release procedure](RELEASE.md) for publication.

The [qualification record](docs/development.md#current-validation) separates
December 16 dev4 offline/hosted results, earlier dual-backend MLV live evidence,
and the historical December 11/12 qualification. FMLV uses native SQL with
schema-enabled lakehouse requirements. Streaming and SQL pass-through
are independent constructor opt-ins; contributor live results are attributed
separately, not presented as new maintainer live validation.
When editing the [presentation](presentations/fabric-spark-livy-connect/README.md),
regenerate PowerPoint and browser slides from their shared source and refresh
the checked-in PDF. Keep its README introduction links working; presentation
rebuilds do not rerun live workloads or update an earlier snapshot automatically.
