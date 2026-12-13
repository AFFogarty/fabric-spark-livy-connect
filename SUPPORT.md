# Preview support

## Getting help

Start with the [README](README.md), especially
[supported scope](docs/api-guide.md#supported-scope),
[runtime requirements](docs/installation.md#install), and
[cleanup and troubleshooting](docs/troubleshooting.md#session-cleanup-and-troubleshooting).

Use [GitHub issues](https://github.com/arshadali-dev/fabric-spark-livy-connect/issues)
for reproducible bugs and feature requests. Report vulnerabilities through the
[security policy](SECURITY.md), not public issues.
These public routes must be enabled and externally accessible before publication;
development in a separate private repository does not establish their availability.

For a bug report, include:

- Package, Python, operating-system, and `pyspark-client` versions.
- Backend selection (`livy_client="sdk"` is the default), SDK version, and
  source/artifact identity from the trusted handoff. SDK build versions can
  repeat; version alone does not identify a candidate.
- Fabric runtime and whether classic, HC, reuse, or debugger-safe mode is enabled.
- Expected and actual behavior, including the sanitized exception type/message.
- A minimal example using generated data, such as `spark.range`, where possible.
- Whether the same operation works through native Fabric Spark.

Do not include credentials, private identifiers, real data, or raw adapter logs.
Inspect screenshots and tracebacks for sensitive details before posting.

## Support boundaries

Support is provided by project maintainers on a best-effort basis. There is no
guaranteed response time, availability commitment, or production support SLA.
Use of Microsoft Fabric and Apache Spark names does not imply endorsement or a
Microsoft support commitment for this connector.

The preview implements a documented Spark Connect subset, not full API parity.
Unsupported operations fail explicitly. A successful sample or test run is not
certification of every identity, provider, runtime, or workload. Fabric service,
capacity, tenant-policy, and account issues should also be investigated through
the appropriate Fabric administrator or service support channel.

The latest preview is the maintenance target. Pin versions in applications,
review release notes, and validate upgrades against your own workload.

## SDK installation and fallback

Install the SDK and connector wheels from [dist](dist/) in that order, using
[SHA256SUMS](dist/SHA256SUMS) to verify the handoff. Other dependencies still
come from your configured package index. See the [installation guide](docs/installation.md#install).
The SDK candidate's support status is separate from this connector's preview;
co-location does not imply a public SDK release or Microsoft production SLA.

Missing SDK imports fail explicitly. There is no automatic switch to the custom
backend. If necessary, reconcile uncertain remote work, close the SDK session,
then create a fresh session with `livy_client="custom"`; never replay an
uncertain statement merely by changing backends.

Both SDK and explicit custom live suites passed in the December 11 repeat,
including normal/helper example paths. See the
[current qualification](docs/development.md#current-validation) for tested scope
and outstanding identity, hosted-matrix and benchmark gates. Capacity size, pool limits,
node size, and the published Environment must still be compatible. Startup
configuration errors do not establish an SDK regression; inspect Fabric's
session diagnostics without sharing private target IDs or raw logs.

For a visual introduction, [view the PDF](presentations/fabric-spark-livy-connect/Fabric-Spark-Livy-Connect.pdf)
or use the [presentation guide](presentations/fabric-spark-livy-connect/README.md).
