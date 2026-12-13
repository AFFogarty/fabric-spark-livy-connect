# Security policy

## Supported versions

The latest preview is the maintenance target. Older previews do not receive
guaranteed backports. Fixes may require upgrading; preview APIs and dependencies
can change. This policy is not a security certification or a response-time SLA.

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/arshadali-dev/fabric-spark-livy-connect/security/advisories/new).
Maintainers must enable private vulnerability reporting before the public release.
Publication checks the public repository's reporting setting anonymously and
fails closed if the route or setting is unavailable.
If the private form is unavailable, open an issue asking for a private reporting
channel **without including vulnerability details or a proof of concept**.
Do not post sensitive findings in a public issue.

Include the package version, Python/OS versions, affected configuration, expected
and observed behavior, and a minimal reproduction using generated data. Explain
the potential impact and any mitigation you have tested. Omit tokens, keys,
certificates, connection strings, tenant/workspace/lakehouse identifiers, real
business data, and unsanitized logs.

Maintainers will assess reports and coordinate fixes and disclosure on a
best-effort basis. Do not test another user's resources or a production Fabric
tenant without its owner's explicit authorization.

## Execution and data boundaries

- The connector executes workloads with the configured identity's Fabric
  permissions. SQL validation is not an authorization boundary.
- Python execution is opt-in and runs trusted serialized code remotely; it is
  not a sandbox. Do not accept untrusted plans, callables, or closures.
- The bridge is local and authenticated. Do not expose it through a proxy,
  tunnel, or non-loopback listener.
- Adapter logs can contain queries, values, and serialized payloads. Disable
  logging when unnecessary, restrict access, and manage retention.
- A timeout, connection loss, or session close does not guarantee rollback.
  Reconcile an uncertain write before retrying.
- Keep credentials out of source, command-line arguments, notebooks, and
  diagnostics. Use least-privilege identities and dedicated validation resources.

See the [limits and safety guidance](docs/installation.md#limits-and-safety).

Cross-process diagnostic record locking prevents interleaved writes; it does not
redact workload payloads or provide file access control. Use the
[logging guidance](docs/troubleshooting.md#optional-adapter-logging) to configure
local storage and retention. The [qualification record](docs/development.md#current-validation)
is test evidence, not a vulnerability assessment or security certification.

## SDK and artifact integrity

The default `livy_client="sdk"` backend uses the separately distributed
owner-approved Microsoft Fabric Livy SDK. Both wheels are in [dist](dist/);
verify their hashes against [SHA256SUMS](dist/SHA256SUMS) from a trusted handoff.
Checksums and Git source commit IDs are public identifiers, not credentials.
A matching checksum establishes byte identity against that reference, not
publisher authenticity by itself or freedom from vulnerabilities.

Do not substitute a similarly named public-index package for the approved SDK.
Keep its source commit, artifact hash, license, and resolved dependencies when
qualifying updates. The current SDK remains an engineering candidate, not a
production-support certification.

Missing SDK dependencies fail explicitly; there is no silent fallback. Retained
custom mode requires `livy_client="custom"` on a fresh session after reconciling
uncertain work. Changing implementations must never automatically replay a
creation, statement, or write.
