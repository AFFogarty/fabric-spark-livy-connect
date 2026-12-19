# Set up a client application with an AI agent

Give your coding agent the public repository URL and the prompt below. It should
read [AGENTS.md](../AGENTS.md) and follow the
[setup-fabric-spark-client skill](../.github/skills/setup-fabric-spark-client/SKILL.md).
This prepares your own application without cloning or building the connector.

This is a personal community project, not an official Microsoft release or a
Microsoft-supported product. See the [quick start](../README.md) and
[installation requirements](installation.md#install).

## Prompt

> Set up a new client application using
> https://github.com/arshadali-dev/fabric-spark-livy-connect.
> Read its AGENTS.md and follow the setup-fabric-spark-client skill. Preserve
> existing files, guide me through authentication, and obtain approval before
> running a billable Fabric test.

Append **either optional block, both blocks, or neither**. Include only the
options you want performed; merely reading this guide does not select them.

### Optional #1 - create a local env file

> Create a local `.env` file in my application folder using the following details.
> Preserve an existing file and ask before changing it. Keep the file out of
> version control and do not include authentication tokens or secrets.

```dotenv
FABRIC_WORKSPACE_ID=<workspace-id>
FABRIC_LAKEHOUSE_ID=<lakehouse-id>
FABRIC_ENVIRONMENT_ID=<environment-id>
```

Replace the placeholders before sending. The workspace and lakehouse IDs are
required UUIDs. The Environment ID is optional: supply an existing published
Fabric Environment ID or leave its value blank to use the target's default.
The agent should ask about missing or placeholder values, not invent valid IDs.

This option creates non-authentication configuration only. The app must load the
file explicitly; the connector does not load it automatically. Authentication
remains an explicit constructor choice and may require interactive sign-in.

### Optional #2 - include public examples

> Include examples from the public repo so that I can quickly get started.
> Copy the entire examples folder, including SQL and companion files, into my
> application using the same pinned public commit as the wheels. Retain the
> repository license. Do not overwrite existing files or run examples without my
> approval. Do not create a populated `.env` unless I also requested Optional #1.

The default destination is your application's `examples/` folder. A copy of the
public license is retained inside it, without replacing your application's
license. The public `.env.example` template may also be copied if absent, but no
populated `.env` is created merely because examples were requested.

The scripts look for `.env` directly above `examples/`, so the default layout lets
them share the starter application's config when Optional #1 is also selected.
With Optional #2 alone, supply the IDs through process environment variables or
request env-file creation later. Use the application's virtual environment.

## What happens with each choice

- **Neither:** install/check both wheels and prepare the minimal starter app;
  no populated `.env` or examples download.
- **Optional #1 only:** also create the requested `.env` from valid supplied IDs;
  do not download examples.
- **Optional #2 only:** also copy the public examples; do not create a populated `.env`.
- **Both:** create the requested `.env` and copy the examples. They share the
  application-root configuration with the default folder layout.

All choices preserve existing files, use one pinned public handoff with verified
SHA-256 checksums, and keep the SDK as the explicit default backend. None authorizes
Fabric execution or an independent SDK upgrade.

## Before running anything

The [examples guide](examples.md) lists additional prerequisites. Some samples
write data, create live sessions on import, or retain reusable compute. Copying
them is not permission to execute them. The agent should compile examples for
syntax checks, explain the selected sample's behavior, and obtain approval before
running it. The initial live check should use table-independent, read-only work
with owned-session cleanup.

For later feature samples, [FMLV SQL](api-guide.md#fabric-materialized-lake-views)
requires a schema-enabled lakehouse; notebook `@fmlv` definitions are not
supported. [Finite-trigger streaming](api-guide.md#structured-streaming-phase-1-opt-in)
requires a dedicated classic session with `allow_streaming=True` and a remote
checkpoint, not HC. The generated-data examples require their own
`--allow-writes` authorization; copying them does not select or run either feature.

[SDP](api-guide.md#spark-declarative-pipelines-opt-in) also requires a schema-enabled
lakehouse and its own `allow_pipelines=True` dedicated session, without HC or
reattachment. Copy the [companion project](../examples/sdp_pipeline/README.md) with
the guarded runner. `spark-pipelines dry-run` still runs remotely and consumes
capacity; copying examples or installing the CLI does not authorize it. Do not
run Python transformation modules directly; the pipeline loader registers them.
Experimental Kafka SQL has a separate gate and unresolved Livy connection
limitation; never interpret safe SQL gating as live service qualification.

The agent needs appropriate file, shell, and network access. A URL alone does not
install a skill or guarantee discovery; agents without skill support can read the
linked workflow as ordinary Markdown. You still need authorized Fabric access,
compatible runtime, tenant-enabled Livy, and available capacity.

If a live test is declined or blocked, the agent should distinguish local setup
from **Fabric connection unverified**, and identify any missing IDs or sign-in.
