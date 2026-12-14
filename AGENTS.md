# Agent guidance

This is a personal community project, not an official Microsoft release or a
Microsoft-supported product. Local Python code submits Spark work to Fabric;
running that work consumes the user's Fabric capacity.

## Set up a client application

For requests to install or use this connector in a user's own application, follow
the [setup-fabric-spark-client skill](.github/skills/setup-fabric-spark-client/SKILL.md).
The [agent setup guide](docs/agent-setup.md) contains the starting prompt and two
independent optional instructions: create a local `.env` and copy public examples.
The user may request neither, either, or both. Do not select an option just because
its description appears in documentation.

- Use the public repository and one pinned handoff, not a private development remote.
- Preserve existing application files and environments; do not build the library.
- Create a populated local `.env` only when requested, using valid supplied IDs.
- Copy public examples only when requested; copying is not permission to run them.
- Obtain approval before live Fabric execution and report local versus remote readiness.

A repository URL does not automatically install a skill or grant tool permissions.
Agents without skill discovery should read the linked Markdown workflow explicitly.

## Develop the connector itself

Client onboarding is different from modifying this repository. For contributor
work, follow [contributing](CONTRIBUTING.md) and [development and validation](docs/development.md).
Keep runtime changes separate from instruction-only changes. The root README is
embedded in wheel metadata; changing it can require a versioned artifact refresh.
Do not rebuild or change approved wheels for agent-instruction-only updates.
