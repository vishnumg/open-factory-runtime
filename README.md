# Open Factory Runtime

[![CI](https://github.com/vishnumg/open-factory-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/vishnumg/open-factory-runtime/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Open Factory Spec 0.1 and 0.2.0](https://img.shields.io/badge/Open%20Factory%20Spec-0.1%20%7C%200.2.0-informational.svg)](https://github.com/warpdotdev/open-factory-spec)

Open Factory Runtime (`ofr`) is a runtime for the
[Open Factory Spec](https://github.com/warpdotdev/open-factory-spec) (OFS) v0.1 and v0.2.0,
written in Rust. It loads, validates and resolves factories exactly as the spec
defines them, and runs them: each run is an AI coding agent in its own sandbox,
driven through the factory's blueprint, gates and automations.

ofr is built in the spec's own terms. Where the spec is silent, ofr follows
[Warp's Factories documentation](https://docs.warp.dev/factories), and every such
choice is documented in [Spec conformance](docs/spec-conformance.md).

> [!NOTE]
> ofr is pre-1.0 and under active development. Interfaces may change between
> releases. See [Status](#status) for what is implemented today.

## Features

- **Spec library.** Loads a factory tree (§2, §3), validates it against the
  spec's JSON Schemas and every cross-file rule (§5), and resolves the §4
  inheritance chain into a final run spec for each worker, stage and automation.
  Diagnostics name the file, line, column and rule.
- **Blueprints.** Runs stages, edges, gates and nested scopes end to end (§5.3).
  Gates pause a task until a person answers.
- **Sandboxed runs.** Every run is an agent session in its own Docker container,
  with its repositories cloned into the workspace before it starts.
- **Harnesses.** Runs Claude Code, Codex, Gemini CLI and pi, and other agents
  through the Agent Client Protocol (ACP) or the Unified Harness Protocol (UHP).
- **Automations.** Starts tasks from cron schedules, custom webhooks (§5.4, §5.6),
  GitHub events, Slack and Linear.
- **Conversations.** A task the foreman runs is a conversation: reply in the
  terminal, through the API, in a Slack thread or on a Linear issue.
- **Durable state.** Tasks, runs and activity are kept in SQLite. Tasks waiting
  for a person survive a restart of the daemon.
- **Scorers.** Judges runs, stage visits and whole tasks against a scorer's
  rubric, in judge runs that read the transcript, result and repository diffs
  (§5.7). `ofr score` judges on demand.
- **Benchmarks.** Runs a suite's tasks under each configuration on pinned
  commits, judges correctness and scorer quality, and compares cost, time and
  quality (§5.8).
- **Traces.** Every task can be exported as an OpenTelemetry trace, with its
  runs, agent turns, tool calls, tokens and cost, to Langfuse or any OTLP backend.
- **One API.** The `ofrd` daemon serves an HTTP and JSON `/v1` API over a Unix
  socket, and optionally over TCP with TLS and a bearer token for remote clients
  such as the [control centre](https://github.com/vishnumg/open-factory-control).

## Status

| Area | Spec | Status |
| --- | --- | --- |
| Loading, validation, resolution | §2, §3, §4, §5 | Implemented |
| Blueprints and gates | §5.3 | Implemented |
| Automations: schedules, webhooks, GitHub, Slack, Linear | §5.4, §5.6 | Implemented |
| Repository checkout | §5.1 | Implemented (GitHub) |
| Runners, resource limits and private images | §5.5 | Implemented (local Docker; Linux on the host's architecture, no computer use) |
| Network policy enforcement | §5.1 | Implemented (local Docker) |
| Cloud identity (`cloudProviders`) | §5.1 | Implemented (AWS, GCP; needs an HTTPS `ingress_url`) |
| Harnesses | §4 | Implemented (`claude-code`, `codex`, `gemini`, `pi`; others through ACP and UHP; not `oz`) |
| Scorers | §5.7 | Implemented (judge runs; verdicts also sent to Langfuse) |
| Benchmarks | §5.8 | Implemented (trials are tasks; correctness judge; comparison per configuration) |
| Traces (OTLP, Langfuse) | Not in the spec | Implemented |

The architecture and roadmap are on the
[architecture page](https://claude.ai/artifact/8EDKipwfytgS9iQ2Ci4UWF).

## Requirements

- Linux
- Rust 1.89 or later, to build from source
- Docker, for running tasks
- The agent your factory uses, on the host: by default the
  [Claude Code](https://code.claude.com/docs) `claude` binary. It is mounted
  read-only into each sandbox, so images do not need to install it.
- Its credentials in the daemon's environment. For Claude:
  `CLAUDE_CODE_OAUTH_TOKEN` (from `claude setup-token`) or `ANTHROPIC_API_KEY`.
  For other agents, see [Harnesses](docs/harnesses.md)

`ofr init`, `ofr validate` and `ofr config` work offline and need only the `ofr`
binary.

## Installation

```sh
git clone https://github.com/vishnumg/open-factory-runtime
cd open-factory-runtime
cargo install --path crates/ofr
cargo install --path crates/ofrd
```

Stop any running `ofrd` before reinstalling it.

## Quick start

Create a factory, check it, and inspect the settings each worker will run with:

```sh
ofr init my-factory        # write a starter factory
ofr validate my-factory    # check it against the spec
ofr config my-factory      # print every resolved run spec, with where each value came from
```

Run a task. `ofr run` starts `ofrd` if it is not running, adds the factory, and
streams the task's activity until it ends:

```sh
export CLAUDE_CODE_OAUTH_TOKEN=...   # or ANTHROPIC_API_KEY
cd my-factory
ofr run --worker triage "Triage issue 12"
```

To keep `ofrd` running across logins and crashes, with its secrets in a file
rather than your shell, run it as a systemd user service with
`scripts/ofrd-service install`; see [Running ofrd as a service](docs/ofrd.md#running-ofrd-as-a-service).

```text
task 3f9c0a1b2d4e started for worker triage
[triage] sandbox ready: rust:1-bookworm
[triage] checked out acme/app at 5f42476  (/workspace/app)
[triage] claude-code started with claude-opus-5-5
[triage] ...
[triage] SUCCEEDED
```

Without `--worker` the task goes to the foreman, which walks the blueprint and
pauses at each gate for your answer. See [Running tasks](docs/running-tasks.md).

## Documentation

| Guide | Contents |
| --- | --- |
| [Command reference](docs/cli.md) | Every `ofr` command, its options, exit codes and JSON output |
| [Running tasks](docs/running-tasks.md) | Tasks and runs, blueprints, gates, conversations with the foreman, restarts |
| [Task lists](docs/task-lists.md) | A list of what is to do in a project: plans that become tasks, what starts when, limits |
| [Harnesses](docs/harnesses.md) | Claude Code, Codex, Gemini CLI and pi; other agents through ACP and UHP; credentials, models and limits of each |
| [Automations and webhooks](docs/automations.md) | Schedules, custom webhooks, GitHub events, ingress setup |
| [Slack](docs/slack.md) | Starting and answering tasks from Slack, app manifest |
| [Linear](docs/linear.md) | Starting and answering tasks from Linear issues |
| [Network policy](docs/network-policy.md) | Limiting a run's egress, platform hosts, finding blocked hosts, how it is enforced |
| [Cloud identity](docs/cloud-identity.md) | AWS and GCP credentials for runs through ofrd's OIDC issuer, `ofr identity` |
| [Exposing the ingress](docs/public-ingress.md) | Giving Slack, Linear and GitHub a public address: a reverse proxy on a server, or a tunnel (cloudflared, ngrok, Tailscale Funnel) on a laptop |
| [Evaluation](docs/evaluation.md) | Scorers and benchmarks: what they judge, the judge run, trials, results, `ofr score`, `ofr benchmark` |
| [Traces](docs/telemetry.md) | Tasks as OpenTelemetry traces in Langfuse or another OTLP backend |
| [Daemon configuration](docs/ofrd.md) | `ofrd.toml`, running `ofrd` as a service, the TCP listener, logs, the factory change API |
| [Spec conformance](docs/spec-conformance.md) | Spec version, vendored schemas, and every choice ofr makes where the spec is silent |
| [Security](SECURITY.md) | Threat model, sandboxing, secrets, and how to report a vulnerability |
| [Contributing](CONTRIBUTING.md) | Repository layout, building, testing and the conformance corpus |

## Architecture

ofr is a Cargo workspace. The spec library has no runtime dependencies; the core
consumes resolved run specs and drives adapters through traits.

```text
ofr (CLI) ──► ofr-client ──► ofrd (/v1 API, webhook ingress)
                                │
                                ▼
                            ofr-core ──► adapters: store, secrets, runner,
                                │                  harness, forge, integration
                                ▼
                  ofr-ofs (load, validate, resolve) + ofr-types (API contract)
```

| Crate | Purpose |
| --- | --- |
| `ofr-ofs` | Spec library: load, validate, resolve, and the starter factory |
| `ofr-types` | The `/v1` API contract: ids, run states, activity, request and response bodies |
| `ofr-core` | Tasks, runs, the blueprint walk, the per-run MCP control server, automations, restart recovery, adapter traits |
| `ofr-store-sqlite`, `ofr-secrets-env`, `ofr-secrets-infisical`, `ofr-runner-docker`, `ofr-forge-github`, `ofr-integration-slack`, `ofr-integration-linear` | Adapters |
| `ofr-harness-claude-cli`, `ofr-harness-codex`, `ofr-harness-gemini`, `ofr-harness-pi`, `ofr-harness-acp`, `ofr-harness-uhp` | Harness adapters, on the shared `ofr-harness-kit` |
| `ofrd` | The daemon |
| `ofr-client` | The `/v1` client |
| `ofr` | The command line |
| `ofr-conformance` | Execution tests that run real factories in Docker |

## Related projects

- [open-factory-spec](https://github.com/warpdotdev/open-factory-spec): the specification ofr implements
- [open-factory-control](https://github.com/vishnumg/open-factory-control): a browser control centre for `ofrd`
- [open-factory](https://github.com/vishnumg/open-factory): `ofr-dev`, the factory that develops ofr

## License

Licensed under the [Apache License, Version 2.0](LICENSE). The vendored JSON
Schemas in [`crates/ofr-ofs/schemas`](crates/ofr-ofs/schemas) are from the Open
Factory Spec and licensed under MIT.
