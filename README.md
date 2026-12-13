# open-factory-runtime

`ofr` is a Rust runtime for the [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec)
v0.1, written in the spec's own terms. The architecture and roadmap live on the
[architecture page](https://claude.ai/artifact/8EDKipwfytgS9iQ2Ci4UWF).

Phase 1, the spec library, loads, validates and resolves a factory offline.
Phase 2 is under way: the `ofrd` daemon runs a worker end to end, as one run of
`claude -p` in a local Docker sandbox, and `ofr run` streams what happens.
Blueprint stages, repositories, network policy and triggers other than a manual
submit arrive in later parts; until then ofr refuses or says so (see below).

## Use it

```sh
cargo install --path crates/ofr

ofr init my-factory        # write a starter factory
ofr validate my-factory    # check it against the spec
ofr config my-factory      # print every worker's and stage's resolved run spec
```

### `ofr init [DIR] [--name NAME]`

Writes a valid starter factory, like `create-react-app` or `cargo new`. It has a
foreman, triage, implement and review workers, a small blueprint
(triage → implement → review → handoff, with an approval gate) and a Linux runner.
They are ordinary files to edit. ofr gives meaning only to the foreman, so the
other roles are content, not runtime concepts. It never overwrites a file.

### `ofr validate [DIR]`

Checks every file against the spec's JSON Schemas and every cross-file rule in §5.
Each problem names its file, line, column and rule:

```text
workers/second/worker.md:2:1: error[§5.2]: exactly one worker may be the foreman, but `foreman` and `second` both are
factory.yaml:6:3: error[schema]: unknown field `modle` in `workerDefaults`
  help: core objects reject unknown keys; put runtime-specific settings under an `x-` key (§1)
```

MUST rules are errors and SHOULD rules are warnings.

### `ofr config [DIR] [NAME...]`

Prints the resolved factory, the way `docker compose config` does. For every
worker and blueprint stage it shows the run spec that results from the §4
inheritance chain. Each value carries a `# file:line` comment saying where it
came from. Pass worker or stage names to print only those.

```yaml
workers:
  implement:
    harness:
      type: claude-code         # factory.yaml:15
      model: claude-sonnet-5-5  # factory.yaml:16
    runner:                     # factory.yaml:17
      name: linux-standard
```

### `ofr run PROMPT [--worker W | --stage S] [-f DIR | --factory NAME] [-d]`

Submits a task, the way a manual trigger does (§5.4): a target and a prompt. With no
target it goes to the foreman. `ofr run` starts `ofrd` if it is not running, adds
the factory in the current directory (or `-f DIR`), and prints the task's activity
until its run ends. It exits 0 when the run SUCCEEDED and 1 otherwise. Ctrl-C
detaches; the task keeps going in `ofrd`.

```text
$ ofr run --worker triage "Triage issue 12"
task 3f9c0a1b2d4e started for worker triage
[triage] sandbox ready: rust:1-bookworm
[triage] $ rustup component add clippy rustfmt  (exit 0)
[triage] claude-code started with claude-opus-5-5
[triage] ...
[triage] SUCCEEDED
```

Other commands: `ofr attach TASK` follows a task from its start, `ofr cancel TASK`
cancels it (a unique prefix of the id is enough), and `ofr factory add DIR` and
`ofr factory ls` manage the factories `ofrd` hosts.

What a run needs on the machine: Docker, and the `claude` binary (it is mounted
read-only into the sandbox, so the image needs no install). claude's sign-in
comes from `ofrd`'s environment, `CLAUDE_CODE_OAUTH_TOKEN` (made by `claude setup-token`)
or `ANTHROPIC_API_KEY`, unless the harness `auth` names a secret. Your own `~/.claude`
login is never copied into a sandbox. Only one `ofrd` runs per data directory. Secrets a factory declares are read from
`ofrd`'s environment by name.

### `ofrd`

The daemon. It serves the `/v1` API as HTTP and JSON over a Unix socket that only
its owner can open, keeps tasks, runs and activity in SQLite, and gives each run
its own container. `ofrd check-config` checks the config file and exits. Every key
in `$XDG_CONFIG_HOME/ofr/ofrd.toml` is optional, and unknown keys are rejected:

```toml
socket = "/run/user/1000/ofr/ofrd.sock"   # default: $OFR_SOCKET, else $XDG_RUNTIME_DIR/ofr/ofrd.sock
data_dir = "/home/me/.local/share/ofr"    # default: $XDG_DATA_HOME/ofr
claude_path = "/usr/local/bin/claude"     # default: claude on PATH
default_image = "ubuntu:24.04"            # for a run whose run spec names no runner
default_shape = { vcpus = 2, memory_gb = 4 }
```

Logs are JSON on stderr; `RUST_LOG` sets the level.

### Exit codes and JSON

| Code | Meaning |
| --- | --- |
| 0 | Valid (warnings allowed) |
| 1 | The factory has errors |
| 2 | ofr could not validate it: no such directory, no `factory.yaml`, an unsupported `schemaVersion`, an unreadable file, or bad usage |

`--json` on any command prints machine-readable output instead of text.

## Spec version

ofr reads `schemaVersion: "0.1"` only. The schemas are vendored byte for byte from
open-factory-spec commit
[`a2e08ab`](https://github.com/warpdotdev/open-factory-spec/tree/a2e08ab586c0c962b19a74cec89781c8bd6f88fa)
in [`crates/ofr-ofs/schemas`](crates/ofr-ofs/schemas). Warp Factories' own
`v1alpha1` format is a different format: ofr names it and stops with exit code 2.

## Where the spec is silent: ofr's choices

- **The default harness is `claude-code`.** A bare `model: <id>` selects `<id>` on the
  runtime's default agent harness (§4), which for ofr is claude-code (`claude -p`).
- **`model: <harness>:<model>`** is also accepted, such as `model: codex:gpt-5`. ofr
  splits on the colon only when the prefix is a harness type the spec names (`oz`,
  `claude-code`, `codex`, `gemini`, `pi`), so model ids with their own colons, such as
  `custom:my-endpoint`, stay whole. The spec's `harness: {type, model}` form is
  always available, and the starter uses it.
- **Factory-wide `mcpServers` always apply.** Servers at the top of `factory.yaml` are
  granted to every worker. `workerDefaults.mcpServers` and a worker's `mcpServers`
  replace only the inherited map (§4). This follows Warp's
  [factory-as-code docs](https://docs.warp.dev/factories/factory-as-code/).
- **Every `runner` field must name an existing `runners/<name>.yaml`**, in
  `workerDefaults`, `scorerDefaults`, workers, automations, scorers and a suite's
  `correctnessScorer`. §5.2 states this for workers, and the schema describes every
  `runner` field the same way.
- Under literal §4 rules, a `model:` or `harness:` override keeps inheriting
  `reasoningLevel` and `auth` until they are set or cleared with `null`.

Running choices (phase 2):

- **Runs have seven states**: QUEUED, INPROGRESS, BLOCKED, SUCCEEDED, FAILED (with a
  reason), ERROR and CANCELLED. ERROR means the run could not start (a missing secret,
  a failing setup command); FAILED means the agent ran and failed. A task's state is
  its root run's state.
- **Each run gets its own sandbox**, released when the run ends. An unknown runner
  name is an error, and a run spec with no runner uses `default_image`.
- **Agents reach ofr through an MCP server named `ofr`**, one URL and token per run.
  Without a blueprint it offers `spawn_worker`, limited by `spawnableBy` (§5.2). A
  factory's own MCP server named `ofr` is replaced, with a notice.
- **`${NAME}` in MCP server settings expands only declared secrets.**
- **Secret values are redacted** from activity and logs (values of 6 or more characters).
- **What this phase lacks fails closed or is said**: a run with a `networkPolicy` or
  `cloudProviders` is an ERROR until egress enforcement and cloud identity exist; a
  run with repositories starts in an empty workspace, with a notice; blueprint stage
  targets are refused at submit.
- **Stopping or restarting ofrd fails runs in progress**, with a reason; nothing is
  retried automatically.

These follow from the spec and are not choices: a run gets every non-deferred
repository plus its `requiredRepos` (§5.1), and a worker without a `networkPolicy`
gets the factory's (§5.1).

## Layout

| Path | What it is |
| --- | --- |
| `crates/ofr-ofs` | The library: load (§2, §3), validate (schemas, §5), resolve (§4), and the starter factory as data |
| `crates/ofr-types` | The `/v1` API contract: ids, run states, activity, request and response bodies |
| `crates/ofr-core` | The runtime: tasks, runs, the built-in orchestrator, the per-run MCP control server, and the adapter traits |
| `crates/ofr-store-sqlite`, `ofr-secrets-env`, `ofr-runner-docker`, `ofr-harness-claude-cli` | The first adapters |
| `crates/ofrd` | The daemon and its `/v1` server |
| `crates/ofr-client` | The `/v1` client the CLI uses |
| `crates/ofr` | The `ofr` command line |
| `crates/ofr-conformance` | Execution cases: real factories run in Docker against `stub-claude`, a scripted claude stand-in |
| `crates/ofr-ofs/tests/corpus` | The conformance corpus: `valid/` factories with their resolved run specs, and `invalid/` factories with their exact diagnostics |

Run `cargo test` to run the corpus and the execution cases. The execution cases need
Docker and skip without it, unless `OFR_REQUIRE_DOCKER=1` is set, as CI does. After an intended change to messages or
resolution, run `UPDATE_EXPECT=1 cargo test` and review the diff of the expected files.

## Security

See [SECURITY.md](SECURITY.md).

## License

Apache-2.0. The vendored schemas are MIT, from the Open Factory Spec.
