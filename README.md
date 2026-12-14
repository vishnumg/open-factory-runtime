# open-factory-runtime

`ofr` is a Rust runtime for the [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec)
v0.1, written in the spec's own terms. The architecture and roadmap live on the
[architecture page](https://claude.ai/artifact/8EDKipwfytgS9iQ2Ci4UWF).

Phase 1, the spec library, loads, validates and resolves a factory offline.
Phase 2 is under way: the `ofrd` daemon runs a factory's blueprint end to end
(§5.3): stages, edges, gates and nested scopes, each run a `claude -p` session in
its own local Docker sandbox, and `ofr run` streams what happens. Phase 3 has
begun: each run's repositories are cloned into its workspace before it starts.
Network policy and triggers other than a manual submit arrive in later parts;
until then ofr refuses or says so (see below).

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

### `ofr run PROMPT [--worker W | --stage S] [--repo REPO]... [-f DIR | --factory NAME] [-d]`

Submits a task, the way a manual trigger does (§5.4): a target and a prompt. With no
target it goes to the foreman. `ofr run` starts `ofrd` if it is not running, adds
the factory in the current directory (or `-f DIR`), and prints the task's activity
until its run ends. It exits 0 when the run SUCCEEDED and 1 otherwise. Ctrl-C
detaches; the task keeps going in `ofrd`. With `-d` it prints only the task id
(like `docker run -d`) and, in a terminal, how to follow it with `ofr attach`.
`--repo owner/name` (or `forge:owner/name`) also prepares a repository declared in
`factory.yaml` for every run of the task, such as a `deferred` one: §5.1's "requested
at launch". It is not an override; the run spec stays as the factory resolves it.

```text
$ ofr run --worker triage "Triage issue 12"
task 3f9c0a1b2d4e started for worker triage
[triage] sandbox ready: rust:1-bookworm
[triage] checked out vishnumg/open-factory-runtime at 5f42476  (/workspace/open-factory-runtime)
[triage] $ rustup component add clippy rustfmt  (exit 0)
[triage] claude-code started with claude-opus-5-5
[triage] ...
[triage] SUCCEEDED
```

With a blueprint, a task aimed at the foreman (or at nothing) walks the blueprint
from `start`, and `--stage S` starts at that stage. The foreman names each edge;
stages of other workers run as child runs; a gate pauses the task until you answer:

```text
$ ofr run "Add a --version flag"
task 3f9c0a1b2d4e started for the foreman
[foreman] stage triage (child run of triage)
...
[review] gate approval open at review: Read the pull request and the review.
         expects: 'approved' to hand off, or 'changes' with what to change.
         answer with: ofr answer 3f9c0a1b2d4e --stage review --gate approval "<answer>"
type the answer to gate `approval` of stage `review` and press Enter:
```

In a terminal you can type the answer there; otherwise, or later, use
`ofr answer TASK "approved"` (add `--stage` and `--gate` when several are open).
The answer records who gave it: your user name, or `--by NAME` when someone else
answers, such as `--by "claude for vishnu"`.
When no edge's condition holds, the worker asks you instead of guessing, and
`ofr answer` replies the same way.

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

[forges.github]
token_secret = "GITHUB_TOKEN"             # the secret that clones private repositories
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
  always available, and the starter uses it. This is a deliberate exception to §4,
  which says `model: <id>` selects the id on the default harness: a factory that
  uses it is not portable.
- **`mcpServers` replace level by level** (§4: a map declared lower replaces the
  inherited one): the servers at the top of `factory.yaml`, then
  `workerDefaults.mcpServers`, then a worker's. The lowest level that declares a map
  decides, so a worker can drop a factory-wide server.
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
  its root run's state, shown as BLOCKED while any of its runs waits for a person,
  with its blueprint position (the innermost stage, and its `displayName`).
- **Each run gets its own sandbox**, released when the run ends. An unknown runner
  name is an error, and a run spec with no runner uses `default_image`.
- **Agents reach ofr through an MCP server named `ofr`**, one URL and token per run.
  Without a blueprint it offers `spawn_worker`, limited by `spawnableBy` (§5.2). With
  one it offers `finish_stage` and `open_gate`, and core starts every child run. A
  factory's own MCP server named `ofr` is replaced, with a notice.
- **Blueprints (§5.3)**, following [Warp's blueprint docs](https://docs.warp.dev/factories/blueprints/)
  where the spec is silent:
  - The scope's worker names every edge with `finish_stage`, including a plain
    `to: review`, and writes the next child-run stage's `inputs`; a child run's final
    message is its stage's outputs. The outputs named on the edge to `end` are the
    scope's result; for the root scope, the task's.
  - Each stage is one message in a session; the harness process waits between turns.
    A later visit of a stage continues that worker's child run in the same scope.
  - A gate with `when` is opened by the stage's worker with `open_gate`; a gate
    without one opens once the stage's work is done. A nested scope's gates are
    checked by the enclosing scope's worker after the scope returns. Every open gate
    must be answered before the stage finishes. The worker judges whether an answer
    satisfies the gate's `outputs`, and may open the gate again.
  - When no edge's condition holds, the worker ends its turn with a question; the run
    is BLOCKED until `ofr answer` replies.
  - A stage-targeted task starts in the run of the worker driving that stage's scope,
    with the trigger's prompt as the stage's inputs.
  - A child run that fails fails its stage, its scope's run and the task.
  - The messages ofr sends a session are ofr's wording, in `ofr-core`'s `blueprint` module.
- **`${NAME}` in MCP server settings expands only declared secrets.**
- **Secret values are redacted** from activity and logs (values of 6 or more characters).
- **Repositories are cloned, and nothing more.** Before the agent starts, each
  repository in the run spec is cloned on its default branch into
  `/workspace/<name>` (`/workspace/<owner>-<name>` when two share a name), as the
  agent user, before the runner's setup commands (Warp's order). Branches, pushes
  and pull requests are left to the agents and the factory. The image needs git;
  a failed clone is an ERROR. A repository with no `codeForge` and no single
  `codeForges` entry is on `github`. The GitHub forge clones from github.com with
  the token secret named in ofrd.toml, used for the clone only; agents that push
  use their own secrets.
- **A run with exactly one repository starts inside it**: setup commands and the
  agent run in `/workspace/<name>`, as Warp works from the repository root. With
  several repositories, or none, they start in `/workspace`. Skills go to the agent
  user's `~/.claude/skills`, so a checkout is left untouched.
- **Network policy hosts are literal and lowercased** (Warp's rule; the spec says
  "literal hostnames or IP addresses"): a scheme, path, port, CIDR range or wildcard
  fails validation.
- **What this phase lacks fails closed**: a run with a `networkPolicy` or
  `cloudProviders` is an ERROR until egress enforcement and cloud identity exist.
- **Stopping or restarting ofrd fails runs in progress**, including runs waiting at a
  gate, with a reason; nothing is retried automatically. Resuming them comes with
  restart recovery in phase 3.

These follow from the spec and are not choices: a run gets every non-deferred
repository plus its `requiredRepos` (§5.1), and `networkPolicy` is a nullable
override (§4): a worker's replaces the factory's, `null` inherits, and `{}` denies
all non-platform egress.

## Layout

| Path | What it is |
| --- | --- |
| `crates/ofr-ofs` | The library: load (§2, §3), validate (schemas, §5), resolve (§4), and the starter factory as data |
| `crates/ofr-types` | The `/v1` API contract: ids, run states, activity, request and response bodies |
| `crates/ofr-core` | The runtime: tasks, runs, the blueprint walk with gates, the built-in orchestrator, the per-run MCP control server, and the adapter traits |
| `crates/ofr-store-sqlite`, `ofr-secrets-env`, `ofr-runner-docker`, `ofr-harness-claude-cli`, `ofr-forge-github` | The first adapters |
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
