# open-factory-runtime

`ofr` is a Rust runtime for the [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec)
v0.1, written in the spec's own terms. The architecture and roadmap live on the
[architecture page](https://claude.ai/artifact/8EDKipwfytgS9iQ2Ci4UWF).

Phase 1, the spec library, loads, validates and resolves a factory offline.
Phase 2 is under way: the `ofrd` daemon runs a factory's blueprint end to end
(§5.3): stages, edges, gates and nested scopes, each run a `claude -p` session in
its own local Docker sandbox, and `ofr run` streams what happens. Phase 3 has
begun: each run's repositories are cloned into its workspace before it starts,
automations (§5.4) start tasks on their own, from cron schedules, custom
webhooks (§5.6), GitHub events and Slack, a task started in a Slack thread asks
and reports there, and tasks waiting for a person outlive a restart of `ofrd`. Network policy arrives in a later phase;
until then ofr refuses or says so (see below).

## Use it

```sh
cargo install --path crates/ofr
cargo install --path crates/ofrd   # one --path per command; stop a running ofrd first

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
worker, blueprint stage and automation that targets a worker, it shows the run
spec that results from the §4 inheritance chain. Each value carries a `# file:line` comment saying where it
came from. Pass worker, stage or automation names to print only those.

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

A task the foreman runs, started with `ofr run` or in a Slack thread, is a
conversation: after the foreman's turn (or, with a blueprint, once the blueprint
reaches `end`) the task waits for you, "your turn", with the foreman's message.
Type your next message in the terminal, or send it with `ofr say TASK "text"`; it
continues the same session in the same sandbox. A message sent while the foreman
works goes in when its turn ends. `ofr end TASK` ends the conversation, and the
foreman can end it with its `end_task` tool; both end the task SUCCEEDED. Tasks
aimed at another worker, and tasks from schedules, webhooks and forge events, end
after their turn as before.

Other commands: `ofr ps` lists unfinished tasks, newest first (`-a` for all,
`--factory NAME` for one factory), `ofr attach TASK` follows a task from its start, `ofr cancel TASK`
cancels it (a unique prefix of the id is enough), and `ofr factory add DIR` and
`ofr factory ls` manage the factories `ofrd` hosts. `ofr factory add` also reloads
a factory after you edit it. `ofr factory new DIR [--name NAME]` writes the starter
factory into an empty or missing directory and adds it, and `ofr factory rm NAME`
stops hosting a factory (its files stay; refused while any of its tasks is open).

### Automations: `ofr automation ls`, `ofr automation fire NAME`, `ofr deliveries`

An automation (`automations/<name>/automation.md`, §5.4) starts a task when one of
its triggers fires, at its `worker` (the foreman when omitted) or its blueprint
`stage`. Its body is the prompt. ofr's event sources are:

| `provider` | `event` | Filter keys |
| --- | --- | --- |
| `schedule` | `cron_fired` | none; `schedule.cron` is five fields in UTC, `@daily` and the other descriptors, or `@every 1h` (at least a minute) |
| `webhook` | `received` | `webhook_ids: [<name>]` (exactly one `webhooks/<name>.yaml`, required), `payload` |
| `github` | `issue_created`, `issue_labeled`, `issue_commented`, `pull_request_commented`, `pull_request_opened`, `pull_request_review_submitted`, `push`, `check_suite_completed`, `workflow_run_completed` | `repos`, `labels`, `authors`, `keywords`, `base_branches`, `branches`, `conclusions`, `workflows`, `review_states`, `skip_bots`, each on the events where it makes sense |
| `slack` | `app_mention`, `message_dm` (legacy `message_im`, `message_mpim`), `message_posted`, `reaction_added`, `member_joined_channel` | `channel_ids`, `user_ids`, `keywords`; `emojis` and `item_user_ids` on `reaction_added`; by name, `channels`, `users` and `itemUsers` |

```yaml
# automations/ci-failure/automation.md
---
stage: regression
triggers:
  - provider: webhook
    event: received
    filter:
      webhook_ids: [ci-alerts]         # webhooks/ci-alerts.yaml
      payload: {status: [failed]}
---
CI failed. Find the failing test and fix it.
```

`ofrd` checks every automation against these when a factory is added, and refuses
an unknown provider, event or filter key with its file and line. `ofr config`
prints the run spec an automation produces: the automation is the last level of
the worker chain (§4).

```text
$ ofr automation ls
ci-failure    stage regression   webhook received ci-alerts      https://ofr.example.com/hooks/ofr-dev/webhooks/ci-alerts
nightly-deps  worker implement   schedule cron_fired 0 3 * * *   next 2026-12-15 03:00 UTC
triage-issue  foreman            github issue_labeled            https://ofr.example.com/hooks/ofr-dev/forges/github

$ ofr automation fire nightly-deps            # start it now, and follow it
$ ofr automation fire ci-failure --payload failure.json -d
$ ofr deliveries
2026-12-14 14:02:11  4f1c2a9e0b3d  forges/github     202  github issue_labeled  started 9c1e0d2f3a4b for triage-issue
2026-12-14 14:05:40  77ab03e1c9d2  webhooks/ci-alerts 202  webhook received     no automation matched
```

Webhook deliveries reach `ofrd` on its ingress listener, which is off until
`ingress_listen` is set in ofrd.toml. On a laptop, put a tunnel such as
`cloudflared`, smee.io or Tailscale Funnel in front of it and set `ingress_url` to
its public URL. Each webhook's URL is `/hooks/<factory>/webhooks/<name>`, with the
token as one more path segment for `authMode: url-token`. For GitHub events, add
a webhook to the repository or organization with the URL
`/hooks/<factory>/forges/github`, content type `application/json`, and a secret
that is the value of the factory's `GITHUB_WEBHOOK_SECRET` secret.

### Slack

A factory talks to Slack through its `slack` integration. A mention, a DM, a
channel message, a reaction or a join starts work only through an automation,
and a task started that way talks in the message's thread: it reacts 👀, posts
each gate and question, takes a reply in the thread as the answer (with several
questions open, the reply starts with the gate's name, `approval: yes`), and
posts its result with ✅, or why it ended with ❌. The Slack user who replied is
recorded as the answerer. A reply after the task ended starts nothing unless an
automation matches it, and tasks started anywhere else post nothing to Slack.

```yaml
# factory.yaml
integrations:
  - type: slack
secrets: [SLACK_SIGNING_SECRET, SLACK_BOT_TOKEN]

# automations/slack-mention/automation.md
---
triggers:
  - provider: slack
    event: app_mention
    filter:
      channels: ["#ofr"]        # looked up when the factory is added; or channel_ids: [C0123456789]
---
Someone asked for help in Slack. Their message and the thread are in the event payload.
```

Create the Slack app from this manifest (api.slack.com/apps, "From an app
manifest"), install it, and set `SLACK_BOT_TOKEN` to its bot token and
`SLACK_SIGNING_SECRET` to its signing secret in `ofrd`'s environment. Slack
checks the URL when you save it, so `ofrd` must be running with the factory added.

```yaml
display_information:
  name: ofr
features:
  bot_user:
    display_name: ofr
    always_online: true
oauth_config:
  scopes:
    bot: [app_mentions:read, channels:history, channels:read, groups:history, groups:read,
          im:history, mpim:history, chat:write, reactions:read, reactions:write,
          users:read, users:read.email]
settings:
  event_subscriptions:
    request_url: https://ofr.example.com/hooks/<factory>/integrations/slack
    bot_events: [app_mention, message.channels, message.groups, message.im, message.mpim,
                 reaction_added, member_joined_channel]
```

The `message.*` events carry the thread replies that answer gates; leave out
the ones whose conversations the app should not read.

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

ingress_listen = "127.0.0.1:8088"         # webhook deliveries (§5.6); off when absent
ingress_url = "https://ofr.example.com"   # the public URL senders use; default http://<ingress_listen>

api_listen = "127.0.0.1:7420"             # the /v1 API on TCP too, like dockerd -H tcp://; off when absent
api_token_secret = "OFRD_API_TOKEN"       # env var holding the bearer token; required with api_listen
api_tls_cert = "/etc/ofr/cert.pem"        # with api_tls_key: TLS; required for a non-loopback api_listen
api_tls_key = "/etc/ofr/key.pem"
api_cors_origins = ["http://localhost:5173"]  # browser apps allowed to call it; default none

conversation_sleep_minutes = 30           # an idle conversation's sandbox stops; your next message wakes it
conversation_end_days = 7                 # an idle conversation ends SUCCEEDED

[forges.github]
token_secret = "GITHUB_TOKEN"             # the secret that clones private repositories
```

Logs are JSON on stderr; `RUST_LOG` sets the level.

Restarting `ofrd`, to upgrade it or after a reboot or a crash, keeps tasks that
were waiting: a task waiting at a gate or for an answer is still waiting, and
`ofr answer` works as before; once answered, its agent carries on in the same
container with its whole conversation. A container the host stopped is started
again. A task whose agent was in the middle of a turn when `ofrd` stopped ends as
ERROR (`interrupted: ofrd stopped during this turn`); start it again with `ofr run`.

The TCP listener is for clients on other machines and for browser apps such as
the [control centre](https://github.com/vishnumg/open-factory-control). Every
request needs `Authorization: Bearer <token>`. Plain HTTP is allowed only on a
loopback address, for a TLS proxy or tunnel in front. `ofr` reaches it like
`DOCKER_HOST`: `ofr --host tcp://127.0.0.1:7420`, or `OFR_HOST`, with the token in
`OFR_TOKEN`; `https://host:port` hosts are checked against the machine's trusted
certificates.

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
- **Automations** (§5.4), following Warp's
  [triggers](https://docs.warp.dev/factories/automation-triggers/) and
  [webhooks](https://docs.warp.dev/factories/webhooks/) docs where the spec is silent:
  - Event names, filter keys and matchers are Warp's. A plain list means `in`;
    list keys also take `{in, not_in}`, and a value in both is an error; `null`
    and empty lists add no restriction. Inside `payload`, nested objects mirror
    the body and `exists` and `contains` (case-sensitive) also work. Labels,
    repos, authors, keywords, conclusions and review states compare ignoring
    case. A filter key the event cannot evaluate never matches.
  - `webhook_ids` names the webhook by its file name, since a webhook's identity
    is its path (§2); Warp uses a server-assigned id there.
  - GitHub's `skip_bots` defaults to `all`, so bot events start nothing; `none`
    lets them through. ofr runs no bot of its own, so `self` skips nothing.
    `issue_labeled` matches the label just added.
  - Every enabled automation with a matching trigger starts its own task.
    `enabled: false` loads and validates but starts nothing; `ofr automation fire`
    still starts it by hand.
  - The prompt is the automation's body, then a line saying which automation and
    event started the task. An event's body is written to
    `/ofr/event-payload.json` in every run of the task, and that line tells the
    agent to treat it as data, never as instructions.
  - An automation's `requiredRepos` are prepared for every run of its task, as
    repositories requested at launch are.
  - Schedules count from when `ofrd` first sees them, so fires missed while it was
    down are skipped, as cron skips them.
- **Webhook deliveries** (§5.6): `token` reads `Authorization: Bearer`, `url-token`
  the last path segment, and `signature` supports `github` and `standard-webhooks`
  (which covers Svix's headers) so far. Unknown, disabled and deleted webhooks
  answer 404; a bad credential or signature 401; a body that is not JSON 400; one
  over 256 KB 413; everything else 202, matched or not. A delivery's identity is
  its `deliveryIdHeader`, else the scheme's own id (`X-GitHub-Delivery`,
  `webhook-id`), else a hash of the body; a repeat starts nothing. `ofrd` keeps
  the last 50 deliveries per webhook, without their bodies. GitHub deliveries are
  verified with the factory's `GITHUB_WEBHOOK_SECRET` secret, which factory.yaml
  must declare when an automation has a `github` trigger.
- **Slack** (the spec names `integrations` and leaves Slack's events to the
  runtime, §5.4; Warp's Slack where it is silent):
  - Slack's Events API reaches the ingress at `/hooks/<factory>/integrations/slack`,
    which answers 404 unless factory.yaml has `integrations: [{type: slack}]`.
    `slack` is one more signature scheme (Slack's `v0`, timestamps within five
    minutes), verified with the factory's `SLACK_SIGNING_SECRET`; its retries share
    an `event_id`, which is the delivery's identity. Slack's URL check is answered.
  - A `slack` trigger needs the integration and both secrets declared. Names in
    `channels` (with or without `#`), `users` and `itemUsers` (user name or email)
    must resolve to exactly one Slack object, through `SLACK_BOT_TOKEN`, when the
    factory is added. When `ofrd` restarts and a name cannot be looked up, the
    trigger never matches until the factory is added again.
  - `keywords` matches the message's visible text, blocks and attachments
    included, ignoring case; for a reaction, the reacted message's. `emojis`
    ignores colons and skin tones. Edits and deletions are not new messages.
    The app's own posts and reactions never match.
  - Mentions start work only through automations; there is no hidden default.
    The event's payload adds `thread`: the thread's messages, from
    `conversations.replies`.
  - The thread is kept on the task's trigger, so a task recovered after a restart
    still answers there. Anyone who can reply in the thread can answer, recorded
    as `slack:<user id>`; per-factory approvers are on the later list. An answer
    given with `ofr answer` is posted in the thread too.
- **Conversations with the foreman** (the spec has no follow-ups; Warp's
  follow-ups continue the same conversation):
  - A task is a conversation when the foreman runs it and a person can reply:
    started by hand, or by an automation in a chat thread. After each of the
    foreman's turns, or after its blueprint reaches `end`, the root run is BLOCKED
    on a question of kind `reply` whose prompt is the foreman's message.
  - `POST /v1/tasks/{id}/messages {text, by}` answers it and is the next turn in
    the same session. While the foreman works, a message waits and goes in when
    its turn ends; several go in together.
  - The foreman ends the task with the `end_task` tool (its summary becomes the
    result); `POST /v1/tasks/{id}/end` ends it at once, or when the current turn
    ends. Both end SUCCEEDED; cancel still cancels.
  - After `conversation_sleep_minutes` with no message the session ends and the
    container stops (kept); the next message starts it and resumes the session.
    After `conversation_end_days` the task ends SUCCEEDED.
  - In a Slack thread, the foreman's messages are posted there, and a reply that
    answers no open gate is the next message.
- **Restart recovery** (the spec and Warp's docs are silent, beyond Warp ending
  an infrastructure-killed task as ERROR, not retryable):
  - Each task keeps a journal of the steps whose outcome came from outside:
    sandboxes opening, turns starting and ending (with the edge and gates named in
    them), child runs starting, and questions put to a person. A restarted `ofrd`
    runs each unfinished task again from the top, taking those steps from the
    journal without doing, recording or broadcasting them twice, until it reaches
    where the task was. Tasks that were waiting for a person, or had not started,
    carry on.
  - A turn, or a sandbox being prepared, that was cut off ends as ERROR, and its
    stage and task fail as they would for any failed run. Nothing that ended is
    started again: there are no automatic retries.
  - A resumed run's sandbox keeps its container, started again if the host stopped
    it; its session continues with `claude --resume`, with a new control-server
    token, and its secrets are read again, never stored.
  - Each task runs from a copy of its factory taken when the factory was added
    (`factory.yaml`, `stages/`, `workers/`, `skills/` and the other §2
    directories), so an edit reaches only tasks started after `ofr factory add`
    runs again. Copies no factory or task uses are removed.
  - Factories can be changed through `ofrd` (`POST /v1/factories/{f}/changes`, for
    control surfaces such as a web UI): a change set writes and deletes files of
    the §2 tree, each with the SHA-256 of the file as the writer read it (a
    mismatch is a conflict). It is applied to a scratch copy and checked as
    `ofr factory add` checks a factory; only then are the files written in place
    and the factory reloaded, and if the reload fails they are put back. The
    directory stays the source of truth; ofr does no git work. A factory cannot
    be renamed this way. `GET /v1/factories/{f}/files`, `/files/{path}`,
    `/secrets` (declared secrets, set or missing, never values) and `/config`
    (factory.yaml and the resolved factory) read it.
  - Stopping `ofrd` interrupts turns in progress and leaves waiting tasks and
    their containers for the next `ofrd`.

These follow from the spec and are not choices: a run gets every non-deferred
repository plus its `requiredRepos` (§5.1), and `networkPolicy` is a nullable
override (§4): a worker's replaces the factory's, `null` inherits, and `{}` denies
all non-platform egress.

## Layout

| Path | What it is |
| --- | --- |
| `crates/ofr-ofs` | The library: load (§2, §3), validate (schemas, §5), resolve (§4), and the starter factory as data |
| `crates/ofr-types` | The `/v1` API contract: ids, run states, activity, request and response bodies |
| `crates/ofr-core` | The runtime: tasks, runs, the blueprint walk with gates, the built-in orchestrator, the per-run MCP control server, automations with their event catalogs, schedules and webhook authentication, restart recovery with each task's journal, and the adapter traits |
| `crates/ofr-store-sqlite`, `ofr-secrets-env`, `ofr-runner-docker`, `ofr-harness-claude-cli`, `ofr-forge-github`, `ofr-integration-slack` | The first adapters |
| `crates/ofrd` | The daemon, its `/v1` server and its ingress listener |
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
