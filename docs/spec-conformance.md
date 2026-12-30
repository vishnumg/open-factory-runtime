# Spec conformance

ofr implements the [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec)
v0.1 and v0.2.0. Conformance to the spec is ofr's first priority. Where the spec is silent,
ofr follows [Warp's Factories documentation](https://docs.warp.dev/factories), and
where neither says anything, ofr makes its own choice. Every such choice is listed
on this page.

## Spec version

ofr reads two versions, and `schemaVersion` in `factory.yaml` says which one a
factory uses. The JSON Schemas of each are vendored byte for byte in
[`crates/ofr-ofs/schemas`](../crates/ofr-ofs/schemas):

| `schemaVersion` | open-factory-spec commit |
| --- | --- |
| `"0.1"` | [`a2e08ab`](https://github.com/warpdotdev/open-factory-spec/tree/a2e08ab586c0c962b19a74cec89781c8bd6f88fa) |
| `"0.2.0"` | [`131a6e0`](https://github.com/warpdotdev/open-factory-spec/tree/131a6e04ef01c287967a0470a55a9cf48b05b907) |

A factory without the new parts of 0.2.0 means the same in both. `ofr init` still
writes a 0.1 factory. Of what 0.2.0 adds:

- **Hooks are refused.** The spec wants a runtime that cannot run a declared hook
  to reject the factory, not to leave the hook out (§4), so a `hooks` list that is
  not empty is a validation error.
- **Shared components are refused.** Resolving them is optional for a runtime, but
  leaving one out silently is not allowed (§4.1). `extends`, files in `imports/`,
  `routers/`, folders and files named `@<alias>`, and `model: router:<alias>/<name>`
  are validation errors.
- **`agentDefaults`**, the deprecated name of `workerDefaults`, works and gives a
  warning.
- **`workerDefaults` may leave out `model` and `harness`** when every worker has its
  own. A worker without either is a validation error.

Warp Factories' own `v1alpha1` format is a different format: ofr identifies it and
exits with code 2.

## Required by the spec

These follow directly from the spec and are not choices:

- A run receives every non-deferred repository plus its `requiredRepos` (§5.1).
- `networkPolicy` is a nullable override (§4): a worker's policy replaces the
  factory's, `null` inherits, and `{}` denies all non-platform egress.

## Factory resolution

- **The default harness is `claude-code`.** A bare `model: <id>` selects `<id>` on
  the runtime's default agent harness (§4), which for ofr is claude-code
  (`claude -p`).
- **`model: <harness>:<model>`** is also accepted, such as `model: codex:gpt-5`.
  ofr splits on the colon only when the prefix is a harness type the spec names
  (`oz`, `claude-code`, `codex`, `gemini`, `pi`), so model ids containing their
  own colons, such as `custom:my-endpoint`, stay whole. This is a deliberate
  exception to §4, which says `model: <id>` selects the id on the default harness:
  a factory that uses it is not portable. The spec's `harness: {type, model}` form
  is always available, and the starter factory uses it.
- **`mcpServers` replace level by level** (§4: a map declared lower replaces the
  inherited one): the servers at the top of `factory.yaml`, then
  `workerDefaults.mcpServers`, then a worker's. The lowest level that declares a
  map decides, so a worker can drop a factory-wide server.
- **Every `runner` field must name an existing `runners/<name>.yaml`**, in
  `workerDefaults`, `scorerDefaults`, workers, automations, scorers and a suite's
  `correctnessScorer`. §5.2 states this for workers, and the schema describes
  every `runner` field the same way.
- Under literal §4 rules, a `model:` or `harness:` override keeps inheriting
  `reasoningLevel` and `auth` until they are set or cleared with `null`.
- **Network policy hosts are literal and lowercased** (Warp's rule; the spec says
  "literal hostnames or IP addresses"): a scheme, path, port, CIDR range or
  wildcard fails validation.

## Runs

- **Runs have seven states**: `QUEUED`, `INPROGRESS`, `BLOCKED`, `SUCCEEDED`,
  `FAILED` (with a reason), `ERROR` and `CANCELLED`. `ERROR` means the run could
  not start (a missing secret, a failing setup command); `FAILED` means the agent
  ran and failed. A task's state is its root run's state, shown as `BLOCKED` while
  any of its runs waits for a person, with its blueprint position (the innermost
  stage, and its `displayName`).
- **Each run gets its own sandbox**, released when the run ends. An unknown runner
  name is an error, and a run spec with no runner uses `default_image`.
- **Agents reach ofr through an MCP server named `ofr`**, with one URL and token
  per run. Without a blueprint it offers `spawn_worker`, limited by `spawnableBy`
  (§5.2). With one it offers `finish_stage` and `open_gate`, and the core starts
  every child run. A factory's own MCP server named `ofr` is replaced, with a
  notice.
- **A factory can come from GitHub.** The spec does not say where a factory is kept.
  ofr takes one from a folder of a branch and uses its new versions, unless they are
  not valid or automatic updates are off.
- **Every run but a judge's has a `deliver` tool**, which hands a file or a link to
  the person. ofr keeps the file after the sandbox is gone, and judges get it.
- **`${NAME}` in MCP server settings expands only declared secrets.**
- **Where secret values come from** is left to the runtime. A value set in ofr
  belongs to a project (a repository the task was started with, or its GitHub
  event's), a factory or everyone; the first found wins in that order, then
  `ofrd`'s environment, then its secret store. One that cannot be read stops the
  run, as do two projects of one task with different values. A harness's logins
  are read from one of these places together.
- **Secret values are redacted** from activity and logs (values of 6 or more
  characters).
- **Cloud identity fails closed**: a run with `cloudProviders` ends as `ERROR`
  when `ofrd` has no HTTPS issuer URL.

## Harnesses

See [Harnesses](harnesses.md). The spec names `oz`, `claude-code`, `codex`, `gemini`
and `pi`, and leaves how a runtime runs them open:

- **`claude-code`, `codex`, `gemini` and `pi` have dedicated adapters.** `oz` ends
  the run as `ERROR`: it needs a Warp account and has no local interface that
  reports activity and continues a session.
- **Other types are configured in `ofrd.toml`**, as agents that speak ACP or UHP. A
  factory that uses one is portable only to a runtime that has the same type.
- **The run's container is the agent's sandbox.** An agent's own sandbox is off and
  its permission requests are allowed.
- **What a harness cannot do is said, not hidden**: an MCP server it does not support
  is left out with a notice, and a `model` it refuses ends the run as `ERROR`.
- **Skills** go where the agent looks for them in the agent user's home
  (`~/.claude/skills` or `~/.agents/skills`), so a checkout is left untouched.

## Network policy

See [Network policy](network-policy.md). The spec defines `{}` and the replace
rule; these choices fill its gaps, following Warp where it has an answer:

- **Platform egress** (the spec does not list it) is what Warp always allows:
  ofr's control server, the harness's model API, the forge hosts of the run's
  repositories, and the hosts of its URL MCP servers. `deniedHosts` cannot
  remove them.
- **A policy with only `deniedHosts` allows every other host** (Warp's reading).
  Under §4's replace rule this is the only case where `deniedHosts` changes
  anything.
- **Blocked hosts are reported** as an `egress_blocked` activity entry, once per
  host per run, without changing the run's state (Warp's
  `network/egress_blocked` diagnostic).
- **Enforcement is HTTP proxying** on a network with no route out: anything
  that does not use the proxy fails closed.

## Runners

- **A registry credential is a Docker config JSON** (`{"auths": {...}}`), and the
  image's registry must be one of its `auths` (Warp's rule). The spec says only
  "secret name holding registry credentials".
- **What the runner cannot provide fails closed**: macOS and Windows runners,
  another architecture than the host's, and `computerUse` end as `ERROR`.

## Cloud identity

See [Cloud identity](cloud-identity.md). The spec names the fields only ("cloud
provider identity federation used by worker runs"); these choices follow Warp:

- **ofrd is the OIDC issuer**, at `<ingress_url>/oidc`, one per `ofrd`. Tokens
  are RS256, valid for one hour, refreshed every 30 minutes.
- **The subject is `factory:<factory>:worker:<worker>`**, so a trust policy can
  admit one worker of one factory.
- **Runs get Warp's variables**: `AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`
  and `AWS_ROLE_SESSION_NAME` for AWS; `GOOGLE_APPLICATION_CREDENTIALS` and
  `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` for GCP, pointing at an
  `external_account` credential file that reads the token file.
- **Token exchange hosts are platform egress** under a network policy.

## Repositories

- **Repositories are cloned, and nothing more.** Before the agent starts, each
  repository in the run spec is cloned on its default branch into
  `/workspace/<name>` (`/workspace/<owner>-<name>` when two share a name), as the
  agent user, before the runner's setup commands (Warp's order). Branches, pushes
  and pull requests are left to the agents and the factory. The image needs git;
  a failed clone is an `ERROR`.
- A repository with no `codeForge` and no single `codeForges` entry is on
  `github`. The GitHub forge clones from github.com with the token secret named in
  `ofrd.toml`, used for the clone only; agents that push use their own secrets.
- **A run with exactly one repository starts inside it**: setup commands and the
  agent run in `/workspace/<name>`, as Warp works from the repository root. With
  several repositories, or none, they start in `/workspace`.
- `--repo` and `SubmitTask.repos` implement §5.1's "requested at launch": they
  prepare repositories for every run of the task. §5.1 requires only
  `requiredRepos` to be declared, so ofr also accepts a repository factory.yaml
  does not declare, on one of its `codeForges` (the forge prefix may be left out
  when there is one). A general factory can then keep `repositories: []` and let
  each task name its project; the forge's token bounds what a run can reach. A
  repository on a forge `codeForges` does not list is refused.

- **A task's `repos`** are those requested at launch or by its automation, then the
  repository its GitHub event came from, then those its root run checks out anyway.
  The event's repository is only shown: `requiredRepos` still decides what is cloned.

## Submitting tasks

The spec has manual triggers with a target and a prompt (§5.4) and says nothing of
how a caller keeps track of them. In ofr:

- `labels` on a submission are the caller's own. ofr keeps and returns them, filters
  by them, and never shows them to an agent.
- An `Idempotency-Key` belongs to one factory and is kept as long as its task.
- `factoryCommit` is read from Git when the factory is loaded, only if the factory's
  own files are exactly as that commit has them. ofr changes nothing in Git.
- **Tries** (ofr's extension, `ofr try`): one sealed task with a factory that is not
  added. It gets no secret but the harness's login and those named for it. See
  [Trying a factory](running-tasks.md#trying-a-factory).

## Blueprints

Following [Warp's blueprint documentation](https://docs.warp.dev/factories/blueprints/)
where §5.3 is silent:

- The scope's worker names every edge with `finish_stage`, including a plain
  `to: review`, and writes the next child-run stage's `inputs`. A child run's
  final message is its stage's outputs. The outputs named on the edge to `end` are
  the scope's result; for the root scope, the task's.
- Each stage is one message in a session; the harness process waits between turns.
  A later visit of a stage continues that worker's child run in the same scope.
- A gate with `when` is opened by the stage's worker with `open_gate`; a gate
  without one opens once the stage's work is done. A nested scope's gates are
  checked by the enclosing scope's worker after the scope returns. Every open gate
  must be answered before the stage finishes. The worker judges whether an answer
  satisfies the gate's `outputs`, and may open the gate again.
- **`x-answers` on a gate** (ofr's extension) lists the answers a person chooses
  from: different, non-empty texts, checked by `ofr validate`. §5.3 has only
  `outputs`, a sentence for the worker, which stays what the worker judges by. Text
  that is one of the answers, in any letter case, counts as choosing it.
- **`x-task-list` on the blueprint and `x-approves-tasks` on a gate** (ofr's
  extensions) give a project a [list of tasks](task-lists.md) that ofr starts one
  after another. The spec has no work items.
- When no edge's condition holds, the worker ends its turn with a question; the
  run is `BLOCKED` until a person replies.
- A stage-targeted task starts in the run of the worker driving that stage's
  scope, with the trigger's prompt as the stage's inputs.
- A child run that fails fails its stage, its scope's run and the task.
- The messages ofr sends a session are ofr's wording, in the `blueprint` module of
  `ofr-core`.

## Automations and webhooks

Following Warp's [triggers](https://docs.warp.dev/factories/automation-triggers/)
and [webhooks](https://docs.warp.dev/factories/webhooks/) documentation where §5.4
and §5.6 are silent:

- Event names, filter keys and matchers are Warp's. See
  [Automations and webhooks](automations.md#filters) for the matching rules.
- `webhook_ids` names the webhook by its file name, since a webhook's identity is
  its path (§2); Warp uses a server-assigned id there.
- GitHub's `skip_bots` defaults to `all`. ofr runs no bot of its own, so `self`
  skips nothing.
- Every enabled automation with a matching trigger starts its own task.
  `enabled: false` loads and validates but starts nothing.
- The prompt is the automation's body, then a line naming the automation and
  event. The event's body is written to `/ofr/event-payload.json` in every run of
  the task, to be treated as data, never as instructions.
- An automation's `requiredRepos` are prepared for every run of its task, as
  repositories requested at launch are.
- Schedules count from when `ofrd` first sees them. A fire missed by more than five
  minutes, while `ofrd` was down or its machine slept, does not happen by itself:
  it is listed, once for each schedule, until a person runs or skips it.
- A person can pause an automation without changing its file. `ofrd` keeps that
  apart from `enabled`.
- Webhook authentication: `token` reads `Authorization: Bearer`, `url-token` the
  last path segment, and `signature` supports `github` and `standard-webhooks`.
  Response codes, delivery identity and retention are described in
  [Automations and webhooks](automations.md#responses).
- GitHub deliveries are verified with the factory's `GITHUB_WEBHOOK_SECRET`
  secret, which `factory.yaml` must declare when an automation has a `github`
  trigger.

## Slack

The spec names `integrations` and leaves Slack's events to the runtime (§5.4);
ofr follows Warp's Slack integration where the spec is silent:

- One Slack app serves every factory (ofr's choice: the spec is silent, and
  Warp's app per factory relies on Warp creating apps for you). Its Events API
  reaches the ingress at `/hooks/slack`, and events are offered to the factories
  whose `factory.yaml` has `integrations: [{type: slack}]`.
- A reply in a task's thread goes to that task. Other events go to the
  automations that match; two factories cannot claim the same events in one
  channel, so the channel decides the factory. Events that reach no task and
  match no automation are dropped.
- `slack` is one more signature scheme (Slack's `v0`, timestamps within five
  minutes), verified with `ofrd`'s own `SLACK_SIGNING_SECRET`. Slack's retries
  share an `event_id`, which is the delivery's identity. Slack's URL check is
  answered.
- Mentions start work only through automations; there is no hidden default.
- The thread is kept on the task's trigger, so a task recovered after a restart
  still answers there. Anyone who can reply in the thread can answer.

See [Slack](slack.md) for configuration and matching rules.

## Linear

The spec leaves Linear's events to the runtime (§5.4) too. ofr has one of Warp's,
`issue_labeled`, with its `labels`, `team_ids`, `project_ids`, `teams` and
`projects` filters. Its other events and filters are refused. Ofr's choices:

- One Linear app serves every factory, as with Slack, at `/hooks/linear`. `linear`
  is one more signature scheme: `Linear-Signature` over the body, whose
  `webhookTimestamp` must be within five minutes.
- `teams` and `projects` are compared with the names in the event, not looked up.
- A comment by a person on the issue goes to the task that works on it. In Warp a
  comment needs an automation or an agent session of its own.
- One task of a factory works on an issue at a time.
- Warp moves an issue to a started status and leaves the rest to a person. ofr
  also moves it to a completed one once the task's pull requests are merged.
- The issue's repository, from its Linear project or its text, is added as one
  requested at launch (§5.1).

See [Linear](linear.md).

## Conversations with the foreman

The spec has no follow-ups; Warp's follow-ups continue the same conversation.

- A task is a conversation when the foreman runs it and a person can reply: started
  by hand, or by an automation in a chat thread or on an issue. After each of the foreman's turns,
  or after its blueprint reaches `end`, the root run is `BLOCKED` on a question of
  kind `reply` whose prompt is the foreman's message.
- `POST /v1/tasks/{id}/messages {text, by}` answers it and is the next turn in the
  same session. While the foreman works, messages wait and go in together when its
  turn ends, or, while a blueprint stage runs, with that stage's outputs. Waiting
  messages are saved, so a restart keeps them.
- The spec says nothing about work after `end`; in Warp, "a follow-up resumes the
  stage it concerns rather than repeating intake". After `end`, `finish_stage` takes
  any stage of the root scope as `to`, with its `inputs`. The blueprint's edges and
  gates then hold until the next `end`, where the task waits again. The foreman may
  do this in answer to a message or in a turn it takes by itself.
- The child runs of the root scope stay open until a conversation ends, so each
  follow-up continues the same worker sessions. Their run scorers therefore judge
  them when the task ends. Tasks that are not conversations end at `end`, as before.
- The spec has no event for work a task produced; in Warp the foreman acts when its
  pull request merges. A conversation's foreman has the tool `follow_pull_request
  {url}`, for pull requests on the factory's `codeForges`. `ofrd` checks each one
  every minute with the forge's clone token, and a merge becomes a message from the
  forge (`by: github`), delivered once like any message. Unmerged closes, comments,
  reviews and checks are not delivered. This is not a trigger: §5.4 events still
  only start tasks.
- The foreman ends the task with the `end_task` tool (its summary becomes the
  result); `POST /v1/tasks/{id}/end` ends it at once, or when the current turn
  ends. Both end `SUCCEEDED`; cancel still cancels.
- After `conversation_sleep_minutes` with no message and no output from the task's
  agents, background subagents included, the session ends and the container stops
  (kept); the next message starts it and resumes the session. A task waiting at a
  gate follows the same rule.
  The containers of the task's finished runs stop too (kept until the task
  ends, not started again).
  After `conversation_end_days` the task ends `SUCCEEDED`.

## Restart recovery

The spec and Warp's documentation are silent here, beyond Warp ending an
infrastructure-killed task as `ERROR`, not retryable.

- Each task keeps a journal of the steps whose outcome came from outside:
  sandboxes opening, turns starting and ending (with the edge and gates named in
  them), child runs starting, and questions put to a person. A restarted `ofrd`
  replays each unfinished task from the top, taking those steps from the journal
  without repeating, recording or broadcasting them, until it reaches where the
  task was. Tasks that were waiting for a person, or had not started, continue.
- A turn, or a sandbox being prepared, that was cut off, that failed, or that
  wrote nothing for `turn_silence_hours`, puts a `retry` question to a person
  instead of ending its task: `retry` goes on in the same session and sandbox, or
  starts the run over when they are gone, and `stop` (also after
  `conversation_end_days` without an answer) ends the run as `ERROR` or `FAILED`,
  and its stage and task with it. Nothing is tried again without that answer. Runs
  an agent spawned, benchmark trials and judges end without asking.
- **Runs at once**: at most `runs_at_once` runs (default 3) prepare a sandbox or
  take a turn at a time, over all factories. The rest wait as `QUEUED`, with the
  reason. Tasks that have begun go first, then new ones, then benchmark trials and
  judges. A run that waits for a person, or for a run it spawned, makes room.
- **Spending limits**: a task (default $10) or a factory in a calendar month
  (default $150) that has spent its limit puts a `limit` question to a person
  before its next run or turn: `raise` it, or `stop`, which ends the run as
  `FAILED`. The harness gets what is left as its own budget. Runs an agent
  spawned, benchmark trials and judges end without asking.
- A resumed run keeps its container, started again if the host stopped it. Its
  session continues where the agent kept it, such as with `claude --resume`, with a
  new control-server token, and its secrets are read again, so it takes values set
  meanwhile.
- Each task runs from a copy of its factory taken when the factory was added
  (`factory.yaml`, `stages/`, `workers/`, `skills/` and the other §2
  directories), so an edit reaches only tasks started after `ofr factory add`
  runs again. Copies no factory or task uses are removed.
- Stopping `ofrd` interrupts turns in progress, which then ask, and leaves waiting
  tasks and their containers for the next `ofrd`.

## Scorers

See [Evaluation](evaluation.md).

- **A judgment is a run**: a judge run of the task it judges, under the judged
  run, with the scorer's run spec. It has no repositories, network policy,
  cloud identity or skills; its only tool is `submit_score`. It never changes
  the task's state.
- **When a unit is complete** (§5.7 says scorers evaluate "completed work"): a
  worker's run ending `SUCCEEDED` or `FAILED`, a stage's worker naming the edge
  out of the stage, a task ending `SUCCEEDED` or `FAILED`. Runs ending `ERROR`
  or `CANCELLED` are not judged automatically.
- **`samplingRate`** is applied as one draw per scorer and unit, derived from a
  hash of the task, scorer and unit, so it never changes.
- **Top-level `mcpServers` apply to judges** as the level above
  `scorerDefaults`, as they apply to workers above `workerDefaults`.
- **Evidence**: rubric, transcript (tool results cut to 8 KB), result, and each
  checked-out repository's diff from its checkout commit (cut to 200 KB).
  A run's last diffs that could be read are kept, so a sandbox that cannot be
  read, as after a restart, never clears them (see
  [Evaluation](evaluation.md#evidence)).
- **A judge that returns no label is a scoring error**, never a failing
  verdict, and is not retried. A judge cut off by a restart is not resumed.
- **`ofr score`** judges on demand with the factory as it is added now; a new
  score of a unit replaces the earlier one.

## Benchmarks

See [Evaluation](evaluation.md#benchmarks).

- **A trial is an ordinary task** with the suite's target and the benchmark
  task's prompt. A stage suite's trial enters the stage as a task started there
  does, and ends when the stage finishes (a nested scope runs to its end).
- **Configurations apply like automation overrides** (§4): a worker's `model`
  or `harness` replaces the resolved one on every run of that worker in the
  trial. A suite without configurations runs once, as configuration `factory`.
- **`startingRepoRefs`** are checked out at their commits; in the shorthand
  form the part before `:` is a forge name or one of its hosts. A pinned
  repository the run spec does not list is added, as a launch repository.
- **Correctness** is a built-in judge (`correctness`): rubric =
  `successCriteria`, labels `pass` 1.0 and `fail` 0.0, passing 1.0; run spec =
  `scorerDefaults`, then `correctnessScorer`. Factory scorers whose target the
  trial covers judge it at 100%.
- **Gates and decisions block a trial** (Warp's way): it is judged as it
  stands and stays `BLOCKED`. Trials are never conversations.
- **Sealed trials** (ofr's choice, on request) work on private copies of their
  repositories, with a stand-in for `gh`, and get only the secrets a worker names in
  `x-test-secrets` (ofr's extension) beside the harness's login.
- **`x-check` and `x-answer` in a benchmark task** (ofr's extension): a script that
  looks at a sealed trial's pull request before the judge does, and the answer to
  give at gates, so that a trial does not block there.
- **`x-past-tasks` and `x-comparisons` in `worker.md`** (ofr's extension) are for
  [improvement rounds](evaluation.md#improvement-rounds): past tasks as files, and
  the command that compares a changed factory with the current one.
- **At most 2 trials at once** by default (`--parallel`). No repetitions; no
  automatic retries.
- **Summaries follow Warp**: finished trials only (average cost and time:
  succeeded trials only, ofr's choice), a missing score is not a
  zero, total cost includes failed trials and judging, scoring errors are
  counted apart.

## Traces

The spec says nothing about telemetry. See [Traces](telemetry.md).

- **Each task is one OpenTelemetry trace** whose id is the task id: a span per
  run, nested as the runs are, a span per agent turn and a span per tool call.
- **Traces go to Langfuse** when `[langfuse]` is set, otherwise to the endpoint
  in OpenTelemetry's standard `OTEL_EXPORTER_OTLP_*` variables, over OTLP/HTTP
  with JSON bodies.
- **Tool input and output on spans is cut to 8 KB per call.**
