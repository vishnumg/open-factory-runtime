# Running tasks

This guide covers how work moves through ofr: tasks and runs, blueprints and
gates, conversations with the foreman, and what happens when `ofrd` restarts.

## Tasks and runs

Work enters ofr only through a trigger (§5.4): a manual submission (`ofr run`, the
`/v1` API), a schedule, a webhook, a forge event, or a Slack or Linear event. Each trigger
starts a **task**, aimed at a worker or a blueprint stage. A task is made of one
or more **runs**: the root run, plus a child run for each stage handled by
another worker, or each worker spawned by an agent.

Every run is one agent session in its own sandbox. A run has one of seven states:

| State | Meaning |
| --- | --- |
| `QUEUED` | Accepted, not yet started |
| `INPROGRESS` | The agent is working |
| `BLOCKED` | Waiting for a person: a gate, a question, or the next message in a conversation |
| `SUCCEEDED` | Finished successfully |
| `FAILED` | The agent ran and failed (with a reason) |
| `ERROR` | The run could not start or was cut off, and was [not tried again](#when-work-is-cut-off) |
| `CANCELLED` | Cancelled by a person |

A task's state is its root run's state, shown as `BLOCKED` while any of its runs
waits for a person, together with its blueprint position.

## Tasks through the API

A program such as a web UI starts and finds tasks through the `/v1` API:

- `POST /v1/factories/{f}/check` with `{"worker" or "stage", "repos": [{"owner",
  "name"}]}` lists the secrets such a task would miss, before it starts. `ready` is
  false while one its own runs need is missing. A secret only a worker it may spawn
  reads, and the token that clones private repositories, are listed with
  `required: false`. Any one of a harness login's `names` is enough.
- `POST /v1/factories/{f}/tasks` with the same fields, a `prompt` and optional
  `labels` (names and values of the caller's own) starts it. With an
  `Idempotency-Key` header, sending the request again returns the task the first one
  started, and the same key with another request is refused with 409.
- `GET /v1/tasks?label=name=value&repo=owner/name` finds tasks. `label=name` takes
  any value, `label` may be repeated, and repositories match in any letter case.

A task shows its `labels`, its `repos` (also when a schedule, a GitHub event or
Slack started it), what it has cost so far (`costUsd`, judging included), what it may cost (`limitUsd`) and the Git
commit of the factory it runs (`factoryCommit`). The commit is absent when the
factory's directory is in no Git checkout, or its files differ from the commit.

## What a run needs

- **Docker** on the host running `ofrd`.
- **The harness's agent**, by default the `claude` binary. It is mounted read-only
  into the sandbox, so the image needs no installation. Set its path in
  [ofrd.toml](ofrd.md#harnesses) if it is not on `PATH`.
- **The agent's credentials** as a [secret](ofrd.md#secrets), unless
  the harness's `auth` names a secret. For Claude: `CLAUDE_CODE_OAUTH_TOKEN`
  (created with `claude setup-token`) or `ANTHROPIC_API_KEY`. For other agents,
  see [Harnesses](harnesses.md). Your own login, such as `~/.claude`, is never
  copied into a sandbox.
- **Secrets** the factory declares, set with `ofr secret set`, in `ofrd`'s
  environment or in Infisical ([Secrets](ofrd.md#secrets)).
- **git** in the runner image, when the run spec lists repositories.

## Runners

A runner (`runners/<name>.yaml`, §5.5) chooses the run's image, CPU and memory,
and setup commands. The local Docker runner provides Linux containers on the
host's architecture. A runner for macOS or Windows, for another architecture, or
with `capabilities.computerUse: true` ends the run as `ERROR`.

A private image is pulled with the secret its
`platform.linux.registryCredentialSecretName` names. Its value is a Docker config
JSON, the format of `~/.docker/config.json` and Kubernetes image pull secrets:

```json
{"auths": {"ghcr.io": {"username": "me", "password": "<token>"}}}
```

`"auth": "<base64 of user:password>"` may replace the pair. The image's registry
(`docker.io` for Docker Hub images) must be one of the `auths`, or the run ends as
`ERROR` naming it. The value never enters the sandbox, and `ofr secret ls` lists
it as a registry credential. An image already on the host is used without
pulling it again.

## The sandbox

Before the agent starts, each repository in the run spec is cloned on its default
branch into `/workspace/<name>`, as the agent user, and then the runner's setup
commands run. With exactly one repository, setup commands and the agent start
inside it; otherwise they start in `/workspace`. Skills are installed in the agent
user's `~/.claude/skills`, leaving the checkout untouched.

ofr clones repositories and does nothing more with them. Branches, pushes and pull
requests are left to the agents and the factory.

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

## Blueprints and gates

When a factory has a blueprint (§5.3), a task aimed at the foreman (or at no
target) walks the blueprint from `start`; `--stage S` starts at that stage. The
worker driving each scope names every edge it takes. Stages handled by other
workers run as child runs, and a gate pauses the task until a person answers:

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

In a terminal, type the answer at the prompt. Otherwise, or later, use:

```sh
ofr answer 3f9c0a1b2d4e "approved"
```

Add `--stage` and `--gate` when several gates are open. The answer records who
gave it: your user name, or `--by NAME`, such as `--by "claude for vishnu"`.

A gate can name the answers a person chooses from, with ofr's extension
`x-answers`:

```yaml
gates:
  approval:
    prompt: Read the pull request and the review.
    outputs: "'approved' to hand off, or 'changes' with what to change"
    x-answers: [approved, changes]
```

A program such as a web UI then shows a button for each. It answers with
`POST /v1/tasks/{id}/questions/{question}` and `{"choice": "changes", "answer":
"an optional comment", "by": "NAME"}`; the agent reads the choice, then the comment.
Free text without a `choice` still answers any gate.

A task waiting for an answer sleeps like an idle conversation: after
`conversation_sleep_minutes` (default 30) with no output from an agent, its
sandboxes stop, the blueprint's driver included, and keep their files. The
answer starts them again, and each worker resumes its session.

When no edge's condition holds, the worker asks a question instead of guessing,
and the run is `BLOCKED` until `ofr answer` replies.

The detailed blueprint semantics ofr applies where the spec is silent are listed
in [Spec conformance](spec-conformance.md#blueprints).

## Conversations with the foreman

A task the foreman runs, started with `ofr run`, from a Slack thread or from a Linear issue, is a
conversation. After each of the foreman's turns (or, with a blueprint, once the
blueprint reaches `end`) the task waits for your reply, showing the foreman's
message.

- Type your next message in the terminal, or send it with `ofr say TASK "text"`.
  It continues the same session in the same sandbox.
- A message sent while the foreman is working is delivered when its turn ends. One
  sent while a blueprint stage runs is delivered with that stage's outputs, before
  the foreman chooses the next stage. Waiting messages survive an `ofrd` restart.
- With a blueprint, a follow-up that needs work goes back through the stages: the
  foreman names the stage it concerns, and the blueprint's edges and gates apply
  from there to `end`, where the task waits for you again. Each stage continues the
  worker run and conversation it had.
- The foreman can follow a pull request with its `follow_pull_request` tool. When you
  merge it, the foreman gets a message with the branch and commit, shown in the task
  as a message from `github`, and carries on. See
  [Following pull requests](#following-pull-requests).
- `ofr end TASK` ends the conversation. The foreman can also end it with its
  `end_task` tool. Either way, the task ends `SUCCEEDED`.
- After `conversation_sleep_minutes` (default 30) with no message and no output from
  an agent, background subagents included, the sandbox stops; your next message
  starts it again and resumes the session. The sandboxes of its blueprint's
  stages stop too, and start again when a follow-up returns to them. Those of runs that have finished, such as workers the foreman
  spawned, stay stopped. All are removed when the task ends. After
  `conversation_end_days` (default 7) the task ends `SUCCEEDED`.

Tasks aimed at another worker, and tasks started by schedules, webhooks and forge
events, end after their turn.

### Following pull requests

The foreman of a conversation names each pull request it wants to hear about, by
URL. It must be on one of the factory's `codeForges`. `ofrd` asks the forge about
each followed pull request once a minute, with the token it clones with
(`GITHUB_TOKEN` on GitHub, which needs read access to the repository's pull
requests), so no webhook or public address is needed.

- Only a merge is reported, once. A merge that happens while `ofrd` is stopped is
  reported when it starts again.
- Comments, reviews, checks and closing without a merge are not reported.
- A pull request is followed until it merges or the task ends, which is after
  `conversation_end_days` with no message at the latest.
- `ofr` only reads. Opening, updating and merging pull requests stays with your
  agents and you.

## When work is cut off

A run that is cut off does not end its task. The task waits, `BLOCKED`, and asks
whether to try again. That happens when:

- `ofrd` stopped, or the machine did, in the middle of a turn;
- the agent reported an error or exited, such as while its model was unavailable;
- the agents wrote nothing for `turn_silence_hours` (default 2);
- the run could not start, such as for a missing secret or a failing setup command.

```sh
ofr answer TASK retry   # go on where it stopped
ofr answer TASK stop    # end it, as ERROR or FAILED
```

In a Slack thread or on a Linear issue, reply `retry` or `stop`. A program answers with
`POST /v1/tasks/{id}/questions/{question}` and `{"choice": "retry"}`; an `answer`
beside it is a comment the agent reads.

`retry` continues the same session in the same sandbox, with its files, and reads
secrets again, so you can set a missing one first. If the sandbox is gone, the run
starts over in a new one and is told what was said before. ofr never tries again by
itself. With no answer for `conversation_end_days` (default 7), the task ends as if
you had said `stop`.

A run started with `spawn_worker` does not ask: its failure goes back to the agent
that started it. Benchmark trials and judges do not ask either.

## How many work at once

At most `runs_at_once` runs (default 3) prepare a sandbox or take a turn at the same
time, over all factories. The others wait as `QUEUED`, and their `reason` says so. A
run that waits for you, at a gate or with a question, makes room for another, and so
does one that waits for a worker it spawned.

A task that has begun goes before one that has not, and both go before benchmark
trials and scorers' judges. Waiting does not count as silence, and a run that waits
when `ofrd` stops waits on after the restart.

## Deliverables

An agent hands over a finished file or a link with the `deliver` tool of the `ofr`
MCP server, under a title. ofr copies a file out of the sandbox at that moment, at
most 100 MB, and keeps it after the sandbox is gone. Every worker has the tool; say
in a worker's instructions what it should deliver.

```sh
ofr deliverables TASK          # list them
ofr deliverables TASK -o DIR   # and save the files there
```

A task lists them as `deliverables`, each with its `id`, `run`, `title`,
`deliveredAt` and either `file` (`name`, `mediaType`, `sizeBytes`) or `url`.
`GET /v1/tasks/{id}/deliverables/{d}` returns the file. One delivered again under the
same title is a newer version; the earlier ones stay. A task delivers at most 100
things. Judges get the newest version of each; see
[Evaluation](evaluation.md).

## Factories from GitHub

```sh
ofr factory add --github vishnumg/open-industries/software@main
```

`ofrd` keeps its own copy of that folder. It looks for a new version of the branch
every 10 minutes and before each task, and uses it from then on. A task that has
started keeps its version, and shows it as `factoryCommit`.

- **A version that is not valid is not used.** The factory goes on with the one it
  has, and `ofr factory ls` says why.
- **To decide yourself**, run `ofr factory update NAME --auto off`. Then
  `ofr factory update NAME` takes the newest version.
- **The files are read-only here.** Change them on GitHub.
- **When GitHub cannot be read**, tasks start with the version `ofrd` has. A task waits
  at most 10 seconds for the check, and a task started by an event 2 seconds.
- **A private repository** is read with `GITHUB_TOKEN`, first the one set for that
  repository as a project, then the one for everyone ([Secrets](ofrd.md#secrets)).

`ofrd` needs `git` on its machine. Anyone who can change the branch can change what
your workers do and which secrets they ask for, so add only factories you trust.

`POST /v1/factories` takes `{"github": {"repo": "owner/name", "folder": "...", "branch": "..."}}`.
The factory's `github` then has these, with `checkedAt`, `newCommit` when a version is
not in use yet, and `problem` (`commit`, `message`, `diagnostics`) when the last check
or update failed. `POST /v1/factories/{f}/update` updates now, and `autoUpdate` in
`PATCH /v1/factories/{f}/settings` is the switch.

## Trying a factory

`ofr try` does one task with a factory that is not added, such as a draft:

```sh
ofr try ./my-draft "Make a page about otters" --repo me/zoo --secret PICTURE_KEY
```

- It works from a copy of the folder, so you can go on editing.
- It is sealed, as a [sealed trial](evaluation.md#sealed-trials) is: repositories are
  private copies, and `gh` is a stand-in. The pull requests it would have opened
  are at `GET /v1/tasks/{id}/pull-requests`.
- Its runs get the harness's login and the secrets you name, never the token of a
  code forge. A secret you name is used for real, because a try still reaches the
  internet. If the factory logs in with a secret of its own choice, name that too.
- Gates and other questions ask you as usual, and [deliverables](#deliverables) are kept.
- Its automations never start, and its workers get no `x-past-tasks` or
  `x-comparisons`.
- It may spend $10 before it asks, or what `--limit` says.

A try carries the factory's name, but is apart from an added factory with that name:
it is not in the list of tasks, the past tasks, the scores or the month's limit.
`ofr ps --tries` lists tries.

Through the API: `POST /v1/tries` with `path`, `prompt` and, if you want, `repo`
(`{"owner": ..., "name": ...}`), `secrets` and `limitUsd` returns a task, which has
`"try": true`. `GET /v1/tasks?tries=true` lists them. `POST /v1/validate` checks a
folder without running anything.

## Spending limits

A factory has two limits, both on until you change them:

- **a task**: $10, everything its runs and their judges cost;
- **a month**: $150, all the factory's tasks in a calendar month, in the time
  zone `ofrd` runs in.

```sh
ofr factory limits NAME                       # show them, and what this month cost
ofr factory limits NAME --task 25 --month none
ofr run "..." --limit 5                       # this task's own limit
```

At a limit the task waits, `BLOCKED`, and asks:

```sh
ofr answer TASK "raise 20"   # set the limit that was reached to $20, and go on
ofr answer TASK stop         # end it, as FAILED
```

In a Slack thread or on a Linear issue, reply `raise 20` or `stop`. A program answers with
`POST /v1/tasks/{id}/questions/{question}` and `{"choice": "raise", "limitUsd": 20}`;
the question's `limit` has the numbers (`on`, which is `task` or `month`, `limitUsd`
and `spentUsd`). Raising the month's limit changes the factory's setting, and every
task that waited for it goes on. With no answer for `conversation_end_days`, the
task ends as if you had said `stop`.

Costs are Claude Code's estimates, not a bill, and `ofrd` learns them when a turn
ends. So Claude Code is also told what is left (`--max-budget-usd`) and stops by
itself in the middle of a turn. A task can still go past its limit: by one reply of
the model, and more when several of its runs, or several tasks, work at the same
time, since each is told the same rest.

Other [harnesses](harnesses.md) take no budget, so with them a task stops only
between turns. pi and some ACP agents say what a session costs. Codex, Gemini CLI and
UHP servers do not, so what they spend does not count toward either limit.

A run started with `spawn_worker` ends at the limit without asking, and so do
benchmark trials and judges. A new limit for tasks applies to those started after
the change.

`GET /v1/factories/{f}/settings` returns `taskLimitUsd` and `monthLimitUsd`, `null`
without a limit, and `monthSpentUsd`. It also has what is for
[improvement rounds](evaluation.md#improvement-rounds): `roundLimitUsd`,
`visibleTests` and `hiddenTests`. `PATCH` changes the fields it is given.
`POST /v1/factories/{f}/tasks` takes `limitUsd`.

## Restarts

Restarting `ofrd`, to upgrade it or after a reboot or crash, keeps tasks that were
waiting:

- A task waiting at a gate or for an answer is still waiting, and `ofr answer`
  works as before. Once answered, its agent continues in the same container with
  its whole conversation. A container the host stopped is started again.
- A task whose agent was in the middle of a turn when `ofrd` stopped asks whether
  to try again, as below.

Each task runs from a snapshot of its factory taken when the factory was added, so
edits reach only tasks started after the next `ofr factory add`. A factory
[from GitHub](#factories-from-github) is added again by itself.
