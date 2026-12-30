# Command reference

`ofr` is the command line for Open Factory Runtime. The authoring commands
(`init`, `validate`, `config`) work offline on a factory directory. Every other
command talks to the `ofrd` daemon.

- [Global options](#global-options)
- [Authoring](#authoring): `init`, `validate`, `config`
- [Tasks](#tasks): `run`, `try`, `ps`, `attach`, `answer`, `say`, `end`, `deliverables`, `cancel`
- [Factories](#factories): `factory add`, `factory ls`, `factory new`, `factory limits`, `factory tests`, `factory rounds`, `factory update`, `factory rm`
- [Secrets](#secrets): `secret ls`, `secret set`, `secret rm`
- [Automations](#automations): `automation ls`, `automation fire`, `automation pause`, `automation resume`, `missed`, `deliveries`
- [Task lists](#task-lists): `list`, `list show`, `list add`, `list start`, `list done`, `list drop`, `list move`, `list pause`, `list resume`, `list limit`
- [Exit codes](#exit-codes)

## Global options

| Option | Description |
| --- | --- |
| `--json` | Print machine-readable JSON instead of text. |
| `--socket PATH` | ofrd's control socket. Default: `$OFR_SOCKET`, else `$XDG_RUNTIME_DIR/ofr/ofrd.sock`. |
| `--host URL` | Where ofrd is, like `DOCKER_HOST`: `unix:///path`, `tcp://host:port` or `https://host:port`. Default: `$OFR_HOST`, else the control socket. A TCP host needs the token in `$OFR_TOKEN`. `https://` hosts are checked against the machine's trusted certificates. |

A task id can always be shortened to any unique prefix.

## Authoring

### `ofr init [DIR] [--name NAME]`

Writes a valid starter factory into `DIR` (default: the current directory), in
the manner of `cargo new`. The starter has a foreman, triage, implement and
review workers, a small blueprint (triage → implement → review → handoff, with an
approval gate on review) and a Linux runner. The factory name defaults to the
directory's name.

The files are ordinary files to edit. ofr gives meaning only to the foreman; the
other roles are content, not runtime concepts. `init` never overwrites an
existing file.

### `ofr validate [DIR]`

Checks every file against the spec's JSON Schemas and every cross-file rule in
§5. Each problem names its file, line, column and rule:

```text
workers/second/worker.md:2:1: error[§5.2]: exactly one worker may be the foreman, but `foreman` and `second` both are
factory.yaml:6:3: error[schema]: unknown field `modle` in `workerDefaults`
  help: core objects reject unknown keys; put runtime-specific settings under an `x-` key (§1)
```

MUST rules are reported as errors and SHOULD rules as warnings.

### `ofr config [DIR] [NAME...]`

Prints the resolved factory, in the manner of `docker compose config`. For every
worker, blueprint stage, worker-targeted automation and scorer, it shows the run
spec produced by the §4 inheritance chains; under `benchmarks:`, each suite's
correctness judge (`SUITE/correctness`) and each worker a configuration
overrides (`SUITE/CONFIGURATION/WORKER`). Each value carries a `# file:line`
comment naming where it was set. Pass worker, stage, automation, scorer or
suite names to print only those.

```yaml
workers:
  implement:
    harness:
      type: claude-code         # factory.yaml:15
      model: claude-sonnet-5-5  # factory.yaml:16
    runner:                     # factory.yaml:17
      name: linux-standard
```

## Tasks

### `ofr run PROMPT [OPTIONS]`

Submits a task, as a manual trigger does (§5.4): a target and a prompt.

| Option | Description |
| --- | --- |
| `--worker W` | Run worker `W`. Default: the foreman. |
| `--stage S` | Start the blueprint at stage `S`. |
| `--repo REPO` | Also prepare this repository for every run of the task. `OWNER/NAME` or `FORGE:OWNER/NAME`. Repeatable. |
| `--label NAME=VALUE` | Keep a name and value of your own with the task, to find it by. Repeatable. |
| `--limit USD` | What the task may spend before it [asks you](running-tasks.md#spending-limits). Default: the factory's limit for a task. |
| `-f, --file DIR` | The factory directory. Default: the current directory. |
| `--factory NAME` | A factory ofrd already hosts, by name. |
| `-d, --detach` | Print the task id and return at once, like `docker run -d`. |

`ofr run` starts `ofrd` if it is not running, adds the factory, and prints the
task's activity until its run ends. It exits 0 when the run SUCCEEDED and 1
otherwise. Ctrl-C detaches; the task keeps running in `ofrd`.

`--repo` implements §5.1's "requested at launch": the repository can be one
`factory.yaml` declares (for example as a `deferred` one) or any repository on
one of its `codeForges`, so a general factory need not list its projects. It is
not an override; the run spec stays as the factory resolves it. A repository on a
forge the factory does not list is refused.

See [Running tasks](running-tasks.md) for blueprints, gates and conversations.

### `ofr try DIR PROMPT [OPTIONS]`

Does one task with the factory in `DIR` without adding it, and follows it. See
[Trying a factory](running-tasks.md#trying-a-factory).

| Option | Description |
| --- | --- |
| `--repo REPO` | The repository to work on, as a private copy: `OWNER/NAME` or `FORGE:OWNER/NAME`. |
| `--secret NAME` | A secret of the factory's that this try may have. Can be repeated. |
| `--limit USD` | What the try may spend before it asks you. Default: $10. |
| `-d`, `--detach` | Print the task id and return at once. |

### `ofr ps [-a] [--factory NAME] [--label NAME[=VALUE]] [--repo REPO] [--tries] [-n N] [-s]`

Lists unfinished tasks (queued, in progress or blocked), newest first. `-a` lists
every task, `--factory` limits the list to one factory, `--label` (repeatable) to
tasks with a label, `--repo` to tasks that work on a repository, and `-n` sets how
many to show (default 50). `--tries` lists tries in place of tasks. `-s` (`--size`) adds the disk each task's sandboxes hold and
whether they are awake or asleep, then a total, like `docker ps --size`; it is
slower because Docker measures every sandbox.

### `ofr attach TASK`

Follows a task's activity from its start until it ends.

### `ofr answer TASK ANSWER [--stage S] [--gate G] [--by NAME]`

Answers a task's open gate, or the question a run asked when no edge's condition
held. `--stage` and `--gate` are needed only when several are open. The answer
records who gave it: your user name, or `--by NAME` when answering on someone
else's behalf.

### `ofr say TASK TEXT [--by NAME]`

Sends your next message to the foreman in a conversation. A message sent while
the foreman is working is delivered when its turn ends, or when the blueprint
stage that is running returns.

### `ofr end TASK [--by NAME]`

Ends a conversation with the foreman. The task ends SUCCEEDED.

### `ofr deliverables TASK [-o DIR]`

Lists what a task [handed over](running-tasks.md#deliverables): files and links.
With `-o`, saves the newest version of each file in `DIR`. A file that is there already is not
replaced.

### `ofr cancel TASK`

Stops a task and every run in it.

## Scores

| Command | Description |
| --- | --- |
| `ofr score TASK [--run RUN] [--scorer NAME]` | Judges a task with the factory's scorers now, whatever their sampling rates: its finished runs, stage visits and, once it has ended, the whole task. A new score of a unit replaces the earlier one. |
| `ofr scores --task TASK` | Lists a task's scores. |
| `ofr scores [--scorer NAME] [--failing] [-n N]` | Lists a factory's latest scores, newest first; `--failing` only those below the passing score. Takes `-f DIR` or `--factory NAME`. Default 50. |

See [Evaluation](evaluation.md).

## Benchmarks

| Command | Description |
| --- | --- |
| `ofr benchmark run [FACTORY/]SUITE [--config NAME]... [--task SLUG]... [--parallel N] [--sealed] [-d]` | Starts a benchmark run: one trial per task and configuration, at most N at once (default 2). Follows it and prints the comparison when it ends; Ctrl-C detaches. `--sealed` keeps the trials away from your code forge ([Sealed trials](evaluation.md#sealed-trials)). `-d` prints the run id and returns. Takes `-f DIR` or `--factory NAME` when `FACTORY/` is left out. |
| `ofr benchmark show RUN [--trials]` | Prints a run's comparison: one row per configuration, the best quality, cheapest and fastest, and what is missing. `--trials` lists every trial. |
| `ofr benchmark ls [FACTORY] [-n N]` | Lists benchmark runs, newest first. Default 20. |
| `ofr benchmark cancel RUN` | Cancels a run's running trials and starts no more. |

See [Evaluation](evaluation.md#benchmarks).

## Factories

| Command | Description |
| --- | --- |
| `ofr factory add [DIR]` | Adds a factory from a directory, or reloads it if it is already added. Run it again after editing a factory. |
| `ofr factory ls` | Lists the factories ofrd hosts. |
| `ofr factory new DIR [--name NAME]` | Writes the starter factory into an empty or missing directory on ofrd's machine and adds it. |
| `ofr factory add --github OWNER/NAME/FOLDER@BRANCH` | Adds a [factory from GitHub](running-tasks.md#factories-from-github). Without `@BRANCH`, the repository's default branch; without a folder, the repository's top. |
| `ofr factory update NAME [--auto on\|off]` | Uses the newest version of a factory from GitHub now, or switches its automatic updates. |
| `ofr factory limits NAME [--task USD] [--month USD] [--round USD]` | Shows what the factory may [spend](running-tasks.md#spending-limits) before it asks you, after changing what is given. `--round` is for the test runs of one [improvement round](evaluation.md#improvement-rounds). `none` removes a limit. |
| `ofr factory tests NAME [--visible DIR] [--hidden DIR]` | Shows the folders with the [test tasks](evaluation.md#test-tasks) for improvement rounds, after changing what is given. The folders are on ofrd's machine. `none` removes one. |
| `ofr factory rounds NAME` | Lists the factory's [improvement rounds](evaluation.md#improvement-rounds), newest first: task, state, start, cost of the test runs, result, pull request. |
| `ofr factory rm NAME` | Stops hosting a factory. Its files are left in place. Refused while any of its tasks is open. |

## Secrets

| Command | Description |
| --- | --- |
| `ofr secret ls` | Lists the secrets the factory's runs need (declared, harness login, clone token, registry credential), and where each value comes from (`project`, `factory`, `everyone`, `environment`, `infisical`), or `missing`, or `unreadable` when the store could not be read. Never the values. `-f DIR` or `--factory NAME` chooses the factory; `--project REPO` shows them as a task on that repository reads them. |
| `ofr secret set NAME` | Sets a value for everyone, or with `--factory NAME` or `--project REPO` for one factory or repository. Asks for the value, or reads it from standard input. |
| `ofr secret rm NAME` | Removes a value set in ofr, for everyone or for the given `--factory` or `--project`. |

See
[Secrets](ofrd.md#secrets).

## Cloud identity

| Command | Description |
| --- | --- |
| `ofr identity` | Prints ofrd's OIDC issuer URL, each worker's token subject, an AWS trust policy and the `gcloud` command for GCP, for the providers the factory's `cloudProviders` declares. |
| `ofr identity --jwks` | Prints only the issuer's public keys, to upload to GCP when it cannot reach the issuer. |

It takes `-f DIR` or `--factory NAME` to choose the factory. See
[Cloud identity](cloud-identity.md).

## Automations

| Command | Description |
| --- | --- |
| `ofr automation ls` | Lists automations with their target, trigger, each schedule's next fire and each webhook's URL. |
| `ofr automation fire NAME [--payload FILE] [--by NAME] [-d]` | Starts an automation's task now, as if its trigger had fired, and follows it. `--payload` hands a JSON file to the task as the event's payload. Works for disabled automations too. |
| `ofr automation pause NAME` | Pauses an automation: its triggers start nothing until `ofr automation resume NAME`. No file changes. |
| `ofr missed` | Lists starts that schedules missed while `ofrd` was not running, over all factories. |
| `ofr missed run ID [--by NAME] [-d]` | Starts a missed start's task now, and follows it. |
| `ofr missed skip ID` | Forgets a missed start. |
| `ofr deliveries [-n N]` | Lists recent webhook deliveries, newest first: what arrived, whether it was refused or a duplicate, and which tasks it started. Default 20. |

Each but `ofr missed` takes `-f DIR` or `--factory NAME` to choose the factory. See
[Automations and webhooks](automations.md).

## Task lists

`REPO` is `OWNER/NAME`, or `FORGE:OWNER/NAME`; `N` is a task's number on the list. All
but the first command print the list as it is then. See [Task lists](task-lists.md).

| Command | Description |
| --- | --- |
| `ofr list` | Every project's list, in counts. |
| `ofr list show REPO` | A project's list, in order, and its plans. |
| `ofr list add REPO TITLE --factory NAME [--text TEXT] [--after N]... [--by NAME]` | Adds a task at the end. It starts when its turn comes. |
| `ofr list start REPO N` | Lets a suggested, stuck or dropped task start when its turn comes. |
| `ofr list done REPO N`, `ofr list drop REPO N` | Marks a task as done, or as not wanted. |
| `ofr list move REPO N [--before M]` | Moves a task in front of another, or to the end. |
| `ofr list pause REPO`, `ofr list resume REPO` | Starts nothing more by itself, or goes on. |
| `ofr list limit REPO PLAN USD` | What a plan's tasks may spend together; `none` removes the limit. |

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | The factory is valid (warnings allowed), or the task succeeded |
| 1 | The factory has errors, or the task did not succeed |
| 2 | ofr could not validate the factory (no such directory, no `factory.yaml`, an unsupported `schemaVersion`, an unreadable file), the usage was invalid, or ofrd could not be reached |

When stdout closes early (`ofr ps --all | head -3`), ofr stops writing and
exits 0. This is ofr's own behaviour; the spec says nothing about it.
