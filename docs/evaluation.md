# Evaluation

A factory's scorers (`scorers/<slug>/scorer.md`, §5.7) judge the work its
workers do. `ofrd` runs each judgment as a run of its own, a *judge run*, with
the scorer's rubric, and records the label the judge returns. A factory's
benchmark suites (`benchmarks/<suite>/`, §5.8) run its tasks under each
configuration, judge every trial, and compare the configurations. In an
[improvement round](#improvement-rounds) a factory changes itself and measures
whether the change made it better.

## Scorers

```markdown
---
name: Implementation quality
workers: [implement]          # or stages: [review], or scopeMode: task
labels:
  - value: good
    score: 1.0
  - value: needs-work
    score: 0.0
passingScore: 0.5
samplingRate: 50              # percent; default 100, 0 judges only on demand
model: claude-haiku-4-5
---
Judge the change as a strict maintainer. ...
```

### What a scorer judges

| Target | One unit is | Judged when |
| --- | --- | --- |
| `workers` | A run of one of those workers | The run ends `SUCCEEDED` or `FAILED` |
| `stages` | One visit to one of those blueprint stages | The stage's worker names the edge out of it |
| `scopeMode: task` | The whole task, every run in it | The task ends `SUCCEEDED` or `FAILED` |

Runs that end `ERROR` or `CANCELLED` are not judged automatically: they did
not finish their work. A stage visit that fails is not judged either.

**Sampling.** Each scorer draws once per unit against its `samplingRate`. The
draw is a hash of the task, the scorer and the unit, so the same unit always
draws the same way, after a restart too.

**On demand.** `ofr score TASK` judges a task's units now, whatever the
sampling rate: every finished run of each scorer's workers, every finished
visit to each scorer's stages, and the whole task for task scorers once it has
ended. `--run` limits it to one run and `--scorer` to one scorer. A new score
of a unit replaces the earlier one. On-demand scoring uses the scorers as the
factory is added now; automatic scoring uses the factory the task ran with.

### The judge run

A judge run belongs to the task it judges, under the run it judges (under the
root run for a task scorer). It is shown with the task's other runs, marked
with its scorer, and never changes the task's state.

- **Settings** come from the scorer chain, `scorerDefaults` then the scorer
  (§4). `model` never comes from `workerDefaults`. Top-level `mcpServers` apply
  as they do for workers.
- **No repositories, network policy, cloud identity or skills.** The judge
  reads the evidence `ofrd` writes into its sandbox.
- **Its only tool** on the `ofr` MCP server is `submit_score`, which takes a
  `label` and a `reasoning`. A label the scorer does not have is refused with
  the list of valid ones, and the judge can try again in the same turn.

### Evidence

The judge finds the evidence in `/ofr/evidence/`:

| File | Holds |
| --- | --- |
| `rubric.md` | The rubric, the labels with their scores and descriptions, and the passing score |
| `transcript.md` | What the agents wrote and did: messages, tool calls and results (each result cut to 8 KB), stages, gates and answers. For a run, that run's activity; for a stage visit, the task's activity from the stage's start to its finish; for a task, the whole task |
| `result.md` | The run's result, the stage's outputs, or the root run's result |
| `diffs/<repo>.diff` | What changed in each repository the judged runs checked out, from the commit it was checked out at to what was in the sandbox at the end, untracked files included and `.gitignore` respected. Cut to 200 KB. For a task scorer the files are named `<run>-<repo>.diff` |
| `deliverables/` | The files the judged runs [delivered](running-tasks.md#deliverables), the newest version of each, and `list.md`, which names them and the links. Absent when they delivered nothing |

`ofrd` reads the diffs from the sandbox when a run ends, before the sandbox is
removed, and when a stage finishes, and keeps a run's last diffs in
`<data_dir>/blobs/runs/<run>/diffs/`. It reads them only for factories that
have scorers. A stage's run keeps its diffs from when the stage finished if a
worker scorer targets its worker. Diffs already kept are replaced only by a
read of the sandbox: when the sandbox cannot be read, they stay. After a
restart, a run whose sandbox no turn resumed has that sandbox attached again,
without its egress proxy, to read its diffs when it ends. All of this is ofr's
choice; the spec does not say when diffs are read.

### Results

| Status | Meaning |
| --- | --- |
| `pending` | The judge is working |
| `done` | The judge returned a label: the score has its `label`, `score`, `passed` (`score >= passingScore`) and `reasoning` |
| `error` | The judge returned no label: its run failed, or it ended without calling `submit_score`. A scoring error is never a failing verdict, and it is not tried again |

A judge that was working when `ofrd` stopped is not resumed: its score becomes
an `error` when `ofrd` starts again.

The task's activity shows each verdict as `score_recorded` (or
`scoring_failed`), under the judged run; the judge's own activity is under its
run. When traces go to Langfuse, each verdict is also sent to Langfuse as a
numeric score named after the scorer, on the task's trace and the judged run's
observation, with the label and reasoning as its comment. Scoring the unit
again replaces it there too. See [Traces](telemetry.md).

### Commands and API

| Command | API |
| --- | --- |
| `ofr score TASK [--run RUN] [--scorer NAME]` | `POST /v1/tasks/{id}/scores` with `{"run": ..., "scorer": ...}` (both optional) |
| `ofr scores --task TASK` | `GET /v1/tasks/{id}/scores` |
| `ofr scores [--scorer NAME] [--failing] [-n N]` | `GET /v1/factories/{f}/scores?scorer=&failing=true&limit=` |

`--failing` lists only verdicts below the passing score. `ofr config` shows
each scorer's resolved judge settings under `scorers:`.

## Benchmarks

```yaml
# benchmarks/smoke/suite.yaml
name: Smoke
worker: implement            # or `stage: <stage>`, or `scopeMode: task`
correctnessScorer:
  model: claude-haiku-4-5
configurations:
  - name: opus
    workers:
      - worker: implement
        model: claude-opus-5-5
  - name: sonnet
    workers:
      - worker: implement
        model: claude-sonnet-5-5
tasks: [fix-typo]
```

```yaml
# benchmarks/smoke/tasks/fix-typo.yaml
title: Fix a typo
prompt: Fix the typo in README.md.
successCriteria: README.md says "receive", not "recieve". Nothing else changed.
startingRepoRefs:
  - github.com:acme/app@0123456789abcdef0123456789abcdef01234567
```

> **Trials do real work.** A trial is an ordinary task: its agents have the
> same tools, secrets and network as any other run, and whatever they push,
> comment or post happens for real. Run the benchmark [sealed](#sealed-trials)
> to keep that away from your code forge.

### Trials

`ofr benchmark run` starts one trial per task and configuration, task by task.
A trial is an ordinary task, listed by `ofr ps` and followed with `ofr attach`:

| Suite target | The trial |
| --- | --- |
| `worker` | A task of that worker |
| `stage` | Enters that stage, as a task started there would, and ends when the stage finishes, whichever edge it names. A stage with a nested scope runs to its scope's end |
| `scopeMode: task` | The whole task, from the factory's entry point to its end |

- **Prompt**: the task file's `prompt`.
- **Configuration**: its workers' `model` or `harness` apply to every run of
  that worker in the trial, as an automation's overrides do (§4). A suite
  without configurations runs once, as configuration `factory`.
- **Repositories**: each `startingRepoRefs` entry is checked out at its exact
  commit, in either form: `HOST:OWNER/NAME@SHA` or
  `{codeForge, owner, repo, ref}`. A pinned repository the run spec does not
  list is added, as `ofr run --repo` adds one.
- **Questions**: a gate or decision blocks the trial, as it would any task. The
  trial is judged as it stands and stays `BLOCKED`; answer or cancel it as
  usual. A task with `x-answer` (ofr's extension of the benchmark task) gives
  that text as the answer at every gate instead. A trial is never a
  conversation, even when the foreman leads it.
- **At most `--parallel` trials run at once**, 2 by default.

The run keeps the suite's tasks and configurations as they were when it
started; editing the suite does not change a run in progress. A run that was
going when `ofrd` stopped carries on when it starts again.

### Sealed trials

`ofr benchmark run --sealed`, or `"sealed": true` through the API, runs every trial
so that nothing reaches a code forge:

- **Repositories** are private copies that the trial's runs share. Each has one
  branch, at the pinned commit, with what came before it and nothing later.
  Pushes go to the copy, also when an agent names the real address.
- **`gh` is a stand-in.** It opens, lists, shows, reviews, comments on, merges and
  closes pull requests, which it keeps in a file. It says so when it is asked for
  something it does not have.
- **Secrets** stay away: the runs get the harness's login, and of the secrets a
  worker declares only those it also names in `x-test-secrets`, ofr's extension of
  `worker.md`. A forge's token is never given. MCP servers that need a missing
  secret are left out, and so is cloud identity. The run says what it goes without.
- **The pull requests** go to the judges as `/ofr/evidence/pull-requests.json`, with
  their diffs, and are at `GET /v1/tasks/{id}/pull-requests`. The copies are
  removed when the trial ends.

The runner image needs `git` and `python3`. A sealed run still reaches the internet,
within its [network policy](network-policy.md), so what a secret in
`x-test-secrets` unlocks is used for real.

### Judging

Once a trial's task ends, or blocks, it is judged:

- **Correctness**: a built-in judge named `correctness`, with the task's
  `successCriteria` as its rubric and labels `pass` (1.0) and `fail` (0.0),
  passing at 1.0. It judges the trial's target: the worker's run, the stage
  visit or the whole task. Its run spec is `scorerDefaults`, then the suite's
  `correctnessScorer` `model` and `runner`. `ofr config` shows it under
  `benchmarks:` as `SUITE/correctness`, with each configured worker as
  `SUITE/CONFIGURATION/WORKER`.
- **Factory scorers** whose target the trial covers judge it too, at 100%
  whatever their `samplingRate`: a worker suite's scorers of that worker, a
  stage suite's scorers of that stage, and every scorer for a task suite.

- **`x-check`** (ofr's extension of the benchmark task) is a shell script that
  looks at the work before the judge does. It runs in the judge's sandbox, in a
  clone of the pull request's branch, with the runner of the factory's foreman
  unless `scorerDefaults` or the suite names another. What it prints is in
  `/tmp/evidence/check.txt`, beside whatever else it writes to `/tmp/evidence/`.
  When it exits with an error the verdict is `fail`, whatever the judge says.
  Only sealed trials can have one.

A trial that ended `ERROR` or `CANCELLED` is not judged.

### Results

`ofr benchmark show` prints one row per configuration:

```
benchmark run 7c1d2e9a  ofr-dev  suite Smoke (worker implement)  SUCCEEDED

CONFIGURATION  TRIALS  CORRECT    QUALITY  AVG COST  AVG TIME  TOTAL COST
opus           4       4/4 (100%) 0.88     $1.42     3m10s     $6.01
sonnet         4       3/4 (75%)  0.75     $0.31     2m02s     $1.40

best quality: opus (100% correct)
cheapest: sonnet ($0.31 a trial)
fastest: sonnet (2m02s a trial)
```

The summary follows Warp's rules: averages use finished trials only; a missing
score is not a zero; average cost and time take only trials that succeeded, so
a trial that failed at once (a model the login cannot use, say) never looks
cheapest or fastest; total cost includes failed trials and judging; a scoring
error is counted apart from a fail. `show` warns about trials that did not
finish or have no correctness result. With `--trials` it also lists every
trial with its task id.

When traces go to Langfuse, a trial's trace is tagged `benchmark:<suite>` and
`config:<configuration>`, and its scores are sent like any other.

### Benchmark commands and API

| Command | API |
| --- | --- |
| `ofr benchmark run [FACTORY/]SUITE [--config NAME]... [--task SLUG]... [--parallel N] [--sealed] [-d]` | `POST /v1/factories/{f}/benchmarks/{suite}/runs` with `{"configurations": [...], "tasks": [...], "parallel": N, "sealed": true}` (all optional) |
| `ofr benchmark show RUN [--trials]` | `GET /v1/benchmark-runs/{id}` |
| `ofr benchmark ls [FACTORY] [-n N]` | `GET /v1/benchmark-runs?factory=&limit=` |
| `ofr benchmark cancel RUN` | `POST /v1/benchmark-runs/{id}/cancel` |

`SUITE` is the suite's directory or its `name`. `ofr benchmark run` follows the
run and prints the comparison when it ends; Ctrl-C detaches and the run goes
on. Cancelling a run cancels its running trials and starts no more.

## Improvement rounds

In a round, one worker looks at how the factory has been doing, changes the
factory's own files in its repository, and has ofr compare the changed factory
with the current one. This is ofr's extension; the spec has nothing like it. The
fields are in the worker's `worker.md`:

| Field | What its runs get |
| --- | --- |
| `x-past-tasks: true` | `/factory/history/`: the factory's tasks of the last 30 days, a folder each, with `task.json` (request, stages, answers, messages, scores, cost) and a transcript of each stage. Test runs and the round itself are left out |
| `x-comparisons: read` | `/factory/comparisons/`: the result of each finished comparison, as `<id>.json` |
| `x-comparisons: run` | The same, and the command `factory-compare` |

A judge's runs and test runs never get these.

### Test tasks

A comparison needs two folders of test tasks: *visible* ones, whose names and
results the worker sees, and *hidden* ones, of which it sees only totals, so that it
cannot fit the factory to them. Each folder holds a `benchmarks` folder, written
as a factory's own. Keep both outside the factory and its repository:

```sh
ofr factory tests my-factory --visible ~/tests/visible --hidden ~/tests/hidden
```

### A comparison

The worker commits its change and runs `factory-compare COMMIT` in the factory's
repository. ofr then runs both versions on every test task, three times each, two at
a time and taking turns, and the command prints the result as JSON when all of them
are judged. It can take hours; the worker's place among the runs at work goes to the
test runs meanwhile.

- **Every test run is a [sealed trial](#sealed-trials).** Gates are answered with the
  task's `x-answer`, else `approved`. A run that asks anything else did not pass.
- **The judge is the current factory's**, and a changed factory gets no secret in its
  test runs that the current one would not.
- **One result a round.** The same commit gets the same result again; another commit
  is refused. Trying many changes would let one win by luck.
- **A test run that fails is tried once more**, and so is a judge that gives no
  verdict. After that the comparison ends without a result, because it would compare
  unlike things. The worker can then compare again.
- **After a restart** of `ofrd` the comparison goes on by itself, and the worker joins
  it by asking again.
- **It ends with the round's task**, and at the round's limit: $25 for all its test runs
  and their judging, unless `ofr factory limits --round` says otherwise. This money
  does not count towards the month's limit.

ofr does not decide what to do with a result, and never changes the factory by itself. The
worker opens a pull request, or gives up; a person merges it.

| Command | API |
| --- | --- |
| `ofr factory tests NAME [--visible DIR] [--hidden DIR]` | `PATCH /v1/factories/{f}/settings` with `{"visibleTests": ..., "hiddenTests": ...}` |
| `ofr factory rounds NAME` | `GET /v1/factories/{f}/rounds` |
| | `GET /v1/rounds/{task}`, with every test run |

The API names hidden test tasks, because it answers their owner. Agents have no access to it.
