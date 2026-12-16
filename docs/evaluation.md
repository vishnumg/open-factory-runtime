# Evaluation

A factory's scorers (`scorers/<slug>/scorer.md`, §5.7) judge the work its
workers do. `ofrd` runs each judgment as a run of its own, a *judge run*, with
the scorer's rubric, and records the label the judge returns. Benchmarks (§5.8)
are not run yet.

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

`ofrd` reads the diffs from the sandbox when a run ends, before the sandbox is
removed, and when a stage finishes, and keeps a run's last diffs in
`<data_dir>/blobs/runs/<run>/diffs/`. It reads them only for factories that
have scorers.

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
