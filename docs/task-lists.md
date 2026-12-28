# Task lists

A project can have a task list: what is to do in a repository, in order. ofr starts
the next task by itself, and the next one after that when it is merged. So a large
piece of work goes on without you, except where a person decides.

The Open Factory Spec has no work items, so all of this is ofr's.

## Turning it on

Two extension fields in `factory.yaml`:

```yaml
blueprint:
  worker: foreman
  x-task-list: {stage: implement}   # where the tasks of an approved plan start
  start:
    to: plan
  stages:
    plan:
      worker: planner
      prompt: |
        Plan it. When it is more than one task, call `propose_tasks`, then open
        the gate.
      gates:
        plan-approval:
          prompt: Approve the plan?
          outputs: "'approved', or 'changes'"
          x-answers: [approved, changes]
          x-approves-tasks: approved   # the answer that puts them on the list
      to:
        - stage: end
          when: The tasks are on the list.
        - stage: implement
          when: Otherwise.
```

`x-task-list` names a stage of the root scope. `x-approves-tasks` is one of the
gate's `x-answers`. `ofr validate` checks both.

Tasks started for a repository get these tools. The first repository of a task is
its project. Tasks without one, benchmark trials, tries and judges have no list.

| Tool | Who has it | What it does |
| --- | --- | --- |
| `read_task_list` | every run | Shows the list |
| `suggest_task` | every run | Adds a suggestion, which starts only once a person says so. At most 20 per task |
| `propose_tasks` | workers with a gate that has `x-approves-tasks` | Attaches 2 to 50 tasks to the plan, for the person at the gate |

## From a plan to a list

The gate's question shows the proposed tasks. The approving answer puts them on the
list, in that order; any other answer puts nothing there. The answer's `limitUsd`
says what they may spend together. Without it, that is the factory's limit for a
task times the number of tasks.

Each task of a plan starts at the stage that `x-task-list` names. It gets its own
text, the whole plan, the titles of the other tasks, and what earlier tries at it
opened. A task a person added starts where any task does, at the blueprint's
`start`.

When the task that planned was itself on the list, its parts take its place, and
what waited for it waits for them.

## What starts when

The method is Kanban: one list in order. ofr takes the first task that

- is to do, and waits for no other task;
- is within its plan's limit and its factory's limit for the month;
- finds the project free. One task works on a project at a time, counting tasks you
  start by hand. A task that waits for a person does not count, so a question holds up
  only that task and what waits for it.

| Status | Meaning |
| --- | --- |
| `suggested` | An agent found it. It waits for a person to say `todo` |
| `todo` | It starts when its turn comes. `reason` says what it waits for |
| `working` | Its task works on it, or waits for a person |
| `stuck` | Its task ended without a merged pull request. A person starts it again, drops it, or says it is done |
| `done` | Merged, split into other tasks, or a person said so |
| `dropped` | Not wanted. Nothing waits for it |

A task is done when it has reached the end of the blueprint, at least one pull
request it [delivered](running-tasks.md#deliverables) is merged, and none is still
open. ofr asks the code forge; an agent's word does not count. Its task then ends by
itself. A task without a pull request, such as a question answered, waits for you to
end it and mark it as done.

The questions of a task on the list are in `ofr attach`, the API and apps built on
it, also when the plan was made in Slack or Linear.

## Through the CLI

`ofr list` shows every project's list in short, and `ofr list show acme/app` one
list. `add`, `start`, `done`, `drop`, `move`, `pause`, `resume` and `limit` change
it; see the [command reference](cli.md#task-lists).

## Through the API

A repository on another forge than GitHub is written `forge:owner`. Each change
returns the whole list.

| Call | What it does |
| --- | --- |
| `GET /v1/lists` | Every project's list, in counts |
| `GET /v1/lists/{owner}/{name}` | One list, with tasks, plans and what they spent |
| `PATCH /v1/lists/{owner}/{name}` | `{"paused": true}` starts nothing more by itself |
| `POST /v1/lists/{owner}/{name}/entries` | Adds a task: `title`, `text`, `factory`, `waitsFor`, `before`, `by` |
| `PATCH /v1/lists/{owner}/{name}/entries/{number}` | Changes `title`, `text`, `status`, `waitsFor` or `before` (`null` is the end) |
| `PATCH /v1/lists/{owner}/{name}/plans/{id}` | `{"limitUsd": 40}`, or `null` for none |

A task that ofr started for the list has the label `task-list`, such as
`acme/app#3`.
