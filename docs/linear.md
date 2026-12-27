# Linear

One Linear app serves every factory on an `ofrd`. A factory turns Linear on with
its `linear` integration, and its [automations](automations.md) say which label on
an issue starts its tasks. There is no implicit default.

## How a Linear task behaves

Adding the label to an issue, or creating an issue with it, starts a task that
works on that issue:

- It reacts with 👀, and the issue moves to the team's first started status, such
  as In Progress, unless it has a status of that kind already.
- One comment shows the blueprint stage the task is at. It is edited, so it sends
  no notifications.
- Each gate and question is a comment, and a comment by a person is the answer.
  With several questions open, start the comment with the gate's name, such as
  `approval: yes`.
- A task the foreman runs is a conversation: the foreman's messages are comments,
  and a comment that answers no open gate is the next message.
- A link the task [delivers](running-tasks.md), such as a pull request, is linked
  on the issue.
- When the foreman's work is done, at least one delivered pull request is merged
  and none is open, the issue moves to the team's first completed status, such as
  Done. A foreman hears of a merge by a person when it follows the pull request.
  An issue without a merged pull request, such as a question, keeps its status.
- It ends with its result and ✅, or the reason and ❌.

While a task works on an issue, **every** comment by a person on it goes to that
task. Comments by apps, ofr's own included, and comments synced from other tools
never do. Taking the label off does not stop a task: use `ofr cancel`. Adding the
label again starts nothing while the factory works on the issue, and a new task
afterwards.

The person who commented is recorded as the answerer (`linear:<user id>`).

## Which repository a task works on

The task gets a repository as if it had been named at launch:

1. the GitHub repository that the issue's **Linear project** links to, under the
   project's resources; with several, the one that the issue's text also links to,
   else the first;
2. without one, the first GitHub repository that the issue's text links to, also
   through a link to an issue or file in it.

The factory needs `codeForges: [github]`. With no such link the task starts
without a repository.

## Configuration

```yaml
# factory.yaml
integrations:
  - type: linear
```

```yaml
# automations/linear-issue/automation.md
---
triggers:
  - provider: linear
    event: issue_labeled
    filter:
      labels: [factory]
---
Someone labeled a Linear issue for you. The issue is in the event payload, under
`data`, and its comments under `thread`.
```

| Filter key | Matches |
| --- | --- |
| `labels` | The labels just added, by name |
| `teams`, `team_ids` | The issue's team, by name or id |
| `projects`, `project_ids` | The issue's project, by name or id |

Names ignore case. They come with each event, so nothing is looked up when the
factory is added: a factory with a Linear trigger also loads where Linear is not
set up. Two factories with the same label both start a task, so give each factory
its own.

The event payload is Linear's, with `thread`, the issue's comments, and
`repository.full_name`, the repository chosen above.

## Setting up Linear

Do this once per `ofrd`, as an admin of the workspace. Linear needs a
[public address](public-ingress.md) for `ofrd`'s ingress.

1. **The app ofr writes as.** Under Settings > API > OAuth applications, create an
   application, named `ofr` for example, with **Client credentials** turned on. The
   callback URL is required but not used: give your ingress URL. Its client id and
   secret are `LINEAR_CLIENT_ID` and `LINEAR_CLIENT_SECRET`. The app can work in
   every public team; give it access to private ones on its page.
2. **The webhook.** Under Settings > API > Webhooks, create one for
   `https://ofr.example.com/hooks/linear` with the data change events **Issues** and
   **Comments**. Its signing secret is `LINEAR_WEBHOOK_SECRET`.
3. Give `ofrd` the three secrets. They are `ofrd`'s own: set them for everyone with
   `ofr secret set`, or put them in `ofrd`'s environment and restart it.
4. Create the label, and link each Linear project to its repository.

The app has to be one of its own, not a personal API key: Linear tells nobody
about their own comments, and ofr could not tell your answers from its questions.

`GET /v1/linear` shows whether the secrets are set, when Linear last sent an
event, the last delivery `ofrd` refused and why, and which label starts which
factory. When Linear's API does not answer, `ofrd` refuses the event with 503, and
Linear sends it again after a minute, an hour and six hours.

## Security notes

Events are verified with `LINEAR_WEBHOOK_SECRET` before anything reads them.
Anyone in the workspace who can label an issue can start a task, and anyone who can
comment on it can answer its gates. See [SECURITY.md](../SECURITY.md#linear).
