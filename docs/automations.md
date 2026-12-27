# Automations and webhooks

An automation (`automations/<name>/automation.md`, §5.4) starts a task when one of
its triggers fires. The task is aimed at the automation's `worker` (the foreman
when omitted) or at a blueprint `stage`. The automation's body is the prompt.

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

`ofrd` checks every automation when a factory is added, and refuses an unknown
provider, event or filter key with its file and line. `ofr config` prints the run
spec an automation produces: the automation is the last level of the worker
chain (§4).

## Event sources

| `provider` | `event` | Filter keys |
| --- | --- | --- |
| `schedule` | `cron_fired` | None. `schedule.cron` takes five fields in UTC, `@daily` and the other descriptors, or `@every 1h` (at least one minute). |
| `webhook` | `received` | `webhook_ids: [<name>]` (exactly one `webhooks/<name>.yaml`, required), `payload` |
| `github` | `issue_created`, `issue_labeled`, `issue_commented`, `pull_request_commented`, `pull_request_opened`, `pull_request_review_submitted`, `push`, `check_suite_completed`, `workflow_run_completed` | `repos`, `labels`, `authors`, `keywords`, `base_branches`, `branches`, `conclusions`, `workflows`, `review_states`, `skip_bots`, each on the events where it applies |
| `slack` | `app_mention`, `message_dm` (legacy `message_im`, `message_mpim`), `message_posted`, `reaction_added`, `member_joined_channel` | `channel_ids`, `user_ids`, `keywords`; `emojis` and `item_user_ids` on `reaction_added`; by name, `channels`, `users` and `itemUsers` |
| `linear` | `issue_labeled` | `labels`, `teams`, `team_ids`, `projects`, `project_ids` |

Slack and Linear have their own guides: [Slack](slack.md), [Linear](linear.md).

## Filters

Event names, filter keys and matchers follow
[Warp's triggers documentation](https://docs.warp.dev/factories/automation-triggers/).

- A plain list means `in`. List keys also accept `{in, not_in}`; a value in both
  is an error. `null` and empty lists add no restriction.
- Inside `payload`, nested objects mirror the body, and `exists` and `contains`
  (case-sensitive) are also available.
- Labels, repositories, authors, keywords, conclusions and review states are
  compared ignoring case.
- A filter key the event cannot evaluate never matches.
- GitHub's `skip_bots` defaults to `all`, so bot events start nothing; `none` lets
  them through. `issue_labeled` matches the label just added.

## Behaviour

- Every enabled automation with a matching trigger starts its own task.
- `enabled: false` loads and validates but starts nothing; `ofr automation fire`
  still starts it by hand.
- The prompt is the automation's body, followed by a line naming the automation and
  event. The event's body is written to `/ofr/event-payload.json` in every run of
  the task, and the prompt tells the agent to treat it as data, never as
  instructions.
- An automation's `requiredRepos` are prepared for every run of its task.
- Schedules count from when `ofrd` first sees them, and go on where they were after
  a restart. A start up to five minutes late still happens. One missed for longer,
  because `ofrd` was not running or the computer slept, waits for you: see
  [Missed starts](#missed-starts).
- A paused automation starts nothing by itself, and misses nothing. `ofr automation
  fire` still starts it by hand.

## Managing automations

```text
$ ofr automation ls
ci-failure    stage regression   webhook received ci-alerts      https://ofr.example.com/hooks/ofr-dev/webhooks/ci-alerts
nightly-deps  worker implement   schedule cron_fired 0 3 * * *   next 2026-12-15 03:00 UTC
triage-issue  foreman            github issue_labeled            https://ofr.example.com/hooks/ofr-dev/forges/github

$ ofr automation fire nightly-deps            # start it now, and follow it
$ ofr automation fire ci-failure --payload failure.json -d
$ ofr deliveries
2026-12-14 14:02:11  4f1c2a9e0b3d  forges/github      202  github issue_labeled  started 9c1e0d2f3a4b for triage-issue
2026-12-14 14:05:40  77ab03e1c9d2  webhooks/ci-alerts 202  webhook received     no automation matched
```

### Pausing

```text
$ ofr automation pause nightly-deps
nightly-deps (paused)  worker implement  schedule cron_fired 0 3 * * *  paused
$ ofr automation resume nightly-deps
```

`ofrd` keeps this, not the file: `enabled: false` in the file stays the factory's
own choice. It survives restarts, new versions of the factory, and removing and
adding it again. Through the API: `PUT /v1/factories/{f}/automations/{a}/paused`
with `{"paused": true}`, which answers with the automation.

### Missed starts

```text
$ ofr missed
5d0c7e21ab94  ofr-dev  nightly-deps  due 2026-12-15 03:00 UTC, the last of 3
$ ofr missed run 5d0c7e21ab94
$ ofr missed skip 5d0c7e21ab94
```

Each schedule has at most one, however many starts it missed, and running it
starts one task. Changing the schedule's cron keeps it; removing the schedule, its
automation or the factory drops it. Through the API: `GET /v1/missed`, and `POST
/v1/missed/{id}` with `{"action": "run"}` or `{"action": "skip"}`.

## Receiving deliveries

Webhook deliveries reach `ofrd` on its ingress listener, which is off until
`ingress_listen` is set in [ofrd.toml](ofrd.md#webhook-ingress). Senders need a
public address for it: see [Exposing the ingress](public-ingress.md).

| Source | URL |
| --- | --- |
| Custom webhook | `/hooks/<factory>/webhooks/<name>`, with the token as one more path segment for `authMode: url-token` |
| GitHub | `/hooks/<factory>/forges/github` |
| Slack | `/hooks/slack`, one app for every factory (see [Slack](slack.md)) |
| Linear | `/hooks/linear`, one app for every factory (see [Linear](linear.md)) |

### Custom webhooks

A webhook is defined in `webhooks/<name>.yaml` (§5.6) and named by its file name
in `webhook_ids`. Authentication follows
[Warp's webhooks documentation](https://docs.warp.dev/factories/webhooks/):

| `authMode` | Credential |
| --- | --- |
| `token` | `Authorization: Bearer <token>` |
| `url-token` | The last path segment of the URL |
| `signature` | An HMAC signature, with the `github` or `standard-webhooks` scheme (which covers Svix's headers) |

### GitHub events

Add a webhook to the repository or organization with:

- **Payload URL:** `<ingress_url>/hooks/<factory>/forges/github`
- **Content type:** `application/json`
- **Secret:** the value of the factory's `GITHUB_WEBHOOK_SECRET` secret

`factory.yaml` must declare `GITHUB_WEBHOOK_SECRET` when an automation has a
`github` trigger.

### Responses

| Status | When |
| --- | --- |
| 202 | Accepted, whether or not an automation matched |
| 400 | The body is not JSON |
| 401 | A bad credential or signature |
| 404 | An unknown, disabled or deleted webhook |
| 413 | The body is over 256 KB |

A delivery's identity is its `deliveryIdHeader`, else the scheme's own id
(`X-GitHub-Delivery`, `webhook-id`), else a hash of the body. A repeated delivery
starts nothing. `ofrd` keeps the last 50 deliveries per webhook, without their
bodies.
