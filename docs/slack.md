# Slack

One Slack app serves every factory on an `ofrd`. A factory turns Slack on with
its `slack` integration, and its [automations](automations.md) say which Slack
events start its tasks, and in which channels. Slack events (a mention, a direct
message, a channel message, a reaction or a member joining) start work only
through an automation; there is no implicit default.

## Which factory an event goes to

- **A reply in a task's thread** goes to that task, whichever factory it is in:
  it answers the task's open question, or is the next message of a conversation.
  No automation is needed.
- **Any other event** is offered to every factory with the `slack` integration,
  and each factory's automations decide whether it starts a task.
- **The channel decides.** Two factories cannot listen to the same kind of event
  in the same channel. When a factory is added, `ofrd` refuses it if one of its
  Slack triggers could match the same event as another factory's. An automation
  with no channel filter listens in every channel, so only one factory can have
  one. The kinds are: channel messages (`app_mention` and `message_posted`, since
  Slack sends both for a mention), direct messages, reactions, and members joining.
- **Mentions are the usual start.** The app receives every message in the
  channels it is in, so that replies reach their tasks, but a message that is not
  a reply to a task and matches no automation is dropped: nothing is recorded and
  nothing runs. Use `message_posted` only when every message in a channel should
  start work.

For example, `ofr-dev` listens for `app_mention` in `#open-factory` and `software`
listens for `app_mention` in `#software`. Mentioning the app in each channel
starts a task in the right factory.

## How a Slack task behaves

A task started from a Slack event talks in that message's thread:

- It reacts with 👀 when it starts.
- It posts each gate and question, and takes a reply in the thread as the answer.
  With several questions open, start the reply with the gate's name, such as
  `approval: yes`.
- A task the foreman runs is a conversation: the foreman's messages are posted in
  the thread, and a reply that answers no open gate is the next message.
- It posts its result with ✅, or the reason it ended with ❌.

The Slack user who replied is recorded as the answerer (`slack:<user id>`). An
answer given with `ofr answer` is posted in the thread too. A reply after the task
ended starts nothing unless an automation matches it, and tasks started anywhere
else post nothing to Slack.

## Configuration

```yaml
# factory.yaml
integrations:
  - type: slack
```

```yaml
# automations/slack-mention/automation.md
---
triggers:
  - provider: slack
    event: app_mention
    filter:
      channels: ["#ofr"]        # resolved when the factory is added; or channel_ids: [C0123456789]
---
Someone asked for help in Slack. Their message and the thread are in the event payload.
```

A `slack` trigger requires the integration. The app's credentials are `ofrd`'s,
not the factory's, so factories do not declare them and runs never see them. Names
in `channels` (with or without `#`), `users` and `itemUsers` (a user name or
email) must resolve to exactly one Slack object through the app's bot token when
the factory is added. If `ofrd` restarts and a name cannot be resolved, that trigger
does not match until the factory is added again.

Matching rules:

- `keywords` matches the message's visible text, including blocks and
  attachments, ignoring case. For a reaction, it matches the reacted message.
- `emojis` ignores colons and skin tones.
- Edits and deletions are not new messages.
- The app's own posts and reactions never match.
- Only events that reached a task or started one are recorded as deliveries, in
  that factory.

The event payload includes `thread`: the thread's messages, from
`conversations.replies`.

## Creating the Slack app

Do this once per `ofrd`, not per factory.

1. At [api.slack.com/apps](https://api.slack.com/apps), choose **Create New App**,
   then **From an app manifest**, and paste the manifest below. Replace the
   request URL's host with your ingress URL.
2. Install the app to your workspace.
3. Give `ofrd` the bot token as `SLACK_BOT_TOKEN` and the signing secret as
   `SLACK_SIGNING_SECRET`. These are `ofrd`'s own secrets: set them for everyone
   with `ofr secret set`, or put them in `ofrd`'s environment and restart it (under [`ofrd-service`](ofrd.md#running-ofrd-as-a-service):
   `ofrd-service secret set SLACK_BOT_TOKEN`,
   `ofrd-service secret set SLACK_SIGNING_SECRET`, then `ofrd-service restart`),
   or, with [Infisical](ofrd.md#infisical) and `path = "/{factory}"`, in the
   root folder `/`.
4. Invite the app to each channel a factory listens in (`/invite @ofr`).

Slack verifies the request URL when you save it, so `ofrd` must be running with
the ingress listener enabled and the signing secret set. `GET /v1/slack` shows
whether both secrets are set, when Slack last checked the URL or sent an event,
the last delivery `ofrd` refused and why, and which factory listens where.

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
    request_url: https://ofr.example.com/hooks/slack
    bot_events: [app_mention, message.channels, message.groups, message.im, message.mpim,
                 reaction_added, member_joined_channel]
```

The `message.*` events carry the thread replies that answer gates and continue
conversations; messages that are not replies to a task and match no automation
are dropped. Leave out events no factory uses.

## Security notes

Events are verified with `ofrd`'s `SLACK_SIGNING_SECRET` (Slack's `v0`
scheme, with timestamps within five minutes) before anything reads them. Anyone
who can reply in a thread can answer its gates, so keep factories with gates that
matter in channels whose members you trust. See [SECURITY.md](../SECURITY.md#slack).
