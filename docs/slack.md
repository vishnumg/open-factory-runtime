# Slack

A factory talks to Slack through its `slack` integration. Slack events (a mention,
a direct message, a channel message, a reaction or a member joining) start work
only through an [automation](automations.md); there is no implicit default.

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
secrets: [SLACK_SIGNING_SECRET, SLACK_BOT_TOKEN]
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

A `slack` trigger requires the integration and both secrets to be declared. Names
in `channels` (with or without `#`), `users` and `itemUsers` (a user name or
email) must resolve to exactly one Slack object through `SLACK_BOT_TOKEN` when the
factory is added. If `ofrd` restarts and a name cannot be resolved, that trigger
does not match until the factory is added again.

Matching rules:

- `keywords` matches the message's visible text, including blocks and
  attachments, ignoring case. For a reaction, it matches the reacted message.
- `emojis` ignores colons and skin tones.
- Edits and deletions are not new messages.
- The app's own posts and reactions never match.

The event payload includes `thread`: the thread's messages, from
`conversations.replies`.

## Creating the Slack app

1. At [api.slack.com/apps](https://api.slack.com/apps), choose **Create New App**,
   then **From an app manifest**, and paste the manifest below. Replace the
   request URL with your ingress URL and factory name.
2. Install the app to your workspace.
3. Set `SLACK_BOT_TOKEN` to the bot token and `SLACK_SIGNING_SECRET` to the
   signing secret in `ofrd`'s environment, and restart `ofrd`. Under
   [`ofrd-service`](ofrd.md#running-ofrd-as-a-service):
   `ofrd-service secret set SLACK_BOT_TOKEN`,
   `ofrd-service secret set SLACK_SIGNING_SECRET`, then `ofrd-service restart`.
4. Invite the app to each channel it should listen in (`/invite @app`).

Slack verifies the request URL when you save it, so `ofrd` must be running with
the ingress listener enabled and the factory added.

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

The `message.*` events carry the thread replies that answer gates. Leave out those
for conversations the app should not read.

## Security notes

Events are verified with the factory's `SLACK_SIGNING_SECRET` (Slack's `v0`
scheme, with timestamps within five minutes) before anything reads them. Anyone
who can reply in a thread can answer its gates, so keep factories with gates that
matter in channels whose members you trust. See [SECURITY.md](../SECURITY.md#slack).
