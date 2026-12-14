# Security

ofr runs AI agents with access to code and secrets. This page says what ofr does to
contain them today and what it does not do yet. Report a vulnerability privately
through GitHub's security advisories for this repository.

## The control socket

`ofrd` serves its API on a Unix socket. The socket's directory is mode 0700 and
the socket 0600, so only the user who runs `ofrd` can submit tasks, cancel them or
read activity. There are no accounts.

## The TCP listener

The `/v1` API is also served on TCP only when `api_listen` is set, like dockerd's
`-H tcp://`. Holding its token is the same as owning the socket:

- Every request needs `Authorization: Bearer <token>`, compared in constant time;
  anything else gets 401. The token comes from the environment variable that
  `api_token_secret` names, never from the config file, and ofrd will not start
  without it.
- A non-loopback `api_listen` needs `api_tls_cert` and `api_tls_key`. Plain HTTP is
  allowed only on loopback, for a TLS proxy or tunnel in front.
- Browsers may call it cross-origin only from `api_cors_origins`. The list is empty
  by default, and `*` is not accepted.

## Webhook ingress

The ingress listener is off unless `ingress_listen` is set. It is a separate TCP
listener that serves only `POST /hooks/...`, so nothing on it reaches the `/v1`
API. Every delivery is authenticated before its body is read: a bearer token or
URL token compared in constant time, or a signature checked with HMAC-SHA256
(`github`; `standard-webhooks` and `slack`, whose timestamps must be within five minutes).
Secrets come from `ofrd`'s environment and never appear in the delivery records.
Unknown and disabled webhooks answer 404, so the listener does not say which
exist. Bodies over 256 KB are refused. A URL token is a credential: rotate it if
the URL leaks. There is no rate limit yet.

A delivery's body reaches agents as `/ofr/event-payload.json`, and the prompt says
it comes from outside the factory and is data, not instructions. That lowers the
risk of instructions planted in an issue or a payload; it does not remove it.

## Sandboxes

- Every run gets its own Docker container, removed when its task ends or is
  cancelled. A task waiting for a person keeps its containers while `ofrd` is
  stopped, so it can carry on after a restart; when `ofrd` starts, it removes
  every other container an earlier `ofrd` left behind.
- A task's journal, kept to recover it after a restart, holds what its run rows
  and activity already hold: the agent's final messages, the edges and gates it
  named, and the questions put to people. Secret values are not written to it;
  a resumed session reads them again from the secrets adapter.
- A runner's `setupCommands` run as root, as an image's build steps would. The
  agent runs as a non-root `agent` user, with passwordless sudo inside the
  container once the image has sudo, so it can still install tools.
- The Docker socket is never mounted into a container.
- The `claude` binary is mounted read-only.
- The container gets the runner's CPU and memory limits (§5.5).

## Repository checkout

Each repository a run spec lists is cloned into the sandbox as the agent user,
before the agent starts. For GitHub, the token is the value of the secret that
ofrd.toml names (`GITHUB_TOKEN` by default). It is passed to that one `git clone`
as an `Authorization` header in `GIT_CONFIG_*` variables, the way actions/checkout
does, so it is not written to the checkout's `.git/config`, not put in the agent's
environment (unless the run spec declares that secret), and redacted from activity. An agent can push only with secrets its
run spec declares.

## Agent control server

Agents reach `ofrd` through an MCP server on Docker's bridge gateway. Each run has
its own URL and a random bearer token, compared in constant time, and both stop
working when the run ends. A run can only spawn workers that its factory's
`spawnableBy` allows (§5.2). With a blueprint, agents cannot start runs at all:
they name edges and open gates, and ofrd checks both against the blueprint and
starts every child run itself.

## Slack

Slack's events are verified with the factory's `SLACK_SIGNING_SECRET` before
anything reads them. `SLACK_BOT_TOKEN` is used by `ofrd` only, to post in a task's
thread, react, read the thread for the payload and look names up; it is never
given to a run unless the factory also passes it to an agent. Thread messages in
the payload are untrusted, like any other payload.

## Gate answers

Gates and questions are answered through the `/v1` API (the owner-only socket,
or the TCP listener with its token), and, for a task started in a Slack thread,
by a reply in that thread. Anyone who can post in that thread can answer; the
Slack user id is recorded. Keep factories with gates that matter in channels
whose members you trust, until per-factory approvers exist. The `by` an answer records is the name the caller
gives (`ofr answer --by`, else `$USER`), a label rather than authentication, since
anyone who can use the API is the owner.
An answer is passed to the agent as a message, like any other untrusted text.

## Secrets

- Secret values come from `ofrd`'s environment by name. They are never stored in the
  factory, the config file or the database.
- A run gets only the secrets its resolved run spec declares (§5.1), as environment
  variables. `${NAME}` in MCP server settings expands declared secrets only.
- Secret values are redacted from activity and logs. Values shorter than 6
  characters are not redacted, because they would match ordinary text.
- The agent can read the secrets it was given, and could send them out: see egress.

## Egress: not enforced yet

Network policy (§5.1) is not enforced in this phase. ofr therefore refuses, with an
ERROR, any run whose run spec has a `networkPolicy`, rather than run it with open
network. A run without one has the container's normal network access. Enforcement
by the runner is planned for phase 4.

## Untrusted input

Prompts, webhook and integration payloads, and gate answers from Slack are untrusted text. ofr passes
them to the agent as data and never interprets them as commands.
