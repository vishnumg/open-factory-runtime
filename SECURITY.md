# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately through
[GitHub security advisories](https://github.com/vishnumg/open-factory-runtime/security/advisories/new)
for this repository. Do not open a public issue for a security problem.

Include a description of the issue, the steps to reproduce it, and the affected
version or commit.

## Supported versions

ofr is pre-1.0. Security fixes are made on the `main` branch only.

## Security model

ofr runs AI agents with access to source code and secrets. This document describes
how ofr contains them today, and the limits of that containment.

The person who runs `ofrd` is its only principal. There are no accounts: anyone
who can reach the `/v1` API, through the owner-only socket or the TCP listener's
token, has full control of the daemon. Everything an agent reads from outside,
including prompts, payloads and answers, is treated as untrusted.

## Control socket

`ofrd` serves its API on a Unix socket. The socket's directory is mode 0700 and the
socket 0600, so only the user who runs `ofrd` can submit tasks, cancel them or read
activity.

## TCP listener

The `/v1` API is served on TCP only when `api_listen` is set, like dockerd's
`-H tcp://`. Holding its token is equivalent to owning the socket.

- Every request needs `Authorization: Bearer <token>`, compared in constant time;
  anything else receives 401. The token comes from the environment variable that
  `api_token_secret` names, never from the configuration file, and `ofrd` will not
  start without it.
- A non-loopback `api_listen` requires `api_tls_cert` and `api_tls_key`. Plain
  HTTP is allowed only on loopback, for use behind a TLS proxy or tunnel.
- Browsers may call it cross-origin only from `api_cors_origins`. The list is
  empty by default, and `*` is not accepted.

## Webhook ingress

The ingress listener is off unless `ingress_listen` is set. It is a separate TCP
listener that serves only `POST /hooks/...` and the public OIDC documents under
`/oidc`, so nothing on it reaches the `/v1` API.

- Every delivery is authenticated before its body is read: a bearer token or URL
  token compared in constant time, or an HMAC-SHA256 signature (`github`;
  `standard-webhooks`, `slack` and `linear`, whose timestamps must be within five minutes).
- Secrets come from the secrets adapter and never appear in delivery records.
- Unknown and disabled webhooks answer 404, so the listener does not reveal which
  webhooks exist. Bodies over 256 KB are refused.
- A URL token is a credential: rotate it if the URL leaks.
- There is no rate limiting yet.

A delivery's body reaches agents as `/ofr/event-payload.json`, and the prompt
states that it comes from outside the factory and is data, not instructions. This
reduces the risk of instructions planted in an issue or payload; it does not
eliminate it.

## Sandboxes

- Every run gets its own Docker container, removed when its task ends or is
  cancelled. A task waiting for a person keeps its containers while `ofrd` is
  stopped, so it can continue after a restart. When `ofrd` starts, it removes every
  other container a previous `ofrd` left behind.
- A runner's `setupCommands` run as root, as an image's build steps would. The
  agent runs as a non-root `agent` user, with passwordless sudo inside the
  container when the image provides sudo, so it can still install tools.
- The Docker socket is never mounted into a container.
- The agent, such as the `claude` binary, is mounted read-only.
- Each container receives the runner's CPU and memory limits (§5.5).
- A runner's registry credential is used by `ofrd` to pull its image and never
  enters the sandbox. An image already on the host is not pulled again, so every
  factory on one `ofrd` can run a private image another factory pulled.
- A task's journal, kept to recover it after a restart, holds only what its run
  records and activity already hold: the agent's final messages, the edges and
  gates it named, and the questions put to people. Secret values are never written
  to it; a resumed session reads them again.

## Repository checkout

Each repository a run spec lists is cloned into the sandbox as the agent user
before the agent starts. For GitHub, the token is the value of the secret that
`ofrd.toml` names (`GITHUB_TOKEN` by default). It is passed to that single
`git clone` as an `Authorization` header in `GIT_CONFIG_*` variables, as
`actions/checkout` does. It is therefore not written to the checkout's
`.git/config`, not placed in the agent's environment (unless the run spec declares
that secret), and redacted from activity. An agent can push only with secrets its
run spec declares.

## Agent control server

Agents reach `ofrd` through an MCP server on Docker's bridge gateway. Each run has
its own URL and a random bearer token, compared in constant time; both stop working
when the run ends. A run can spawn only the workers its factory's `spawnableBy`
allows (§5.2). With a blueprint, agents cannot start runs at all: they name edges
and open gates, and `ofrd` checks both against the blueprint and starts every child
run itself.

## Deliverables

Files that agents deliver are kept in `ofrd`'s data directory and are not redacted,
since a file can be anything. Titles and links are. An agent wrote them, so treat
them like a download: the API serves every file as an attachment, with a
`sandbox` content security policy.

## Secrets

- Secret values come by name from those set in ofr (for a project, a factory or
  everyone), then from `ofrd`'s environment, then from Infisical when
  `[secrets.infisical]` is set. They are never stored in the factory, the
  configuration file or the database, and the API never returns them.
- Values set in ofr are in `secrets.json` in `ofrd`'s data directory, mode `0600`
  and not encrypted: whoever can read files as `ofrd`'s user, or a backup of that
  directory, can read them. Whoever can call the API can replace them, and could
  start a task that uses them.
- `ofrd` keeps a factory's Infisical values in memory for up to 15 seconds.
- The Infisical machine identity's credentials come from `ofrd`'s environment,
  never from the configuration file. Give the identity read access only, to the
  project and environment `ofrd` uses.
- A run receives only the secrets its resolved run spec declares (§5.1), as
  environment variables. `${NAME}` in MCP server settings expands declared secrets
  only.
- Secret values are redacted from activity and logs. Values shorter than 6
  characters are not redacted, because they would match ordinary text.
- An agent can read the secrets it was given, and could exfiltrate them; see
  [Network egress](#network-egress).

## Traces

When traces are on, `ofrd` sends each task's activity to the configured backend:
prompts, the agent's messages, tool input and output (each cut to 8 KB), gate
answers and costs. Secret values are redacted before activity is recorded, so
they are not in traces either. Treat the backend as holding the same data as
`ofrd`'s database. The backend's keys come from `ofrd`'s environment and never
appear in `GET /v1/system`. See [Traces](docs/telemetry.md).

## Network egress

A run whose run spec has a `networkPolicy` (§5.1) is on a Docker network of its
own with no route off the host. Its only way out is `ofrd`'s per-run HTTP proxy,
which allows the run's platform hosts and what its policy allows, and refuses
everything else with `403`. Programs that bypass the proxy have no route, so
the policy fails closed. Root inside the sandbox does not change this. The proxy
never decrypts traffic, so it judges HTTPS by the host named in `CONNECT`.

A run without a policy has the container's normal network access, as §5.1
requires. Give workers that hold secrets a policy, since an agent can send what
it was given to any host it can reach. See [Network policy](docs/network-policy.md).

## Cloud identity

- `ofrd` signs each run's cloud identity tokens with a key it keeps at
  `<data_dir>/oidc-signing-key.der`, owner-only. Anyone with that key can mint
  tokens your cloud trust policies accept: protect the data directory, and
  delete the key to revoke every token (a new one is made at the next start).
- Tokens last one hour and name their factory and worker in `sub`. Trust
  policies must match on it, because one `ofrd` issues tokens for every factory
  it hosts.
- A run can read its own token, as with any credential it is given.

## Gate answers

Gates and questions are answered through the `/v1` API and, for a task started in
a Slack thread or from a Linear issue, by a reply there.

- The `by` recorded with an answer is the name the caller gives (`ofr answer --by`,
  else `$USER`). It is a label, not authentication, since anyone who can use the
  API is the owner.
- An answer is passed to the agent as a message, like any other untrusted text.

## Slack

- One Slack app serves every factory. Its events are verified with `ofrd`'s
  `SLACK_SIGNING_SECRET` before anything reads them.
- `SLACK_BOT_TOKEN` is `ofrd`'s own secret, used only by `ofrd`, to post in a
  task's thread, react, read the thread for the payload and resolve names. It is
  never given to a run unless a factory also declares it and passes it to an agent.
- The app can read every channel it is in, for every factory. A factory's
  automations decide which events start its tasks, and two factories cannot
  claim the same events in one channel.
- Thread messages in the payload are untrusted, like any other payload.
- Anyone who can post in a task's thread can answer its gates; the Slack user id is
  recorded. Keep factories with consequential gates in channels whose members you
  trust, until per-factory approvers are available.

## Linear

- One Linear app serves every factory. Its events are verified with `ofrd`'s
  `LINEAR_WEBHOOK_SECRET` before anything reads them.
- `LINEAR_CLIENT_ID` and `LINEAR_CLIENT_SECRET` are `ofrd`'s own secrets, used only
  by `ofrd`, to write on the issue a task started from and to read its comments and
  its project's links. The app may read and write in every public team. They are
  never given to a run unless a factory also declares them.
- Anyone in the workspace who can label an issue can start a task, on any GitHub
  repository the factory's token can reach, and anyone who can comment on the issue
  can answer its gates. Comments by apps and those synced from other tools are never
  answers.

## Untrusted input

Prompts, webhook and integration payloads, and gate answers from Slack and Linear are
untrusted text. ofr passes them to the agent as data and never interprets them as
commands.
