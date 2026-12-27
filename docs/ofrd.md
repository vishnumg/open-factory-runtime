# Daemon configuration

`ofrd` is the Open Factory Runtime daemon. It hosts factories, runs tasks, serves
the `/v1` API and, optionally, receives webhook deliveries. `ofr run` starts it
automatically when it is not running; you can also run it directly, for example
under systemd.

- It serves the `/v1` API as HTTP and JSON over a Unix socket that only its owner
  can open.
- It keeps tasks, runs and activity in SQLite under its data directory.
- It gives each run its own Docker container.
- Only one `ofrd` runs per data directory.
- Logs are JSON on stderr. `RUST_LOG` sets the level.

`ofrd check-config` validates the configuration file and exits.

## Configuration file

ofrd reads `$XDG_CONFIG_HOME/ofr/ofrd.toml` (default `~/.config/ofr/ofrd.toml`).
Every key is optional, and unknown keys are rejected.

```toml
socket = "/run/user/1000/ofr/ofrd.sock"
data_dir = "/home/me/.local/share/ofr"
claude_path = "/usr/local/bin/claude"
codex_path = "/usr/local/bin/codex"
default_image = "ubuntu:24.04"
default_shape = { vcpus = 2, memory_gb = 4 }

ingress_listen = "127.0.0.1:8088"
ingress_url = "https://ofr.example.com"

api_listen = "127.0.0.1:7420"
api_token_secret = "OFRD_API_TOKEN"
api_tls_cert = "/etc/ofr/cert.pem"
api_tls_key = "/etc/ofr/key.pem"
api_cors_origins = ["http://localhost:5173"]

conversation_sleep_minutes = 30
conversation_end_days = 7
turn_silence_hours = 2
runs_at_once = 3

policy_subnets = "10.213.0.0/16"
min_free_disk_gb = 10

[acp.my-agent]
command = ["my-agent", "acp"]
login_secrets = ["MY_AGENT_API_KEY"]

[forges.github]
token_secret = "GITHUB_TOKEN"

[secrets.infisical]
url = "https://app.infisical.com"
project_id = "6f1c..."
environment = "prod"
path = "/{factory}"

[langfuse]
url = "http://localhost:3000"
project_id = "cm..."
```

### Core

| Key | Default | Description |
| --- | --- | --- |
| `socket` | `$OFR_SOCKET`, else `$XDG_RUNTIME_DIR/ofr/ofrd.sock` | The control socket |
| `data_dir` | `$XDG_DATA_HOME/ofr` | The database and stored blobs |
| `default_image` | `ubuntu:24.04` | The image for a run whose run spec names no runner |
| `default_shape` | `{ vcpus = 2, memory_gb = 4 }` | The shape for a runner without `instanceShape` |
| `control_listen` | Docker's bridge gateway, any port | Where the per-run agent control server listens |
| `control_host` | `host.docker.internal` | The host name sandboxes use to reach the control server |

### Harnesses

The agents runs use; see [Harnesses](harnesses.md). An agent that is not on `PATH`
only leaves its harness out, but a path set here must work, and `ofrd` needs at
least one agent to start.

| Key | Default | Description |
| --- | --- | --- |
| `claude_path` | `claude` on `PATH` | Claude Code, for `claude-code` |
| `codex_path` | `codex` on `PATH` | Codex, for `codex` |
| `gemini_path` | `gemini` on `PATH` | Gemini CLI, for `gemini` |
| `pi_path` | `pi` on `PATH` | pi, for `pi` |
| `node_path` | `node` on `PATH` | The Node.js mounted with Gemini CLI and pi |

`[acp.<type>]` and `[uhp.<type>]` add other agents, used as
`harness: {type: <type>}`. The type must not be one the spec names. Both take:

| Key | Default | Description |
| --- | --- | --- |
| `command` | Required | The command that starts the agent in the sandbox, as a list |
| `mounts` | `[]` | Host paths mounted read-only at the same path in the sandbox. None for an agent in the runner's image. |
| `login_secrets` | `[]` | The secrets the agent logs in with, by name. The first is the variable that takes the value of a harness's `auth` secret. |
| `hosts` | `[]` | The hosts the agent connects to, which a run with a `networkPolicy` may always reach |
| `env` | `{}` | The agent's other settings. Not for secrets. |

`[acp.<type>]` also takes:

| Key | Default | Description |
| --- | --- | --- |
| `auth_method` | None | The id of the ACP authentication method to use, for an agent that asks for one |

`[uhp.<type>]` also takes:

| Key | Default | Description |
| --- | --- | --- |
| `port` | Required | The port the server listens on, in the sandbox |
| `base` | The server's only harness | The UHP base to configure each run's harness on |
| `token_env` | None | The variable the server reads its API key from. ofr makes up a key for each run. |

### Conversations

| Key | Default | Description |
| --- | --- | --- |
| `conversation_sleep_minutes` | `30` | Minutes a conversation, or a task waiting at a gate, stays idle before its sandboxes are stopped. Every message and every line an agent writes, background subagents included, starts the time again. Stopped sandboxes are kept, and the next message or the answer starts them |
| `conversation_end_days` | `7` | Days an idle conversation waits before it ends `SUCCEEDED`, or one that was cut off waits for `retry` before it ends |
| `turn_silence_hours` | `2` | Hours a turn may go without any output from the task's agents before it is stopped and [asks whether to try again](running-tasks.md#when-work-is-cut-off). `0` lets it wait forever. |
| `runs_at_once` | `3` | How many runs work at once, over all factories. The rest [wait](running-tasks.md#how-many-work-at-once). `0` sets no limit. |

The first two must be at least 1.

### Sandboxes

| Key | Default | Description |
| --- | --- | --- |
| `policy_subnets` | `10.213.0.0/16` | The IPv4 range each run with a `networkPolicy` takes a /29 subnet from, skipping subnets already used by a Docker network or a host route. A /16 holds 8,192 runs. Pick a range your LAN and VPN do not use. |
| `min_free_disk_gb` | `10` | Gigabytes to keep free on Docker's disk. Below it, no new sandbox starts and the run ends `ERROR`, naming the tasks whose sandboxes hold the most. `0` turns the check off. |

A sleeping sandbox is stopped but keeps its files, such as a build's output,
until its task ends. `ofr ps --size` shows the disk each task's sandboxes hold.
While a task waits for a person, at a gate or in a conversation, its sandboxes
sleep after `conversation_sleep_minutes`.

On start, ofrd removes sandboxes and networks an earlier ofrd left behind,
including those of any ofrd whose data dir no longer exists, such as a killed
test run's.

### Forges

| Key | Default | Description |
| --- | --- | --- |
| `forges.github.token_secret` | `GITHUB_TOKEN` | The secret whose value authenticates clones of private GitHub repositories. It is used for the clone only; agents that push use the secrets their run spec declares. |

### Secret stores

| Key | Default | Description |
| --- | --- | --- |
| `secrets.infisical.url` | `https://app.infisical.com` | The Infisical instance: Infisical Cloud (`https://eu.infisical.com` for the EU region) or a self-hosted URL |
| `secrets.infisical.project_id` | Required | The project that holds the secrets |
| `secrets.infisical.environment` | Required | The environment's slug, such as `prod` |
| `secrets.infisical.path` | `/` | The folder. `{factory}` stands for the factory's name, so `/{factory}` gives each factory its own folder. |

See [Secrets](#secrets).

### Traces

| Key | Default | Description |
| --- | --- | --- |
| `langfuse.url` | Off | Export every task as a trace to this Langfuse instance |
| `langfuse.project_id` | None | The Langfuse project. With it, `ofrd` authenticates as Langfuse v4 asks; without it, with Basic credentials as earlier versions ask. |

Without `[langfuse]`, the standard `OTEL_EXPORTER_OTLP_*` variables send traces
to any OTLP backend. See [Traces](telemetry.md).

### Webhook ingress

| Key | Default | Description |
| --- | --- | --- |
| `ingress_listen` | Off | Where the ingress listener accepts webhook deliveries (§5.6). It serves only `POST /hooks/...` and the public OIDC documents under `/oidc` for [cloud identity](cloud-identity.md), never `/v1`. |
| `ingress_url` | `http://` + `ingress_listen` | The public base URL senders use, such as a tunnel's URL |

See [Automations and webhooks](automations.md#receiving-deliveries).

### TCP API listener

| Key | Default | Description |
| --- | --- | --- |
| `api_listen` | Off | Also serve the `/v1` API on this TCP address, like `dockerd -H tcp://` |
| `api_token_secret` | None | The environment variable holding the bearer token. Required with `api_listen`. |
| `api_tls_cert`, `api_tls_key` | None | A PEM certificate chain and private key. Required for a non-loopback `api_listen`. |
| `api_cors_origins` | `[]` | Origins a browser app may call the listener from. `*` is not accepted. |

The TCP listener is for clients on other machines and for browser apps such as
the [control centre](https://github.com/vishnumg/open-factory-control). Every
request needs `Authorization: Bearer <token>`. Plain HTTP is allowed only on a
loopback address, for use behind a TLS proxy or tunnel.

Point `ofr` at it the way `DOCKER_HOST` works:

```sh
export OFR_HOST=tcp://127.0.0.1:7420   # or pass --host
export OFR_TOKEN=...                   # the value of $OFRD_API_TOKEN
ofr ps
```

## Environment

| Variable | Purpose |
| --- | --- |
| `CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` | Claude credentials for runs, unless the harness's `auth` names a secret. Other agents have [their own](harnesses.md#dedicated-adapters). |
| Each secret a factory declares | Read by name when a run needs it, unless a value is [set in ofr](#secrets) |
| The variable named by `api_token_secret` | The TCP listener's bearer token |
| `INFISICAL_UNIVERSAL_AUTH_CLIENT_ID`, `INFISICAL_UNIVERSAL_AUTH_CLIENT_SECRET` | The machine identity `ofrd` logs in to Infisical as. Required with `[secrets.infisical]`. |
| `LANGFUSE_SECRET_KEY`, `LANGFUSE_PUBLIC_KEY` | The Langfuse project's API keys. Required with `[langfuse]`; the public key only without `project_id`. |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` | Where traces go without `[langfuse]`; see [Traces](telemetry.md) |
| `RUST_LOG` | Log level |

## Secrets

A run reads the secrets it needs by name, as it starts: those `factory.yaml`
declares, the login of its harness (for Claude, `CLAUDE_CODE_OAUTH_TOKEN`,
`ANTHROPIC_API_KEY` or `ANTHROPIC_AUTH_TOKEN`; any one is enough) and the clone
token named by `forges.github.token_secret`. The first of these that has a value
wins:

1. **The task's project**, set in ofr. A project is a repository: the one the task
   was started with, or the one of the GitHub event that started it. The
   repositories every task of a factory works on do not count. When a task has two
   projects with different values for one name, its run stops and says so.
2. **The factory**, set in ofr.
3. **Everyone**, set in ofr.
4. **`ofrd`'s own environment.** Set values where `ofrd` starts, or with a tool
   that injects them, such as `varlock run -- ofrd`, then restart `ofrd`. With
   [`ofrd-service`](#running-ofrd-as-a-service), that is
   `ofrd-service secret set NAME` followed by `ofrd-service restart`.
5. **Infisical**, when `[secrets.infisical]` is set. `ofrd` logs in as a machine
   identity with Universal Auth and reads the factory's folder. Values set in
   Infisical are read again within 15 seconds, without a restart.

A place that cannot be read stops the run with the reason; the run never takes a
value from further down instead. Harness logins are read together from the first
place that has any of them, so a project's Claude token is not mixed with an API
key everyone uses.

### Values set in ofr

```sh
ofr secret set GITHUB_TOKEN                      # for everyone; asks for the value
ofr secret set GITHUB_TOKEN --factory software   # for one factory
ofr secret set GITHUB_TOKEN --project acme/app   # for one repository
ofr secret rm GITHUB_TOKEN --project acme/app
```

`ofrd` keeps them in `secrets.json` in its [data directory](#core), not
encrypted, in a file only its user can read. They need no restart: a run that
starts, tries again or wakes from sleep reads the values as they are then. A run
that is awake keeps those it started with.

- `PUT /v1/secrets/{name}` with `{"value"}` sets one, and `DELETE` removes it.
  `?project=owner/name` or `?factory=` says whom it is for; without either it is
  for everyone. A project on another forge is `forge:owner/name`.
- `GET /v1/secrets` lists what is set: `name`, `project` or `factory`, and
  `setAt`. No request returns a value.

`ofrd`'s own secrets, such as the Slack and Linear apps', can be set for everyone too. The
names `ofrd.toml` and [Environment](#environment) mention for `ofrd` itself, such
as the API token and the Infisical and Langfuse credentials, are read from its
environment only.

### Infisical

1. In Infisical, create a project and an environment (such as `prod`), and a
   folder per factory if you use `path = "/{factory}"`. A factory with no
   folder simply has no secrets in Infisical, so its runs use the values in
   `ofrd`'s environment. `ofrd`'s own secrets, such as the Slack and Linear apps', are in
   the root folder `/`. Secrets that several
   factories share can live in one folder that each factory's folder imports;
   the folder's own secrets win over imported ones.
2. Create a machine identity with Universal Auth, give it read access to the
   project (the Viewer role is enough), and create a client secret.
3. Start `ofrd` with the identity's credentials in its environment:

   ```sh
   export INFISICAL_UNIVERSAL_AUTH_CLIENT_ID=...
   export INFISICAL_UNIVERSAL_AUTH_CLIENT_SECRET=...
   ofrd
   ```

   With `ofrd-service`, set both with `ofrd-service secret set` instead.

4. Add `[secrets.infisical]` to `ofrd.toml` with the project's id and the
   environment's slug, and check with `ofr secret ls`.

`ofrd` refuses to start when the section is set and either variable is missing.
When Infisical cannot be reached, or refuses the identity, a run that needs a
secret from it stops with the reason, and `ofr secret ls` shows the
secrets as `unreadable`.

`ofr secret ls` and `GET /v1/factories/{f}/secrets` list every secret the
factory's runs need, with its role (`declared`, `harnessLogin`, `cloneToken`) and
its source (`project`, `factory`, `everyone`, `environment` or `infisical`) when it
has a value, and `error` when it could not be read. `--project` and `?project=`
show them as a task on that repository reads them. Values are never returned.

## Running ofrd as a service

`scripts/ofrd-service` runs `ofrd` as a systemd user service, with its secrets in
an env file (`~/.config/ofr/ofrd.env`, mode 0600). `ofrd` then starts at login,
comes back if it crashes, and restarts with one command. It is a deployment
helper: `ofrd` still only reads its environment.

```sh
cargo build --release
scripts/ofrd-service install        # writes the unit, links ofrd-service and ofr-tunnel into ~/.local/bin, starts ofrd
ofrd-service secret set CLAUDE_CODE_OAUTH_TOKEN   # asks for the value; it stays out of shell history
ofrd-service secret set GITHUB_TOKEN
ofrd-service restart                # after any secret or ofrd.toml change; waits until ofrd answers
```

| Command | What it does |
| --- | --- |
| `install [--ofrd PATH] [--config PATH]` | Write `~/.config/systemd/user/ofrd.service` and start it. `--ofrd` defaults to `target/release/ofrd` in the script's checkout, else `ofrd` on `PATH`. Refuses while another `ofrd` runs outside the service. |
| `start`, `stop`, `restart`, `status` | `systemctl --user` on the service; `start` and `restart` wait until `ofr ps` answers. |
| `logs` | Follow `ofrd`'s log (`journalctl --user -u ofrd -f`). |
| `secret set NAME [VALUE]` | Write `NAME` to the env file. Without `VALUE` it asks, or reads standard input. |
| `secret rm NAME`, `secret ls` | Remove a name; list names, never values. |
| `run` | Run `ofrd` in the foreground with the env file loaded, for hosts without systemd or under another supervisor. |
| `uninstall` | Stop and remove the service. The env file stays. |

The unit keeps the `PATH` of the shell that ran `install`, so `ofrd` finds
`docker` and the agents as that shell does. To keep `ofrd` running while you are
logged out, run `loginctl enable-linger`. `OFRD_ENV_FILE` overrides the env file.
Waiting tasks survive a restart; a turn cut off mid-way asks whether to try again. The
control centre shows these commands wherever a change needs a restart.

## Reaching ofrd from outside

`GET /v1/system` reports the ingress listener's address and the base URL senders
use (`ingressUrl`), and `ingressLocalOnly` when that URL names this machine only.
It also names the secret store `ofrd` reads after its environment
(`secretStore`, such as `{"type": "infisical", "url": ..., "projectId": ...,
"environment": "prod", "path": "/{factory}"}`), so a setup screen can say where to
set a missing secret.
Services such as Slack, Linear and GitHub cannot deliver to a loopback URL: set
`ingress_url` to a public HTTPS URL that forwards to `ingress_listen`, such as a
reverse proxy or a tunnel; see [Exposing the ingress](public-ingress.md).

## Following activity through the API

`GET /v1/activity` streams what happens in tasks as server-sent events: what is
recorded first, then new items as they come. `factory=` and `task=` narrow it,
and `kinds=` takes a comma-separated list of kinds, such as
`kinds=run_state,gate_opened`. A kind that does not exist is a 400 error that
lists the ones that do. After a lost connection, `after=` with the last `seq`, or
the `Last-Event-ID` header, carries on from there.

## Changing factories through the API

Control surfaces such as a web UI can change a factory through `ofrd` rather than
the file system:

- `POST /v1/factories/{f}/changes` applies a change set that writes and deletes
  files of the §2 tree. Each entry carries the SHA-256 of the file as the writer
  read it; a mismatch is a conflict. The change set is applied to a scratch copy
  and checked as `ofr factory add` checks a factory. Only then are the files
  written in place and the factory reloaded; if the reload fails, they are
  restored. A factory cannot be renamed this way.
- `POST /v1/validate` with `{"path"}` checks a factory's directory as adding it
  would, and adds nothing. It returns `valid`, every problem (`diagnostics`, each
  with `severity`, `file`, `line`, `column`, `rule`, `message` and `help`),
  `factory.yaml` as parsed (`manifest`, also while the factory has errors) and,
  once there are none, the resolved factory (`resolved`). On top of `ofr validate`,
  it checks triggers against ofr's event sources and looks up Slack names.
- `GET /v1/factories/{f}/files` and `/files/{path}` read the factory's files.
- `GET /v1/factories/{f}/secrets` lists the secrets as set or missing, never
  their values; see [Secrets](#secrets).
- `GET` and `PATCH /v1/factories/{f}/settings` read and change its
  [spending limits](running-tasks.md#spending-limits), which are kept by `ofrd`, not
  in the factory's files.
- `GET /v1/factories/{f}/config` returns `factory.yaml` and the resolved factory.
- `GET /v1/folders?path=` lists the folders of one directory on ofrd's machine
  (ofrd's home directory without `path`) and marks those holding a
  `factory.yaml`, so a control surface can offer a folder picker for the paths
  that `POST /v1/factories` takes. It returns names only, never file contents.

The directory remains the source of truth. ofr does no git work beyond reading the
commit the factory is at, shown as its `commit`.
