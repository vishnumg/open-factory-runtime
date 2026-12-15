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

[forges.github]
token_secret = "GITHUB_TOKEN"
```

### Core

| Key | Default | Description |
| --- | --- | --- |
| `socket` | `$OFR_SOCKET`, else `$XDG_RUNTIME_DIR/ofr/ofrd.sock` | The control socket |
| `data_dir` | `$XDG_DATA_HOME/ofr` | The database and stored blobs |
| `claude_path` | `claude` on `PATH` | The `claude` binary mounted into sandboxes |
| `default_image` | `ubuntu:24.04` | The image for a run whose run spec names no runner |
| `default_shape` | `{ vcpus = 2, memory_gb = 4 }` | The shape for a runner without `instanceShape` |
| `control_listen` | Docker's bridge gateway, any port | Where the per-run agent control server listens |
| `control_host` | `host.docker.internal` | The host name sandboxes use to reach the control server |

### Conversations

| Key | Default | Description |
| --- | --- | --- |
| `conversation_sleep_minutes` | `30` | Minutes an idle conversation waits before its sandbox is stopped (kept, and started again by the next message) |
| `conversation_end_days` | `7` | Days an idle conversation waits before it ends `SUCCEEDED` |

Both must be at least 1.

### Forges

| Key | Default | Description |
| --- | --- | --- |
| `forges.github.token_secret` | `GITHUB_TOKEN` | The secret whose value authenticates clones of private GitHub repositories. It is used for the clone only; agents that push use the secrets their run spec declares. |

### Webhook ingress

| Key | Default | Description |
| --- | --- | --- |
| `ingress_listen` | Off | Where the ingress listener accepts webhook deliveries (§5.6). It serves only `POST /hooks/...`, never `/v1`. |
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
| `CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` | Claude credentials for runs, unless the harness's `auth` names a secret. Can also be set per factory; see [Secrets](#secrets) |
| Each secret a factory declares | Read by name when a run needs it. Wins over a value set through the API |
| The variable named by `api_token_secret` | The TCP listener's bearer token |
| `RUST_LOG` | Log level |

## Secrets

A run reads each secret it needs for its factory: those `factory.yaml` declares,
the harness login (`CLAUDE_CODE_OAUTH_TOKEN`, `ANTHROPIC_API_KEY`) and the clone
token named by `forges.github.token_secret`. A value comes from one of two places,
checked in order:

1. `ofrd`'s environment, shared by every factory.
2. A value set for that factory through the API, kept in
   `<data_dir>/secrets/<factory>.json` (mode 0600, in a 0700 directory). Other
   factories never see it, and it is deleted when the factory is removed.

```sh
ofr secret ls --factory ofr-dev
printf %s "$TOKEN" | ofr secret set SLACK_BOT_TOKEN --factory ofr-dev
ofr secret rm SLACK_BOT_TOKEN --factory ofr-dev
```

- `GET /v1/factories/{f}/secrets` lists every secret the factory's runs need, with
  its role (`declared`, `harnessLogin`, `cloneToken`) and source (`environment`,
  `stored`, or none). Values are never returned.
- `PUT /v1/factories/{f}/secrets/{name}` with `{"value": "..."}` stores a value;
  `DELETE` removes it. Names the factory does not use are refused, so declare a
  secret in `factory.yaml` first.

The local store is the first writable secrets adapter. A deployment across several
hosts would put a shared store, such as a vault, in the same slot.

## Reaching ofrd from outside

`GET /v1/system` reports the ingress listener's address and the base URL senders
use (`ingressUrl`), and `ingressLocalOnly` when that URL names this machine only.
Services such as Slack and GitHub cannot deliver to a loopback URL: set
`ingress_url` to a public HTTPS URL that forwards to `ingress_listen`, such as a
reverse proxy or a tunnel.

## Changing factories through the API

Control surfaces such as a web UI can change a factory through `ofrd` rather than
the file system:

- `POST /v1/factories/{f}/changes` applies a change set that writes and deletes
  files of the §2 tree. Each entry carries the SHA-256 of the file as the writer
  read it; a mismatch is a conflict. The change set is applied to a scratch copy
  and checked as `ofr factory add` checks a factory. Only then are the files
  written in place and the factory reloaded; if the reload fails, they are
  restored. A factory cannot be renamed this way.
- `GET /v1/factories/{f}/files` and `/files/{path}` read the factory's files.
- `GET /v1/factories/{f}/secrets` lists the secrets as set or missing, never
  their values; see [Secrets](#secrets).
- `GET /v1/factories/{f}/config` returns `factory.yaml` and the resolved factory.

The directory remains the source of truth. ofr does no git work.
