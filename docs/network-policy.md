# Network policy

A factory or worker `networkPolicy` (§5.1) limits which hosts a run can reach.
`ofrd` enforces it on every run whose resolved run spec has one. Runs without a
policy keep their container's normal network access.

## Writing a policy

```yaml
# factory.yaml: every run reaches only platform hosts
networkPolicy: {}
```

```yaml
# workers/implementer/worker.md front matter: this worker's policy replaces the factory's
networkPolicy:
  allowedHosts: [crates.io, index.crates.io, static.crates.io, static.rust-lang.org]
```

| Policy | What a run can reach |
| --- | --- |
| None, or `null` at every level | Everything |
| `{}` | Platform hosts only |
| `allowedHosts` | Platform hosts, plus `allowedHosts` minus `deniedHosts` |
| Only `deniedHosts` | Everything except `deniedHosts` |

- A worker's `networkPolicy` replaces the factory's; `null` inherits it (§4).
  `ofr config` shows which file each run's policy comes from.
- Hosts are literal hostnames or IP addresses, matched case-insensitively.
  `github.com` does not cover `api.github.com`. Wildcards, ports, schemes and CIDR
  ranges fail validation.

## Platform hosts

A run under a policy can always reach these, and `deniedHosts` cannot remove them:

- `ofrd`'s control server, which the agent uses for `spawn_worker`,
  `finish_stage` and `open_gate`.
- The harness's model API, or the host of its base URL setting when one is set
  (`ANTHROPIC_BASE_URL`, `OPENAI_BASE_URL`, `GOOGLE_GEMINI_BASE_URL`):

  | Harness | Hosts |
  | --- | --- |
  | `claude-code` | `api.anthropic.com` |
  | `codex` | `api.openai.com`; with `CODEX_ACCESS_TOKEN`, `chatgpt.com` and `auth.openai.com` |
  | `gemini` | `generativelanguage.googleapis.com` |
  | `pi` | The API of the provider its model names |
  | An ACP or UHP agent | The `hosts` in its [ofrd.toml](ofrd.md#harnesses) section |
- The code forge hosts of the run's repositories. For GitHub: `github.com`,
  `api.github.com`, `codeload.github.com` and `objects.githubusercontent.com`.
- The host of each URL MCP server in the run spec.

Everything else a run needs, including package registries used by setup
commands, must be in `allowedHosts`.

## Finding blocked hosts

A refused connection adds an `egress_blocked` entry to the run's activity, once
per host per run. It is a warning and does not change the run's state:

```text
[implementer] egress blocked: static.rust-lang.org (not in the run's networkPolicy)
```

The program that made the request gets HTTP `403` from the proxy. For HTTPS,
which goes through a `CONNECT` tunnel, most tools show only that the tunnel was
refused (curl: `CONNECT tunnel failed, response 403`). For plain HTTP the
response body also says `ofr: egress to <host> is blocked by networkPolicy`.
Add the host to `allowedHosts` and run the task again.

## How it is enforced

The local Docker runner gives each policy run a Docker network of its own,
created with Docker's `internal` flag, so the container has no route off the
host. Each network gets a /29 subnet from `policy_subnets` in ofrd.toml
(default `10.213.0.0/16`, room for 8,192 runs), not one of Docker's default
pools, which hold only 31. `ofrd` listens on that network's gateway with two things:

- An HTTP proxy that checks each requested host against the policy. It tunnels
  HTTPS with `CONNECT` without decrypting it, forwards plain HTTP, and resolves
  DNS itself.
- A relay to the control server.

The container's `HTTP_PROXY`, `HTTPS_PROXY`, their lowercase forms and `NO_PROXY`
point at the proxy, and `NODE_USE_ENV_PROXY=1` makes Node's built-in `fetch`
use it. The supported agents, git over HTTPS, curl, apt, npm, cargo, pip and Go read these
variables.

Limits:

- Programs that ignore proxy variables, and SSH, raw TCP and UDP connections,
  fail with "network unreachable". A git remote over SSH does not work under a
  policy; use HTTPS.
- Root inside the sandbox cannot widen access: the container has no
  `NET_ADMIN` capability, and its network has no route out.
- A run keeps the policy it started with. Changing the factory affects new runs
  only.
- After `ofrd` restarts, the proxy and relay listen again for runs that were
  waiting, at the same address.
