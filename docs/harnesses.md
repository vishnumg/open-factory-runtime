# Harnesses

A harness is the agent a run uses: the `type` in a worker's `harness` block (§4).
The spec names five types and lets a runtime support others. ofr runs an agent in
one of three ways:

| `harness.type` | How ofr runs it |
| --- | --- |
| `claude-code`, `codex`, `gemini`, `pi` | A dedicated adapter, for agents installed on `ofrd`'s machine |
| Any name in `[acp.<type>]` | The [Agent Client Protocol](https://agentclientprotocol.com) (ACP), for other agents |
| Any name in `[uhp.<type>]` | The Unified Harness Protocol (UHP), for other harness servers |

```yaml
# workers/implementer/worker.md front matter
harness:
  type: codex
  model: gpt-5
  reasoningLevel: high
```

A run is the same whichever harness it uses. The agent works in the run's
sandbox with the worker's prompt, skills, secrets and MCP servers; it has ofr's
own tools; its messages and tool calls are the run's activity; and its session
continues across turns, sleep and restarts of `ofrd`. The limits of each harness
are listed below. A run whose harness `ofrd` does not have ends as `ERROR`.

`oz` is not supported. Its agent needs a Warp account, and has no local interface
that reports a run's activity and continues its session.

## Dedicated adapters

`ofrd` looks for each agent on its `PATH` when it starts, and logs the ones it
found. Set a path in [ofrd.toml](ofrd.md#harnesses) for one installed elsewhere.
The agent is mounted read-only into each sandbox, so images need not include it.

| Type | Install | Credentials | `model` | `reasoningLevel` |
| --- | --- | --- | --- | --- |
| `claude-code` | [Claude Code](https://code.claude.com/docs) | `CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` | A Claude model | Claude's effort level |
| `codex` | `npm install -g @openai/codex` | `OPENAI_API_KEY`, or `CODEX_ACCESS_TOKEN` for a ChatGPT workspace | An OpenAI model | Codex's reasoning effort |
| `gemini` | `npm install -g @google/gemini-cli` | `GEMINI_API_KEY` | A Gemini model | Gemini 3's thinking level |
| `pi` | `npm install -g @earendil-works/pi-coding-agent` | The provider's key; see [pi](#pi) | `provider/model` | pi's thinking level |

Credentials are read where `ofrd` reads [secrets](ofrd.md#secrets), unless the
harness's `auth` names a secret. An agent's own login on your machine, such as
`~/.codex`, is never copied into a sandbox.

Requirements:

- The agents are Linux programs built for glibc, so the runner's image needs
  glibc (Debian, Ubuntu, Fedora; not Alpine).
- Gemini CLI and pi run on Node.js. ofr mounts the `node` on `ofrd`'s `PATH`, or
  `node_path`; it must be a self-contained build, as the official ones from
  nodejs.org and nvm are.

### Codex

- ofr runs `codex app-server`. Codex's own sandbox and approvals are off, since
  the run's container is the boundary.
- `OPENAI_BASE_URL` in `ofrd`'s secrets sends requests to another API.
- An MCP server that uses the older SSE transport is left out, with a notice.

### Gemini CLI

- ofr runs one headless `gemini` process per turn, resuming the session.
- It needs a paid Gemini API key: Google ended sign-in with a personal account
  for Gemini CLI in June 2026.
- `GOOGLE_GEMINI_BASE_URL` in `ofrd`'s secrets sends requests to another API.
- `reasoningLevel` has an effect on Gemini 3 models only.

### pi

- ofr runs `pi --mode rpc`.
- The part of `model` before the first `/` is the provider, which decides the
  credential and, under a network policy, the host the run may reach:
  `anthropic` (`ANTHROPIC_API_KEY`), `openai` (`OPENAI_API_KEY`), `google`
  (`GEMINI_API_KEY`), `cerebras`, `deepseek`, `fireworks`, `groq`, `minimax`,
  `mistral`, `moonshotai` (`MOONSHOT_API_KEY`), `openrouter`, `together`, `xai`
  and `zai` (`<PROVIDER>_API_KEY`).
- Without a provider, the run gets whichever of the first three are set.
- An MCP server that uses the older SSE transport is left out, with a notice.

## Other agents through ACP

Any agent that speaks ACP version 1 over stdin and stdout can be a harness. Name
it in `ofrd.toml` and use that name as `harness.type`:

```toml
[acp.codex-acp]
command = ["/opt/node/bin/node", "/opt/codex-acp/node_modules/@agentclientprotocol/codex-acp/dist/index.js"]
mounts = ["/opt/node", "/opt/codex-acp"]
login_secrets = ["OPENAI_API_KEY"]
auth_method = "api-key"
hosts = ["api.openai.com"]
env = { INITIAL_AGENT_MODE = "agent-full-access" }
```

`command` runs in the sandbox. The agent is either in the runner's image or
mounted from the host with `mounts`, at the same path. Every key is described in
[ofrd.toml](ofrd.md#harnesses).

What an agent supports decides what a run gets:

- **The worker's prompt** is given as the session's system prompt when the agent
  takes one, and otherwise before the first message.
- **`model` and `reasoningLevel`** set the session settings the agent offers. A
  value it does not offer ends the run as `ERROR`, listing the ones it does.
- **MCP servers** need the agent to support their transport. ofr's own tools need
  HTTP; without it the worker cannot use `spawn_worker` or finish a stage. A
  notice names each server left out.
- **Continuing a session** after a restart or sleep needs the agent to support
  resuming or loading sessions.
- **Permission requests** are allowed, since the container is the boundary. An
  agent that decides by itself may still refuse a tool or ignore a workspace it
  does not trust. Set its most permissive mode in `env`, such as
  `INITIAL_AGENT_MODE` above, or `GEMINI_CLI_TRUST_WORKSPACE = "true"` for
  `gemini --acp`.

## Other harnesses through UHP

A server that speaks UHP version 2026-10-19 can be a harness. ofr is the client:
it starts the server inside each run's sandbox and sends it the run's messages.

```toml
[uhp.my-agent]
command = ["/opt/my-agent/server", "--port", "8765"]
port = 8765
base = "my-base"
token_env = "MY_AGENT_API_KEY"
mounts = ["/opt/my-agent"]
login_secrets = ["ANTHROPIC_API_KEY"]
hosts = ["api.anthropic.com"]
```

- **With `base`**, ofr configures a harness on that base for each run, with the
  worker's prompt, model, skills and MCP servers. The server must report the
  `harness_management` capability, which UHP's Full class has.
- **Without `base`**, ofr uses the one harness the server has. Such a worker gets
  its prompt and skills but none of the run's MCP servers, so it cannot use
  ofr's tools or drive a blueprint stage. A notice says so.
- `token_env` is the variable the server reads its API key from. ofr makes up a
  key for each run.
- `reasoningLevel` has no counterpart in UHP. It is ignored, with a notice.
- MCP servers that run as a command are left out, with a notice: UHP carries only
  servers with a URL.
- The image needs `bash`, which ofr uses to reach the server's port.

The server must run inside the sandbox. A UHP server elsewhere would run the
agent outside the run's container, repositories and network policy, so ofr does
not connect to one.
