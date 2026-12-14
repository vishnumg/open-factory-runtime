---
worker: opus
model: claude-haiku-5-5
secrets: [NIGHTLY_TOKEN]
mcpServers:
  sentry: {url: https://mcp.sentry.dev/mcp}
requiredRepos:
  - {owner: acme, name: docs}
triggers:
  - provider: schedule
    event: cron_fired
    schedule: {cron: "0 3 * * *"}
---
The automation is the last level of the worker chain: its model replaces the
worker's (keeping the cleared reasoningLevel), its secrets and MCP servers
replace the inherited ones, and its requiredRepos add to the worker's.
