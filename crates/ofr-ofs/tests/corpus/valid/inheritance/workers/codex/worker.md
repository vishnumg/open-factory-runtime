---
model: codex:gpt-5
secrets: []
mcpServers: {}
networkPolicy: {}
requiredRepos:
  - {owner: acme, name: docs}
  - {owner: acme, name: app, codeForge: gitlab}
---
Uses the harness:model form, clears secrets and inherited MCP servers, and denies egress.
