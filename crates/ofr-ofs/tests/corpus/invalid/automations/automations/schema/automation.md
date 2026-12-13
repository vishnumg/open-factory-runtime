---
stage: s
model: m
triggers:
  - {provider: github, event: push, schedule: {cron: "@daily"}}
  - {provider: schedule, event: cron_fired}
---
Go.
