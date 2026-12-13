---
triggers:
  - {provider: schedule, event: cron_fired, schedule: {cron: "@daily"}}
  - {provider: schedule, event: cron_fired, schedule: {cron: "@hourly"}}
  - {provider: schedule, event: cron_fired, schedule: {name: n, cron: "@weekly"}}
  - {provider: schedule, event: cron_fired, schedule: {name: n, cron: "@monthly"}}
---
Go.
