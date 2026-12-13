---
stage: triage
triggers:
  - provider: schedule
    event: cron_fired
    schedule:
      cron: "0 3 * * *"
  - provider: schedule
    event: cron_fired
    schedule:
      name: weekly
      cron: "@weekly"
---
Look for flaky tests and triage them.
