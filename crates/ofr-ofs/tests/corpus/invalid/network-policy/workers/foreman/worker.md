---
workerRole: foreman
networkPolicy:
  allowedHosts: [api.github.com, "::1", 127.0.0.1]
  deniedHosts: ["example.com:8080"]
---
You are the foreman.
