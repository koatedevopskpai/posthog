# Agent-server shadow observer

This is the first, deliberately read-only slice of the proposed Go supervisor.
It observes the production agent-server's versioned boot contract and emits one
content-free JSON comparison record when the session becomes ready or times out.

It does not accept user traffic, start an ACP session, mutate a repository, send
model requests, or perform cleanup. That makes it safe to run beside the current
server while validating lifecycle agreement and the operational shape of a Go
binary.

```bash
go run . --boot-id "$POSTHOG_TASK_RUN_ID" --health-url http://127.0.0.1:8080/health
```

The next rollout slice should package this binary in the sandbox image and
launch it behind a server-side feature flag. Its single JSON result can then be
ingested with the same run ID as `sandbox_started`. Do not transfer process or
repository ownership until shadow agreement and latency guardrails are defined.
