# Traces

`ofrd` can export every task as an [OpenTelemetry](https://opentelemetry.io/)
trace, so you can follow a task's runs, agent turns, tool calls, tokens and cost
in [Langfuse](https://langfuse.com/) or any other OTLP backend. The spec says
nothing about telemetry; everything here is ofr's choice.

## What a trace holds

| Span | When it is sent | What it carries |
| --- | --- | --- |
| One per run | When the run ends | Worker, stage, final state and reason, total cost, the run's activity (stages, gates, answers, setup commands, blocked hosts) as span events. Nested under the run that started it. |
| One per agent turn | When the turn ends | Model, input and output tokens, cost, the turn's input (the task's prompt or your message) and its result, the agent's messages as span events |
| One per tool call | With its turn | Tool name, input and output, each cut to 8 KB |

- **The trace id is the task id**, written without dashes, so a task in `ofr ps`
  is found in the backend by its id. The task id is also the Langfuse session.
- **Span ids are derived from run ids and activity sequence numbers**, so the
  same activity always gives the same spans.
- **Spans are built from the recorded activity**, after secret values were
  redacted from it. Nothing is kept in memory across a restart: `ofrd` stores how
  far it has exported in `<data_dir>/telemetry-cursor` and carries on from there.
  The first start with traces on exports every task already in the database.
- A run waiting at a gate shows its finished turns; its own span arrives when it ends.
- **Export never affects a run.** Spans are sent in batches; a batch the backend
  refuses five times, with growing pauses, is dropped with a warning in `ofrd`'s log.

Every span carries `langfuse.trace.name` (factory and target),
`langfuse.session.id`, `langfuse.trace.tags` (the factory, and the automation
that started the task), `ofr.factory` and `ofr.task.id`, because Langfuse filters
only on attributes every span carries. Model, tokens and cost use the standard
`gen_ai.*` attributes, so other backends read them too.

## Langfuse

Add the instance to `ofrd.toml`:

```toml
[langfuse]
url = "http://localhost:3000"      # or https://cloud.langfuse.com
project_id = "cm..."               # Langfuse v4 and later
```

Put the project's API keys in `ofrd`'s environment under Langfuse's own names,
for example with `scripts/ofrd-service secret set LANGFUSE_SECRET_KEY`:

| Variable | Needed |
| --- | --- |
| `LANGFUSE_SECRET_KEY` | Always |
| `LANGFUSE_PUBLIC_KEY` | Only without `project_id`, for Langfuse before v4 |

With `project_id`, `ofrd` authenticates as Langfuse v4 asks: the secret key as a
bearer token and the project id in the `langfuse-project-id` header. Without it,
it sends the public and secret keys as Basic credentials, as earlier versions
ask. Traces go to `<url>/api/public/otel/v1/traces`. `ofrd` refuses to start
when `[langfuse]` is set and a key it needs is missing.

### Scores

With `[langfuse]` set, each scorer's verdict is also sent to Langfuse's score
API (`<url>/api/public/scores`) as a numeric score named after the scorer, on
the task's trace and the judged run's observation (the trace alone for a task
scorer), with the label and reasoning as its comment. Its id comes from the
task, scorer and unit, so scoring a unit again replaces it. Langfuse's own
evaluators are not used: the factory's scorers run in `ofrd`. See
[Evaluation](evaluation.md). Other OTLP backends get no scores.

## Other OTLP backends

Without `[langfuse]`, `ofrd` reads OpenTelemetry's standard variables:

| Variable | Meaning |
| --- | --- |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The full traces URL |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | A base URL; `/v1/traces` is added |
| `OTEL_EXPORTER_OTLP_TRACES_HEADERS`, `OTEL_EXPORTER_OTLP_HEADERS` | `key=value,key2=value2`, values percent-encoded |

`ofrd` sends OTLP over HTTP with JSON bodies (`http/json`), which OpenTelemetry
collectors, Jaeger, Grafana Tempo, Honeycomb and others accept.

## Checking it

`GET /v1/system` reports where traces go, as `telemetry`, without credentials.
With neither `[langfuse]` nor the variables, nothing is exported.
