//! Traces: every task is exported as one OpenTelemetry trace, over OTLP/HTTP
//! with JSON bodies (ofr's choice; the spec says nothing about telemetry).
//!
//! The trace is built from the activity ofr already records, so nothing is
//! held in memory across a restart:
//!
//! - the trace id is the task id (both are 128 bits);
//! - each run is a span, written when the run ends, nested under the run that
//!   started it, with the run's stage, gate and other activity as span events;
//! - each agent turn is a span under its run, written when the turn ends, with
//!   the model, tokens and cost in `gen_ai.*` attributes;
//! - each tool call is a span under its turn.
//!
//! Span ids are derived from run ids and sequence numbers, so exporting the same
//! activity twice sends the same spans. Langfuse's attributes (`langfuse.*`)
//! are set alongside the standard ones, on every span, because Langfuse filters
//! only on attributes every span carries. Export problems never touch a run:
//! a batch that still fails after a few tries is dropped with a warning.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use jiff::Timestamp;
use ofr_types::{Activity, ActivityKind, RunId, RunState, TaskId};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::adapters::ActivityFilter;
use crate::runtime::{Inner, Runtime};

/// Where traces go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelemetryConfig {
    /// The OTLP/HTTP traces endpoint, such as
    /// `http://localhost:3000/api/public/otel/v1/traces`.
    pub endpoint: String,
    /// Headers sent with every export, such as `Authorization`.
    pub headers: Vec<(String, String)>,
    /// The file that keeps the last exported activity's sequence number, so a
    /// restarted ofrd carries on where it stopped.
    pub cursor: PathBuf,
    /// What `GET /v1/system` says about it.
    pub view: ofr_types::TelemetryView,
    /// Langfuse's score API, such as `http://localhost:3000/api/public/scores`,
    /// which scorers' results are sent to with the same headers. `None` for a
    /// plain OTLP collector, which has no scores.
    pub scores: Option<String>,
}

/// Tool input and output on spans is cut to this many bytes (ofr's choice).
pub const MAX_TOOL_BYTES: usize = 8 * 1024;

/// How many spans go in one export at most.
const BATCH: usize = 200;
/// How long a span waits for others before its batch is sent.
const LINGER: Duration = Duration::from_secs(2);
/// Tries per batch before it is dropped.
const TRIES: u32 = 5;

/// Export traces until the runtime stops.
pub(crate) async fn run(inner: Arc<Inner>, config: TelemetryConfig) {
    let client = match reqwest::Client::builder().timeout(Duration::from_secs(30)).build() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "traces are not exported: no HTTP client");
            return;
        }
    };
    let after = read_cursor(&config.cursor);
    let rt = Runtime::from_inner(inner.clone());
    let mut stream = Box::pin(rt.subscribe(ActivityFilter::default(), after));
    let shutdown = inner.shutdown.clone();
    let mut batch: Vec<Value> = vec![];
    let mut last = after;
    loop {
        let next = if batch.is_empty() {
            tokio::select! {
                a = stream.next() => a,
                _ = shutdown.cancelled() => None,
            }
        } else {
            tokio::select! {
                a = stream.next() => a,
                _ = tokio::time::sleep(LINGER) => {
                    flush(&client, &config, &mut batch, last).await;
                    continue;
                }
                _ = shutdown.cancelled() => None,
            }
        };
        let Some(a) = next else {
            flush(&client, &config, &mut batch, last).await;
            return;
        };
        last = a.seq;
        if let (Some(url), Some(body)) = (&config.scores, score_body(&a)) {
            send_score(&client, &config.headers, url, &body).await;
        }
        if !exports(&a) {
            continue;
        }
        let history = match task_history(&inner, a.task, a.seq) {
            Ok(h) => h,
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), task = %a.task, "could not read activity for a trace");
                continue;
            }
        };
        batch.extend(spans_for(&a, &history));
        if batch.len() >= BATCH {
            flush(&client, &config, &mut batch, last).await;
        }
    }
}

/// Whether an activity item ends something that becomes spans.
fn exports(a: &Activity) -> bool {
    match &a.kind {
        ActivityKind::Result { .. } => a.run.is_some(),
        ActivityKind::RunState { state, .. } => a.run.is_some() && state.is_final(),
        _ => false,
    }
}

/// The task's activity up to and including `seq`.
fn task_history(inner: &Inner, task: TaskId, seq: u64) -> anyhow::Result<Vec<Activity>> {
    let filter = ActivityFilter {
        task: Some(task),
        ..Default::default()
    };
    let mut all = vec![];
    let mut after = 0;
    loop {
        let page = inner.adapters.store.activity(&filter, after, 1000)?;
        let Some(end) = page.last().map(|a| a.seq) else {
            break;
        };
        after = end;
        let done = end >= seq;
        all.extend(page.into_iter().filter(|a| a.seq <= seq));
        if done {
            break;
        }
    }
    Ok(all)
}

async fn flush(client: &reqwest::Client, config: &TelemetryConfig, batch: &mut Vec<Value>, last: u64) {
    if !batch.is_empty() {
        let body = envelope(std::mem::take(batch));
        let mut wait = Duration::from_secs(1);
        for attempt in 1..=TRIES {
            match send(client, config, &body).await {
                Ok(()) => break,
                Err(e) if attempt == TRIES => {
                    tracing::warn!(error = %e, endpoint = %config.endpoint, "traces dropped: the exporter did not accept them");
                }
                Err(e) => {
                    tracing::debug!(error = %e, attempt, "trace export failed; trying again");
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
            }
        }
    }
    write_cursor(&config.cursor, last);
}

async fn send(client: &reqwest::Client, config: &TelemetryConfig, body: &Value) -> Result<(), String> {
    let mut req = client.post(&config.endpoint).json(body);
    for (k, v) in &config.headers {
        req = req.header(k, v);
    }
    let res = req.send().await.map_err(|e| e.to_string())?;
    if res.status().is_success() {
        Ok(())
    } else {
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        Err(format!("{status}: {}", truncate(&text, 300)))
    }
}

/// A Langfuse score for a scorer's result (§5.7): numeric, named after the
/// scorer, on the task's trace and the judged run's span (the trace itself for
/// a task scorer), with the label and reasoning as its comment. Its id is
/// derived from what was judged, so scoring the same unit again replaces it.
pub fn score_body(a: &Activity) -> Option<Value> {
    let ActivityKind::ScoreRecorded {
        scorer,
        unit,
        label,
        score,
        reasoning,
        ..
    } = &a.kind
    else {
        return None;
    };
    let id = span_id(&[b"score", a.task.0.as_bytes(), scorer.as_bytes(), unit.key().as_bytes()]);
    let comment = if reasoning.is_empty() {
        label.clone()
    } else {
        format!("{label}: {reasoning}")
    };
    let mut body = json!({
        "id": format!("ofr-{id}"),
        "traceId": a.task.0.simple().to_string(),
        "name": scorer,
        "value": score,
        "dataType": "NUMERIC",
        "comment": comment,
    });
    if let Some(run) = unit.run() {
        body["observationId"] = Value::from(run_span_id(run));
    }
    Some(body)
}

async fn send_score(client: &reqwest::Client, headers: &[(String, String)], url: &str, body: &Value) {
    let mut wait = Duration::from_secs(1);
    for attempt in 1..=TRIES {
        let mut req = client.post(url).json(body);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        let err = match req.send().await {
            Ok(r) if r.status().is_success() => return,
            Ok(r) => {
                let status = r.status();
                format!("{status}: {}", truncate(&r.text().await.unwrap_or_default(), 300))
            }
            Err(e) => e.to_string(),
        };
        if attempt == TRIES {
            tracing::warn!(error = %err, url, "score dropped: Langfuse did not accept it");
        } else {
            tokio::time::sleep(wait).await;
            wait *= 2;
        }
    }
}

fn read_cursor(path: &std::path::Path) -> u64 {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn write_cursor(path: &std::path::Path, seq: u64) {
    let tmp = path.with_extension("tmp");
    let done = std::fs::write(&tmp, format!("{seq}\n")).and_then(|()| std::fs::rename(&tmp, path));
    if let Err(e) = done {
        tracing::warn!(error = %e, path = %path.display(), "could not save the trace export position");
    }
}

/// An OTLP/JSON `ExportTraceServiceRequest` holding `spans`.
pub fn envelope(spans: Vec<Value>) -> Value {
    json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                attr("service.name", "ofrd"),
                attr("service.version", env!("CARGO_PKG_VERSION")),
            ]},
            "scopeSpans": [{
                "scope": {"name": "ofr", "version": env!("CARGO_PKG_VERSION")},
                "spans": spans,
            }],
        }],
    })
}

/// The spans an activity item finishes: a turn's spans for a `Result`, the
/// run's span for a final `RunState`. `history` is the task's activity up to
/// and including `a`.
pub fn spans_for(a: &Activity, history: &[Activity]) -> Vec<Value> {
    let Some(run) = a.run else {
        return vec![];
    };
    let trace = TraceInfo::from(a.task, &a.factory, history);
    match &a.kind {
        ActivityKind::Result { .. } => turn_spans(&trace, run, a, history),
        ActivityKind::RunState { state, .. } if state.is_final() => vec![run_span(&trace, run, a, *state, history)],
        _ => vec![],
    }
}

/// What every span of a task's trace carries.
struct TraceInfo {
    id: String,
    attrs: Vec<Value>,
    /// The task's root run: activity without a run belongs to its span.
    root: Option<RunId>,
    prompt: Option<String>,
}

impl TraceInfo {
    fn from(task: TaskId, factory: &str, history: &[Activity]) -> Self {
        let submitted = history.iter().find_map(|a| match &a.kind {
            ActivityKind::TaskSubmitted {
                target,
                prompt,
                trigger,
                trial,
            } => Some((target, prompt, trigger, trial)),
            _ => None,
        });
        let name = match submitted {
            Some((target, _, _, _)) => format!("{factory}: {target}"),
            None => factory.to_string(),
        };
        let mut tags = vec![Value::from(factory)];
        if let Some((_, _, Some(t), _)) = submitted {
            tags.push(Value::from(format!("automation:{}", t.automation)));
        }
        if let Some((_, _, _, Some(t))) = submitted {
            tags.push(Value::from(format!("benchmark:{}", t.suite)));
            tags.push(Value::from(format!("config:{}", t.configuration)));
        }
        let root = history.iter().find_map(|a| match &a.kind {
            ActivityKind::RunState { parent: None, .. } => a.run,
            _ => None,
        });
        Self {
            id: task.0.simple().to_string(),
            attrs: vec![
                attr("langfuse.trace.name", name),
                attr("langfuse.session.id", task.to_string()),
                json!({"key": "langfuse.trace.tags", "value": {"arrayValue": {"values":
                    tags.into_iter().map(|t| json!({"stringValue": t})).collect::<Vec<_>>()}}}),
                attr("langfuse.trace.metadata.factory", factory),
                attr("ofr.factory", factory),
                attr("ofr.task.id", task.to_string()),
            ],
            root,
            prompt: submitted.map(|(_, p, _, _)| p.clone()),
        }
    }

    fn belongs(&self, run: RunId, a: &Activity) -> bool {
        a.run == Some(run) || (a.run.is_none() && self.root == Some(run))
    }
}

/// A span id: the first 8 bytes of a hash of what the span is.
fn span_id(parts: &[&[u8]]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update((p.len() as u64).to_be_bytes());
        h.update(p);
    }
    hex(&h.finalize()[..8])
}

fn run_span_id(run: RunId) -> String {
    hex(&run.0.as_bytes()[..8])
}

fn turn_span_id(run: RunId, seq: u64) -> String {
    span_id(&[b"turn", run.0.as_bytes(), &seq.to_be_bytes()])
}

fn tool_span_id(run: RunId, seq: u64) -> String {
    span_id(&[b"tool", run.0.as_bytes(), &seq.to_be_bytes()])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn nanos(t: Timestamp) -> String {
    t.as_nanosecond().max(0).to_string()
}

fn attr(key: &str, value: impl Into<Value>) -> Value {
    let value = match value.into() {
        Value::String(s) => json!({"stringValue": s}),
        Value::Bool(b) => json!({"boolValue": b}),
        Value::Number(n) if n.is_f64() => json!({"doubleValue": n.as_f64()}),
        // OTLP/JSON writes 64-bit integers as strings.
        Value::Number(n) => json!({"intValue": n.to_string()}),
        other => json!({"stringValue": other.to_string()}),
    };
    json!({"key": key, "value": value})
}

/// Cut `s` to at most `max` bytes, on a character boundary.
pub fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… (cut, {} bytes in all)", &s[..end], s.len())
}

#[allow(clippy::too_many_arguments)]
fn span(
    trace: &TraceInfo,
    id: String,
    parent: Option<String>,
    name: &str,
    start: Timestamp,
    end: Timestamp,
    mut attrs: Vec<Value>,
    events: Vec<Value>,
    error: Option<&str>,
) -> Value {
    attrs.extend(trace.attrs.iter().cloned());
    let mut s = json!({
        "traceId": trace.id,
        "spanId": id,
        "name": name,
        "kind": 1,
        "startTimeUnixNano": nanos(start),
        "endTimeUnixNano": nanos(end.max(start)),
        "attributes": attrs,
        "events": events,
        "status": match error {
            Some(m) => json!({"code": 2, "message": m}),
            None => json!({"code": 0}),
        },
    });
    if let Some(p) = parent {
        s["parentSpanId"] = Value::from(p);
    }
    s
}

/// The span of a run that has ended, with its activity as events.
fn run_span(trace: &TraceInfo, run: RunId, end: &Activity, state: RunState, history: &[Activity]) -> Value {
    let mine: Vec<&Activity> = history.iter().filter(|a| trace.belongs(run, a)).collect();
    let start = history
        .iter()
        .find(|a| a.run == Some(run))
        .map(|a| a.time)
        .unwrap_or(end.time);
    let (worker, parent, reason) = match &end.kind {
        ActivityKind::RunState {
            worker, parent, reason, ..
        } => (worker.clone(), *parent, reason.clone()),
        _ => (String::new(), None, None),
    };
    let stage = mine.iter().rev().find_map(|a| match &a.kind {
        ActivityKind::StageStarted { stage, .. } => Some(stage.clone()),
        _ => None,
    });
    let output = mine.iter().rev().find_map(|a| match &a.kind {
        ActivityKind::Result { text: Some(t), .. } => Some(t.clone()),
        _ => None,
    });
    let cost: f64 = mine
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Result { cost_usd, .. } => *cost_usd,
            _ => None,
        })
        .sum();
    let mut attrs = vec![
        attr("langfuse.observation.type", "agent"),
        attr("ofr.run.id", run.to_string()),
        attr("ofr.worker", worker.clone()),
        attr("ofr.run.state", state.as_str()),
        attr("ofr.cost_usd", cost),
    ];
    if parent.is_none()
        && let Some(p) = &trace.prompt
    {
        attrs.push(attr("langfuse.observation.input", p.clone()));
    }
    if let Some(o) = output {
        attrs.push(attr("langfuse.observation.output", o));
    }
    if let Some(s) = &stage {
        attrs.push(attr("ofr.stage", s.clone()));
    }
    if let Some(r) = &reason {
        attrs.push(attr("ofr.run.reason", r.clone()));
    }
    let level = match state {
        RunState::Failed | RunState::Error => Some("ERROR"),
        RunState::Cancelled => Some("WARNING"),
        _ => None,
    };
    if let Some(l) = level {
        attrs.push(attr("langfuse.observation.level", l));
        if let Some(r) = &reason {
            attrs.push(attr("langfuse.observation.status_message", r.clone()));
        }
    }
    let events = mine.iter().filter_map(|a| event(a)).collect();
    let error =
        matches!(state, RunState::Failed | RunState::Error).then(|| reason.as_deref().unwrap_or(state.as_str()));
    let name = match &stage {
        Some(s) => format!("{worker} ({s})"),
        None => worker,
    };
    span(
        trace,
        run_span_id(run),
        parent.map(run_span_id),
        &name,
        start,
        end.time,
        attrs,
        events,
        error,
    )
}

/// A span event for an activity item that is not a turn or tool call.
fn event(a: &Activity) -> Option<Value> {
    let name = match &a.kind {
        ActivityKind::TaskSubmitted { .. }
        | ActivityKind::RunState { .. }
        | ActivityKind::Message { .. }
        | ActivityKind::ToolCall { .. }
        | ActivityKind::ToolResult { .. }
        | ActivityKind::Result { .. } => return None,
        _ => {
            let v = serde_json::to_value(&a.kind).ok()?;
            v.get("kind")?.as_str()?.to_string()
        }
    };
    let fields = serde_json::to_value(&a.kind).ok()?;
    let attrs: Vec<Value> = fields
        .as_object()?
        .iter()
        .filter(|(k, _)| *k != "kind")
        .map(|(k, v)| match v {
            Value::String(s) => attr(&format!("ofr.{k}"), truncate(s, MAX_TOOL_BYTES)),
            Value::Bool(_) | Value::Number(_) => attr(&format!("ofr.{k}"), v.clone()),
            other => attr(&format!("ofr.{k}"), truncate(&other.to_string(), MAX_TOOL_BYTES)),
        })
        .collect();
    Some(json!({"timeUnixNano": nanos(a.time), "name": name, "attributes": attrs}))
}

/// The spans of the turn that `result` ended: the turn, and its tool calls.
fn turn_spans(trace: &TraceInfo, run: RunId, result: &Activity, history: &[Activity]) -> Vec<Value> {
    let ActivityKind::Result {
        text,
        is_error,
        cost_usd,
        input_tokens,
        output_tokens,
        turns,
        ..
    } = &result.kind
    else {
        return vec![];
    };
    let run_items: Vec<&Activity> = history
        .iter()
        .filter(|a| a.run == Some(run) && a.seq <= result.seq)
        .collect();
    // The turn starts after the run's previous result.
    let begin = run_items
        .iter()
        .rev()
        .find(|a| a.seq < result.seq && matches!(a.kind, ActivityKind::Result { .. }))
        .map(|a| a.seq)
        .unwrap_or(0);
    let turn: Vec<&Activity> = run_items.iter().copied().filter(|a| a.seq > begin).collect();
    let model = run_items.iter().rev().find_map(|a| match &a.kind {
        ActivityKind::HarnessStarted { model, harness, .. } => Some((harness.clone(), model.clone())),
        _ => None,
    });
    let start = turn.first().map(|a| a.time).unwrap_or(result.time);
    let id = turn_span_id(run, result.seq);

    let mut attrs = vec![
        attr("langfuse.observation.type", "generation"),
        attr("ofr.run.id", run.to_string()),
    ];
    if let Some((harness, model)) = &model {
        attrs.push(attr("ofr.harness", harness.clone()));
        if let Some(m) = model {
            attrs.push(attr("gen_ai.request.model", m.clone()));
        }
    }
    if let Some(n) = input_tokens {
        attrs.push(attr("gen_ai.usage.input_tokens", *n));
    }
    if let Some(n) = output_tokens {
        attrs.push(attr("gen_ai.usage.output_tokens", *n));
    }
    if let Some(c) = cost_usd {
        attrs.push(attr("gen_ai.usage.cost", *c));
    }
    if let Some(n) = turns {
        attrs.push(attr("ofr.harness_turns", *n));
    }
    // What the turn was asked: a person's message, else the run's first prompt.
    let input = turn.iter().rev().find_map(|a| match &a.kind {
        ActivityKind::UserMessage { text, .. } => Some(text.clone()),
        _ => None,
    });
    let input = input.or_else(|| {
        (begin == 0 && trace.root == Some(run))
            .then(|| trace.prompt.clone())
            .flatten()
    });
    if let Some(i) = input {
        attrs.push(attr("langfuse.observation.input", i));
    }
    if let Some(t) = text {
        attrs.push(attr("langfuse.observation.output", t.clone()));
    }
    if *is_error {
        attrs.push(attr("langfuse.observation.level", "ERROR"));
    }
    let events = turn
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Message { text, .. } => Some(json!({
                "timeUnixNano": nanos(a.time),
                "name": "message",
                "attributes": [attr("ofr.text", truncate(text, MAX_TOOL_BYTES))],
            })),
            _ => None,
        })
        .collect();
    let mut out = vec![span(
        trace,
        id.clone(),
        Some(run_span_id(run)),
        "turn",
        start,
        result.time,
        attrs,
        events,
        is_error.then_some("the turn ended with an error"),
    )];

    for call in &turn {
        let ActivityKind::ToolCall {
            id: call_id,
            name,
            input,
            ..
        } = &call.kind
        else {
            continue;
        };
        let done = turn.iter().find_map(|a| match &a.kind {
            ActivityKind::ToolResult {
                id, output, is_error, ..
            } if id == call_id => Some((a.time, output, *is_error)),
            _ => None,
        });
        let mut attrs = vec![
            attr("langfuse.observation.type", "tool"),
            attr("gen_ai.tool.name", name.clone()),
            attr("gen_ai.tool.call.id", call_id.clone()),
            attr(
                "langfuse.observation.input",
                truncate(&input.to_string(), MAX_TOOL_BYTES),
            ),
        ];
        let (end, failed) = match done {
            Some((t, output, e)) => {
                attrs.push(attr("langfuse.observation.output", truncate(output, MAX_TOOL_BYTES)));
                if e {
                    attrs.push(attr("langfuse.observation.level", "ERROR"));
                }
                (t, e)
            }
            None => (result.time, false),
        };
        out.push(span(
            trace,
            tool_span_id(run, call.seq),
            Some(id.clone()),
            name,
            call.time,
            end,
            attrs,
            vec![],
            failed.then_some("the tool returned an error"),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_types::{ACTIVITY_SCHEMA, Target};

    fn item(seq: u64, secs: i64, task: TaskId, run: Option<RunId>, kind: ActivityKind) -> Activity {
        Activity {
            schema: ACTIVITY_SCHEMA,
            seq,
            time: Timestamp::from_second(1_800_000_000 + secs).unwrap(),
            factory: "demo".into(),
            task,
            run,
            kind,
        }
    }

    fn get<'a>(span: &'a Value, key: &str) -> Option<&'a Value> {
        span["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["key"] == key)
            .map(|a| &a["value"])
    }

    #[test]
    fn benchmark_trials_are_tagged_with_their_suite_and_configuration() {
        let task = TaskId::new();
        let submitted = item(
            1,
            0,
            task,
            None,
            ActivityKind::TaskSubmitted {
                target: Target::default(),
                prompt: "p".into(),
                trigger: None,
                trial: Some(Box::new(ofr_types::TrialRef {
                    benchmark_run: Some(ofr_types::BenchmarkRunId::new()),
                    round: None,
                    suite: "Smoke".into(),
                    configuration: "fast".into(),
                    task: "hello".into(),
                })),
            },
        );
        let info = TraceInfo::from(task, "demo", &[submitted]);
        let tags =
            info.attrs.iter().find(|a| a["key"] == "langfuse.trace.tags").unwrap()["value"]["arrayValue"]["values"]
                .clone();
        assert_eq!(
            tags,
            json!([{"stringValue": "demo"}, {"stringValue": "benchmark:Smoke"}, {"stringValue": "config:fast"}])
        );
    }

    fn history() -> (TaskId, RunId, RunId, Vec<Activity>) {
        let task = TaskId::new();
        let root = RunId::new();
        let child = RunId::new();
        let state = |worker: &str, state, parent| ActivityKind::RunState {
            worker: worker.into(),
            state,
            parent,
            reason: None,
        };
        let h = vec![
            item(
                1,
                0,
                task,
                None,
                ActivityKind::TaskSubmitted {
                    target: Target::default(),
                    prompt: "fix the bug".into(),
                    trigger: None,
                    trial: None,
                },
            ),
            item(2, 0, task, Some(root), state("foreman", RunState::Queued, None)),
            item(3, 1, task, Some(root), state("foreman", RunState::Inprogress, None)),
            item(
                4,
                2,
                task,
                Some(root),
                ActivityKind::HarnessStarted {
                    harness: "claude-code".into(),
                    model: Some("claude-sonnet-4-5".into()),
                    session: None,
                },
            ),
            item(
                5,
                3,
                task,
                Some(root),
                ActivityKind::Message {
                    text: "looking".into(),
                    agent: None,
                },
            ),
            item(
                6,
                4,
                task,
                Some(root),
                ActivityKind::ToolCall {
                    id: "t1".into(),
                    name: "Bash".into(),
                    input: json!({"command": "ls"}),
                    agent: None,
                },
            ),
            item(
                7,
                5,
                task,
                Some(root),
                ActivityKind::ToolResult {
                    id: "t1".into(),
                    output: "x".repeat(MAX_TOOL_BYTES + 10),
                    is_error: false,
                    agent: None,
                },
            ),
            item(8, 6, task, Some(child), state("helper", RunState::Queued, Some(root))),
            item(
                9,
                7,
                task,
                Some(root),
                ActivityKind::Result {
                    text: Some("done".into()),
                    is_error: false,
                    cost_usd: Some(0.25),
                    input_tokens: Some(100),
                    output_tokens: Some(20),
                    turns: Some(3),
                    duration_ms: Some(5000),
                    unprompted: false,
                },
            ),
            item(
                10,
                8,
                task,
                None,
                ActivityKind::StageStarted {
                    stage: "review".into(),
                    worker: "foreman".into(),
                    execution: "inline".into(),
                    inputs: None,
                },
            ),
            item(
                11,
                9,
                task,
                Some(child),
                ActivityKind::RunState {
                    worker: "helper".into(),
                    state: RunState::Failed,
                    parent: Some(root),
                    reason: Some("tests fail".into()),
                },
            ),
            item(12, 10, task, Some(root), state("foreman", RunState::Succeeded, None)),
        ];
        (task, root, child, h)
    }

    #[test]
    fn a_turn_becomes_a_generation_with_its_tool_calls() {
        let (task, root, _, h) = history();
        let spans = spans_for(&h[8], &h[..9]);
        assert_eq!(spans.len(), 2);
        let (turn, tool) = (&spans[0], &spans[1]);
        assert_eq!(turn["traceId"], task.0.simple().to_string());
        assert_eq!(turn["parentSpanId"], run_span_id(root));
        assert_eq!(
            get(turn, "langfuse.observation.type").unwrap()["stringValue"],
            "generation"
        );
        assert_eq!(
            get(turn, "gen_ai.request.model").unwrap()["stringValue"],
            "claude-sonnet-4-5"
        );
        assert_eq!(get(turn, "gen_ai.usage.input_tokens").unwrap()["intValue"], "100");
        assert_eq!(get(turn, "gen_ai.usage.cost").unwrap()["doubleValue"], 0.25);
        assert_eq!(
            get(turn, "langfuse.observation.input").unwrap()["stringValue"],
            "fix the bug"
        );
        assert_eq!(get(turn, "langfuse.observation.output").unwrap()["stringValue"], "done");
        assert_eq!(turn["events"][0]["name"], "message");
        // Starts with the run's first item, ends with the result.
        assert_eq!(turn["startTimeUnixNano"], nanos(h[1].time));
        assert_eq!(turn["endTimeUnixNano"], nanos(h[8].time));

        assert_eq!(tool["name"], "Bash");
        assert_eq!(tool["parentSpanId"], turn["spanId"]);
        assert_eq!(tool["startTimeUnixNano"], nanos(h[5].time));
        assert_eq!(tool["endTimeUnixNano"], nanos(h[6].time));
        let out = get(tool, "langfuse.observation.output").unwrap()["stringValue"]
            .as_str()
            .unwrap();
        assert!(out.len() < MAX_TOOL_BYTES + 100 && out.contains("(cut, 8202 bytes in all)"));
        // Every span carries the trace's attributes.
        for s in &spans {
            assert_eq!(get(s, "langfuse.session.id").unwrap()["stringValue"], task.to_string());
            assert_eq!(
                get(s, "langfuse.trace.name").unwrap()["stringValue"],
                "demo: the foreman"
            );
        }
    }

    #[test]
    fn runs_nest_and_carry_their_outcome() {
        let (_, root, child, h) = history();
        let c = &spans_for(&h[10], &h[..11])[0];
        assert_eq!(c["spanId"], run_span_id(child));
        assert_eq!(c["parentSpanId"], run_span_id(root));
        assert_eq!(c["status"]["code"], 2);
        assert_eq!(c["status"]["message"], "tests fail");
        assert_eq!(get(c, "langfuse.observation.level").unwrap()["stringValue"], "ERROR");

        let r = &spans_for(&h[11], &h)[0];
        assert!(r.get("parentSpanId").is_none());
        assert_eq!(r["name"], "foreman (review)");
        assert_eq!(get(r, "ofr.cost_usd").unwrap()["doubleValue"], 0.25);
        assert_eq!(
            get(r, "langfuse.observation.input").unwrap()["stringValue"],
            "fix the bug"
        );
        // Task-level activity is an event on the root run's span.
        let events: Vec<&str> = r["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["name"].as_str().unwrap())
            .collect();
        assert_eq!(events, ["harness_started", "stage_started"]);
    }

    #[test]
    fn span_ids_are_stable_and_distinct() {
        let (_, root, _, h) = history();
        let a = spans_for(&h[8], &h[..9]);
        let b = spans_for(&h[8], &h[..9]);
        assert_eq!(a, b);
        assert_ne!(a[0]["spanId"], a[1]["spanId"]);
        assert_ne!(a[0]["spanId"], Value::from(run_span_id(root)));
        assert_eq!(a[0]["spanId"].as_str().unwrap().len(), 16);
    }

    #[test]
    fn other_items_make_no_spans() {
        let (_, _, _, h) = history();
        assert!(spans_for(&h[4], &h[..5]).is_empty());
        assert!(spans_for(&h[1], &h[..2]).is_empty());
    }
}
