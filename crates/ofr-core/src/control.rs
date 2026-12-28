//! The agent control server: MCP over its standard streamable HTTP transport.
//!
//! Every run gets its own URL and a random bearer token, valid only while the
//! run is in progress. The harness sees the server under the reserved name
//! `ofr`. With a blueprint, the tools are `finish_stage` and `open_gate`, and
//! core starts every child run (§5.2, §5.3); without one, `spawn_worker`. Both
//! add `deliver`, to hand over a file or a link. The foreman of a conversation
//! also gets `end_task` and `follow_pull_request` (ofr's choice). A factory
//! with a task list adds `read_task_list`, `suggest_task` and `propose_tasks`
//! (see `lists`).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, RwLock, Weak};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use ofr_types::RunId;
use rmcp::ErrorData;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::runtime::Inner;

/// The name the control server has in every run's MCP config.
pub const CONTROL_SERVER_NAME: &str = "ofr";

/// The run a control endpoint belongs to.
#[derive(Clone)]
pub(crate) struct RunControl {
    pub task: ofr_types::TaskId,
    pub run: RunId,
    pub worker: String,
    /// Whether the factory has a blueprint, which decides the tool set.
    pub blueprint: bool,
    /// The run is a conversation's foreman, so it gets `end_task` and
    /// `follow_pull_request`.
    pub conversation: bool,
    /// Whether that foreman can follow pull requests.
    pub follows: bool,
    /// Whether the project's task list is open to the run, and whether its
    /// worker proposes tasks for it.
    pub lists: bool,
    pub proposes: bool,
    /// The run is a scorer's judge (§5.7): its only tool is `submit_score`,
    /// which takes one of these labels.
    pub labels: Option<Vec<String>>,
    /// Where its agent works, for `deliver`.
    pub place: crate::deliverables::Place,
    /// Where the run is in the blueprint, shared with the scope driver.
    pub point: Arc<Mutex<Point>>,
}

/// What a run may do in the blueprint right now, and what it did this turn.
#[derive(Debug, Clone, Default)]
pub(crate) struct Point {
    /// The stage whose gates this run checks now, and those gates in order.
    pub stage: Option<String>,
    pub gates: Vec<(String, ofr_ofs::model::Gate)>,
    /// Gates open and waiting for a person.
    pub open: Vec<String>,
    /// Gates answered during this visit of the stage.
    pub answered: HashSet<String>,
    /// Gates opened during the current turn, with the agent's notes.
    pub opened: Vec<(String, Option<String>)>,
    /// Set while this run must name an edge.
    pub drive: Option<Drive>,
    /// The edge named during the current turn.
    pub finished: Option<Finish>,
    /// Set once the conversation is past any blueprint, so `end_task` may end it.
    pub chat: bool,
    /// The summary given to `end_task` during the current turn.
    pub ended: Option<String>,
    /// A judge's verdict from `submit_score`: its label and reasoning.
    pub score: Option<(String, String)>,
}

/// The edge choice a scope's worker owes.
#[derive(Debug, Clone)]
pub(crate) struct Drive {
    /// `start`, the stage the edge leaves, or `end` once the blueprint is
    /// done, when a follow-up may enter any stage of the root scope.
    pub from: String,
    /// The edge targets, in order.
    pub edges: Vec<String>,
    /// The stage ran inline, so its outputs come from this call.
    pub inline: bool,
    /// Targets that run as child runs and so need `inputs`.
    pub child_targets: Vec<String>,
}

/// An edge named with `finish_stage`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Finish {
    pub to: String,
    pub outputs: Option<String>,
    pub inputs: Option<String>,
}

impl Point {
    /// Reset for a new visit of `stage`, whose gates this run checks.
    pub fn enter(&mut self, stage: Option<&str>, gates: Vec<(String, ofr_ofs::model::Gate)>, drive: Option<Drive>) {
        self.stage = stage.map(String::from);
        self.gates = gates;
        self.open.clear();
        self.answered.clear();
        self.opened.clear();
        self.drive = drive;
        self.finished = None;
    }

    /// Gates without a condition that have not been answered or opened.
    pub fn unconditional_pending(&self) -> Vec<String> {
        self.gates
            .iter()
            .filter(|(n, g)| g.when.is_none() && !self.answered.contains(n) && !self.open.contains(n))
            .map(|(n, _)| n.clone())
            .collect()
    }

    fn finish_stage(&mut self, args: &serde_json::Map<String, Value>) -> Result<String, String> {
        let text = |k: &str| {
            args.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(String::from)
        };
        let Some(drive) = self.drive.clone() else {
            return Err(match &self.stage {
                // A child-run stage: its outputs go back, and the run that handed it over names the edge.
                Some(stage) => format!(
                    "you do not name the edge out of `{stage}`: it was handed to you as a child run, and the \
                     run that handed it over names the next edge. End your turn with a final message giving \
                     the stage's outputs in full; that message goes back to it"
                ),
                None => "there is no edge for you to name now: end your turn".into(),
            });
        };
        let Some(to) = text("to") else {
            return Err(format!("finish_stage needs `to`: one of {}", list(&drive.edges)));
        };
        let follow_up = drive.from == crate::blueprint::END;
        if !drive.edges.contains(&to) {
            if follow_up {
                return Err(format!(
                    "the blueprint has no stage `{to}` to send the work to; its stages are {}",
                    list(&drive.edges)
                ));
            }
            return Err(format!(
                "`{to}` is not an edge out of `{}`; its edges are {} (§5.3)",
                drive.from,
                list(&drive.edges)
            ));
        }
        if !self.open.is_empty() {
            return Err(format!(
                "gate {} is still open: end your turn and wait for the answer, then call finish_stage again",
                list(&self.open)
            ));
        }
        let pending = self.unconditional_pending();
        if self.stage.as_deref() == Some(drive.from.as_str()) && !pending.is_empty() {
            for g in &pending {
                self.open.push(g.clone());
                self.opened.push((g.clone(), None));
            }
            return Err(format!(
                "gate {} has no condition, so it opens now that the stage's work is done. End your turn: \
                 the answer comes back as your next message. Then call finish_stage again.",
                list(&pending)
            ));
        }
        let outputs = text("outputs");
        if outputs.is_none() && (drive.inline || to == crate::blueprint::END) {
            return Err(if to == crate::blueprint::END {
                "an edge to `end` needs `outputs`: the result of the scope".into()
            } else {
                format!(
                    "`{}` ran in your session, so finish_stage needs its `outputs`",
                    drive.from
                )
            });
        }
        let inputs = text("inputs");
        if inputs.is_none() && drive.child_targets.contains(&to) {
            return Err(format!(
                "`{to}` runs as a child run, so finish_stage needs `inputs`: what its worker needs to know"
            ));
        }
        self.finished = Some(Finish {
            to: to.clone(),
            outputs,
            inputs,
        });
        if follow_up {
            return Ok(format!(
                "The work goes to stage `{to}`. End your turn now; ofr runs what comes next."
            ));
        }
        Ok(format!(
            "Edge `{}` → `{to}` taken. End your turn now; ofr runs what comes next.",
            drive.from
        ))
    }

    fn end_task(&mut self, blueprint: bool, args: &serde_json::Map<String, Value>) -> Result<String, String> {
        if blueprint && !self.chat {
            return Err(
                "the blueprint is still running: finish its stages first; you can end the task once \
                        it has reached `end`"
                    .into(),
            );
        }
        let summary = args
            .get("summary")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or("end_task needs `summary`: what was done, for the person")?;
        self.ended = Some(summary.to_string());
        Ok("The task ends when this turn does. End your turn now.".into())
    }

    fn submit_score(&mut self, labels: &[String], args: &serde_json::Map<String, Value>) -> Result<String, String> {
        let label = args
            .get("label")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        if !labels.iter().any(|l| l == label) {
            return Err(if label.is_empty() {
                format!("submit_score needs `label`: one of {}", list(labels))
            } else {
                format!("`{label}` is not one of this scorer's labels: {}", list(labels))
            });
        }
        let reasoning = args
            .get("reasoning")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default();
        self.score = Some((label.to_string(), reasoning.to_string()));
        Ok(format!("Score `{label}` recorded. End your turn now."))
    }

    fn open_gate(&mut self, args: &serde_json::Map<String, Value>) -> Result<String, String> {
        let Some(stage) = self.stage.clone() else {
            return Err("no stage of yours has gates to open now".into());
        };
        let names: Vec<String> = self.gates.iter().map(|(n, _)| n.clone()).collect();
        let Some(gate) = args.get("gate").and_then(Value::as_str) else {
            return Err(format!("open_gate needs `gate`: one of {}", list(&names)));
        };
        if !names.iter().any(|n| n == gate) {
            return Err(if names.is_empty() {
                format!("stage `{stage}` has no gates")
            } else {
                format!("stage `{stage}` has no gate `{gate}`; its gates are {}", list(&names))
            });
        }
        if self.finished.is_some() {
            return Err("the stage is already finished: you named its edge".into());
        }
        if self.open.iter().any(|g| g == gate) {
            return Err(format!(
                "gate `{gate}` is already open; end your turn and wait for the answer"
            ));
        }
        let note = args
            .get("note")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .map(String::from);
        self.answered.remove(gate);
        self.open.push(gate.to_string());
        self.opened.push((gate.to_string(), note));
        Ok(format!(
            "Gate `{gate}` is open and a person has been asked. End your turn now: their answer comes back as \
             your next message."
        ))
    }
}

fn list(items: &[String]) -> String {
    items.iter().map(|i| format!("`{i}`")).collect::<Vec<_>>().join(", ")
}

type Service = StreamableHttpService<RunTools, LocalSessionManager>;

struct Endpoint {
    token: String,
    service: Service,
}

/// The listener and the endpoints of the runs in progress.
pub(crate) struct ControlServer {
    /// Where it listens, for sandboxes on networks of their own to be relayed to.
    pub(crate) addr: SocketAddr,
    base_url: String,
    hostname: String,
    endpoints: RwLock<HashMap<RunId, Endpoint>>,
}

impl ControlServer {
    /// Listen on `addr`; sandboxes reach it as `hostname`.
    pub(crate) async fn start(
        addr: SocketAddr,
        hostname: String,
        cancel: tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<Arc<Self>> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("could not listen for the control server on {addr}: {e}"))?;
        let local = listener.local_addr()?;
        let port = local.port();
        let addr = if local.ip().is_unspecified() {
            SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), port)
        } else {
            local
        };
        let server = Arc::new(Self {
            addr,
            base_url: format!("http://{hostname}:{port}"),
            hostname,
            endpoints: RwLock::new(HashMap::new()),
        });
        let app = Router::new()
            .route("/mcp/{run}", any(handle))
            .with_state(server.clone());
        tokio::spawn(async move {
            let shutdown = async move { cancel.cancelled().await };
            if let Err(e) = axum::serve(listener, app).with_graceful_shutdown(shutdown).await {
                tracing::error!(error = %e, "control server stopped");
            }
        });
        tracing::info!(%addr, port, "control server listening");
        Ok(server)
    }

    /// Open the endpoint for a run. Returns its MCP server entry, in the spec's shape.
    pub(crate) fn open(&self, inner: Weak<Inner>, control: RunControl) -> Value {
        let token = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
        let run = control.run;
        let tools = RunTools { inner, control };
        let mut config = StreamableHttpServerConfig::default();
        config.allowed_hosts = vec![self.hostname.clone(), "localhost".into(), "127.0.0.1".into()];
        let service = StreamableHttpService::new(
            move || Ok(tools.clone()),
            Arc::new(LocalSessionManager::default()),
            config,
        );
        let url = format!("{}/mcp/{run}", self.base_url);
        self.endpoints.write().unwrap().insert(
            run,
            Endpoint {
                token: token.clone(),
                service,
            },
        );
        json!({"url": url, "headers": {"Authorization": format!("Bearer {token}")}})
    }

    /// Close a run's endpoint; its token stops working.
    pub(crate) fn close(&self, run: RunId) {
        self.endpoints.write().unwrap().remove(&run);
    }
}

async fn handle(State(server): State<Arc<ControlServer>>, Path(run): Path<String>, request: Request) -> Response {
    let Ok(run) = run.parse::<RunId>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let service = {
        let endpoints = server.endpoints.read().unwrap();
        let Some(endpoint) = endpoints.get(&run) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let presented = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        if !presented.is_some_and(|p| constant_time_eq(p.as_bytes(), endpoint.token.as_bytes())) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        endpoint.service.clone()
    };
    match service.oneshot(request).await {
        Ok(response) => response.map(Body::new),
        Err(never) => match never {},
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// The tools one run sees.
#[derive(Clone)]
pub(crate) struct RunTools {
    inner: Weak<Inner>,
    control: RunControl,
}

fn spawn_worker_tool() -> Tool {
    let schema = json!({
        "type": "object",
        "properties": {
            "worker": {"type": "string", "description": "The worker's name: its directory under workers/."},
            "prompt": {"type": "string", "description": "What the worker should do. It starts with no other context."}
        },
        "required": ["worker", "prompt"],
        "additionalProperties": false
    });
    Tool::new(
        "spawn_worker",
        "Start another worker of this factory as a child run, in its own sandbox, and wait for its result. \
         A worker can be spawned only by the workers its spawnableBy allows (by default only the foreman).",
        object_schema(schema),
    )
}

fn object_schema(v: Value) -> Arc<serde_json::Map<String, Value>> {
    let Value::Object(schema) = v else { unreachable!() };
    Arc::new(schema)
}

fn finish_stage_tool() -> Tool {
    Tool::new(
        "finish_stage",
        "Name the edge the work takes next, out of `start` or out of the stage ofr gave you (Open Factory \
         Spec §5.3). Use the first edge whose condition holds, in order. ofr runs the next stage; end your \
         turn after this call. If no edge's condition holds, do not call it: end your turn with your \
         question for a person. Once the blueprint has reached `end`, it sends a follow-up to the stage the \
         follow-up concerns: any stage of the scope you drive. A stage handed to you as a child run does not use it: end your turn with \
         the stage's outputs, and the run that handed it over names the edge.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "to": {"type": "string", "description": "The edge's target: a stage of this scope, or `end`."},
                "outputs": {"type": "string", "description": "The stage's outputs, when you did it in this session; on an edge to `end`, the scope's result."},
                "inputs": {"type": "string", "description": "When the next stage runs as a child run: everything its worker needs to know, since it sees nothing else."}
            },
            "required": ["to"],
            "additionalProperties": false
        })),
    )
}

fn open_gate_tool() -> Tool {
    Tool::new(
        "open_gate",
        "Open a gate of your current stage when its condition holds, to ask a person (Open Factory Spec §5.3). \
         End your turn after this call: the answer comes back as your next message.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "gate": {"type": "string", "description": "The gate's name."},
                "note": {"type": "string", "description": "What the person should look at, such as a pull request URL."}
            },
            "required": ["gate"],
            "additionalProperties": false
        })),
    )
}

fn end_task_tool() -> Tool {
    Tool::new(
        "end_task",
        "End this task once the work is done and the person needs nothing more from you. Without it, the \
         task stays open after your turn as a conversation, waiting for the person's next message.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "summary": {"type": "string", "description": "What was done, in a few sentences, for the person."}
            },
            "required": ["summary"],
            "additionalProperties": false
        })),
    )
}

fn deliver_tool() -> Tool {
    Tool::new(
        "deliver",
        "Hand over a result of your work to the person: a finished file, such as a document or a picture, or a \
         link, such as a pull request. A file is copied at once and stays after your sandbox is gone, so call \
         this when it is done. To replace something, deliver it again under the same title.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "title": {"type": "string", "description": "What it is, in a few words."},
                "path": {"type": "string", "description": "The file in your sandbox, at most 100 MB. Make an archive to deliver a folder."},
                "url": {"type": "string", "description": "The http(s) link, instead of `path`."}
            },
            "required": ["title"],
            "additionalProperties": false
        })),
    )
}

fn follow_pull_request_tool() -> Tool {
    Tool::new(
        "follow_pull_request",
        "Hear when a pull request of this task is merged: ofr then sends you a message with the branch and \
         commit, also long after your turn. You hear nothing else about it, such as comments, checks or it \
         being closed. It is followed until it merges or the task ends.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "The pull request's URL."}
            },
            "required": ["url"],
            "additionalProperties": false
        })),
    )
}

fn read_task_list_tool() -> Tool {
    Tool::new(
        "read_task_list",
        "Read the project's task list: what is done, at work, to do and suggested, in order.",
        object_schema(json!({"type": "object", "properties": {}, "additionalProperties": false})),
    )
}

fn suggest_task_tool() -> Tool {
    Tool::new(
        "suggest_task",
        "Suggest a task for the project's task list, such as a fault you found that is not part of your work, \
         or something new a person asked for. It starts only once a person says so. Do not do it yourself.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "title": {"type": "string", "description": "What to do, in one line."},
                "text": {"type": "string", "description": "What is wrong or wanted, where, and how to see that it is done. Whoever does it sees nothing else."}
            },
            "required": ["title", "text"],
            "additionalProperties": false
        })),
    )
}

fn propose_tasks_tool() -> Tool {
    Tool::new(
        "propose_tasks",
        "Propose the tasks of your plan, two or more, for the project's task list. Call it before you open the \
         gate that approves the plan: the person sees the tasks there, and the approving answer puts them on the \
         list. ofr then starts each in a task of its own, one at a time, and the next when that is merged. \
         Calling it again replaces what you proposed.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "plan": {"type": "string", "description": "The whole plan. Every task gets it."},
                "tasks": {
                    "type": "array",
                    "description": "In the order they are to be done. Each leaves the product working.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "title": {"type": "string", "description": "What to do, in one line."},
                            "text": {"type": "string", "description": "The result that shows it is done, and how to check it."},
                            "waits_for": {"type": "array", "items": {"type": "integer"}, "description": "The tasks before it, counted from 1, whose merged result it needs."}
                        },
                        "required": ["title", "text"],
                        "additionalProperties": false
                    }
                }
            },
            "required": ["plan", "tasks"],
            "additionalProperties": false
        })),
    )
}

fn submit_score_tool(labels: &[String]) -> Tool {
    Tool::new(
        "submit_score",
        "Record your verdict on the work you were asked to judge: one of the scorer's labels, and why. \
         Call it once, after reading the evidence, then end your turn.",
        object_schema(json!({
            "type": "object",
            "properties": {
                "label": {"type": "string", "enum": labels, "description": "The label that fits the work, by the rubric."},
                "reasoning": {"type": "string", "description": "Why, in a few sentences that point at the evidence."}
            },
            "required": ["label", "reasoning"],
            "additionalProperties": false
        })),
    )
}

fn tool_error(message: impl Into<String>) -> CallToolResponse {
    CallToolResult::error(vec![ContentBlock::text(message.into())]).into()
}

impl ServerHandler for RunTools {
    fn get_info(&self) -> ServerConfig {
        let mut info = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        info.instructions =
            Some("ofr's control server for this run. Use its tools to move work through the factory.".into());
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        if let Some(labels) = &self.control.labels {
            return Ok(ListToolsResult::with_all_items(vec![submit_score_tool(labels)]));
        }
        let mut tools = if self.control.blueprint {
            vec![finish_stage_tool(), open_gate_tool()]
        } else {
            vec![spawn_worker_tool()]
        };
        tools.push(deliver_tool());
        if self.control.lists {
            tools.extend([read_task_list_tool(), suggest_task_tool()]);
            if self.control.proposes {
                tools.push(propose_tasks_tool());
            }
        }
        if self.control.conversation {
            tools.push(end_task_tool());
            if self.control.follows {
                tools.push(follow_pull_request_tool());
            }
        }
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let args = request.arguments.unwrap_or_default();
        if let Some(labels) = &self.control.labels {
            let result = match request.name.as_ref() {
                "submit_score" => self.control.point.lock().unwrap().submit_score(labels, &args),
                other => Err(format!("ofr has no tool `{other}` for this run; use submit_score")),
            };
            return Ok(match result {
                Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                Err(text) => tool_error(text),
            });
        }
        match request.name.as_ref() {
            "spawn_worker" if !self.control.blueprint => {}
            name @ ("finish_stage" | "open_gate") if self.control.blueprint => {
                let mut point = self.control.point.lock().unwrap();
                let result = if name == "finish_stage" {
                    point.finish_stage(&args)
                } else {
                    point.open_gate(&args)
                };
                return Ok(match result {
                    Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                    Err(text) => tool_error(text),
                });
            }
            "deliver" => {
                let Some(inner) = self.inner.upgrade() else {
                    return Ok(tool_error("ofrd is shutting down"));
                };
                return Ok(match crate::deliverables::deliver(&inner, &self.control, &args).await {
                    Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                    Err(text) => tool_error(text),
                });
            }
            name @ ("read_task_list" | "suggest_task" | "propose_tasks") if self.control.lists => {
                let Some(inner) = self.inner.upgrade() else {
                    return Ok(tool_error("ofrd is shutting down"));
                };
                let result = match name {
                    "read_task_list" => crate::lists::read(&inner, &self.control),
                    "suggest_task" => crate::lists::suggest(&inner, &self.control, &args),
                    _ => crate::lists::propose(&inner, &self.control, &args),
                };
                return Ok(match result {
                    Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                    Err(text) => tool_error(text),
                });
            }
            "end_task" if self.control.conversation => {
                let result = self
                    .control
                    .point
                    .lock()
                    .unwrap()
                    .end_task(self.control.blueprint, &args);
                return Ok(match result {
                    Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                    Err(text) => tool_error(text),
                });
            }
            "follow_pull_request" if self.control.conversation && self.control.follows => {
                let Some(url) = args.get("url").and_then(Value::as_str) else {
                    return Ok(tool_error("follow_pull_request needs a `url` string"));
                };
                let Some(inner) = self.inner.upgrade() else {
                    return Ok(tool_error("ofrd is shutting down"));
                };
                return Ok(match crate::follow::follow(&inner, &self.control, url).await {
                    Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
                    Err(text) => tool_error(text),
                });
            }
            other => return Ok(tool_error(format!("ofr has no tool `{other}` for this run"))),
        }
        let (Some(worker), Some(prompt)) = (
            args.get("worker").and_then(Value::as_str),
            args.get("prompt").and_then(Value::as_str),
        ) else {
            return Ok(tool_error("spawn_worker needs `worker` and `prompt` strings"));
        };
        let Some(inner) = self.inner.upgrade() else {
            return Ok(tool_error("ofrd is shutting down"));
        };
        match crate::runtime::spawn_worker(&inner, &self.control, worker, prompt).await {
            Ok(child) => {
                let text = child.result.clone().unwrap_or_default();
                if child.state == ofr_types::RunState::Succeeded {
                    Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
                } else {
                    let reason = child.reason.clone().unwrap_or_else(|| child.state.to_string());
                    Ok(tool_error(format!(
                        "worker `{worker}` ended {} ({reason}){}",
                        child.state,
                        if text.is_empty() {
                            String::new()
                        } else {
                            format!(": {text}")
                        }
                    )))
                }
            }
            Err(message) => Ok(tool_error(message)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_ofs::model::Gate;

    fn args(v: Value) -> serde_json::Map<String, Value> {
        let Value::Object(m) = v else { unreachable!() };
        m
    }

    fn gate(when: Option<&str>) -> Gate {
        Gate {
            when: when.map(String::from),
            prompt: "ok?".into(),
            outputs: "'yes'".into(),
            x_approves_tasks: None,
            x_answers: None,
        }
    }

    #[test]
    fn a_child_stage_is_told_its_outputs_go_back_instead_of_naming_an_edge() {
        // The worker of a child-run stage checks its gates but names no edge.
        let mut p = Point::default();
        p.enter(Some("plan"), vec![("approval".into(), gate(None))], None);
        let e = p
            .finish_stage(&args(json!({"to": "implement", "outputs": "the plan"})))
            .unwrap_err();
        assert!(
            e.contains("`plan`") && e.contains("handed to you as a child run"),
            "{e}"
        );
        assert!(e.contains("outputs in full"), "{e}");
        assert!(p.finished.is_none());
        p.enter(None, vec![], None);
        let e = p.finish_stage(&args(json!({"to": "implement"}))).unwrap_err();
        assert!(e.contains("end your turn"), "{e}");
    }

    #[test]
    fn finish_stage_checks_edges_inputs_and_outputs() {
        let mut p = Point::default();
        assert!(p.finish_stage(&args(json!({"to": "x"}))).is_err());
        p.enter(
            None,
            vec![],
            Some(Drive {
                from: "start".into(),
                edges: vec!["triage".into()],
                inline: false,
                child_targets: vec!["triage".into()],
            }),
        );
        let e = p.finish_stage(&args(json!({"to": "end"}))).unwrap_err();
        assert!(e.contains("not an edge out of `start`"), "{e}");
        assert!(
            p.finish_stage(&args(json!({"to": "triage"})))
                .unwrap_err()
                .contains("inputs")
        );
        p.finish_stage(&args(json!({"to": "triage", "inputs": "the issue"})))
            .unwrap();
        assert_eq!(
            p.finished,
            Some(Finish {
                to: "triage".into(),
                outputs: None,
                inputs: Some("the issue".into())
            })
        );
    }

    #[test]
    fn gates_open_and_block_the_edge() {
        let mut p = Point::default();
        p.enter(
            Some("review"),
            vec![
                ("risky".into(), gate(Some("it is risky"))),
                ("approval".into(), gate(None)),
            ],
            Some(Drive {
                from: "review".into(),
                edges: vec!["end".into()],
                inline: true,
                child_targets: vec![],
            }),
        );
        assert!(p.open_gate(&args(json!({"gate": "nope"}))).is_err());
        p.open_gate(&args(json!({"gate": "risky", "note": "see PR"}))).unwrap();
        assert_eq!(p.opened, vec![("risky".to_string(), Some("see PR".to_string()))]);
        let e = p.finish_stage(&args(json!({"to": "end", "outputs": "o"}))).unwrap_err();
        assert!(e.contains("still open"), "{e}");
        // The risky gate is answered; the unconditional one opens at the edge.
        p.open.clear();
        p.answered.insert("risky".into());
        p.opened.clear();
        let e = p.finish_stage(&args(json!({"to": "end", "outputs": "o"}))).unwrap_err();
        assert!(e.contains("`approval` has no condition"), "{e}");
        assert_eq!(p.open, vec!["approval".to_string()]);
        p.open.clear();
        p.answered.insert("approval".into());
        assert!(
            p.finish_stage(&args(json!({"to": "end"})))
                .unwrap_err()
                .contains("outputs")
        );
        p.finish_stage(&args(json!({"to": "end", "outputs": "o"}))).unwrap();
        assert!(p.open_gate(&args(json!({"gate": "risky"}))).is_err());
    }
}
