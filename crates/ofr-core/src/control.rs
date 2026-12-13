//! The agent control server: MCP over its standard streamable HTTP transport.
//!
//! Every run gets its own URL and a random bearer token, valid only while the
//! run is in progress. The harness sees the server under the reserved name
//! `ofr`. With a blueprint, the tools are `finish_stage` and `open_gate` (next
//! part of phase 2); without one, `spawn_worker` (§5.2).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock, Weak};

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
}

type Service = StreamableHttpService<RunTools, LocalSessionManager>;

struct Endpoint {
    token: String,
    service: Service,
}

/// The listener and the endpoints of the runs in progress.
pub(crate) struct ControlServer {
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
        let port = listener.local_addr()?.port();
        let server = Arc::new(Self {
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
    let Value::Object(schema) = schema else { unreachable!() };
    Tool::new(
        "spawn_worker",
        "Start another worker of this factory as a child run, in its own sandbox, and wait for its result. \
         A worker can be spawned only by the workers its spawnableBy allows (by default only the foreman).",
        Arc::new(schema),
    )
}

fn tool_error(message: impl Into<String>) -> CallToolResponse {
    CallToolResult::error(vec![ContentBlock::text(message.into())]).into()
}

impl ServerHandler for RunTools {
    fn get_info(&self) -> ServerConfig {
        let mut info = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        info.instructions = Some(
            "ofr's control server for this run. Use its tools to hand work to other workers of the factory.".into(),
        );
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = if self.control.blueprint {
            vec![]
        } else {
            vec![spawn_worker_tool()]
        };
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        match request.name.as_ref() {
            "spawn_worker" if !self.control.blueprint => {}
            other => return Ok(tool_error(format!("ofr has no tool `{other}` for this run"))),
        }
        let args = request.arguments.unwrap_or_default();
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
