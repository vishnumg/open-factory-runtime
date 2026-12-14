//! The `/v1` API: HTTP and JSON, activity as server-sent events.

use std::convert::Infallible;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::{Stream, StreamExt};
use ofr_core::{ActivityFilter, Runtime, RuntimeError, TaskFilter};
use ofr_types::{API_VERSION, AddFactory, Answer, ErrorBody, FireAutomation, QuestionView, SubmitTask, VersionView};
use serde::Deserialize;

/// The router for the control socket. `ingress_url` is the ingress
/// listener's public base URL, when it is on, for automations' URLs.
pub fn router(rt: Runtime, ingress_url: Option<String>) -> Router {
    let automations_url = ingress_url.clone();
    Router::new()
        .route("/v1/version", get(version))
        .route("/v1/factories", get(factories).post(add_factory))
        .route("/v1/factories/{f}", get(factory))
        .route("/v1/factories/{f}/tasks", post(submit))
        .route(
            "/v1/factories/{f}/automations",
            get(move |state, path| automations(state, path, automations_url.clone())),
        )
        .route("/v1/factories/{f}/automations/{a}/fire", post(fire))
        .route("/v1/factories/{f}/deliveries", get(deliveries))
        .route("/v1/tasks", get(tasks))
        .route("/v1/tasks/{id}", get(task).delete(cancel))
        .route("/v1/tasks/{id}/gates/{stage}/{gate}", post(answer_gate))
        .route("/v1/tasks/{id}/stages/{stage}/decision", post(answer_decision))
        .route("/v1/activity", get(activity))
        .with_state(rt)
}

struct ApiError(RuntimeError);

impl From<RuntimeError> for ApiError {
    fn from(e: RuntimeError) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, diagnostics) = match &self.0 {
            RuntimeError::NotFound(_) => (StatusCode::NOT_FOUND, vec![]),
            RuntimeError::Invalid(_) => (StatusCode::BAD_REQUEST, vec![]),
            RuntimeError::Conflict(_) => (StatusCode::CONFLICT, vec![]),
            RuntimeError::Refused { diagnostics, .. } => (StatusCode::UNPROCESSABLE_ENTITY, diagnostics.clone()),
            RuntimeError::Internal(e) => {
                tracing::error!(error = %format!("{e:#}"), "request failed");
                (StatusCode::INTERNAL_SERVER_ERROR, vec![])
            }
        };
        (
            status,
            Json(ErrorBody {
                error: self.0.to_string(),
                diagnostics,
            }),
        )
            .into_response()
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

async fn version() -> Json<VersionView> {
    Json(VersionView {
        version: env!("CARGO_PKG_VERSION").into(),
        api: API_VERSION.into(),
        spec_version: ofr_ofs::SPEC_VERSION.into(),
    })
}

async fn factories(State(rt): State<Runtime>) -> Json<Vec<ofr_types::FactoryView>> {
    Json(rt.factories())
}

async fn add_factory(State(rt): State<Runtime>, Json(body): Json<AddFactory>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.add_factory(&body.path)?))
}

async fn factory(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.factory(&f)?))
}

async fn submit(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Json(body): Json<SubmitTask>,
) -> Result<(StatusCode, Json<ofr_types::TaskView>), ApiError> {
    Ok((StatusCode::CREATED, Json(rt.submit(&f, body)?)))
}

async fn automations(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    base: Option<String>,
) -> ApiResult<Vec<ofr_types::AutomationView>> {
    let mut list = rt.automations(&f)?;
    if let Some(base) = base {
        for t in list.iter_mut().flat_map(|a| a.triggers.iter_mut()) {
            t.url = t.path.as_ref().map(|p| format!("{}{p}", base.trim_end_matches('/')));
        }
    }
    Ok(Json(list))
}

async fn fire(
    State(rt): State<Runtime>,
    Path((f, a)): Path<(String, String)>,
    Json(body): Json<FireAutomation>,
) -> Result<(StatusCode, Json<ofr_types::TaskView>), ApiError> {
    Ok((StatusCode::CREATED, Json(rt.fire(&f, &a, body)?)))
}

#[derive(Debug, Deserialize)]
struct DeliveriesQuery {
    limit: Option<usize>,
}

async fn deliveries(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Query(q): Query<DeliveriesQuery>,
) -> ApiResult<Vec<ofr_types::DeliveryView>> {
    Ok(Json(rt.deliveries(&f, q.limit.unwrap_or(50).min(500))?))
}

#[derive(Debug, Deserialize)]
struct TasksQuery {
    factory: Option<String>,
    /// Comma-separated run states, such as `QUEUED,INPROGRESS,BLOCKED`.
    state: Option<String>,
    /// Only tasks created before this one: a task id or a unique prefix.
    before: Option<String>,
    limit: Option<usize>,
}

async fn tasks(State(rt): State<Runtime>, Query(q): Query<TasksQuery>) -> ApiResult<Vec<ofr_types::TaskView>> {
    let states = q
        .state
        .iter()
        .flat_map(|s| s.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase().parse())
        .collect::<Result<Vec<_>, String>>()
        .map_err(RuntimeError::Invalid)?;
    let before = q.before.as_deref().map(|t| rt.resolve_task(t)).transpose()?;
    let filter = TaskFilter {
        factory: q.factory,
        states,
        before,
        limit: q.limit.unwrap_or(50).clamp(1, 500),
    };
    Ok(Json(rt.tasks(&filter)?))
}

async fn task(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.task(&id)?))
}

async fn cancel(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.cancel(&id)?))
}

async fn answer_gate(
    State(rt): State<Runtime>,
    Path((id, stage, gate)): Path<(String, String, String)>,
    Json(body): Json<Answer>,
) -> ApiResult<QuestionView> {
    Ok(Json(rt.answer(&id, &stage, Some(&gate), body)?))
}

async fn answer_decision(
    State(rt): State<Runtime>,
    Path((id, stage)): Path<(String, String)>,
    Json(body): Json<Answer>,
) -> ApiResult<QuestionView> {
    Ok(Json(rt.answer(&id, &stage, None, body)?))
}

#[derive(Debug, Deserialize)]
struct ActivityQuery {
    factory: Option<String>,
    task: Option<String>,
    /// Resume after this sequence number; `Last-Event-ID` does the same.
    after: Option<u64>,
}

async fn activity(
    State(rt): State<Runtime>,
    headers: HeaderMap,
    Query(q): Query<ActivityQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let task = q.task.as_deref().map(|t| rt.resolve_task(t)).transpose()?;
    let after = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .or(q.after)
        .unwrap_or(0);
    let stream = rt
        .subscribe(
            ActivityFilter {
                factory: q.factory,
                task,
            },
            after,
        )
        .map(|a| {
            let data = serde_json::to_string(&a).unwrap_or_default();
            Ok(Event::default().id(a.seq.to_string()).event("activity").data(data))
        });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}
