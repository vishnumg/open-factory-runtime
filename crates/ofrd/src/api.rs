//! The `/v1` API: HTTP and JSON, activity as server-sent events.

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use futures::{Stream, StreamExt};
use ofr_core::{ActivityFilter, Runtime, RuntimeError, ScoreFilter, TaskFilter};
use ofr_types::{
    API_VERSION, AddEntry, AddFactory, Answer, AnswerMissed, ChangeEntry, ChangeList, ChangePlan, ChangeSettings,
    CheckStart, DeliveredFile, ErrorBody, FactoryChanges, FactorySettingsView, FireAutomation, FolderEntry,
    FolderListing, MissedAnswered, MissedStart, PauseAutomation, PlanId, QuestionView, SecretScope, SecretStatus,
    SecretView, SetSecret, StartCheck, SubmitTask, SystemView, TaskListSummary, TaskListView, ValidateFactory,
    Validation, VersionView,
};
use serde::Deserialize;
use subtle::ConstantTimeEq;
use tower_http::cors::{AllowOrigin, CorsLayer};

/// The header that makes a submission safe to send again.
const IDEMPOTENCY_KEY: &str = "idempotency-key";

/// The router for the control socket. `system` says how ofrd is reached
/// from outside; its ingress URL completes automations' URLs.
pub fn router(rt: Runtime, system: SystemView) -> Router {
    let automations_url = system.ingress_url.clone();
    let paused_url = automations_url.clone();
    Router::new()
        .route("/v1/version", get(version))
        .route("/v1/system", get(move || std::future::ready(Json(system.clone()))))
        .route("/v1/factories", get(factories).post(add_factory))
        .route("/v1/factories/{f}", get(factory).delete(remove_factory))
        .route("/v1/factories/{f}/files", get(factory_files))
        .route("/v1/factories/{f}/files/{*path}", get(factory_file))
        .route(
            "/v1/factories/{f}/changes",
            post(change_factory).layer(DefaultBodyLimit::max(16 * 1024 * 1024)),
        )
        .route("/v1/factories/{f}/secrets", get(factory_secrets))
        .route("/v1/factories/{f}/config", get(factory_config))
        .route("/v1/factories/{f}/identity", get(factory_identity))
        .route("/v1/factories/{f}/tasks", post(submit))
        .route("/v1/factories/{f}/check", post(check_start))
        .route(
            "/v1/factories/{f}/automations",
            get(move |state, path| automations(state, path, automations_url.clone())),
        )
        .route("/v1/factories/{f}/automations/{a}/fire", post(fire))
        .route(
            "/v1/factories/{f}/automations/{a}/paused",
            put(move |state, path, body| pause(state, path, body, paused_url.clone())),
        )
        .route("/v1/lists", get(lists))
        .route("/v1/lists/{owner}/{name}", get(list).patch(change_list))
        .route("/v1/lists/{owner}/{name}/entries", post(add_entry))
        .route("/v1/lists/{owner}/{name}/entries/{number}", patch(change_entry))
        .route("/v1/lists/{owner}/{name}/plans/{plan}", patch(change_plan))
        .route("/v1/missed", get(missed))
        .route("/v1/missed/{id}", post(answer_missed))
        .route("/v1/factories/{f}/deliveries", get(deliveries))
        .route("/v1/factories/{f}/scores", get(factory_scores))
        .route("/v1/factories/{f}/benchmarks/{suite}/runs", post(start_benchmark))
        .route("/v1/benchmark-runs", get(benchmark_runs))
        .route("/v1/benchmark-runs/{id}", get(benchmark_run))
        .route("/v1/benchmark-runs/{id}/cancel", post(cancel_benchmark))
        .route(
            "/v1/factories/{f}/settings",
            get(factory_settings).patch(change_settings),
        )
        .route("/v1/secrets", get(secrets))
        .route("/v1/secrets/{name}", put(set_secret).delete(remove_secret))
        .route("/v1/factories/{f}/update", post(update_factory))
        .route("/v1/validate", post(validate))
        .route("/v1/tries", post(try_factory))
        .route("/v1/folders", get(folders))
        .route("/v1/sandboxes", get(sandboxes))
        .route("/v1/slack", get(slack))
        .route("/v1/linear", get(linear))
        .route("/v1/tasks", get(tasks))
        .route("/v1/tasks/{id}", get(task).delete(cancel))
        .route("/v1/tasks/{id}/questions/{question}", post(answer_question))
        .route("/v1/tasks/{id}/gates/{stage}/{gate}", post(answer_gate))
        .route("/v1/tasks/{id}/stages/{stage}/decision", post(answer_decision))
        .route("/v1/tasks/{id}/messages", post(send_message))
        .route("/v1/tasks/{id}/end", post(end_task))
        .route("/v1/tasks/{id}/deliverables/{d}", get(deliverable))
        .route("/v1/factories/{f}/rounds", get(rounds))
        .route("/v1/rounds/{id}", get(round))
        .route("/v1/tasks/{id}/pull-requests", get(sealed_pull_requests))
        .route("/v1/tasks/{id}/scores", get(task_scores).post(score_task))
        .route("/v1/activity", get(activity))
        .with_state(rt)
}

/// The router for the TCP listener: the same API behind a bearer token, with
/// CORS for the listed browser origins. Preflight requests carry no token, so
/// CORS sits outside the token check.
pub fn tcp_router(api: Router, token: String, cors_origins: &[String]) -> anyhow::Result<Router> {
    let token: Arc<[u8]> = Arc::from(token.into_bytes());
    let app = api.layer(axum::middleware::from_fn(move |req: Request, next: Next| {
        let token = token.clone();
        async move {
            let given = req
                .headers()
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::as_bytes)
                .unwrap_or_default();
            if bool::from(given.ct_eq(&token)) {
                next.run(req).await
            } else {
                let body = ErrorBody {
                    error: "a valid bearer token is required".into(),
                    diagnostics: vec![],
                };
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::WWW_AUTHENTICATE, "Bearer")],
                    Json(body),
                )
                    .into_response()
            }
        }
    }));
    if cors_origins.is_empty() {
        return Ok(app);
    }
    let origins = cors_origins
        .iter()
        .map(|o| HeaderValue::from_str(o))
        .collect::<Result<Vec<_>, _>>()?;
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::PATCH, Method::DELETE])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            HeaderName::from_static("last-event-id"),
            HeaderName::from_static(IDEMPOTENCY_KEY),
        ])
        .max_age(std::time::Duration::from_secs(600));
    Ok(app.layer(cors))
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
        spec_version: ofr_ofs::SpecVersion::ALL.map(|v| v.name()).join(", "),
    })
}

async fn factories(State(rt): State<Runtime>) -> Json<Vec<ofr_types::FactoryView>> {
    Json(rt.factories())
}

async fn add_factory(State(rt): State<Runtime>, Json(body): Json<AddFactory>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(match (body.github, &body.init) {
        (Some(place), None) if body.path.is_empty() => rt.add_github_factory(place).await?,
        (None, _) if body.path.is_empty() => {
            return Err(RuntimeError::Invalid("give the factory's `path`, or its place on `github`".into()).into());
        }
        (None, Some(init)) => rt.new_factory(&body.path, &init.name).await?,
        (None, None) => rt.add_factory(&body.path).await?,
        _ => return Err(RuntimeError::Invalid("`github` goes without `path` and `init`".into()).into()),
    }))
}

async fn update_factory(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.update_factory(&f).await?))
}

async fn validate(State(rt): State<Runtime>, Json(body): Json<ValidateFactory>) -> ApiResult<Validation> {
    Ok(Json(rt.validate(&body.path).await?))
}

async fn try_factory(
    State(rt): State<Runtime>,
    Json(body): Json<ofr_types::TryFactory>,
) -> Result<(StatusCode, Json<ofr_types::TaskView>), ApiError> {
    Ok((StatusCode::CREATED, Json(rt.try_factory(body).await?)))
}

#[derive(Deserialize)]
struct FolderQuery {
    path: Option<String>,
}

/// List the folders of one directory on this machine. Read-only, names only:
/// a client that holds the token can already add a factory from any path.
async fn folders(Query(q): Query<FolderQuery>) -> ApiResult<FolderListing> {
    let path = q.path.filter(|p| !p.trim().is_empty());
    let listing = tokio::task::spawn_blocking(move || list_folders(path.as_deref()))
        .await
        .map_err(|e| RuntimeError::Internal(e.into()))??;
    Ok(Json(listing))
}

fn list_folders(path: Option<&str>) -> Result<FolderListing, RuntimeError> {
    let dir = match path {
        Some(p) => std::path::PathBuf::from(p),
        None => std::env::var_os("HOME").map(Into::into).unwrap_or_else(|| "/".into()),
    };
    if !dir.is_absolute() {
        return Err(RuntimeError::Invalid(format!(
            "{}: the path must be absolute",
            dir.display()
        )));
    }
    let dir = std::fs::canonicalize(&dir).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => RuntimeError::NotFound(format!("{} does not exist", dir.display())),
        _ => RuntimeError::Invalid(format!("{}: {e}", dir.display())),
    })?;
    let entries = std::fs::read_dir(&dir).map_err(|e| RuntimeError::Invalid(format!("{}: {e}", dir.display())))?;
    let mut folders: Vec<FolderEntry> = entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .map(|e| {
            let p = e.path();
            FolderEntry {
                name: e.file_name().to_string_lossy().into_owned(),
                factory: p.join("factory.yaml").is_file(),
                path: p.to_string_lossy().into_owned(),
            }
        })
        .collect();
    folders.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(FolderListing {
        parent: dir.parent().map(|p| p.to_string_lossy().into_owned()),
        factory: dir.join("factory.yaml").is_file(),
        path: dir.to_string_lossy().into_owned(),
        folders,
    })
}

async fn factory(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.factory(&f)?))
}

async fn remove_factory(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.remove_factory(&f).await?))
}

async fn factory_files(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<Vec<ofr_types::FactoryFileView>> {
    Ok(Json(rt.factory_files(&f)?))
}

async fn factory_file(
    State(rt): State<Runtime>,
    Path((f, path)): Path<(String, String)>,
) -> ApiResult<ofr_types::FactoryFileContent> {
    Ok(Json(rt.factory_file(&f, &path)?))
}

async fn change_factory(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Json(body): Json<FactoryChanges>,
) -> ApiResult<ofr_types::FactoryView> {
    Ok(Json(rt.change_factory(&f, body).await?))
}

#[derive(Deserialize)]
struct SecretsQuery {
    project: Option<String>,
}

async fn factory_secrets(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Query(q): Query<SecretsQuery>,
) -> ApiResult<Vec<SecretStatus>> {
    Ok(Json(rt.factory_secrets(&f, q.project.as_deref()).await?))
}

/// An agent wrote the file, so a browser is told to save it, and not to run
/// what is in it as part of this site.
fn file_headers(info: &DeliveredFile) -> [(HeaderName, String); 5] {
    let name: String = info
        .name
        .bytes()
        .map(|b| match b {
            b if b.is_ascii_alphanumeric() || b"-._~".contains(&b) => (b as char).to_string(),
            b => format!("%{b:02X}"),
        })
        .collect();
    [
        (header::CONTENT_TYPE, info.media_type.clone()),
        (header::CONTENT_LENGTH, info.size_bytes.to_string()),
        (
            header::CONTENT_DISPOSITION,
            format!("attachment; filename*=UTF-8''{name}"),
        ),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".into()),
        (header::CONTENT_SECURITY_POLICY, "sandbox".into()),
    ]
}

async fn deliverable(
    State(rt): State<Runtime>,
    Path((task, id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let (d, path) = rt.deliverable(&task, &id)?;
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|e| RuntimeError::Internal(anyhow::anyhow!("reading {}: {e}", path.display())))?;
    let headers = file_headers(&d.file.unwrap_or_default());
    let body = axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(file));
    Ok((headers, body).into_response())
}

async fn factory_settings(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<FactorySettingsView> {
    Ok(Json(rt.factory_settings(&f)?))
}

async fn change_settings(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Json(body): Json<ChangeSettings>,
) -> ApiResult<FactorySettingsView> {
    Ok(Json(rt.change_settings(&f, body)?))
}

async fn secrets(State(rt): State<Runtime>) -> ApiResult<Vec<SecretView>> {
    Ok(Json(rt.secrets()?))
}

async fn set_secret(
    State(rt): State<Runtime>,
    Path(name): Path<String>,
    Query(scope): Query<SecretScope>,
    Json(body): Json<SetSecret>,
) -> ApiResult<SecretView> {
    Ok(Json(rt.set_secret(&name, scope, body)?))
}

async fn remove_secret(
    State(rt): State<Runtime>,
    Path(name): Path<String>,
    Query(scope): Query<SecretScope>,
) -> ApiResult<SecretView> {
    Ok(Json(rt.remove_secret(&name, scope)?))
}

async fn factory_identity(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::IdentityView> {
    Ok(Json(rt.factory_identity(&f)?))
}

async fn factory_config(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<ofr_types::FactoryConfig> {
    Ok(Json(rt.factory_config(&f)?))
}

async fn submit(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SubmitTask>,
) -> Result<(StatusCode, Json<ofr_types::TaskView>), ApiError> {
    let key = headers
        .get(IDEMPOTENCY_KEY)
        .map(|v| v.to_str())
        .transpose()
        .map_err(|_| RuntimeError::Invalid("the Idempotency-Key is not plain text".into()))?;
    Ok((StatusCode::CREATED, Json(rt.submit_newest(&f, body, key).await?)))
}

async fn check_start(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Json(body): Json<CheckStart>,
) -> ApiResult<StartCheck> {
    Ok(Json(rt.check_start(&f, &body).await?))
}

async fn automations(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    base: Option<String>,
) -> ApiResult<Vec<ofr_types::AutomationView>> {
    let mut list = rt.automations(&f)?;
    with_urls(&mut list, base.as_deref());
    Ok(Json(list))
}

fn with_urls(list: &mut [ofr_types::AutomationView], base: Option<&str>) {
    let Some(base) = base else { return };
    for t in list.iter_mut().flat_map(|a| a.triggers.iter_mut()) {
        t.url = t.path.as_ref().map(|p| format!("{}{p}", base.trim_end_matches('/')));
    }
}

async fn pause(
    State(rt): State<Runtime>,
    Path((f, a)): Path<(String, String)>,
    Json(body): Json<PauseAutomation>,
    base: Option<String>,
) -> ApiResult<ofr_types::AutomationView> {
    let mut view = rt.pause_automation(&f, &a, body.paused)?;
    with_urls(std::slice::from_mut(&mut view), base.as_deref());
    Ok(Json(view))
}

async fn rounds(State(rt): State<Runtime>, Path(f): Path<String>) -> ApiResult<Vec<ofr_types::RoundView>> {
    Ok(Json(rt.rounds(&f)?))
}

async fn round(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::RoundView> {
    Ok(Json(rt.round(&id)?))
}

async fn sealed_pull_requests(
    State(rt): State<Runtime>,
    Path(id): Path<String>,
) -> ApiResult<Vec<ofr_types::SealedPullRequest>> {
    Ok(Json(rt.sealed_pull_requests(&id)?))
}

async fn lists(State(rt): State<Runtime>) -> ApiResult<Vec<TaskListSummary>> {
    Ok(Json(rt.lists()?))
}

async fn list(State(rt): State<Runtime>, Path((owner, name)): Path<(String, String)>) -> ApiResult<TaskListView> {
    Ok(Json(rt.list(&format!("{owner}/{name}"))?))
}

async fn change_list(
    State(rt): State<Runtime>,
    Path((owner, name)): Path<(String, String)>,
    Json(body): Json<ChangeList>,
) -> ApiResult<TaskListView> {
    Ok(Json(rt.change_list(&format!("{owner}/{name}"), body)?))
}

async fn add_entry(
    State(rt): State<Runtime>,
    Path((owner, name)): Path<(String, String)>,
    Json(body): Json<AddEntry>,
) -> Result<(StatusCode, Json<TaskListView>), ApiError> {
    let list = rt.add_entry(&format!("{owner}/{name}"), body)?;
    Ok((StatusCode::CREATED, Json(list)))
}

async fn change_entry(
    State(rt): State<Runtime>,
    Path((owner, name, number)): Path<(String, String, u32)>,
    Json(body): Json<ChangeEntry>,
) -> ApiResult<TaskListView> {
    Ok(Json(rt.change_entry(&format!("{owner}/{name}"), number, body)?))
}

async fn change_plan(
    State(rt): State<Runtime>,
    Path((owner, name, plan)): Path<(String, String, PlanId)>,
    Json(body): Json<ChangePlan>,
) -> ApiResult<TaskListView> {
    Ok(Json(rt.change_plan(&format!("{owner}/{name}"), plan, body)?))
}

async fn missed(State(rt): State<Runtime>) -> Json<Vec<MissedStart>> {
    Json(rt.missed())
}

async fn answer_missed(
    State(rt): State<Runtime>,
    Path(id): Path<String>,
    Json(body): Json<AnswerMissed>,
) -> ApiResult<MissedAnswered> {
    Ok(Json(rt.answer_missed(&id, body).await?))
}

async fn fire(
    State(rt): State<Runtime>,
    Path((f, a)): Path<(String, String)>,
    Json(body): Json<FireAutomation>,
) -> Result<(StatusCode, Json<ofr_types::TaskView>), ApiError> {
    Ok((StatusCode::CREATED, Json(rt.fire(&f, &a, body).await?)))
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
    /// `owner/name` or `forge:owner/name`.
    repo: Option<String>,
    /// The tries of factories that are not added, in place of tasks.
    #[serde(default)]
    tries: bool,
}

async fn sandboxes(State(rt): State<Runtime>) -> ApiResult<Vec<ofr_types::SandboxView>> {
    Ok(Json(rt.sandboxes().await?))
}

/// The Slack app every factory shares.
async fn slack(State(rt): State<Runtime>) -> Json<ofr_types::SlackView> {
    Json(rt.slack().await)
}

/// The Linear app every factory shares.
async fn linear(State(rt): State<Runtime>) -> Json<ofr_types::LinearView> {
    Json(rt.linear().await)
}

async fn tasks(
    State(rt): State<Runtime>,
    Query(q): Query<TasksQuery>,
    Query(all): Query<Vec<(String, String)>>,
) -> ApiResult<Vec<ofr_types::TaskView>> {
    // `label` may be given more than once: `name=value`, or `name` for any value.
    let labels = all
        .into_iter()
        .filter(|(k, _)| k == "label")
        .map(|(_, l)| match l.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (l, None),
        })
        .collect();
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
        labels,
        repo: q.repo.map(|r| r.parse()).transpose().map_err(RuntimeError::Invalid)?,
        tries: q.tries,
    };
    Ok(Json(rt.tasks(&filter)?))
}

async fn task(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.task(&id)?))
}

async fn cancel(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.cancel(&id)?))
}

async fn answer_question(
    State(rt): State<Runtime>,
    Path((id, question)): Path<(String, String)>,
    Json(body): Json<Answer>,
) -> ApiResult<QuestionView> {
    Ok(Json(rt.answer_question(&id, &question, body)?))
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

async fn send_message(
    State(rt): State<Runtime>,
    Path(id): Path<String>,
    Json(body): Json<ofr_types::SendMessage>,
) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.message(&id, body)?))
}

async fn end_task(
    State(rt): State<Runtime>,
    Path(id): Path<String>,
    body: Option<Json<ofr_types::EndTask>>,
) -> ApiResult<ofr_types::TaskView> {
    Ok(Json(rt.end(&id, body.map(|b| b.0).unwrap_or_default())?))
}

async fn task_scores(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<Vec<ofr_types::ScoreView>> {
    Ok(Json(rt.task_scores(&id)?))
}

async fn score_task(
    State(rt): State<Runtime>,
    Path(id): Path<String>,
    body: Option<Json<ofr_types::ScoreRequest>>,
) -> ApiResult<Vec<ofr_types::ScoreView>> {
    Ok(Json(rt.score(&id, body.map(|b| b.0).unwrap_or_default())?))
}

async fn start_benchmark(
    State(rt): State<Runtime>,
    Path((f, suite)): Path<(String, String)>,
    body: Option<Json<ofr_types::StartBenchmark>>,
) -> ApiResult<ofr_types::BenchmarkRunView> {
    Ok(Json(rt.start_benchmark(
        &f,
        &suite,
        body.map(|b| b.0).unwrap_or_default(),
    )?))
}

#[derive(Debug, Deserialize)]
struct BenchmarkRunsQuery {
    factory: Option<String>,
    limit: Option<usize>,
}

async fn benchmark_runs(
    State(rt): State<Runtime>,
    Query(q): Query<BenchmarkRunsQuery>,
) -> ApiResult<Vec<ofr_types::BenchmarkRunView>> {
    Ok(Json(rt.benchmark_runs(
        q.factory.as_deref(),
        q.limit.unwrap_or(50).clamp(1, 500),
    )?))
}

async fn benchmark_run(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::BenchmarkRunView> {
    Ok(Json(rt.benchmark_run(&id)?))
}

async fn cancel_benchmark(State(rt): State<Runtime>, Path(id): Path<String>) -> ApiResult<ofr_types::BenchmarkRunView> {
    Ok(Json(rt.cancel_benchmark(&id)?))
}

#[derive(Debug, Deserialize)]
struct ScoresQuery {
    scorer: Option<String>,
    /// Only finished scores below the scorer's passing score.
    #[serde(default)]
    failing: bool,
    limit: Option<usize>,
}

async fn factory_scores(
    State(rt): State<Runtime>,
    Path(f): Path<String>,
    Query(q): Query<ScoresQuery>,
) -> ApiResult<Vec<ofr_types::ScoreView>> {
    let filter = ScoreFilter {
        factory: Some(f),
        scorer: q.scorer,
        failing: q.failing,
        limit: q.limit.unwrap_or(50).clamp(1, 500),
        ..ScoreFilter::default()
    };
    Ok(Json(rt.scores(&filter)?))
}

#[derive(Debug, Deserialize)]
struct ActivityQuery {
    factory: Option<String>,
    task: Option<String>,
    /// Resume after this sequence number; `Last-Event-ID` does the same.
    after: Option<u64>,
    /// Comma-separated kinds, such as `run_state,gate_opened`.
    kinds: Option<String>,
}

async fn activity(
    State(rt): State<Runtime>,
    headers: HeaderMap,
    Query(q): Query<ActivityQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let task = q.task.as_deref().map(|t| rt.resolve_task(t)).transpose()?;
    let kinds: Vec<String> = q.kinds.iter().flat_map(|k| k.split(',')).map(String::from).collect();
    for kind in &kinds {
        ofr_types::ActivityKind::check_name(kind).map_err(RuntimeError::Invalid)?;
    }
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
                kinds,
            },
            after,
        )
        .map(|a| {
            let data = serde_json::to_string(&a).unwrap_or_default();
            Ok(Event::default().id(a.seq.to_string()).event("activity").data(data))
        });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use tower::ServiceExt;

    use super::*;

    fn app(origins: &[&str]) -> Router {
        let origins: Vec<String> = origins.iter().map(|o| o.to_string()).collect();
        let api = Router::new().route("/v1/version", get(|| async { "ok" }));
        tcp_router(api, "s3cret-token".into(), &origins).unwrap()
    }

    async fn call(app: Router, req: axum::http::Request<Body>) -> Response {
        app.oneshot(req).await.unwrap()
    }

    fn get_version(auth: Option<&str>, origin: Option<&str>) -> axum::http::Request<Body> {
        let mut req = axum::http::Request::get("/v1/version");
        if let Some(a) = auth {
            req = req.header(header::AUTHORIZATION, a);
        }
        if let Some(o) = origin {
            req = req.header(header::ORIGIN, o);
        }
        req.body(Body::empty()).unwrap()
    }

    #[test]
    fn folders_lists_only_folders_and_marks_factories() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::create_dir_all(root.join("b-support")).unwrap();
        std::fs::write(root.join("b-support/factory.yaml"), "name: support\n").unwrap();
        std::fs::create_dir_all(root.join("a-empty")).unwrap();
        std::fs::write(root.join("notes.txt"), "").unwrap();

        let l = list_folders(Some(root.to_str().unwrap())).unwrap();
        assert_eq!(l.path, root.to_string_lossy());
        assert_eq!(l.parent.as_deref(), root.parent().map(|p| p.to_str().unwrap()));
        assert!(!l.factory);
        let names: Vec<_> = l.folders.iter().map(|f| (f.name.as_str(), f.factory)).collect();
        assert_eq!(names, [("a-empty", false), ("b-support", true)]);

        let inside = list_folders(Some(&l.folders[1].path)).unwrap();
        assert!(inside.factory);
        assert!(inside.folders.is_empty());

        assert!(matches!(
            list_folders(Some("relative/path")),
            Err(RuntimeError::Invalid(_))
        ));
        let gone = root.join("missing");
        assert!(matches!(
            list_folders(Some(gone.to_str().unwrap())),
            Err(RuntimeError::NotFound(_))
        ));
        assert!(matches!(
            list_folders(Some(root.join("notes.txt").to_str().unwrap())),
            Err(RuntimeError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn tcp_requests_need_the_bearer_token() {
        let ok = call(app(&[]), get_version(Some("Bearer s3cret-token"), None)).await;
        assert_eq!(ok.status(), StatusCode::OK);
        for auth in [
            None,
            Some("Bearer wrong"),
            Some("s3cret-token"),
            Some("Bearer s3cret-token "),
        ] {
            let resp = call(app(&[]), get_version(auth, None)).await;
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{auth:?}");
            assert_eq!(resp.headers()[header::WWW_AUTHENTICATE], "Bearer");
        }
    }

    #[tokio::test]
    async fn cors_answers_only_listed_origins() {
        let preflight = |origin: &str| {
            axum::http::Request::options("/v1/version")
                .header(header::ORIGIN, origin)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "authorization")
                .body(Body::empty())
                .unwrap()
        };
        let app = || app(&["http://localhost:5173"]);
        // A preflight carries no token, and still gets its answer.
        let resp = call(app(), preflight("http://localhost:5173")).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "http://localhost:5173"
        );
        let allowed = resp.headers()[header::ACCESS_CONTROL_ALLOW_HEADERS].to_str().unwrap();
        assert!(allowed.contains("authorization"), "{allowed}");

        let resp = call(app(), preflight("https://evil.example")).await;
        assert!(resp.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        let resp = call(
            app(),
            get_version(Some("Bearer s3cret-token"), Some("http://localhost:5173")),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "http://localhost:5173"
        );

        // Without listed origins, no CORS headers at all.
        let resp = call(
            self::app(&[]),
            get_version(Some("Bearer s3cret-token"), Some("http://localhost:5173")),
        )
        .await;
        assert!(resp.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
    }
}
