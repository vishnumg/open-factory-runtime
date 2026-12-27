//! The ingress listener: webhook deliveries from outside (§5.6).
//!
//! It is a separate TCP listener, off unless `ingress_listen` is set, and it
//! serves only `POST /hooks/...` and ofrd's public OIDC documents under
//! `/oidc` (for cloud identity), so it can never reach the control API.
//! Deciding what a delivery does is ofr-core's; this only speaks HTTP.

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use ofr_core::ingress::MAX_BODY;
use ofr_core::{IngressRequest, Runtime, Source};

/// The router for the ingress listener.
pub fn router(rt: Runtime) -> Router {
    Router::new()
        .route("/hooks/{f}/webhooks/{name}", post(webhook))
        .route("/hooks/{f}/webhooks/{name}/{token}", post(webhook_with_token))
        .route("/hooks/{f}/forges/github", post(github))
        .route(ofr_core::SLACK_PATH, post(slack))
        .route(ofr_core::LINEAR_PATH, post(linear))
        .route("/oidc/.well-known/openid-configuration", get(oidc_discovery))
        .route("/oidc/jwks.json", get(oidc_jwks))
        // Bodies a little over the limit still reach core, which records the 413.
        .layer(DefaultBodyLimit::max(4 * MAX_BODY))
        .with_state(rt)
}

fn headers(h: &HeaderMap) -> Vec<(String, String)> {
    h.iter()
        .filter_map(|(k, v)| Some((k.as_str().to_ascii_lowercase(), v.to_str().ok()?.to_string())))
        .collect()
}

async fn receive(rt: &Runtime, req: IngressRequest) -> Response {
    let r = rt.receive(req).await;
    let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(r.body)).into_response()
}

async fn webhook(
    State(rt): State<Runtime>,
    Path((f, name)): Path<(String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    receive(
        &rt,
        IngressRequest {
            factory: f,
            source: Source::Webhook(name),
            path_token: None,
            headers: headers(&h),
            body: body.to_vec(),
        },
    )
    .await
}

async fn webhook_with_token(
    State(rt): State<Runtime>,
    Path((f, name, token)): Path<(String, String, String)>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    receive(
        &rt,
        IngressRequest {
            factory: f,
            source: Source::Webhook(name),
            path_token: Some(token),
            headers: headers(&h),
            body: body.to_vec(),
        },
    )
    .await
}

async fn github(State(rt): State<Runtime>, Path(f): Path<String>, h: HeaderMap, body: Bytes) -> Response {
    receive(
        &rt,
        IngressRequest {
            factory: f,
            source: Source::GitHub,
            path_token: None,
            headers: headers(&h),
            body: body.to_vec(),
        },
    )
    .await
}

/// The one Slack app every factory shares: core decides which factory an
/// event is for.
async fn slack(rt: State<Runtime>, h: HeaderMap, body: Bytes) -> Response {
    app(rt, Source::Slack, h, body).await
}

/// The one Linear app every factory shares.
async fn linear(rt: State<Runtime>, h: HeaderMap, body: Bytes) -> Response {
    app(rt, Source::Linear, h, body).await
}

async fn app(State(rt): State<Runtime>, source: Source, h: HeaderMap, body: Bytes) -> Response {
    receive(
        &rt,
        IngressRequest {
            factory: String::new(),
            source,
            path_token: None,
            headers: headers(&h),
            body: body.to_vec(),
        },
    )
    .await
}

async fn oidc_discovery(State(rt): State<Runtime>) -> Response {
    match rt.oidc_discovery() {
        Some(d) => Json(d).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn oidc_jwks(State(rt): State<Runtime>) -> Response {
    match rt.oidc_jwks() {
        Some(k) => Json(k).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
