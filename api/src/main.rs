mod catalog;
mod endpoint;
mod jobs;
mod markdown;
mod mcp;
mod payload;
mod reads;
mod schema;
mod sources;

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use jobs::Service;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, sync::Arc};

type App = Arc<Service>;
#[derive(Debug)]
struct Error(StatusCode);
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for Error {}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"status_code":self.0.as_u16(),"detail":self.0.canonical_reason()})),
        )
            .into_response()
    }
}
impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        Self(StatusCode::SERVICE_UNAVAILABLE)
    }
}
impl From<reqwest::Error> for Error {
    fn from(_: reqwest::Error) -> Self {
        Self(StatusCode::BAD_GATEWAY)
    }
}
fn bad() -> Error {
    Error(StatusCode::BAD_REQUEST)
}

#[derive(Deserialize)]
struct Scope {
    scope: Vec<String>,
}
async fn status(State(s): State<App>, Json(q): Json<Scope>) -> Result<Json<Vec<Value>>, Error> {
    Ok(Json(s.catalog.states(&q.scope).await?))
}
fn valid_sha256(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

async fn status_by_hash(
    State(api): State<App>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, Error> {
    if !valid_sha256(&hash) {
        return Err(bad());
    }
    let status = api.catalog.status_by_hash(&hash).await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"status":status.as_deref().unwrap_or("missing")})),
    ))
}
#[derive(Deserialize)]
struct Upload {
    sha256: String,
    source_ref: String,
}
async fn upload(
    State(api): State<App>,
    Path(id): Path<String>,
    Json(u): Json<Upload>,
) -> Result<Response, Error> {
    if !valid_sha256(&u.sha256) || id.trim().is_empty() || u.source_ref.trim().is_empty() {
        return Err(bad());
    }
    let (row, job) = api.catalog.bind(&id, &u.sha256).await?;
    if let Some(job) = job {
        tokio::spawn(api.index(u.sha256, job, u.source_ref));
    }
    let code = if row["status"] == "ready" {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((code, Json(row)).into_response())
}
async fn remove(State(api): State<App>, Path(id): Path<String>) -> Result<StatusCode, Error> {
    api.remove(&id).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--parse-markdown") {
        return payload::parse_stdio();
    }
    serve()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn serve() -> Result<()> {
    payload::parser_budget()?;
    let limit: usize = env::var("AK_MAX_CONCURRENT_FILES")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    ensure!(
        (1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit),
        "Invalid AK_MAX_CONCURRENT_FILES"
    );
    let api = Service::open(limit).await?;
    let router = Router::new()
        .route("/index/status", post(status))
        .route("/index/status/{sha256}", get(status_by_hash))
        .route("/materials/{id}/index", put(upload).delete(remove))
        .route("/chunks", post(reads::http_chunks))
        .route("/graph", post(reads::http_graph))
        .merge(schema::router())
        .merge(mcp::router(api.clone()))
        .with_state(api);
    let host = env::var("AK_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = env::var("AK_PORT")
        .unwrap_or_else(|_| "8765".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
    axum::serve(listener, router).await?;
    Ok(())
}
