mod catalog;
mod endpoint;
mod jobs;
mod markdown;
mod mcp;
mod payload;
mod reads;
mod schema;
mod sources;

use agent_knowledge::context::IndexContext;
use agent_knowledge::events;
use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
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
    Ok(Json(s.states(&q.scope).await?))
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
struct DiagnosticQuery {
    job: String,
    cursor: Option<String>,
}
async fn diagnostics(
    State(api): State<App>,
    Path(hash): Path<String>,
    Query(q): Query<DiagnosticQuery>,
) -> Result<impl IntoResponse, Error> {
    if !valid_sha256(&hash) {
        return Err(bad());
    }
    let report = api
        .catalog
        .diagnostics(&hash)
        .await?
        .ok_or(Error(StatusCode::NOT_FOUND))?;
    if report.job != q.job {
        return Err(bad());
    }
    let key = api.catalog.index_key(&hash, &q.job).await?;
    let page = api
        .graph
        .diagnostics(&key, &q.job, q.cursor.as_deref())
        .await
        .map_err(|error| {
            if error
                .downcast_ref::<reqwest::Error>()
                .and_then(reqwest::Error::status)
                == Some(StatusCode::BAD_REQUEST)
            {
                bad()
            } else {
                Error(StatusCode::BAD_GATEWAY)
            }
        })?
        .ok_or(Error(StatusCode::NOT_FOUND))?;
    if !api.catalog.current(&hash, &q.job).await? {
        return Err(bad());
    }
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(page)))
}
#[derive(Deserialize)]
struct Upload {
    sha256: String,
    source_ref: String,
    context: Option<String>,
}
async fn upload(
    State(api): State<App>,
    Path(id): Path<String>,
    Json(u): Json<Upload>,
) -> Result<Response, Error> {
    if !valid_sha256(&u.sha256) || id.trim().is_empty() || u.source_ref.trim().is_empty() {
        return Err(bad());
    }
    let context = match IndexContext::new(u.context) {
        Ok(context) => context,
        Err(_) => {
            events::emit(
                "agent-knowledge",
                "warn",
                "index.rejected",
                json!({"binding_id":id,"stage":"admission","field":"context","reason":"context_limit","limit_bytes":agent_knowledge::context::MAX_BYTES}),
            );
            return Ok((StatusCode::BAD_REQUEST, Json(json!({"status_code":400,"detail":"context exceeds 16384 UTF-8 bytes","field":"context","limit_bytes":agent_knowledge::context::MAX_BYTES}))).into_response());
        }
    };
    let key = context.index_key(&u.sha256);
    let (row, job) = api
        .catalog
        .bind(&id, &u.sha256, &context)
        .await
        .inspect_err(|error| {
            events::emit(
                "agent-knowledge",
                "warn",
                if error.0 == StatusCode::CONFLICT {
                    "index.conflicted"
                } else {
                    "index.admission_failed"
                },
                json!({"binding_id":id,"index_key":key,"http_status":error.0.as_u16()}),
            );
        })?;
    events::emit(
        "agent-knowledge",
        "info",
        if job.is_some() {
            "index.accepted"
        } else {
            "index.reused"
        },
        json!({"binding_id":id,"source_sha256":u.sha256,"index_key":key,"job_id":row["diagnostics"]["job"],"contextual":context.text().is_some(),"status":row["status"]}),
    );
    if let Some(job) = job {
        tokio::spawn(api.index(
            context.index_key(&u.sha256),
            job,
            u.source_ref,
            u.sha256,
            context,
        ));
    }
    let code = if row["status"] == "ready" || row["status"] == "partial" {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((code, Json(row)).into_response())
}
async fn remove(State(api): State<App>, Path(id): Path<String>) -> Result<StatusCode, Error> {
    api.remove(&id).await?;
    events::emit(
        "agent-knowledge",
        "info",
        "index.unbound",
        json!({"binding_id":id}),
    );
    Ok(StatusCode::NO_CONTENT)
}

fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("--parse-markdown") {
        if let Err(error) = payload::parse_stdio() {
            std::process::exit(
                if error.downcast_ref::<agent_knowledge::diagnostics::Reason>()
                    == Some(&agent_knowledge::diagnostics::Reason::DocumentLimit)
                {
                    42
                } else {
                    43
                },
            );
        }
        return Ok(());
    }
    serve()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn serve() -> Result<()> {
    payload::parser_budget()?;
    let api = Service::open(agent_knowledge::file_concurrency()?).await?;
    let router = Router::new()
        .route("/index/status", post(status))
        .route("/index/status/{sha256}", get(status_by_hash))
        .route("/index/diagnostics/{sha256}", get(diagnostics))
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
    events::emit(
        "agent-knowledge",
        "info",
        "service.started",
        json!({"port":port}),
    );
    axum::serve(listener, router).await?;
    Ok(())
}
