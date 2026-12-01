use agent_knowledge::context::IndexContext;
use agent_knowledge::events;
use std::time::Instant;
mod input;
mod model;
mod store;
use agent_knowledge::DigestLocks;
use agent_knowledge::diagnostics::{
    DiagnosticPage, GraphReport, IndexState, Reason, SkippedWindow,
};
use anyhow::Result;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use futures_util::StreamExt;
use model::{Model, Outcome, Window};
use serde::Deserialize;
use std::{
    collections::HashMap,
    env,
    io::{BufWriter, Write},
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;
use tokio::{sync::Semaphore, task::JoinSet};

#[derive(Debug)]
enum Error {
    Input,
    Missing,
    Large,
    Failure(Reason),
    Storage,
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Input => StatusCode::BAD_REQUEST,
            Self::Missing => StatusCode::NOT_FOUND,
            Self::Large => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Failure(Reason::Interrupted) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Failure(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Self::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, Json(serde_json::json!({"reason":self.reason()}))).into_response()
    }
}
impl Error {
    fn reason(&self) -> Reason {
        match self {
            Self::Input | Self::Missing => Reason::Input,
            Self::Large => Reason::DocumentLimit,
            Self::Storage => Reason::Storage,
            Self::Failure(reason) => *reason,
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Storage
    }
}
impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        Self::Storage
    }
}

struct Graph {
    db: sqlx::AnyPool,
    model: Arc<Model>,
    bpe: tiktoken_rs::CoreBPE,
    slots: Semaphore,
    payload_limit: usize,
    writers: DigestLocks,
    progress: Mutex<HashMap<String, GraphReport>>,
}
type App = Arc<Graph>;
struct ProgressGuard<'a> {
    graph: &'a Graph,
    hash: &'a str,
}
impl Drop for ProgressGuard<'_> {
    fn drop(&mut self) {
        self.graph.progress.lock().unwrap().remove(self.hash);
    }
}
async fn stage(
    g: &Graph,
    hash: &str,
    jobs: &mut JoinSet<Outcome>,
    out: &mut impl Write,
    skipped: &mut impl Write,
    report: &mut GraphReport,
) -> Result<(), Error> {
    let outcome = jobs
        .join_next()
        .await
        .expect("pending extraction")
        .map_err(|_| Error::Failure(Reason::Interrupted))?;
    match outcome.facts {
        Ok(facts) => {
            *report.result.windows.completed.as_mut().unwrap() += 1;
            if facts.is_empty() {
                *report.result.windows.empty.as_mut().unwrap() += 1;
            }
            for fact in facts {
                serde_json::to_writer(&mut *out, &fact).map_err(|_| Error::Storage)?;
                out.write_all(b"\n")?;
            }
        }
        Err(Reason::ModelConfiguration) => return Err(Error::Failure(Reason::ModelConfiguration)),
        Err(reason) => {
            *report.result.windows.skipped.as_mut().unwrap() += 1;
            events::emit(
                "knowledge-graph",
                "warn",
                "graph.window_skipped",
                serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"extraction","first":outcome.first,"last":outcome.last,"attempts":outcome.attempts,"reason":reason}),
            );
            let row = SkippedWindow {
                first: outcome.first,
                last: outcome.last,
                reason,
                attempts: outcome.attempts,
            };
            serde_json::to_writer(&mut *skipped, &row).map_err(|_| Error::Storage)?;
            skipped.write_all(b"\n")?;
        }
    }
    g.progress
        .lock()
        .unwrap()
        .insert(hash.into(), report.clone());
    Ok(())
}

async fn extract_file(
    g: &Graph,
    hash: &str,
    body: Body,
    report: &mut GraphReport,
    context: &IndexContext,
    out: &mut impl Write,
    skipped: &mut impl Write,
) -> Result<(), Error> {
    let mut jobs = JoinSet::new();
    let mut pos = 0;
    let mut total = 0;
    let mut window = Window::default();
    let job_id = report.job.clone();
    let enqueue = |jobs: &mut JoinSet<_>, w| {
        let model = g.model.clone();
        let context = context.clone();
        let job_id = job_id.clone();
        let storage_key = hash.to_owned();
        jobs.spawn(async move { model.extract(w, &context, &job_id, &storage_key).await });
    };
    let mut frames = body.into_data_stream();
    let mut decoder = input::Fragments::default();
    let mut size = 0usize;
    while let Some(frame) = frames.next().await {
        let frame = frame.map_err(|_| {
            events::emit("knowledge-graph", "error", "graph.input_failed", serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"receive","reason":"body","received_bytes":size,"fragments":pos}));
            Error::Input
        })?;
        size = size.checked_add(frame.len()).ok_or(Error::Large)?;
        if size > g.payload_limit {
            return Err(Error::Large);
        }
        let mut bytes = frame.iter();
        while let Some(f) = decoder.next(&mut bytes).inspect_err(|error| {
            events::emit("knowledge-graph", "error", "graph.input_failed", serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"decode","reason":error.reason(),"received_bytes":size,"fragments":pos}));
    })? {
            if let Some(w) = window.add(pos, f, &g.bpe) {
                if jobs.len() == 8 {
                    stage(g, hash, &mut jobs, out, skipped, report).await?;
                }
                enqueue(&mut jobs, w);
                total += 1;
            }
            pos += 1;
        }
    }
    decoder.finish().inspect_err(|error| {
        events::emit("knowledge-graph", "error", "graph.input_failed", serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"eof","reason":error.reason(),"received_bytes":size,"fragments":pos}));
    })?;
    if let Some(w) = window.finish() {
        if jobs.len() == 8 {
            stage(g, hash, &mut jobs, out, skipped, report).await?;
        }
        enqueue(&mut jobs, w);
        total += 1;
    }
    report.result.windows.total = Some(total);
    g.progress
        .lock()
        .unwrap()
        .insert(hash.into(), report.clone());
    while !jobs.is_empty() {
        stage(g, hash, &mut jobs, out, skipped, report).await?;
    }
    Ok(())
}

fn index_job(headers: &HeaderMap) -> Result<String, Error> {
    headers
        .get("X-Index-Job")
        .and_then(|v| v.to_str().ok())
        .filter(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
        .ok_or(Error::Input)
}

async fn replace(
    State(g): State<App>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Error> {
    let job = index_job(&headers)?;
    let context = IndexContext::decode(
        headers
            .get(agent_knowledge::context::HEADER)
            .map(|h| h.as_bytes()),
    )
    .map_err(|_| Error::Input)?;
    let queued = Instant::now();
    let _writer = g.writers.for_digest(&hash).lock_owned().await;
    let _slot = g.slots.acquire().await.expect("open semaphore");
    if let Some(report) = store::report(&g.db, &hash, &job).await? {
        if report.context_hash != context.hash() {
            return Err(Error::Input);
        }
        events::emit(
            "knowledge-graph",
            "info",
            "graph.reused",
            serde_json::json!({"storage_key":hash,"job_id":job,"state":report.result.state}),
        );
        return Ok(report_response(report));
    }
    events::emit(
        "knowledge-graph",
        "info",
        "graph.started",
        serde_json::json!({"storage_key":hash,"job_id":job,"queue_ms":queued.elapsed().as_millis(),"contextual":context.text().is_some()}),
    );
    let mut report = GraphReport::started(job);
    report.context_hash = context.hash();
    g.progress
        .lock()
        .unwrap()
        .insert(hash.clone(), report.clone());
    let _cleanup = ProgressGuard {
        graph: &g,
        hash: &hash,
    };
    publish_file(&g, &hash, body, report, &context).await
}
fn staging<T>(
    result: std::io::Result<T>,
    hash: &str,
    job: &str,
    operation: &str,
) -> Result<T, Error> {
    result.map_err(|error| {
        events::emit("knowledge-graph", "error", "graph.storage_failed", serde_json::json!({"storage_key":hash,"job_id":job,"stage":"staging","reason":"storage","operation":operation,"error_kind":format!("{:?}",error.kind())}));
        Error::Storage
    })
}

async fn publish_file(
    g: &Graph,
    hash: &str,
    body: Body,
    mut report: GraphReport,
    context: &IndexContext,
) -> Result<Response, Error> {
    let started = Instant::now();
    let facts_file = staging(
        tempfile::NamedTempFile::new(),
        hash,
        &report.job,
        "create_facts",
    )?;
    let skips_file = staging(
        tempfile::NamedTempFile::new(),
        hash,
        &report.job,
        "create_skips",
    )?;
    let mut out = BufWriter::new(facts_file.as_file());
    let mut skips = BufWriter::new(skips_file.as_file());
    let result = extract_file(g, hash, body, &mut report, context, &mut out, &mut skips).await;
    staging(out.flush(), hash, &report.job, "flush_facts")?;
    staging(skips.flush(), hash, &report.job, "flush_skips")?;
    drop(out);
    drop(skips);
    let failure = match result {
        Err(error) => Some(error.reason()),
        Ok(())
            if report.result.windows.completed == Some(0)
                && report.result.windows.total != Some(0) =>
        {
            Some(Reason::AllWindowsFailed)
        }
        Ok(())
            if report.result.windows.skipped != Some(0)
                && staging(
                    facts_file.as_file().metadata(),
                    hash,
                    &report.job,
                    "stat_facts",
                )?
                .len()
                    == 0 =>
        {
            Some(Reason::NoUsableFacts)
        }
        Ok(()) => None,
    };
    report.result.reason = failure;
    report.result.state = if failure.is_some() {
        IndexState::Error
    } else if report.result.windows.skipped == Some(0) {
        IndexState::Complete
    } else {
        IndexState::Partial
    };
    let published = store::publish(
        &g.db,
        hash,
        staging(facts_file.reopen(), hash, &report.job, "reopen_facts")?,
        staging(skips_file.reopen(), hash, &report.job, "reopen_skips")?,
        &report,
    )
    .await;
    published.inspect_err(|error| {
        events::emit("knowledge-graph", "error", "graph.persistence_failed", serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"publication","reason":error.reason()}));
    })?;
    events::emit(
        "knowledge-graph",
        if report.result.state == IndexState::Error {
            "error"
        } else if report.result.state == IndexState::Partial {
            "warn"
        } else {
            "info"
        },
        "graph.finished",
        serde_json::json!({"storage_key":hash,"job_id":report.job,"stage":"publication","state":report.result.state,"reason":report.result.reason,"windows":report.result.windows,"elapsed_ms":started.elapsed().as_millis()}),
    );
    if let Some(reason) = failure {
        return Err(match reason {
            Reason::Input => Error::Input,
            Reason::DocumentLimit => Error::Large,
            Reason::Storage => Error::Storage,
            reason => Error::Failure(reason),
        });
    }
    Ok(report_response(report))
}
fn report_response(report: GraphReport) -> Response {
    let status = if report.result.state == IndexState::Error {
        match report.result.reason {
            Some(Reason::Input) => StatusCode::BAD_REQUEST,
            Some(Reason::DocumentLimit) => StatusCode::PAYLOAD_TOO_LARGE,
            Some(Reason::Storage | Reason::Interrupted) => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::UNPROCESSABLE_ENTITY,
        }
    } else {
        StatusCode::OK
    };
    (status, Json(report)).into_response()
}

#[derive(Deserialize)]
struct DiagnosticQuery {
    job: String,
    cursor: Option<String>,
}
async fn diagnostics(
    State(g): State<App>,
    Path(hash): Path<String>,
    Query(q): Query<DiagnosticQuery>,
) -> Result<Json<DiagnosticPage>, Error> {
    let current = g
        .progress
        .lock()
        .unwrap()
        .get(&hash)
        .filter(|r| r.job == q.job)
        .cloned();
    let report = match current {
        Some(report) => Some(report),
        None => store::report(&g.db, &hash, &q.job).await?,
    }
    .ok_or(Error::Missing)?;
    Ok(Json(
        store::page(&g.db, &hash, report, q.cursor.as_deref()).await?,
    ))
}
async fn remove(
    State(g): State<App>,
    Path(hash): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    let _writer = g.writers.for_digest(&hash).lock_owned().await;
    let _slot = g.slots.acquire().await.expect("open semaphore");
    if headers.contains_key("X-Index-Job") {
        let job = index_job(&headers)?;
        let report = store::rollback(&g.db, &hash, &job).await?;
        events::emit(
            "knowledge-graph",
            "info",
            "graph.rolled_back",
            serde_json::json!({"storage_key":hash,"job_id":job}),
        );
        return Ok(Json(report).into_response());
    }
    store::remove(&g.db, &hash).await?;
    events::emit(
        "knowledge-graph",
        "info",
        "graph.removed",
        serde_json::json!({"storage_key":hash}),
    );
    Ok(StatusCode::NO_CONTENT.into_response())
}
async fn search(
    State(g): State<App>,
    Json(q): Json<store::Search>,
) -> Result<Json<Vec<store::Hit>>, Error> {
    store::search(&g.db, q).await.map(Json)
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let n = agent_knowledge::file_concurrency()?;
    let app = Arc::new(Graph {
        payload_limit: agent_knowledge::document_limit()? * 4,
        db: store::open(&env::var("AK_GRAPH_DATABASE_URL")?).await?,
        model: Arc::new(Model::configured()?),
        bpe: tiktoken_rs::o200k_base()?,
        slots: Semaphore::new(n),
        writers: DigestLocks::default(),
        progress: Mutex::default(),
    });
    let mut routes = Router::new()
        .route("/documents/{hash}", put(replace).delete(remove))
        .route("/search", post(search))
        .route("/documents/{hash}/diagnostics", get(diagnostics))
        .with_state(app);
    if let Ok(token) = env::var("AK_INDEX_TOKEN")
        && !token.is_empty()
    {
        let expected = Arc::new(format!("Bearer {token}"));
        routes = routes.layer(middleware::from_fn(move |req: Request, next: Next| {
            let valid = req
                .headers()
                .get("authorization")
                .is_some_and(|v| bool::from(expected.as_bytes().ct_eq(v.as_bytes())));
            async move {
                if valid {
                    next.run(req).await
                } else {
                    StatusCode::UNAUTHORIZED.into_response()
                }
            }
        }));
    }
    let host = env::var("AK_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = env::var("AK_PORT")
        .unwrap_or_else(|_| "8768".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
    axum::serve(listener, routes).await?;
    Ok(())
}
