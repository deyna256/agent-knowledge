mod input;
mod model;
mod store;
use agent_knowledge::DigestLocks;
use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{post, put},
};
use futures_util::StreamExt;
use model::{Fact, Model, Window};
use std::{
    env,
    io::{BufWriter, Write},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use tokio::{sync::Semaphore, task::JoinSet};

#[derive(Debug)]
enum Error {
    Input,
    Large,
    Model,
    Storage,
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        match self {
            Self::Input => StatusCode::BAD_REQUEST,
            Self::Large => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Model => StatusCode::BAD_GATEWAY,
            Self::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        }
        .into_response()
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
}
type App = Arc<Graph>;
async fn stage(
    jobs: &mut JoinSet<Result<Vec<Fact>, Error>>,
    out: &mut impl Write,
) -> Result<(), Error> {
    for fact in jobs
        .join_next()
        .await
        .expect("pending extraction")
        .map_err(|_| Error::Model)??
    {
        serde_json::to_writer(&mut *out, &fact).map_err(|_| Error::Storage)?;
        out.write_all(b"\n")?;
    }
    Ok(())
}
async fn replace(
    State(g): State<App>,
    Path(hash): Path<String>,
    body: Body,
) -> Result<StatusCode, Error> {
    let _writer = g.writers.for_digest(&hash).lock_owned().await;
    let _slot = g.slots.acquire().await.expect("open semaphore");
    let mut jobs = JoinSet::new();
    let stage_file = tempfile::NamedTempFile::new()?;
    let mut out = BufWriter::new(stage_file.as_file());
    let mut pos = 0;
    let mut window = Window::default();
    let enqueue = |jobs: &mut JoinSet<_>, w| {
        let model = g.model.clone();
        jobs.spawn(async move { model.extract(w).await });
    };
    let mut frames = body.into_data_stream();
    let mut decoder = input::Fragments::default();
    let mut size = 0usize;
    while let Some(frame) = frames.next().await {
        let frame = frame.map_err(|_| Error::Input)?;
        size = size.checked_add(frame.len()).ok_or(Error::Large)?;
        if size > g.payload_limit {
            return Err(Error::Large);
        }
        let mut bytes = frame.iter();
        while let Some(f) = decoder.next(&mut bytes)? {
            if let Some(w) = window.add(pos, f, &g.bpe) {
                if jobs.len() == 8 {
                    stage(&mut jobs, &mut out).await?;
                }
                enqueue(&mut jobs, w);
            }
            pos += 1;
        }
    }
    decoder.finish()?;
    if let Some(w) = window.finish() {
        if jobs.len() == 8 {
            stage(&mut jobs, &mut out).await?
        }
        enqueue(&mut jobs, w);
    }
    while !jobs.is_empty() {
        stage(&mut jobs, &mut out).await?
    }
    out.flush()?;
    drop(out);
    store::publish(&g.db, &hash, stage_file.reopen()?).await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn remove(State(g): State<App>, Path(hash): Path<String>) -> Result<StatusCode, Error> {
    let _writer = g.writers.for_digest(&hash).lock_owned().await;
    let _slot = g.slots.acquire().await.expect("open semaphore");
    sqlx::query("DELETE FROM facts WHERE hash=$1")
        .bind(hash)
        .execute(&g.db)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
async fn search(
    State(g): State<App>,
    Json(q): Json<store::Search>,
) -> Result<Json<Vec<store::Hit>>, Error> {
    store::search(&g.db, q).await.map(Json)
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let n: usize = env::var("AK_MAX_CONCURRENT_FILES")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    ensure!(
        (1..=Semaphore::MAX_PERMITS).contains(&n),
        "invalid file concurrency"
    );
    let app = Arc::new(Graph {
        payload_limit: agent_knowledge::document_limit()? * 4,
        db: store::open(&env::var("AK_GRAPH_DATABASE_URL")?).await?,
        model: Arc::new(Model::configured()?),
        bpe: tiktoken_rs::o200k_base()?,
        slots: Semaphore::new(n),
        writers: DigestLocks::default(),
    });
    let mut routes = Router::new()
        .route("/documents/{hash}", put(replace).delete(remove))
        .route("/search", post(search))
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
