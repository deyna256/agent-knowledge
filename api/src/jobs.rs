use crate::payload::Payload;
use crate::{App, Error, catalog::Catalog, endpoint::Endpoint, sources::Sources};
use agent_knowledge::context::IndexContext;
use agent_knowledge::events;
use agent_knowledge::{
    DigestLocks,
    diagnostics::{Diagnostics, IndexState, Reason, Stage},
};
use anyhow::Result;
use serde_json::json;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;

pub struct Service {
    pub catalog: Catalog,
    pub graph: Endpoint,
    pub chunks: Endpoint,
    sources: Sources,
    slots: Semaphore,
    writers: DigestLocks,
}

impl Service {
    pub async fn open(limit: usize) -> Result<App> {
        let api = Arc::new(Self {
            catalog: Catalog::open(&std::env::var("AK_DATABASE_URL")?).await?,
            graph: Endpoint::configured("AK_GRAPH_INDEX_URL", "AK_GRAPH_INDEX_TOKEN")?,
            chunks: Endpoint::configured("AK_CHUNK_INDEX_URL", "AK_CHUNK_INDEX_TOKEN")?,
            sources: Sources::configured()?,
            slots: Semaphore::new(limit),
            writers: DigestLocks::default(),
        });
        let (mut hash, mut job) = (String::new(), String::new());
        loop {
            let page = api.catalog.recovery_page(&hash, &job).await?;
            let Some((last_hash, last_job, _, _)) = page.last() else {
                break;
            };
            hash.clone_from(last_hash);
            job.clone_from(last_job);
            for (hash, job, key, phase) in page {
                api.recover(&hash, &job, &key, phase == "chunks").await?;
            }
        }
        let mut after = String::new();
        loop {
            let page = api.catalog.orphan_page(&after).await?;
            let Some(last) = page.last() else { break };
            after.clone_from(last);
            for hash in page {
                api.purge(&hash).await?;
            }
        }
        Ok(api)
    }

    pub async fn index(
        self: App,
        hash: String,
        job: String,
        source: String,
        source_hash: String,
        context: IndexContext,
    ) {
        let queued = Instant::now();
        let _slot = self.slots.acquire().await.expect("open file slots");
        let lock = self.writers.for_digest(&hash);
        let _writer = lock.lock().await;
        let started = Instant::now();
        events::emit(
            "agent-knowledge",
            "info",
            "index.started",
            json!({"index_key":hash,"source_sha256":source_hash,"job_id":job,"queue_ms":queued.elapsed().as_millis(),"contextual":context.text().is_some()}),
        );
        let mut report = Diagnostics::queued(job.clone());
        let result = match self.catalog.current(&hash, &job).await {
            Ok(false) => {
                events::emit(
                    "agent-knowledge",
                    "info",
                    "index.superseded",
                    json!({"index_key":hash,"job_id":job}),
                );
                return;
            }
            Err(error) => Err(error.into()),
            Ok(true) => match self.prepare(&hash, &job).await {
                Ok(()) => {
                    self.build(&hash, &job, source, source_hash, &context, &mut report)
                        .await
                }
                Err(error) => Err(error),
            },
        };
        let last_stage = report.stage;
        let state = match result {
            Ok(()) => {
                report.stage = Stage::Done;
                if report.indexes.graph.state == IndexState::Partial {
                    "partial"
                } else {
                    "ready"
                }
            }
            Err(error) => {
                let reason = error
                    .downcast_ref::<Reason>()
                    .copied()
                    .unwrap_or(Reason::Index);
                match report.stage {
                    Stage::Graph => {
                        report.indexes.graph.state = IndexState::Error;
                        report.indexes.graph.reason.get_or_insert(reason);
                    }
                    Stage::Chunks => {
                        report.indexes.chunks.state = IndexState::Error;
                        report.indexes.chunks.reason = Some(reason);
                    }
                    _ => {}
                }
                report.stage = Stage::Error;
                report.reason = Some(reason);
                "error"
            }
        };
        let saved = self.catalog.save(&hash, &report, Some(state)).await;
        let published = matches!(saved, Ok(true));
        events::emit(
            "agent-knowledge",
            if matches!(saved, Ok(false)) {
                "info"
            } else if state == "error" || !published {
                "error"
            } else if state == "partial" {
                "warn"
            } else {
                "info"
            },
            if matches!(saved, Ok(false)) {
                "index.superseded"
            } else if state == "error" || !published {
                "index.failed"
            } else {
                "index.finished"
            },
            json!({"index_key":hash,"job_id":job,"stage":last_stage,"status":state,"published":published,"reason":report.reason,"elapsed_ms":started.elapsed().as_millis(),"windows":report.indexes.graph.windows}),
        );
        if matches!(state, "ready" | "partial") && matches!(saved, Ok(true)) {
            return;
        }
        if saved.is_err() {
            events::emit(
                "agent-knowledge",
                "error",
                "index.persistence_failed",
                json!({"index_key":hash,"job_id":job,"stage":last_stage}),
            );
        }
        match self.catalog.generations(&hash).await {
            Ok(rows) => {
                for (owner, key, state) in rows {
                    if owner == job
                        && matches!(state.as_str(), "graph" | "chunks")
                        && self
                            .recover(&hash, &job, &key, state == "chunks")
                            .await
                            .is_err()
                    {
                        events::emit(
                            "agent-knowledge",
                            "error",
                            "index.recovery_failed",
                            json!({"index_key":hash,"job_id":job}),
                        );
                    }
                }
            }
            Err(_) => events::emit(
                "agent-knowledge",
                "error",
                "index.recovery_failed",
                json!({"index_key":hash,"job_id":job,"reason":"catalog"}),
            ),
        }
    }

    async fn prepare(&self, hash: &str, job: &str) -> Result<()> {
        for (owner, key, state) in self.catalog.generations(hash).await? {
            if owner != job {
                if matches!(state.as_str(), "graph" | "chunks") {
                    self.recover(hash, &owner, &key, state == "chunks").await?;
                }
                self.discard_generation(hash, &owner, &key, state == "ready")
                    .await?;
            }
        }
        Ok(())
    }

    async fn recover(&self, hash: &str, job: &str, key: &str, chunks: bool) -> Result<()> {
        let graph = self.graph.rollback(key, job).await?;
        if chunks {
            self.chunks.remove(key).await?;
        }
        if let Some(mut report) = self.catalog.diagnostics(hash).await?
            && report.job == job
        {
            if let Some(graph) = graph {
                report.indexes.graph = graph.result;
            } else {
                report.indexes.graph.state = IndexState::Error;
                report.indexes.graph.reason = Some(Reason::RolledBack);
            }
            if chunks
                && matches!(
                    report.indexes.chunks.state,
                    IndexState::Processing | IndexState::Complete
                )
            {
                report.indexes.chunks.state = IndexState::Error;
                report.indexes.chunks.reason = Some(Reason::RolledBack);
            }
            report.stage = Stage::Error;
            report.reason.get_or_insert(Reason::Interrupted);
            self.catalog.save(hash, &report, Some("error")).await?;
        }
        self.catalog.recovered(hash, job).await?;
        events::emit(
            "agent-knowledge",
            "info",
            "index.recovered",
            json!({"index_key":hash,"job_id":job,"storage_key":key,"chunks_removed":chunks}),
        );
        Ok(())
    }

    async fn discard_generation(
        &self,
        hash: &str,
        job: &str,
        key: &str,
        chunks: bool,
    ) -> Result<(), Error> {
        if chunks {
            self.chunks.remove(key).await?;
        }
        self.graph.remove(key).await?;
        self.catalog.forget_generation(hash, job).await?;
        Ok(())
    }

    async fn build(
        &self,
        hash: &str,
        job: &str,
        source: String,
        source_hash: String,
        context: &IndexContext,
        report: &mut Diagnostics,
    ) -> Result<()> {
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        let mut stage_started = Instant::now();
        report.stage = Stage::Source;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_started",
            json!({"index_key":hash,"job_id":job,"stage":"source"}),
        );
        self.catalog.save(hash, report, None).await?;
        let snapshot = self
            .sources
            .prepare(source, source_hash)
            .await
            .map_err(|error| {
                let http = error.downcast_ref::<reqwest::Error>();
                events::emit("agent-knowledge", "error", "source.failed", json!({"index_key":hash,"job_id":job,"stage":"source","reason":error.downcast_ref::<Reason>(),"transport":http.map(events::transport),"http_status":http.and_then(|e| e.status()).map(|s| s.as_u16()),"elapsed_ms":stage_started.elapsed().as_millis()}));
                if error.downcast_ref::<Reason>().is_some() {
                    error
                } else {
                    anyhow::Error::from(Reason::Source)
                }
            })?;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_finished",
            json!({"index_key":hash,"job_id":job,"stage":"source","elapsed_ms":stage_started.elapsed().as_millis()}),
        );
        stage_started = Instant::now();
        report.stage = Stage::Parsing;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_started",
            json!({"index_key":hash,"job_id":job,"stage":"parsing"}),
        );
        self.catalog.save(hash, report, None).await?;
        let limit = agent_knowledge::document_limit()?
            .checked_mul(4)
            .ok_or(Reason::DocumentLimit)?;
        let payload = tokio::task::spawn_blocking(move || Payload::prepare(snapshot, limit))
            .await
            .map_err(|_| Reason::Parser)?
            .map_err(|error| {
                if error.downcast_ref::<Reason>().is_some() {
                    error
                } else {
                    anyhow::Error::from(Reason::Parser)
                }
            })?;
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_finished",
            json!({"index_key":hash,"job_id":job,"stage":"parsing","elapsed_ms":stage_started.elapsed().as_millis()}),
        );
        let key = self.catalog.start_generation(hash, job).await?;
        stage_started = Instant::now();
        report.stage = Stage::Graph;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_started",
            json!({"index_key":hash,"job_id":job,"stage":"graph"}),
        );
        report.indexes.graph.state = IndexState::Processing;
        self.catalog.save(hash, report, None).await?;
        let graph = self
            .graph
            .replace_graph(&key, job, &payload, context)
            .await?;
        report.indexes.graph = graph.result;
        self.catalog.save(hash, report, None).await?;
        if report.indexes.graph.state == IndexState::Error {
            return Err(report.indexes.graph.reason.unwrap_or(Reason::Index).into());
        }
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_finished",
            json!({"index_key":hash,"job_id":job,"storage_key":key,"stage":"graph","elapsed_ms":stage_started.elapsed().as_millis(),"state":report.indexes.graph.state}),
        );
        stage_started = Instant::now();
        report.stage = Stage::Chunks;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_started",
            json!({"index_key":hash,"job_id":job,"stage":"chunks"}),
        );
        report.indexes.chunks.state = IndexState::Processing;
        self.catalog.save(hash, report, None).await?;
        self.chunks
            .replace(&key, &payload, job)
            .await
            .map_err(|_| anyhow::Error::from(Reason::Index))?;
        report.indexes.chunks.state = IndexState::Complete;
        events::emit(
            "agent-knowledge",
            "info",
            "index.stage_finished",
            json!({"index_key":hash,"job_id":job,"storage_key":key,"stage":"chunks","elapsed_ms":stage_started.elapsed().as_millis()}),
        );
        Ok(())
    }

    pub async fn states(&self, ids: &[String]) -> Result<Vec<serde_json::Value>, Error> {
        let mut rows = self.catalog.states(ids).await?;
        let mut snapshots = std::collections::HashMap::new();
        for row in &mut rows {
            if row["diagnostics"]["stage"] == "graph"
                && row["status"] == "processing"
                && let (Some(hash), Some(job)) = (
                    row["index_key"].as_str(),
                    row["diagnostics"]["job"].as_str(),
                )
            {
                let key = (hash.to_owned(), job.to_owned());
                if !snapshots.contains_key(&key) {
                    let storage_key = self.catalog.index_key(hash, job).await?;
                    let report = self
                        .graph
                        .diagnostics(&storage_key, job, None)
                        .await
                        .ok()
                        .flatten()
                        .map(|page| page.report.result);
                    snapshots.insert(key.clone(), report);
                }
                if let Some(Some(report)) = snapshots.get(&key) {
                    row["diagnostics"]["indexes"]["graph"] =
                        serde_json::to_value(report).expect("diagnostics serialize");
                }
            }
        }
        Ok(rows)
    }

    pub async fn remove(self: App, id: &str) -> Result<(), Error> {
        let Some(hash) = self.catalog.unbind(id).await? else {
            return Ok(());
        };
        let lock = self.writers.for_digest(&hash);
        if let Ok(_guard) = lock.try_lock() {
            return self.purge(&hash).await;
        }
        tokio::spawn(async move {
            let _guard = lock.lock().await;
            if self.purge(&hash).await.is_err() {
                events::emit(
                    "agent-knowledge",
                    "error",
                    "index.cleanup_failed",
                    json!({"index_key":hash}),
                );
            }
        });
        Ok(())
    }

    async fn purge(&self, hash: &str) -> Result<(), Error> {
        if self.catalog.orphan(hash).await? {
            for (job, key, phase) in self.catalog.generations(hash).await? {
                self.discard_generation(
                    hash,
                    &job,
                    &key,
                    matches!(phase.as_str(), "chunks" | "ready"),
                )
                .await?;
            }
            self.chunks.remove(hash).await?;
            self.graph.remove(hash).await?;
            self.catalog.forget_orphan(hash).await?;
            events::emit(
                "agent-knowledge",
                "info",
                "index.cleaned",
                json!({"index_key":hash}),
            );
        }
        Ok(())
    }
}
