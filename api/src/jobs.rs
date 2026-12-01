use crate::payload::Payload;
use crate::{App, Error, catalog::Catalog, endpoint::Endpoint, sources::Sources};
use agent_knowledge::{
    DigestLocks,
    diagnostics::{Diagnostics, IndexState, Reason, Stage},
};
use anyhow::Result;
use std::sync::Arc;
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

    pub async fn index(self: App, hash: String, job: String, source: String) {
        let _slot = self.slots.acquire().await.expect("open file slots");
        let lock = self.writers.for_digest(&hash);
        let _writer = lock.lock().await;
        let mut report = Diagnostics::queued(job.clone());
        let result = self.build(&hash, &job, source, &mut report).await;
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
        if self
            .catalog
            .save(&hash, &report, Some(state))
            .await
            .is_err()
        {
            eprintln!("failed to record indexing result");
        }
    }

    async fn build(
        &self,
        hash: &str,
        job: &str,
        source: String,
        report: &mut Diagnostics,
    ) -> Result<()> {
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        report.stage = Stage::Source;
        self.catalog.save(hash, report, None).await?;
        let snapshot = self
            .sources
            .prepare(source, hash.to_owned())
            .await
            .map_err(|error| {
                if error.downcast_ref::<Reason>().is_some() {
                    error
                } else {
                    anyhow::Error::from(Reason::Source)
                }
            })?;
        report.stage = Stage::Parsing;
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
        report.stage = Stage::Graph;
        report.indexes.graph.state = IndexState::Processing;
        self.catalog.save(hash, report, None).await?;
        let graph = self.graph.replace_graph(hash, job, &payload).await?;
        report.indexes.graph = graph.result;
        self.catalog.save(hash, report, None).await?;
        if report.indexes.graph.state == IndexState::Error {
            return Err(report.indexes.graph.reason.unwrap_or(Reason::Index).into());
        }
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        report.stage = Stage::Chunks;
        report.indexes.chunks.state = IndexState::Processing;
        self.catalog.save(hash, report, None).await?;
        self.chunks
            .replace(hash, &payload)
            .await
            .map_err(|_| anyhow::Error::from(Reason::Index))?;
        report.indexes.chunks.state = IndexState::Complete;
        Ok(())
    }

    pub async fn states(&self, ids: &[String]) -> Result<Vec<serde_json::Value>, Error> {
        let mut rows = self.catalog.states(ids).await?;
        let mut snapshots = std::collections::HashMap::new();
        for row in &mut rows {
            if row["diagnostics"]["stage"] == "graph"
                && row["status"] == "processing"
                && let (Some(hash), Some(job)) =
                    (row["sha256"].as_str(), row["diagnostics"]["job"].as_str())
            {
                let key = (hash.to_owned(), job.to_owned());
                if !snapshots.contains_key(&key) {
                    let report = self
                        .graph
                        .diagnostics(hash, job, None)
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
                eprintln!("index cleanup pending");
            }
        });
        Ok(())
    }

    async fn purge(&self, hash: &str) -> Result<(), Error> {
        if self.catalog.orphan(hash).await? {
            self.chunks.remove(hash).await?;
            self.graph.remove(hash).await?;
            self.catalog.forget_orphan(hash).await?;
        }
        Ok(())
    }
}
