use crate::{App, Error, catalog::Catalog, endpoint::Endpoint, sources::Sources};
use agent_knowledge::DigestLocks;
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
        let success = self.build(&hash, &job, source).await.is_ok();
        if self.catalog.finish(&hash, &job, success).await.is_err() {
            eprintln!("failed to record indexing result");
        }
    }

    async fn build(&self, hash: &str, job: &str, source: String) -> Result<()> {
        if !self.catalog.current(hash, job).await? {
            return Ok(());
        }
        let payload = self.sources.prepare(source, hash.to_owned()).await?;
        for endpoint in [&self.graph, &self.chunks] {
            if !self.catalog.current(hash, job).await? {
                return Ok(());
            }
            endpoint.replace(hash, &payload).await?;
        }
        Ok(())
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
