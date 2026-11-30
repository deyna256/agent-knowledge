use crate::{markdown, payload::Payload};
use anyhow::{Result, ensure};
use reqwest::{Client, Url};
use std::{env, path::PathBuf, time::Duration};

pub struct Sources {
    directory: PathBuf,
    limit: usize,
    origin: Option<url::Origin>,
    client: Client,
}

impl Sources {
    pub fn configured() -> Result<Self> {
        let origin = env::var("AK_SOURCE_ORIGIN")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|s| Url::parse(&s))
            .transpose()?;
        if let Some(url) = &origin {
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "Invalid Markdown origin"
            );
        }
        Ok(Self {
            directory: env::var_os("AK_SOURCES_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("sources")),
            limit: agent_knowledge::document_limit()?,
            origin: origin.map(|u| u.origin()),
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()?,
        })
    }

    pub async fn prepare(&self, reference: String, digest: String) -> Result<Payload> {
        let limit = self.limit;
        if let Ok(url) = Url::parse(&reference) {
            ensure!(
                self.origin.as_ref() == Some(&url.origin())
                    && url.username().is_empty()
                    && url.password().is_none(),
                "Source origin is not allowed"
            );
            let mut response = self.client.get(url).send().await?;
            ensure!(response.status().is_success(), "Source fetch failed");
            let size = response.content_length().unwrap_or(0);
            ensure!(size <= limit as u64, "Source too large");
            let mut bytes = Vec::with_capacity(size as usize);
            while let Some(block) = response.chunk().await? {
                ensure!(block.len() <= limit - bytes.len(), "Source too large");
                bytes.extend_from_slice(&block);
            }
            return tokio::task::spawn_blocking(move || {
                Payload::prepare(&bytes, &digest, limit * 4)
            })
            .await?;
        }
        ensure!(!reference.starts_with("//"), "Invalid source reference");
        let root = self.directory.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = markdown::local_bytes(&root, &reference, limit)?;
            Payload::prepare(&bytes, &digest, limit * 4)
        })
        .await?
    }
}
