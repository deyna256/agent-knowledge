use crate::{markdown, payload::Payload};
use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use reqwest::{Client, Url};
use sha2::{Digest, Sha256};
use std::{env, path::PathBuf, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio_util::io::StreamReader;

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
            let response = self.client.get(url).send().await?;
            ensure!(response.status().is_success(), "Source fetch failed");
            let size = response.content_length().unwrap_or(0);
            ensure!(size <= limit as u64, "Source too large");
            let input = StreamReader::new(response.bytes_stream().map_err(std::io::Error::other));
            return stage(input, &digest, limit).await;
        }
        ensure!(!reference.starts_with("//"), "Invalid source reference");
        let root = self.directory.clone();
        let file =
            tokio::task::spawn_blocking(move || markdown::local_file(&root, &reference, limit))
                .await??;
        stage(tokio::fs::File::from_std(file), &digest, limit).await
    }
}

// Both transports follow the same byte limit and digest check, including unknown-length bodies.
async fn stage(mut input: impl AsyncRead + Unpin, digest: &str, limit: usize) -> Result<Payload> {
    let mut snapshot = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut hasher = Sha256::new();
    let mut remaining = limit;
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = input.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        ensure!(n <= remaining, "Source too large");
        remaining -= n;
        hasher.update(&buf[..n]);
        snapshot.write_all(&buf[..n]).await?;
    }
    ensure!(
        format!("{:x}", hasher.finalize()) == digest,
        "digest mismatch"
    );
    snapshot.flush().await?;
    let file = snapshot.into_std().await;
    tokio::task::spawn_blocking(move || Payload::prepare(file, limit * 4)).await?
}
