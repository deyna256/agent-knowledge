use crate::markdown;
use agent_knowledge::diagnostics::Reason;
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

    pub async fn prepare(&self, reference: String, digest: String) -> Result<std::fs::File> {
        let limit = self.limit;
        if let Ok(url) = Url::parse(&reference) {
            ensure!(
                self.origin.as_ref() == Some(&url.origin())
                    && url.username().is_empty()
                    && url.password().is_none(),
                Reason::Source
            );
            let response = self.client.get(url).send().await?;
            ensure!(response.status().is_success(), Reason::Source);
            let size = response.content_length().unwrap_or(0);
            ensure!(size <= limit as u64, Reason::DocumentLimit);
            let input = StreamReader::new(response.bytes_stream().map_err(std::io::Error::other));
            return stage(input, &digest, limit).await;
        }
        ensure!(!reference.starts_with("//"), Reason::Source);
        let root = self.directory.clone();
        let file =
            tokio::task::spawn_blocking(move || markdown::local_file(&root, &reference, limit))
                .await??;
        stage(tokio::fs::File::from_std(file), &digest, limit).await
    }
}

// Both transports follow the same byte limit and digest check, including unknown-length bodies.
async fn stage(
    mut input: impl AsyncRead + Unpin,
    digest: &str,
    limit: usize,
) -> Result<std::fs::File> {
    let mut snapshot =
        tokio::fs::File::from_std(tempfile::tempfile().map_err(|_| Reason::Storage)?);
    let mut hasher = Sha256::new();
    let mut remaining = limit;
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = input.read(&mut buf).await.map_err(|_| Reason::Source)?;
        if n == 0 {
            break;
        }
        ensure!(n <= remaining, Reason::DocumentLimit);
        remaining -= n;
        hasher.update(&buf[..n]);
        snapshot
            .write_all(&buf[..n])
            .await
            .map_err(|_| Reason::Storage)?;
    }
    ensure!(format!("{:x}", hasher.finalize()) == digest, Reason::Digest);
    snapshot.flush().await.map_err(|_| Reason::Storage)?;
    Ok(snapshot.into_std().await)
}
