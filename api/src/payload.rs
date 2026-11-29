use crate::markdown;
use anyhow::Result;
use std::{
    io::{self, BufWriter, Write},
    time::Duration,
};
use tempfile::NamedTempFile;

// The index services accept up to 64 MiB per replacement, including section paths.
struct LimitedFile<'a> {
    file: &'a mut std::fs::File,
    remaining: usize,
}

impl Write for LimitedFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "index payload exceeds 64 MiB",
            ));
        }
        let n = self.file.write(bytes)?;
        self.remaining -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub struct Payload(NamedTempFile);

impl Payload {
    pub fn prepare(bytes: &[u8], digest: &str) -> Result<Self> {
        let mut file = NamedTempFile::new()?;
        {
            let mut out = BufWriter::with_capacity(
                64 * 1024,
                LimitedFile {
                    file: file.as_file_mut(),
                    remaining: 64 * 1024 * 1024,
                },
            );
            markdown::write_verified(bytes, digest, &mut out)?;
            out.flush()?;
        }
        Ok(Self(file))
    }

    pub async fn replace(&self, client: &reqwest::Client, url: &str) -> Result<()> {
        let length = self.0.as_file().metadata()?.len();
        for attempt in 0..2 {
            let reader = tokio::fs::File::from_std(self.0.reopen()?);
            let response = client
                .put(url)
                .timeout(Duration::from_secs(3600))
                .header("content-type", "application/json")
                .header("content-length", length)
                .body(reader)
                .send()
                .await
                .and_then(reqwest::Response::error_for_status);
            match response {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(_) => anyhow::bail!("Index did not acknowledge replacement"),
                Err(err)
                    if attempt == 0
                        && (err.is_connect()
                            || err.is_timeout()
                            || err.is_request()
                            || err
                                .status()
                                .is_some_and(|code| matches!(code.as_u16(), 502..=504))) =>
                {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(err) => return Err(err.into()),
            }
        }
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::Bytes, http::StatusCode, routing::put};
    use sha2::{Digest, Sha256};
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn retries_the_exact_payload_after_the_source_is_gone() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("lesson.md");
        std::fs::write(&source, "# Section\n\nOriginal text.")?;
        let digest = format!("{:x}", Sha256::digest(std::fs::read(&source)?));
        assert!(Payload::prepare(&std::fs::read(&source)?, "wrong").is_err());
        let payload = Payload::prepare(&std::fs::read(&source)?, &digest)?;
        let path = payload.0.path().to_owned();
        std::fs::remove_file(source)?;
        let received = Arc::new(Mutex::new(Vec::new()));
        let capture = received.clone();
        let app = Router::new().route(
            "/",
            put(move |body: Bytes| {
                let capture = capture.clone();
                async move {
                    let mut attempts = capture.lock().unwrap();
                    attempts.push(body);
                    if attempts.len() == 1 {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::NO_CONTENT
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        payload.replace(&reqwest::Client::new(), &url).await?;
        drop(payload);
        server.abort();
        assert!(!path.exists());
        let attempts = received.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0], attempts[1]);
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&attempts[0])?;
        assert_eq!(rows.last().unwrap()["text"], "Original text.");
        Ok(())
    }
}
