use crate::markdown;
use anyhow::Result;
use std::{
    io::{self, BufWriter, Write},
    time::Duration,
};
use tempfile::NamedTempFile;

// Serialized fragments repeat section paths.
struct LimitedFile<'a> {
    file: &'a mut std::fs::File,
    remaining: usize,
    exceeded: bool,
}

impl Write for LimitedFile<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "index payload exceeds configured limit",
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

// The CommonMark fallback can build a document-wide syntax tree. Keep its entire
// address space (including the snapshot mapping) out of the server's heap and bounded.
#[cfg(unix)]
fn limit_parser_memory() -> Result<()> {
    let budget = parser_budget()?;
    for (resource, ceiling) in [(libc::RLIMIT_AS, budget), (libc::RLIMIT_CORE, 0)] {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // Only this process changes its own limits; keep a stricter inherited limit.
        if unsafe { libc::getrlimit(resource, &mut limit) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        limit.rlim_cur = limit.rlim_cur.min(ceiling);
        if unsafe { libc::setrlimit(resource, &limit) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
    }
    Ok(())
}

pub fn parser_budget() -> Result<u64> {
    let bytes = std::env::var("AK_PARSER_MEMORY_BYTES")
        .unwrap_or_else(|_| "805306368".into())
        .parse()?;
    anyhow::ensure!(bytes > 0, "invalid AK_PARSER_MEMORY_BYTES");
    Ok(bytes)
}

pub fn parse_stdio() -> Result<()> {
    #[cfg(unix)]
    let (input, mut output) = {
        use std::os::fd::AsFd;
        limit_parser_memory()?;
        (
            std::fs::File::from(std::io::stdin().as_fd().try_clone_to_owned()?),
            std::fs::File::from(std::io::stdout().as_fd().try_clone_to_owned()?),
        )
    };
    #[cfg(windows)]
    let (input, mut output) = {
        use std::os::windows::io::AsHandle;
        (
            std::fs::File::from(std::io::stdin().as_handle().try_clone_to_owned()?),
            std::fs::File::from(std::io::stdout().as_handle().try_clone_to_owned()?),
        )
    };
    let limit = std::env::args()
        .nth(2)
        .ok_or_else(|| anyhow::anyhow!("missing payload limit"))?
        .parse()?;
    Payload::parse(&input, &mut output, limit)
}

pub struct Payload(NamedTempFile);

impl Payload {
    pub fn prepare(source: std::fs::File, limit: usize) -> Result<Self> {
        let file = NamedTempFile::new()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .arg("--parse-markdown")
            .arg(limit.to_string())
            .stdin(source)
            .stdout(file.reopen()?)
            .status()?;
        if !status.success() {
            return Err(if status.code() == Some(42) {
                agent_knowledge::diagnostics::Reason::DocumentLimit
            } else {
                agent_knowledge::diagnostics::Reason::Parser
            }
            .into());
        }
        Ok(Self(file))
    }

    pub fn parse(source: &std::fs::File, output: &mut std::fs::File, limit: usize) -> Result<()> {
        use std::io::Seek;
        for mode in [
            markdown::Mode::Lines,
            markdown::Mode::Blocks,
            markdown::Mode::Flat,
            markdown::Mode::Document,
        ] {
            output.rewind()?;
            output.set_len(0)?;
            let mut out = BufWriter::with_capacity(
                64 * 1024,
                LimitedFile {
                    file: output,
                    remaining: limit,
                    exceeded: false,
                },
            );
            let parsed = markdown::write_file(source, &mut out, mode).and_then(|complete| {
                if complete {
                    out.flush()?;
                }
                Ok(complete)
            });
            match parsed {
                Ok(true) => break,
                Ok(false) => (),
                // A later reference definition can change earlier fragment sizes.
                Err(_) if out.get_ref().exceeded && !matches!(mode, markdown::Mode::Document) => (),
                Err(_) if out.get_ref().exceeded => {
                    return Err(agent_knowledge::diagnostics::Reason::DocumentLimit.into());
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub async fn send(
        &self,
        client: &reqwest::Client,
        url: &str,
        job: Option<&str>,
        context: Option<&str>,
    ) -> Result<reqwest::Response> {
        let reader = tokio::fs::File::from_std(self.0.reopen()?);
        let mut request = client
            .put(url)
            .timeout(Duration::from_secs(3600))
            .header("content-type", "application/json")
            .header("content-length", self.0.as_file().metadata()?.len())
            .body(reader);
        if let Some(job) = job {
            request = request.header("X-Index-Job", job);
        }
        if let Some(context) = context {
            let mut value = reqwest::header::HeaderValue::from_str(context)?;
            value.set_sensitive(true);
            request = request.header(agent_knowledge::context::HEADER, value);
        }
        Ok(request.send().await?)
    }

    pub async fn replace(
        &self,
        client: &reqwest::Client,
        url: &str,
        job: Option<&str>,
    ) -> Result<()> {
        for attempt in 0..2 {
            let response = match self.send(client, url, job, None).await {
                Ok(response) => response.error_for_status(),
                Err(error) => match error.downcast::<reqwest::Error>() {
                    Ok(error) => Err(error),
                    Err(error) => return Err(error),
                },
            };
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
    use std::sync::{Arc, Mutex};

    #[test]
    fn streaming_and_replayed_blocks_preserve_citations() -> Result<()> {
        use std::io::{Read, Seek};
        let long = format!("Привет {}", "ж a ".repeat(32_768));
        let fenced = "Параграф [урок](url).\n\n- one\n- two\n\n```md\n\n# code\n```\n\n";
        let batches = format!("\u{feff}# Глава\r\n\r\n{}", fenced.repeat(4_000));
        let list = "- Альфа **жирный** [ссылка]\n- Бета `код` &amp;\n\n".repeat(12_000);
        let table = format!(
            "# Глава\n\n| Заголовок | Код |\n|---|---|\n{}",
            "| Яблоко **текст** | `a\\|b` |\n".repeat(30_000)
        );
        for text in [
            format!("# A\n\n{long}\n\n## B\n\nend"),
            batches.clone(),
            format!("{batches}See [paper].\n\n[paper]: https://example.org"),
            format!("{batches}<script>hidden</script>\n\n<table><tr><td>cell</td></tr></table>"),
            format!("{batches}{}", "я".repeat(300_000)),
            "a **bold** [link](url)\n\nsettled\n---".to_owned(),
            list.clone(),
            table.clone(),
            format!("{list}\n+ Другой список\n+ Конец\n"),
            format!("{list}\n  - Вложенный список\n"),
            format!("{list}\n[ссылка]: /later\n"),
            format!("{table}\n[ссылка]: /later\n"),
            format!("{table}\n<div>HTML</div>\n"),
        ] {
            let mut source = tempfile::tempfile()?;
            source.write_all(text.as_bytes())?;
            let mut reference = Vec::new();
            markdown::write_file(&source, &mut reference, markdown::Mode::Document)?;
            let mut output = tempfile::tempfile()?;
            Payload::parse(&source, &mut output, usize::MAX)?;
            output.rewind()?;
            let mut result = Vec::new();
            output.read_to_end(&mut result)?;
            assert!(result == reference, "fragment payload differs");
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_utf8_and_oversized_output() -> Result<()> {
        for (text, limit) in [(&b"\xff"[..], 1024), (&b"valid"[..], 2)] {
            let mut source = tempfile::tempfile()?;
            source.write_all(text)?;
            assert!(Payload::parse(&source, &mut tempfile::tempfile()?, limit).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn retries_the_exact_payload_after_the_source_is_gone() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("lesson.md");
        std::fs::write(&source, "# Section\n\nOriginal text.")?;
        let payload = Payload(NamedTempFile::new()?);
        Payload::parse(
            &std::fs::File::open(&source)?,
            &mut payload.0.reopen()?,
            1024,
        )?;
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
        payload.replace(&reqwest::Client::new(), &url, None).await?;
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
