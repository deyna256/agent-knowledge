use anyhow::{Context, Result};
use reqwest::{Client, RequestBuilder, header};
use std::{env, time::Duration};

use crate::payload::Payload;
use agent_knowledge::context::IndexContext;
use agent_knowledge::diagnostics::{DiagnosticPage, GraphReport, IndexReport, IndexState, Reason};

pub struct Endpoint {
    base: String,
    http: Client,
}

impl Endpoint {
    pub fn configured(url_key: &str, token_key: &str) -> Result<Self> {
        let url = agent_knowledge::endpoint_url(&env::var(url_key)?)
            .with_context(|| format!("invalid index URL in {url_key}"))?;
        let mut headers = header::HeaderMap::new();
        if let Ok(token) = env::var(token_key)
            && !token.is_empty()
        {
            let mut bearer = header::HeaderValue::from_str(&format!("Bearer {token}"))?;
            bearer.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, bearer);
        }
        let http = Client::builder()
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            base: url.as_str().trim_end_matches('/').to_owned(),
            http,
        })
    }

    fn document(&self, digest: &str) -> String {
        format!("{}/documents/{digest}", self.base)
    }

    pub async fn replace(&self, digest: &str, payload: &Payload, job: &str) -> Result<()> {
        payload
            .replace(&self.http, &self.document(digest), Some(job))
            .await
            .inspect_err(|error| {
                let http = error.downcast_ref::<reqwest::Error>();
                agent_knowledge::events::emit("agent-knowledge", "error", "index.request_failed", serde_json::json!({"stage":"chunks","job_id":job,"storage_key":digest,"http_status":http.and_then(|e| e.status()).map(|s| s.as_u16()),"transport":http.map(agent_knowledge::events::transport)}));
            })
    }

    pub async fn diagnostics(
        &self,
        digest: &str,
        job: &str,
        cursor: Option<&str>,
    ) -> Result<Option<DiagnosticPage>> {
        let mut request = self
            .http
            .get(format!("{}/diagnostics", self.document(digest)))
            .query(&[("job", job)]);
        if let Some(cursor) = cursor {
            request = request.query(&[("cursor", cursor)]);
        }
        let response = request.send().await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let page: DiagnosticPage = response.error_for_status()?.json().await?;
        anyhow::ensure!(page.job == job && page.report.valid(job), Reason::Index);
        anyhow::ensure!(
            page.items
                .iter()
                .all(|r| r.first >= 0 && r.last >= r.first && (1..=3).contains(&r.attempts)),
            Reason::Index
        );
        Ok(Some(page))
    }

    pub async fn replace_graph(
        &self,
        digest: &str,
        job: &str,
        payload: &Payload,
        context: &IndexContext,
    ) -> Result<GraphReport> {
        let encoded = context.encoded();
        let expected = context.hash();
        for attempt in 0..2 {
            let terminal = match payload
                .send(
                    &self.http,
                    &self.document(digest),
                    Some(job),
                    encoded.as_deref(),
                )
                .await
            {
                Ok(response) if response.status() == reqwest::StatusCode::NO_CONTENT => {
                    anyhow::ensure!(expected.is_none(), Reason::ContextMismatch);
                    // Legacy adapter acknowledged replacement without coverage telemetry.
                    return Ok(GraphReport {
                        job: job.into(),
                        context_hash: None,
                        result: IndexReport {
                            state: IndexState::Complete,
                            ..IndexReport::default()
                        },
                    });
                }
                Ok(response) if response.status().is_success() => {
                    if let Ok(report) = response.json::<GraphReport>().await
                        && report.valid(job)
                        && report.result.state != IndexState::Processing
                    {
                        anyhow::ensure!(report.context_hash == expected, Reason::ContextMismatch);
                        return Ok(report);
                    }
                    None
                }
                Ok(response) => {
                    agent_knowledge::events::emit(
                        "agent-knowledge",
                        "warn",
                        "index.request_failed",
                        serde_json::json!({"stage":"graph","job_id":job,"storage_key":digest,"attempt":attempt+1,"http_status":response.status().as_u16(),"transport":"http_status"}),
                    );
                    let retryable = matches!(response.status().as_u16(), 502..=504);
                    let reason = response
                        .json::<serde_json::Value>()
                        .await
                        .ok()
                        .and_then(|v| serde_json::from_value::<Reason>(v["reason"].clone()).ok())
                        .unwrap_or(Reason::Index);
                    (!retryable).then_some(reason)
                }
                Err(error) if error.downcast_ref::<std::io::Error>().is_some() => {
                    return Err(Reason::Storage.into());
                }
                Err(error) => {
                    let http = error.downcast_ref::<reqwest::Error>();
                    agent_knowledge::events::emit(
                        "agent-knowledge",
                        "warn",
                        "index.request_failed",
                        serde_json::json!({"stage":"graph","job_id":job,"storage_key":digest,"attempt":attempt+1,"http_status":http.and_then(|e| e.status()).map(|s| s.as_u16()),"transport":http.map(agent_knowledge::events::transport)}),
                    );
                    None
                }
            };
            // A lost response must not re-run an already committed extraction.
            if let Ok(Some(page)) = self.diagnostics(digest, job, None).await
                && page.report.result.state != IndexState::Processing
            {
                anyhow::ensure!(
                    page.report.context_hash == expected,
                    Reason::ContextMismatch
                );
                return Ok(page.report);
            }
            if let Some(reason) = terminal {
                return Err(reason.into());
            }
            if attempt == 0 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        Err(Reason::Index.into())
    }

    pub async fn rollback(&self, key: &str, job: &str) -> Result<Option<GraphReport>> {
        let response = self
            .http
            .delete(self.document(key))
            .header("X-Index-Job", job)
            .send()
            .await?
            .error_for_status()?;
        if response.status() == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }
        let report: GraphReport = response.json().await?;
        anyhow::ensure!(
            report.valid(job) && report.result.state == IndexState::Error,
            Reason::Index
        );
        Ok(Some(report))
    }

    pub async fn remove(&self, digest: &str) -> Result<(), reqwest::Error> {
        self.http
            .delete(self.document(digest))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub fn search(&self) -> RequestBuilder {
        self.http.post(format!("{}/search", self.base))
    }
}
