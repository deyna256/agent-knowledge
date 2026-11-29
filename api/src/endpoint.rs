use anyhow::{Result, ensure};
use reqwest::{Client, RequestBuilder, Url, header};
use std::{env, time::Duration};

use crate::payload::Payload;

pub struct Endpoint {
    base: String,
    http: Client,
}

impl Endpoint {
    pub fn configured(url_key: &str, token_key: &str) -> Result<Self> {
        let url: Url = env::var(url_key)?.parse()?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "invalid index URL in {url_key}"
        );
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

    pub async fn replace(&self, digest: &str, payload: &Payload) -> Result<()> {
        payload.replace(&self.http, &self.document(digest)).await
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
