use anyhow::{Result, ensure};
use sqlx::{AnyPool, any::AnyPoolOptions};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
pub fn document_limit() -> Result<usize> {
    let bytes = std::env::var("AK_MAX_DOCUMENT_BYTES")
        .unwrap_or_else(|_| "524288000".into())
        .parse::<usize>()?;
    ensure!(
        bytes > 0 && bytes <= isize::MAX as usize / 4,
        "invalid AK_MAX_DOCUMENT_BYTES"
    );
    Ok(bytes)
}

fn connection_url(input: &str) -> Result<String> {
    if input == "sqlite://" || input == "sqlite:///:memory:" {
        return Ok("sqlite::memory:".into());
    }
    if let Some(path) = input.strip_prefix("sqlite:///") {
        let (file, options) = path.split_once('?').unwrap_or((path, ""));
        let path = std::path::absolute(file)?;
        let mut url = reqwest::Url::from_file_path(path)
            .map_err(|_| anyhow::anyhow!("Invalid SQLite path"))?;
        if !options.is_empty() {
            url.set_query(Some(options));
        }
        if !url.query_pairs().any(|(key, _)| key == "mode") {
            url.query_pairs_mut().append_pair("mode", "rwc");
        }
        return Ok(url.as_str().replacen("file:", "sqlite:", 1));
    }
    let url = input.replacen("postgresql+psycopg://", "postgresql://", 1);
    ensure!(
        url.starts_with("postgresql://") || url.starts_with("postgres://"),
        "Expected a PostgreSQL or SQLite catalog URL"
    );
    // SQLAlchemy permits the authority's host to be omitted for Unix sockets.
    Ok(url.replacen("@/", "@localhost/", 1))
}

pub async fn database(input: &str) -> Result<AnyPool> {
    sqlx::any::install_default_drivers();
    let pool = AnyPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect(&connection_url(input)?)
        .await?;
    Ok(pool)
}

#[derive(Default)]
pub struct DigestLocks(Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>);
impl DigestLocks {
    pub fn for_digest(&self, hash: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.0.lock().unwrap();
        if let Some(lock) = locks.get(hash).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(hash.into(), Arc::downgrade(&lock));
        lock
    }
}
