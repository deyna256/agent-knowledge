use crate::{Error, bad};
use agent_knowledge::diagnostics::{Diagnostics, Reason, Stage};
use anyhow::Result;
use axum::http::StatusCode;
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::{AnyConnection, AnyPool, Connection, Row};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct Catalog(AnyPool);

impl Catalog {
    pub async fn open(input: &str) -> Result<Self> {
        let pool = agent_knowledge::database(input).await?;
        let mut tx = pool.begin().await?;
        for ddl in [
            "CREATE TABLE IF NOT EXISTS contents (hash VARCHAR(64) PRIMARY KEY, state VARCHAR NOT NULL, job VARCHAR NOT NULL, issues VARCHAR NOT NULL, updated VARCHAR NOT NULL)",
            "CREATE TABLE IF NOT EXISTS bindings (id VARCHAR PRIMARY KEY, hash VARCHAR(64) NOT NULL REFERENCES contents(hash))",
            "CREATE INDEX IF NOT EXISTS ix_bindings_hash ON bindings(hash)",
            "CREATE TABLE IF NOT EXISTS indexing_diagnostics (hash VARCHAR(64) PRIMARY KEY, job VARCHAR NOT NULL, report VARCHAR NOT NULL)",
        ] {
            sqlx::query(ddl).execute(&mut *tx).await?;
        }
        sqlx::query(
            "UPDATE contents SET state='error', issues=$1, updated=$2 WHERE state='processing'",
        )
        .bind(r#"["Indexing interrupted. Retry upload."]"#)
        .bind(Utc::now().to_rfc3339())
        .execute(&mut *tx)
        .await?;
        let legacy=sqlx::query("SELECT c.hash,c.job FROM contents c LEFT JOIN indexing_diagnostics d ON c.hash=d.hash WHERE d.hash IS NULL AND c.state='ready'").fetch_all(&mut *tx).await?;
        for row in legacy {
            let job: String = row.try_get("job")?;
            let mut report = Diagnostics::queued(job.clone());
            report.stage = Stage::Done;
            report.indexes.graph.state = agent_knowledge::diagnostics::IndexState::Complete;
            report.indexes.chunks.state = agent_knowledge::diagnostics::IndexState::Complete;
            sqlx::query("INSERT INTO indexing_diagnostics VALUES ($1,$2,$3)")
                .bind(row.try_get::<String, _>("hash")?)
                .bind(job)
                .bind(serde_json::to_string(&report)?)
                .execute(&mut *tx)
                .await?;
        }
        let interrupted = sqlx::query("SELECT d.hash,d.job,d.report FROM indexing_diagnostics d JOIN contents c ON c.hash=d.hash WHERE c.state='error'").fetch_all(&mut *tx).await?;
        for row in interrupted {
            let raw: String = row.try_get("report")?;
            let mut report: Diagnostics = serde_json::from_str(&raw)?;
            if !matches!(report.stage, Stage::Done | Stage::Error) {
                for index in [&mut report.indexes.graph, &mut report.indexes.chunks] {
                    if index.state == agent_knowledge::diagnostics::IndexState::Processing {
                        index.state = agent_knowledge::diagnostics::IndexState::Error;
                        index.reason = Some(Reason::Interrupted);
                    }
                }
                report.stage = Stage::Error;
                report.reason = Some(Reason::Interrupted);
                sqlx::query("UPDATE indexing_diagnostics SET report=$1 WHERE hash=$2 AND job=$3")
                    .bind(serde_json::to_string(&report)?)
                    .bind(row.try_get::<String, _>("hash")?)
                    .bind(row.try_get::<String, _>("job")?)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(Self(pool))
    }

    pub async fn bind(&self, id: &str, hash: &str) -> Result<(Value, Option<String>), Error> {
        let mut tx = self.0.begin().await?;
        let bound: Option<String> = sqlx::query_scalar("SELECT hash FROM bindings WHERE id=$1")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
        if bound.as_deref().is_some_and(|old| old != hash) {
            return Err(Error(StatusCode::CONFLICT));
        }
        let job = Uuid::new_v4().simple().to_string();
        let started = sqlx::query(
            "INSERT INTO contents(hash, state, job, issues, updated)
             VALUES($1,'processing',$2,'[]',$3)
             ON CONFLICT(hash) DO UPDATE SET state='processing', job=excluded.job,
               issues='[]', updated=excluded.updated WHERE contents.state='error'",
        )
        .bind(hash)
        .bind(&job)
        .bind(Utc::now().to_rfc3339())
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        if started {
            sqlx::query("INSERT INTO indexing_diagnostics VALUES ($1,$2,$3) ON CONFLICT(hash) DO UPDATE SET job=excluded.job,report=excluded.report")
                .bind(hash).bind(&job).bind(serde_json::to_string(&Diagnostics::queued(job.clone())).expect("diagnostics serialize"))
                .execute(&mut *tx).await?;
        }
        if bound.is_none() {
            sqlx::query("INSERT INTO bindings(id, hash) VALUES($1,$2)")
                .bind(id)
                .bind(hash)
                .execute(&mut *tx)
                .await?;
        }
        let mut row = select_states(&mut tx, &[id]).await?.remove(0);
        row["duplicate"] = json!(!started);
        tx.commit().await?;
        Ok((row, started.then_some(job)))
    }

    pub async fn status_by_hash(&self, hash: &str) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT state FROM contents c WHERE c.hash=$1 AND EXISTS (SELECT 1 FROM bindings b WHERE b.hash=c.hash)")
            .bind(hash)
            .fetch_optional(&self.0)
            .await
    }

    pub async fn states(&self, ids: &[String]) -> Result<Vec<Value>, Error> {
        if ids.iter().any(|id| id.trim().is_empty()) {
            return Err(bad());
        }
        let mut seen = HashSet::new();
        let ids: Vec<_> = ids
            .iter()
            .map(String::as_str)
            .filter(|id| seen.insert(*id))
            .collect();
        let mut db = self.0.acquire().await?;
        let mut tx = db.begin().await?;
        let mut rows = Vec::with_capacity(ids.len());
        for batch in ids.chunks(500) {
            rows.extend(select_states(&mut tx, batch).await?);
        }
        tx.commit().await?;
        Ok(rows)
    }

    pub async fn current(&self, hash: &str, job: &str) -> Result<bool, sqlx::Error> {
        Ok(
            sqlx::query("SELECT 1 FROM contents WHERE hash=$1 AND job=$2")
                .bind(hash)
                .bind(job)
                .fetch_optional(&self.0)
                .await?
                .is_some(),
        )
    }

    #[cfg(test)]
    pub async fn finish(&self, hash: &str, job: &str, success: bool) -> Result<(), sqlx::Error> {
        let (state, issues) = if success {
            ("ready", "[]")
        } else {
            ("error", r#"["Source or index failed"]"#)
        };
        sqlx::query("UPDATE contents SET state=$1, issues=$2, updated=$3 WHERE hash=$4 AND job=$5")
            .bind(state)
            .bind(issues)
            .bind(Utc::now().to_rfc3339())
            .bind(hash)
            .bind(job)
            .execute(&self.0)
            .await?;
        Ok(())
    }

    pub async fn save(
        &self,
        hash: &str,
        report: &Diagnostics,
        state: Option<&str>,
    ) -> Result<(), sqlx::Error> {
        let mut tx = self.0.begin().await?;
        sqlx::query("UPDATE indexing_diagnostics SET report=$1 WHERE hash=$2 AND job=$3 AND EXISTS (SELECT 1 FROM contents WHERE hash=$2 AND job=$3)")
            .bind(serde_json::to_string(report).expect("diagnostics serialize")).bind(hash).bind(&report.job).execute(&mut *tx).await?;
        if let Some(state) = state {
            let issues = if state == "error" {
                r#"["Source or index failed"]"#
            } else {
                "[]"
            };
            sqlx::query(
                "UPDATE contents SET state=$1,issues=$2,updated=$3 WHERE hash=$4 AND job=$5",
            )
            .bind(state)
            .bind(issues)
            .bind(Utc::now().to_rfc3339())
            .bind(hash)
            .bind(&report.job)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await
    }

    pub async fn diagnostics(&self, hash: &str) -> Result<Option<Diagnostics>, sqlx::Error> {
        let raw:Option<String>=sqlx::query_scalar("SELECT d.report FROM indexing_diagnostics d JOIN contents c ON d.hash=c.hash AND d.job=c.job WHERE d.hash=$1 AND EXISTS (SELECT 1 FROM bindings WHERE hash=$1)")
            .bind(hash).fetch_optional(&self.0).await?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(|e| sqlx::Error::Decode(Box::new(e))))
            .transpose()
    }

    pub async fn unbind(&self, id: &str) -> Result<Option<String>, sqlx::Error> {
        let mut tx = self.0.begin().await?;
        let hash: Option<String> =
            sqlx::query_scalar("DELETE FROM bindings WHERE id=$1 RETURNING hash")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        let orphan = if let Some(hash) = hash {
            let cancelled = sqlx::query("UPDATE contents SET job='', state='error' WHERE hash=$1 AND NOT EXISTS (SELECT 1 FROM bindings WHERE hash=$1)")
                .bind(&hash).execute(&mut *tx).await?.rows_affected() > 0;
            cancelled.then_some(hash)
        } else {
            None
        };
        tx.commit().await?;
        Ok(orphan)
    }

    pub async fn orphan(&self, hash: &str) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query("SELECT 1 FROM contents WHERE hash=$1 AND NOT EXISTS (SELECT 1 FROM bindings WHERE hash=$1)")
            .bind(hash).fetch_optional(&self.0).await?.is_some())
    }

    pub async fn orphan_page(&self, after: &str) -> Result<Vec<String>, sqlx::Error> {
        // Repeat the lower bound so PostgreSQL does not rescan earlier bindings.
        sqlx::query_scalar("SELECT c.hash FROM contents c WHERE c.hash > $1 AND NOT EXISTS (SELECT 1 FROM bindings b WHERE b.hash = c.hash AND b.hash > $1) ORDER BY c.hash LIMIT 256")
            .bind(after)
            .fetch_all(&self.0)
            .await
    }

    pub async fn forget_orphan(&self, hash: &str) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM indexing_diagnostics WHERE hash=$1 AND NOT EXISTS (SELECT 1 FROM bindings WHERE hash=$1)")
            .bind(hash).execute(&self.0).await?;
        sqlx::query("DELETE FROM contents WHERE hash=$1 AND NOT EXISTS (SELECT 1 FROM bindings WHERE hash=$1)")
            .bind(hash).execute(&self.0).await?;
        Ok(())
    }
}

async fn select_states(db: &mut AnyConnection, ids: &[&str]) -> Result<Vec<Value>, Error> {
    let slots = (1..=ids.len())
        .map(|n| format!("${n}"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT id, c.hash, state, issues, updated, d.report FROM bindings JOIN contents c USING(hash) LEFT JOIN indexing_diagnostics d ON d.hash=c.hash AND d.job=c.job WHERE id IN ({slots})"
    );
    let mut query = sqlx::query(&sql);
    for id in ids {
        query = query.bind(*id);
    }
    let mut states = HashMap::new();
    for row in query.fetch_all(db).await? {
        let id = row.try_get::<String, _>("id")?;
        let issues: Vec<String> = serde_json::from_str(row.try_get::<&str, _>("issues")?)
            .map_err(|_| Error(StatusCode::INTERNAL_SERVER_ERROR))?;
        let mut view = json!({"id":id,"sha256":row.try_get::<&str,_>("hash")?,"status":row.try_get::<&str,_>("state")?,
            "issues":issues,"updated_at":row.try_get::<&str,_>("updated")?});
        if let Some(raw) = row.try_get::<Option<String>, _>("report")? {
            view["diagnostics"] =
                serde_json::from_str(&raw).map_err(|_| Error(StatusCode::INTERNAL_SERVER_ERROR))?;
        }
        states.insert(id, view);
    }
    Ok(ids
        .iter()
        .map(|id| {
            states
                .remove(*id)
                .unwrap_or_else(|| json!({"id":id,"status":"missing"}))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn duplicates_share_jobs_and_only_the_last_removal_releases_content() -> Result<()> {
        let db = Catalog::open("sqlite://").await?;
        let (row, job) = db.bind("lesson", "hash").await?;
        assert_eq!(row["duplicate"], false);
        let (copy, duplicate_job) = db.bind("copy", "hash").await?;
        assert_eq!(copy["duplicate"], true);
        assert!(duplicate_job.is_none());
        assert_eq!(
            db.bind("copy", "other").await.unwrap_err().0,
            StatusCode::CONFLICT
        );
        db.finish("hash", &job.unwrap(), true).await?;
        assert_eq!(db.bind("copy", "hash").await?.0["status"], "ready");
        assert!(db.unbind("lesson").await?.is_none());
        assert_eq!(db.status_by_hash("hash").await?.as_deref(), Some("ready"));
        assert_eq!(db.unbind("copy").await?.as_deref(), Some("hash"));
        assert!(db.unbind("copy").await?.is_none());
        assert_eq!(db.status_by_hash("hash").await?, None);
        db.forget_orphan("hash").await?;
        assert!(db.orphan_page("").await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_diagnostics_reset_without_old_job_updates() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite:///{}/state.db", dir.path().display());
        let db = Catalog::open(&url).await?;
        let (_, job) = db.bind("lesson", "hash").await?;
        let mut report = Diagnostics::queued(job.unwrap());
        report.stage = Stage::Graph;
        report.indexes.graph.state = agent_knowledge::diagnostics::IndexState::Processing;
        db.save("hash", &report, None).await?;
        drop(db);
        let db = Catalog::open(&url).await?;
        let interrupted = db.diagnostics("hash").await?.unwrap();
        assert_eq!(interrupted.reason, Some(Reason::Interrupted));
        assert_eq!(
            interrupted.indexes.graph.state,
            agent_knowledge::diagnostics::IndexState::Error
        );
        assert_eq!(interrupted.indexes.graph.reason, Some(Reason::Interrupted));
        assert_eq!(
            interrupted.indexes.chunks.state,
            agent_knowledge::diagnostics::IndexState::Queued
        );
        let (_, new_job) = db.bind("lesson", "hash").await?;
        db.save("hash", &report, Some("ready")).await?;
        let reset = db.diagnostics("hash").await?.unwrap();
        assert_eq!(Some(reset.job), new_job);
        assert_eq!(reset.stage, Stage::Queued);
        assert!(reset.indexes.graph.windows.total.is_none());
        assert_eq!(
            db.status_by_hash("hash").await?.as_deref(),
            Some("processing")
        );
        Ok(())
    }

    #[tokio::test]
    async fn restart_invalidates_an_interrupted_job_and_accepts_a_retry() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let url = format!("sqlite:///{}/state.db", dir.path().display());
        let db = Catalog::open(&url).await?;
        let (_, old_job) = db.bind("lesson", "hash").await?;
        drop(db);
        let db = Catalog::open(&url).await?;
        assert_eq!(db.states(&["lesson".into()]).await?[0]["status"], "error");
        let (_, new_job) = db.bind("lesson", "hash").await?;
        db.finish("hash", &old_job.unwrap(), true).await?;
        assert_eq!(
            db.states(&["lesson".into()]).await?[0]["status"],
            "processing"
        );
        db.finish("hash", &new_job.unwrap(), true).await?;
        assert_eq!(db.states(&["lesson".into()]).await?[0]["status"], "ready");
        Ok(())
    }

    #[tokio::test]
    async fn orphan_pages_release_the_connection_and_preserve_bindings() -> Result<()> {
        let db = Catalog::open("sqlite://").await?;
        let mut tx = db.0.begin().await?;
        for i in 0..600 {
            sqlx::query("INSERT INTO contents VALUES ($1,'error','','[]','')")
                .bind(format!("{i:064x}"))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        db.bind("live", &format!("{:064x}", 0)).await?;
        let mut after = String::new();
        let mut seen = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let page = db.orphan_page(&after).await?;
                assert!(page.len() <= 256);
                let Some(last) = page.last() else { break };
                after.clone_from(last);
                for hash in page {
                    db.forget_orphan(&hash).await?;
                    seen.push(hash);
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        assert_eq!(
            seen,
            (1..600).map(|i| format!("{i:064x}")).collect::<Vec<_>>()
        );
        assert_eq!(
            db.states(&["live".into()]).await?[0]["status"],
            "processing"
        );
        Ok(())
    }
}
