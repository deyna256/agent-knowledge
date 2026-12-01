use super::{Error, model::Fact};
use agent_knowledge::diagnostics::{
    DiagnosticPage, GraphReport, IndexState, Reason, SkippedWindow,
};
use serde::Deserialize;
use sqlx::{AnyPool, Row};
use std::io::{BufRead, BufReader};

#[derive(Deserialize)]
pub struct Search {
    pub hashes: Vec<String>,
    pub node: Option<String>,
    pub offset: i64,
    pub limit: i64,
}
#[derive(serde::Serialize)]
pub struct Hit {
    sha256: String,
    #[serde(flatten)]
    fact: Fact,
}

pub async fn open(url: &str) -> anyhow::Result<AnyPool> {
    let db = agent_knowledge::database(url).await?;
    sqlx::query("CREATE TABLE IF NOT EXISTS facts (hash VARCHAR(64) NOT NULL, pos INTEGER NOT NULL, source VARCHAR NOT NULL, target VARCHAR, description VARCHAR NOT NULL, last_pos INTEGER)").execute(&db).await?;
    sqlx::query("CREATE INDEX IF NOT EXISTS ix_facts_hash ON facts(hash)")
        .execute(&db)
        .await?;
    for ddl in [
        "CREATE TABLE IF NOT EXISTS graph_reports (hash VARCHAR(64) PRIMARY KEY, job VARCHAR NOT NULL, report VARCHAR NOT NULL)",
        "CREATE TABLE IF NOT EXISTS graph_skips (hash VARCHAR(64) NOT NULL, job VARCHAR NOT NULL, first_pos INTEGER NOT NULL, last_pos INTEGER NOT NULL, reason VARCHAR NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(hash,first_pos))",
    ] {
        sqlx::query(ddl).execute(&db).await?;
    }
    Ok(db)
}
pub async fn publish(
    db: &AnyPool,
    hash: &str,
    file: std::fs::File,
    skips: std::fs::File,
    report: &GraphReport,
) -> Result<(), Error> {
    let mut tx = db.begin().await?;
    if report.result.state != IndexState::Error {
        sqlx::query("DELETE FROM facts WHERE hash=$1")
            .bind(hash)
            .execute(&mut *tx)
            .await?;
        let mut lines = BufReader::new(file).lines();
        loop {
            let mut rows = Vec::new();
            let mut bytes = 0;
            while rows.len() < 128 && bytes < 64 * 1024 {
                let Some(line) = lines.next() else { break };
                let line = line?;
                bytes += line.len();
                rows.push(serde_json::from_str::<Fact>(&line).map_err(|_| Error::Storage)?);
            }
            if rows.is_empty() {
                break;
            }
            let values = (0..rows.len())
                .map(|i| {
                    let n = 5 * i + 2;
                    format!("($1,${n},${},${},${},${})", n + 1, n + 2, n + 3, n + 4)
                })
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "INSERT INTO facts (hash,pos,last_pos,source,target,description) VALUES {values}"
            );
            let mut q = sqlx::query(&sql).bind(hash);
            for f in rows {
                q = q
                    .bind(f.first)
                    .bind(f.last)
                    .bind(f.source)
                    .bind(f.target)
                    .bind(f.description);
            }
            q.execute(&mut *tx).await?;
        }
    }
    sqlx::query("DELETE FROM graph_skips WHERE hash=$1")
        .bind(hash)
        .execute(&mut *tx)
        .await?;
    for line in BufReader::new(skips).lines() {
        let row: SkippedWindow = serde_json::from_str(&line?).map_err(|_| Error::Storage)?;
        sqlx::query("INSERT INTO graph_skips VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(hash)
            .bind(&report.job)
            .bind(row.first)
            .bind(row.last)
            .bind(serde_json::to_string(&row.reason).map_err(|_| Error::Storage)?)
            .bind(row.attempts as i32)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("INSERT INTO graph_reports VALUES ($1,$2,$3) ON CONFLICT(hash) DO UPDATE SET job=excluded.job,report=excluded.report")
        .bind(hash).bind(&report.job).bind(serde_json::to_string(report).map_err(|_| Error::Storage)?)
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn report(db: &AnyPool, hash: &str, job: &str) -> Result<Option<GraphReport>, Error> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT report FROM graph_reports WHERE hash=$1 AND job=$2")
            .bind(hash)
            .bind(job)
            .fetch_optional(db)
            .await?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(|_| Error::Storage))
        .transpose()
}

pub async fn page(
    db: &AnyPool,
    hash: &str,
    report: GraphReport,
    cursor: Option<&str>,
) -> Result<DiagnosticPage, Error> {
    let after: i32 = match cursor {
        Some(token) => {
            let (job, position) = token.split_once(':').ok_or(Error::Input)?;
            if job != report.job {
                return Err(Error::Input);
            }
            let position: i32 = position.parse().map_err(|_| Error::Input)?;
            if position < 0 {
                return Err(Error::Input);
            }
            position
        }
        None => -1,
    };
    if report.result.state == IndexState::Processing {
        return Ok(DiagnosticPage {
            job: report.job.clone(),
            report,
            items: Vec::new(),
            next_cursor: None,
        });
    }
    let mut tx = db.begin().await?;
    let generation: Option<String> =
        sqlx::query_scalar("SELECT job FROM graph_reports WHERE hash=$1")
            .bind(hash)
            .fetch_optional(&mut *tx)
            .await?;
    if generation.as_deref() != Some(&report.job) {
        return Err(Error::Input);
    }
    let rows = sqlx::query("SELECT first_pos,last_pos,reason,attempts FROM graph_skips WHERE hash=$1 AND job=$2 AND first_pos>$3 ORDER BY first_pos LIMIT 101")
        .bind(hash).bind(&report.job).bind(after).fetch_all(&mut *tx).await?;
    let mut items = rows
        .into_iter()
        .map(|row| {
            let reason: String = row.try_get("reason")?;
            Ok(SkippedWindow {
                first: row.try_get("first_pos")?,
                last: row.try_get("last_pos")?,
                reason: serde_json::from_str(&reason).map_err(|_| Error::Storage)?,
                attempts: row.try_get::<i32, _>("attempts")? as u32,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let generation: Option<String> =
        sqlx::query_scalar("SELECT job FROM graph_reports WHERE hash=$1")
            .bind(hash)
            .fetch_optional(&mut *tx)
            .await?;
    if generation.as_deref() != Some(&report.job) {
        return Err(Error::Input);
    }
    tx.commit().await?;
    let next_cursor = if items.len() > 100 {
        items.truncate(100);
        Some(format!("{}:{}", report.job, items.last().unwrap().first))
    } else {
        None
    };
    Ok(DiagnosticPage {
        job: report.job.clone(),
        report,
        items,
        next_cursor,
    })
}

pub async fn rollback(db: &AnyPool, hash: &str, job: &str) -> Result<GraphReport, Error> {
    let mut tx = db.begin().await?;
    let raw: Option<String> = sqlx::query_scalar("SELECT report FROM graph_reports WHERE hash=$1")
        .bind(hash)
        .fetch_optional(&mut *tx)
        .await?;
    let mut report = match raw {
        Some(raw) => serde_json::from_str::<GraphReport>(&raw).map_err(|_| Error::Storage)?,
        None => {
            let mut report = GraphReport::started(job.to_owned());
            report.result.windows = Default::default();
            report
        }
    };
    if report.job != job {
        return Err(Error::Input);
    }
    if report.result.state != IndexState::Error {
        sqlx::query("DELETE FROM facts WHERE hash=$1")
            .bind(hash)
            .execute(&mut *tx)
            .await?;
        report.result.state = IndexState::Error;
        report.result.reason = Some(Reason::RolledBack);
        sqlx::query("INSERT INTO graph_reports VALUES ($1,$2,$3) ON CONFLICT(hash) DO UPDATE SET report=excluded.report")
            .bind(hash).bind(job).bind(serde_json::to_string(&report).map_err(|_| Error::Storage)?)
            .execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(report)
}

pub async fn remove(db: &AnyPool, hash: &str) -> Result<(), Error> {
    let mut tx = db.begin().await?;
    for table in ["facts", "graph_reports", "graph_skips"] {
        sqlx::query(&format!("DELETE FROM {table} WHERE hash=$1"))
            .bind(hash)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn search(db: &AnyPool, s: Search) -> Result<Vec<Hit>, Error> {
    if s.offset < 0 || s.limit < 1 {
        return Err(Error::Input);
    }
    if s.hashes.is_empty() {
        return Ok(Vec::new());
    }
    let n = s.hashes.len();
    let slots = (1..=n)
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(",");
    let filter = if s.node.is_some() {
        format!(" AND (source=${0} OR target=${0})", n + 1)
    } else {
        String::new()
    };
    let limit = n + usize::from(s.node.is_some()) + 1;
    let sql=format!("SELECT hash,pos,COALESCE(last_pos,pos) AS last,source,target,description FROM facts WHERE hash IN ({slots}){filter}
        ORDER BY source,target ASC NULLS FIRST,hash,pos,COALESCE(last_pos,pos),description LIMIT ${limit} OFFSET ${}",limit+1);
    let mut q = sqlx::query(&sql);
    for h in s.hashes {
        q = q.bind(h)
    }
    if let Some(node) = s.node {
        q = q.bind(node)
    }
    q.bind(s.limit)
        .bind(s.offset)
        .fetch_all(db)
        .await?
        .into_iter()
        .map(|r| {
            Ok(Hit {
                sha256: r.try_get("hash")?,
                fact: Fact {
                    source: r.try_get("source")?,
                    target: r.try_get("target")?,
                    description: r.try_get("description")?,
                    first: r.try_get("pos")?,
                    last: r.try_get("last")?,
                },
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, Write};
    #[tokio::test]
    async fn rollback_after_a_staged_batch_preserves_the_previous_graph() {
        let db = open("sqlite://").await.unwrap();
        sqlx::query("INSERT INTO facts(hash,pos,source,description) VALUES ('key',1,'Old','text')")
            .execute(&db)
            .await
            .unwrap();
        let mut file = tempfile::tempfile().unwrap();
        for _ in 0..128 {
            writeln!(
                file,
                r#"{{"source":"NEW","target":null,"description":"new","first":0,"last":1}}"#
            )
            .unwrap();
        }
        writeln!(file, "invalid row").unwrap();
        file.rewind().unwrap();
        let mut report = GraphReport::started("test".into());
        report.result.state = IndexState::Complete;
        assert!(
            publish(&db, "key", file, tempfile::tempfile().unwrap(), &report)
                .await
                .is_err()
        );
        let rows = search(
            &db,
            Search {
                hashes: vec!["key".into()],
                node: Some("Old".into()),
                offset: 0,
                limit: 10,
            },
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fact.last, 1);
    }
}
