use super::{Error, model::Fact};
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
    Ok(db)
}
pub async fn publish(db: &AnyPool, hash: &str, file: std::fs::File) -> Result<(), Error> {
    let mut tx = db.begin().await?;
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
        assert!(publish(&db, "key", file).await.is_err());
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
