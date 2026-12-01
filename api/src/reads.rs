use crate::{App, Error, Service, bad};
use axum::http::HeaderMap;
use axum::{Json, extract::State, http::StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

#[derive(Deserialize, Default)]
pub struct Query {
    scope: Vec<String>,
    query: Option<String>,
    node: Option<String>,
    sha256: Option<String>,
    fragment: Option<usize>,
    cursor: Option<String>,
}
fn selected(headers: &HeaderMap, ids: &[String]) -> Result<(), Error> {
    let allowed: HashSet<String> = match headers.get("x-material-ids") {
        Some(h) => serde_json::from_slice(h.as_bytes()).map_err(|_| bad())?,
        None => HashSet::new(),
    };
    if ids.iter().any(|id| !allowed.contains(id)) {
        return Err(Error(StatusCode::FORBIDDEN));
    }
    Ok(())
}
fn generations(materials: &[Value]) -> Vec<Value> {
    materials
        .iter()
        .map(|m| {
            json!([
                m["id"],
                m["sha256"],
                m["index_key"],
                m["status"],
                m["updated_at"],
                m["diagnostics"]["job"]
            ])
        })
        .collect()
}
pub async fn page(s: &Service, headers: &HeaderMap, q: Query, kind: &str) -> Result<Value, Error> {
    selected(headers, &q.scope)?;
    let graph = kind == "graph";
    let materials = s.catalog.states(&q.scope).await?;
    let mut hashes = Vec::new();
    for m in &materials {
        if (m["status"] == "ready" || m["status"] == "partial")
            && !hashes.contains(&&m["index_key"])
        {
            hashes.push(&m["index_key"]);
        }
    }
    let selector = if graph { &q.node } else { &q.query };
    let sig = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(kind, selector, generations(&materials))).unwrap())
    );
    let sig = &sig[..24];
    let size = if !graph && selector.is_some() { 5 } else { 20 };
    let mut offset = 0usize;
    let mut limit = size + 1;
    if let Some(token) = &q.cursor {
        let (prefix, value) = token.split_once(':').ok_or_else(bad)?;
        if prefix != sig || value.len() > 9 || !value.bytes().all(|b| b.is_ascii_digit()) {
            return Err(bad());
        }
        offset = value.parse().map_err(|_| bad())?;
    }
    if let Some(pos) = q.fragment {
        if graph || q.query.is_some() || q.cursor.is_some() || q.scope.len() != 1 {
            return Err(bad());
        }
        offset = pos.saturating_sub(1);
        limit = pos.checked_add(4).ok_or_else(bad)? - offset;
        if q.sha256.as_ref().is_some_and(|h| {
            !materials
                .iter()
                .any(|m| m["sha256"].as_str() == Some(h) && hashes.contains(&&m["index_key"]))
        }) {
            hashes.clear();
        }
    } else if q.sha256.is_some() {
        return Err(bad());
    }
    let logical: Vec<String> = hashes
        .iter()
        .map(|hash| hash.as_str().unwrap().to_owned())
        .collect();
    let keys = s.catalog.index_keys(&logical).await?;
    let backend = if graph { &s.graph } else { &s.chunks };
    let mut hits: Vec<Value> = if hashes.is_empty() {
        vec![]
    } else {
        let mut request =
            json!({"hashes":keys.keys().collect::<Vec<_>>(),"offset":offset,"limit":limit});
        request[if graph { "node" } else { "query" }] = json!(selector);
        backend
            .search()
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?
    };
    let mut cursor = None;
    if let Some(pos) = q.fragment {
        if !hits
            .iter()
            .any(|h| h["position"].as_u64() == Some(pos as u64))
        {
            hits.clear();
        }
    } else if hits.len() > size {
        hits.truncate(size);
        cursor = Some(format!("{sig}:{}", offset + size));
    }
    let items = hits
        .into_iter()
        .map(|mut hit| {
            let hash = hit["sha256"]
                .as_str()
                .and_then(|key| keys.get(key))
                .ok_or(Error(StatusCode::BAD_GATEWAY))?;
            hit["sha256"] = json!(hash);
            cited_item(hit, &materials, graph)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if generations(&materials) != generations(&s.catalog.states(&q.scope).await?) {
        return Err(bad());
    }
    Ok(json!({"items":items,"materials":materials,"next_cursor":cursor}))
}
fn cited_item(hit: Value, materials: &[Value], graph: bool) -> Result<Value, Error> {
    let hash = &hit["sha256"];
    let field = |name: &str| hit[name].as_u64().ok_or(Error(StatusCode::BAD_GATEWAY));
    let (mut item, first, last) = if graph {
        (
            json!({"source":hit["source"],"target":hit["target"],"description":hit["description"]}),
            field("first")?,
            field("last")?,
        )
    } else {
        let pos = field("position")?;
        (
            json!({"text":hit["text"],"section":hit["section"]}),
            pos,
            pos,
        )
    };
    let aliases: Vec<_> = materials
        .iter()
        .filter(|m| (m["status"] == "ready" || m["status"] == "partial") && m["index_key"] == *hash)
        .collect();
    if aliases.is_empty() {
        return Err(Error(StatusCode::BAD_GATEWAY));
    }
    let mut refs = vec![];
    for pos in first..=last {
        for m in &aliases {
            refs.push(json!({"sha256":m["sha256"],"fragment":pos,"id":m["id"]}));
        }
    }
    item["references"] = Value::Array(refs);
    Ok(item)
}
#[derive(Serialize)]
pub struct ToolView {
    content: String,
    structured_content: Value,
    is_error: bool,
    meta: Option<Value>,
}

fn view(page: Value) -> Json<ToolView> {
    Json(ToolView {
        content: page.to_string(),
        structured_content: page,
        is_error: false,
        meta: None,
    })
}
pub async fn http_chunks(
    State(s): State<App>,
    h: HeaderMap,
    Json(q): Json<Query>,
) -> Result<Json<ToolView>, Error> {
    Ok(view(page(&s, &h, q, "chunks").await?))
}
pub async fn http_graph(
    State(s): State<App>,
    h: HeaderMap,
    Json(q): Json<Query>,
) -> Result<Json<ToolView>, Error> {
    Ok(view(page(&s, &h, q, "graph").await?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_follow_material_generation_without_progress_noise() {
        let original = json!({"id":"lesson","sha256":"hash","index_key":"hash","status":"processing","updated_at":"stamp","diagnostics":{"job":"job","stage":"source","reason":null,"indexes":{"graph":{"windows":{"completed":null}}}}});
        let stable = generations(std::slice::from_ref(&original));
        let mut progress = original.clone();
        progress["diagnostics"]["stage"] = json!("graph");
        progress["diagnostics"]["reason"] = json!("input");
        progress["diagnostics"]["indexes"]["graph"]["windows"]["completed"] = json!(3);
        assert_eq!(stable, generations(&[progress]));
        for key in ["id", "sha256", "status", "updated_at"] {
            let mut changed = original.clone();
            changed[key] = json!("changed");
            assert_ne!(stable, generations(&[changed]));
        }
        let mut changed = original;
        changed["diagnostics"]["job"] = json!("next-job");
        assert_ne!(stable, generations(&[changed]));
    }

    #[test]
    fn only_ready_selected_aliases_are_cited() -> Result<(), Error> {
        let selected = [
            json!({"id":"one","status":"ready","sha256":"a","index_key":"a"}),
            json!({"id":"missing","status":"missing"}),
            json!({"id":"pending","status":"processing","sha256":"a","index_key":"a"}),
            json!({"id":"copy","status":"ready","sha256":"a","index_key":"a"}),
        ];
        let mut hit =
            json!({"source":"A","target":"B","sha256":"a","index_key":"a","first":2,"last":3});
        let refs = &cited_item(hit.clone(), &selected, true)?["references"];
        assert_eq!(
            *refs,
            json!([
                {"id":"one","sha256":"a","fragment":2},{"id":"copy","sha256":"a","fragment":2},
                {"id":"one","sha256":"a","fragment":3},{"id":"copy","sha256":"a","fragment":3}
            ])
        );
        hit["sha256"] = json!("unselected");
        assert!(cited_item(hit, &selected, true).is_err());
        Ok(())
    }
}
