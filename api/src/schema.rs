use crate::App;
use axum::{Router, http::header, response::Html, routing::get};

pub const SPEC: &str = include_str!("../openapi.json");

pub fn router() -> Router<App> {
    let yaml = get(|| async { ([(header::CONTENT_TYPE, "application/yaml")], SPEC) });
    let docs = get(|| async {
        Html(
            r#"<!doctype html><html lang="en"><meta charset="utf-8"><title>Agent Knowledge Base API</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"><main id="api"><a href="/schema/openapi.json">OpenAPI specification</a></main><script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script><script>SwaggerUIBundle({url:'/schema/openapi.json',dom_id:'#api'})</script></html>"#,
        )
    });
    Router::new()
        .route(
            "/schema/openapi.json",
            get(|| async { ([(header::CONTENT_TYPE, "application/json")], SPEC) }),
        )
        .route("/schema/openapi.yml", yaml.clone())
        .route("/schema/openapi.yaml", yaml)
        .route("/schema", docs.clone())
        .route("/schema/swagger", docs.clone())
        .route("/schema/redoc", docs.clone())
        .route("/schema/rapidoc", docs.clone())
        .route("/schema/elements", docs)
}
