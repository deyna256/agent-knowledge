use crate::{App, reads};
use axum::{
    Router,
    extract::Request,
    http::{HeaderMap, StatusCode, request::Parts},
    middleware::{self, Next},
    response::Response,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::*,
    service::RequestContext,
    transport::{
        StreamableHttpService,
        streamable_http_server::{StreamableHttpServerConfig, session::local::LocalSessionManager},
    },
};
use serde_json::Value;
use std::sync::{Arc, LazyLock};

#[derive(Clone)]
struct Tools(App);

static TOOL_LIST: LazyLock<Vec<Tool>> = LazyLock::new(|| {
    let spec: Value = serde_json::from_str(crate::schema::SPEC).expect("bundled OpenAPI");
    [("chunks", "ChunkQuery"), ("graph", "GraphQuery")]
        .into_iter()
        .map(|(name, schema)| {
            let description = spec["paths"][format!("/{name}")]["post"]["description"]
                .as_str()
                .unwrap()
                .to_owned();
            Tool::new(
                name,
                description,
                spec["components"]["schemas"][schema]
                    .as_object()
                    .unwrap()
                    .clone(),
            )
        })
        .collect()
});

impl ServerHandler for Tools {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("Agent Knowledge Base", env!("CARGO_PKG_VERSION")),
        )
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult {
            tools: TOOL_LIST.clone(),
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let name = request.name.as_ref();
        if !matches!(name, "chunks" | "graph") {
            return Err(ErrorData::invalid_params("Unknown tool", None));
        }
        let query = serde_json::from_value(Value::Object(request.arguments.unwrap_or_default()))
            .map_err(|_| ErrorData::invalid_params("Invalid query", None))?;
        let empty = HeaderMap::new();
        let headers = ctx.extensions.get::<Parts>().map_or(&empty, |p| &p.headers);
        let result = match reads::page(&self.0, headers, query, name).await {
            Ok(page) => CallToolResult::structured(page),
            Err(e) => CallToolResult::error(vec![ContentBlock::text(e.to_string())]),
        };
        Ok(result.into())
    }
}

async fn same_origin(request: Request, next: Next) -> Result<Response, StatusCode> {
    if let Some(origin) = request.headers().get("origin") {
        let host = request
            .headers()
            .get("host")
            .and_then(|v| v.to_str().ok())
            .ok_or(StatusCode::FORBIDDEN)?;
        if !["http", "https"]
            .iter()
            .any(|scheme| origin.as_bytes() == format!("{scheme}://{host}").as_bytes())
        {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    Ok(next.run(request).await)
}

pub fn router(api: App) -> Router<App> {
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .disable_allowed_hosts();
    let service = StreamableHttpService::new(
        move || Ok(Tools(api.clone())),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .layer(middleware::from_fn(same_origin))
}
