use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    process::{Child, Command},
    time::Duration,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn discovery_schema_and_scoped_calls() -> Result<()> {
    let socket = TcpListener::bind("127.0.0.1:0")?;
    let addr = socket.local_addr()?;
    drop(socket);
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_agent-knowledge"))
            .env("AK_HOST", "127.0.0.1")
            .env("AK_PORT", addr.port().to_string())
            .env("AK_DATABASE_URL", "sqlite://")
            .env("AK_GRAPH_INDEX_URL", "http://127.0.0.1:1")
            .env("AK_CHUNK_INDEX_URL", "http://127.0.0.1:1")
            .spawn()?,
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let base = format!("http://{addr}");
    let spec: Value = tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            ensure!(server.0.try_wait()?.is_none(), "server exited");
            if let Ok(response) = client
                .get(format!("{base}/schema/openapi.json"))
                .send()
                .await
            {
                break Ok::<_, anyhow::Error>(response.error_for_status()?.json().await?);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    let rpc = async |method: &str, mut params: Value| -> Result<Value> {
        let version = "2026-07-28";
        let mut request = client
            .post(format!("{base}/mcp"))
            .header("accept", "application/json, text/event-stream")
            .header("mcp-method", method)
            .header("mcp-protocol-version", version)
            .header("x-material-ids", r#"["lesson"]"#);
        if let Some(name) = params["name"].as_str() {
            request = request.header("mcp-name", name);
        }
        params["_meta"] = json!({"io.modelcontextprotocol/protocolVersion":version,
            "io.modelcontextprotocol/clientCapabilities":{},
            "io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}});
        let response: Value = request
            .json(&json!({"id":1,"jsonrpc":"2.0","method":method,"params":params}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        response
            .get("result")
            .cloned()
            .context("missing RPC result")
    };
    assert!(
        rpc("server/discover", json!({})).await?["capabilities"]
            .get("tools")
            .is_some()
    );
    let result = rpc("tools/list", json!({})).await?;
    let tools = result["tools"].as_array().context("missing tools")?;
    assert_eq!(tools.len(), 2);
    for (name, schema) in [("chunks", "ChunkQuery"), ("graph", "GraphQuery")] {
        let tool = tools
            .iter()
            .find(|t| t["name"] == name)
            .context("missing tool")?;
        assert_eq!(
            tool["inputSchema"]["properties"],
            spec["components"]["schemas"][schema]["properties"]
        );
        assert_eq!(tool["inputSchema"]["required"], json!(["scope"]));
        let call = async |id: &str| {
            rpc(
                "tools/call",
                json!({"name":name,"arguments":{"scope":[id]}}),
            )
            .await
        };
        assert_eq!(
            call("lesson").await?["structuredContent"]["materials"],
            json!([{"id":"lesson","status":"missing"}])
        );
        assert_eq!(call("other").await?["isError"], true);
    }
    Ok(())
}
