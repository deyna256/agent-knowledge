import hashlib
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from native_server import native_server, wait_states
from test_external import graph_server, serve

from agent_knowledge_base.backends.tantivy import TantivyChunkIndex
from agent_knowledge_base.index_service import create_chunks_app


@pytest.fixture
def score(request):
    return getattr(request, "param", None)


@pytest.fixture
def api(tmp_path, monkeypatch, score):
    db = f"sqlite:///{tmp_path / 'catalog.db'}"
    monkeypatch.setenv("AK_DATABASE_URL", db)
    monkeypatch.setenv("AK_SOURCES_DIR", str(tmp_path))
    with (
        serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "chunks", score))) as chunks,
        graph_server(db) as graph,
    ):
        monkeypatch.setenv("AK_CHUNK_INDEX_URL", chunks)
        monkeypatch.setenv("AK_GRAPH_INDEX_URL", graph)
        with native_server() as client:
            yield client


def test_http_management(tmp_path, api):
    text = b"# Optics\n\nA prism separates light."
    (tmp_path / "lesson.md").write_bytes(text)
    upload = {"sha256": hashlib.sha256(text).hexdigest(), "source_ref": "lesson.md"}
    scope = {"scope": ["lesson"]}
    assert api.put("/materials/lesson/index", json=upload).status_code == 202
    assert wait_states(api, ["lesson"])[0]["status"] == "ready"
    assert api.put("/materials/lesson/index", json=upload).json()["duplicate"]
    assert (
        api.put("/materials/lesson/index", json={**upload, "sha256": "f" * 64}).status_code == 409
    )
    assert api.post("/chunks", json=scope).status_code == 403
    api.headers["X-Material-IDs"] = '["lesson"]'
    page = api.post("/graph", json=scope).json()["structured_content"]
    ref = page["items"][0]["references"][-1]
    items = api.post(
        "/chunks", json={**scope, "fragment": ref["fragment"], "sha256": ref["sha256"]}
    ).json()["structured_content"]["items"]
    assert any(ref in hit["references"] and "prism" in hit["text"] for hit in items)
    assert api.delete("/materials/lesson/index").status_code == 204
    assert api.post("/chunks", json=scope).json()["structured_content"]["items"] == []


@pytest.mark.parametrize("score", [lambda query, text: float(text.split()[-1])], indirect=True)
def test_ranked_pages_and_reading_order(tmp_path, api):
    data = "\n\n".join(f"method {i}" for i in range(24)).encode()
    (tmp_path / "rank.md").write_bytes(data)
    body = {"sha256": hashlib.sha256(data).hexdigest(), "source_ref": "rank.md"}
    assert api.put("/materials/rank/index", json=body).status_code == 202
    assert wait_states(api, ["rank"])[0]["status"] == "ready"
    api.headers["X-Material-IDs"] = '["rank"]'
    for query in (None, "method"):
        params = {"scope": ["rank"], "query": query}
        positions = []
        while True:
            page = api.post("/chunks", json=params).raise_for_status().json()["structured_content"]
            positions.extend(item["references"][0]["fragment"] for item in page["items"])
            if page["next_cursor"] is None:
                break
            params["cursor"] = page["next_cursor"]
            assert api.post("/chunks", json={**params, "query": "other"}).status_code == 400
        assert sorted(positions) == list(range(24))
        if query:
            assert positions[:16] == sorted(positions[:16], reverse=True)
        else:
            assert positions == list(range(24))


def test_removing_alias_during_ranking(tmp_path, monkeypatch):
    entered, release = Event(), Event()

    def pause(query, text):
        entered.set()
        assert release.wait(6)
        return 1

    data = b"optics one\n\noptics two"
    (tmp_path / "lesson.md").write_bytes(data)
    db = f"sqlite:///{tmp_path}/state.db"
    monkeypatch.setenv("AK_DATABASE_URL", db)
    monkeypatch.setenv("AK_SOURCES_DIR", str(tmp_path))
    body = {"sha256": hashlib.sha256(data).hexdigest(), "source_ref": "lesson.md"}
    with (
        serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "index", pause))) as chunks,
        graph_server(db) as graph,
    ):
        monkeypatch.setenv("AK_CHUNK_INDEX_URL", chunks)
        monkeypatch.setenv("AK_GRAPH_INDEX_URL", graph)
        with native_server() as api, ThreadPoolExecutor(max_workers=1) as pool:
            assert api.put("/materials/lesson/index", json=body).status_code == 202
            assert wait_states(api, ["lesson"])[0]["status"] == "ready"
            assert api.put("/materials/copy/index", json=body).status_code == 200
            pending = pool.submit(
                api.post,
                "/chunks",
                json={"scope": ["copy"], "query": "optics"},
                headers={"X-Material-IDs": '["copy"]'},
            )
            try:
                assert entered.wait(4)
                assert api.delete("/materials/copy/index").status_code == 204
            finally:
                release.set()
            assert pending.result().status_code == 400


async def test_load_existing_catalog_without_original(tmp_path, monkeypatch):
    import os

    from sqlalchemy import create_engine, text

    from agent_knowledge_base.indexes import Fragment

    db = os.getenv("AK_TEST_DATABASE_URL", f"sqlite:///{tmp_path / 'legacy.db'}")
    monkeypatch.setenv("AK_DATABASE_URL", db)
    monkeypatch.setenv("AK_SOURCES_DIR", str(tmp_path))
    fragments = [Fragment("Optics", "Optics"), Fragment("A prism separates light.", "Optics")]
    digest = hashlib.sha256(b"# Optics\n\nA prism separates light.").hexdigest()
    chunks_index = TantivyChunkIndex(tmp_path / "index")
    try:
        await chunks_index.replace(digest, fragments)
    finally:
        chunks_index.close()
    # Schema and rows produced by the released Python catalog.
    engine = create_engine(db)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE IF NOT EXISTS facts (hash VARCHAR(64) NOT NULL, pos INTEGER NOT NULL, source VARCHAR NOT NULL, target VARCHAR, description VARCHAR NOT NULL, last_pos INTEGER)"
        )
        conn.execute(
            text(
                "INSERT INTO facts (hash,pos,source,target,description,last_pos) VALUES (:hash,0,'Prism','Light','optics',1)"
            ),
            {"hash": digest},
        )
        conn.exec_driver_sql(
            "CREATE TABLE IF NOT EXISTS contents (hash VARCHAR(64) PRIMARY KEY, state VARCHAR NOT NULL, job VARCHAR NOT NULL, issues VARCHAR NOT NULL, updated VARCHAR NOT NULL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE IF NOT EXISTS bindings (id VARCHAR PRIMARY KEY, hash VARCHAR(64) REFERENCES contents(hash))"
        )
        conn.execute(
            text(
                "INSERT INTO contents(hash,state,job,issues,updated) VALUES (:hash, 'ready', 'job', '[]', 't0')"
            ),
            {"hash": digest},
        )
        conn.execute(text("INSERT INTO bindings VALUES ('prior', :hash)"), {"hash": digest})
    engine.dispose()
    with (
        serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "index"))) as chunks,
        graph_server(db) as graph,
    ):
        monkeypatch.setenv("AK_CHUNK_INDEX_URL", chunks)
        monkeypatch.setenv("AK_GRAPH_INDEX_URL", graph)
        with native_server() as client:
            states = client.post(
                "/index/status", json={"scope": ["prior", "prior", "missing"]}
            ).json()
            assert len(states) == 2 and states[0]["updated_at"] == "t0"
            duplicate = client.put(
                "/materials/copy/index", json={"sha256": digest, "source_ref": "gone.md"}
            )
            assert duplicate.status_code == 200 and duplicate.json()["duplicate"]
            headers = {"X-Material-IDs": '["copy"]'}
            scope = {"scope": ["copy"]}
            graph = (
                client.post("/graph", json=scope, headers=headers)
                .raise_for_status()
                .json()["structured_content"]
            )
            ref = graph["items"][0]["references"][-1]
            assert ref == {"id": "copy", "sha256": digest, "fragment": len(fragments) - 1}
            page = (
                client.post(
                    "/chunks",
                    json={**scope, "sha256": digest, "fragment": ref["fragment"]},
                    headers=headers,
                )
                .raise_for_status()
                .json()["structured_content"]
            )
            assert page["items"][-1]["text"] == fragments[-1].text
            for material in ("prior", "copy"):
                assert client.delete(f"/materials/{material}/index").status_code == 204


def test_https_origin_and_index_connections(tmp_path, monkeypatch):
    import ssl
    import subprocess
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    body = b"Remote source"
    digest = hashlib.sha256(body).hexdigest()
    seen = []

    class SourceAndIndexes(BaseHTTPRequestHandler):
        reject_chunks = True

        def do_GET(self):
            if self.path.startswith("/graph/"):
                # This legacy adapter has no diagnostics route.
                self.send_error(404)
                return
            seen.append(self.path)
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "/source")
                self.end_headers()
                return
            self.send_response(200)
            data = {"/wrong": b"wrong", "/large": b"L" * 2049}.get(self.path, body)
            if self.path != "/large":
                self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data[:-1] if self.path == "/interrupted" else data)

        def do_PUT(self):
            token = "graph-key" if self.path.startswith("/graph/") else "chunk-key"
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            seen.append(self.path)
            self.rfile.read(int(self.headers["Content-Length"]))
            if self.path.startswith("/chunks/") and type(self).reject_chunks:
                type(self).reject_chunks = False
                self.send_error(400)
                return
            self.send_response(204)
            self.end_headers()

        def do_DELETE(self):
            self.send_response(204)
            self.end_headers()

    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
            key,
            "-out",
            cert,
        ],
        check=True,
        capture_output=True,
    )
    with ThreadingHTTPServer(("127.0.0.1", 0), SourceAndIndexes) as server:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        origin = f"https://127.0.0.1:{server.server_port}"
        for name, value in {
            "AK_DATABASE_URL": f"sqlite:///{tmp_path}/https.db",
            "SSL_CERT_FILE": str(cert),
            "AK_SOURCE_ORIGIN": origin,
            "AK_GRAPH_INDEX_URL": origin + "/graph",
            "AK_GRAPH_INDEX_TOKEN": "graph-key",
            "AK_CHUNK_INDEX_URL": origin + "/chunks",
            "AK_MAX_DOCUMENT_BYTES": "2048",
            "AK_CHUNK_INDEX_TOKEN": "chunk-key",
        }.items():
            monkeypatch.setenv(name, value)
        try:
            with native_server() as client:
                # Retry the same binding after source and index failures.
                for ref, expected in [
                    (origin.replace("127.0.0.1", "localhost") + "/foreign", "error"),
                    (origin + "/redirect", "error"),
                    (origin + "/wrong", "error"),
                    (origin + "/large", "error"),
                    (origin + "/interrupted", "error"),
                    (origin + "/source", "error"),
                    (origin + "/source", "ready"),
                ]:
                    assert (
                        client.put(
                            "/materials/remote/index", json={"sha256": digest, "source_ref": ref}
                        ).status_code
                        == 202
                    )
                    assert wait_states(client, ["remote"])[0]["status"] == expected
                sources = [path for path in seen if not path.startswith(("/graph/", "/chunks/"))]
                assert sources == [
                    "/redirect",
                    "/wrong",
                    "/large",
                    "/interrupted",
                    "/source",
                    "/source",
                ]
                writes = [path.split("/documents/") for path in seen if "/documents/" in path]
                assert len(writes) == 4
                assert [kind for kind, _ in writes] == ["/graph", "/chunks", "/graph", "/chunks"]
                assert writes[0][1] == writes[1][1]
                assert writes[2][1] == writes[3][1]
                assert writes[0][1] != writes[2][1]
        finally:
            server.shutdown()
            thread.join()
