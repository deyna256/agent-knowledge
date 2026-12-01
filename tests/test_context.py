"""Context identity, extraction transport and safe operational events over real HTTP."""

import base64
import hashlib
import json
import logging
import os
import socket
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest
from litestar import Litestar, Response, delete, post, put
from litestar.params import FromPath, JSONBody
from native_server import native_server, wait_states
from test_external import serve

from agent_knowledge_base.backends.tantivy import TantivyChunkIndex
from agent_knowledge_base.index_service import create_chunks_app
from agent_knowledge_base.logging import EventFormatter


@pytest.mark.parametrize("stage", ["graph", "chunks"])
@pytest.mark.parametrize("failure", ["unauthorized", "connect"])
def test_worker_failures_log_safe_status_and_transport(tmp_path, capfd, stage, failure):
    @put("/{kind:str}/documents/{digest:str}", status_code=200)
    async def worker(kind: FromPath[str], digest: FromPath[str]) -> Response:
        return Response(
            content=None,
            status_code=401 if kind == stage and failure == "unauthorized" else 204,
        )

    source = b"# Evidence\nSupported fact.\n"
    (tmp_path / "source.md").write_bytes(source)
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        refused = f"http://127.0.0.1:{unavailable.getsockname()[1]}"
        with serve(Litestar([worker])) as workers:
            endpoints = {kind: f"{workers}/{kind}" for kind in ("graph", "chunks")}
            if failure == "connect":
                endpoints[stage] = refused
            with native_server(
                AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
                AK_SOURCES_DIR=str(tmp_path),
                AK_GRAPH_INDEX_URL=endpoints["graph"],
                AK_GRAPH_INDEX_TOKEN="private-worker-token",
                AK_CHUNK_INDEX_URL=endpoints["chunks"],
                AK_CHUNK_INDEX_TOKEN="private-worker-token",
            ) as api:
                api.put(
                    "/materials/failed/index",
                    json={"sha256": hashlib.sha256(source).hexdigest(), "source_ref": "source.md"},
                ).raise_for_status()
                assert wait_states(api, ["failed"])[0]["status"] == "error"

    output = capfd.readouterr()
    events = [json.loads(line) for line in output.out.splitlines() if line.startswith("{")]
    failed = next(e for e in events if e["event"] == "index.request_failed")
    assert failed["stage"] == stage
    assert failed["job_id"] and failed["storage_key"].startswith("job-")
    assert failed["http_status"] == (401 if failure == "unauthorized" else None)
    assert failed["transport"] == ("http_status" if failure == "unauthorized" else "connect")
    assert "private-worker-token" not in output.out + output.err


@contextmanager
def contextual_indexes(tmp_path):
    calls = Counter()
    requests = []

    @post("/chat/completions", status_code=200)
    async def completion(data: JSONBody[dict]) -> dict:
        messages = data["messages"]
        requests.append(messages)
        prompt = messages[0]["content"]
        focus = "python" if "private-python-intent" in prompt else "sql"
        calls[focus] += 1
        facts = {
            "entities": [{"name": focus, "type": "Concept", "description": "Evidence"}],
            "relationships": [],
        }
        content = (
            "private-invalid-model-answer"
            if len(messages) == 2 and focus == "python"
            else json.dumps(facts)
        )
        return {"choices": [{"finish_reason": "stop", "message": {"content": content}}]}

    source = b"# Evidence\nprivate-source-body.\n"
    (tmp_path / "source.md").write_bytes(source)
    digest = hashlib.sha256(source).hexdigest()
    with (
        serve(Litestar([completion])) as model,
        native_server(
            "agent-knowledge-graph",
            AK_GRAPH_DATABASE_URL=f"sqlite:///{tmp_path}/graph.db",
            AK_LLM_BASE_URL=model,
            AK_LLM_MODEL="offline",
            AK_LLM_API_KEY="private-test-key",
            AK_INDEX_TOKEN="",
        ) as worker,
        serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "chunks"))) as chunks,
        native_server(
            AK_DATABASE_URL=os.getenv("AK_TEST_DATABASE_URL", f"sqlite:///{tmp_path}/catalog.db"),
            AK_SOURCES_DIR=str(tmp_path),
            AK_GRAPH_INDEX_URL=str(worker.base_url),
            AK_GRAPH_INDEX_TOKEN="",
            AK_CHUNK_INDEX_URL=chunks,
            AK_CHUNK_INDEX_TOKEN="",
        ) as api,
    ):
        bindings = set()

        def admitted(request):
            if request.method == "PUT" and request.url.path.startswith("/materials/"):
                bindings.add(request.url.path)

        api.event_hooks["request"].append(admitted)
        try:
            yield api, digest, calls, requests
        finally:
            for path in bindings:
                api.delete(path).raise_for_status()


def test_context_variants_share_only_matching_aliases_and_preserve_citations(tmp_path, capfd):
    with contextual_indexes(tmp_path) as (api, digest, calls, requests):
        prefix = uuid.uuid4().hex
        first, copy, second = [prefix + suffix for suffix in ("first", "copy", "second")]
        upload = dict(sha256=digest, source_ref="source.md", context="private-python-intent")
        first_row = api.put(f"/materials/{first}/index", json=upload).raise_for_status().json()
        assert first_row["sha256"] == digest and first_row["index_key"] != digest
        assert wait_states(api, [first])[0]["status"] == "ready"
        alias = api.put(f"/materials/{copy}/index", json=upload).raise_for_status().json()
        assert alias["duplicate"] and alias["index_key"] == first_row["index_key"]
        other = (
            api.put(f"/materials/{second}/index", json={**upload, "context": "SQL"})
            .raise_for_status()
            .json()
        )
        assert other["index_key"] != first_row["index_key"]
        assert wait_states(api, [second])[0]["status"] == "ready"
        assert (
            api.put(f"/materials/{first}/index", json={**upload, "context": "SQL"}).status_code
            == 409
        )
        headers = {"X-Material-IDs": json.dumps([first, copy, second])}
        page = (
            api.post("/graph", json={"scope": [first, copy, second]}, headers=headers)
            .raise_for_status()
            .json()["structured_content"]
        )
        refs = {hit["source"].lower(): hit["references"] for hit in page["items"]}
        assert {ref["id"] for ref in refs["python"]} == {first, copy}
        assert {ref["id"] for ref in refs["sql"]} == {second}
        ref = next(ref for ref in refs["python"] if ref["fragment"] == 1)
        assert ref["sha256"] == digest
        chunks = (
            api.post(
                "/chunks",
                json={"scope": [ref["id"]], "sha256": digest, "fragment": ref["fragment"]},
                headers=headers,
            )
            .raise_for_status()
            .json()["structured_content"]
        )
        assert (
            next(hit for hit in chunks["items"] if ref in hit["references"])["text"]
            == "private-source-body."
        )
        assert calls == Counter(python=2, sql=1)
        assert requests[0][0] == requests[1][0]
        assert "CONTEXTUAL KNOWLEDGE SELECTION" in requests[0][0]["content"]
        api.delete(f"/materials/{first}/index").raise_for_status()
        assert wait_states(api, [copy, second])[0]["status"] == "ready"

    output = capfd.readouterr()
    assert not any(
        secret in output.out + output.err
        for secret in (
            "private-python-intent",
            "private-source-body",
            "private-invalid-model-answer",
            "private-test-key",
        )
    )
    events = [json.loads(line) for line in output.out.splitlines() if line.startswith("{")]
    assert {e["event"] for e in events} >= {
        "index.accepted",
        "index.reused",
        "index.conflicted",
        "index.finished",
        "graph.attempt_failed",
        "graph.finished",
        "chunks.replaced",
    }
    failed = next(e for e in events if e["event"] == "graph.attempt_failed")
    assert failed["job_id"] == first_row["diagnostics"]["job"]
    assert failed["stage"] == "validation" and failed["attempt"] == 1
    assert all({"timestamp", "service_name", "level", "event"} <= e.keys() for e in events)


def test_concurrent_first_binding_preserves_one_variant(tmp_path):
    with contextual_indexes(tmp_path) as (api, digest, calls, _):
        binding = uuid.uuid4().hex

        def upload(context):
            return api.put(
                f"/materials/{binding}/index",
                json=dict(sha256=digest, source_ref="source.md", context=context),
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(upload, ["SQL", "private-python-intent"]))
        assert sorted(r.status_code for r in responses) == [202, 409]
        assert wait_states(api, [binding])[0]["status"] == "ready"
        assert len(calls) == 1


def test_contextual_catalog_rejects_a_worker_without_context_confirmation(tmp_path):
    @put("/documents/{key:str}", status_code=204)
    async def legacy() -> None:
        return None

    @delete("/documents/{key:str}", status_code=204)
    async def remove() -> None:
        return None

    source = b"evidence"
    (tmp_path / "source.md").write_bytes(source)
    with (
        serve(Litestar([legacy, remove])) as graph,
        native_server(
            AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
            AK_SOURCES_DIR=str(tmp_path),
            AK_GRAPH_INDEX_URL=graph,
            AK_CHUNK_INDEX_URL="http://127.0.0.1:1",
        ) as api,
    ):
        upload = dict(
            sha256=hashlib.sha256(source).hexdigest(), source_ref="source.md", context="Python"
        )
        api.put("/materials/lesson/index", json=upload).raise_for_status()
        row = wait_states(api, ["lesson"])[0]
        assert row["status"] == "error"
        assert row["diagnostics"]["reason"] == "context_mismatch"


def test_native_context_header_accepts_the_maximum_utf8_budget(tmp_path):
    from test_diagnostics import extraction

    context = "я" * 8192
    encoded = base64.urlsafe_b64encode(context.encode()).rstrip(b"=").decode()
    with (
        extraction(tmp_path) as (settings, calls, _, _),
        native_server("agent-knowledge-graph", **settings) as worker,
    ):
        response = worker.put(
            "/documents/key",
            json=[dict(text="Evidence", section="A")],
            headers={"X-Index-Context": encoded},
        )
        assert (
            response.raise_for_status().json()["context_hash"]
            == hashlib.sha256(context.encode()).hexdigest()
        )
        assert calls == Counter(A=1)


def test_passage_event_formatter_omits_exception_text():
    record = logging.LogRecord(
        "agent_knowledge.chunks",
        logging.ERROR,
        "",
        0,
        "chunks.failed",
        (),
        (ValueError, ValueError("private-input"), None),
    )
    record.fields = {"job_id": "job", "stage": "chunks", "reason": "invalid_fragments"}
    event = EventFormatter().format(record)
    assert "private-input" not in event
    assert json.loads(event)["job_id"] == "job"


def test_oversized_context_names_the_limit_without_admitting_a_job(tmp_path, capfd):
    with native_server(
        AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
        AK_GRAPH_INDEX_URL="http://127.0.0.1:1",
        AK_CHUNK_INDEX_URL="http://127.0.0.1:1",
    ) as api:
        response = api.put(
            "/materials/rejected/index",
            json=dict(sha256="a" * 64, source_ref="not-read.md", context="x" * 16385),
        )
        assert response.status_code == 400
        assert response.json()["field"] == "context"
        assert response.json()["limit_bytes"] == 16384
        assert api.post("/index/status", json={"scope": ["rejected"]}).json() == [
            {"id": "rejected", "status": "missing"}
        ]

    events = [
        json.loads(line) for line in capfd.readouterr().out.splitlines() if line.startswith("{")
    ]
    assert any(e["event"] == "index.rejected" and e["stage"] == "admission" for e in events)
    assert not any(e["event"] == "index.started" for e in events)


def test_graph_staging_failure_emits_a_correlated_terminal_event(tmp_path, capfd):
    from test_diagnostics import extraction

    with (
        extraction(tmp_path) as (settings, calls, _, _),
        native_server(
            "agent-knowledge-graph", **settings, TMPDIR=str(tmp_path / "missing-volume")
        ) as worker,
    ):
        job = uuid.uuid4().hex
        response = worker.put(
            "/documents/failed-storage",
            json=[dict(text="private-source-body", section="A")],
            headers={"X-Index-Job": job},
        )
        assert response.status_code == 500
        assert response.json()["reason"] == "storage"
        assert not calls

    output = capfd.readouterr()
    assert "private-source-body" not in output.out + output.err
    events = [json.loads(line) for line in output.out.splitlines() if line.startswith("{")]
    failed = next(e for e in events if e["event"] == "graph.storage_failed")
    assert failed["job_id"] == job and failed["storage_key"] == "failed-storage"
    assert failed["stage"] == "staging" and failed["operation"] == "create_facts"
