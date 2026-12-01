"""Offline partial-extraction and durable diagnostic contracts."""

import hashlib
import json
import sqlite3
import uuid
from collections import Counter
from contextlib import contextmanager

import pytest
from litestar import Litestar, Response, post
from litestar.params import JSONBody
from native_server import native_server, wait_states
from test_external import serve

from agent_knowledge_base.backends.tantivy import TantivyChunkIndex
from agent_knowledge_base.index_service import create_chunks_app


@contextmanager
def extraction(tmp_path):
    calls = Counter()
    behavior = {}

    @post("/chat/completions", status_code=200)
    async def completion(data: JSONBody[dict]) -> Response:
        section = data["messages"][1]["content"].split("\n\n")[0]
        calls[section] += 1
        mode = behavior.get(section, "good")
        if mode in ("transient", "fatal"):
            return Response({}, status_code=503 if mode == "transient" else 401)
        message = {"content": "invalid"}
        if mode == "refusal":
            message = {"refusal": "No"}
        elif mode != "invalid":
            message = {
                "content": json.dumps(
                    {
                        "entities": []
                        if mode == "empty"
                        else [
                            {"name": section, "type": "Concept", "description": "Verified evidence"}
                        ],
                        "relationships": [],
                    }
                )
            }
        return Response({"choices": [{"finish_reason": "stop", "message": message}]})

    db = tmp_path / "graph.db"
    with serve(Litestar([completion])) as model:
        settings = dict(
            AK_GRAPH_DATABASE_URL=f"sqlite:///{db}",
            AK_LLM_BASE_URL=model,
            AK_LLM_MODEL="offline-test",
            AK_LLM_API_KEY="test",
            AK_INDEX_TOKEN="",
        )
        yield settings, calls, behavior, db


def rows(*sections):
    return [{"text": "evidence", "section": section} for section in sections]


def diagnostics(client, job, cursor=None):
    params = {"job": job}
    if cursor is not None:
        params["cursor"] = cursor
    return client.get("/documents/key/diagnostics", params=params)


@pytest.mark.parametrize(
    "failure,attempts,reason",
    [
        ("invalid", 3, "invalid_output"),
        ("transient", 3, "model_unavailable"),
        ("refusal", 1, "model_refused"),
    ],
)
def test_partial_is_atomic_positioned_and_cached_after_restart(tmp_path, failure, attempts, reason):
    with extraction(tmp_path) as (settings, calls, behavior, db):
        job = uuid.uuid4().hex
        with native_server("agent-knowledge-graph", **settings) as worker:
            assert worker.put("/documents/key", json=rows("Old")).status_code == 200
            behavior["B"] = failure
            response = worker.put(
                "/documents/key", json=rows("A", "B", "C"), headers={"X-Index-Job": job}
            )
            assert response.status_code == 200
            assert response.json()["state"] == "partial"
            assert response.json()["windows"] == dict(total=3, completed=2, empty=0, skipped=1)
            page = diagnostics(worker, job).raise_for_status().json()
            assert page["items"] == [dict(first=1, last=1, reason=reason, attempts=attempts)]
            assert calls == Counter(Old=1, A=1, B=attempts, C=1)
        with sqlite3.connect(db) as connection:
            assert connection.execute(
                "SELECT source,pos,last_pos FROM facts ORDER BY pos"
            ).fetchall() == [("A", 0, 0), ("C", 2, 2)]
        with native_server("agent-knowledge-graph", **settings) as worker:
            cached = worker.put(
                "/documents/key", json=rows("A", "B", "C"), headers={"X-Index-Job": job}
            )
            assert cached.json() == response.json()
            assert diagnostics(worker, job).json() == page
            assert calls == Counter(Old=1, A=1, B=attempts, C=1)
            assert diagnostics(worker, job, "different:1").status_code == 400


@pytest.mark.parametrize(
    "modes,state,reason",
    [
        ({"A": "empty", "B": "empty"}, "complete", None),
        ({"A": "empty", "B": "invalid"}, "error", "no_usable_facts"),
        ({"A": "invalid", "B": "invalid"}, "error", "all_windows_failed"),
        ({"A": "fatal", "B": "good"}, "error", "model_configuration"),
    ],
)
def test_empty_failed_and_fatal_are_distinct(tmp_path, modes, state, reason):
    with extraction(tmp_path) as (settings, calls, behavior, db):
        with native_server("agent-knowledge-graph", **settings) as worker:
            worker.put("/documents/key", json=rows("Old")).raise_for_status()
            behavior.update(modes)
            job = uuid.uuid4().hex
            response = worker.put(
                "/documents/key", json=rows("A", "B"), headers={"X-Index-Job": job}
            )
            assert response.status_code == (200 if state == "complete" else 422)
            report = diagnostics(worker, job).raise_for_status().json()["report"]
            assert (report["state"], report["reason"]) == (state, reason)
            if reason == "model_configuration":
                assert calls["A"] == 1
            with sqlite3.connect(db) as connection:
                assert connection.execute("SELECT source FROM facts").fetchall() == (
                    [] if state == "complete" else [("OLD",)]
                )


def test_partial_catalog_aliases_reads_and_diagnostics_survive_restart(tmp_path, monkeypatch):
    source = b"# A\nevidence\n\n# B\nevidence\n\n# C\nevidence\n"
    (tmp_path / "source.md").write_bytes(source)
    digest = hashlib.sha256(source).hexdigest()
    upload = dict(sha256=digest, source_ref="source.md")
    with extraction(tmp_path) as (settings, calls, behavior, _):
        behavior["B"] = "invalid"
        with (
            native_server("agent-knowledge-graph", **settings) as worker,
            serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "chunks"))) as chunks,
        ):
            api_settings = dict(
                AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
                AK_SOURCES_DIR=str(tmp_path),
                AK_GRAPH_INDEX_URL=str(worker.base_url),
                AK_GRAPH_INDEX_TOKEN="",
                AK_CHUNK_INDEX_URL=chunks,
                AK_CHUNK_INDEX_TOKEN="",
            )
            job = None
            for iteration in range(2):
                with native_server(**api_settings) as api:
                    response = api.put("/materials/lesson/index", json=upload)
                    assert response.status_code == (202 if iteration == 0 else 200)
                    status = wait_states(api, ["lesson"])[0]
                    assert status["status"] == "partial"
                    report = status["diagnostics"]
                    assert report["stage"] == "done"
                    assert report["indexes"]["graph"]["state"] == "partial"
                    assert report["indexes"]["chunks"]["state"] == "complete"
                    assert report["indexes"]["chunks"]["windows"]["total"] is None
                    job = report["job"] if job is None else job
                    assert report["job"] == job
                    alias = api.put("/materials/copy/index", json=upload)
                    assert alias.status_code == 200 and alias.json()["duplicate"]
                    assert api.get(f"/index/status/{digest}").json() == {"status": "partial"}
                    page = (
                        api.get(f"/index/diagnostics/{digest}", params={"job": job})
                        .raise_for_status()
                        .json()
                    )
                    assert len(page["items"]) == 1
                    assert (
                        api.get(
                            f"/index/diagnostics/{digest}", params={"job": job, "cursor": "wrong:1"}
                        ).status_code
                        == 400
                    )
                    assert (
                        api.get(f"/index/diagnostics/{digest}", params={"job": "wrong"}).status_code
                        == 400
                    )
                    assert (
                        api.get(f"/index/diagnostics/{'0' * 64}", params={"job": job}).status_code
                        == 404
                    )
                    headers = {"X-Material-IDs": '["lesson","copy"]'}
                    for endpoint in ("/graph", "/chunks"):
                        result = (
                            api.post(endpoint, json={"scope": ["copy"]}, headers=headers)
                            .raise_for_status()
                            .json()["structured_content"]
                        )
                        assert result["items"]
                        assert {m["status"] for m in result["materials"]} == {"partial"}
                        assert all(
                            ref["id"] == "copy"
                            for hit in result["items"]
                            for ref in hit["references"]
                        )
            assert calls == Counter(A=1, B=3, C=1)


def test_skipped_ledger_paginates_and_rejects_old_generation(tmp_path):
    with extraction(tmp_path) as (settings, _, _, db):
        with native_server("agent-knowledge-graph", **settings) as worker:
            job = uuid.uuid4().hex
            worker.put(
                "/documents/key", json=rows("A"), headers={"X-Index-Job": job}
            ).raise_for_status()
            # Seed a large, valid final receipt to test SQL pagination without 303 model calls.
            report = dict(
                job=job,
                state="partial",
                reason=None,
                windows=dict(total=102, completed=1, empty=0, skipped=101),
            )
            with sqlite3.connect(db) as connection:
                connection.execute(
                    "UPDATE graph_reports SET report=? WHERE hash='key'", (json.dumps(report),)
                )
                connection.executemany(
                    "INSERT INTO graph_skips VALUES ('key',?,?,?,?,?)",
                    [(job, i, i, '"invalid_output"', 3) for i in range(1, 102)],
                )
            first = diagnostics(worker, job).raise_for_status().json()
            second = diagnostics(worker, job, first["next_cursor"]).raise_for_status().json()
            assert [item["first"] for item in first["items"] + second["items"]] == list(
                range(1, 102)
            )
            assert second["next_cursor"] is None
            next_job = uuid.uuid4().hex
            worker.put(
                "/documents/key", json=rows("New"), headers={"X-Index-Job": next_job}
            ).raise_for_status()
            assert diagnostics(worker, job, first["next_cursor"]).status_code == 404
            current = diagnostics(worker, next_job).raise_for_status().json()
            assert current["items"] == []
            assert current["report"]["windows"] == dict(total=1, completed=1, empty=0, skipped=0)


@pytest.mark.parametrize(
    "case,reason",
    [
        ("missing", "source"),
        ("digest", "digest"),
        ("large", "document_limit"),
        ("payload", "document_limit"),
        ("invalid", "parser"),
    ],
)
def test_source_and_parser_failures_have_safe_typed_reasons(tmp_path, case, reason):
    body = {"invalid": b"\xff", "payload": b"a"}.get(case, b"source document")
    (tmp_path / "source.md").write_bytes(body)
    source = "missing.md" if case == "missing" else "source.md"
    digest = "0" * 64 if case == "digest" else hashlib.sha256(body).hexdigest()
    with native_server(
        AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
        AK_SOURCES_DIR=str(tmp_path),
        AK_MAX_DOCUMENT_BYTES={"large": "2", "payload": "1"}.get(case, "10000"),
        AK_GRAPH_INDEX_URL="http://127.0.0.1:1",
        AK_GRAPH_INDEX_TOKEN="",
        AK_CHUNK_INDEX_URL="http://127.0.0.1:1",
        AK_CHUNK_INDEX_TOKEN="",
    ) as api:
        response = api.put("/materials/lesson/index", json=dict(sha256=digest, source_ref=source))
        assert response.status_code == 202
        report = wait_states(api, ["lesson"])[0]["diagnostics"]
        assert report["stage"] == "error" and report["reason"] == reason
        assert report["indexes"]["graph"]["windows"] == dict(
            total=None, completed=None, empty=None, skipped=None
        )
        assert "source.md" not in json.dumps(report)


def test_sql_failure_rolls_back_facts_receipt_and_skips(tmp_path):
    with extraction(tmp_path) as (settings, calls, behavior, db):
        with native_server("agent-knowledge-graph", **settings) as worker:
            old_job = uuid.uuid4().hex
            worker.put(
                "/documents/key", json=rows("Old"), headers={"X-Index-Job": old_job}
            ).raise_for_status()
            previous = diagnostics(worker, old_job).raise_for_status().json()
            with sqlite3.connect(db) as connection:
                connection.execute(
                    "CREATE TRIGGER reject_facts BEFORE INSERT ON facts BEGIN SELECT RAISE(FAIL, 'offline storage failure'); END"
                )
            job = uuid.uuid4().hex
            behavior["B"] = "invalid"
            assert (
                worker.put(
                    "/documents/key", json=rows("A", "B"), headers={"X-Index-Job": job}
                ).status_code
                == 500
            )
            assert diagnostics(worker, old_job).raise_for_status().json() == previous
            assert diagnostics(worker, job).status_code == 404
            with sqlite3.connect(db) as connection:
                assert connection.execute("SELECT source FROM facts").fetchall() == [("OLD",)]
                assert connection.execute("SELECT COUNT(*) FROM graph_skips").fetchone() == (0,)
                connection.execute("DROP TRIGGER reject_facts")
            response = worker.put(
                "/documents/key", json=rows("A", "B"), headers={"X-Index-Job": job}
            )
            assert response.status_code == 200 and response.json()["state"] == "partial"
            assert calls == Counter(Old=1, A=2, B=6)


def test_catalog_recovers_lost_ack_from_committed_worker_receipt(tmp_path):
    import httpx
    from litestar import Request, get, put
    from litestar.params import FromPath, FromQuery

    source = b"# A\nevidence\n"
    (tmp_path / "source.md").write_bytes(source)
    digest = hashlib.sha256(source).hexdigest()
    puts = []
    with extraction(tmp_path) as (settings, calls, _, _):
        with native_server("agent-knowledge-graph", **settings) as worker:

            @put("/documents/{digest:str}", status_code=503)
            async def lost_ack(
                digest: FromPath[str], data: JSONBody[list], request: Request
            ) -> dict:
                puts.append(digest)
                async with httpx.AsyncClient() as upstream:
                    response = await upstream.put(
                        str(worker.base_url).rstrip("/") + f"/documents/{digest}",
                        json=data,
                        headers={"X-Index-Job": request.headers["X-Index-Job"]},
                    )
                    response.raise_for_status()
                # Commit succeeded; simulate an upstream gateway losing its acknowledgement.
                return {}

            @get("/documents/{digest:str}/diagnostics")
            async def receipt(digest: FromPath[str], job: FromQuery[str]) -> dict:
                async with httpx.AsyncClient() as upstream:
                    response = await upstream.get(
                        str(worker.base_url).rstrip("/") + f"/documents/{digest}/diagnostics",
                        params={"job": job},
                    )
                    return response.raise_for_status().json()

            with (
                serve(Litestar([lost_ack, receipt])) as proxy,
                serve(create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "chunks"))) as chunks,
            ):
                with native_server(
                    AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
                    AK_SOURCES_DIR=str(tmp_path),
                    AK_GRAPH_INDEX_URL=proxy,
                    AK_GRAPH_INDEX_TOKEN="",
                    AK_CHUNK_INDEX_URL=chunks,
                    AK_CHUNK_INDEX_TOKEN="",
                ) as api:
                    api.put(
                        "/materials/lesson/index", json=dict(sha256=digest, source_ref="source.md")
                    ).raise_for_status()
                    report = wait_states(api, ["lesson"])[0]
                    assert report["status"] == "ready", json.dumps(report)
                    with sqlite3.connect(tmp_path / "catalog.db") as connection:
                        storage_key = connection.execute(
                            "SELECT storage_key FROM index_generations WHERE hash=?", (digest,)
                        ).fetchone()[0]
                    assert calls == Counter(A=1) and puts == [storage_key]


def test_legacy_rows_preserve_unknown_diagnostics(tmp_path):
    db = tmp_path / "catalog.db"
    with sqlite3.connect(db) as connection:
        connection.executescript(
            "CREATE TABLE contents (hash VARCHAR(64) PRIMARY KEY, state VARCHAR NOT NULL, "
            "job VARCHAR NOT NULL, issues VARCHAR NOT NULL, updated VARCHAR NOT NULL);"
            "CREATE TABLE bindings (id VARCHAR PRIMARY KEY, hash VARCHAR(64) NOT NULL "
            "REFERENCES contents(hash));"
        )
        for number, state in enumerate(("ready", "error"), 1):
            digest = str(number) * 64
            connection.execute(
                "INSERT INTO contents(hash,state,job,issues,updated) VALUES (?,?,?,?,?)",
                (digest, state, uuid.uuid4().hex, "[]", "2026-12-01T00:00:00Z"),
            )
            connection.execute("INSERT INTO bindings VALUES (?,?)", (state, digest))
    with native_server(
        AK_DATABASE_URL=f"sqlite:///{db}",
        AK_SOURCES_DIR=str(tmp_path),
        AK_GRAPH_INDEX_URL="http://127.0.0.1:1",
        AK_CHUNK_INDEX_URL="http://127.0.0.1:1",
    ) as api:
        ready, failed = (
            api.post("/index/status", json={"scope": ["ready", "error"]}).raise_for_status().json()
        )
        assert ready["status"] == "ready" and ready["diagnostics"]["stage"] == "done"
        assert ready["diagnostics"]["indexes"]["graph"]["windows"] == dict(
            total=None, completed=None, empty=None, skipped=None
        )
        assert failed["status"] == "error" and "diagnostics" not in failed
