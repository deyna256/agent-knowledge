"""Recover unpublished index generations without touching published or newer data."""

import asyncio
import hashlib
import json
import sqlite3
import time
import uuid
from threading import Event

import httpx
import pytest
from litestar.exceptions import HTTPException
from native_server import native_server, wait_states
from test_diagnostics import extraction, rows
from test_external import serve

from agent_knowledge_base.backends.tantivy import TantivyChunkIndex
from agent_knowledge_base.fragment_stream import InvalidFragments
from agent_knowledge_base.index_service import create_chunks_app


def generation(database, job=None, state=None):
    with sqlite3.connect(database) as db:
        result = db.execute(
            "SELECT job,storage_key,state FROM index_generations ORDER BY job"
        ).fetchall()
    return [
        row
        for row in result
        if (job is None or row[0] == job) and (state is None or row[2] == state)
    ]


def recovered(database, job):
    deadline = time.monotonic() + 8
    while True:
        result = generation(database, job, "recovered")
        if result:
            return result[0][1]
        assert time.monotonic() < deadline, generation(database)
        time.sleep(0.01)


@pytest.fixture
def indexes(tmp_path):
    control = dict(reject=False, fail_remove=False, lost_ack=False, pause=False)
    entered, release = Event(), Event()

    class FaultyIndex(TantivyChunkIndex):
        async def replace_stream(self, sha256, fragments):
            if control["reject"]:
                raise InvalidFragments("Controlled rejected write")
            await super().replace_stream(sha256, fragments)
            if control["pause"]:
                entered.set()
                assert await asyncio.to_thread(release.wait, 8)
            if control["lost_ack"]:
                raise HTTPException(status_code=503, detail="Controlled lost acknowledgement")

        def remove(self, sha256):
            if control["fail_remove"]:
                raise HTTPException(status_code=503, detail="Controlled cleanup outage")
            super().remove(sha256)

    source = b"# A\nevidence\n\n# B\nevidence\n"
    (tmp_path / "source.md").write_bytes(source)
    digest = hashlib.sha256(source).hexdigest()
    database = tmp_path / "catalog.db"
    with (
        extraction(tmp_path) as (settings, calls, behavior, _),
        native_server("agent-knowledge-graph", **settings) as graph,
        serve(create_chunks_app(lambda: FaultyIndex(tmp_path / "chunks"))) as chunks,
    ):
        api_settings = dict(
            AK_DATABASE_URL=f"sqlite:///{database}",
            AK_SOURCES_DIR=str(tmp_path),
            AK_GRAPH_INDEX_URL=str(graph.base_url),
            AK_GRAPH_INDEX_TOKEN="",
            AK_CHUNK_INDEX_URL=chunks,
            AK_CHUNK_INDEX_TOKEN="",
        )
        try:
            yield (
                api_settings,
                graph,
                chunks,
                control,
                entered,
                release,
                calls,
                behavior,
                database,
                digest,
            )
        finally:
            release.set()


def upload(api, digest, material="lesson"):
    return api.put(f"/materials/{material}/index", json=dict(sha256=digest, source_ref="source.md"))


def hits(client, key):
    return (
        client.post("/search", json=dict(hashes=[key], offset=0, limit=20))
        .raise_for_status()
        .json()
    )


@pytest.mark.parametrize("partial", [False, True])
def test_failed_second_index_recovers_and_preserves_diagnostics_and_retry(
    indexes, partial, tmp_path
):
    settings, graph, chunks, control, _, _, calls, behavior, db, digest = indexes
    if partial:
        behavior["B"] = "invalid"
    with native_server(**settings) as api, httpx.Client(base_url=chunks) as passages:
        other = b"# C\nOther evidence."
        (tmp_path / "other.md").write_bytes(other)
        other_digest = hashlib.sha256(other).hexdigest()
        api.put(
            "/materials/other/index", json=dict(sha256=other_digest, source_ref="other.md")
        ).raise_for_status()
        other_ready = wait_states(api, ["other"])[0]
        assert other_ready["status"] == "ready"
        other_key = generation(db, other_ready["diagnostics"]["job"], "ready")[0][1]
        control["reject"] = True
        assert upload(api, digest).status_code == 202
        failed = wait_states(api, ["lesson"])[0]
        assert failed["status"] == "error"
        job = failed["diagnostics"]["job"]
        key = recovered(db, job)
        assert key != digest and key.startswith("job-")
        assert wait_states(api, ["other"])[0] == other_ready
        assert hits(graph, other_key) and hits(passages, other_key)
        assert hits(graph, key) == hits(passages, key) == []
        page = (
            api.get(f"/index/diagnostics/{digest}", params={"job": job}).raise_for_status().json()
        )
        assert page["report"]["reason"] == "rolled_back"
        assert len(page["items"]) == (1 if partial else 0)
        previous_calls = calls.copy()
        assert (
            graph.put(
                f"/documents/{key}", json=rows("Late"), headers={"X-Index-Job": job}
            ).status_code
            == 422
        )
        assert calls == previous_calls
        control["reject"] = False
        behavior.clear()
        assert upload(api, digest).status_code == 202
        ready = wait_states(api, ["lesson"])[0]
        assert ready["status"] == "ready", ready
        new_job = ready["diagnostics"]["job"]
        new_key = generation(db, new_job, "ready")[0][1]
        assert new_key != key
        assert upload(api, digest, "copy").status_code == 200
        # A delayed cleanup for an older generation cannot delete this publication.
        graph.delete(f"/documents/{key}", headers={"X-Index-Job": job}).raise_for_status()
        assert (
            graph.delete(f"/documents/{new_key}", headers={"X-Index-Job": job}).status_code == 400
        )
        assert hits(graph, new_key) and hits(passages, new_key)
        for endpoint in ("/graph", "/chunks"):
            page = (
                api.post(
                    endpoint,
                    json={"scope": ["lesson", "copy"]},
                    headers={"X-Material-IDs": '["lesson","copy"]'},
                )
                .raise_for_status()
                .json()["structured_content"]
            )
            assert page["items"]
            assert all(
                ref["sha256"] == digest for item in page["items"] for ref in item["references"]
            )
            assert new_key not in json.dumps(page)
        assert api.delete("/materials/copy/index").status_code == 204
        assert wait_states(api, ["lesson"])[0]["status"] == "ready"
        assert hits(graph, new_key)


def test_restart_during_unacknowledged_second_commit_recovers_shared_digest(indexes):
    settings, graph, chunks, control, entered, release, _, _, db, digest = indexes
    control["pause"] = True
    with native_server(**settings) as api:
        assert upload(api, digest).status_code == 202
        assert entered.wait(5)
        row = api.post("/index/status", json={"scope": ["lesson"]}).json()[0]
        assert row["status"] == "processing"
        job = row["diagnostics"]["job"]
        assert upload(api, digest, "copy").status_code == 202
        key = generation(db, job, "chunks")[0][1]
        assert hits(graph, key)
    release.set()
    control["pause"] = False
    with native_server(**settings) as api, httpx.Client(base_url=chunks) as passages:
        states = wait_states(api, ["lesson", "copy"])
        assert all(row["status"] == "error" for row in states)
        assert states[0]["diagnostics"] == states[1]["diagnostics"]
        assert recovered(db, job) == key
        assert hits(graph, key) == hits(passages, key) == []
        assert upload(api, digest).status_code == 202
        assert all(row["status"] == "ready" for row in wait_states(api, ["lesson", "copy"]))


def test_failed_cleanup_survives_restart_and_is_retried(indexes):
    settings, graph, chunks, control, _, _, _, _, db, digest = indexes
    control.update(reject=True, fail_remove=True)
    with native_server(**settings) as api:
        upload(api, digest).raise_for_status()
        row = wait_states(api, ["lesson"])[0]
        assert row["status"] == "error"
        job = row["diagnostics"]["job"]
        key = generation(db, job, "chunks")[0][1]
        deadline = time.monotonic() + 5
        while hits(graph, key):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert upload(api, digest).status_code == 202
        retry = wait_states(api, ["lesson"])[0]
        assert retry["status"] == "error" and retry["diagnostics"]["job"] != job
        assert generation(db, job, "chunks")
        assert not generation(db, retry["diagnostics"]["job"])
    # The first rollback was committed; the second DELETE is unavailable.
    assert hits(graph, key) == []
    with pytest.raises(AssertionError, match="startup"):
        with native_server(**settings):
            pytest.fail("Startup must wait for pending recovery")
    assert generation(db, job, "chunks")
    control["fail_remove"] = False
    with native_server(**settings) as api, httpx.Client(base_url=chunks) as passages:
        assert wait_states(api, ["lesson"])[0]["status"] == "error"
        assert recovered(db, job) == key
        assert hits(graph, key) == hits(passages, key) == []


def test_lost_second_ack_recovers_both_new_writes(indexes):
    settings, graph, chunks, control, _, _, _, _, db, digest = indexes
    control["lost_ack"] = True
    with native_server(**settings) as api, httpx.Client(base_url=chunks) as passages:
        upload(api, digest).raise_for_status()
        row = wait_states(api, ["lesson"])[0]
        assert row["status"] == "error"
        key = recovered(db, row["diagnostics"]["job"])
        assert hits(graph, key) == hits(passages, key) == []


@pytest.mark.parametrize("chunk_state", ["error", "complete"])
def test_known_legacy_failed_job_is_recovered_without_reindexing(indexes, chunk_state):
    settings, graph, chunks, _, _, _, calls, _, db, digest = indexes
    httpx.put(chunks + f"/documents/{digest}", json=rows("Old")).raise_for_status()
    with native_server(**settings):
        pass
    job = uuid.uuid4().hex
    graph_report = (
        graph.put(f"/documents/{digest}", json=rows("A"), headers={"X-Index-Job": job})
        .raise_for_status()
        .json()
    )
    diagnostics = dict(
        job=job,
        stage="error",
        reason="index",
        indexes=dict(
            graph={key: value for key, value in graph_report.items() if key != "job"},
            chunks=dict(
                state=chunk_state,
                reason=None if chunk_state == "complete" else "index",
                windows=dict(total=None, completed=None, empty=None, skipped=None),
            ),
        ),
    )
    with sqlite3.connect(db) as connection:
        connection.execute(
            "INSERT INTO contents(hash,state,job,issues,updated) VALUES (?,?,?,?,?)",
            (digest, "error", job, "[]", "2026-12-01T00:00:00Z"),
        )
        connection.execute("INSERT INTO bindings VALUES ('lesson',?)", (digest,))
        connection.execute(
            "INSERT INTO indexing_diagnostics VALUES (?,?,?)",
            (digest, job, json.dumps(diagnostics)),
        )
    previous_calls = calls.copy()
    with native_server(**settings) as api:
        assert wait_states(api, ["lesson"])[0]["status"] == "error"
        assert recovered(db, job) == digest
        assert hits(graph, digest) == []
        with httpx.Client(base_url=chunks) as passages:
            retained = hits(passages, digest)
            if chunk_state == "complete":
                assert retained == []
            else:
                assert retained[0]["section"] == "Old"
        assert calls == previous_calls
        page = (
            api.get(f"/index/diagnostics/{digest}", params={"job": job}).raise_for_status().json()
        )
        assert page["report"]["reason"] == "rolled_back"


def test_restart_after_graph_commit_before_acknowledgement(indexes):
    from litestar import Litestar, Request, put
    from litestar.params import FromPath, JSONBody

    settings, graph, chunks, _, _, _, calls, _, db, digest = indexes
    committed, release = Event(), Event()

    @put("/documents/{key:str}", status_code=200)
    async def hold_ack(key: FromPath[str], data: JSONBody[list], request: Request) -> dict:
        async with httpx.AsyncClient(base_url=str(graph.base_url)) as upstream:
            result = await upstream.put(
                f"/documents/{key}",
                json=data,
                headers={"X-Index-Job": request.headers["X-Index-Job"]},
            )
            report = result.raise_for_status().json()
        committed.set()
        assert await asyncio.to_thread(release.wait, 8)
        return report

    with serve(Litestar([hold_ack])) as gateway:
        try:
            with native_server(**{**settings, "AK_GRAPH_INDEX_URL": gateway}) as api:
                response = upload(api, digest).raise_for_status().json()
                job = response["diagnostics"]["job"]
                assert committed.wait(5)
                key = generation(db, job, "graph")[0][1]
                assert hits(graph, key)
                # API has not received the graph's acknowledgement yet.
                with sqlite3.connect(db) as connection:
                    stored = json.loads(
                        connection.execute(
                            "SELECT report FROM indexing_diagnostics WHERE hash=?", (digest,)
                        ).fetchone()[0]
                    )
                assert stored["stage"] == "graph"
                assert stored["indexes"]["graph"]["state"] == "processing"
        finally:
            release.set()
        previous_calls = calls.copy()
        with native_server(**settings) as api, httpx.Client(base_url=chunks) as passages:
            assert wait_states(api, ["lesson"])[0]["status"] == "error"
            assert recovered(db, job) == key
            assert hits(graph, key) == hits(passages, key) == []
            assert calls == previous_calls


def test_failed_graph_recovery_does_not_need_unattempted_passage_service(tmp_path):
    source = b"# A\nevidence\n"
    (tmp_path / "source.md").write_bytes(source)
    digest = hashlib.sha256(source).hexdigest()
    with extraction(tmp_path) as (worker_settings, calls, behavior, _):
        behavior["A"] = "invalid"
        with native_server("agent-knowledge-graph", **worker_settings) as graph:
            settings = dict(
                AK_DATABASE_URL=f"sqlite:///{tmp_path}/catalog.db",
                AK_SOURCES_DIR=str(tmp_path),
                AK_GRAPH_INDEX_URL=str(graph.base_url),
                AK_GRAPH_INDEX_TOKEN="",
                AK_CHUNK_INDEX_URL="http://127.0.0.1:1",
                AK_CHUNK_INDEX_TOKEN="",
            )
            with native_server(**settings) as api:
                upload(api, digest).raise_for_status()
                assert wait_states(api, ["lesson"])[0]["status"] == "error"
            previous = calls.copy()
            with native_server(**settings) as api:
                assert wait_states(api, ["lesson"])[0]["status"] == "error"
                assert calls == previous
