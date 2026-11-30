import asyncio
import json
from collections.abc import AsyncIterable, Sequence
from dataclasses import dataclass
from typing import cast

import pytest
from litestar.testing import TestClient

from agent_knowledge_base.backends.tantivy import TantivyChunkIndex
from agent_knowledge_base.fragment_stream import InvalidFragments, fragments
from agent_knowledge_base.index_service import create_chunks_app
from agent_knowledge_base.indexes import ChunkHit, ChunkIndex, Fragment


async def test_fragment_crosses_a_utf8_and_json_boundary():
    # Put the first byte of Ж at the end of the decoder's first block.
    prefix = b'[{"text":"'
    text = "a" * (16383 - len(prefix)) + 'Ж 🎓 ] } " \\'
    payload = json.dumps([dict(text=text, section="Раздел")], ensure_ascii=False).encode()

    async def frames():
        for n in range(len(payload)):
            yield payload[n : n + 1]

    assert [row async for row in fragments(frames())] == [Fragment(text, "Раздел")]


@pytest.mark.parametrize(
    "body",
    [
        b"[",
        b"[]!",
        b"[{},]",
        b"[null]",
        b'[{"text":"a"}]',
        b"[\xff]",
        rb'[{"text":"\ud800","section":""}]',
        b'[{"text":"a","section":"","n":NaN}]',
        b'[{"text":"' + b"x" * 65536 + b'","section":""}]',
    ],
)
async def test_bad_input(body):
    async def frames():
        yield body

    with pytest.raises(InvalidFragments):
        _ = [row async for row in fragments(frames())]


async def test_cancellation_and_retry_keep_positions(tmp_path):
    index = TantivyChunkIndex(tmp_path / "chunks")

    def visible():
        return [(row.position, row.text) for row in index.chunks(["key"], None, 20, 0)]

    waiting = asyncio.Event()

    async def interrupted():
        yield Fragment("partial", "")
        waiting.set()
        await asyncio.Event().wait()

    try:
        await index.replace("key", [Fragment("old", "")])
        task = asyncio.create_task(index.replace_stream("key", interrupted()))
        await asyncio.wait_for(waiting.wait(), 2)
        assert visible() == [(0, "old")]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert visible() == [(0, "old")]
        for _ in range(2):
            await index.replace("key", [Fragment("a", ""), Fragment("b", "")])
            assert visible() == [(0, "a"), (1, "b")]
    finally:
        index.close()


def test_late_http_error_preserves_old_index(tmp_path):
    app = create_chunks_app(lambda: TantivyChunkIndex(tmp_path / "chunks"))
    with TestClient(app) as client:
        schema = client.get("/schema/openapi.json").json()
        upload = schema["paths"]["/documents/{digest}"]["put"]["requestBody"]
        assert upload["content"]["application/json"]["schema"]["items"]["required"] == [
            "text",
            "section",
        ]
        endpoint = "/documents/key"
        assert client.put(endpoint, json=[{"text": "old", "section": ""}]).status_code == 204
        body = b"[" + b'{"text":"partial","section":""},' * 1200 + b"]"
        assert (
            client.put(
                endpoint, content=body, headers={"content-type": "application/json"}
            ).status_code
            == 400
        )
        rows = client.post("/search", json=dict(hashes=["key"], limit=5, offset=0)).json()
        assert [row["text"] for row in rows] == ["old"]


async def test_chunk_contract_replace_remove_and_scope(tmp_path):
    chunks = TantivyChunkIndex(tmp_path / "index")
    try:
        for digest in ["a" * 64, "b" * 64]:
            for value in ["previous", "current", "current"]:
                await chunks.replace(digest, [Fragment(value, "Section")])
        for digest in ["a" * 64, "b" * 64]:
            assert [h.sha256 for h in chunks.chunks([digest], "current", 10, 0)] == [digest]
            assert not chunks.chunks([digest], "previous", 10, 0)
            chunks.remove(digest)
            chunks.remove(digest)
            assert not chunks.chunks([digest], None, 10, 0)
    finally:
        chunks.close()


@pytest.mark.parametrize("method", ["missing", None, 7])
def test_invalid_factory_is_rejected_at_startup_and_closed(method, monkeypatch):
    class LegacyIndex:
        closed = 0

        async def replace(self, digest, rows):
            pytest.fail("Legacy replacement must not be called")

        def close(self):
            self.closed += 1

    index = LegacyIndex()
    if method != "missing":
        monkeypatch.setattr(index, "replace_stream", method, raising=False)
    with (
        pytest.RaisesGroup(pytest.RaisesExc(TypeError, match="requires replace_stream")),
        TestClient(create_chunks_app(lambda: cast(ChunkIndex, index))),
    ):
        pytest.fail("Invalid adapter must fail before serving requests")
    assert index.closed == 1


def test_stream_only_factory_preserves_http_replacement_contract(tmp_path):
    class StreamIndex:
        def __init__(self):
            self.index = TantivyChunkIndex(tmp_path / "index")
            self.closed = 0

        async def replace_stream(self, sha256: str, fragments: AsyncIterable[Fragment]) -> None:
            await self.index.replace_stream(sha256, fragments)

        def remove(self, sha256: str) -> None:
            self.index.remove(sha256)

        def chunks(
            self, hashes: Sequence[str], query: str | None, limit: int, offset: int
        ) -> Sequence[ChunkHit]:
            return self.index.chunks(hashes, query, limit, offset)

        def close(self) -> None:
            self.closed += 1
            self.index.close()

    index = StreamIndex()
    with TestClient(create_chunks_app(lambda: index)) as client:
        rows = [{"text": word, "section": "chapter"} for word in ["first", "second"]]
        for _ in range(2):
            assert client.put("/documents/key", json=rows).status_code == 204
            assert [(hit.position, hit.text) for hit in index.chunks(["key"], None, 5, 0)] == [
                (0, "first"),
                (1, "second"),
            ]
        assert client.put("/documents/key", content=b"[]").status_code == 204
        assert not index.chunks(["key"], None, 5, 0)
        for _ in range(2):
            assert client.delete("/documents/key").status_code == 204
    assert index.closed == 1


def test_search_does_not_expose_backend_only_fields(tmp_path):
    @dataclass(frozen=True)
    class InternalHit(ChunkHit):
        internal_note: str = "private"

    class InternalIndex(TantivyChunkIndex):
        def chunks(self, hashes, query, limit, offset) -> list[ChunkHit]:
            return [InternalHit("key", 0, "text", "section")]

    with TestClient(create_chunks_app(lambda: InternalIndex(tmp_path / "index"))) as client:
        response = client.post("/search", json=dict(hashes=["key"], limit=1, offset=0))
        assert response.status_code == 200
        assert response.json() == [
            {"sha256": "key", "position": 0, "text": "text", "section": "section"}
        ]
