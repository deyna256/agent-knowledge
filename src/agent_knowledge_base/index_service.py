"""Private HTTP server for the passage index."""

import asyncio
import logging
import os
import secrets
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from litestar import Litestar, Request, delete, post, put
from litestar.exceptions import HTTPException
from litestar.openapi.spec import OpenAPIMediaType, OpenAPIType, Operation, RequestBody, Schema
from litestar.params import FromPath, JSONBody

from .fragment_stream import InvalidFragments, fragments
from .index_wire import ChunkBody, chunk_body
from .indexes import ChunkIndex
from .logging import configuration

logger = logging.getLogger("agent_knowledge.chunks")


@dataclass
class ChunkSearch:
    hashes: list[str]
    limit: int
    offset: int
    query: str | None = None

    def __post_init__(self):
        if self.limit < 1 or self.offset < 0:
            raise ValueError("Expected a positive limit and nonnegative offset")


@dataclass
class FragmentUpload(Operation):
    def __post_init__(self):
        # Litestar reads annotated request bodies eagerly. Describe the streamed body separately.
        names = ["text", "section"]
        row = Schema(
            type=OpenAPIType.OBJECT,
            properties={name: Schema(type=OpenAPIType.STRING) for name in names},
            required=names,
        )
        array = Schema(type=OpenAPIType.ARRAY, items=row)
        self.request_body = RequestBody(
            content={"application/json": OpenAPIMediaType(schema=array)}, required=True
        )


@put("/documents/{digest:str}", status_code=204, operation_class=FragmentUpload)
async def replace(digest: FromPath[str], request: Request) -> None:
    started = time.monotonic()
    count = 0
    fields = {
        "storage_key": digest,
        "job_id": request.headers.get("X-Index-Job"),
        "stage": "chunks",
    }
    logger.info("chunks.started", extra={"fields": fields})
    async with request.app.state.writer:
        index = request.app.state.index
        rows = fragments(request.stream())

        async def counted():
            nonlocal count
            async for row in rows:
                count += 1
                yield row

        stream = counted()
        try:
            await index.replace_stream(digest, stream)
        except Exception as exc:
            logger.error(
                "chunks.failed",
                extra={
                    "fields": {
                        **fields,
                        "reason": "invalid_fragments"
                        if isinstance(exc, InvalidFragments)
                        else "storage",
                        "error_type": type(exc).__name__,
                        "fragments": count,
                        "elapsed_ms": round((time.monotonic() - started) * 1000),
                    }
                },
            )
            if isinstance(exc, InvalidFragments):
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            raise
        else:
            logger.info(
                "chunks.replaced",
                extra={
                    "fields": {
                        **fields,
                        "fragments": count,
                        "elapsed_ms": round((time.monotonic() - started) * 1000),
                    }
                },
            )
        finally:
            await stream.aclose()
            await rows.aclose()


@delete("/documents/{digest:str}", status_code=204)
async def remove(digest: FromPath[str], request: Request) -> None:
    async with request.app.state.writer:
        try:
            request.app.state.index.remove(digest)
        except Exception as exc:
            logger.error(
                "chunks.remove_failed",
                extra={
                    "fields": {
                        "storage_key": digest,
                        "stage": "cleanup",
                        "error_type": type(exc).__name__,
                    }
                },
            )
            raise
        logger.info("chunks.removed", extra={"fields": {"storage_key": digest, "stage": "cleanup"}})


@post("/search", status_code=200)
async def search(data: JSONBody[ChunkSearch], request: Request) -> list[ChunkBody]:
    hits = await asyncio.to_thread(
        request.app.state.index.chunks, data.hashes, data.query, data.limit, data.offset
    )
    return [chunk_body(hit) for hit in hits]


def open_chunks() -> ChunkIndex:
    from .backends.rerank import Reranker, prepare
    from .backends.tantivy import TantivyChunkIndex

    prepare()
    return TantivyChunkIndex(Path(os.environ["AK_INDEX_DIR"]) / "tantivy", Reranker().score)


def create_chunks_app(factory: Callable[[], ChunkIndex] = open_chunks) -> Litestar:
    document_limit = int(os.getenv("AK_MAX_DOCUMENT_BYTES", "524288000"))
    if document_limit < 1:
        raise ValueError("AK_MAX_DOCUMENT_BYTES must be positive")
    token = os.getenv("AK_INDEX_TOKEN")

    async def authenticate(request: Request) -> None:
        if token and not secrets.compare_digest(
            request.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()
        ):
            raise HTTPException(status_code=401, detail="Invalid index credentials")

    @asynccontextmanager
    async def lifespan(app: Litestar):
        try:
            app.state.index = factory()
        except Exception as exc:
            logger.error(
                "service.start_failed", extra={"fields": {"error_type": type(exc).__name__}}
            )
            raise
        logger.info("service.started")
        app.state.writer = asyncio.Lock()
        try:
            if not callable(getattr(app.state.index, "replace_stream", None)):
                raise TypeError("Chunk index requires replace_stream(digest, fragments)")
            yield
        finally:
            app.state.index.close()

    # Serialized fragments include section paths as well as the original text.
    return Litestar(
        [replace, remove, search],
        lifespan=[lifespan],
        before_request=authenticate,
        request_max_body_size=document_limit * 4,
        logging_config=configuration(),
    )
