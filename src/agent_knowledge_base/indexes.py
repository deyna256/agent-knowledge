"""Index contracts. All positions are zero-based within the same content hash."""

from collections.abc import AsyncIterable, Sequence
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Fragment:
    text: str
    section: str


@dataclass(frozen=True)
class ChunkHit:
    sha256: str
    position: int
    text: str
    section: str


class ChunkIndex(Protocol):
    """Read the stream to the end, then commit once. Keep old data on errors or cancellation.

    Do not collect the whole stream in memory. Number fragments from zero in input order.
    Repeating a write must give the same result. Filter by hash before ranking.
    Reads must be thread-safe.
    """

    async def replace_stream(self, sha256: str, fragments: AsyncIterable[Fragment]) -> None: ...
    def remove(self, sha256: str) -> None: ...
    def chunks(
        self, hashes: Sequence[str], query: str | None, limit: int, offset: int
    ) -> Sequence[ChunkHit]: ...
    def close(self) -> None: ...
