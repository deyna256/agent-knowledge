"""Index contracts. All positions are zero-based within the same content hash."""

from collections.abc import Sequence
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
    """Replace/remove are idempotent. Filter by hash before ranking. Reads are thread-safe."""

    async def replace(self, sha256: str, fragments: Sequence[Fragment]) -> None: ...
    def remove(self, sha256: str) -> None: ...
    def chunks(
        self, hashes: Sequence[str], query: str | None, limit: int, offset: int
    ) -> Sequence[ChunkHit]: ...
    def close(self) -> None: ...
