"""JSON records shared by the client and server of the private index HTTP API."""

from typing import TypedDict

from .indexes import ChunkHit


class ChunkBody(TypedDict):
    sha256: str
    position: int
    text: str
    section: str


def chunk_body(hit: ChunkHit) -> ChunkBody:
    return ChunkBody(sha256=hit.sha256, position=hit.position, text=hit.text, section=hit.section)
