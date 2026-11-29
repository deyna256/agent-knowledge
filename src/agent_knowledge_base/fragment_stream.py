"""Decode a JSON array incrementally, retaining at most one unfinished fragment."""

import codecs
import json
import re
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Iterable

import msgspec

from .indexes import Fragment

# A generated record contains at most 480 text characters and six 256-character headings.
# 64 KiB also accommodates their JSON escape sequences.
RECORD_LIMIT = 64 * 1024
WHITESPACE = re.compile(r"[ \t\n\r]*")


class InvalidFragments(ValueError):
    pass


async def blocks(chunks: AsyncIterable[bytes]) -> AsyncIterator[bytes]:
    # Coalesce tiny network frames so a partial JSON string is decoded only a few times.
    size = 16 * 1024
    buf = bytearray()
    async for chunk in chunks:
        view = memoryview(chunk)
        while view:
            take = min(size - len(buf), len(view))
            buf.extend(view[:take])
            view = view[take:]
            if len(buf) == size:
                yield bytes(buf)
                buf.clear()
    if buf:
        yield bytes(buf)


def invalid_constant(value: str):
    raise InvalidFragments("Invalid JSON number")


async def fragments(chunks: AsyncIterable[bytes]) -> AsyncGenerator[Fragment]:
    decoder = json.JSONDecoder(parse_constant=invalid_constant)
    utf8 = codecs.getincrementaldecoder("utf-8")()
    pending = ""
    state = "array"

    def consume(text: str, final: bool = False) -> Iterable[Fragment]:
        nonlocal pending, state
        data = pending + text
        pos = 0
        while pos < len(data):
            space = WHITESPACE.match(data, pos)
            assert space is not None  # The pattern also matches the empty string.
            pos = space.end()
            if pos == len(data):
                break
            token = data[pos]
            if state in {"first", "item"} and token == "{":
                start = pos
                try:
                    row, pos = decoder.raw_decode(data, pos)
                except (ValueError, RecursionError) as exc:
                    if final or len(data[start:].encode()) >= RECORD_LIMIT:
                        raise InvalidFragments("Invalid or oversized fragment") from exc
                    break
                if len(data[start:pos].encode()) > RECORD_LIMIT:
                    raise InvalidFragments("Fragment exceeds 64 KiB")
                try:
                    item = msgspec.convert(row, Fragment)
                    if "\\" in data[start:pos]:
                        item.text.encode()
                        item.section.encode()
                except (msgspec.ValidationError, UnicodeEncodeError) as exc:
                    raise InvalidFragments("Expected fragment text and section") from exc
                state = "separator"
                yield item
                continue
            if state == "array" and token == "[":
                state = "first"
            elif state in {"first", "separator"} and token == "]":
                state = "done"
            elif state == "separator" and token == ",":
                state = "item"
            else:
                raise InvalidFragments("Expected an array of fragments")
            pos += 1
        pending = data[pos:]

    try:
        async for chunk in blocks(chunks):
            for item in consume(utf8.decode(chunk)):
                yield item
        for item in consume(utf8.decode(b"", final=True), final=True):
            yield item
    except UnicodeDecodeError as exc:
        raise InvalidFragments("Expected UTF-8 JSON") from exc
    if state != "done":
        raise InvalidFragments("Incomplete fragment array")


async def from_sequence(items: Iterable[Fragment]) -> AsyncIterator[Fragment]:
    for item in items:
        yield item
