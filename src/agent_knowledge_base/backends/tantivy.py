"""Disk-backed passage search. Filter the selected keys before ranking."""

from collections.abc import AsyncIterable, Callable, Sequence
from contextlib import contextmanager
from pathlib import Path

import tantivy as tv

from ..fragment_stream import from_sequence
from ..indexes import ChunkHit, Fragment

RERANK_LIMIT = 16


class TantivyChunkIndex:
    def __init__(self, path: Path, score: Callable[[str, str], float] | None = None):
        path.mkdir(parents=True, exist_ok=True)
        self.score = score
        fields = tv.SchemaBuilder()
        fields.add_text_field("body", stored=True, tokenizer_name="ru")
        fields.add_text_field("material", stored=True, tokenizer_name="raw")
        fields.add_integer_field("position", stored=True)
        fields.add_text_field("section", stored=True)
        fields.add_text_field("address", fast=True, tokenizer_name="raw")
        self.schema = fields.build()
        self.index = tv.Index(self.schema, path=str(path))
        self.analyzer = (
            tv.TextAnalyzerBuilder(tv.Tokenizer.simple())
            .filter(tv.Filter.lowercase())
            .filter(tv.Filter.stopword("Russian"))
            .filter(tv.Filter.stemmer("Russian"))
            .build()
        )
        self.index.register_tokenizer("ru", self.analyzer)
        self.writer = self.index.writer(16_000_000, 1)

    async def replace(self, sha256: str, fragments: Sequence[Fragment]) -> None:
        await self.replace_stream(sha256, from_sequence(fragments))

    @contextmanager
    def _replacement(self, sha256: str):
        try:
            self.writer.delete_documents_by_term("material", sha256)
            yield
            self.writer.commit()
        except BaseException:
            self.writer.rollback()
            raise
        self.index.reload()

    async def replace_stream(self, sha256: str, fragments: AsyncIterable[Fragment]) -> None:
        with self._replacement(sha256):
            position = 0
            async for block in fragments:
                fields = dict(
                    body=block.text,
                    material=sha256,
                    position=position,
                    section=block.section,
                    address=f"{sha256}\0{position:012d}",
                )
                self.writer.add_document(tv.Document.from_dict(fields, self.schema))
                position += 1

    def remove(self, sha256: str) -> None:
        with self._replacement(sha256):
            pass

    def close(self) -> None:
        self.writer.wait_merging_threads()

    def chunks(
        self, hashes: Sequence[str], query: str | None, limit: int, offset: int
    ) -> list[ChunkHit]:
        if not hashes:
            return []
        score = self.score
        if query is not None and score is not None and offset < RERANK_LIMIT:
            hits = self._search(hashes, query, max(RERANK_LIMIT, offset + limit), 0)
            if len(hits) > 1:
                hits[:RERANK_LIMIT] = sorted(
                    hits[:RERANK_LIMIT],
                    key=lambda hit: score(query, hit.text),
                    reverse=True,
                )
            return hits[offset : offset + limit]
        return self._search(hashes, query, limit, offset)

    def _search(self, hashes, query, limit, offset):
        search = self.index.searcher()
        if offset >= search.num_docs:
            return []
        scoped = tv.Query.term_set_query(self.schema, "material", list(hashes))
        if query is not None:
            words = dict.fromkeys(self.analyzer.analyze(query))
            if not words:
                return []
            terms = [
                (tv.Occur.Should, tv.Query.term_query(self.schema, "body", word)) for word in words
            ]
            scoped = tv.Query.boolean_query(
                [
                    (tv.Occur.Must, tv.Query.const_score_query(scoped, 0.0)),
                    (tv.Occur.Must, tv.Query.boolean_query(terms)),
                ]
            )
        result = []
        for _, address in search.search(
            scoped,
            limit=limit,
            offset=offset,
            count=False,
            order_by_field="address" if query is None else None,
            order=tv.Order.Asc if query is None else tv.Order.Desc,
        ).hits:
            doc = search.doc(address).to_dict()
            result.append(
                ChunkHit(
                    doc["material"][0],
                    doc["position"][0],
                    doc["body"][0],
                    doc["section"][0],
                )
            )
        return result
