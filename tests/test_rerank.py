import hashlib
import io
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import numpy as np

from agent_knowledge_base.backends import rerank


def test_prepare_caches_only_runtime_files_and_repairs_tokenizer(tmp_path, monkeypatch):
    tokenizer = "sentencepiece.bpe.model"
    model = "onnx/model_quint8_avx2.onnx"
    downloads = []

    def checksum(data):
        return hashlib.sha256(data).hexdigest()

    def download(url, timeout):
        name = url.split(f"/{rerank.REV}/")[1].split("?")[0]
        downloads.append(name)
        return io.BytesIO(name.encode())

    def split(path, directory):
        assert path.read_bytes() == model.encode()
        for name in rerank.PREPARED:
            (directory / name).write_bytes(name.encode())

    monkeypatch.setattr(rerank, "CACHE", tmp_path)
    monkeypatch.setattr(rerank, "FILES", {n: checksum(n.encode()) for n in (model, tokenizer)})
    monkeypatch.setattr(
        rerank, "PREPARED", {n: checksum(n.encode()) for n in (rerank.HEAD, rerank.VOCAB)}
    )
    monkeypatch.setattr(rerank, "urlopen", download)
    monkeypatch.setattr(rerank, "_split_vocabulary", split)
    rerank.prepare()
    assert {p.name for p in tmp_path.iterdir()} == {tokenizer, rerank.HEAD, rerank.VOCAB}
    rerank.prepare()
    assert sorted(downloads) == sorted([model, tokenizer])
    (tmp_path / tokenizer).unlink()
    rerank.prepare()
    assert downloads[2:] == [tokenizer]


class DiskEmbeddingsTest(unittest.TestCase):
    def test_score_reads_only_distinct_token_rows_in_original_order(self):
        ids = np.array([[2, 0, 2]])
        tokens = {"input_ids": ids, "attention_mask": np.ones_like(ids)}
        session = Mock()
        session.run.return_value = [np.array([[3.5]])]
        with (
            TemporaryDirectory() as tmp,
            patch.object(rerank, "CACHE", Path(tmp)),
            patch(
                "transformers.XLMRobertaTokenizer",
                return_value=Mock(return_value=tokens),
            ),
            patch("onnxruntime.InferenceSession", return_value=session),
            patch.object(os, "pread", wraps=os.pread) as read,
        ):
            path = Path(tmp) / rerank.VOCAB
            with path.open("wb") as table:
                table.truncate(rerank.VOCAB_SIZE * rerank.WIDTH)
                table.seek(2 * rerank.WIDTH)
                table.write(b"\xff" * rerank.WIDTH)
            model = rerank.Reranker()
            for _ in range(2):
                self.assertEqual(model.score("question", "passage"), 3.5)
            self.assertEqual(read.call_count, 2)
            rows = session.run.call_args.args[1][rerank.ROWS_INPUT]
            self.assertEqual(rows.shape, (1, 3, rerank.WIDTH))
            np.testing.assert_array_equal(rows[0, :, 0], [255, 0, 255])
