"""Score the first 16 BM25 hits jointly with the question using the mMARCO cross-encoder."""

import hashlib
import os
import shutil
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

MODEL = "cross-encoder/mmarco-mMiniLMv2-L12-H384-v1"
REV = "1427fd652930e4ba29e8149678df786c240d8825"
CACHE = Path(os.getenv("AK_MODEL_DIR", Path.home() / ".cache/agent-knowledge")) / (
    "mmarco-" + REV[:8]
)
TOKENIZER = "sentencepiece.bpe.model"
ONNX_MODEL = "onnx/model_quint8_avx2.onnx"
FILES = {
    ONNX_MODEL: "6c2513767fb63d008a4377bef7a7a3555433d9436342bb53e35a3a72ffc52d4b",
    TOKENIZER: "cfc8146abe2a0488e9e2a0c56de7952f7c11ab059eca145a0a727afce0db2865",
}
HEAD = "mmarco-head.onnx"
VOCAB = "word-embeddings.u8"
WIDTH = 384
VOCAB_SIZE = 250002
ROWS_INPUT = "/roberta/embeddings/word_embeddings/Gather_output_0_quantized"
PREPARED = {
    HEAD: "abd02911715fdccc7eff732b6545b2718888c29c699d0476c97fb1fc6ce726fc",
    VOCAB: "08364daa387ff2b8490db04b3ed2636ffbd9b96d3e67e675e57c5f33858a6f14",
}


def matches(path, checksum):
    if not path.is_file():
        return False
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() == checksum


def _download(name: str, directory: Path) -> Path:
    path = directory / Path(name).name
    with (
        urlopen(
            f"https://huggingface.co/{MODEL}/resolve/{REV}/{name}?download=true", timeout=120
        ) as src,
        path.open("wb") as out,
    ):
        shutil.copyfileobj(src, out, 65536)
    if not matches(path, FILES[name]):
        raise ValueError("Unexpected reranker checksum")
    return path


def prepare():
    CACHE.mkdir(parents=True, exist_ok=True)
    tokenizer_ready = matches(CACHE / TOKENIZER, FILES[TOKENIZER])
    weights_ready = all(matches(CACHE / name, digest) for name, digest in PREPARED.items())
    if tokenizer_ready and weights_ready:
        return
    with TemporaryDirectory(dir=CACHE) as tmp:
        directory = Path(tmp)
        if not tokenizer_ready:
            _download(TOKENIZER, directory).replace(CACHE / TOKENIZER)
        if not weights_ready:
            original = CACHE / Path(ONNX_MODEL).name
            if not matches(original, FILES[ONNX_MODEL]):
                original = _download(ONNX_MODEL, directory)
            _split_vocabulary(original, directory)
            if not all(matches(directory / name, digest) for name, digest in PREPARED.items()):
                raise ValueError("Unexpected prepared mMARCO weights")
            for name in PREPARED:
                (directory / name).replace(CACHE / name)


def _split_vocabulary(original: Path, directory: Path):
    import onnx

    model = onnx.load(original)
    graph = model.graph
    (gather,) = (node for node in graph.node if ROWS_INPUT in node.output)
    (weight,) = (w for w in graph.initializer if w.name == gather.input[0])
    if (
        gather.op_type != "Gather"
        or gather.attribute
        or gather.input[1] != "input_ids"
        or list(weight.dims) != [VOCAB_SIZE, WIDTH]
        or weight.data_type != onnx.TensorProto.UINT8
    ):
        raise ValueError("Unexpected mMARCO word embedding layout")
    (directory / VOCAB).write_bytes(weight.raw_data)
    graph.input.append(
        onnx.helper.make_tensor_value_info(
            ROWS_INPUT, weight.data_type, ["batch_size", "sequence_length", WIDTH]
        )
    )
    graph.node.remove(gather)
    graph.initializer.remove(weight)
    onnx.checker.check_model(model)
    onnx.save(model, directory / HEAD)


class Reranker:
    def __init__(self):
        import onnxruntime as ort
        from transformers import XLMRobertaTokenizer

        self.tokens = XLMRobertaTokenizer(str(CACHE / TOKENIZER))
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = opts.inter_op_num_threads = 1
        opts.enable_cpu_mem_arena = False
        self.session = ort.InferenceSession(
            str(CACHE / HEAD),
            opts,
            providers=["CPUExecutionProvider"],
        )
        path = CACHE / VOCAB
        if path.stat().st_size != VOCAB_SIZE * WIDTH:
            raise ValueError("Invalid mMARCO vocabulary size. Run just model.")

        @lru_cache(maxsize=4096)
        def read_row(token_id):
            with path.open("rb", buffering=0) as vocabulary:
                row = os.pread(vocabulary.fileno(), WIDTH, token_id * WIDTH)
            if len(row) != WIDTH:
                raise ValueError("Incomplete mMARCO embedding row")
            return row

        self.read_row = read_row

    def score(self, question, passage):
        import numpy as np

        tokens = self.tokens(
            question,
            passage,
            max_length=256,
            truncation=True,
            return_token_type_ids=False,
            return_tensors="np",
            verbose=False,
        )
        ids = tokens["input_ids"]
        data = b"".join(self.read_row(int(i)) for i in ids.flat)
        feed = {
            "input_ids": ids,
            "attention_mask": tokens["attention_mask"],
            ROWS_INPUT: np.frombuffer(data, dtype=np.uint8).reshape(*ids.shape, WIDTH),
        }
        return float(np.asarray(self.session.run(None, feed)[0]).item())


if __name__ == "__main__":
    prepare()
