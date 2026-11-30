import os
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.skipif(sys.platform != "linux", reason="release parser memory budget")
@pytest.mark.parametrize("prefix, fits", [(b"", True), (b"<div>\n", False)])
def test_parser_memory_budget(tmp_path, prefix, fits):
    source = tmp_path / "source.md"
    # Plain text streams. Raw HTML needs a mapping larger than the permitted address space.
    with source.open("wb") as output:
        output.write(prefix)
        for _ in range(64):
            output.write(b"word" * (256 * 1024))

    binary = Path(__file__).resolve().parents[1] / "api/target/release/agent-knowledge"
    with source.open("rb") as original, (tmp_path / "rows").open("w+b") as rows:
        process = subprocess.run(
            [binary, "--parse-markdown", str(source.stat().st_size * 4)],
            stdin=original,
            stdout=rows,
            env={**os.environ, "AK_PARSER_MEMORY_BYTES": str(48 * 1024 * 1024)},
            check=False,
        )
        if not fits:
            assert process.returncode != 0
            return
        process.check_returncode()
        assert rows.tell() > source.stat().st_size
        rows.seek(-1, os.SEEK_END)
        assert rows.read() == b"]"
