import os
import subprocess
import sys
from pathlib import Path

import pytest


def parse_with_budget(source, rows):
    binary = Path(__file__).resolve().parents[1] / "api/target/release/agent-knowledge"
    with source.open("rb") as original:
        return subprocess.run(
            [binary, "--parse-markdown", str(source.stat().st_size * 4)],
            stdin=original,
            stdout=rows,
            env={**os.environ, "AK_PARSER_MEMORY_BYTES": str(48 * 1024 * 1024)},
            check=False,
        )


@pytest.mark.skipif(sys.platform != "linux", reason="release parser memory budget")
@pytest.mark.parametrize("prefix, fits", [(b"", True), (b"<div>\n", False)])
def test_parser_memory_budget(tmp_path, prefix, fits):
    source = tmp_path / "source.md"
    # Plain text streams. Raw HTML needs a mapping larger than the permitted address space.
    with source.open("wb") as output:
        output.write(prefix)
        for _ in range(64):
            output.write(b"word" * (256 * 1024))

    with (tmp_path / "rows").open("w+b") as rows:
        process = parse_with_budget(source, rows)
        if not fits:
            assert process.returncode != 0
            return
        process.check_returncode()
        assert rows.tell() > source.stat().st_size
        rows.seek(-1, os.SEEK_END)
        assert rows.read() == b"]"


@pytest.mark.skipif(sys.platform != "linux", reason="release parser memory budget")
@pytest.mark.parametrize(
    "prefix, row",
    [
        (b"", b"- Red **bold**\n- Blue `code`\n\n"),
        (b"| City | Total |\n|---|---|\n", b"| Kazan | 730 |\n"),
        (b"", b"Text <strong>important</strong> in this chapter.\n\n"),
    ],
)
def test_formatted_blocks_fit_parser_memory_budget(tmp_path, prefix, row):
    source = tmp_path / "source.md"
    with source.open("wb") as output:
        output.write(prefix)
        for _ in range(4 * 1024 * 1024 // len(row)):
            output.write(row)
    with (tmp_path / "rows").open("w+b") as rows:
        parse_with_budget(source, rows).check_returncode()
        rows.seek(-1, os.SEEK_END)
        assert rows.read() == b"]"
