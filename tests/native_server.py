import os
import socket
import subprocess
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import httpx


def wait_states(client, scope):
    deadline = time.monotonic() + 8
    while True:
        rows = client.post("/index/status", json={"scope": scope}).raise_for_status().json()
        if all(row["status"] != "processing" for row in rows):
            return rows
        assert time.monotonic() < deadline, rows
        time.sleep(0.01)


@contextmanager
def native_server(name="agent-knowledge", **settings):
    binary = Path(__file__).resolve().parents[1] / "api/target/release" / name
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    def identify_job(request):
        if name == "agent-knowledge-graph" and request.method == "PUT":
            request.headers.setdefault("X-Index-Job", uuid.uuid4().hex)

    with (
        subprocess.Popen(
            [binary], env={**os.environ, **settings, "AK_HOST": "127.0.0.1", "AK_PORT": str(port)}
        ) as proc,
        httpx.Client(
            base_url=f"http://127.0.0.1:{port}", event_hooks={"request": [identify_job]}
        ) as client,
    ):
        try:
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                assert proc.poll() is None, "Native API exited on startup"
                try:
                    if client.get("/").status_code in (401, 404, 405):
                        break
                except httpx.ConnectError:
                    pass
                time.sleep(0.02)
            else:
                raise TimeoutError("Native API startup")
            yield client
        finally:
            proc.terminate()
            proc.wait(timeout=8)
