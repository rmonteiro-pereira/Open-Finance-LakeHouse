"""The check of the public address passes only on a real refusal, never on a file that is just absent."""

import importlib.util
import json
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import unquote

import pytest

from ofl.publish import SCREEN_ONLY_SLICES

SCRIPT = Path(__file__).parents[1] / "tools/check_private_slices.py"
MARTS = "/snapshots/r1/marts/"
OPEN_FILE = f"{MARTS}mart_fx.parquet"
MISSING = (404, "application/xml", b"<Error><Code>NoSuchKey</Code><Key>%s</Key></Error>")
REFUSED = (403, "text/plain", b"refused")


def _load_script():
    spec = importlib.util.spec_from_file_location("check_private_slices", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check = _load_script()


class Store(BaseHTTPRequestHandler):
    """A public address with one open file. ``private_answer`` gives the answer for a private file from its raw path."""

    def __init__(self, private_answer, *args):
        self.private_answer = private_answer
        super().__init__(*args)

    def _answer(self):
        manifest = {"marts": [{"name": "mart_fx", "download": True, "path": OPEN_FILE[1:]}]}
        files = {
            "/snapshots/r1/manifest.json": json.dumps(manifest).encode(),
            OPEN_FILE: b"PAR1",
        }
        if self.path in files:
            return 200, "application/octet-stream", files[self.path]
        if unquote(self.path).removeprefix(MARTS).removesuffix(".parquet") in SCREEN_ONLY_SLICES:
            return self.private_answer(self.path)
        return MISSING

    def do_GET(self):
        status, content_type, body = self._answer()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


@pytest.fixture
def run(capsys):
    """Run the command against a local address and give its exit code and text."""
    servers = []

    def run_with(private_answer, run_id="r1"):
        server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Store, private_answer))
        servers.append(server)
        Thread(target=server.serve_forever, daemon=True).start()
        code = check.main([f"http://127.0.0.1:{server.server_port}/", run_id])
        return code, capsys.readouterr().out

    yield run_with
    for server in servers:
        server.shutdown()
        server.server_close()


def test_a_refusal_of_every_private_file_passes(run):
    code, text = run(lambda _path: REFUSED)
    assert code == 0
    assert text.startswith("OK ")
    assert all(name in text for name in SCREEN_ONLY_SLICES)


def test_a_refusal_that_says_not_found_in_its_own_way_passes(run):
    code, _ = run(lambda _path: (404, "text/html", b"<h1>Not found</h1>"))
    assert code == 0


def test_an_absent_file_that_nobody_refuses_fails(run):
    code, text = run(lambda _path: MISSING)
    assert code == 1
    assert text.count("proves nothing") == 2 * len(SCREEN_ONLY_SLICES)


def test_a_served_file_fails_and_none_of_its_content_is_printed(run):
    code, text = run(lambda _path: (200, "application/octet-stream", b"PAR1secret"))
    assert code == 1
    assert "SERVED" in text
    assert "secret" not in text


def test_a_rule_that_an_escaped_name_goes_around_fails(run):
    code, text = run(lambda path: MISSING if "%5F" in path else REFUSED)
    assert code == 1
    assert text.count("FAIL") == len(SCREEN_ONLY_SLICES)


@pytest.mark.parametrize("status", [429, 503])
def test_a_failure_of_the_moment_is_not_a_refusal(run, status):
    code, text = run(lambda _path: (status, "text/plain", b""))
    assert code == 1
    assert "not a refusal" in text


def test_a_snapshot_that_is_not_served_gives_no_proof(run):
    code, text = run(lambda _path: REFUSED, run_id="other")
    assert code == 1
    assert "open file" in text
