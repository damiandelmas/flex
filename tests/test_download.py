"""A download that breaks or goes quiet is taken up again where it stopped, and one that brings nothing ends."""
import hashlib
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from flex.setup_steps import _parts

BODY = bytes(range(256)) * 4000


@pytest.fixture
def place(monkeypatch):
    parts = _parts()
    monkeypatch.setattr(parts, "QUIET", 1)
    monkeypatch.setattr(parts.time, "sleep", lambda _s: None)
    asked, end = [], threading.Event()

    class Server(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            asked.append(self.headers.get("Range"))
            start = int(asked[-1][6:-1]) if asked[-1] and self.path != "/no-ranges" else 0
            if self.path == "/never" and len(asked) > 1:
                return end.wait(20)
            self.send_response(206 if start else 200)
            self.send_header("Content-Length", str(len(BODY) - start))
            self.end_headers()
            first = len(asked) == 1
            self.wfile.write(BODY[start:len(BODY) // 2] if first else BODY[start:])
            self.wfile.flush()
            if first and self.path != "/breaks":
                end.wait(20)            # quiet, with the connection open
            self.close_connection = True

        def log_message(self, *_a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield parts, f"http://127.0.0.1:{server.server_port}", asked
    end.set()
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("how", ["goes-quiet", "breaks"])
def test_it_goes_on_from_where_it_stopped(place, tmp_path, how):
    parts, url, asked = place
    parts.download(f"{url}/{how}", tmp_path / "x.part", lambda _line: None)
    assert (tmp_path / "x.part").read_bytes() == BODY and asked == [None, f"bytes={len(BODY) // 2}-"]


def test_a_server_without_ranges_sends_it_whole_again(place, tmp_path):
    parts, url, _asked = place
    parts.download(f"{url}/no-ranges", tmp_path / "x", lambda _line: None)
    assert (tmp_path / "x").read_bytes() == BODY


def test_one_that_brings_nothing_ends_and_keeps_what_came(place, tmp_path):
    parts, url, _asked = place
    began = time.monotonic()
    with pytest.raises(OSError):
        parts.download(f"{url}/never", tmp_path / "x", lambda _line: None)
    assert time.monotonic() - began < 15 and (tmp_path / "x").stat().st_size == len(BODY) // 2


def test_the_model_goes_on_from_what_an_earlier_setup_left(place, tmp_path, monkeypatch):
    from flex.onnx import fetch
    _parts, url, asked = place
    monkeypatch.setattr(fetch, "MODEL_DIR", tmp_path)
    monkeypatch.setattr(fetch, "BASE_URL", url)
    monkeypatch.setattr(fetch, "FILES", [("model.onnx", "breaks", hashlib.sha256(BODY).hexdigest())])
    left = fetch.model_dir() / "model.onnx.part"
    left.write_bytes(BODY[:1000])
    fetch.download_model()
    assert asked[0] == "bytes=1000-" and fetch.model_ready() and not left.exists()
