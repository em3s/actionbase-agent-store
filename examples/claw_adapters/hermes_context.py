"""One-turn transfer of native Hermes-rendered context to the model bridge."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from secrets import token_urlsafe
from threading import Thread


@contextmanager
def memory_context_server():
    path = "/" + token_urlsafe(32)
    context = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != path or context:
                self.send_error(404)
                return
            self.connection.settimeout(5)
            try:
                size = int(self.headers.get("Content-Length", ""))
                if not 0 < size <= 1024 * 1024:
                    raise ValueError
                blocks = json.loads(self.rfile.read(size))
                if not isinstance(blocks, list) or len(blocks) > 2 or not all(isinstance(b, str) for b in blocks):
                    raise ValueError
            except (ValueError, UnicodeError, TimeoutError):
                self.send_error(400)
                return
            context.append("\n\n".join(blocks))
            self.send_response(204)
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}{path}", lambda: context[0]
        finally:
            server.shutdown()
            thread.join()
