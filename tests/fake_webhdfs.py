"""In-process fake of the WebHDFS REST endpoints used by common/hdfs.py (NameNode + DataNode on one port).

Implements the documented semantics (307 redirect to a DataNode for CREATE/OPEN, JSON for the rest).
It verifies the CLIENT's protocol handling; it is NOT a real Hadoop NameNode.
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, unquote, urlparse


class FakeHDFS:
    def __init__(self):
        self.files: dict[str, bytes] = {}
        self.dirs: set[str] = {"/"}
        self.fail_create: bool = False
        self._server = HTTPServer(("127.0.0.1", 0), self._handler())
        self.url = f"http://127.0.0.1:{self._server.server_port}"
        self._t = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self):
        self._t.start()
        return self

    def stop(self):
        self._server.shutdown()
        self._server.server_close()

    def _handler(self):
        fs = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, obj=None, headers=None, body=None):
                data = body if body is not None else (json.dumps(obj).encode() if obj is not None else b"")
                self.send_response(code)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _parse(self):
                u = urlparse(self.path)
                return u.path, {k: v[0] for k, v in parse_qs(u.query).items()}

            def do_PUT(self):
                path, q = self._parse()
                if path.startswith("/datanode/"):
                    n = int(self.headers.get("Content-Length", 0))
                    fs.files[unquote(path[len("/datanode"):])] = self.rfile.read(n)
                    return self._send(201)
                p = unquote(path[len("/webhdfs/v1"):])
                if q.get("op") == "MKDIRS":
                    parts = p.strip("/").split("/")
                    for i in range(1, len(parts) + 1):
                        fs.dirs.add("/" + "/".join(parts[:i]))
                    return self._send(200, {"boolean": True})
                if q.get("op") == "CREATE":
                    if fs.fail_create:
                        return self._send(500, {"RemoteException": {"message": "boom"}})
                    if p in fs.files and q.get("overwrite") != "true":
                        return self._send(403, {"RemoteException": {"exception": "FileAlreadyExistsException"}})
                    return self._send(307, headers={"Location": f"{fs.url}/datanode{p}"})
                self._send(400)

            def do_GET(self):
                path, q = self._parse()
                if path.startswith("/datanode/"):
                    return self._send(200, body=fs.files[unquote(path[len("/datanode"):])])
                p = unquote(path[len("/webhdfs/v1"):]).rstrip("/") or "/"
                op = q.get("op")
                if op == "OPEN":
                    if p not in fs.files:
                        return self._send(404, {"RemoteException": {"exception": "FileNotFoundException"}})
                    return self._send(307, headers={"Location": f"{fs.url}/datanode{p}"})
                if op == "GETFILESTATUS":
                    if p in fs.files:
                        return self._send(200, {"FileStatus": {"pathSuffix": "", "type": "FILE", "length": len(fs.files[p])}})
                    if p in fs.dirs:
                        return self._send(200, {"FileStatus": {"pathSuffix": "", "type": "DIRECTORY", "length": 0}})
                    return self._send(404, {"RemoteException": {"exception": "FileNotFoundException"}})
                if op == "LISTSTATUS":
                    prefix = p.rstrip("/") + "/"
                    items = {}
                    for f in fs.files:
                        if f.startswith(prefix):
                            rest = f[len(prefix):]
                            head = rest.split("/")[0]
                            items[head] = ({"pathSuffix": head, "type": "FILE", "length": len(fs.files[f])} if "/" not in rest
                                           else {"pathSuffix": head, "type": "DIRECTORY", "length": 0})
                    for d in fs.dirs:
                        if d.startswith(prefix) and d != p:
                            head = d[len(prefix):].split("/")[0]
                            items.setdefault(head, {"pathSuffix": head, "type": "DIRECTORY", "length": 0})
                    return self._send(200, {"FileStatuses": {"FileStatus": list(items.values())}})
                self._send(400)

            def do_DELETE(self):
                path, q = self._parse()
                p = unquote(path[len("/webhdfs/v1"):])
                gone = [f for f in fs.files if f == p or f.startswith(p.rstrip("/") + "/")]
                for f in gone:
                    del fs.files[f]
                return self._send(200, {"boolean": bool(gone)})

        return H
