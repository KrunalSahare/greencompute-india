"""Minimal WebHDFS REST client (standard library only).

Why WebHDFS: Airflow and helper scripts can talk to HDFS over HTTP without installing Hadoop
client binaries. Implements the documented REST semantics:
  MKDIRS, CREATE (two-step: NameNode answers 307 + DataNode Location, then PUT the bytes),
  OPEN (GET, redirected to a DataNode), GETFILESTATUS, LISTSTATUS, DELETE.

NOTE: run it from INSIDE the Docker network (DataNode redirects use container addresses).
From the Windows host use `docker compose exec namenode hdfs dfs ...` instead (see scripts/gcctl.py).
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


class HDFSError(RuntimeError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):  # surface 307 so the two-step CREATE can be done explicitly
        return None


class WebHDFS:
    def __init__(self, base_url: str, user: str = "hadoop", timeout: float = 60.0):
        self.base_url, self.user, self.timeout = base_url.rstrip("/"), user, timeout
        self._plain = urllib.request.build_opener()
        self._noredir = urllib.request.build_opener(_NoRedirect)

    # ------------------------------------------------------------------ plumbing
    def _url(self, path: str, op: str, **params) -> str:
        q = {"op": op, "user.name": self.user, **{k: str(v).lower() if isinstance(v, bool) else v for k, v in params.items()}}
        return f"{self.base_url}/webhdfs/v1{urllib.parse.quote(path)}?{urllib.parse.urlencode(q)}"

    def _json(self, method: str, url: str) -> dict:
        req = urllib.request.Request(url, method=method)
        try:
            with self._plain.open(req, timeout=self.timeout) as r:
                body = r.read()
        except urllib.error.HTTPError as e:
            raise HDFSError(f"{method} {url} -> HTTP {e.code}: {e.read()[:300]!r}") from e
        except urllib.error.URLError as e:
            raise HDFSError(f"cannot reach {self.base_url}: {e.reason}") from e
        return json.loads(body) if body else {}

    # ------------------------------------------------------------------ operations
    def mkdirs(self, path: str) -> bool:
        return bool(self._json("PUT", self._url(path, "MKDIRS")).get("boolean"))

    def exists(self, path: str) -> bool:
        try:
            self._json("GET", self._url(path, "GETFILESTATUS"))
            return True
        except HDFSError as e:
            if "HTTP 404" in str(e):
                return False
            raise

    def status(self, path: str) -> dict:
        return self._json("GET", self._url(path, "GETFILESTATUS"))["FileStatus"]

    def list_status(self, path: str) -> list[dict]:
        return self._json("GET", self._url(path, "LISTSTATUS"))["FileStatuses"]["FileStatus"]

    def list_files(self, path: str) -> list[tuple[str, int]]:
        """Recursive (path, size) of all files below ``path``."""
        out: list[tuple[str, int]] = []
        for item in self.list_status(path):
            child = f"{path.rstrip('/')}/{item['pathSuffix']}" if item["pathSuffix"] else path
            if item["type"] == "DIRECTORY":
                out += self.list_files(child)
            else:
                out.append((child, int(item["length"])))
        return out

    def delete(self, path: str, recursive: bool = True) -> bool:
        return bool(self._json("DELETE", self._url(path, "DELETE", recursive=recursive)).get("boolean"))

    def put_file(self, local: Path, hdfs_path: str, overwrite: bool = True) -> int:
        """Upload ``local`` to ``hdfs_path``. Returns bytes written."""
        local = Path(local)
        size = local.stat().st_size
        step1 = urllib.request.Request(self._url(hdfs_path, "CREATE", overwrite=overwrite), method="PUT")
        try:
            self._noredir.open(step1, timeout=self.timeout)
            raise HDFSError(f"NameNode did not redirect CREATE for {hdfs_path}")
        except urllib.error.HTTPError as e:
            if e.code not in (307, 302):
                raise HDFSError(f"CREATE {hdfs_path} -> HTTP {e.code}: {e.read()[:300]!r}") from e
            location = e.headers.get("Location")
        except urllib.error.URLError as e:
            raise HDFSError(f"cannot reach {self.base_url}: {e.reason}") from e
        if not location:
            raise HDFSError("redirect without Location header")
        with open(local, "rb") as fh:
            req = urllib.request.Request(location, data=fh, method="PUT",
                                         headers={"Content-Type": "application/octet-stream", "Content-Length": str(size)})
            try:
                with self._plain.open(req, timeout=max(self.timeout, 600)) as r:
                    if r.status not in (200, 201):
                        raise HDFSError(f"DataNode write returned HTTP {r.status}")
            except urllib.error.HTTPError as e:
                raise HDFSError(f"DataNode write failed: HTTP {e.code}: {e.read()[:300]!r}") from e
        return size

    def get_file(self, hdfs_path: str, local: Path, chunk: int = 1 << 20) -> int:
        local = Path(local)
        local.parent.mkdir(parents=True, exist_ok=True)
        req = urllib.request.Request(self._url(hdfs_path, "OPEN"), method="GET")
        total = 0
        try:
            with self._plain.open(req, timeout=max(self.timeout, 600)) as r, open(local, "wb") as out:
                for block in iter(lambda: r.read(chunk), b""):
                    out.write(block)
                    total += len(block)
        except urllib.error.HTTPError as e:
            raise HDFSError(f"OPEN {hdfs_path} -> HTTP {e.code}") from e
        return total


def client_from_env() -> WebHDFS:
    from common import config

    return WebHDFS(config.WEBHDFS_URL, config.HDFS_USER)
