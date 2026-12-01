"""Hardware / software environment capture for benchmark reports."""
from __future__ import annotations

import os
import platform
import shutil
import subprocess
import threading
import time


def total_ram_gb() -> float | None:
    try:
        import psutil

        return round(psutil.virtual_memory().total / 1024 ** 3, 2)
    except Exception:
        return None


def java_version() -> str | None:
    java = shutil.which("java")
    if not java:
        return None
    try:
        out = subprocess.run([java, "-version"], capture_output=True, text=True, timeout=10)
        return (out.stderr or out.stdout).splitlines()[0]
    except Exception:
        return None


def environment(spark_master: str | None = None) -> dict:
    import numpy
    import pandas

    info = {
        "platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version(),
        "cpu_count": os.cpu_count(), "total_ram_gb": total_ram_gb(),
        "pandas": pandas.__version__, "numpy": numpy.__version__, "java": java_version(),
        "spark_master": spark_master,
    }
    try:
        import pyspark

        info["pyspark"] = pyspark.__version__
    except ImportError:
        info["pyspark"] = None
    try:
        import pyarrow

        info["pyarrow"] = pyarrow.__version__
    except ImportError:
        info["pyarrow"] = None
    return info


class PeakMemory:
    """Samples resident memory of this process (and children, e.g. the Spark JVM) in a thread."""

    def __init__(self, interval: float = 0.05):
        self.interval, self.peak, self._stop = interval, 0, threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _rss(self) -> int:
        import psutil

        p = psutil.Process()
        total = p.memory_info().rss
        for c in p.children(recursive=True):
            try:
                total += c.memory_info().rss
            except Exception:
                pass
        return total

    def _run(self):
        while not self._stop.is_set():
            try:
                self.peak = max(self.peak, self._rss())
            except Exception:
                return
            time.sleep(self.interval)

    def __enter__(self):
        try:
            import psutil  # noqa: F401
        except ImportError:
            self._t = None
            return self
        self._t.start()
        return self

    def __exit__(self, *exc):
        if self._t is not None:
            self._stop.set()
            self._t.join(timeout=1)

    @property
    def peak_mb(self) -> float | None:
        return round(self.peak / 1024 ** 2, 1) if self._t is not None else None
