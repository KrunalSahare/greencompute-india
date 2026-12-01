"""Minimal pytest-compatible shim used ONLY where real pytest cannot be installed (offline sandbox).

Supports the subset of pytest the GreenCompute tests use: plain asserts, parametrize, raises, approx,
importorskip, skip/skipif, tmp_path, monkeypatch and simple (optionally module-scoped) fixtures.
It is NOT a replacement for pytest. Run the real thing with:  python -m pytest
"""
from __future__ import annotations

import inspect
import math
import os
import re
import tempfile
import types
from pathlib import Path


class Skipped(Exception):
    pass


def skip(reason: str = ""):
    raise Skipped(reason)


def importorskip(name: str, reason: str | None = None):
    try:
        return __import__(name, fromlist=["_"])
    except Exception as exc:  # ImportError and broken installs
        raise Skipped(reason or f"could not import {name!r}: {exc}")


class approx:
    def __init__(self, expected, rel=1e-6, abs=1e-12):
        self.expected, self.rel, self.abs = expected, rel, abs

    def _eq(self, a, b):
        if isinstance(b, float) and math.isnan(b):
            return isinstance(a, float) and math.isnan(a)
        return abs_(a - b) <= max(self.abs, self.rel * abs_(b))

    def __eq__(self, actual):
        exp = self.expected
        if hasattr(exp, "__len__") and not isinstance(exp, str):
            actual = list(actual)
            return len(actual) == len(exp) and all(self._eq(float(a), float(b)) for a, b in zip(actual, exp))
        return self._eq(float(actual), float(exp))

    def __repr__(self):
        return f"approx({self.expected!r})"


abs_ = abs


class _Raises:
    def __init__(self, exc, match=None):
        self.exc, self.match, self.value = exc, match, None

    def __enter__(self):
        return self

    def __exit__(self, et, ev, tb):
        if et is None:
            raise AssertionError(f"DID NOT RAISE {self.exc}")
        if not issubclass(et, self.exc):
            return False
        if self.match and not re.search(self.match, str(ev)):
            raise AssertionError(f"exception message {str(ev)!r} does not match {self.match!r}")
        self.value = ev
        return True


def raises(exc, match=None):
    return _Raises(exc, match)


class _Mark:
    def parametrize(self, names, values, ids=None):
        names_l = [n.strip() for n in names.split(",")] if isinstance(names, str) else list(names)

        def deco(fn):
            fn._params = getattr(fn, "_params", []) + [(names_l, list(values))]
            return fn
        return deco

    def skipif(self, cond, reason=""):
        def deco(fn):
            if cond:
                fn._skip = reason
            return fn
        return deco

    def __getattr__(self, name):
        return lambda *a, **k: (lambda fn: fn)


mark = _Mark()
_FIXTURES: dict = {}


def fixture(fn=None, scope="function", **kw):
    def deco(f):
        f._fixture_scope = scope
        _FIXTURES[(f.__module__, f.__name__)] = f
        return f
    return deco(fn) if callable(fn) else deco


class MonkeyPatch:
    def __init__(self):
        self._undo = []

    def setattr(self, target, name, value=None):
        if isinstance(target, str):
            mod, _, attr = target.rpartition(".")
            value, name, target = name, attr, __import__(mod, fromlist=["_"])
        self._undo.append((target, name, getattr(target, name, None)))
        setattr(target, name, value)

    def setenv(self, k, v):
        self._undo.append((os.environ, k, os.environ.get(k)))
        os.environ[k] = str(v)

    def delenv(self, k, raising=True):
        if k in os.environ:
            self._undo.append((os.environ, k, os.environ[k]))
            del os.environ[k]

    def undo(self):
        for t, n, old in reversed(self._undo):
            if isinstance(t, os._Environ):
                (t.__setitem__(n, old) if old is not None else t.pop(n, None))
            else:
                setattr(t, n, old)
        self._undo.clear()


def install() -> types.ModuleType:
    import sys

    mod = types.ModuleType("pytest")
    for k in ("approx", "raises", "mark", "fixture", "importorskip", "skip"):
        setattr(mod, k, globals()[k])
    sys.modules["pytest"] = mod
    return mod


def _resolve(name, fn_module, cache, cleanup, params):
    if name in params:
        return params[name]
    if name == "tmp_path":
        d = tempfile.TemporaryDirectory()
        cleanup.append(d.cleanup)
        return Path(d.name)
    if name == "monkeypatch":
        mp = MonkeyPatch()
        cleanup.append(mp.undo)
        return mp
    fx = _FIXTURES.get((fn_module, name))
    if fx is None:
        raise RuntimeError(f"unknown fixture {name!r}")
    key = (fn_module, name)
    if fx._fixture_scope in ("module", "session") and key in cache:
        return cache[key]
    args = {a: _resolve(a, fn_module, cache, cleanup, params) for a in inspect.signature(fx).parameters}
    val = fx(**args)
    if inspect.isgenerator(val):
        gen = val
        val = next(gen)
        cleanup.append(lambda g=gen: next(g, None))
    if fx._fixture_scope in ("module", "session"):
        cache[key] = val
    return val


def expand(fn):
    sets = [{}]
    for names, values in getattr(fn, "_params", []):
        new = []
        for s in sets:
            for v in values:
                v = v if (len(names) > 1 and isinstance(v, (tuple, list))) else (v,) if len(names) == 1 else v
                new.append({**s, **dict(zip(names, v))})
        sets = new
    return sets


def run_function(fn, module_name, cache):
    results = []
    for i, params in enumerate(expand(fn)):
        label = f"{module_name}::{fn.__name__}" + (f"[{i}]" if len(expand(fn)) > 1 else "")
        if getattr(fn, "_skip", None) is not None:
            results.append((label, "SKIP", fn._skip))
            continue
        cleanup = []
        try:
            args = {a: _resolve(a, fn.__module__, cache, cleanup, params) for a in inspect.signature(fn).parameters}
            fn(**args)
            results.append((label, "PASS", ""))
        except Skipped as s:
            results.append((label, "SKIP", str(s)))
        except BaseException as e:  # noqa: BLE001
            import traceback

            results.append((label, "FAIL", "".join(traceback.format_exception_only(type(e), e)).strip()
                            + "\n" + "".join(traceback.format_tb(e.__traceback__)[-3:])))
        finally:
            for c in reversed(cleanup):
                try:
                    c()
                except Exception:
                    pass
    return results
