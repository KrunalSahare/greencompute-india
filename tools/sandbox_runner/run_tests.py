"""Run tests/test_*.py with the minipytest shim (offline sandbox only). Usage: python tools/sandbox_runner/run_tests.py [-k substr] [-v] [--log FILE]"""
from __future__ import annotations

import importlib
import inspect
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).parent))
import minipytest  # noqa: E402

minipytest.install()


def main() -> int:
    args = sys.argv[1:]
    sub = args[args.index("-k") + 1] if "-k" in args else ""
    verbose = "-v" in args
    log = Path(args[args.index("--log") + 1]) if "--log" in args else None
    lines, totals = [], {"PASS": 0, "FAIL": 0, "SKIP": 0}
    t0 = time.time()
    for path in sorted((ROOT / "tests").glob("test_*.py")):
        if sub and sub not in path.name:
            continue
        mod = importlib.import_module(f"tests.{path.stem}")
        cache: dict = {}
        for name, fn in inspect.getmembers(mod, inspect.isfunction):
            if name.startswith("test_") and fn.__module__ == mod.__name__:
                for label, status, detail in minipytest.run_function(fn, path.stem, cache):
                    totals[status] += 1
                    if verbose or status != "PASS":
                        lines.append(f"{status:5} {label}" + (f"  -- {detail.splitlines()[0]}" if detail and status == 'SKIP' else ""))
                    if status == "FAIL":
                        lines.append("      " + detail.replace("\n", "\n      "))
                    elif verbose and status == "PASS":
                        pass
    lines.append(f"\n{totals['PASS']} passed, {totals['FAIL']} failed, {totals['SKIP']} skipped in {time.time() - t0:.1f}s "
                 f"(minipytest stand-in runner, NOT real pytest)")
    out = "\n".join(lines)
    print(out)
    if log:
        log.write_text(out + "\n", encoding="utf-8")
    return 1 if totals["FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())
