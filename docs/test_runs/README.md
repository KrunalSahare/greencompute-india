# Test run log

`sandbox_test_run.txt` lists every test result from the authoring sandbox (1 CPU core, 3.9 GB RAM, Python 3.12.3, pandas 3.0.6, numpy 2.5.4).

**It was produced by the stand-in runner in `tools/sandbox_runner/` because pytest could not be installed offline. It is NOT a real pytest run.**
Run `python -m pytest` on your machine for the authoritative result. The 7 skipped tests are the PySpark parity tests (`tests/test_spark_jobs.py`), which need PySpark and Java.
