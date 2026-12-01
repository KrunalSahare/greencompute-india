"""WebHDFS client + HDFS upload/export logic, tested against an in-process fake NameNode/DataNode.

This validates OUR protocol handling (redirects, overwrite, status checks, recursive listing, size
verification). It is not evidence that a real Hadoop cluster accepts the calls - see PROJECT_STATUS.md.
"""
import pytest

from common.hdfs import HDFSError, WebHDFS
from pipeline.orchestration import (hdfs_export_gold, hdfs_init, hdfs_upload, raw_upload_plan, spark_submit_command,
                                    substitute_hivevars)
from tests.fake_webhdfs import FakeHDFS
from tests.helpers import dataset


def with_server():
    fs = FakeHDFS().start()
    return fs, WebHDFS(fs.url, "hadoop", timeout=5)


def test_mkdirs_put_get_roundtrip_and_status(tmp_path):
    fs, c = with_server()
    try:
        assert c.mkdirs("/greencompute/raw") and c.exists("/greencompute/raw") and not c.exists("/nope")
        src = tmp_path / "a.csv"
        src.write_bytes(b"x,y\n1,2\n" * 1000)
        assert c.put_file(src, "/greencompute/raw/a.csv") == src.stat().st_size
        assert c.status("/greencompute/raw/a.csv")["length"] == src.stat().st_size
        out = tmp_path / "back.csv"
        assert c.get_file("/greencompute/raw/a.csv", out) == src.stat().st_size
        assert out.read_bytes() == src.read_bytes()
    finally:
        fs.stop()


def test_overwrite_flag_and_delete(tmp_path):
    fs, c = with_server()
    try:
        f = tmp_path / "f.txt"
        f.write_bytes(b"one")
        c.put_file(f, "/d/f.txt")
        f.write_bytes(b"second")
        c.put_file(f, "/d/f.txt", overwrite=True)
        assert fs.files["/d/f.txt"] == b"second"
        with pytest.raises(HDFSError):
            c.put_file(f, "/d/f.txt", overwrite=False)
        assert c.delete("/d", recursive=True) and not fs.files
    finally:
        fs.stop()


def test_server_error_and_unreachable_host_raise_clear_errors(tmp_path):
    fs, c = with_server()
    f = tmp_path / "f.txt"
    f.write_bytes(b"x")
    try:
        fs.fail_create = True
        with pytest.raises(HDFSError, match="HTTP 500"):
            c.put_file(f, "/x/f.txt")
    finally:
        fs.stop()
    with pytest.raises(HDFSError, match="cannot reach"):
        WebHDFS("http://127.0.0.1:1", timeout=1).mkdirs("/x")


def test_raw_upload_plan_uses_dataset_directories():
    d = dataset("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)
    plan = dict((p.name, r) for p, r in raw_upload_plan(d))
    assert plan["energy_readings_2023.csv"] == "/greencompute/raw/energy_readings/energy_readings_2023.csv"
    assert plan["facilities.csv"] == "/greencompute/raw/facilities/facilities.csv"
    assert plan["weather_hourly.csv"] == "/greencompute/raw/weather_hourly/weather_hourly.csv"
    assert not any("ground_truth" in n for n in plan)


def test_hdfs_upload_creates_layers_uploads_all_files_and_is_idempotent():
    fs, c = with_server()
    try:
        d = dataset("tiny", facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)
        first = hdfs_upload(c, d)
        before = dict(fs.files)
        second = hdfs_upload(c, d)
        assert first["bytes"] == second["bytes"] > 0 and fs.files == before
        for layer in ("/greencompute/raw", "/greencompute/processed/bronze", "/greencompute/processed/silver",
                      "/greencompute/analytical/gold", "/greencompute/analytical/dq", "/greencompute/checkpoints"):
            assert layer in fs.dirs
        assert len(first["files"]) == len(raw_upload_plan(d))
    finally:
        fs.stop()


def test_hdfs_export_gold_preserves_partition_layout_and_skips_markers(tmp_path):
    fs, c = with_server()
    try:
        base = "/greencompute/analytical/gold"
        for rel, data in {"gold_daily_facility/year=2023/month=1/part-0.parquet": b"PAR1daily", "gold_daily_facility/_SUCCESS": b"",
                          "gold_daily_facility/year=2023/month=1/.part-0.parquet.crc": b"crc",
                          "dim_facilities/part-0.parquet": b"PAR1dim"}.items():
            fs.files[f"{base}/{rel}"] = data
            fs.dirs.add(base)
        res = hdfs_export_gold(c, tmp_path)
        assert res["files"] == 2
        assert (tmp_path / "gold_daily_facility/year=2023/month=1/part-0.parquet").read_bytes() == b"PAR1daily"
        assert not (tmp_path / "gold_daily_facility/_SUCCESS").exists()
    finally:
        fs.stop()


def test_spark_submit_command_and_hivevar_substitution():
    cmd = spark_submit_command("silver", master="spark://spark-master:7077", base_uri="hdfs://namenode:8020/greencompute")
    assert cmd == ["spark-submit", "--master", "spark://spark-master:7077", "--name", "greencompute-silver",
                   "/opt/greencompute/spark/transformations/silver_clean.py", "--base-uri", "hdfs://namenode:8020/greencompute"]
    assert substitute_hivevars("LOCATION '${hivevar:base}/x'", {"base": "hdfs://nn/gc"}) == "LOCATION 'hdfs://nn/gc/x'"
    with pytest.raises(KeyError, match="year"):
        substitute_hivevars("WHERE y = ${hivevar:year}", {})
