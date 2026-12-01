"""gcctl command construction (dry-run). Verifies WHAT would be executed, not that Docker accepts it."""
import json
from pathlib import Path

import pytest
import yaml

from scripts import gcctl
from scripts.gcctl import Runner, main

ROOT_DIR = Path(__file__).resolve().parents[1]


def plan(*argv):
    r = Runner(dry_run=True)
    code = main(list(argv), runner=r)
    return code, r.history


def test_up_uses_one_compose_profile_per_request():
    _, h = plan("up", "core")
    assert h == [["docker", "compose", "--profile", "core", "up", "-d", "--build"]]
    _, h = plan("up", "bigdata", "orchestration")
    assert h[0][:6] == ["docker", "compose", "--profile", "bigdata", "--profile", "orchestration"]


def test_spark_jobs_are_submitted_to_the_cluster_with_hdfs_paths_and_options_before_the_script():
    _, h = plan("spark", "silver")
    cmd = h[0]
    assert cmd[:5] == ["docker", "compose", "exec", "-T", "spark-master"]
    assert "/opt/spark/bin/spark-submit" in cmd and "spark://spark-master:7077" in cmd
    script = cmd.index("/opt/greencompute/spark/transformations/silver_clean.py")
    assert cmd.index("--conf") < script and cmd[script + 1:] == ["--base-uri", "hdfs://namenode:8020/greencompute"]
    assert "spark.driver.host=spark-master" in cmd


def test_spark_all_runs_the_four_jobs_in_dependency_order():
    _, h = plan("spark", "all")
    order = [next(c for c in cmd if c.endswith(".py")).split("/")[-1] for cmd in h]
    assert order == ["bronze_ingest.py", "silver_clean.py", "gold_aggregate.py", "anomaly_detection.py"]


def test_hdfs_put_script_creates_layers_and_uploads_every_raw_dataset():
    _, h = plan("hdfs", "put", "--run", "demo")
    script = h[0][-1]
    for layer in ("raw", "processed/bronze", "processed/silver", "analytical/gold", "analytical/dq", "checkpoints"):
        assert f"hdfs dfs -mkdir -p /greencompute/{layer}" in script
    for ds in ("energy_readings", "weather_hourly", "facilities", "tariffs", "emission_factors", "cooling_systems", "renewable_info"):
        assert f"/greencompute/raw/{ds}/" in script
    assert "/greencompute-data/synthetic/demo/energy_readings/*" in script and script.startswith("set -e")


def test_hive_setup_runs_the_three_ddl_scripts_with_the_hdfs_base_injected():
    _, h = plan("hive", "setup")
    files = [cmd[cmd.index("-f") + 1] for cmd in h]
    assert files == ["/opt/greencompute/hive/ddl/01_create_database.sql", "/opt/greencompute/hive/ddl/02_create_tables.sql",
                     "/opt/greencompute/hive/ddl/03_repair_partitions.sql"]
    assert "base=hdfs://namenode:8020/greencompute" in h[1] and "jdbc:hive2://localhost:10000/;auth=noSasl" in h[0]


def test_hive_query_by_short_name_and_hivevars():
    _, h = plan("hive", "query", "q9", "--hivevar", "year=2024", "--hivevar", "month=3")
    cmd = h[0]
    assert cmd[-1] == "/opt/greencompute/hive/queries/q9_partition_pruning.hql" and cmd.count("--hivevar") == 2
    with pytest.raises(SystemExit):
        plan("hive", "query", "q99")


def test_bigdata_pipeline_sequence_and_skip_hive_flag():
    _, h = plan("bigdata", "pipeline", "--run", "dev")
    flat = [" ".join(c) for c in h]
    idx = lambda needle: next(i for i, s in enumerate(flat) if needle in s)
    assert idx("hdfs dfs -put") < idx("bronze_ingest.py") < idx("silver_clean.py") < idx("gold_aggregate.py") \
        < idx("anomaly_detection.py") < idx("02_create_tables.sql") < idx("hdfs dfs -get") < idx("pipeline.quality")
    _, h2 = plan("bigdata", "pipeline", "--skip-hive")
    assert not any("beeline" in " ".join(c) for c in h2)


def test_docker_exec_never_allocates_a_tty():
    for argv in (("spark", "all"), ("hive", "setup"), ("hdfs", "verify"), ("export-gold",)):
        _, h = plan(*argv)
        assert all(c[:5] == ["docker", "compose", "exec", "-T", c[4]] for c in h if c[0] == "docker")


def test_down_covers_all_profiles_and_volumes_are_opt_in():
    _, h = plan("down")
    assert h[0].count("--profile") == 4 and "--volumes" not in h[0]
    _, h = plan("down", "--volumes")
    assert "--volumes" in h[0]


def test_local_commands_use_the_current_python():
    import sys
    _, h = plan("local-pipeline", "--run", "x")
    assert h[0][:3] == [sys.executable, "-m", "pipeline.run_local"]
    _, h = plan("generate", "--facilities", "3")
    assert h[0][-2:] == ["--facilities", "3"]


def test_compose_file_structure_profiles_dependencies_and_secrets():
    d = yaml.safe_load((ROOT_DIR / "docker-compose.yml").read_text(encoding="utf-8"))
    svc = d["services"]
    assert {k: v["profiles"] for k, v in svc.items()} == {
        "mysql": ["core"], "app": ["core"], "namenode": ["bigdata"], "datanode": ["bigdata"], "spark-master": ["bigdata"],
        "spark-worker": ["bigdata"], "hive": ["bigdata"], "airflow": ["orchestration"], "kafka": ["kafka"]}
    assert svc["datanode"]["depends_on"]["namenode"]["condition"] == "service_healthy"
    assert all("mem_limit" in v for v in svc.values())            # every service is memory-bounded
    text = (ROOT_DIR / "docker-compose.yml").read_text(encoding="utf-8")
    assert "${MYSQL_ROOT_PASSWORD:-}" in text and "${MYSQL_PASSWORD:-}" in text   # empty default: NO secret in the file
    assert "MYSQL_ROOT_PASSWORD:?" not in text   # ':?' would break `--profile bigdata` (Compose checks inactive services too)
    import re
    assert not re.search(r"PASSWORD:\s*[A-Za-z0-9]", text)                      # no literal passwords
    assert "9870:9870" in text and "8081:8080" in text                            # Spark UI does not collide with Airflow 8080
    vols = {v.split(":")[0] for s in svc.values() for v in s.get("volumes", []) if not v.startswith(("./", "/"))}
    assert vols <= set(d["volumes"])


def test_hadoop_and_hive_config_files_are_valid_xml_and_consistent():
    import xml.dom.minidom
    for p in ("hadoop/configuration/core-site.xml", "hadoop/configuration/hdfs-site.xml", "docker/hive/hive-site.xml"):
        xml.dom.minidom.parse(str(ROOT_DIR / p))
    env = (ROOT_DIR / "hadoop/hadoop.env").read_text(encoding="utf-8")
    assert "CORE-SITE.XML_fs.defaultFS=hdfs://namenode:8020" in env and "dfs.replication=1" in env
    assert gcctl.BASE_URI == "hdfs://namenode:8020/greencompute"


def test_env_example_documents_variables_without_secrets():
    text = (ROOT_DIR / ".env.example").read_text(encoding="utf-8")
    for line in text.splitlines():
        if line.startswith(("MYSQL_PASSWORD", "MYSQL_ROOT_PASSWORD")):
            assert line.split("=", 1)[1] == ""
    assert "SPARK_WORKER_MEM_LIMIT" in text and ".env" in (ROOT_DIR / ".gitignore").read_text(encoding="utf-8")


def test_env_check_runs_and_reports_core_requirements():
    import contextlib, io
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = gcctl.check_env()
    out = buf.getvalue()
    assert "python >= 3.10" in out and "python:pandas" in out and "docker" in out and code in (0, 1)


def test_generate_and_test_pass_unknown_flags_through_but_other_commands_reject_them():
    _, h = plan("generate", "--facilities", "20", "--years", "5", "--output-format", "parquet")
    assert h[0][-6:] == ["--facilities", "20", "--years", "5", "--output-format", "parquet"]
    _, h = plan("test", "-k", "metrics", "-x")
    assert h[0][-3:] == ["-k", "metrics", "-x"]
    with pytest.raises(SystemExit):
        plan("up", "core", "--bogus")


def test_core_profile_refuses_to_start_without_passwords_but_other_profiles_do_not_need_them():
    with pytest.raises(SystemExit, match="MYSQL_ROOT_PASSWORD, MYSQL_PASSWORD"):
        gcctl.check_core_secrets({})
    with pytest.raises(SystemExit, match="MYSQL_PASSWORD"):
        gcctl.check_core_secrets({"MYSQL_ROOT_PASSWORD": "x", "MYSQL_PASSWORD": ""})
    gcctl.check_core_secrets({"MYSQL_ROOT_PASSWORD": "a", "MYSQL_PASSWORD": "b"})     # no exception
    import os
    saved = {k: os.environ.pop(k, None) for k in ("MYSQL_ROOT_PASSWORD", "MYSQL_PASSWORD")}
    try:
        _, h = plan("up", "bigdata")                                                   # dry run: bigdata never checks MySQL secrets
        assert h[0][3] == "bigdata"
        r = Runner(dry_run=False)
        r.run = lambda *a, **k: 0                                                      # never execute docker in a test
        r.compose = lambda *a, **k: 0
        with pytest.raises(SystemExit):
            main(["up", "core"], runner=r)
        assert main(["up", "bigdata"], runner=r) == 0
    finally:
        for k, v in saved.items():
            if v is not None:
                os.environ[k] = v
