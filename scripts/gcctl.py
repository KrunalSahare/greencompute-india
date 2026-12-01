"""gcctl - one control script for GreenCompute India (Windows, macOS, Linux).

    python scripts/gcctl.py env-check
    python scripts/gcctl.py generate --facilities 10 --years 2
    python scripts/gcctl.py local-pipeline
    python scripts/gcctl.py up core|bigdata|orchestration|kafka     (docker compose profiles)
    python scripts/gcctl.py bigdata pipeline        # upload -> Spark -> Hive -> export, one command
    python scripts/gcctl.py bigdata verify          # PASS/FAIL checks for every big-data service
    python scripts/gcctl.py --dry-run bigdata pipeline   # print every command without running it

Every Docker/Spark/Hive command is assembled here so PowerShell, bash and Airflow behave identically.
Docker-based commands are UNTESTED in the authoring environment (no Docker); the command construction is unit-tested.
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import socket
import subprocess
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from common import config  # noqa: E402
from common.schema import RAW_DATASETS  # noqa: E402
from pipeline.orchestration import JOBS, spark_conf_args, spark_submit_command  # noqa: E402

HDFS_BASE = config.HDFS_BASE
HIVE_JDBC = "jdbc:hive2://localhost:10000/;auth=noSasl"
SPARK_MASTER = "spark://spark-master:7077"
BASE_URI = "hdfs://namenode:8020" + HDFS_BASE
PROFILES = ("core", "bigdata", "orchestration", "kafka")
PORTS = {"mysql": 3306, "dashboard": 8501, "namenode-ui": 9870, "hdfs-rpc": 8020, "spark-master": 7077,
         "spark-ui": 8081, "hive": 10000, "airflow": 8080, "kafka": 29092}


class Runner:
    """Runs (or, with dry_run, only records) commands."""

    def __init__(self, dry_run: bool = False, cwd: Path = ROOT):
        self.dry_run, self.cwd, self.history = dry_run, cwd, []

    def run(self, cmd: list[str], check: bool = True, capture: bool = False, env: dict | None = None):
        self.history.append(cmd)
        print("$ " + " ".join(shlex.quote(c) for c in cmd), flush=True)
        if self.dry_run:
            return "" if capture else 0
        res = subprocess.run(cmd, cwd=self.cwd, env={**os.environ, **(env or {})}, text=True,
                             capture_output=capture, encoding="utf-8", errors="replace")
        if check and res.returncode != 0:
            if capture:
                print(res.stdout, res.stderr, file=sys.stderr)
            raise SystemExit(f"command failed with exit code {res.returncode}: {cmd[0]} {cmd[1] if len(cmd) > 1 else ''}")
        return res.stdout if capture else res.returncode

    # -- docker helpers ------------------------------------------------------------------------
    def compose(self, *args: str, profiles: tuple = (), **kw):
        pre = [x for p in profiles for x in ("--profile", p)]
        return self.run(["docker", "compose", *pre, *args], **kw)

    def exec(self, service: str, *cmd: str, **kw):
        return self.compose("exec", "-T", service, *cmd, **kw)


def check_core_secrets(environ=None) -> None:
    """The core profile needs MySQL passwords; there are deliberately no defaults. Fail early with a clear message."""
    environ = os.environ if environ is None else environ
    missing = [k for k in ("MYSQL_ROOT_PASSWORD", "MYSQL_PASSWORD") if not environ.get(k)]
    if missing:
        raise SystemExit(f"Set {', '.join(missing)} in .env (copy .env.example to .env) before starting the 'core' profile. "
                         "There are no default passwords by design.")


# ------------------------------------------------------------------------------------- env-check
def check_env() -> int:
    rows = []

    def add(name, ok, detail, required=True):
        rows.append((name, "OK" if ok else ("MISSING" if required else "optional-missing"), detail))

    add("python >= 3.10", sys.version_info >= (3, 10), sys.version.split()[0])
    for mod, req in (("numpy", True), ("pandas", True), ("pyarrow", False), ("streamlit", False), ("plotly", False),
                     ("pytest", False), ("pyspark", False), ("pymysql", False), ("kafka", False), ("pyhive", False)):
        try:
            m = __import__(mod)
            add(f"python:{mod}", True, getattr(m, "__version__", ""), req)
        except ImportError:
            add(f"python:{mod}", False, "pip install -r requirements*.txt", req)
    java = shutil.which("java")
    add("java (only for local PySpark)", bool(java), java or "not found", False)
    docker = shutil.which("docker")
    add("docker", bool(docker), docker or "not found (needed for core/bigdata/orchestration/kafka profiles)", False)
    if docker:
        try:
            out = subprocess.run(["docker", "compose", "version", "--short"], capture_output=True, text=True, timeout=20)
            add("docker compose v2", out.returncode == 0, out.stdout.strip() or out.stderr.strip()[:80], False)
            mem = subprocess.run(["docker", "info", "--format", "{{.MemTotal}}"], capture_output=True, text=True, timeout=20)
            if mem.returncode == 0 and mem.stdout.strip().isdigit():
                gb = int(mem.stdout.strip()) / 1024 ** 3
                add("docker memory >= 8 GB for bigdata", gb >= 8, f"{gb:.1f} GB allocated", False)
        except Exception as exc:  # noqa: BLE001
            add("docker daemon", False, str(exc)[:80], False)
    try:
        import psutil

        add("host RAM", True, f"{psutil.virtual_memory().total / 1024 ** 3:.1f} GB total, {psutil.virtual_memory().available / 1024 ** 3:.1f} GB free", False)
    except ImportError:
        pass
    busy = []
    for name, port in PORTS.items():
        with socket.socket() as s:
            s.settimeout(0.3)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                busy.append(f"{name}:{port}")
    add("ports free", not busy, "in use: " + ", ".join(busy) if busy else "all free (or services already running)", False)
    add(".env present", (ROOT / ".env").exists(), "copy .env.example to .env and set passwords", False)
    width = max(len(r[0]) for r in rows)
    for n, st, d in rows:
        print(f"{n:<{width}}  {st:<17} {d}")
    return 1 if any(st == "MISSING" for _, st, _ in rows) else 0


# ------------------------------------------------------------------------------------- HDFS
def hdfs_upload_script(run: str, fmt_ext: str = "*") -> str:
    """Shell script executed INSIDE the NameNode container (project data dir is mounted at /greencompute-data)."""
    src = f"/greencompute-data/synthetic/{run}"
    lines = ["set -e"]
    for layer in config.LAYER_PATHS.values():
        lines.append(f"hdfs dfs -mkdir -p {HDFS_BASE}/{layer}")
    for ds in RAW_DATASETS:
        lines.append(f"hdfs dfs -mkdir -p {HDFS_BASE}/raw/{ds}")
        pattern = f"{src}/energy_readings/*" if ds == "energy_readings" else f"{src}/{ds}.{fmt_ext}"
        lines.append(f"hdfs dfs -put -f {pattern} {HDFS_BASE}/raw/{ds}/")
    lines.append(f"hdfs dfs -du -h {HDFS_BASE}/raw")
    return "; ".join(lines)


def cmd_hdfs(r: Runner, a) -> int:
    if a.action == "init":
        r.exec("namenode", "bash", "-c", "; ".join(["set -e"] + [f"hdfs dfs -mkdir -p {HDFS_BASE}/{p}" for p in config.LAYER_PATHS.values()]
                                                 + [f"hdfs dfs -ls {HDFS_BASE}"]))
    elif a.action == "put":
        r.exec("namenode", "bash", "-c", hdfs_upload_script(a.run))
    elif a.action == "ls":
        r.exec("namenode", "hdfs", "dfs", "-ls", "-R", a.path or HDFS_BASE)
    elif a.action == "verify":
        # NameNode / DataNode state, space used, and the block layout of the uploaded raw files
        r.exec("namenode", "hdfs", "dfsadmin", "-report")
        r.exec("namenode", "hdfs", "dfs", "-du", "-h", f"{HDFS_BASE}/raw")
        r.exec("namenode", "bash", "-c", f"hdfs fsck {HDFS_BASE}/raw -files -blocks -locations | tail -40")
    return 0


# ------------------------------------------------------------------------------------- Spark
def spark_cmd(job: str, extra: list[str] | None = None) -> list[str]:
    return spark_submit_command(job, project_dir="/opt/greencompute", master=SPARK_MASTER,
                                spark_submit="/opt/spark/bin/spark-submit", base_uri=BASE_URI, extra=extra,
                                conf=spark_conf_args("spark-master"))


def cmd_spark(r: Runner, a) -> int:
    jobs = list(JOBS) if a.job == "all" else [a.job]
    for job in jobs:
        extra = ["--format", a.format] if job == "bronze" else None
        r.exec("spark-master", *spark_cmd(job, extra))
    return 0


# ------------------------------------------------------------------------------------- Hive
def beeline(*args: str) -> list[str]:
    return ["beeline", "-u", HIVE_JDBC, *args]


def cmd_hive(r: Runner, a) -> int:
    if a.action == "setup":
        r.exec("hive", *beeline("-f", "/opt/greencompute/hive/ddl/01_create_database.sql"))
        r.exec("hive", *beeline("--hivevar", f"base={BASE_URI}", "-f", "/opt/greencompute/hive/ddl/02_create_tables.sql"))
        r.exec("hive", *beeline("-f", "/opt/greencompute/hive/ddl/03_repair_partitions.sql"))
    elif a.action == "query":
        qdir = ROOT / "hive" / "queries"
        matches = sorted(p.name for p in qdir.iterdir() if p.name.startswith(a.name + "_") or p.stem == a.name)
        if not matches:
            raise SystemExit(f"no query named {a.name!r}; available: {sorted(p.name for p in qdir.iterdir())}")
        hv = []
        for kv in a.hivevar or []:
            hv += ["--hivevar", kv]
        r.exec("hive", *beeline(*hv, "-f", f"/opt/greencompute/hive/queries/{matches[0]}"))
    elif a.action == "shell":
        r.compose("exec", "hive", *beeline())
    return 0


def cmd_export(r: Runner, a) -> int:
    dest = "/greencompute-data/processed/gold"
    r.exec("namenode", "bash", "-c", f"set -e; rm -rf {dest}; mkdir -p /greencompute-data/processed; "
                                    f"hdfs dfs -get {HDFS_BASE}/analytical/gold {dest}; ls {dest}")
    return 0


def http_ok(url: str, needle: str | None = None) -> tuple[bool, str]:
    try:
        with urllib.request.urlopen(url, timeout=8) as resp:
            body = resp.read(200_000).decode("utf-8", "replace")
            return (needle in body if needle else True), f"HTTP {resp.status}"
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)[:80]


def cmd_bigdata(r: Runner, a) -> int:
    if a.action == "pipeline":
        cmd_hdfs(r, argparse.Namespace(action="put", run=a.run, path=None))
        cmd_spark(r, argparse.Namespace(job="all", format=a.format))
        if not a.skip_hive:
            cmd_hive(r, argparse.Namespace(action="setup"))
        cmd_export(r, a)
        r.run([sys.executable, "-m", "pipeline.quality", "--gold", str(config.GOLD_DIR)])
        print("\nBig-data pipeline finished. Start the dashboard: python scripts/gcctl.py dashboard")
        return 0
    if a.action == "verify":
        results: list[tuple[str, bool, str]] = []
        if r.dry_run:
            print("[dry-run] would check: docker compose ps, NameNode JMX (live DataNodes), HDFS raw/gold listings, "
                  "Spark master UI + running worker, HiveServer2 SHOW TABLES + row counts, Hive vs Gold row counts")
            return 0
        ok, d = http_ok("http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState", '"NumLiveDataNodes" : 1')
        results.append(("HDFS NameNode up, 1 live DataNode", ok, d))
        out = r.exec("namenode", "hdfs", "dfs", "-ls", f"{HDFS_BASE}/raw/energy_readings", capture=True, check=False)
        results.append(("HDFS raw readings present", "energy_readings_" in (out or ""), "hdfs dfs -ls"))
        ok, d = http_ok("http://localhost:8081/", "Alive Workers")
        results.append(("Spark master UI reachable", ok, d))
        out = r.exec("hive", *beeline("-e", "SHOW TABLES IN greencompute"), capture=True, check=False)
        results.append(("Hive tables created", "gold_monthly_facility" in (out or ""), "beeline SHOW TABLES"))
        out = r.exec("hive", *beeline("--silent=true", "--outputformat=csv2", "-e",
                                       "SELECT COUNT(*) FROM greencompute.gold_monthly_facility"), capture=True, check=False)
        cnt = [ln for ln in (out or "").splitlines() if ln.strip().isdigit()]
        results.append(("Hive can read Parquet (monthly rows > 0)", bool(cnt) and int(cnt[-1]) > 0, f"count={cnt[-1] if cnt else 'n/a'}"))
        out = r.exec("hive", *beeline("-f", "/opt/greencompute/hive/queries/q3_avg_pue_by_city.sql"), capture=True, check=False)
        results.append(("Hive analytical query q3 runs", "pue" in (out or "").lower(), "q3_avg_pue_by_city.sql"))
        w = max(len(x[0]) for x in results)
        for name, ok, detail in results:
            print(f"{'PASS' if ok else 'FAIL'}  {name:<{w}}  {detail}")
        return 0 if all(x[1] for x in results) else 1
    return 0


# ------------------------------------------------------------------------------------- Kafka / MySQL
def cmd_kafka(r: Runner, a) -> int:
    boot = "localhost:29092"
    py = sys.executable
    if a.action == "topics":
        r.run([py, "-m", "ingestion.kafka.topics", "--bootstrap", boot])
    elif a.action == "produce":
        r.run([py, "-m", "ingestion.kafka.producer", "--bootstrap", boot, "--limit", str(a.limit), "--speed", str(a.speed)])
    elif a.action == "consume":
        r.run([py, "-m", "ingestion.kafka.consumer", "--bootstrap", boot, "--group", a.group, "--max-messages", str(a.limit)])
    elif a.action == "stream":  # Spark Structured Streaming inside the cluster
        conf = spark_conf_args("spark-master") + ["--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"]
        cmd = spark_submit_command("anomalies", master=SPARK_MASTER, spark_submit="/opt/spark/bin/spark-submit", conf=conf)
        cmd[-1] = "/opt/greencompute/spark/streaming/kafka_stream.py"
        r.exec("spark-master", *cmd, "--base-uri", BASE_URI, "--bootstrap", "kafka:9092", "--once")
    elif a.action == "describe":
        r.exec("kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe")
    elif a.action == "groups":
        r.exec("kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092", "--describe", "--all-groups")
    return 0


def cmd_mysql(r: Runner, a) -> int:
    if a.action == "load":
        r.run([sys.executable, "-m", "ingestion.loaders.mysql_loader", "--gold", str(config.GOLD_DIR), "--reference",
               str(config.SYNTHETIC_DIR / a.run)])
    elif a.action == "verify":
        code = ("import sys; sys.path.insert(0, '.'); from ingestion.loaders.mysql_loader import connect_mysql; c = connect_mysql(); "
                "cur = c.cursor(); [print(t, cur.execute('SELECT COUNT(*) FROM ' + t) and cur.fetchone()[0]) for t in "
                "('data_centres','energy_consumption','water_consumption','renewable_energy','weather_data','sustainability_metrics','carbon_factors','electricity_tariffs','cooling_systems')]")
        r.run([sys.executable, "-c", code])
    return 0


# ------------------------------------------------------------------------------------- parser / main
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="gcctl", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true", help="print commands without executing them")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("env-check")
    sub.add_parser("generate", help="pass-through: all further arguments go to the generator")
    lp = sub.add_parser("local-pipeline")
    lp.add_argument("--run", default=config.DEFAULT_RUN_NAME)
    lp.add_argument("--format", default="auto")
    sub.add_parser("test", help="pass-through: all further arguments go to pytest")
    sub.add_parser("dashboard")
    u = sub.add_parser("up")
    u.add_argument("profile", choices=PROFILES, nargs="+")
    d = sub.add_parser("down")
    d.add_argument("--volumes", action="store_true", help="also delete data volumes (HDFS, MySQL, Airflow)")
    sub.add_parser("status")
    h = sub.add_parser("hdfs")
    h.add_argument("action", choices=["init", "put", "ls", "verify"])
    h.add_argument("--run", default=config.DEFAULT_RUN_NAME)
    h.add_argument("--path")
    s = sub.add_parser("spark")
    s.add_argument("job", choices=["all", *JOBS])
    s.add_argument("--format", default="csv", choices=["csv", "json", "parquet"])
    hv = sub.add_parser("hive")
    hv.add_argument("action", choices=["setup", "query", "shell"])
    hv.add_argument("name", nargs="?", default="")
    hv.add_argument("--hivevar", action="append", help="key=value, repeatable (q9 needs year and month)")
    sub.add_parser("export-gold")
    b = sub.add_parser("bigdata")
    b.add_argument("action", choices=["pipeline", "verify"])
    b.add_argument("--run", default=config.DEFAULT_RUN_NAME)
    b.add_argument("--format", default="csv", choices=["csv", "json", "parquet"])
    b.add_argument("--skip-hive", action="store_true")
    k = sub.add_parser("kafka")
    k.add_argument("action", choices=["topics", "produce", "consume", "stream", "describe", "groups"])
    k.add_argument("--limit", type=int, default=2000)
    k.add_argument("--speed", type=float, default=0.0)
    k.add_argument("--group", default="greencompute-energy")
    m = sub.add_parser("mysql")
    m.add_argument("action", choices=["load", "verify"])
    m.add_argument("--run", default=config.DEFAULT_RUN_NAME)
    return p


def main(argv: list[str] | None = None, runner: Runner | None = None) -> int:
    parser = build_parser()
    a, rest = parser.parse_known_args(argv)
    if rest and a.cmd not in ("generate", "test"):
        parser.error(f"unrecognized arguments: {' '.join(rest)}")
    a.rest = rest  # pass-through arguments (generate / test only)
    r = runner or Runner(a.dry_run)
    py = sys.executable
    if a.cmd == "env-check":
        return check_env()
    if a.cmd == "generate":
        return r.run([py, "-m", "ingestion.generators.generate", *a.rest])
    if a.cmd == "local-pipeline":
        return r.run([py, "-m", "pipeline.run_local", "--input", str(config.SYNTHETIC_DIR / a.run), "--run", a.run, "--format", a.format])
    if a.cmd == "test":
        return r.run([py, "-m", "pytest", *a.rest], check=False)
    if a.cmd == "dashboard":
        return r.run([py, "-m", "streamlit", "run", "app/Home.py"])
    if a.cmd == "up":
        if "core" in a.profile and not r.dry_run:
            check_core_secrets()
        return r.compose("up", "-d", "--build", profiles=tuple(a.profile))
    if a.cmd == "down":
        return r.compose("down", *(["--volumes"] if a.volumes else []), profiles=PROFILES)
    if a.cmd == "status":
        return r.compose("ps", "-a", profiles=PROFILES)
    handler = {"hdfs": cmd_hdfs, "spark": cmd_spark, "hive": cmd_hive, "export-gold": cmd_export, "bigdata": cmd_bigdata,
               "kafka": cmd_kafka, "mysql": cmd_mysql}[a.cmd]
    return handler(r, a)


if __name__ == "__main__":
    sys.exit(main())
