# Hadoop and HDFS: concepts and an inspection walkthrough

**Status: UNTESTED.** The Docker setup has never been started. Outputs below are what you should *expect to see*, not recorded results.

## Concepts

* **NameNode**: holds the namespace (directories, file names, permissions) and the block map (which blocks make up each file and which DataNodes hold them). It stores no file data. Lose its metadata and the files are unreachable.
* **DataNode**: stores the blocks on local disk, serves reads/writes, reports its blocks to the NameNode.
* **Blocks**: files are split into fixed-size blocks (default 128 MB; set to **16 MB** here via `dfs.blocksize` so small development files span several blocks).
* **Replication**: each block is copied to N DataNodes (default 3). Here N = 1 (single DataNode); on a real cluster you keep 3.
* **Data locality**: Spark schedules tasks on nodes that hold the blocks they read. In this single-node demo that is trivially true, but the URIs (`hdfs://namenode:8020/...`) are exactly what a cluster uses.

## Layout created by `gcctl hdfs init`

```
/greencompute/raw/<dataset>/            files exactly as ingested (energy_readings, weather_hourly, facilities, ...)
/greencompute/processed/bronze/         Parquet snapshot of raw (strings + _source_file, _ingest_ts)
/greencompute/processed/silver/         cleaned, enriched, partitioned year=/month=
/greencompute/analytical/gold/          aggregates, anomalies, dimensions
/greencompute/analytical/dq/            data-quality stats written by Spark
/greencompute/checkpoints/              Structured Streaming checkpoints
```

## Commands

```bash
python scripts/gcctl.py up bigdata
python scripts/gcctl.py hdfs init
python scripts/gcctl.py hdfs put --run dev          # hdfs dfs -put -f data/synthetic/dev/... /greencompute/raw/...
python scripts/gcctl.py hdfs ls
python scripts/gcctl.py hdfs verify                 # the three inspection commands below
# or directly:
docker compose exec -T namenode hdfs dfsadmin -report                       # live DataNodes, capacity, used
docker compose exec -T namenode hdfs dfs -du -h /greencompute/raw            # sizes per directory
docker compose exec -T namenode hdfs fsck /greencompute/raw -files -blocks -locations   # blocks per file and where they live
```
**Verify a successful upload:** `hdfs dfs -ls /greencompute/raw/energy_readings` lists one file per year; sizes equal the local files; `fsck` ends with `The filesystem under path '/greencompute/raw' is HEALTHY`;
with a 16 MB block size a 20 to 30 MB file shows 2 blocks. The Python route (`pipeline/orchestration.hdfs_upload`, used by Airflow) additionally compares local and HDFS byte sizes after every upload and raises on mismatch.

## How Spark and Hive use HDFS

* Spark jobs take `--base-uri hdfs://namenode:8020/greencompute` and read `.../raw/<dataset>`, write `.../processed/...` and `.../analytical/...`. Nothing is read through the driver's local disk.
* Hive tables are `EXTERNAL`: they only record a location and schema; dropping a table never deletes the Parquet. `MSCK REPAIR TABLE` registers the `year=/month=` directories Spark created as partitions.
* `gcctl export-gold` copies Gold from HDFS to `data/processed/gold` so the dashboard can read it.

## Dev-only settings (do not copy to production)

`dfs.permissions.enabled=false`, single replica, NameNode/WebHDFS ports published to localhost, `HADOOP_USER_NAME=hadoop`.
