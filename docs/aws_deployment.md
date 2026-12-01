# AWS readiness (S3, EC2, IAM, optional Glue/Athena)

**Status: UNTESTED. Documentation and generated artefacts only.** Nothing here was run against AWS. Costs: S3, EC2, Athena and data transfer are billed; delete resources you do not need.

## Why the code is "S3-ready"

Spark jobs take `--base-uri`, and every layer path is `<base>/<layer path>`. Using `s3a://YOUR_BUCKET/greencompute` as the base gives the same layout as HDFS:

```
s3://YOUR_BUCKET/greencompute/raw/<dataset>/
s3://YOUR_BUCKET/greencompute/processed/{bronze,silver}/...
s3://YOUR_BUCKET/greencompute/analytical/{gold,dq}/...
```
`GC_BASE_URI=s3a://YOUR_BUCKET/greencompute` overrides the default HDFS base for all Spark jobs (`common/config.storage_base_uri`).

## Suggested minimal setup

1. **S3:** create one private bucket (block public access ON, default encryption ON). Keep everything under the `greencompute/` prefix.
2. **IAM:** create a role for the EC2 instance (instance profile) using `aws/iam_policy.json` (replace `YOUR_BUCKET`). It grants list/read/write on the project prefix only; Athena/Glue statements are optional and use `"Resource": "*"` for brevity, so narrow them before real use. Prefer the instance role to access keys; never commit keys.
3. **EC2:** for development a single instance (e.g. 4 vCPU / 16 GB) is enough for the 876k-row dataset; the 21.9M-row dataset benefits from more memory. Install Docker or run Spark in local mode. Security group: SSH only from your IP; do **not** expose HDFS/Hive/Airflow/Kafka ports.
4. **Upload:** `aws s3 sync data/synthetic/ref s3://YOUR_BUCKET/greencompute/raw/` with the per-dataset layout (`energy_readings/`, `facilities/`, ...). The WebHDFS upload helper is HDFS-specific.
5. **Run Spark against S3:** the Hadoop S3A connector is not bundled with every Spark build; add it when submitting, for example
   `--packages org.apache.hadoop:hadoop-aws:3.3.4` (match your Spark's Hadoop version) and `--conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.InstanceProfileCredentialsProvider`.
   Then: `spark-submit ... spark/transformations/silver_clean.py --base-uri s3a://YOUR_BUCKET/greencompute`.
6. **Athena / Glue (optional):** `aws/athena_ddl.sql` is generated from the same schema as the Hive DDL (`python scripts/generate_ddl.py`). Replace `YOUR_BUCKET`, run it in Athena, then `MSCK REPAIR TABLE <table>;` for partitioned tables. The Q1-Q8 queries use portable SQL, but Athena (Trino/Presto) differs from HiveQL in places, so test each one.

## Not covered

EMR/Glue ETL job definitions, VPC design, KMS keys, cost controls, CloudFormation/Terraform. Also `gcctl` and the Airflow DAG's HDFS/Hive tasks target the Docker stack, not AWS.
