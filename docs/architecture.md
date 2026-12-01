# Architecture

All diagrams are Mermaid (rendered by GitHub). Verification status of each component: `PROJECT_STATUS.md`.

## 1. Data flow and layers

```mermaid
flowchart LR
  subgraph Sources
    G[Synthetic generator<br/>seeded, configurable]
    P[Public datasets<br/>connectors, manual ingest]
    K[Kafka replay<br/>optional]
  end
  G --> RAW
  P --> RAW
  K -.-> SS[Spark Structured Streaming]
  subgraph Storage
    RAW[(Raw / landing<br/>CSV · JSONL · Parquet)]
    BRZ[(Bronze<br/>typed-as-string snapshot<br/>+ ingest metadata)]
    SLV[(Silver<br/>validated · repaired · enriched<br/>partition year/month)]
    GLD[(Gold<br/>daily · monthly · profile · anomalies · dims<br/>partition year/month)]
  end
  RAW -->|validate + land| BRZ
  BRZ -->|clean, join weather/tariff/EF| SLV
  SLV -->|aggregate, metrics, anomalies| GLD
  SS --> GLD
  GLD --> HV[Hive external tables]
  GLD --> DASH[Streamlit dashboard]
  GLD --> MY[MySQL summaries]
```

The pandas engine and the Spark engine implement the same rules and write the same Gold schema (`common/schema.py` is the single
source of truth for columns, Hive DDL and the MySQL loader).

## 2. Big Data deployment (Docker Compose profile `bigdata`)

```mermaid
flowchart TB
  subgraph host[Your machine]
    UI1[NameNode UI :9870] ~~~ UI2[Spark UI :8081] ~~~ UI3[HiveServer2 :10000]
    data[./data mounted into containers]
  end
  subgraph net[Docker network 'greencompute_default']
    NN[namenode<br/>hdfs://namenode:8020] <--> DN[datanode]
    SM[spark-master :7077<br/>driver runs here] <--> SW[spark-worker]
    HV[hive<br/>embedded Derby metastore]
  end
  SW -->|read/write Parquet| DN
  HV -->|external tables| DN
  data --- NN
```

## 3. Airflow big-data DAG (`greencompute_bigdata_pipeline`)

```mermaid
flowchart LR
  gen[generate_data] --> val[validate_raw] --> up[hdfs_upload] --> br[spark_bronze] --> sl[spark_silver] --> gate[silver_quality_gate]
  gate --> gold[spark_gold]
  gate --> an[spark_anomalies]
  gold --> hon{hive_enabled}
  an --> hon
  hon --> hc[hive_create_tables] --> hr[hive_repair_partitions] --> hs[hive_smoke_query]
  gold --> ex[export_gold]
  an --> ex
  hs --> ex
  ex --> qc[quality_checks] --> dash[prepare_dashboard]
```
`export_gold` uses trigger rule `none_failed_min_one_success`, so skipping the Hive branch (`GC_ENABLE_HIVE=false`) does not block it.
The local DAG is the linear `generate_data >> validate_raw >> run_pipeline >> quality_checks >> prepare_dashboard`.

## 4. `gcctl bigdata pipeline` sequence

```mermaid
sequenceDiagram
  participant U as You
  participant C as gcctl.py
  participant N as namenode
  participant S as spark-master
  participant H as hive
  U->>C: bigdata pipeline --run dev
  C->>N: hdfs dfs -mkdir / -put (raw datasets)
  C->>S: spark-submit bronze_ingest.py
  C->>S: spark-submit silver_clean.py
  C->>S: spark-submit gold_aggregate.py
  C->>S: spark-submit anomaly_detection.py
  C->>H: beeline -f 01/02/03 DDL (external tables + MSCK REPAIR)
  C->>N: hdfs dfs -get gold to ./data/processed/gold
  C->>C: python -m pipeline.quality
  C-->>U: dashboard-ready outputs
```

## 5. Relational model (MySQL)

```mermaid
erDiagram
  cooling_systems ||--o{ data_centres : "cooling_type"
  data_centres ||--o{ energy_consumption : "facility_id (daily)"
  data_centres ||--o{ water_consumption : "facility_id (daily)"
  data_centres ||--o{ renewable_energy : "facility_id (daily)"
  data_centres ||--o{ sustainability_metrics : "facility_id (monthly)"
  data_centres { varchar facility_id PK
                 varchar city
                 varchar state
                 decimal it_capacity_kw
                 varchar cooling_type FK }
  energy_consumption { varchar facility_id PK
                       date reading_date PK
                       decimal it_kwh
                       decimal total_kwh }
  sustainability_metrics { varchar facility_id PK
                           smallint year PK
                           tinyint month PK
                           decimal pue
                           decimal wue
                           decimal cue }
  carbon_factors { varchar geography PK
                   smallint year PK
                   decimal ef_kgco2e_per_kwh }
  electricity_tariffs { varchar state PK
                        smallint year PK
                        decimal tariff_inr_per_kwh }
  weather_data { varchar city PK
                 date weather_date PK }
  simulation_scenarios { bigint scenario_id PK
                         varchar name
                         text result_json }
```
Hourly history is intentionally **not** in MySQL; it lives in HDFS/Hive. `energy_consumption`, `water_consumption`, `renewable_energy` hold daily summaries.

## 6. Gold tables

| Table | Grain | Partitions | Used by |
|---|---|---|---|
| `gold_daily_facility` | facility x day | year, month | dashboard, MySQL, Hive |
| `gold_monthly_facility` | facility x month (built from daily) | year, month | Hive Q1-Q9, MySQL |
| `gold_hourly_profile` | facility x ISO weekday x hour | none | heatmaps |
| `gold_daily_weather` | city x day | none | analysis |
| `gold_anomalies` | one row per detected event | none | anomaly page, Hive Q7 |
| `dim_facilities`, `dim_emission_factors`, `dim_tariffs` | reference | none | joins, provenance |

Metric definitions (units in `analytics/metrics.py`): PUE = total / IT energy; WUE = litres / IT kWh; CUE = net kgCO2e / IT kWh;
cooling share = cooling / total x 100; renewable share = renewable / total x 100; cost = kWh x tariff;
net CO2e = (total - renewable) x grid EF (renewable assumed zero-emission); gross CO2e = total x grid EF.
**Ratios are always recomputed from sums at every aggregation level.**
