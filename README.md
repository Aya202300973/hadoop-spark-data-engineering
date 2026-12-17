# Chicago Food Inspections: Spark Lakehouse Pipeline

An end-to-end Big Data Engineering pipeline built with **Apache Spark 3.5.7**, **Hadoop HDFS 3.2.1**, and **Delta Lake 3.2.0** running on Docker. This project ingests the City of Chicago Food Inspections dataset and implements a full Medallion Lakehouse architecture (`CSV -> Parquet -> Bronze -> Silver -> Gold`), complete with data quality quarantine, Delta Lake operations, analytical KPIs, idempotent incremental processing, and Spark query optimizations.

---

## Dataset

* **Source:** [City of Chicago Data Portal – Food Inspections](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5)
* **Direct CSV Download:** [Export CSV](https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD)
* **Download Date:** December 17, 2026
* **Date Range:** `2014-09-25` to `2026-12-16`
* **Total Raw Records:** `227,821` (`239.7 MB` raw CSV)

> **Note:** Per submission guidelines, raw datasets (`food.csv`) and generated Parquet/Delta files are excluded from this repository via `.gitignore`.

---

## Repository Structure

```text
.
├── 01_csv_to_parquet.py        # Step 1: Explicit schema ingestion & partitioned Snappy Parquet write
├── 02_csv_vs_parquet.py        # Step 2: CSV vs. Parquet query benchmarks, plans & GZIP/ZSTD compression
├── 03_lakehouse_delta.py       # Step 3: Bronze -> Silver -> Gold Delta tables, DQ quarantine & Delta ops
├── 04_analysis_kpis.py         # Step 4: Executive KPIs, outcome breakdowns & violation failure patterns
├── 05_incremental_and_opt.py   # Step 5: Idempotent date-based MERGE loads & Spark optimization benchmarks
├── docker-compose.yml          # Hadoop HDFS + YARN + Spark cluster configuration
├── .gitignore                  # Excludes datasets, Parquet/Delta outputs, and temporary files
└── README.md                   # Project documentation and run instructions
```

---

## Prerequisites & Environment

* **Docker & Docker Compose**
* **Cluster Images:**
  * Spark Master & Worker: `course-spark:3.5.7-hadoop3.2.1`
  * Hadoop HDFS & YARN: `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8`
* **Delta Lake Package:** `io.delta:delta-spark_2.12:3.2.0` (automatically resolved via `--packages` on `spark-submit`)

---

## Step-by-Step Run Instructions

### 1. Start the Hadoop & Spark Cluster

```powershell
docker compose up -d
docker ps --format "{{.Names}}  {{.Image}}"
```

### 2. Upload the Raw Dataset to HDFS

Download `food.csv` from the City of Chicago Data Portal into the repository root, then copy it to HDFS:

```powershell
docker cp food.csv namenode:/tmp/food.csv
docker exec namenode hdfs dfs -mkdir -p /food/raw
docker exec namenode hdfs dfs -put -f /tmp/food.csv /food/raw/
```

### 3. Run Step 1 — CSV to Partitioned Parquet

```powershell
docker cp 01_csv_to_parquet.py spark-master:/tmp/
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /tmp/01_csv_to_parquet.py `
  hdfs://namenode:9000/food/raw/food.csv `
  hdfs://namenode:9000/food/parquet
```

Verify HDFS storage and partitioning:
```powershell
docker exec namenode hdfs dfs -du -h /food/raw /food/parquet
docker exec namenode hdfs dfs -ls /food/parquet
```

### 4. Run Step 2 — CSV vs. Parquet & Compression Benchmarks

```powershell
docker cp 02_csv_to_parquet.py spark-master:/tmp/
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /tmp/02_csv_vs_parquet.py `
  hdfs://namenode:9000/food/raw/food.csv `
  hdfs://namenode:9000/food/parquet `
  hdfs://namenode:9000/food/parquet_gzip `
  hdfs://namenode:9000/food/parquet_zstd
```

Compare storage footprints across formats and codecs:
```powershell
docker exec namenode hdfs dfs -du -s -h /food/raw /food/parquet /food/parquet_gzip /food/parquet_zstd
```

### 5. Run Step 3 — Lakehouse Pipeline & Delta Lake Operations

```powershell
docker cp 03_lakehouse_delta.py spark-master:/tmp/
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages io.delta:delta-spark_2.12:3.2.0 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /tmp/03_lakehouse_delta.py `
  hdfs://namenode:9000/food/parquet `
  hdfs://namenode:9000/food/delta
```

### 6. Run Step 4 — Analytical Queries & KPIs

```powershell
docker cp 04_analysis_kpis.py spark-master:/tmp/
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages io.delta:delta-spark_2.12:3.2.0 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /tmp/04_analysis_kpis.py `
  hdfs://namenode:9000/food/delta
```

### 7. Run Step 5 — Incremental Processing & Spark Optimizations

```powershell
docker cp 05_incremental_and_opt.py spark-master:/tmp/
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --packages io.delta:delta-spark_2.12:3.2.0 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /tmp/05_incremental_and_opt.py `
  hdfs://namenode:9000/food/delta
```

---

## Key Results Summary

* **Storage Reduction:** Raw CSV (`239.7 MB`) reduced to `78.3 MB` (Snappy, `-67.3%`), `45.9 MB` (GZIP, `-80.9%`), and `41.3 MB` (ZSTD, `-82.8%`).
* **Query Speedup (CSV vs. Parquet):** `2.37x` to `4.71x` faster across analytical queries.
* **Data Quality:** `5` invalid records (`INVALID_INSPECTION_ID`) quarantined; `227,816` clean records promoted to Silver.
* **Incremental Idempotency:** Rerun of Batch 2 (`51,065` rows) via Delta `MERGE` maintained `227,816` distinct rows with zero duplicates.
* **Optimizations:** Partition Pruning (`2.90x` speedup), Broadcast Hash Join (`1.83x` speedup), and Caching (`4.20x` speedup).