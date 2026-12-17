"""Step 5: Date-based incremental loads (idempotent MERGE) + Spark optimization benchmarks.

Usage:
  spark-submit --packages io.delta:delta-spark_2.12:3.2.0 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    05_incremental_and_opt.py <delta_base_path>
"""
import sys
import time
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable


def upsert_batch(spark, target_path, batch_df, batch_name):
    """Idempotent Delta MERGE on inspection_id so rerunning a batch never creates duplicates."""
    t0 = time.time()
    batch_rows = batch_df.count()
    if not DeltaTable.isDeltaTable(spark, target_path):
        (batch_df.write.format("delta")
                 .mode("overwrite")
                 .partitionBy("inspection_year")
                 .save(target_path))
        op = "INITIAL LOAD"
    else:
        dt = DeltaTable.forPath(spark, target_path)
        (dt.alias("t")
         .merge(batch_df.alias("s"), "t.inspection_id = s.inspection_id")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
        op = "INCREMENTAL MERGE"

    elapsed = time.time() - t0
    total = spark.read.format("delta").load(target_path).count()
    distinct_ids = spark.read.format("delta").load(target_path).select("inspection_id").distinct().count()
    print(f"{batch_name:<28} | {op:<17} | Batch rows: {batch_rows:>6} | Table total: {total:>6} | Distinct IDs: {distinct_ids:>6} | Time: {elapsed:.2f}s")


def main(base_path):
    spark = (SparkSession.builder
             .appName("food-05-incremental-and-opt")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    # Use clean Silver Version 0 (227,816 real rows)
    silver = spark.read.format("delta").option("versionAsOf", 0).load(f"{base_path}/silver")
    inc_path = f"{base_path}/silver_incremental"
    unpart_path = f"{base_path}/silver_unpartitioned"

    # =========================================================================
    # 1. INCREMENTAL PROCESSING (3 DATE-BASED BATCHES + IDEMPOTENT RERUN)
    # =========================================================================
    print("\n==================== 1. INCREMENTAL PROCESSING ====================")
    # Clean target path if re-running script
    spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    ).delete(spark._jvm.org.apache.hadoop.fs.Path(inc_path), True)

    batch1 = silver.filter(F.col("inspection_year") <= 2020)
    batch2 = silver.filter((F.col("inspection_year") >= 2021) & (F.col("inspection_year") <= 2023))
    batch3 = silver.filter(F.col("inspection_year") >= 2024)

    upsert_batch(spark, inc_path, batch1, "Batch 1 (2014-2020)")
    upsert_batch(spark, inc_path, batch2, "Batch 2 (2021-2023)")
    upsert_batch(spark, inc_path, batch3, "Batch 3 (2024-2026)")
    # Rerun Batch 2 to prove idempotency (no duplicates)
    upsert_batch(spark, inc_path, batch2, "Batch 2 RERUN (Idempotency)")

    print("\n--- Incremental Table History ---")
    DeltaTable.forPath(spark, inc_path).history().select("version", "operation", "operationMetrics").show(10, truncate=False)

    # =========================================================================
    # 2. OPTIMIZATION 1: PARTITION PRUNING (Unpartitioned vs. Partitioned)
    # =========================================================================
    print("\n==================== 2. OPT 1: PARTITION PRUNING ====================")
    (silver.write.format("delta")
           .mode("overwrite")
           .option("overwriteSchema", "true")
           .save(unpart_path))

    df_unpart = spark.read.format("delta").load(unpart_path)
    df_part = spark.read.format("delta").load(inc_path)

    q_unpart = df_unpart.filter(F.col("inspection_year") == 2024).groupBy("results").count()
    q_part = df_part.filter(F.col("inspection_year") == 2024).groupBy("results").count()

    t0 = time.time(); q_unpart.collect(); t_unpart = time.time() - t0
    t0 = time.time(); q_part.collect(); t_part = time.time() - t0

    print(f"Unpartitioned scan (year=2024): {t_unpart:.2f} s")
    print(f"Partitioned scan   (year=2024): {t_part:.2f} s  (Speedup: {t_unpart / t_part:.2f}x)")

    print("\n--- Plan BEFORE Partition Pruning (Unpartitioned) ---")
    q_unpart.explain("formatted")
    print("\n--- Plan AFTER Partition Pruning (Partitioned) ---")
    q_part.explain("formatted")

    # =========================================================================
    # 3. OPTIMIZATION 2: BROADCAST JOIN (SortMergeJoin vs. BroadcastHashJoin)
    # =========================================================================
    print("\n==================== 3. OPT 2: BROADCAST JOIN ====================")
    risk_dim = spark.createDataFrame([
        ("Risk 1 (High)", 1, "High Priority - Frequent Inspections"),
        ("Risk 2 (Medium)", 2, "Medium Priority - Standard Inspections"),
        ("Risk 3 (Low)", 3, "Low Priority - Periodic Inspections"),
    ], ["risk", "priority_rank", "inspection_policy"])

    # Disable auto-broadcast to force SortMergeJoin
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    q_smj = (df_part.join(risk_dim, on="risk", how="inner")
                    .groupBy("priority_rank", "inspection_policy", "results")
                    .count())
    t0 = time.time(); q_smj.collect(); t_smj = time.time() - t0

    # Explicit BroadcastHashJoin
    q_bhj = (df_part.join(F.broadcast(risk_dim), on="risk", how="inner")
                    .groupBy("priority_rank", "inspection_policy", "results")
                    .count())
    t0 = time.time(); q_bhj.collect(); t_bhj = time.time() - t0

    print(f"SortMergeJoin time:     {t_smj:.2f} s")
    print(f"BroadcastHashJoin time: {t_bhj:.2f} s  (Speedup: {t_smj / t_bhj:.2f}x)")

    print("\n--- Plan BEFORE Broadcast (SortMergeJoin) ---")
    q_smj.explain("formatted")
    print("\n--- Plan AFTER Broadcast (BroadcastHashJoin) ---")
    q_bhj.explain("formatted")

    # =========================================================================
    # 4. OPTIMIZATION 3 (BONUS): CACHING REPEATED ANALYTICAL QUERIES
    # =========================================================================
    print("\n==================== 4. OPT 3: CACHING ====================")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)
    subset = df_part.select("inspection_year", "risk", "facility_type", "results", "violation_count")

    t0 = time.time()
    subset.groupBy("risk").count().collect()
    subset.groupBy("results").avg("violation_count").collect()
    subset.groupBy("inspection_year").count().collect()
    t_nocache = time.time() - t0

    subset.cache()
    subset.count()  # materialize cache

    t0 = time.time()
    subset.groupBy("risk").count().collect()
    subset.groupBy("results").avg("violation_count").collect()
    subset.groupBy("inspection_year").count().collect()
    t_cached = time.time() - t0
    subset.unpersist()

    print(f"3 Repeated Queries (Uncached): {t_nocache:.2f} s")
    print(f"3 Repeated Queries (Cached):   {t_cached:.2f} s  (Speedup: {t_nocache / t_cached:.2f}x)")

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])