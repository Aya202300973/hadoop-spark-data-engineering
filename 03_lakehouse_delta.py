"""Step 3: Build Bronze -> Silver -> Gold Delta Lakehouse pipeline + Delta operations.

Usage:
  spark-submit --packages io.delta:delta-spark_2.12:3.2.0 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    03_lakehouse_delta.py <parquet_path> <delta_base_path>
"""
import sys

from pyspark.sql import SparkSession, functions as F, Window
from delta.tables import DeltaTable


def main(parquet_path, base_path):
    spark = (SparkSession.builder
             .appName("food-03-lakehouse-delta")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    bronze_path = f"{base_path}/bronze"
    silver_path = f"{base_path}/silver"
    quarantine_path = f"{base_path}/quarantine"
    gold_yearly_path = f"{base_path}/gold_yearly_outcomes"
    gold_facility_path = f"{base_path}/gold_facility_kpis"
    gold_violations_path = f"{base_path}/gold_violations"

    # =========================================================================
    # 1. BRONZE LAYER: Raw ingested data + ingestion metadata
    # =========================================================================
    print("\n==================== 1. BRONZE LAYER ====================")
    df_raw = spark.read.parquet(parquet_path)
    df_bronze = (df_raw
                 .withColumn("ingested_at", F.current_timestamp())
                 .withColumn("source_format", F.lit("parquet_snappy")))

    (df_bronze.write.format("delta")
              .mode("overwrite")
              .option("overwriteSchema", "true")
              .partitionBy("inspection_year")
              .save(bronze_path))

    bronze_count = spark.read.format("delta").load(bronze_path).count()
    print(f"Bronze Delta rows written: {bronze_count}")

    # =========================================================================
    # 2. DATA QUALITY CHECKS + QUARANTINE + SILVER LAYER
    # =========================================================================
    print("\n==================== 2. SILVER LAYER & DATA QUALITY ====================")
    bronze = spark.read.format("delta").load(bronze_path)

    # Flag invalid records (missing/non-positive inspection_id, bad date, or missing results)
    dq_df = bronze.withColumn(
        "dq_error",
        F.when(F.col("inspection_id").isNull() | (F.col("inspection_id") <= 0), F.lit("INVALID_INSPECTION_ID"))
         .when(F.col("inspection_date").isNull(), F.lit("INVALID_INSPECTION_DATE"))
         .when(F.col("results").isNull() | (F.trim(F.col("results")) == ""), F.lit("MISSING_RESULTS"))
         .otherwise(F.lit(None))
    )

    df_quarantine = dq_df.filter(F.col("dq_error").isNotNull())
    df_valid = dq_df.filter(F.col("dq_error").isNull()).drop("dq_error")

    # Deduplicate by inspection_id (keep latest ingested_at if duplicates exist)
    w = Window.partitionBy("inspection_id").orderBy(F.col("ingested_at").desc())
    df_dedup = (df_valid
                .withColumn("rn", F.row_number().over(w))
                .filter(F.col("rn") == 1)
                .drop("rn"))
    dup_removed = df_valid.count() - df_dedup.count()

    # Clean & standardize text, handle nulls, parse risk level & violations
    df_silver = (df_dedup
        .withColumn("dba_name", F.upper(F.trim(F.col("dba_name"))))
        .withColumn("aka_name", F.coalesce(F.upper(F.trim(F.col("aka_name"))), F.col("dba_name")))
        .withColumn("facility_type", F.coalesce(F.initcap(F.trim(F.col("facility_type"))), F.lit("Unknown")))
        .withColumn("risk", F.coalesce(F.trim(F.col("risk")), F.lit("Unknown")))
        .withColumn("risk_level", F.regexp_extract(F.col("risk"), r"Risk\s+(\d)", 1).cast("int"))
        .withColumn("city", F.coalesce(F.upper(F.trim(F.col("city"))), F.lit("CHICAGO")))
        .withColumn("state", F.coalesce(F.upper(F.trim(F.col("state"))), F.lit("IL")))
        .withColumn("zip", F.regexp_extract(F.coalesce(F.trim(F.col("zip")), F.lit("")), r"^(\d{5})", 1))
        .withColumn("zip", F.when(F.col("zip") == "", F.lit("Unknown")).otherwise(F.col("zip")))
        .withColumn("results", F.trim(F.col("results")))
        .withColumn("inspection_type", F.coalesce(F.trim(F.col("inspection_type")), F.lit("Unknown")))
        .withColumn("inspection_month", F.month("inspection_date"))
        # Parse pipe-separated violations into an array and count them
        .withColumn(
            "violation_list",
            F.when(F.col("violations").isNull() | (F.trim(F.col("violations")) == ""), F.array())
             .otherwise(F.split(F.col("violations"), r"\s*\|\s*"))
        )
        .withColumn("violation_count", F.size("violation_list"))
        .withColumn("has_violations", F.col("violation_count") > 0)
    )

    # Write Quarantine & Silver Delta tables
    (df_quarantine.write.format("delta")
                  .mode("overwrite")
                  .option("overwriteSchema", "true")
                  .save(quarantine_path))

    (df_silver.write.format("delta")
              .mode("overwrite")
              .option("overwriteSchema", "true")
              .partitionBy("inspection_year")
              .save(silver_path))

    q_count = spark.read.format("delta").load(quarantine_path).count()
    s_count = spark.read.format("delta").load(silver_path).count()

    print(f"Bronze count:        {bronze_count}")
    print(f"Quarantined count:   {q_count}")
    print(f"Duplicates removed:  {dup_removed}")
    print(f"Silver clean count:  {s_count}")
    print("\n--- Quarantine Breakdown ---")
    spark.read.format("delta").load(quarantine_path).groupBy("dq_error").count().show(truncate=False)

    # =========================================================================
    # 3. GOLD LAYER: Analytical KPI tables
    # =========================================================================
    print("\n==================== 3. GOLD LAYER ====================")
    silver = spark.read.format("delta").load(silver_path)

    # Gold 1: Yearly Outcomes & Violation Stats
    gold_yearly = (silver.groupBy("inspection_year", "results")
                   .agg(
                       F.count("*").alias("inspection_count"),
                       F.round(F.avg("violation_count"), 2).alias("avg_violations")
                   )
                   .orderBy("inspection_year", "results"))
    gold_yearly.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_yearly_path)

    # Gold 2: Facility Type KPIs (pass/fail/conditional rates)
    gold_facility = (silver.groupBy("facility_type", "risk")
                     .agg(
                         F.count("*").alias("total_inspections"),
                         F.sum(F.when(F.col("results") == "Pass", 1).otherwise(0)).alias("pass_count"),
                         F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fail_count"),
                         F.sum(F.when(F.col("results") == "Pass w/ Conditions", 1).otherwise(0)).alias("cond_pass_count"),
                         F.round(F.avg("violation_count"), 2).alias("avg_violations")
                     )
                     .withColumn("fail_rate_pct", F.round(F.col("fail_count") * 100.0 / F.col("total_inspections"), 2)))
    gold_facility.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_facility_path)

    # Gold 3: Exploded Violations (code + title)
    gold_violations = (silver
                       .select("inspection_id", "inspection_year", "results", "risk",
                               F.explode("violation_list").alias("violation_raw"))
                       .withColumn("violation_code", F.regexp_extract("violation_raw", r"^(\d+)\.", 1).cast("int"))
                       .withColumn("violation_title", F.trim(F.regexp_extract("violation_raw", r"^\d+\.\s*([^-]+)", 1)))
                       .filter(F.col("violation_code").isNotNull())
                       .groupBy("violation_code", "violation_title")
                       .agg(
                           F.count("*").alias("occurrences"),
                           F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fail_occurrences")
                       )
                       .orderBy(F.desc("occurrences")))
    gold_violations.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_violations_path)

    print(f"Gold Yearly rows:     {spark.read.format('delta').load(gold_yearly_path).count()}")
    print(f"Gold Facility rows:   {spark.read.format('delta').load(gold_facility_path).count()}")
    print(f"Gold Violations rows: {spark.read.format('delta').load(gold_violations_path).count()}")

    # =========================================================================
    # 4. DELTA LAKE OPERATIONS: CONSTRAINT, APPEND, MERGE, SCHEMA EVOLUTION, TIME TRAVEL
    # =========================================================================
    print("\n==================== 4. DELTA LAKE OPERATIONS ====================")

    # 4a. Add CHECK constraint on Silver table
    spark.sql(f"ALTER TABLE delta.`{silver_path}` ADD CONSTRAINT valid_inspection_id CHECK (inspection_id IS NOT NULL AND inspection_id > 0)")
    print("Added CHECK constraint: valid_inspection_id (inspection_id IS NOT NULL AND inspection_id > 0)")

    # Test constraint violation (should fail cleanly)
    sample_row = spark.read.format("delta").load(silver_path).limit(1)
    bad_row = sample_row.withColumn("inspection_id", F.lit(-999).cast("long"))
    try:
        bad_row.write.format("delta").mode("append").save(silver_path)
        print("UNEXPECTED: Bad row was inserted!")
    except Exception as e:
        print(f"Constraint enforcement verified! Rejected invalid row: {str(e).splitlines()[0][:140]}")

    # 4b. APPEND operation (add 2 synthetic test records)
    append_rows = (sample_row
                   .withColumn("inspection_id", F.lit(999999001).cast("long"))
                   .withColumn("dba_name", F.lit("DELTA TEST CAFE"))
                   .withColumn("results", F.lit("Pass"))
                   .unionByName(
                       sample_row
                       .withColumn("inspection_id", F.lit(999999002).cast("long"))
                       .withColumn("dba_name", F.lit("DELTA TEST BAKERY"))
                       .withColumn("results", F.lit("Fail"))
                   ))
    append_rows.write.format("delta").mode("append").save(silver_path)
    print(f"After APPEND (2 rows): count = {spark.read.format('delta').load(silver_path).count()}")

    # 4c. MERGE (UPSERT): Update 999999002 from Fail -> Pass w/ Conditions, Insert 999999003
    merge_src = (sample_row
                 .withColumn("inspection_id", F.lit(999999002).cast("long"))
                 .withColumn("dba_name", F.lit("DELTA TEST BAKERY"))
                 .withColumn("results", F.lit("Pass w/ Conditions"))
                 .unionByName(
                     sample_row
                     .withColumn("inspection_id", F.lit(999999003).cast("long"))
                     .withColumn("dba_name", F.lit("DELTA TEST GRILL"))
                     .withColumn("results", F.lit("Pass"))
                 ))

    delta_silver = DeltaTable.forPath(spark, silver_path)
    (delta_silver.alias("t")
     .merge(merge_src.alias("s"), "t.inspection_id = s.inspection_id")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())

    print(f"After MERGE (1 update, 1 insert): count = {spark.read.format('delta').load(silver_path).count()}")
    (spark.read.format("delta").load(silver_path)
          .filter(F.col("inspection_id").isin(999999001, 999999002, 999999003))
          .select("inspection_id", "dba_name", "results")
          .orderBy("inspection_id")
          .show(truncate=False))

    # 4d. SCHEMA EVOLUTION: Append a row with a new column `data_source_tag`
    evolved_row = (sample_row
                   .withColumn("inspection_id", F.lit(999999004).cast("long"))
                   .withColumn("dba_name", F.lit("DELTA EVOLVED BISTRO"))
                   .withColumn("data_source_tag", F.lit("schema_v2_test")))
    (evolved_row.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(silver_path))
    print("After SCHEMA EVOLUTION (added column 'data_source_tag'):")
    (spark.read.format("delta").load(silver_path)
          .filter(F.col("inspection_id").isin(999999001, 999999004))
          .select("inspection_id", "dba_name", "data_source_tag")
          .orderBy("inspection_id")
          .show(truncate=False))

    # 4e. TABLE HISTORY & TIME TRAVEL
    print("\n--- Silver Delta Table History ---")
    delta_silver.history().select("version", "timestamp", "operation", "operationMetrics").show(10, truncate=False)

    v0_count = spark.read.format("delta").option("versionAsOf", 0).load(silver_path).count()
    latest_count = spark.read.format("delta").load(silver_path).count()
    print(f"Time Travel check -> Version 0 count: {v0_count} | Latest version count: {latest_count}")

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])