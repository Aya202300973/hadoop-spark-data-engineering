"""Step 4: Analytical queries, KPIs, outcome breakdowns, and violation failure patterns.

Usage:
  spark-submit --packages io.delta:delta-spark_2.12:3.2.0 \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    04_analysis_kpis.py <delta_base_path>
"""
import sys
from pyspark.sql import SparkSession, functions as F


def main(base_path):
    spark = (SparkSession.builder
             .appName("food-04-analysis-kpis")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    # Read Silver Version 0 (227,816 real records, excluding Step 3 synthetic test rows)
    silver = spark.read.format("delta").option("versionAsOf", 0).load(f"{base_path}/silver")
    gold_violations = spark.read.format("delta").load(f"{base_path}/gold_violations")

    # =========================================================================
    # 1. OVERALL EXECUTIVE KPIs (6 KPIs)
    # =========================================================================
    print("\n==================== 1. EXECUTIVE KPIs ====================")
    kpis = silver.agg(
        F.count("*").alias("total_inspections"),
        F.countDistinct("license_no").alias("unique_establishments"),
        F.round(F.avg(F.when(F.col("results") == "Pass", 1.0).otherwise(0.0)) * 100, 2).alias("pass_rate_pct"),
        F.round(F.avg(F.when(F.col("results") == "Fail", 1.0).otherwise(0.0)) * 100, 2).alias("fail_rate_pct"),
        F.round(F.avg(F.when(F.col("results") == "Pass w/ Conditions", 1.0).otherwise(0.0)) * 100, 2).alias("cond_pass_rate_pct"),
        F.round(F.avg("violation_count"), 2).alias("avg_violations_per_insp"),
        F.round(F.avg(F.col("has_violations").cast("double")) * 100, 2).alias("pct_with_violations")
    )
    kpis.show(truncate=False)

    # =========================================================================
    # 2. OUTCOMES BY TIME (YEARLY TREND: 2015-2026)
    # =========================================================================
    print("\n==================== 2. OUTCOMES BY YEAR (2015-2026) ====================")
    yearly = (silver
              .filter(F.col("inspection_year") >= 2015)
              .groupBy("inspection_year")
              .agg(
                  F.count("*").alias("total"),
                  F.sum(F.when(F.col("results") == "Pass", 1).otherwise(0)).alias("pass"),
                  F.sum(F.when(F.col("results") == "Pass w/ Conditions", 1).otherwise(0)).alias("pass_cond"),
                  F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fail"),
                  F.round(F.avg(F.when(F.col("results") == "Fail", 1.0).otherwise(0.0)) * 100, 2).alias("fail_rate_pct"),
                  F.round(F.avg("violation_count"), 2).alias("avg_violations")
              )
              .orderBy("inspection_year"))
    yearly.show(20, truncate=False)

    # =========================================================================
    # 3. OUTCOMES BY RISK LEVEL
    # =========================================================================
    print("\n==================== 3. OUTCOMES BY RISK LEVEL ====================")
    by_risk = (silver
               .filter(F.col("risk").isin("Risk 1 (High)", "Risk 2 (Medium)", "Risk 3 (Low)"))
               .groupBy("risk")
               .agg(
                   F.count("*").alias("total"),
                   F.round(F.avg(F.when(F.col("results") == "Pass", 1.0).otherwise(0.0)) * 100, 2).alias("pass_pct"),
                   F.round(F.avg(F.when(F.col("results") == "Pass w/ Conditions", 1.0).otherwise(0.0)) * 100, 2).alias("cond_pass_pct"),
                   F.round(F.avg(F.when(F.col("results") == "Fail", 1.0).otherwise(0.0)) * 100, 2).alias("fail_pct"),
                   F.round(F.avg("violation_count"), 2).alias("avg_violations")
               )
               .orderBy("risk"))
    by_risk.show(truncate=False)

    # =========================================================================
    # 4. OUTCOMES BY TOP 10 FACILITY TYPES (Volume >= 500)
    # =========================================================================
    print("\n==================== 4. TOP 10 FACILITY TYPES BY FAIL RATE (N >= 500) ====================")
    by_facility = (silver
                   .groupBy("facility_type")
                   .agg(
                       F.count("*").alias("total"),
                       F.sum(F.when(F.col("results") == "Fail", 1).otherwise(0)).alias("fail_count"),
                       F.round(F.avg(F.when(F.col("results") == "Fail", 1.0).otherwise(0.0)) * 100, 2).alias("fail_rate_pct"),
                       F.round(F.avg(F.when(F.col("results") == "Pass", 1.0).otherwise(0.0)) * 100, 2).alias("pass_rate_pct"),
                       F.round(F.avg("violation_count"), 2).alias("avg_violations")
                   )
                   .filter(F.col("total") >= 500)
                   .orderBy(F.desc("fail_rate_pct"))
                   .limit(10))
    by_facility.show(10, truncate=False)

    # =========================================================================
    # 5. OUTCOMES BY LOCATION (TOP 10 ZIP CODES BY VOLUME)
    # =========================================================================
    print("\n==================== 5. TOP 10 ZIP CODES BY INSPECTION VOLUME ====================")
    by_zip = (silver
              .filter(F.col("zip") != "Unknown")
              .groupBy("zip")
              .agg(
                  F.count("*").alias("total"),
                  F.round(F.avg(F.when(F.col("results") == "Pass", 1.0).otherwise(0.0)) * 100, 2).alias("pass_pct"),
                  F.round(F.avg(F.when(F.col("results") == "Pass w/ Conditions", 1.0).otherwise(0.0)) * 100, 2).alias("cond_pass_pct"),
                  F.round(F.avg(F.when(F.col("results") == "Fail", 1.0).otherwise(0.0)) * 100, 2).alias("fail_pct")
              )
              .orderBy(F.desc("total"))
              .limit(10))
    by_zip.show(10, truncate=False)

    # =========================================================================
    # 6. VIOLATION PATTERNS: TOP 10 MOST COMMON VIOLATIONS
    # =========================================================================
    print("\n==================== 6. TOP 10 MOST COMMON VIOLATIONS ====================")
    top_violations = (gold_violations
                      .withColumn("fail_assoc_pct", F.round(F.col("fail_occurrences") * 100.0 / F.col("occurrences"), 2))
                      .orderBy(F.desc("occurrences"))
                      .limit(10))
    top_violations.show(10, truncate=65)

    # =========================================================================
    # 7. FAILURE PATTERN: AVG VIOLATION COUNT BY INSPECTION OUTCOME
    # =========================================================================
    print("\n==================== 7. VIOLATION COUNT BY OUTCOME ====================")
    by_outcome = (silver
                  .filter(F.col("results").isin("Pass", "Pass w/ Conditions", "Fail"))
                  .groupBy("results")
                  .agg(
                      F.count("*").alias("inspections"),
                      F.round(F.avg("violation_count"), 2).alias("avg_violations"),
                      F.expr("percentile_approx(violation_count, 0.5)").alias("median_violations"),
                      F.max("violation_count").alias("max_violations")
                  )
                  .orderBy(F.desc("avg_violations")))
    by_outcome.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])