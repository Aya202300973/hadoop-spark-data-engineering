"""Step 2: Compare CSV vs. Parquet query performance, execution plans, and compression codecs.

Usage:
  spark-submit 02_csv_vs_parquet.py <csv_path> <parquet_snappy_path> <parquet_gzip_path> <parquet_zstd_path>
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

SCHEMA = StructType([
    StructField("inspection_id", LongType()),
    StructField("dba_name", StringType()),
    StructField("aka_name", StringType()),
    StructField("license_no", LongType()),
    StructField("facility_type", StringType()),
    StructField("risk", StringType()),
    StructField("address", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("zip", StringType()),
    StructField("inspection_date_raw", StringType()),
    StructField("inspection_type", StringType()),
    StructField("results", StringType()),
    StructField("violations", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("location", StringType()),
])


def load_csv(spark, csv_path):
    opts = {"header": True, "multiLine": True, "quote": '"', "escape": '"'}
    df = spark.read.options(**opts).schema(SCHEMA).csv(csv_path)
    raw = F.trim(F.col("inspection_date_raw"))
    us = F.regexp_extract(raw, r"^(\d{2}/\d{2}/\d{4})", 1)
    iso = F.regexp_extract(raw, r"^(\d{4}-\d{2}-\d{2})", 1)
    date = F.coalesce(
        F.when(us != "", F.to_date(us, "MM/dd/yyyy")),
        F.when(iso != "", F.to_date(iso, "yyyy-MM-dd")),
    )
    return (df.withColumn("inspection_date", date)
              .withColumn("inspection_year", F.year("inspection_date")))


def q1_outcomes_2024(df):
    """Query 1: Outcome counts for 2024 (tests partition pruning & column pruning)."""
    return (df.filter(F.col("inspection_year") == 2024)
              .groupBy("results")
              .count()
              .orderBy(F.desc("count")))


def q2_high_risk_failures(df):
    """Query 2: Top 10 facility types with 'Fail' results in Risk 1 (High)."""
    return (df.filter((F.col("risk") == "Risk 1 (High)") & (F.col("results") == "Fail"))
              .groupBy("facility_type")
              .count()
              .orderBy(F.desc("count"))
              .limit(10))


def q3_yearly_outcomes(df):
    """Query 3: Yearly counts of Pass, Fail, and Pass w/ Conditions (2015-2026)."""
    return (df.filter((F.col("inspection_year") >= 2015) &
                      (F.col("results").isin("Pass", "Fail", "Pass w/ Conditions")))
              .groupBy("inspection_year", "results")
              .count()
              .orderBy("inspection_year", "results"))


def benchmark(name, df_csv, df_pq, query_fn, show_plan=False):
    print(f"\n==================== {name} ====================")

    t0 = time.time()
    res_csv = query_fn(df_csv)
    rows_csv = res_csv.collect()
    t_csv = time.time() - t0

    t0 = time.time()
    res_pq = query_fn(df_pq)
    rows_pq = res_pq.collect()
    t_pq = time.time() - t0

    speedup = t_csv / t_pq if t_pq > 0 else 0
    print(f"CSV time:     {t_csv:.2f} s  (rows={len(rows_csv)})")
    print(f"Parquet time: {t_pq:.2f} s  (rows={len(rows_pq)})")
    print(f"Speedup:      {speedup:.2f}x")

    print("\n--- Query Result (Parquet) ---")
    res_pq.show(20, truncate=False)

    if show_plan:
        print("--- CSV Execution Plan (formatted) ---")
        res_csv.explain("formatted")
        print("--- Parquet Execution Plan (formatted) ---")
        res_pq.explain("formatted")

    return t_csv, t_pq


def main(csv_path, pq_snappy, pq_gzip, pq_zstd):
    spark = SparkSession.builder.appName("food-02-csv-vs-parquet").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    df_csv = load_csv(spark, csv_path)
    df_pq = spark.read.parquet(pq_snappy)

    # Run 3 equivalent analytical queries
    t1_c, t1_p = benchmark("Q1: 2024 Outcomes (Partition Pruning)", df_csv, df_pq, q1_outcomes_2024, show_plan=True)
    t2_c, t2_p = benchmark("Q2: Top 10 High-Risk Failing Facilities", df_csv, df_pq, q2_high_risk_failures)
    t3_c, t3_p = benchmark("Q3: Yearly Outcomes (2015-2026)", df_csv, df_pq, q3_yearly_outcomes)

    print("\n==================== TIMING SUMMARY ====================")
    print(f"{'Query':<40} | {'CSV (s)':>8} | {'Parquet (s)':>11} | {'Speedup':>8}")
    print("-" * 76)
    print(f"{'Q1: 2024 Outcomes':<40} | {t1_c:>8.2f} | {t1_p:>11.2f} | {t1_c/t1_p:>7.2f}x")
    print(f"{'Q2: Top 10 High-Risk Failing Facilities':<40} | {t2_c:>8.2f} | {t2_p:>11.2f} | {t2_c/t2_p:>7.2f}x")
    print(f"{'Q3: Yearly Outcomes (2015-2026)':<40} | {t3_c:>8.2f} | {t3_p:>11.2f} | {t3_c/t3_p:>7.2f}x")

    # Compression comparison: write GZIP and ZSTD (Snappy already written in Step 1)
    print("\n==================== COMPRESSION BENCHMARK ====================")
    for codec, out_path in [("gzip", pq_gzip), ("zstd", pq_zstd)]:
        t0 = time.time()
        (df_pq.write.mode("overwrite")
              .option("compression", codec)
              .partitionBy("inspection_year")
              .parquet(out_path))
        write_s = time.time() - t0

        t0 = time.time()
        q1_outcomes_2024(spark.read.parquet(out_path)).collect()
        read_s = time.time() - t0
        print(f"Codec={codec:<6} | Write time: {write_s:.2f} s | Q1 Read time: {read_s:.2f} s")

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4])