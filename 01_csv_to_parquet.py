"""Step 1: load the raw CSV with an explicit schema and write partitioned Parquet.

Usage: spark-submit 01_csv_to_parquet.py <csv_path> <parquet_path>
"""
import re
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

# Column order must match the CSV: Spark applies an explicit schema by position.
# Inspection date stays a string here so that no value is silently lost on read.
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

# Expected header names, with case, spaces and symbols removed.
EXPECTED = ["inspectionid", "dbaname", "akaname", "license", "facilitytype", "risk",
            "address", "city", "state", "zip", "inspectiondate", "inspectiontype",
            "results", "violations", "latitude", "longitude", "location"]


def norm(name):
    return re.sub(r"[^a-z]", "", name.lower())


def main(csv_path, parquet_path):
    spark = SparkSession.builder.appName("food-01-csv-to-parquet").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # Violations contain commas, quotes and sometimes line breaks.
    opts = {"header": True, "multiLine": True, "quote": '"', "escape": '"'}

    header = spark.read.options(**opts).csv(csv_path).columns
    print("CSV header:", header)
    if [norm(c) for c in header] != EXPECTED:
        spark.stop()
        sys.exit("Header does not match the schema. Fix SCHEMA/EXPECTED before continuing.")

    df = spark.read.options(**opts).schema(SCHEMA).csv(csv_path)

    # Accept both 12/17/2026 and 2026-12-17 style dates.
    raw = F.trim(F.col("inspection_date_raw"))
    us = F.regexp_extract(raw, r"^(\d{2}/\d{2}/\d{4})", 1)
    iso = F.regexp_extract(raw, r"^(\d{4}-\d{2}-\d{2})", 1)
    date = F.coalesce(
        F.when(us != "", F.to_date(us, "MM/dd/yyyy")),
        F.when(iso != "", F.to_date(iso, "yyyy-MM-dd")),
    )
    df = (df.withColumn("inspection_date", date)
            .withColumn("inspection_year", F.year("inspection_date")))

    df.printSchema()
    start = time.time()
    (df.write.mode("overwrite")
       .option("compression", "snappy")
       .partitionBy("inspection_year")
       .parquet(parquet_path))
    print("Parquet write seconds: %.2f" % (time.time() - start))

    out = spark.read.parquet(parquet_path)
    print("Rows:", out.count())
    out.agg(F.min("inspection_date"), F.max("inspection_date"),
            F.sum(F.col("inspection_date").isNull().cast("int")).alias("bad_dates"),
            F.sum(F.col("inspection_id").isNull().cast("int")).alias("null_ids")).show()
    out.groupBy("inspection_year").count().orderBy("inspection_year").show(50)
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
