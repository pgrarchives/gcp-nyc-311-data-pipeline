"""Configurable batch variant of the exploratory notebook; run with spark-submit."""
import argparse
from pyspark.sql import SparkSession, functions as F


def transform(df):
    """Keep source IDs when available, clean column names, and select noise records."""
    for name in df.columns:
        clean = name.strip().lower().replace(" ", "_")
        if clean != name:
            df = df.withColumnRenamed(name, clean)
    required = ("created_date", "closed_date", "complaint_type", "descriptor", "location_type",
                "incident_zip", "borough", "city", "status", "open_data_channel_type")
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise ValueError(f"Missing source columns: {missing}")
    df = df.filter(F.lower(F.col("complaint_type")).contains("noise"))
    for date_col in ("created_date", "closed_date"):
        df = df.withColumn(date_col, F.coalesce(
            F.try_to_timestamp(F.col(date_col), F.lit("MM/dd/yyyy hh:mm:ss a")),
            F.try_to_timestamp(F.col(date_col), F.lit("MM/dd/yyyy")),
            F.try_to_timestamp(F.col(date_col))))
    columns = (["unique_key"] if "unique_key" in df.columns else []) + list(required)
    return df.select(*columns)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="CSV path, e.g. gs://your-bucket/raw/311.csv")
    parser.add_argument("--output", required=True, help="Output directory, e.g. gs://your-bucket/curated/")
    parser.add_argument("--mode", choices=("errorifexists", "overwrite"), default="errorifexists")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("nyc-311-noise-batch").getOrCreate()
    try:
        source = spark.read.option("header", True).csv(args.input)
        transform(source).write.mode(args.mode).option("header", True).csv(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
