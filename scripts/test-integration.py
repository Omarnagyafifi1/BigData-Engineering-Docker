#!/usr/bin/env python3
"""Upload/read/transform/write/read integration test for Spark and HDFS."""

from __future__ import annotations

import sys
import time
from urllib.parse import urlparse
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def main() -> int:
    if len(sys.argv) != 3:
        print("Usage: test-integration.py HDFS_CSV_INPUT HDFS_PARQUET_OUTPUT", file=sys.stderr)
        return 2

    input_path, output_path = sys.argv[1:]
    schema = StructType(
        [
            StructField("item", StringType(), nullable=False),
            StructField("quantity", IntegerType(), nullable=False),
            StructField("unit_price_cents", IntegerType(), nullable=False),
        ]
    )

    spark = SparkSession.builder.appName("docker-hdfs-csv-integration").getOrCreate()
    try:
        source = (
            spark.read.option("header", "true")
            .schema(schema)
            .csv(input_path)
        )
        if source.count() != 2:
            raise AssertionError("CSV input should contain exactly two data rows.")

        transformed = source.withColumn(
            "line_total_cents",
            F.col("quantity") * F.col("unit_price_cents"),
        ).select("item", "quantity", "unit_price_cents", "line_total_cents")

        print("PySpark source DataFrame:")
        source.show(truncate=False)
        print("Transformed DataFrame:")
        transformed.show(truncate=False)

        actual_source = {
            (row["item"], row["quantity"], row["unit_price_cents"])
            for row in source.collect()
        }
        expected_source = {("apple", 2, 150), ("banana", 3, 200)}
        if actual_source != expected_source:
            raise AssertionError(f"Unexpected CSV rows: {actual_source!r}")

        # errorifexists prevents accidental replacement of an existing HDFS path.
        transformed.write.mode("errorifexists").parquet(output_path)
        written = spark.read.parquet(output_path)
        actual_output = {
            (row["item"], row["quantity"], row["line_total_cents"])
            for row in written.collect()
        }
        expected_output = {("apple", 2, 300), ("banana", 3, 600)}
        if actual_output != expected_output:
            raise AssertionError(f"Unexpected transformed rows: {actual_output!r}")

        ui_url = spark.sparkContext.uiWebUrl
        if not ui_url:
            raise AssertionError("Spark did not publish an Application UI URL.")
        if urlparse(ui_url).port != 4040:
            raise AssertionError(f"Spark Application UI selected an unpublished port: {ui_url}")
        with urllib.request.urlopen(ui_url, timeout=5) as response:
            if response.status != 200:
                raise AssertionError(f"Spark Application UI returned HTTP {response.status}.")
        # Leave the UI open briefly so the host-side verifier can test its published port.
        time.sleep(4)

        print("PASS: PySpark created and displayed DataFrames.")
        print(f"PASS: CSV read from HDFS: {input_path}")
        print(f"PASS: transformed Parquet written to and read from HDFS: {output_path}")
        print(f"PASS: Spark Application UI returned HTTP 200: {ui_url}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"FAIL: Spark/HDFS integration test: {exc}", file=sys.stderr)
        raise
