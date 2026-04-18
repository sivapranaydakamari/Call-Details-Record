import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum, col
from utils import write_manifest
import os

def main():
    if len(sys.argv) < 3:
        print("Usage: top_callers.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]
    job_name = "top_callers_by_spend"
    output_base_path = f"/output/{job_name}/{run_id}"

    spark = SparkSession.builder \
        .appName(job_name) \
        .getOrCreate()

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    result_df = df.groupBy("caller_id") \
        .agg(_sum("charge_amount").alias("total_spend")) \
        .orderBy(col("total_spend").desc()) \
        .limit(100)

    output_count = result_df.count()

    result_df.coalesce(1).write.csv(output_base_path, mode="overwrite", header=True)

    write_manifest(job_name, run_id, input_path, output_base_path, input_count, output_count)

    spark.stop()

if __name__ == "__main__":
    main()
