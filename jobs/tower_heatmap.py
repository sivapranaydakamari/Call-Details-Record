import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import hour, col, count
from utils import write_manifest
import os

def main():
    if len(sys.argv) < 3:
        print("Usage: tower_heatmap.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]
    job_name = "tower_utilization_heatmap"
    output_base_path = f"/output/{job_name}/{run_id}"

    spark = SparkSession.builder \
        .appName(job_name) \
        .getOrCreate()

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    result_df = df.withColumn("hour_of_day", hour(col("timestamp"))) \
        .groupBy("tower_id", "hour_of_day") \
        .agg(count("*").alias("call_count")) \
        .orderBy("tower_id", "hour_of_day")

    output_count = result_df.count()

    result_df.write.csv(output_base_path, mode="overwrite", header=True)

    write_manifest(job_name, run_id, input_path, output_base_path, input_count, output_count)

    spark.stop()

if __name__ == "__main__":
    main()
