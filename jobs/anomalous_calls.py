import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, stddev, col, abs as _abs
from pyspark.sql.window import Window
from utils import write_manifest
import os

def main():
    if len(sys.argv) < 3:
        print("Usage: anomalous_calls.py <input_path> <run_id>")
        sys.exit(1)

    input_path = sys.argv[1]
    run_id = sys.argv[2]
    job_name = "anomalous_call_detection"
    output_base_path = f"/output/{job_name}/{run_id}"

    spark = SparkSession.builder \
        .appName(job_name) \
        .getOrCreate()

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    input_count = df.count()

    df_partitioned = df.repartition("caller_id")

    window_spec = Window.partitionBy("caller_id")
    
    df_stats = df_partitioned.withColumn("user_mean_duration", avg("duration_sec").over(window_spec)) \
                             .withColumn("user_stddev", stddev("duration_sec").over(window_spec))

    df_stats = df_stats.fillna(0, subset=["user_stddev"])
    
    result_df = df_stats.filter(_abs(col("duration_sec") - col("user_mean_duration")) > (3 * col("user_stddev"))) \
                        .select("caller_id", "timestamp", "duration_sec", "user_mean_duration", "user_stddev")

    output_count = result_df.count()

    result_df.write.csv(output_base_path, mode="overwrite", header=True)

    write_manifest(job_name, run_id, input_path, output_base_path, input_count, output_count)

    spark.stop()

if __name__ == "__main__":
    main()
