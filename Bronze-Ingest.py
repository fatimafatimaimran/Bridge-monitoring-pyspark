from pyspark.sql import SparkSession
"j.ingest_time as ingest_time_str",
"j.producer_id",
"j.arrival_lag_seconds"
)
.withColumn("event_time_ts", to_timestamp(col("event_time_str")))
.withColumn("ingest_time_ts", to_timestamp(col("ingest_time_str")))
.withColumn("_ingest_received_at", current_timestamp())
.withColumn("partition_date", expr("date(event_time_ts)") )
)


# minimal validation: required fields present
valid = normalized.where("bridge_id IS NOT NULL AND sensor_type IS NOT NULL AND event_time_ts IS NOT NULL")
invalid = normalized.subtract(valid)


# write valid to bronze
q_valid = (
valid.writeStream
.format("parquet")
.option("path", output_dir)
.option("checkpointLocation", checkpoint_dir)
.partitionBy("partition_date")
.outputMode("append")
.start()
)


# write invalid to quarantine
q_invalid = (
invalid.writeStream
.format("parquet")
.option("path", output_dir + "_quarantine")
.option("checkpointLocation", checkpoint_dir + "_quarantine")
.outputMode("append")
.start()
)


return [q_valid, q_invalid]




if __name__ == "__main__":
spark = SparkSession.builder.appName("bronze_ingest_v2").getOrCreate()


# make sure directories exist
for s in ["temperature", "vibration", "tilt"]:
sensor_dir = os.path.join(STREAM_ROOT, s)
out_dir = os.path.join(BRONZE_ROOT, s)
chk = os.path.join(CHECKPOINT_ROOT, s)
os.makedirs(sensor_dir, exist_ok=True)
os.makedirs(out_dir, exist_ok=True)
os.makedirs(chk, exist_ok=True)


queries = []
for s in ["temperature", "vibration", "tilt"]:
sensor_dir = os.path.join(STREAM_ROOT, s)
out_dir = os.path.join(BRONZE_ROOT, s)
chk = os.path.join(CHECKPOINT_ROOT, s)
queries += start_stream_for(sensor_dir, out_dir, chk, spark)


for q in queries:
q.awaitTermination()