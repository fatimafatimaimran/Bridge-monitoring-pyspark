from pyspark.sql import SparkSession
from pyspark.sql.functions import current_date, current_timestamp, col, lit
import os


def run_silver_enrichment():
    # --- Initialize Spark session ---
    spark = (
        SparkSession.builder
        .appName("SilverEnrichment_v2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(" Starting Silver Enrichment Process...")

    # --- Paths ---
    base_path = "bridge-monitoring-pyspark"
    bronze_root = os.path.join(base_path, "bronze")
    silver_root = os.path.join(base_path, "silver")
    metadata_path = os.path.join(base_path, "metadata", "bridges.csv")

    # --- Load static metadata ---
    print(" Loading bridge metadata...")
    bridges_df = (
        spark.read.option("header", True).option("inferSchema", True).csv(metadata_path)
        .withColumnRenamed("bridge_id", "meta_bridge_id")  # rename to avoid join conflicts
    )

    # --- Define sensor list and acceptable value ranges ---
    sensors = {
        "bridge_temperature": (-40.0, 80.0),
        "bridge_vibration": (0.0, 500.0),
        "bridge_tilt": (0.0, 90.0)
    }

    # --- Process each sensor type dynamically ---
    for sensor_name, (low, high) in sensors.items():
        print(f"\n⚙️  Processing {sensor_name}...")

        # Read Bronze parquet data
        bronze_path = os.path.join(bronze_root, sensor_name)
        df = spark.read.parquet(bronze_path)

        # Join with metadata
        enriched_df = (
            df.join(bridges_df, df.bridge_id == bridges_df.meta_bridge_id, "left")
              .drop("meta_bridge_id")  # cleanup redundant join column
              .withColumn("enriched_date", current_date())
              .withColumn("enriched_timestamp", current_timestamp())
        )

        # --- Validation logic ---
        validated_df = enriched_df.filter(
            (col("value").isNotNull()) &
            (col("value") >= lit(low)) &
            (col("value") <= lit(high)) &
            (col("name").isNotNull())
        )

        invalid_df = enriched_df.subtract(validated_df)

        # --- Write outputs ---
        silver_path = os.path.join(silver_root, sensor_name)
        rejected_path = os.path.join(silver_root, f"{sensor_name}_rejected")

        validated_df.write.mode("overwrite").parquet(silver_path)
        invalid_df.write.mode("overwrite").parquet(rejected_path)

        print(f" Enriched data written to: {silver_path}")
        print(f" Invalid/rejected data written to: {rejected_path}")

    print("\n Silver enrichment completed successfully.")
    spark.stop()


if __name__ == "__main__":
    run_silver_enrichment()
