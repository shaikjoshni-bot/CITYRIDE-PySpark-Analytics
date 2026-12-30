
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["hadoop.home.dir"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"
# 1. Start Spark
spark = SparkSession.builder \
    .appName("CITYRIDE Data Cleaning") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Read original dataset
taxi_df = spark.read.parquet(
    "data/raw/yellow_tripdata_2026-10.parquet"
)

print("\n========== DATA CLEANING ==========")

# 3. Original record count
original_count = taxi_df.count()
print("Original Records:", original_count)

# 4. Remove null important values
clean_df = taxi_df.dropna(
    subset=[
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "trip_distance"
    ]
)

# 5. Remove invalid records
clean_df = clean_df.filter(
    (col("tpep_dropoff_datetime") > col("tpep_pickup_datetime")) &
    (col("trip_distance") > 0) &
    (col("fare_amount") >= 0) &
    (col("total_amount") >= 0)
)

# 6. Remove duplicate records
clean_df = clean_df.dropDuplicates()

# 7. Count cleaned records
cleaned_count = clean_df.count()

print("\n========== CLEANING RESULTS ==========")
print("Original Records:", original_count)
print("Cleaned Records:", cleaned_count)
print("Removed Records:", original_count - cleaned_count)

# 8. Display cleaned data
print("\n========== CLEANED DATA ==========")
clean_df.show(5)

# 9. Save cleaned dataset
clean_df.write \
    .mode("overwrite") \
    .parquet("output/cleaned_taxi_data")

print("\nCleaned dataset saved successfully!")

# 10. Stop Spark
spark.stop()

print("\nDATA CLEANING COMPLETED SUCCESSFULLY!")
