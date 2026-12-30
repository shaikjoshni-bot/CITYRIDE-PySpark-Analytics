
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

# 1. Start Spark
spark = SparkSession.builder \
    .appName("CITYRIDE Data Profiling") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 2. Read dataset
taxi_df = spark.read.parquet(
    "data/raw/yellow_tripdata_2026-10.parquet"
)

print("\n========== CITYRIDE DATA PROFILING ==========")

# 3. Dataset size
print("\nTOTAL ROWS:", taxi_df.count())
print("TOTAL COLUMNS:", len(taxi_df.columns))

# 4. Display columns
print("\n========== COLUMN NAMES ==========")
print(taxi_df.columns)

# 5. Display schema
print("\n========== DATA SCHEMA ==========")
taxi_df.printSchema()

# 6. Display first 5 records
print("\n========== SAMPLE RECORDS ==========")
taxi_df.show(5)

# 7. Missing values
print("\n========== MISSING VALUES ==========")

missing_values = taxi_df.select([
    count(
        when(col(c).isNull(), c)
    ).alias(c)
    for c in taxi_df.columns
])

missing_values.show(truncate=False)

# 8. Duplicate records
print("\n========== DUPLICATE RECORDS ==========")

total_rows = taxi_df.count()
unique_rows = taxi_df.dropDuplicates().count()

print("Total Rows:", total_rows)
print("Unique Rows:", unique_rows)
print("Duplicate Rows:", total_rows - unique_rows)

# 9. Statistical summary
print("\n========== STATISTICAL SUMMARY ==========")
taxi_df.describe(
    ["trip_distance", "fare_amount", "total_amount"]
).show()

# 10. Stop Spark
spark.stop()

print("\nDATA PROFILING COMPLETED SUCCESSFULLY!")
