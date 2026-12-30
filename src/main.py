from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CITYRIDE Taxi Analytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Read Yellow Taxi Dataset
taxi_df = spark.read.parquet(
    "data/raw/yellow_tripdata_2026-10.parquet"
)

# Read Taxi Zone Dataset
zone_df = spark.read.csv(
    "data/raw/taxi_zone_lookup.csv",
    header=True,
    inferSchema=True
)

print("TAXI DATA - FIRST 5 RECORDS")
taxi_df.show(5)

print("TAXI DATA SCHEMA")
taxi_df.printSchema()

print("TAXI ZONE DATA - FIRST 5 RECORDS")
zone_df.show(5)
# Total number of taxi trips
total_trips = taxi_df.count()

print("TOTAL TAXI TRIPS:", total_trips)
spark.stop()