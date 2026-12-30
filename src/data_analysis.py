
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, sum, round, desc,
    hour, unix_timestamp, when, lit
)
from pyspark.sql.window import Window

# ==========================================
# 1. HADOOP CONFIGURATION
# ==========================================

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["hadoop.home.dir"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

# ==========================================
# 2. START SPARK
# ==========================================

spark = SparkSession.builder \
    .appName("CITYRIDE Complete Data Analysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

try:

    # ==========================================
    # 3. READ DATASETS
    # ==========================================

    print("\n========== CITYRIDE DATA ANALYSIS ==========")

    taxi_path = "output/cleaned_taxi_data"
    zone_path = "data/raw/taxi_zone_lookup.csv"

    if not os.path.exists(taxi_path):
        raise FileNotFoundError(
            "Cleaned data not found. Run data_cleaning.py first."
        )

    if not os.path.exists(zone_path):
        raise FileNotFoundError(
            "Taxi zone lookup CSV not found."
        )

    taxi_df = spark.read.parquet(taxi_path)

    zone_df = spark.read.csv(
        zone_path,
        header=True,
        inferSchema=True
    )

    os.makedirs("output", exist_ok=True)

    # ==========================================
    # 4. TOTAL TAXI TRIPS
    # ==========================================

    print("\n========== TOTAL TAXI TRIPS ==========")

    total_trips = taxi_df.count()

    print("TOTAL TAXI TRIPS:", total_trips)

    # ==========================================
    # 5. TOP PICKUP ZONES
    # ==========================================

    print("\n========== TOP 10 PICKUP ZONES ==========")

    pickup_zone = zone_df.select(
        col("LocationID").alias("PULocationID"),
        col("Borough").alias("Pickup_Borough"),
        col("Zone").alias("Pickup_Zone")
    )

    pickup_data = taxi_df.join(
        pickup_zone,
        on="PULocationID",
        how="left"
    )

    pickup_results = pickup_data.groupBy(
        "Pickup_Borough",
        "Pickup_Zone"
    ).agg(
        count("*").alias("Total_Trips")
    ).orderBy(
        desc("Total_Trips")
    ).limit(10)

    pickup_results.show(truncate=False)

    pickup_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/top_pickup_zones"
    )

    # ==========================================
    # 6. BUSIEST HOURS
    # ==========================================

    print("\n========== BUSIEST TAXI HOURS ==========")

    hourly_results = taxi_df.withColumn(
        "Pickup_Hour",
        hour(col("tpep_pickup_datetime"))
    ).groupBy(
        "Pickup_Hour"
    ).agg(
        count("*").alias("Total_Trips")
    ).orderBy(
        "Pickup_Hour"
    )

    hourly_results.show(24)

    hourly_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/busiest_hours"
    )

    # ==========================================
    # 7. MOST COMMON PICKUP-DROPOFF ROUTES
    # ==========================================

    print("\n========== TOP 10 POPULAR ROUTES ==========")

    pickup = zone_df.select(
        col("LocationID").alias("PULocationID"),
        col("Zone").alias("Pickup_Zone")
    )

    dropoff = zone_df.select(
        col("LocationID").alias("DOLocationID"),
        col("Zone").alias("Dropoff_Zone")
    )

    routes = taxi_df.join(
        pickup,
        on="PULocationID",
        how="left"
    ).join(
        dropoff,
        on="DOLocationID",
        how="left"
    )

    route_results = routes.groupBy(
        "Pickup_Zone",
        "Dropoff_Zone"
    ).agg(
        count("*").alias("Total_Trips")
    ).orderBy(
        desc("Total_Trips")
    ).limit(10)

    route_results.show(truncate=False)

    route_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/top_popular_routes"
    )

    # ==========================================
    # 8. AVERAGE TRIP METRICS BY BOROUGH
    # ==========================================

    print("\n========== AVERAGE TRIP METRICS BY BOROUGH ==========")

    borough_results = pickup_data.groupBy(
        "Pickup_Borough"
    ).agg(
        count("*").alias("Total_Trips"),
        round(avg("trip_distance"), 2).alias("Average_Distance"),
        round(
            avg(
                (
                    unix_timestamp(col("tpep_dropoff_datetime"))
                    - unix_timestamp(col("tpep_pickup_datetime"))
                ) / 60
            ), 2
        ).alias("Average_Duration_Minutes"),
        round(avg("total_amount"), 2).alias("Average_Total_Fare")
    ).orderBy(
        desc("Total_Trips")
    )

    borough_results.show(truncate=False)

    borough_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/metrics_by_borough"
    )

    # ==========================================
    # 9. AVERAGE TRIP METRICS BY ZONE
    # ==========================================

    print("\n========== AVERAGE TRIP METRICS BY ZONE ==========")

    zone_results = pickup_data.groupBy(
        "Pickup_Borough",
        "Pickup_Zone"
    ).agg(
        count("*").alias("Total_Trips"),
        round(avg("trip_distance"), 2).alias("Average_Distance"),
        round(
            avg(
                (
                    unix_timestamp(col("tpep_dropoff_datetime"))
                    - unix_timestamp(col("tpep_pickup_datetime"))
                ) / 60
            ), 2
        ).alias("Average_Duration_Minutes"),
        round(avg("total_amount"), 2).alias("Average_Total_Fare")
    ).orderBy(
        desc("Total_Trips")
    )

    zone_results.show(20, truncate=False)

    zone_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/metrics_by_zone"
    )

    # ==========================================
    # 10. PAYMENT TYPE ANALYSIS
    # ==========================================

    print("\n========== PAYMENT TYPE ANALYSIS ==========")

    payment_results = taxi_df.groupBy(
        "payment_type"
    ).agg(
        count("*").alias("Total_Trips"),
        round(avg("fare_amount"), 2).alias("Average_Fare"),
        round(avg("total_amount"), 2).alias("Average_Total_Fare"),
        round(avg("tip_amount"), 2).alias("Average_Tip")
    ).orderBy(
        desc("Total_Trips")
    )

    payment_results.show()

    payment_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/payment_type_analysis"
    )

    # ==========================================
    # 11. TOP ZONE WITHIN EACH BOROUGH
    # ==========================================

    print("\n========== TOP ZONE IN EACH BOROUGH ==========")

    borough_window = Window.partitionBy(
        "Pickup_Borough"
    ).orderBy(
        desc("Total_Trips")
    )

    borough_ranking = pickup_data.groupBy(
        "Pickup_Borough",
        "Pickup_Zone"
    ).agg(
        count("*").alias("Total_Trips")
    ).withColumn(
        "Zone_Rank",
        # Rank zones within each borough
        __import__(
            "pyspark.sql.functions",
            fromlist=["row_number"]
        ).row_number().over(borough_window)
    )

    top_zone_results = borough_ranking.filter(
        col("Zone_Rank") == 1
    ).orderBy(
        desc("Total_Trips")
    )

    top_zone_results.show(truncate=False)

    top_zone_results.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/top_zone_by_borough"
    )

    # ==========================================
    # 12. DATA QUALITY ANALYSIS
    # ==========================================

    print("\n========== DATA QUALITY ANALYSIS ==========")

    source_df = spark.read.parquet(
        "data/raw/yellow_tripdata_2026-10.parquet"
    )

    source_count = source_df.count()

    duplicate_count = source_count - source_df.dropDuplicates().count()

    quality_columns = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "total_amount",
        "trip_distance",
        "passenger_count"
    ]

    quality_checks = source_df.agg(
        *[
            sum(
                when(col(c).isNull(), 1).otherwise(0)
            ).alias(c + "_Missing")
            for c in quality_columns
        ],
        sum(
            when(col("fare_amount") < 0, 1).otherwise(0)
        ).alias("Negative_Fare"),

        sum(
            when(col("trip_distance") <= 0, 1).otherwise(0)
        ).alias("Invalid_Distance"),

        sum(
            when(
                col("tpep_dropoff_datetime")
                <= col("tpep_pickup_datetime"), 1
            ).otherwise(0)
        ).alias("Invalid_Trip_Times"),

        sum(
            when(col("passenger_count") <= 0, 1).otherwise(0)
        ).alias("Invalid_Passenger_Count")
    )

    quality_checks.show(truncate=False)

    print("SOURCE RECORDS:", source_count)
    print("DUPLICATE RECORDS:", duplicate_count)

    quality_checks.coalesce(1).write.mode(
        "overwrite"
    ).option("header", True).csv(
        "output/data_quality_report"
    )

    print("\n========== ALL OUTPUTS SAVED ==========")

    print("""
    1. output/top_pickup_zones
    2. output/busiest_hours
    3. output/top_popular_routes
    4. output/metrics_by_borough
    5. output/metrics_by_zone
    6. output/payment_type_analysis
    7. output/top_zone_by_borough
    8. output/data_quality_report
    """)

finally:
    spark.stop()

print("\nCITYRIDE DATA ANALYSIS COMPLETED SUCCESSFULLY!")
