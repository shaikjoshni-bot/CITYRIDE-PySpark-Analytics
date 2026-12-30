
import os
import glob
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# ==========================================
# 1. FOLDER CONFIGURATION
# ==========================================

OUTPUT_DIR = "output"
CHART_DIR = "output/visualizations"

os.makedirs(CHART_DIR, exist_ok=True)

sns.set_theme(style="whitegrid")

print("\n========== CITYRIDE DATA VISUALIZATION ==========")


# ==========================================
# 2. FUNCTION TO READ SPARK CSV OUTPUT
# ==========================================

def read_spark_csv(folder_name):

    folder_path = os.path.join(OUTPUT_DIR, folder_name)

    files = glob.glob(
        os.path.join(folder_path, "part-*.csv")
    )

    if not files:
        raise FileNotFoundError(
            f"No CSV part file found in {folder_path}. "
            "Run data_analysis.py first."
        )

    return pd.read_csv(files[0])


# ==========================================
# 3. TOP 10 PICKUP ZONES
# ==========================================

print("\n1. Creating Pickup Zones Chart")

pickup_df = read_spark_csv("top_pickup_zones")

pickup_df = pickup_df.sort_values(
    "Total_Trips", ascending=True
)

plt.figure(figsize=(12, 7))

sns.barplot(
    data=pickup_df,
    x="Total_Trips",
    y="Pickup_Zone",
    hue="Pickup_Zone",
    palette="viridis",
    legend=False
)

plt.title("Top 10 Busiest Taxi Pickup Zones")
plt.xlabel("Total Number of Trips")
plt.ylabel("Pickup Zone")
plt.tight_layout()

plt.savefig(
    f"{CHART_DIR}/top_pickup_zones.png",
    dpi=300
)

plt.close()


# ==========================================
# 4. BUSIEST TAXI HOURS
# ==========================================

print("\n2. Creating Busy Hours Chart")

hours_df = read_spark_csv("busiest_hours")

hours_df = hours_df.sort_values("Pickup_Hour")

plt.figure(figsize=(12, 6))

sns.barplot(
    data=hours_df,
    x="Pickup_Hour",
    y="Total_Trips",
    color="steelblue"
)

plt.title("Taxi Demand by Hour of the Day")
plt.xlabel("Hour (0 = 12 AM, 18 = 6 PM)")
plt.ylabel("Total Taxi Trips")
plt.xticks(range(24))
plt.tight_layout()

plt.savefig(
    f"{CHART_DIR}/busiest_hours.png",
    dpi=300
)

plt.close()


# ==========================================
# 5. TOP 10 POPULAR ROUTES
# ==========================================

print("\n3. Creating Popular Routes Chart")

routes_df = read_spark_csv("top_popular_routes")

routes_df["Route"] = (
    routes_df["Pickup_Zone"].fillna("Unknown")
    + " → "
    + routes_df["Dropoff_Zone"].fillna("Unknown")
)

routes_df = routes_df.sort_values(
    "Total_Trips", ascending=True
)

plt.figure(figsize=(13, 8))

sns.barplot(
    data=routes_df,
    x="Total_Trips",
    y="Route",
    hue="Route",
    palette="magma",
    legend=False
)

plt.title("Top 10 Most Popular Taxi Routes")
plt.xlabel("Total Trips")
plt.ylabel("Pickup → Dropoff")
plt.tight_layout()

plt.savefig(
    f"{CHART_DIR}/popular_routes.png",
    dpi=300
)

plt.close()


# ==========================================
# 6. AVERAGE TRIP METRICS BY BOROUGH
# ==========================================

print("\n4. Creating Borough Analysis Charts")

borough_df = read_spark_csv("metrics_by_borough")

metrics = [
    ("Average_Distance", "Average Trip Distance (Miles)",
     "average_distance_by_borough.png"),
    ("Average_Duration_Minutes", "Average Trip Duration (Minutes)",
     "average_duration_by_borough.png"),
    ("Average_Total_Fare", "Average Total Fare ($)",
     "average_fare_by_borough.png")
]

for column, title, filename in metrics:

    plt.figure(figsize=(11, 6))

    sns.barplot(
        data=borough_df,
        x="Pickup_Borough",
        y=column,
        hue="Pickup_Borough",
        palette="Set2",
        legend=False
    )

    plt.title(title + " by Borough")
    plt.xlabel("Borough")
    plt.ylabel(title)
    plt.xticks(rotation=30)
    plt.tight_layout()

    plt.savefig(
        f"{CHART_DIR}/{filename}",
        dpi=300
    )

    plt.close()


# ==========================================
# 7. PAYMENT TYPE ANALYSIS
# ==========================================

print("\n5. Creating Payment Type Chart")

payment_df = read_spark_csv("payment_type_analysis")

payment_df["Payment_Type"] = (
    payment_df["payment_type"].astype(str)
)

plt.figure(figsize=(10, 6))

sns.barplot(
    data=payment_df,
    x="Payment_Type",
    y="Total_Trips",
    hue="Payment_Type",
    palette="coolwarm",
    legend=False
)

plt.title("Taxi Trips by Payment Type")
plt.xlabel("Payment Type Code")
plt.ylabel("Total Trips")
plt.tight_layout()

plt.savefig(
    f"{CHART_DIR}/payment_type_analysis.png",
    dpi=300
)

plt.close()


# ==========================================
# 8. TOP ZONE WITHIN EACH BOROUGH
# ==========================================

print("\n6. Creating Borough Ranking Chart")

ranking_df = read_spark_csv("top_zone_by_borough")

ranking_df = ranking_df.sort_values(
    "Total_Trips", ascending=True
)

plt.figure(figsize=(12, 7))

sns.barplot(
    data=ranking_df,
    x="Total_Trips",
    y="Pickup_Zone",
    hue="Pickup_Borough",
    palette="Set1"
)

plt.title("Highest Trip Volume Zone in Each Borough")
plt.xlabel("Total Trips")
plt.ylabel("Top Zone")
plt.tight_layout()

plt.savefig(
    f"{CHART_DIR}/top_zone_by_borough.png",
    dpi=300
)

plt.close()


# ==========================================
# 9. DATA QUALITY ANALYSIS
# ==========================================

print("\n7. Creating Data Quality Chart")

quality_df = read_spark_csv("data_quality_report")

quality_values = quality_df.iloc[0]

quality_values = pd.to_numeric(
    quality_values,
    errors="coerce"
).dropna()

quality_values = quality_values[
    quality_values > 0
]

if not quality_values.empty:

    plt.figure(figsize=(13, 7))

    sns.barplot(
        x=quality_values.values,
        y=quality_values.index,
        color="indianred"
    )

    plt.title("Data Quality Issues in Original Dataset")
    plt.xlabel("Number of Records")
    plt.ylabel("Data Quality Issue")
    plt.tight_layout()

    plt.savefig(
        f"{CHART_DIR}/data_quality_issues.png",
        dpi=300
    )

    plt.close()

else:
    print("No non-zero data quality issues found.")

# ==========================================
# 10. COMPLETION
# ==========================================

print("\n========== VISUALIZATION COMPLETED ==========")

print("All charts saved inside:", CHART_DIR)

print("\nGenerated Charts:")
for filename in os.listdir(CHART_DIR):
    print(filename)

print("\nCITYRIDE VISUALIZATION SUCCESSFULLY COMPLETED!")
