
# CITYRIDE - NYC Taxi Data Analytics Using PySpark

## Project Description

CITYRIDE is a Big Data Analytics project that analyzes New York City Yellow Taxi trip records using Apache Spark (PySpark).

The project focuses on understanding taxi demand, popular pickup and drop-off locations, trip patterns, payment methods, and data quality issues.

## Technologies Used

- Python
- Apache Spark (PySpark)
- Pandas
- Matplotlib
- Seaborn
- VS Code
- Git and GitHub

## Dataset

The project uses NYC Yellow Taxi trip data for January 2025.

Datasets:
- Yellow Taxi Trip Records (Parquet)
- Taxi Zone Lookup (CSV)

Dataset Source:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

## Project Structure

```text
cityride_pyspark/
│
├── data/
├── output/
├── src/
│   ├── main.py
│   ├── data_profiling.py
│   ├── data_cleaning.py
│   ├── data_analysis.py
│   └── visualization.py
│
├── README.md
└── requirements.txt
```

## Project Modules

### 1. Data Loading
- Loads taxi trip data using PySpark.
- Reads Parquet and CSV datasets.

### 2. Data Profiling
- Examines dataset structure.
- Checks data types and missing values.
- Understands source data quality.

### 3. Data Cleaning
- Handles missing values.
- Removes duplicate records.
- Identifies invalid records.

### 4. Data Analysis
- Identifies busiest pickup zones.
- Finds peak taxi demand hours.
- Analyzes popular taxi routes.
- Calculates average trip distance, duration and fare.
- Analyzes payment types.
- Ranks popular zones within boroughs.

### 5. Data Visualization
- Creates charts using Matplotlib and Seaborn.
- Visualizes taxi demand and trip patterns.
- Presents analysis results graphically.

## Key Analysis Questions

1. Which pickup zones generate the highest number of trips?
2. Which hours have the greatest taxi demand?
3. What are the most common pickup-to-drop-off routes?
4. What are the average trip distance, duration and fare by borough?
5. How do payment types differ across trips?
6. Which zones rank highest within each borough?
7. What data-quality issues exist in the source records?

## Installation

Install required libraries:

```bash
pip install pyspark pandas matplotlib seaborn
```

## How to Run

Run the Python files in this order:

```bash
python src/main.py

python src/data_profiling.py

python src/data_cleaning.py

python src/data_analysis.py

python src/visualization.py
```

Note: Complete the required setup and run each module successfully before proceeding to the next.

## Project Outcome

This project demonstrates how PySpark can process and analyze large-scale taxi trip data and how Python visualization libraries can present meaningful insights.

## Author

CITYRIDE - PySpark Big Data Analytics Project
