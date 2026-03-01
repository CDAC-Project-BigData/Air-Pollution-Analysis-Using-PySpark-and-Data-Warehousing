# =========================
# GOLD LAYER – STAR SCHEMA (FINAL CORRECTED)
# =========================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    monotonically_increasing_id,
    year, month, dayofmonth, date_format,
    avg, max, min, round, desc
)

# -------------------------
# 1️⃣ Start Spark Session
# -------------------------
spark = SparkSession.builder \
    .appName("AQI_Gold_StarSchema") \
    .master("local[*]") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

SILVER_PATH = "/home/sunbeam/Downloads/BD_Pro_draft/silver/aqi_cleaned"

df_silver = spark.read.parquet(SILVER_PATH)

print("Rows in Silver:", df_silver.count())

# -------------------------
# 2️⃣ Create Database
# -------------------------
spark.sql("CREATE DATABASE IF NOT EXISTS air_pollution_db")
spark.sql("USE air_pollution_db")

# -------------------------
# 3️⃣ DIM_CITY
# -------------------------
dim_city = df_silver.select("city").distinct() \
    .withColumn("city_key", monotonically_increasing_id())

dim_city.write.mode("overwrite").saveAsTable("dim_city")

# -------------------------
# 4️⃣ DIM_DATE
# -------------------------
dim_date = df_silver.select("date").distinct() \
    .withColumn("date_key", monotonically_increasing_id()) \
    .withColumn("year", year("date")) \
    .withColumn("month", month("date")) \
    .withColumn("day", dayofmonth("date")) \
    .withColumn("weekday", date_format("date", "E"))

dim_date.write.mode("overwrite").saveAsTable("dim_date")

# -------------------------
# 5️⃣ DIM_STATION
# -------------------------
dim_station = df_silver.select(
    "station_name", "latitude", "longitude", "city"
).distinct() \
 .join(dim_city, "city") \
 .withColumn("station_key", monotonically_increasing_id())

dim_station.write.mode("overwrite").saveAsTable("dim_station")

# -------------------------
# 6️⃣ FACT_AQI
# -------------------------
fact_aqi = df_silver \
    .join(dim_station, ["station_name", "latitude", "longitude", "city"]) \
    .join(dim_date, "date") \
    .select(
        "station_key",
        "city_key",
        "date_key",
        "aqi",
        "pm25",
        "pm10",
        "no2",
        "so2",
        "co",
        "o3"
    )

fact_aqi.write.mode("overwrite") \
    .partitionBy("date_key") \
    .saveAsTable("fact_aqi")

print("✅ Star Schema tables created successfully!")

# =========================================================
# 🔄 RELOAD TABLES CLEANLY FROM HIVE (VERY IMPORTANT)
# =========================================================

fact = spark.table("air_pollution_db.fact_aqi").alias("f")
dim_station = spark.table("air_pollution_db.dim_station").alias("ds")
dim_city = spark.table("air_pollution_db.dim_city").alias("dc")
dim_date = spark.table("air_pollution_db.dim_date").alias("dd")

# =========================================================
# 📊 1️⃣ Average, Max, Min AQI Per City
# =========================================================

print("📊 Average, Max, Min AQI Per City")

avg_stats_city = fact \
    .join(dim_station, fact.station_key == dim_station.station_key) \
    .join(dim_city, dim_station.city_key == dim_city.city_key) \
    .groupBy(dim_city.city) \
    .agg(
        round(avg(fact.aqi), 2).alias("avg_aqi"),
        max(fact.aqi).alias("max_aqi"),
        min(fact.aqi).alias("min_aqi")
    ) \
    .orderBy(desc("avg_aqi"))

avg_stats_city.show()

# =========================================================
# 🏆 2️⃣ Top 10 Most Polluted Cities
# =========================================================

print("🏆 Top 10 Most Polluted Cities (By Average AQI)")

top_10_polluted = fact \
    .join(dim_station, fact.station_key == dim_station.station_key) \
    .join(dim_city, dim_station.city_key == dim_city.city_key) \
    .groupBy(dim_city.city) \
    .agg(
        round(avg(fact.aqi), 2).alias("avg_aqi")
    ) \
    .orderBy(desc("avg_aqi")) \
    .limit(10)

top_10_polluted.show()

# =========================================================
# 📅 3️⃣ Daily Average AQI Trend
# =========================================================

print("📅 Daily Average AQI Trend")

daily_avg_aqi = fact \
    .join(dim_date, fact.date_key == dim_date.date_key) \
    .groupBy(dim_date.date) \
    .agg(
        round(avg(fact.aqi), 2).alias("avg_aqi")
    ) \
    .orderBy(dim_date.date)

daily_avg_aqi.show()