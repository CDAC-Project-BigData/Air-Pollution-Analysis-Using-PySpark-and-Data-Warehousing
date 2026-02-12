# =========================
# GOLD LAYER – HIVE TABLE
# =========================

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AQI_Gold_Hive") \
    .master("local[*]") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# -------------------------
# 1. Read Silver Data (ABSOLUTE PATH – AIRFLOW SAFE)
# -------------------------
SILVER_PATH = "/home/sunbeam/Downloads/BD_Pro_draft/silver/aqi_cleaned"

df_silver = spark.read.parquet(SILVER_PATH)
print("Rows in silver:", df_silver.count())

# -------------------------
# 2. Prepare Hive DB
# -------------------------
spark.sql("CREATE DATABASE IF NOT EXISTS air_pollution_db")
spark.sql("USE air_pollution_db")

# -------------------------
# 3. Write Gold Table (Analytics-ready)
# -------------------------
df_gold = df_silver.select(
    "city",
    "date",
    "latitude",
    "longitude",
    "aqi",
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3"
)

df_gold.write \
    .mode("overwrite") \
    .saveAsTable("aqi_data")

print("✅ Gold table air_pollution_db.aqi_data created")

# -------------------------
# 4. Verify
# -------------------------
spark.sql("""
    SELECT city, latitude, longitude, aqi, pm25, pm10, date
    FROM aqi_data
""").show(truncate=False)
