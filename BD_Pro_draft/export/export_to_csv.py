# =========================
# EXPORT AQI DATA FOR TABLEAU (DAILY PARTITIONED)
# =========================

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AQI_Export_Tableau") \
    .master("local[*]") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

spark.sql("USE air_pollution_db")

df = spark.sql("""
    SELECT
        city,
        date,
        latitude,
        longitude,
        aqi,
        pm25,
        pm10,
        no2,
        so2,
        co,
        o3,
        cluster_id
    FROM aqi_clustered
""")

print("Rows to export:", df.count())

# -------------------------
# Write DATE-PARTITIONED CSVs
# -------------------------
EXPORT_PATH = "/home/sunbeam/Downloads/BD_Pro_draft/export/aqi_csv"

df.write \
  .mode("overwrite") \
  .option("header", "true") \
  .partitionBy("date") \
  .csv(EXPORT_PATH)

print("✅ Daily partitioned CSVs written to:", EXPORT_PATH)
