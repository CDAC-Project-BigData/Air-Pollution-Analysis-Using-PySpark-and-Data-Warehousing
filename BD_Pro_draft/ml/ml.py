# =========================
# STEP 4: AQI CLUSTERING USING SPARK ML
# =========================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

# -------------------------
# 1. Start Spark WITH HIVE
# -------------------------
spark = SparkSession.builder \
    .appName("AirPollutionClustering") \
    .master("local[*]") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

spark.sql("USE air_pollution_db")

# -------------------------
# 2. Read GOLD data
# -------------------------
df_gold = spark.table("aqi_data")

print("Total rows from Gold:", df_gold.count())

# -------------------------
# 3. Prepare ML dataset (DROP GEO HERE)
# -------------------------
df_ml = df_gold.select(
    "city",
    "date",
    "aqi",
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3"
).dropna(subset=["aqi", "pm25", "pm10"])

print("Rows after null filtering:", df_ml.count())

# -------------------------
# 4. Assemble features
# -------------------------
feature_cols = ["aqi", "pm25", "pm10", "no2", "so2", "co", "o3"]

assembler = VectorAssembler(
    inputCols=feature_cols,
    outputCol="raw_features",
    handleInvalid="skip"
)

df_vec = assembler.transform(df_ml)

# -------------------------
# 5. Scale features (IMPORTANT for KMeans)
# -------------------------
scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withMean=True,
    withStd=True
)

df_scaled = scaler.fit(df_vec).transform(df_vec)

print("Rows ready for clustering:", df_scaled.count())

# -------------------------
# 6. Train KMeans
# -------------------------
k = min(3, df_scaled.count())
print("Using k =", k)

kmeans = KMeans(
    k=k,
    seed=42,
    featuresCol="features"
)

model = kmeans.fit(df_scaled)
df_clustered = model.transform(df_scaled)

# -------------------------
# 7. Join latitude & longitude BACK
# -------------------------
df_with_geo = df_clustered.join(
    df_gold.select("city", "date", "latitude", "longitude"),
    on=["city", "date"],
    how="left"
)

# -------------------------
# 8. Final dataset (rename prediction → cluster_id)
# -------------------------
df_final = df_with_geo.select(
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
    "o3",
    col("prediction").alias("cluster_id")
)

# -------------------------
# 9. Save clustered data to Hive
# -------------------------
spark.sql("DROP TABLE IF EXISTS air_pollution_db.aqi_clustered")

df_final.write \
    .mode("overwrite") \
    .saveAsTable("air_pollution_db.aqi_clustered")

print("✅ Clustered data saved to Hive table: air_pollution_db.aqi_clustered")

# -------------------------
# 10. TABULAR OUTPUT (CLUSTER VIEW)
# -------------------------
print("\n📊 AQI CLUSTERING RESULTS (Sample View)\n")

df_final.orderBy("cluster_id", "aqi") \
    .show(truncate=False)

print("🎉 ML clustering completed successfully with geo retained")
