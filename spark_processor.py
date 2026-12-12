from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, udf
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType
from sklearn.ensemble import IsolationForest
import pandas as pd
import os


# --------------------------------------------------
# Spark
# --------------------------------------------------

spark = SparkSession.builder \
    .appName("SmartMeterStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# Train Isolation Forest
# --------------------------------------------------

print("Loading training data...")

training_df = pd.read_csv(
    "/opt/spark-apps/smart_meter_data.csv"
)

features = [
    "Electricity_Consumed",
    "Temperature",
    "Humidity",
    "Wind_Speed",
    "Avg_Past_Consumption"
]

training_df = training_df[features].dropna()

print("Training rows:", len(training_df))

model = IsolationForest(
    contamination=0.01,
    random_state=42
)

model.fit(training_df[features])

print("Isolation Forest trained successfully.")


# --------------------------------------------------
# Kafka schema
# --------------------------------------------------

schema = StructType() \
    .add("timestamp", StringType()) \
    .add("electricity_consumed", DoubleType()) \
    .add("temperature", DoubleType()) \
    .add("humidity", DoubleType()) \
    .add("wind_speed", DoubleType()) \
    .add("avg_past_consumption", DoubleType())


# --------------------------------------------------
# Read Kafka
# --------------------------------------------------

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "smartmeter-events") \
    .option("startingOffsets", "latest") \
    .load()


# --------------------------------------------------
# Parse JSON
# --------------------------------------------------

readings = raw.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")


# --------------------------------------------------
# Event time
# --------------------------------------------------

readings = readings.withColumn(
    "event_time",
    to_timestamp(col("timestamp"))
)


# --------------------------------------------------
# Isolation Forest
# --------------------------------------------------

def detect_anomaly(
    electricity_consumed,
    temperature,
    humidity,
    wind_speed,
    avg_past_consumption
):
    prediction = model.predict([[
        electricity_consumed,
        temperature,
        humidity,
        wind_speed,
        avg_past_consumption
    ]])[0]

    return 1 if prediction == -1 else 0


detect_anomaly_udf = udf(
    detect_anomaly,
    IntegerType()
)


results = readings.withColumn(
    "is_anomaly",
    detect_anomaly_udf(
        col("electricity_consumed"),
        col("temperature"),
        col("humidity"),
        col("wind_speed"),
        col("avg_past_consumption")
    )
)


# --------------------------------------------------
# Write each micro-batch to MySQL
# --------------------------------------------------

def write_to_mysql(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    output = batch_df.select(
        col("event_time").alias("timestamp"),
        col("electricity_consumed"),
        col("temperature"),
        col("humidity"),
        col("wind_speed"),
        col("avg_past_consumption"),
        col("is_anomaly")
    )

    output.write \
        .format("jdbc") \
        .option(
            "url",
            "jdbc:mysql://host.docker.internal:3306/smartmeter"
        ) \
        .option("dbtable", "meter_readings") \
        .option("user", os.getenv("MYSQL_USER")) \
.option("password", os.getenv("MYSQL_PASSWORD"))  \
        .option(
            "driver",
            "com.mysql.cj.jdbc.Driver"
        ) \
        .mode("append") \
        .save()

    print(f"Batch {batch_id} written to MySQL.")


# --------------------------------------------------
# Start streaming
# --------------------------------------------------

query = results.writeStream \
    .foreachBatch(write_to_mysql) \
    .outputMode("append") \
    .option(
        "checkpointLocation",
        "/tmp/smartmeter-checkpoint"
    ) \
    .start()

query.awaitTermination()