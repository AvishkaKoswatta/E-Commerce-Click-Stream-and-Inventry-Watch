from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, when, sum as _sum, to_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, LongType
import psycopg2

from dotenv import load_dotenv
import os

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD")
}

spark = SparkSession.builder \
    .appName("ECommerceClickstream") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", LongType()),
    StructField("__deleted", StringType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "user_events.public.user_events") \
    .option("startingOffsets", "latest") \
    .load()


parsed = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*") \
    .filter(col("__deleted") == "false")


events = parsed.withColumn(
    "event_time_ts",
    (col("event_time") / 1000).cast("timestamp")
)

agg = events \
    .withWatermark("event_time_ts", "2 minutes") \
    .groupBy(
        window(col("event_time_ts"), "10 minutes"),
        col("product_id")
    ) \
    .agg(
        _sum(when(col("event_type") == "view", 1).otherwise(0)).alias("views"),
        _sum(when(col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_cart"),
        _sum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchases")
    )


alerts_df = agg.filter(
    (col("views") > 4) & (col("purchases") < 1)
)

metrics_df = agg.select(
    col("product_id"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("views"),
    col("add_to_cart"),
    col("purchases")
)

def write_to_postgres(batch_df, batch_id):

    if batch_df.rdd.isEmpty():
        return

    rows = batch_df.collect()

    try:
        conn = psycopg2.connect(
            dbname=DB_CONFIG["dbname"],
            user=DB_CONFIG["user"],
            password=DB_CONFIG["password"],
            host=DB_CONFIG["host"],
            port=DB_CONFIG["port"]
        )
        cursor = conn.cursor()


        metrics_data = [
            (
                r["product_id"],
                r["window_start"],
                r["window_end"],
                int(r["views"] or 0),
                int(r["add_to_cart"] or 0),
                int(r["purchases"] or 0)
            )
            for r in rows
        ]

        cursor.executemany("""
            INSERT INTO event_metrics (
                product_id, window_start, window_end,
                view, add_to_cart, purchase
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (product_id, window_start, window_end)
            DO UPDATE SET
                view = EXCLUDED.view,
                add_to_cart = EXCLUDED.add_to_cart,
                purchase = EXCLUDED.purchase;
        """, metrics_data)


        alert_data = [
            (
                r["product_id"],
                r["window_start"],
                int(r["views"] or 0),
                int(r["purchases"] or 0)
            )
            for r in rows
            if (r["views"] or 0) > 100 and (r["purchases"] or 0) < 5
        ]

        cursor.executemany("""
            INSERT INTO flash_sale_alerts (
                product_id,
                window_start,
                views,
                purchases
            )
            VALUES (%s, %s, %s, %s);
        """, alert_data)

        conn.commit()
        cursor.close()
        conn.close()

        print(f"Batch {batch_id} written successfully")

    except Exception as e:
        print(f"DB Write Error: {e}")


query = metrics_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/tmp/checkpoints_clickstream_v1") \
    .start()

query.awaitTermination()