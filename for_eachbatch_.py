import os
import io

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from pyspark.sql.functions import col, current_timestamp, lit, udf

from fastavro import schemaless_reader

# Ensure local directory exists
os.makedirs("data", exist_ok=True)

spark = (
    SparkSession.builder
    .appName("kafka-avro-foreachBatch")
    .getOrCreate()
)

# ----- Avro schema -----
avro_schema = {
    "type": "record",
    "name": "Event",
    "fields": [
        {"name": "user", "type": "string"},
        {"name": "event", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "ts", "type": "long"}
    ]
}

# Spark schema
schema = StructType([
    StructField("user", StringType()),
    StructField("event", StringType()),
    StructField("amount", DoubleType()),
    StructField("ts", LongType())
])


# ---------- Avro decode function ----------
def decode_avro(binary):
    if binary is None:
        return None
    bytes_reader = io.BytesIO(binary)
    record = schemaless_reader(bytes_reader, avro_schema)
    return (
        record["user"],
        record["event"],
        record["amount"],
        record["ts"]
    )

decode_udf = udf(decode_avro, schema)

# ---------- Kafka source ----------
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "hsudemo")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", 100)
    .load()
)

# ---------- Parse Avro ----------
parsed = (
    raw.select(
        decode_udf(col("value")).alias("data"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_ts")
    )
    .select(
        col("data.*"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_ts")
    )
)

# ---------- foreachBatch ----------
checkpoint = "./checkpoint_hsutest"
output_path = "./data"

def write_batch(batch_df, batch_id):

    out = (
        batch_df
        .withColumn("batch_id", lit(batch_id))
        .withColumn("ingest_ts", current_timestamp())
    )

    (
        out.write
        .mode("append")
        .partitionBy("batch_id")
        .parquet(output_path)
    )

query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    .outputMode("append")
    .option("checkpointLocation", checkpoint)
    .start()
)

query.awaitTermination()