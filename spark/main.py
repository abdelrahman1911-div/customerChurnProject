import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DoubleType, IntegerType, BooleanType
)
from dotenv import load_dotenv
from sql_sink import write_batch_to_sql

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "customer_processed")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION", "./checkpoints/customer-churn-spark"
)

schema = StructType([
    StructField("EventUUID", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("EventType", StringType(), True),
    StructField("EventTime", TimestampType(), True),
    StructField("MonthlyCharges", DoubleType(), True),
    StructField("CallsCount", IntegerType(), True),
    StructField("DataUsageGB", DoubleType(), True),
    StructField("SupportCalls", IntegerType(), True),
    StructField("ChurnStatus", BooleanType(), True),
    StructField("ContractType", StringType(), True),
    StructField("Region", StringType(), True),
])

def main():
    spark = (
        SparkSession.builder
        .appName("CustomerChurnStreamingAnalytics")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df
        .select(F.from_json(F.col("value").cast("string"), schema).alias("event"))
        .select("event.*")
        .withColumn("EventTime", F.to_timestamp("EventTime"))
        .withColumn("ChurnStatus", F.col("ChurnStatus").cast("boolean"))
        .filter(
            F.col("EventUUID").isNotNull()
            & F.col("CustomerID").isNotNull()
            & F.col("EventTime").isNotNull()
        )
        .dropDuplicates(["EventUUID"])
    )

    query = (
        parsed_df.writeStream
        .foreachBatch(write_batch_to_sql)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .start()
    )

    print(f"Listening to Kafka topic: {KAFKA_TOPIC}")
    query.awaitTermination()

if __name__ == "__main__":
    main()
