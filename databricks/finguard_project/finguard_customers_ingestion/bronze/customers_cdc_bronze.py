from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import json
import pyspark.sql.functions as F

CDC_TOPIC = "finguard.public.customers"


@dp.table(
    name="finguard.bronze.customers",
    comment="Raw Debezium CDC events for customers (Neon PostgreSQL -> Kafka)",
)
def customers_cdc_bronze() -> DataFrame:
    kafka_config = json.loads(
        dbutils.secrets.get(scope="finguard-scope", key="KAFKA_CONNECTION")
    )

    jaas_config = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{kafka_config["api_key"]}" password="{kafka_config["api_secret"]}";'
    )

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_config["bootstrap_servers"])
        .option("subscribe", CDC_TOPIC)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas_config)
        .option("startingOffsets", "earliest")
        .load()
        .select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
    )
