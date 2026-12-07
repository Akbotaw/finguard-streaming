from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame


@dp.table(
    name="finguard.gold.transaction_count_by_minute",
    comment="Transactions count per minute (tumbling window)",
)
def transaction_count_by_minute() -> DataFrame:
    transactions = spark.readStream.table("finguard.silver.transactions")

    transactions_with_watermark = transactions.withWatermark(
        "transaction_timestamp", "5 minutes"
    )

    return (
        transactions_with_watermark.groupBy(
            F.window("transaction_timestamp", "1 minute")
        )
        .count()
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("count").alias("transaction_count"),
        )
    )
