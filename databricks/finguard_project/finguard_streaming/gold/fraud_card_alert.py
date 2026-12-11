from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F

@dp.table(
    name = "finguard.gold.fraud_card_alert",
    comment = "Fraud card alerts"
)
def fraud_card_alert() -> DataFrame:

    transactions=spark.readStream.table("finguard.silver.transactions")
    fraud_watchlist=spark.readStream.table("finguard.silver.fraud_watchlist")


    customers=spark.read.table("finguard.silver.customers")

    transactions_with_watermark=transactions.withWatermark("transaction_timestamp", "5 minutes")
    fraud_watchlist_with_watermark=fraud_watchlist.withWatermark("effective_from", "5 minutes")

    t = transactions_with_watermark
    w = fraud_watchlist_with_watermark

    # Event-time range: a transaction matches a watchlist entry if it happened
    # up to 1 hour before the card was reported (recent suspicious activity)
    # or up to 1 day after. Together with the watermarks this bounds the time
    # range of possible matches, so Spark can evict old rows from join state.
    join_condition = (
        (t.card_number == w.entity_id)
        & (t.transaction_timestamp >= w.effective_from - F.expr("INTERVAL 1 HOUR"))
        & (t.transaction_timestamp <= w.effective_from + F.expr("INTERVAL 1 DAY"))
    )

    fraud_detected=(
        transactions_with_watermark.join(
            fraud_watchlist_with_watermark,
            join_condition,
            "inner"
        ).join(
            customers,
            transactions_with_watermark.customer_id==customers.customer_id,
            "left"
        ).select(
            # Alert identification
            F.concat_ws("-", F.lit("FRAUD"), F.col("transaction_id"), F.col("watchlist_id")).alias("alert_id"),
            F.lit("FRAUD_WATCHLIST_MATCH").alias("alert_type"),
            F.current_timestamp().alias("alert_timestamp"),
            # Transaction details
            transactions_with_watermark.transaction_id,
            transactions_with_watermark.customer_id,
            customers.email.alias("customer_email"),
            F.concat_ws(" ", customers.first_name, customers.last_name).alias("customer_name"),
            transactions_with_watermark.card_number,
            transactions_with_watermark.amount,
            transactions_with_watermark.currency,
            transactions_with_watermark.merchant_id,
            transactions_with_watermark.merchant_name,
            transactions_with_watermark.merchant_category,
            transactions_with_watermark.transaction_type,
            transactions_with_watermark.payment_channel,
            transactions_with_watermark.device_id,
            transactions_with_watermark.city.alias("transaction_city"),
            transactions_with_watermark.country.alias("transaction_country"),
            transactions_with_watermark.transaction_timestamp,
            transactions_with_watermark.is_international,
            transactions_with_watermark.status.alias("transaction_status"),
            
            # Fraud watchlist details
            F.col("watchlist_id"),
            F.col("watch_type"),
            F.col("risk_level"),
            F.col("action"),
            F.col("reason_code"),
            F.col("reason_description"),
            F.col("effective_from").alias("watchlist_effective_from"),
            F.col("reported_by"),
            F.col("reported_source"),
            fraud_watchlist_with_watermark.city.alias("watchlist_city"),
            fraud_watchlist_with_watermark.country.alias("watchlist_country")
        )
    )
    return fraud_detected
