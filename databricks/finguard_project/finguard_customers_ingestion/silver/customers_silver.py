from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, DoubleType
)


customer_row = StructType([
    StructField("customer_id", StringType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("gender", StringType()),
    StructField("age", LongType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("country", StringType()),
    StructField("annual_income", DoubleType()),
    StructField("customer_segment", StringType()),
    StructField("account_open_date", StringType()),
    StructField("risk_score", LongType()),
    StructField("preferred_spending_min", DoubleType()),
    StructField("preferred_spending_max", DoubleType()),
    StructField("preferred_city", StringType()),
    StructField("preferred_country", StringType()),
    StructField("trusted_device_id", StringType()),
    StructField("card_number", StringType()),
    StructField("card_type", StringType()),
    StructField("email", StringType()),
    StructField("transaction_limit", DoubleType()),
    StructField("update_timestamp", LongType()),
])

debezium_envelope = StructType([
    StructField("before", customer_row),
    StructField("after", customer_row),
    StructField("source", StructType([
        StructField("lsn", LongType()),
        StructField("snapshot", StringType()),
    ])),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
])


@dp.temporary_view(name="customers_cdc_parsed")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def customers_cdc_parsed():
    events = (
        spark.readStream.table("finguard.bronze.customers")
        .filter(F.col("value").isNotNull())
        .select(F.from_json("value", debezium_envelope).alias("e"))
        .filter(F.col("e.op").isin("c", "u", "d", "r"))
    )

    row = F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after"))

    return events.select(
        row.customer_id.alias("customer_id"),
        row.first_name.alias("first_name"),
        row.last_name.alias("last_name"),
        row.gender.alias("gender"),
        row.age.cast("int").alias("age"),
        row.city.alias("city"),
        row.state.alias("state"),
        row.country.alias("country"),
        row.annual_income.alias("annual_income"),
        row.customer_segment.alias("customer_segment"),
        F.to_date(row.account_open_date, "yyyy-MM-dd").alias("account_open_date"),
        row.risk_score.cast("int").alias("risk_score"),
        row.preferred_spending_min.alias("preferred_spending_min"),
        row.preferred_spending_max.alias("preferred_spending_max"),
        row.preferred_city.alias("preferred_city"),
        row.preferred_country.alias("preferred_country"),
        row.trusted_device_id.alias("trusted_device_id"),
        row.card_number.alias("card_number"),
        row.card_type.alias("card_type"),
        row.email.alias("email"),
        row.transaction_limit.alias("transaction_limit"),
        F.timestamp_micros(row.update_timestamp).alias("update_timestamp"),
        F.col("e.op").alias("cdc_operation"),
        F.col("e.source.lsn").alias("cdc_lsn"),
        F.expr("timestamp_millis(e.ts_ms)").alias("cdc_timestamp"),
        F.current_timestamp().alias("silver_ingestion_timestamp"),
    )


dp.create_streaming_table(
    name="finguard.silver.customers",
    comment="Current customer profiles, kept in sync with PostgreSQL via Debezium CDC",
)

dp.create_auto_cdc_flow(
    target="finguard.silver.customers",
    source="customers_cdc_parsed",
    keys=["customer_id"],
    sequence_by=F.col("cdc_lsn"),
    apply_as_deletes=F.expr("cdc_operation = 'd'"),
    except_column_list=["cdc_operation"],
    stored_as_scd_type=1,
)
