# FinGuard — Real-Time Credit Card Fraud Detection

An end-to-end streaming pipeline that ingests credit card transactions from Kafka, enriches them with customer profiles streamed from PostgreSQL via **Debezium CDC** and a fraud watchlist from files, detects suspicious activity in near real time, emails the affected customer, and shows everything on a live dashboard.

Built on **Databricks Free Edition** with **Lakeflow Spark Declarative Pipelines**, **Structured Streaming**, **AUTO CDC**, **Auto Loader**, **Unity Catalog**, **Confluent Cloud Kafka** and **Debezium** (Kafka Connect in Docker).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        P[Python producers] -->|JSON events| K[(Kafka topic<br/>credit_card_transactions)]
        PG[(Neon PostgreSQL<br/>customers)] -->|WAL · pgoutput| DZ[Debezium<br/>Kafka Connect · Docker]
        DZ -->|change events| KC[(Kafka topic<br/>finguard.public.customers<br/>compacted)]
        W[Watchlist generator<br/>JSON files] --> V[/UC Volume/]
    end

    subgraph Bronze
        K --> BT[bronze.transactions]
        V -->|Auto Loader| BW[bronze.fraud_watchlist]
        KC --> BC[bronze.customers]
    end

    subgraph Silver
        BT -->|from_json + expectations| ST[silver.transactions]
        BW -->|clean + to_timestamp| SW[silver.fraud_watchlist]
        BC -->|parse envelope + AUTO CDC<br/>SCD1, sequenced by LSN| SC[silver.customers]
    end

    subgraph Gold
        ST & SC --> HV[gold.high_value_transactions_alert]
        ST & SW & SC --> FA[gold.fraud_card_alert]
        ST --> TM[gold.transaction_count_by_minute]
        ST --> SL[gold.transaction_count_by_minute_sliding_window]
    end

    HV -->|foreachBatch| E1[✉️ High-value email]
    FA -->|foreachBatch| E2[✉️ Fraud alert email]
    Gold --> D[📊 AI/BI Dashboard]
```

## What the pipeline does

| Layer | Table | Source / logic |
|---|---|---|
| Bronze | `transactions` | Kafka (`SASL_SSL`), raw `key`/`value` + Kafka metadata (topic, partition, offset, timestamp) |
| Bronze | `fraud_watchlist` | Auto Loader (`cloudFiles`, JSON) from a UC Volume; keeps `_rescued_data` and source file path |
| Bronze | `customers` | Raw Debezium change events from the Kafka topic `finguard.public.customers` (`value` as JSON string + Kafka metadata) |
| Silver | `transactions` | JSON parsed with an explicit schema; data quality rules with `@dp.expect_or_drop` (not-null IDs) and `@dp.expect` (`amount > 0`) |
| Silver | `fraud_watchlist` | Normalised IDs/levels, `effective_from` parsed to timestamp |
| Silver | `customers` | **Current** customer profile (SCD Type 1) maintained by `AUTO CDC`: inserts, updates and deletes applied in WAL order (`sequence_by` = LSN) |
| Gold | `high_value_transactions_alert` | **Stream–static join** of transactions with customers, `amount > transaction_limit` |
| Gold | `fraud_card_alert` | **Stream–stream join** of transactions with the watchlist on `card_number = entity_id` and an event-time range (1 h before to 1 day after `effective_from`), both sides watermarked (5 min) so join state is evicted; enriched with customer data |
| Gold | `transaction_count_by_minute` | Tumbling 1-minute window with watermark |
| Gold | `transaction_count_by_minute_sliding_window` | 5-minute window sliding every minute |
| Alert | email notifiers | `@dp.foreach_batch_sink` sends an HTML email per alert via Gmail SMTP; credentials come from a Databricks secret scope |

### Change Data Capture for customers

Customer profiles change in PostgreSQL (limits, addresses, deletions). Instead of polling the table on a cursor column, which misses deletes and intermediate updates and depends on the application maintaining `update_timestamp`, the pipeline uses **log-based CDC**:

1. **Neon PostgreSQL**: logical replication on (`wal_level = logical`), `REPLICA IDENTITY FULL` so updates and deletes carry the full old row, and a publication `finguard_pub` for the table ([postgres_sql/cdc_setup.sql](postgres_sql/cdc_setup.sql)).
2. **Debezium** (self-hosted Kafka Connect in Docker, [debezium/](debezium/)) reads the WAL through the `pgoutput` plugin and a replication slot. It starts with a consistent snapshot (`snapshot.mode = initial`), then streams every change as JSON to Confluent Cloud. The topic is **compacted**, so it always keeps the latest event per customer and can be replayed from the start. Credentials are injected with `EnvVarConfigProvider`, so the connector config contains no secrets.
3. **Databricks**, in its own pipeline `finguard_customers_ingestion`:
   - **bronze** stores the raw events;
   - **silver** parses the Debezium envelope, drops tombstones, takes the row image from `before` for deletes and from `after` otherwise, and applies the events with `dp.create_auto_cdc_flow` keyed on `customer_id`. Ordering by the Postgres **LSN** handles out-of-order and duplicate events within a micro-batch.

The customers pipeline runs **triggered** on a schedule, because the dimension changes rarely. The fraud pipeline runs **continuously**. The two pipelines are deliberately separate: each table has one owning pipeline, and a failure in CDC does not stop fraud detection.

### Data generator

`kafka_producer/` generates realistic customers, merchants and transactions and publishes them to Kafka (idempotent producer, `acks=all`). A rule-based `FraudEngine` scores patterns such as impossible travel, velocity fraud, card testing, new device and blacklisted merchant. Three producers simulate different traffic:

- `producer_normal.py`: regular traffic
- `producer_fraud_transaction.py`: amounts above customer limits (triggers high-value alerts)
- `producer_fraud_card.py`: transactions from a card that is on the watchlist (triggers fraud alerts)

### Dashboard

A Databricks AI/BI dashboard (`dashboard/`) with three pages: **Executive Overview** (volume, value, channels, segments), **Fraud & Risk** (alerts by risk level and reason, watchlist, recent alerts) and **Real-Time Stream** (transactions per minute, ingestion lag).

**Executive Overview**
![Executive Overview](screenshots/dashboard_overview.png)

**Fraud & Risk**
![Fraud & Risk](screenshots/dashboard_fraud_risk.png)

**Real-Time Stream**
![Real-Time Stream](screenshots/dashboard_realtime.png)

### Email alerts

| Fraud watchlist match | High-value transaction |
|---|---|
| ![Fraud alert email](screenshots/email_fraud_alert.png) | ![High-value alert email](screenshots/email_high_value_alert.png) |

## Tech stack

Databricks (Free Edition) · Lakeflow Spark Declarative Pipelines · Spark Structured Streaming · AUTO CDC · Auto Loader · Delta Lake · Unity Catalog · Confluent Cloud Kafka · Debezium / Kafka Connect · Docker · PostgreSQL (Neon) · Python · Databricks AI/BI Dashboards

## Repository structure

```
├── kafka_producer/                    # Python transaction simulator → Kafka
├── postgres_sql/                      # Customer table: historic load, incremental inserts, CDC setup
├── debezium/                          # Kafka Connect + Debezium (Docker): Postgres CDC → Kafka
│   ├── docker-compose.yml             # Connect worker → Confluent Cloud (SASL_SSL)
│   ├── register-connector.json        # Postgres connector config (secrets via ${env:...})
│   └── .env.example                   # Kafka + Neon credentials template
├── databricks/finguard_project/
│   ├── 01_kafka_streaming_test        # Read a sample batch from Kafka
│   ├── 02_Setup_Secret_Scope          # Store Kafka + Gmail credentials in a secret scope
│   ├── 03_Send_Email                  # Test Gmail SMTP from Databricks
│   ├── 04_Autoloader_test             # Test Auto Loader on the watchlist volume
│   ├── fraud_watchlist_file_generator/# Writes watchlist JSON files to the volume
│   ├── finguard_customers_ingestion/  # bronze (Debezium events) / silver (AUTO CDC) customers
│   └── finguard_streaming/            # bronze / silver / gold / alert pipeline code
└── dashboard/                         # AI/BI dashboard definition (.lvdash.json)
```

## How to run

1. **Kafka**: create a Confluent Cloud cluster and a topic `credit_card_transactions`.
2. **Producer**:
   ```bash
   cd kafka_producer
   python -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   cp .env.example .env          # fill in Kafka credentials
   python update_csv_email.py your_email@gmail.com   # alert emails will go to this inbox
   python producer_normal.py
   ```
3. **PostgreSQL (Neon)**: enable logical replication (Settings → Postgres → Logical replication), replace the placeholder email, then run `customers_historic.sql` followed by `cdc_setup.sql`:
   ```bash
   sed -i '' 's/your_email@example.com/your_email@gmail.com/g' postgres_sql/*.sql
   ```
4. **Debezium** (requires Docker). Use the direct Neon host (without `-pooler`), because replication does not work through the connection pooler:
   ```bash
   cd debezium
   cp .env.example .env          # fill in Kafka + Neon credentials
   docker compose up -d
   curl -X POST -H "Content-Type: application/json" \
        --data @register-connector.json localhost:8083/connectors
   curl -s localhost:8083/connectors/finguard-customers-cdc/status   # connector and task: RUNNING
   ```
   Later changes, such as `customers_incremental.sql` or any `UPDATE`/`DELETE`, appear in the topic `finguard.public.customers` within seconds.
5. **Databricks**:
   - Create catalog `finguard` with schemas `source`, `bronze`, `silver`, `gold` and the volume `finguard.source.fraud_watchlist`.
   - Run `02_Setup_Secret_Scope` to store `KAFKA_CONNECTION`, `gmail_api_key` (a Gmail app password) and `gmail_sender_email` in the scope `finguard-scope`.
   - Create a **triggered** pipeline from `finguard_customers_ingestion/` (scheduled, e.g. every 15 min) and a **continuous** pipeline from `finguard_streaming/`, then start them.
   - Run `fraud_watchlist_data_generator` to drop watchlist files into the volume.
   - Import the dashboard JSON from `dashboard/`.
6. **Stop** with `docker compose stop` when done. Neon removes a replication slot that stays inactive for too long; after that the connector needs a new snapshot.

## Known limitations and trade-offs

- **Stale customer dimension**: the fraud pipeline joins against `silver.customers` as of its last refresh. With a 15-minute schedule, a transaction can be checked against an old `transaction_limit`. A lowered limit then causes a missed alert. Options: run the customers pipeline continuously, keep SCD Type 2 history and join point-in-time on the transaction timestamp, or add a reconciliation batch. Hard limit enforcement belongs in the synchronous authorization system; this pipeline is a detection and monitoring layer.
- **No orchestration between the two pipelines**: a full refresh of `finguard_customers_ingestion` briefly empties `silver.customers`, so it should run while the fraud pipeline is stopped.
- **Full refresh of transactions bronze loses history**: the transactions topic uses time-based retention, so a full refresh can only replay what Kafka still holds. The CDC topic is compacted and safe to replay.
- **Watchlist watermark only advances when new files arrive**: if the watchlist is quiet, join state on the transactions side is held longer. A stream–static join is the simpler alternative when watchlist entries do not need to arrive after the transactions.

## Credits

Based on the tutorial "End-to-End Spark Streaming Project | Databricks + Kafka + PostgreSQL + Real-Time Dashboard" by **DataBeli**. I rebuilt it on Databricks Free Edition. My changes:

- Replaced the query-based PostgreSQL ingestion with **log-based CDC**: Debezium in Docker → Kafka → Databricks `AUTO CDC`, which now also captures updates and deletes
- Added an event-time range condition to the stream–stream fraud join, so join state is cleaned up instead of growing forever
- Split customer ingestion into its own triggered pipeline, separate from the continuous fraud pipeline
- Moved all credentials (Kafka, Gmail password, sender email) into a Databricks secret scope
- Added a tumbling-window gold table next to the sliding-window one
- Built my own 3-page AI/BI dashboard
