# FinGuard — Real-Time Credit Card Fraud Detection

An end-to-end streaming pipeline that ingests credit card transactions from Kafka, enriches them with customer data from PostgreSQL and a fraud watchlist from files, detects suspicious activity in near real time, emails the affected customer, and shows everything on a live dashboard.

Built on **Databricks Free Edition** with **Lakeflow Spark Declarative Pipelines**, **Structured Streaming**, **Auto Loader**, **Unity Catalog** and **Confluent Cloud Kafka**.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        P[Python producers<br/>Confluent Kafka] -->|JSON events| K[(Kafka topic<br/>credit_card_transactions)]
        PG[(PostgreSQL<br/>customers)]
        W[Watchlist generator<br/>JSON files] --> V[/UC Volume/]
    end

    subgraph Bronze
        K --> BT[bronze.transactions]
        V -->|Auto Loader| BW[bronze.fraud_watchlist]
        PG --> BC[bronze.customers]
    end

    subgraph Silver
        BT -->|from_json + expectations| ST[silver.transactions]
        BW -->|clean + to_timestamp| SW[silver.fraud_watchlist]
        BC --> SC[silver.customers]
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
| Bronze | `customers` | PostgreSQL `customers` table (historic load + incremental inserts) |
| Silver | `transactions` | JSON parsed with an explicit schema; data quality rules with `@dp.expect_or_drop` (not-null IDs) and `@dp.expect` (`amount > 0`) |
| Silver | `fraud_watchlist` | Normalised IDs/levels, `effective_from` parsed to timestamp |
| Silver | `customers` | Typed customer profile incl. `transaction_limit` and `email` |
| Gold | `high_value_transactions_alert` | **Stream–static join** of transactions with customers, `amount > transaction_limit` |
| Gold | `fraud_card_alert` | **Stream–stream join** of transactions with the watchlist on `card_number = entity_id`, both sides watermarked (5 min), enriched with customer data |
| Gold | `transaction_count_by_minute` | Tumbling 1-minute window with watermark |
| Gold | `transaction_count_by_minute_sliding_window` | 5-minute window sliding every minute |
| Alert | email notifiers | `@dp.foreach_batch_sink` sends an HTML email per alert via Gmail SMTP; credentials come from a Databricks secret scope |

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

Databricks (Free Edition) · Lakeflow Spark Declarative Pipelines · Spark Structured Streaming · Auto Loader · Delta Lake · Unity Catalog · Confluent Cloud Kafka · PostgreSQL · Python · Databricks AI/BI Dashboards

## Repository structure

```
├── kafka_producer/                    # Python transaction simulator → Kafka
├── postgres sql/                      # Customer table: historic load + incremental inserts
├── databricks notebooks and pipelines/finguard_project/
│   ├── 01_kafka_streaming_test        # Read a sample batch from Kafka
│   ├── 02_Setup_Secret_Scope          # Store Kafka + Gmail credentials in a secret scope
│   ├── 03_Send_Email                  # Test Gmail SMTP from Databricks
│   ├── 04_Autoloader_test             # Test Auto Loader on the watchlist volume
│   ├── fraud_watchlist_file_generator/# Writes watchlist JSON files to the volume
│   ├── finguard_customers_silver_ingestion/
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
3. **PostgreSQL**: replace the placeholder email and load the customers:
   ```bash
   sed -i '' 's/your_email@example.com/your_email@gmail.com/g' "postgres sql/"*.sql
   ```
   Run `customers_historic.sql`, later `customers_incremental.sql`, and ingest the table into `finguard.bronze.customers`.
4. **Databricks**:
   - Create catalog `finguard` with schemas `source`, `bronze`, `silver`, `gold` and the volume `finguard.source.fraud_watchlist`.
   - Run `02_Setup_Secret_Scope` to store `KAFKA_CONNECTION`, `gmail_api_key` (a Gmail app password) and `gmail_sender_email` in the scope `finguard-scope`.
   - Create a pipeline from `finguard_customers_silver_ingestion/` and one from `finguard_streaming/`, then start them.
   - Run `fraud_watchlist_data_generator` to drop watchlist files into the volume.
   - Import the dashboard JSON from `dashboard/`.

## Credits

Based on the tutorial "End-to-End Spark Streaming Project | Databricks + Kafka + PostgreSQL + Real-Time Dashboard" by **DataBeli**. I rebuilt it on Databricks Free Edition. My changes:

- Moved all credentials (Kafka, Gmail password, sender email) into a Databricks secret scope
- Added a tumbling-window gold table next to the sliding-window one
- Built my own 3-page AI/BI dashboard
