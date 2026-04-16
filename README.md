# Data Platform for Finance Transactions
## 1. Problem Statement
 
Modern financial institutions generate enormous volumes of transactional data from credit card operations. Analysts and business stakeholders need to answer questions such as:
 
- What are daily and monthly spending trends across the market?
- Which merchants are the highest-performing, and how do they compare month-over-month?
- Which clients are at risk of fraud, and what does their transaction behavior look like?
- How are card types and brands distributed in terms of transaction volume?
These questions cannot be answered efficiently directly from an Online Transaction Processing (OLTP) system, which is optimized for write throughput and normalized data consistency rather than analytical queries. Running complex aggregations on an OLTP database degrades its performance for operational workloads.
 
Furthermore, source data in real systems is imperfect: monetary values are stored as strings with currency symbols (`$1,200.50`), dates are represented inconsistently, and records evolve over time (e.g., a user changes their address). A production analytics pipeline must handle:
 
- **Schema heterogeneity** — raw data arrives in formats not suitable for analytics.
- **Historical tracking** — dimension changes must be captured over time.
- **Scale** — millions of transaction records cannot be processed naively.
- **Latency** — both batch historical backfill and near-real-time CDC streams must be supported.
This project implements a **Data Lakehouse Platform** that addresses all of the above by building a multi-layered pipeline from a PostgreSQL OLTP source through Apache Spark, Apache Hive on HDFS, and into a Trino + Apache Superset analytics frontend.
 
---
 
## 2. System Overview
 
The platform is composed of five logical tiers:
 
```
┌─────────────────────────────────────────────────────────────────┐
│  TIER 1 — SOURCE                                                │
│  PostgreSQL OLTP  ·  CSV Files  ·  JSON Reference Files         │
└─────────────────────────────────┬───────────────────────────────┘
                                  │ Batch JDBC / Kafka CDC / File
┌─────────────────────────────────▼───────────────────────────────┐
│  TIER 2 — INGESTION                                             │
│  PySpark (spark-submit)  ·  Kafka + Debezium CDC                │
└─────────────────────────────────┬───────────────────────────────┘
                                  │ Parquet / SNAPPY
┌─────────────────────────────────▼───────────────────────────────┐
│  TIER 3 — LAKEHOUSE (Hive Metastore + HDFS)                     │
│  Bronze (dlh_bronze)  →  Silver (dlh_silver)  →  Gold (dlh_gold)│
└─────────────────────────────────┬───────────────────────────────┘
                                  │ SQL Queries
┌─────────────────────────────────▼───────────────────────────────┐
│  TIER 4 — QUERY ENGINE                                          │
│  Trino  ·  Hive SQL (Views)                                     │
└─────────────────────────────────┬───────────────────────────────┘
                                  │ Dashboards
┌─────────────────────────────────▼───────────────────────────────┐
│  TIER 5 — VISUALIZATION                                         │
│  Apache Superset                                                │
└─────────────────────────────────────────────────────────────────┘
```
 
Orchestration across all tiers is handled by **Apache Airflow**.
 
---
 
## 3. Technology Stack
 
| Component | Technology | Role |
|---|---|---|
| Source database | PostgreSQL | OLTP operational store |
| Distributed storage | HDFS (Hadoop) | Persistent data lake storage |
| Processing engine | Apache Spark (PySpark) | Batch ETL & streaming |
| Table format | Apache Hive (Parquet + SNAPPY) | Metastore & query execution |
| CDC messaging | Apache Kafka + Debezium | Real-time change data capture |
| Query engine | Trino | Federated SQL analytics |
| Visualization | Apache Superset | BI dashboards |
| Orchestration | Apache Airflow | DAG-based scheduling |
| File format | Parquet (SNAPPY compressed) | Columnar analytical storage |
 
---
 
## 4. Architecture Design
 
The pipeline follows the **Medallion Architecture** (also known as multi-hop lakehouse), a layered design pattern popularized by Databricks that progressively refines data quality:
 
### Medallion Layers
 
**Bronze** — Raw, unmodified ingested data. Every record is stored exactly as received, with metadata columns (`load_at`, `ingestion_date`) appended. No business rules are applied. This layer acts as the audit trail and replay source.
 
**Silver** — Cleansed, typed, and conformed data. String columns are parsed into proper numeric or boolean types. Slowly Changing Dimensions (SCD Type 2) are applied to dimension tables (`users`, `cards`) to track historical changes. The silver layer is the single source of truth for entity-level analytics.
 
**Gold** — Business-level aggregated tables and wide denormalized tables built for specific analytical use cases. Gold tables are the primary target for BI dashboards and SQL queries from business users.
 
### Partitioning Strategy
 
Partitioning is applied at each layer to minimize query scan cost:
 
- `dlh_bronze.transactions` — partitioned by `date_partition` (YYYY-MM string derived from `date_time`)
- `dlh_silver.transactions` — partitioned by `year` and `month` (integer columns)
- `dlh_gold.transaction_detail` — partitioned by `txn_year`, `txn_month`, and `txn_day`
- `dlh_gold.market_daily_summary` — partitioned by `year` and `month`
- `dlh_gold.merchant_monthly_performance` — partitioned by `year` and `month`
### Bucketing Strategy
 
Hive bucketing (hash-based clustering) is applied to dimension tables in the Bronze layer to optimize join performance:
 
- `dlh_bronze.users` — 10 buckets on `id`
- `dlh_bronze.cards` — 8 buckets on `id`
- `dlh_bronze.transactions` — 16 buckets on `client_id`
---
 
## 5. Data Sources and Schema
 
### 5.1 PostgreSQL OLTP Database (`finance_db`)
 
The source system is a normalized relational database representing a credit card transaction system with three core tables:
 
**`users`** — Customer demographic and financial profile data.
 
```sql
CREATE TABLE users (
    id                  INTEGER PRIMARY KEY,
    current_age         INTEGER,
    retirement_age      INTEGER,
    birth_year          INTEGER,
    birth_month         INTEGER,
    gender              VARCHAR(50) CHECK(gender IN ('Male', 'Female')),
    address             VARCHAR(255),
    latitude            DECIMAL(9,6),
    longitude           DECIMAL(9,6),
    per_capita_income   VARCHAR(50),   -- stored as "$X,XXX" string
    yearly_income       VARCHAR(50),   -- stored as "$X,XXX" string
    total_debt          VARCHAR(50),   -- stored as "$X,XXX" string
    credit_score        INTEGER,
    num_credit_cards    INTEGER
);
```
 
Note that monetary fields (`per_capita_income`, `yearly_income`, `total_debt`) are stored as formatted strings rather than numeric types — a common artifact of upstream data entry systems. The transformation pipeline handles the conversion.
 
**`cards`** — Credit and debit card records linked to users.
 
```sql
CREATE TABLE cards (
    id                    INTEGER PRIMARY KEY,
    client_id             INTEGER REFERENCES users(id),
    card_brand            VARCHAR(50),
    card_type             VARCHAR(50),
    card_number           VARCHAR(50),
    expires               VARCHAR(10),   -- "MM/YYYY" format string
    CVV                   VARCHAR(10),
    has_chip              VARCHAR(5),    -- "Yes" / "No" string
    num_cards_issued      INTEGER,
    credit_limit          VARCHAR(50),   -- "$X,XXX" string
    acct_open_date        VARCHAR(10),   -- "MM/YYYY" format string
    year_pin_last_changed INTEGER,
    card_on_dark_web      VARCHAR(5)     -- "Yes" / "No" string
);
```
 
**`transactions`** — Individual financial transaction records.
 
```sql
CREATE TABLE transactions (
    id              INTEGER PRIMARY KEY,
    date_time       TIMESTAMP,
    date            DATE,
    client_id       INTEGER REFERENCES users(id),
    card_id         INTEGER REFERENCES cards(id),
    amount          VARCHAR(50),   -- "$X.XX" string
    use_chip        VARCHAR(50),   -- "Yes" / "No" string
    merchant_id     INTEGER,
    merchant_city   VARCHAR(50),
    merchant_state  VARCHAR(50),
    zip             VARCHAR(50),
    mcc             INTEGER,       -- Merchant Category Code
    errors          VARCHAR(255)
);
```
 
A composite index on `transactions(date)` is created separately to optimize time-range partition scans.
 
### 5.2 Reference / Auxiliary Files
 
Two JSON reference files augment the relational data:
 
- **`mcc_codes.json`** — A key-value mapping of Merchant Category Codes (MCC) to human-readable descriptions (e.g., `5411 → "Grocery Stores, Supermarkets"`).
- **`train_fraud_labels.json`** — A labeled dataset associating `transaction_id` with a binary fraud label (`is_fraud`). This file is used to enrich the gold layer with fraud annotations, enabling downstream fraud detection analytics.
---
 
## 6. Ingestion Layer
 
The ingestion layer moves data from the source systems into the Bronze layer of the lakehouse. Two mechanisms are employed: batch ingestion via JDBC and real-time Change Data Capture (CDC) via Kafka.
 
### 6.1 Batch Ingestion via JDBC
 
**File:** `src/ingest/ingest.py`
 
This PySpark job is designed to be invoked via `spark-submit` with two command-line arguments: the source PostgreSQL table name and the target Hive table name.
 
```
spark-submit ingest.py <source_table> <target_table>
```
 
**Key implementation details:**
 
**SparkSession configuration.** The session is configured with Hive metastore integration (Thrift protocol on port 9083), HDFS warehouse directory, and several performance tuning parameters:
 
```python
.config("spark.sql.adaptive.enabled", "true")
.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
.config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")
.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
.config("spark.driver.memory", "4g")
.config("spark.executor.memory", "4g")
```
 
Adaptive Query Execution (AQE) is enabled to allow Spark to dynamically optimize join strategies and partition coalescing at runtime. KryoSerializer reduces serialization overhead compared to the default Java serializer.
 
**JDBC read with fetch size.** Data is read from PostgreSQL using the JDBC connector with a configurable fetch size of 10,000 rows per round-trip, preventing large result sets from causing driver-side out-of-memory errors:
 
```python
connection_properties = {
    "fetchsize": "10000",
    "batchsize": "10000"
}
df = spark.read.jdbc(url=jdbc_url, table=source_table, properties=connection_properties)
```
 
**Metadata enrichment.** A `load_at` timestamp column is appended to all tables to enable lineage tracking and reprocessing. For the `transactions` table specifically, a `date_partition` column is added by formatting the `date` column as `YYYY-MM` to support Hive partitioning:
 
```python
df_processed = (df
    .withColumn("load_at", current_timestamp())
    .withColumn("date_partition", date_format("date", "yyyy-MM"))
    .repartition(4)
)
```
 
**Schema initialization.** A companion script `src/model/init.py` reads and executes the DDL file `src/model/bronze.sql` against the Hive metastore. It strips SQL comments via regex, splits the file on semicolons, and executes each statement sequentially, reporting success and error counts.
 
### 6.2 Streaming Ingestion via Kafka CDC
 
**Files:** `src/kafka/cdc_transactions.py`, `src/kafka/cdc_cards.py`, `src/kafka/cdc_users.py`
 
For near-real-time capture of changes to the source database, the platform employs **Debezium**, a log-based CDC connector that reads PostgreSQL's Write-Ahead Log (WAL) and publishes row-level change events to Apache Kafka topics.
 
**Debezium setup** (documented in `services/kafka.md`):
 
A dedicated PostgreSQL replication role (`debezium`) is created with replication login privileges. A publication (`finance_pub`) is created for the `users` and `cards` tables, enabling Debezium to subscribe to their logical replication stream. Debezium connects to Kafka Connect (running on port 8083) and publishes events to topic names following the pattern `finance.public.<table_name>`.
 
**Spark Structured Streaming consumer:**
 
Each CDC consumer script creates a Spark Structured Streaming job that reads from the Kafka topic, processes each micro-batch, and writes to the Bronze Hive table:
 
```python
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "finance.public.transactions") \
    .option("startingOffsets", "earliest") \
    .load()
```
 
The raw Kafka message value (a Debezium JSON envelope) is stored verbatim as the `cdc_payload` string column, ensuring no data is lost. Key CDC metadata is extracted from the JSON payload:
 
```python
bronze_df = kafka_stream.select(
    col("key").cast("string").alias("kafka_key"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("value").cast("string").alias("cdc_payload"),
    get_json_object(col("value").cast("string"), "$.op").alias("operation"),     # c/u/d/r
    get_json_object(col("value").cast("string"), "$.ts_ms").cast("bigint").alias("cdc_timestamp"),
    current_timestamp().alias("ingestion_time"),
    date_format(current_timestamp(), "yyyy-MM-dd").alias("ingestion_date")
)
```
 
The `operation` field follows Debezium's convention: `c` (create), `u` (update), `d` (delete), `r` (read/snapshot).
 
Micro-batches are written every 30 seconds using `foreachBatch`, and checkpointing is co-located with the output path to ensure exactly-once delivery semantics under failure.
 
### 6.3 Auxiliary File Ingestion
 
**Files:** `src/ingest/mcc-codes.py`, `src/ingest/train_fraud_labels.py`
 
**MCC codes ingestion.** The `mcc_codes.json` file is a flat JSON object where keys are MCC integer codes and values are descriptions. Since Spark cannot natively read this key-value structure, the script reads the file, converts it to a list of `(mcc_code, description)` tuples using Python, and reconstructs a Spark DataFrame with an explicit schema before writing to the Bronze Hive table.
 
**Fraud labels ingestion.** The `train_fraud_labels.json` file contains a nested structure (`{"target": {"<txn_id>": "<label>", ...}}`). A preprocessing step in Python flattens this into a JSONL file (one JSON object per line) to allow Spark's native `spark.read.json()` to process it with a defined schema:
 
```python
# Python preprocessing
for k, v in mapping.items():
    record = {"transaction_id": int(k), "is_fraud": v}
    out.write(json.dumps(record) + "\n")
 
# Spark reads the normalized JSONL
raw_data = spark.read.schema(schema).json(file_path).repartition(100)
```
 
---
 
## 7. Bronze Layer — Raw Storage
 
**Schema definition:** `src/model/bronze.sql`
 
The Bronze layer (`dlh_bronze` database in Hive) stores five tables:
 
| Table | Key Design Decision |
|---|---|
| `dlh_bronze.users` | Clustered into 10 buckets by `id`; all fields preserved as-is |
| `dlh_bronze.cards` | Clustered into 8 buckets by `id`; monetary fields remain as strings |
| `dlh_bronze.transactions` | 16 buckets on `client_id`; partitioned by `date_partition` (YYYY-MM) |
| `dlh_bronze.mcc_codes` | 4 buckets; lookup table with `mcc_code` and `description` |
| `dlh_bronze.train_fraud_labels` | 4 buckets; fraud label lookup keyed by `transaction_id` |
 
All tables are stored in **Parquet format with SNAPPY compression**, providing a balance between compression ratio and CPU decompression speed suitable for analytical workloads.
 
The Bronze layer is intentionally schema-permissive: no type coercions or business transformations are applied at this stage. This preserves data fidelity and allows the pipeline to be replayed from the bronze tables without re-ingestion from the source.
 
---
 
## 8. Silver Layer — Cleansed and Conformed Data
 
**Scripts:** `src/transform/users.py`, `src/transform/cards.py`, `src/transform/transactions.py`
 
The Silver layer (`dlh_silver` database in Hive) applies the following transformations:
 
1. **Type normalization** — string monetary values are parsed into `DECIMAL` types via `regexp_replace`.
2. **Derived attributes** — computed fields such as `age_group`, `income_group`, `is_expires`, and `is_error` are added.
3. **SCD Type 2** — dimension history is preserved for `users` and `cards`.
4. **Surrogate keys** — integer surrogate keys (`client_key`, `card_key`) are generated using `monotonically_increasing_id()`.
### 8.1 Users Transform with SCD Type 2
 
**File:** `src/transform/users.py`
 
**Monetary field parsing.** Currency strings are converted to numeric types using regular expression replacement:
 
```python
.withColumn("per_capita_income_clean",
    regexp_replace(col("per_capita_income"), "[$,]", "").cast("decimal(15,2)"))
```
 
**Derived categorical attributes.** Two business-meaningful categorical columns are derived:
 
- `age_group` — bucketed into `Under 18`, `18-34`, `35-49`, `50-64`, `65+` based on dynamically computed age (`current_year - birth_year`).
- `income_group` — bucketed into `Low Income` (< $30,000), `Middle Income` ($30,000–$70,000), `High Income` (≥ $70,000) based on `yearly_income`.
**SCD Type 2 implementation.** A window function ordered by `load_at` (the ingestion timestamp) within each `id` partition tracks history:
 
```python
window_spec = Window.partitionBy("id").orderBy(col("load_at").asc())
 
df_scd2 = df \
    .withColumn("valid_from", col("load_at")) \
    .withColumn("valid_to", lead("load_at").over(window_spec)) \
    .withColumn("is_current",
        when(col("valid_to").isNull(), lit(True)).otherwise(lit(False)))
```
 
The `lead()` window function assigns the `valid_to` date as the `load_at` of the next version of the same record. Records with a null `valid_to` are the currently active version (`is_current = True`). This allows point-in-time lookups by filtering `valid_from <= query_date < valid_to`.
 
### 8.2 Cards Transform with SCD Type 2
 
**File:** `src/transform/cards.py`
 
The cards transform applies the same SCD Type 2 pattern as users. Additionally:
 
**Date field decomposition.** The `expires` and `acct_open_date` fields (stored as `MM/YYYY` strings) are parsed using `regexp_extract` to produce separate integer `year` and `month` columns for efficient filtering:
 
```python
.withColumn("expires_month_str",
    regexp_extract(col("expires"), "^([0-9]{1,2})/[0-9]{4}$", 1))
.withColumn("expires_year_str",
    regexp_extract(col("expires"), "^[0-9]{1,2}/([0-9]{4})$", 1))
```
 
Bounds validation is applied before casting to integer to guard against malformed data.
 
**Expiry computation.** A boolean `is_expires` column is derived by comparing the card's expiry year/month against the current system year/month. This avoids fragile date parsing by using integer comparison:
 
```python
.withColumn("is_expires",
    when((col("expires_year") < col("current_year")) |
         ((col("expires_year") == col("current_year")) &
          (col("expires_month") < col("current_month"))),
         lit(True))
    .otherwise(lit(False)))
```
 
### 8.3 Transactions Transform with Time-Series Batching
 
**File:** `src/transform/transactions.py`
 
Given the potentially large volume of transaction records (millions of rows spanning years), a full-scan transform is impractical. The script implements a **time-windowed batch processing pattern**:
 
```python
BATCH_START_DATE = "2010-01-01"
BATCH_END_DATE   = datetime.now().strftime("%Y-%m-%d")
BATCH_DAYS       = 7  # 7-day batch windows
```
 
The `generate_date_ranges()` utility function produces a list of `(start, end)` date pairs of fixed width (7 days), covering the entire historical range. Each batch is processed independently:
 
```python
df_bronze = spark.table("dlh_bronze.transactions") \
    .filter((to_date(col("date_time")) >= batch_start) &
            (to_date(col("date_time")) <= batch_end))
```
 
**Key transformations per batch:**
 
- `amount` string → `DECIMAL(18,4)` via `regexp_replace(col("amount"), "[$,]", "")`
- `use_chip` string (`"Yes"/"No"`) → `BOOLEAN`
- Temporal decomposition: `year`, `month`, `day`, `hour` extracted from `date_time`
- `is_error` flag derived from null check on `errors` column
**Dimension key enrichment.** The transactions fact table is enriched with surrogate keys from the silver dimension tables:
 
```python
df_with_users = df_transformed.join(
    df_users.filter(col("is_current") == True).select("client_id", "client_key"),
    on="client_id", how="left"
)
df_with_cards = df_with_users.join(
    df_cards.filter(col("is_current") == True).select("card_id", "card_key"),
    on="card_id", how="left"
)
```
 
Only `is_current = True` records are joined, ensuring the fact table reflects the most recent dimension version at ingestion time. Left joins preserve all transactions even if the corresponding user or card is missing.
 
**Idempotent partition overwrite.** Before writing each batch, the corresponding Hive partitions are explicitly dropped to prevent duplicates on re-runs:
 
```python
spark.sql(f"""
    ALTER TABLE dlh_silver.transactions
    DROP IF EXISTS PARTITION (year={partition.year}, month={partition.month})
""")
```
 
---
 
## 9. Gold Layer — Business-Level Aggregations
 
**Scripts:** `src/transform/transaction_details.py`, `src/transform/market_daily_summary.py`, `src/transform/merchant_performance.py`, `src/transform/user_detail.py`
 
The Gold layer (`dlh_gold` database) contains wide, denormalized tables that are pre-aggregated for specific analytical domains. All gold tables are built from silver-layer sources and use the same time-series batch processing pattern.
 
### 9.1 `transaction_detail`
 
**File:** `src/transform/transaction_details.py`
 
This is the primary **fact-enriched wide table** that joins transaction records with client, card, merchant, and fraud label dimensions into a single denormalized row. It functions as the central hub for transactional analytics.
 
**Key derived metrics:**
 
- `txn_spending_ratio` — the transaction amount as a fraction of the card's credit limit, indicating spending utilization per transaction.
- `card_on_dark_web` — boolean flag derived from the card dimension.
- `mcc_description` — human-readable merchant category joined from `dlh_bronze.mcc_codes`.
- `is_fraud` — fraud label joined from `dlh_bronze.train_fraud_labels`.
The resulting schema is partitioned by `(txn_year, txn_month, txn_day)` to support efficient daily queries. A Trino-compatible SQL view is defined over this table:
 
```sql
CREATE VIEW dlh_gold.vw_transaction_summary AS
SELECT
    card_brand, card_type, txn_use_chip,
    CAST(txn_date_time AS DATE) AS txn_date,
    SUM(txn_amount) AS total_amount,
    COUNT(transaction_id) AS total_txn
FROM dlh_gold.transaction_detail
WHERE CAST(txn_date_time AS DATE) = (
    SELECT MAX(CAST(txn_date_time AS DATE)) FROM dlh_gold.transaction_detail
)
GROUP BY card_brand, card_type, txn_use_chip, CAST(txn_date_time AS DATE);
```
 
### 9.2 `market_daily_summary`
 
**File:** `src/transform/market_daily_summary.py`
 
This table provides a **daily macro-level view of market activity**, aggregating all transactions per calendar day. It includes:
 
- **Volume metrics:** `txn_total_amt`, `txn_pos_amt`, `txn_neg_amt`, `txn_avg_amt`, `txn_total_cnt`, `txn_fraud_cnt`, `txn_error_cnt`
- **Lag window metrics:** Previous 1-day, 7-day, and 30-day totals and counts (`prev_1d_amt`, `prev_7d_amt`, `prev_30d_amt`) computed using Spark window functions, enabling day-over-day and week-over-week trend comparisons without re-querying history.
- **Client metrics:** `client_unique_cnt` (distinct clients transacting per day), `client_new_cnt` (clients whose first-ever transaction falls on this date).
- **Merchant metrics:** `merchant_active_cnt`, `merchant_top_mcc` (mode MCC per day), `merchant_top_mcc_cnt`.
- **Peak hour:** The hour of day with the highest transaction count, enabling time-of-day behavioral analysis.
### 9.3 `merchant_monthly_performance`
 
**File:** `src/transform/merchant_performance.py`
 
This table aggregates performance metrics **per merchant per calendar month**, enabling longitudinal merchant analysis. Key metric groups include:
 
- **Geographic activity:** `active_city_cnt`, `active_state_cnt`, `active_mcc_cnt`
- **Revenue metrics:** `rev_total`, `rev_positive`, `rev_negative` for current month and `prev_rev_total`, `prev_rev_positive` for the prior month (via self-join or window lag)
- **Transaction metrics:** `txn_total_cnt`, `txn_positive_cnt`, `txn_negative_cnt` for current and prior month
This table supports merchant risk scoring, performance ranking, and geographic expansion analysis.
 
### 9.4 `user_detail`
 
**File:** `src/transform/user_detail.py`
 
This table computes **customer-level lifetime behavioral analytics**, one row per client. It aggregates the entire transaction history of each customer:
 
- **Financial identity:** `income_per_capita`, `income_yearly`, `debt_total`, `credit_score`
- **Transaction lifetime:** `total_txn_amt`, `total_pos_amt`, `total_neg_amt`, `total_txn`, `total_txn_fraud`, `total_txn_error`
- **Temporal span:** `lifetime_first_date`, `lifetime_last_date`, `lifetime_days` — measuring customer tenure
- **Merchant diversity:** `merchant_unique_cnt`, `merchant_top_id` — identifying customer loyalty patterns
This table is the foundation for customer segmentation, churn prediction, and credit risk scoring models.
 
---
 
## 10. Query and Visualization Layer
 
**File:** `src/trino_superset/view.sql`
 
**Trino** serves as the federated SQL query engine on top of the Hive lakehouse. It provides ANSI SQL access to Parquet files stored in HDFS through the Hive metastore, enabling queries from Apache Superset without requiring Spark to be running.
 
The `vw_transaction_summary` view (defined in `view.sql`) exposes a pre-filtered view of the most recent day's transactions grouped by card attributes and chip usage, designed specifically for Superset dashboards that need low-latency responses.
 
**Apache Superset** connects to Trino via a SQLAlchemy connection string and renders interactive dashboards. Because all heavy aggregation has already been done in the Gold layer, Superset queries are fast even over large historical datasets.
 
---
 
## 11. Orchestration
 
**File:** `src/airflow/dags/dl_dag.py` (stub, intended for implementation)
 
Apache Airflow is used to schedule and monitor the entire pipeline. The DAG structure would logically follow this dependency order:
 
```
init_bronze_schema
    ↓
[ingest_users, ingest_cards, ingest_transactions, ingest_mcc_codes, ingest_fraud_labels]
    ↓
[transform_users_silver, transform_cards_silver]
    ↓
transform_transactions_silver
    ↓
[transform_transaction_detail_gold, transform_market_daily_summary_gold,
 transform_merchant_performance_gold, transform_user_detail_gold]
```
 
Each task corresponds to a `spark-submit` invocation of the relevant PySpark script. Airflow's `BashOperator` or `SparkSubmitOperator` would be used, with upstream/downstream dependencies enforcing the correct execution order. Retries and SLA alerts would be configured at the DAG level.
 
---
 
## 12. Data Flow Summary
 
```
PostgreSQL (finance_db)
├── users        ──JDBC──►  dlh_bronze.users        ──SCD2──►  dlh_silver.users
├── cards        ──JDBC──►  dlh_bronze.cards         ──SCD2──►  dlh_silver.cards
└── transactions ──JDBC──►  dlh_bronze.transactions  ──batch──► dlh_silver.transactions
                 ──Kafka/CDC──► dl_bronze.transactions (streaming)
 
JSON files
├── mcc_codes.json          ──►  dlh_bronze.mcc_codes
└── train_fraud_labels.json ──►  dlh_bronze.train_fraud_labels
 
Silver → Gold
├── dlh_silver.transactions + dlh_silver.users + dlh_silver.cards
│   + dlh_bronze.mcc_codes + dlh_bronze.train_fraud_labels
│                              ──►  dlh_gold.transaction_detail
│                              ──►  dlh_gold.market_daily_summary
│                              ──►  dlh_gold.merchant_monthly_performance
│                              ──►  dlh_gold.user_detail
 
Gold → Query
└── dlh_gold.*  ──Trino──►  Apache Superset Dashboards
```
 
---
 
## 13. Design Decisions and Trade-offs
 
### Parquet + SNAPPY over ORC or Delta Lake
 
The project uses Hive-native Parquet with SNAPPY compression rather than Delta Lake or Apache Iceberg. This decision simplifies the infrastructure (no Delta Lake library required) and maintains compatibility with older Spark/Hive versions. The trade-off is the loss of ACID transactions, time-travel queries, and schema evolution support that Delta Lake provides. Idempotency is instead achieved manually via partition drop-and-rewrite.
 
### Batch SCD2 vs. Merge-based Upsert
 
The SCD2 implementation uses a full-overwrite strategy (`write.mode("overwrite")`) rather than an incremental merge. This is simpler to reason about but inefficient at scale when only a small fraction of records change. A production system would use a MERGE statement (available in Delta Lake or Hudi) to update only changed records.
 
### Time-Series Batching for Transactions
 
Rather than processing all transactions in a single Spark job (which would fail or cause excessive GC pressure at millions of records), the pipeline generates 7-day windows and processes them sequentially. This reduces peak memory usage and provides granular error recovery: a failed batch can be retried without reprocessing the entire history.
 
### Surrogate Key Generation via `monotonically_increasing_id()`
 
`monotonically_increasing_id()` generates unique 64-bit integers that are monotonically increasing per partition but not globally sequential. This is acceptable for surrogate key generation (uniqueness is guaranteed) but means keys are not contiguous integers. In a distributed environment, using a hash-based surrogate key or UUID would be more robust.
 
### Left Joins in Silver Transaction Transform
 
Transactions are joined to users and cards using `LEFT JOIN` rather than `INNER JOIN`. This preserves all transaction records even when the corresponding dimension record is absent (e.g., orphaned transactions from deleted users). The downstream gold layer must account for nullable surrogate key columns.
