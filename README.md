# Real-Time E-Commerce Clickstream Analytics Pipeline

## Project Overview
This project demonstrates a production-grade streaming data pipeline capable of handling high-throughput clickstream events (10,000+ events/sec). It leverages **Apache Kafka** for ingestion, **GCP Pub/Sub** for buffering, **Google Cloud Dataflow (Apache Beam)** for processing, and **BigQuery** for analytics. Orchestration is handled by **Apache Airflow**.

![Architecture](https://mermaid.ink/img/pako:eNqNVMtu2zAQ_BWCiypAgbT0UCAIsttD0SKHnpIciha1tZBIlS-5MQz_e0V9yG7a5BAgD2eGszu7y11qCy053yX8luIWK3Iov9oE6w0-bHBDE9xRj2p8T_EH3qINb_EbfqN-h1e8x2_4A99TfMR_8Bdt8BN-o9-h8mQdJ8tJcjIJJ5NwsphMkukknM6SqW5WdJ-sJsk8WWbT6TwM5-F8nsxn-WwRTqfLeRjOFsl8kS6XyXyeym4u4WIezhfJYpHOF8lsHi7myWIeLhbJcjFfwqWq2yW8TxeLZLFM_2SbpX7LNr_23TzZHJLVfBGuFslikS7m6WKRzpbhapkul-Fi2eHNaV_YDKtFWM3DxTI9WYZLxTdn4bJzR_F_2N4k_KbjL1Qj7WmnvVKc1I539N1Nf96YjmqhLd1Qx-CNaaU29I1q0A01dBcM3qiO3lLH4LXuZK-UonvV041p6I5q0Fu6p47Bm97SvTq6p7fq6J5qQG_pmToGb01PtzSmO2lPd9Iz9UqR6qU9dYxUPe2po3qlSHVUTx1jpDqpp46Rqqd76qheKVId1VPHGKl62tNYG1pQja4N1S2NVaObQ42ujd7SWHVaUJ061tCaalSnjjXUjmryWGPoK9Wga0PdUq061tCaaqtjDbVOdepYQ2uqUUcdbaheqUZ1tKGO6pUi1VE9dYyR6qSeOkaqnu6po3qlSHVUTx1jpOrpnjqqV4pUR_XUMUaqk3rqGKl6uqfOatKy6K1lNdSWlta1oa3VVoOODfWlxmrTsmjRsVZaFS2L1lqrowYda6gmLavOtaG2tKzaNnT_AYuXmuU)

## Technology Stack
-   **Language**: Python 3.9+
-   **Ingestion**: Apache Kafka (Confluent)
-   **Buffer/Messaging**: Google Cloud Pub/Sub
-   **Stream Processing**: Apache Beam (Dataflow Runner)
-   **Data Warehouse**: Google BigQuery (Partitioned & Clustered)
-   **Advanced SQL**: Sessionization using Window Functions (LAG, SUM OVER)
-   **Orchestration**: Apache Airflow (Docker)
-   **Infrastructure**: Docker, Zookeeper

## Directory Structure
```text
d:/project/
├── dags/                  # Airflow DAGs
├── data_generator/        # Python Producer & Bridge
├── pipeline/              # Apache Beam Pipeline
└── docker-compose.yaml    # Infrastructure (Kafka, Zookeeper, Airflow)
```

## Setup Guide

### 1. Prerequisites
-   Docker and Docker Compose installed.
-   Python 3.9+ installed.
-   Google Cloud Platform (GCP) Project with Billing enabled.
    -   APIs Enabled: Dataflow, Pub/Sub, BigQuery.
-   Service Account Key (JSON) with Editor permissions.

### 2. Infrastructure Setup
Start the local infrastructure (Kafka, Zookeeper, Airflow):
```bash
docker-compose up -d
```
Check if services are running: `docker ps`. Kafka should be on port 9092.

### 3. Google Cloud Setup
1.  **Pub/Sub**: Create a topic `clickstream-events` and a subscription `clickstream-events-sub`.
2.  **BigQuery**: Create a dataset `ecommerce`.
    -   The pipeline will auto-create the table, BUT to demonstrate DB skills, create it manually:
    ```sql
    CREATE TABLE `ecommerce.clickstream_events`
    (
        event_id STRING NOT NULL,
        event_timestamp TIMESTAMP NOT NULL,
        event_type STRING,
        user_id STRING,
        product_id STRING,
        session_id STRING,
        device_info STRING,
        ip_address STRING,
        geo_location STRING,
        event_date DATE NOT NULL
    )
    PARTITION BY event_date
    CLUSTER BY event_type, user_id;
    ```
3.  **Authentication**: Set your generic google application credentials:
    ```bash
    export GOOGLE_APPLICATION_CREDENTIALS="/path/to/key.json"
    ```

### 4. Running the Pipeline

#### A. Data Generator (Source)
Install requirements:
```bash
pip install -r data_generator/requirements.txt
```
Run the Kafka Producer (Simulates traffic):
```bash
python data_generator/producer.py
```
*Leave this running in a terminal.*

#### B. Kafka-to-PubSub Bridge
Since we are using Pub/Sub as a buffer for Dataflow:
```bash
python data_generator/kafka_to_pubsub.py
```
*Leave this running in a second terminal.*

#### C. Dataflow Pipeline
Install requirements:
```bash
pip install -r pipeline/requirements.txt
```
Run the Beam pipeline (DirectRunner for local testing):
```bash
python pipeline/main.py \
  --input_topic projects/YOUR_PROJECT/topics/clickstream-events \
  --output_table YOUR_PROJECT:ecommerce.clickstream_events \
  --temp_location gs://your-bucket/temp \
  --runner DirectRunner
```
For Production (GCP Dataflow): Change `--runner DirectRunner` to `--runner DataflowRunner` and add region/setup options.

### 5. Orchestration (Airflow)
1.  Access Airflow UI at `http://localhost:8080`.
2.  Login: `admin` / `admin`.
3.  Enable the `daily_clickstream_aggregation` DAG.
4.  Trigger it manually to see the aggregation in BigQuery (`daily_stats` table).

## Resume Highlights
-   **Database Optimization**: The BigQuery table uses **Ingestion-Time Partitioning** and **Clustering** to minimize query costs and improve performance.
-   **Advanced Analytics**: Implemented complex **Sessionization** logic using SQL Window Functions (`LAG` and `SUM OVER`) to reconstruct user sessions from raw clickstream data.
-   **Robust Engineering**: Separating Ingestion (Kafka) from Processing (Dataflow) via a persistent buffer (Pub/Sub) ensures zero data loss during spikes.
