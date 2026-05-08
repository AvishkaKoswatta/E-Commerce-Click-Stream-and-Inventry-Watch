# E-commerce Clickstream Demo

This repository provides a small end-to-end demo for producing, streaming, consuming, and reporting user clickstream events backed by PostgreSQL. 

## Overview

- Producer: inserts user events into PostgreSQL in batches 
- Change Data Capture(cdc): Debezium posts changes from Postgres to Kafka using 
- Consumer: Spark Structured Streaming reads Kafka topic and writes aggregated metrics / alerts back to Postgres 
- Web UI / API: Flask app serves the simulator UI and accepts events 
- Airflow DAG: daily ETL computes user segments and writes a daily report file 

## Tech-Stack

- Python 
- PostgreSQL 
- Kafka & Zookeeper and Kafka Connect (for Debezium)
- Apache Spark with Kafka package (for spark-submit)
- Airflow 

---

# Features

- Simulates real-time e-commerce user activity
- Stores raw events in PostgreSQL
- Captures database changes using Debezium CDC
- Streams events through Apache Kafka
- Processes clickstream data with Spark Structured Streaming
- Generates aggregated metrics and flash sale alerts
- Runs scheduled ETL jobs using Apache Airflow
- Produces daily analytics reports and user segmentation

---

# System Architecture

```text
+----------------------+
|   User Simulator     |
|  (Flask + Producer)  |
+----------+-----------+
           |
           v
+----------------------+
|     PostgreSQL       |
|   Raw User Events    |
+----------+-----------+
           |
           v
+----------------------+
| Debezium CDC +       |
| Kafka Connect        |
+----------+-----------+
           |
           v
+----------------------+
|     Apache Kafka     |
|   Topic: user_events |
+----------+-----------+
           |
           v
+----------------------+
| Spark Structured     |
| Streaming Consumer   |
+----------+-----------+
           |
           v
+----------------------+
| PostgreSQL Metrics   |
| & Flash Sale Alerts  |
+----------+-----------+
           |
           v
+----------------------+
| Apache Airflow       |
| Daily ETL Pipeline   |
+----------+-----------+
           |
           v
+----------------------+
| Reports / Analytics  |
+----------------------+
```

---

# Project Workflow

## 1. User Event Simulation

The Flask application simulates user activities in an e-commerce environment.

Supported events:
- Product View
- Add to Cart
- Purchase

Each event contains:
- User ID
- Product ID
- Product Category
- Event Type
- Timestamp

These events are inserted into PostgreSQL in real time.

---

## 2. Change Data Capture (CDC)

Debezium monitors the PostgreSQL transaction logs and captures changes from the `user_events` table.

Captured changes are streamed into Kafka topics automatically using Kafka Connect.

---

## 3. Real-Time Event Streaming

Apache Kafka acts as the event streaming platform.

Example topic:

```text
user_events
```

Kafka enables scalable and fault-tolerant streaming between services.

---

## 4. Stream Processing with Spark

Spark Structured Streaming consumes events from Kafka and performs real-time analytics.

Processing includes:
- Event aggregation
- Conversion rate calculation
- Purchase trend analysis
- Flash sale detection
- Window-based analytics

Processed results are written back to PostgreSQL.

---

## 5. Metrics & Alerts

The streaming layer generates:
- Product category metrics
- Purchase statistics
- Real-time flash sale alerts
- User engagement summaries

Example metrics:
- Views per category
- Purchases per category
- Conversion rate


---

## 6. Batch ETL with Airflow

Apache Airflow schedules and manages daily ETL pipelines.

ETL tasks include:
- Extracting daily analytics
- User segmentation
- Generating reports
- Exporting analytics summaries

Reports are stored as daily generated files.


---

# Example Analytics

The system can generate insights such as:

- Most viewed product categories
- Purchase conversion rates
- User segmentation reports

---

# Example Use Cases

- Real-time clickstream analytics
- E-commerce recommendation systems
- Streaming ETL demonstrations
- CDC pipeline implementation
- Batch + stream processing architecture learning
- Data engineering portfolio projects

---

# Future Improvements

- Docker Compose orchestration
- Kubernetes deployment
- Grafana dashboards
- Elasticsearch integration
- Machine learning recommendation engine
- Real-time anomaly detection
- Data lake integration with S3/MinIO


