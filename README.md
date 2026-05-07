# E-commerce Clickstream Demo

This repository provides a small end-to-end demo for producing, streaming, consuming, and reporting user clickstream events backed by PostgreSQL. 

## Overview

- Producer: inserts user events into PostgreSQL in batches 
- Change Data Capture(cdc): Debezium posts changes from Postgres to Kafka using 
- Consumer: Spark Structured Streaming reads Kafka topic and writes aggregated metrics / alerts back to Postgres 
- Web UI / API: Flask app serves the simulator UI and accepts events 
- Airflow DAG: daily ETL computes user segments and writes a daily report file 

## Architecture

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

## Tech-Stack

- Python 
- PostgreSQL 
- Kafka & Zookeeper and Kafka Connect (for Debezium)
- Apache Spark with Kafka package (for spark-submit)
- Airflow 






