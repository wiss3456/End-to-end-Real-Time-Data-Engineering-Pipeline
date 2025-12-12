# Real-Time Data Engineering Pipeline
## Airflow → Kafka → Spark Streaming → Cassandra

### (Fully Dockerized | End-to-End Streaming Project)

## 📌 Introduction

This project implements a complete real-time data engineering pipeline using:

- **Apache Airflow** for orchestration
- **Apache Kafka** for event streaming
- **Apache Spark Structured Streaming** for distributed processing
- **Cassandra** as a scalable NoSQL database
- A unified **Docker Compose** architecture for easy deployment

The objective is to build a modern, reliable, and fully automated data pipeline capable of ingesting, streaming, transforming, and storing real-time data.

## 🏗️ Architecture Overview

*(Add architecture diagram here)*

## ✨ Key Features

- Full end-to-end real-time pipeline
- Docker Compose architecture with all services integrated
- Airflow DAG generating and publishing streaming data
- Kafka topic consuming structured events
- Spark Streaming job processing records in real time
- Cassandra table storing the processed output
- Schema Registry for message schema management
- Control Center for monitoring Kafka streams
- Logs, debugging, and dependency management included
- Realistic system architecture suitable for production learning

## ⚙️ 1. Local Environment Setup

### Create a virtual environment

python -m venv venv
Activate it
bash
Copier le code
# Windows
.\venv\Scripts\activate

## 🐳 2. Start Full Docker Architecture
Run all services:

docker compose up -d

Check status:

docker compose ps

Expected running services include Airflow, Kafka, Zookeeper, Spark master/worker, Cassandra, Schema Registry, and Control Center.

## 🪶 3. Airflow Configuration
Initialize Airflow database:


docker compose exec webserver airflow db init

Access Airflow UI:

➡ http://localhost:8080

DAG: user_automation

This DAG:

Fetches random users from randomuser.me

Formats the data (name, email, address, etc.)

Streams the data to Kafka for 1 minute


## 🧪 4. DAG Testing
List available DAGs:


docker compose exec webserver airflow dags list
Trigger the DAG:


docker compose exec webserver airflow dags trigger user_automation
View logs:

Airflow UI → DAG → Task → “View Log”

## 🔥 5. Kafka → Spark → Cassandra Pipeline
### 5.1 Copy Kafka & Cassandra JAR files into Spark

docker cp data_eng/kafka-clients-3.4.1.jar spark-master:/opt/spark/jars/
docker cp data_eng/kafka-clients-3.4.1.jar spark-worker:/opt/spark/jars/
### 5.2 Restart Spark services

docker restart spark-master spark-worker
### 5.3 Run Spark Streaming Job

docker exec -it spark-master bash -c "
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.2.jar,\
/opt/spark/jars/kafka-clients-3.4.0.jar,\
/opt/spark/jars/spark-cassandra-connector_2.12-3.4.1.jar,\
/opt/spark/jars/java-driver-core-4.15.0.jar,\
/opt/spark/jars/commons-pool2-2.11.1.jar \
  /opt/spark/work-dir/spark_stream.py
"
Spark starts reading the Kafka topic:

➡ users_created

It then cleans, transforms, and writes data into Cassandra.

## 🗃️ 6. Verify Cassandra Insertions
Connect to Cassandra:


docker exec -it cassandra cqlsh -u cassandra -p cassandra
Query the results:
SELECT * FROM spark_streams.created_users;

## 🧭 7. Best Practices Applied
Unified Docker network for inter-service communication

Correct handling of Airflow volumes and dependencies

Resolution of port conflicts (Airflow, Schema Registry, Kafka)

Integration of required Spark JARs for Kafka and Cassandra

Stream-limiting mechanism to avoid infinite DAG execution

Log inspection for Airflow, Kafka, and Spark services

Validation of topic creation and message flow using Control Center

## 🎓 Skills Demonstrated
This project demonstrates professional-level capabilities in:

Data pipeline orchestration using Airflow

Real-time event streaming with Kafka

Distributed processing with Spark Structured Streaming

NoSQL storage with Cassandra

Containerized deployments using Docker Compose

Troubleshooting multi-service data architectures

It represents a complete and realistic end-to-end streaming system, suitable for production environments and portfolio projects.

## 👤 Author
Wissal Mahboub


