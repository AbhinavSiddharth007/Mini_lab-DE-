# Kafka + Spark Streaming Mini Lab (Avro)

## Overview

###This mini lab demonstrates a simple **streaming data pipeline** using:

* Kafka for event streaming
* Spark Structured Streaming for processing
* Avro for data serialization
* Parquet for storage

A producer generates random user events and sends them to a Kafka topic.
Spark consumes these events, decodes the Avro messages, and writes them to Parquet files using the `foreachBatch()` method.

---

# Project Structure

```
mini-lab-avro-kafka/
│
├── producer/
│   └── send_hsutest_events_avro.py
│
├── consumer/
│   └── spark_kafka_foreachbatch_avro.py
│
├── schemas/
│   └── event_schema.py
│
├── data/                    # Output Parquet files (created automatically)
├── checkpoint_hsutest/      # Spark streaming checkpoints
│
├── requirements.txt
└── README.md
```

---

# Event Schema (Avro)

The producer and consumer share the same Avro schema.

```
{
  "type": "record",
  "name": "Event",
  "fields": [
    {"name": "user", "type": "string"},
    {"name": "event", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "ts", "type": "long"}
  ]
}
```

Fields:

| Field  | Type   | Description                              |
| ------ | ------ | ---------------------------------------- |
| user   | string | randomly generated user id               |
| event  | string | event type (click, view, purchase, etc.) |
| amount | double | simulated event value                    |
| ts     | long   | timestamp in milliseconds                |

---

# Requirements

Install the required dependencies:

```
pip install -r requirements.txt
```

Contents of `requirements.txt`:

```
pyspark
aiokafka
fastavro
```

---

# Running the Pipeline

## 1. Start Kafka

Make sure Kafka and Zookeeper are running.

Example:

```
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties
```

Create the topic if needed:

```
kafka-topics.sh --create \
--topic hsudemo \
--bootstrap-server localhost:9092 \
--partitions 3 \
--replication-factor 1
```

---

# 2. Run the Producer

The producer generates random events and sends them to Kafka.

```
python producer/send_hsutest_events_avro.py \
--bootstrap localhost:9092 \
--topic hsudemo \
--rps 20
```

Arguments:

| Argument  | Description            |
| --------- | ---------------------- |
| bootstrap | Kafka bootstrap server |
| topic     | Kafka topic name       |
| rps       | messages per second    |

---

# 3. Run the Spark Consumer

Start the Spark streaming job:

```
spark-submit consumer/spark_kafka_foreachbatch_avro.py
```

This job will:

1. Read messages from Kafka
2. Decode Avro payloads
3. Convert them into a Spark DataFrame
4. Process micro-batches using `foreachBatch`
5. Write results as Parquet files

---

# Output Data

Processed data is stored in:

```
data/
```

Example structure:

```
data/
 ├── batch_id=0/
 ├── batch_id=1/
 ├── batch_id=2/
```

Each micro-batch creates a new partition folder.

---

# Checkpointing

Spark checkpoints are stored in:

```
checkpoint_hsutest/
```

Checkpointing enables:

* fault tolerance
* recovery after failure
* exactly-once processing semantics

---

# Data Flow

```
Producer
   │
   │  (Avro serialized events)
   ▼
Kafka Topic
   │
   ▼
Spark Structured Streaming
   │
   │  foreachBatch()
   ▼
Parquet Storage
```

---

# Technologies Used

* Apache Kafka
* Apache Spark Structured Streaming
* Avro Serialization
* Python
* fastavro
* aiokafka

---

# Purpose of the Lab

The goal of this exercise is to understand:

* Kafka event streaming
* Structured Streaming in Spark
* Using `foreachBatch()` for micro-batch processing
* Avro serialization instead of JSON
* Writing streaming results to Parquet

---
