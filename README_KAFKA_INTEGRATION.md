# Kafka integration (project contribution)

The Kafka component provides the event-streaming entry point for the Customer
Churn pipeline.

## Pipeline

`Event source / Task 1 -> Kafka: customer_raw -> NiFi -> Kafka: customer_processed -> Spark Streaming -> SQL Server -> Power BI`

## What is included

- `docker-compose.yml`: local single-broker Kafka in KRaft mode.
- `kafka/producer.py`: validates and publishes JSON Lines events to `customer_raw`.
- `kafka/consumer.py`: reads and displays JSON events from a topic.
- `kafka/sample_events.jsonl`: sample messages matching the SQL event columns.
- `kafka/requirements.txt`: Python Kafka client dependency.
- `kafka/README.md`: setup and run instructions.

The producer publishes to Kafka; it does not insert directly into SQL Server.
The SQL schema's `EventID` and `ProcessedAt` are database-generated fields.
