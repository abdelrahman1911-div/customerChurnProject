# Spark Streaming & Churn Analytics

This component consumes processed customer events from Kafka topic
`customer_processed`, writes events idempotently to SQL Server, and refreshes
five-minute churn analytics windows in `dbo.ChurnAnalytics`.

## Prerequisites

- Python 3.10 or 3.11
- Java 17
- Apache Spark/PySpark 3.5.5 (the Kafka connector is loaded by Spark)
- SQL Server with database `CustomerChurnDB`
- Microsoft ODBC Driver 18 for SQL Server
- Existing tables `dbo.CustomerEvents` and `dbo.ChurnAnalytics`
- Kafka running and `customer_processed` receiving JSON events

## Install on Windows (PowerShell)

From the repository root:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r .\spark\requirements.txt
Copy-Item .\spark\.env.example .\spark\.env
```

Edit `spark\.env` to match your SQL Server connection. Do not commit `.env`.

Check Java:

```powershell
java -version
```

## Run

From the repository root:

```powershell
python .\spark\main.py
```

Spark downloads the Kafka connector package on first launch, so an internet
connection is needed for that first run. Keep the Kafka broker reachable at
the configured address.

## Event format

Each Kafka message value must be a JSON object containing these fields:

`EventUUID`, `CustomerID`, `EventType`, `EventTime`, `MonthlyCharges`,
`CallsCount`, `DataUsageGB`, `SupportCalls`, `ChurnStatus`, `ContractType`,
`Region`.

`EventTime` should be an ISO-8601 timestamp. `ChurnStatus` should be a JSON
boolean (`true`/`false`) or null.

## Processing notes

- Invalid messages missing `EventUUID`, `CustomerID`, or `EventTime` are
  filtered out.
- `EventUUID` is the idempotency key. Replayed Spark micro-batches will not
  insert duplicate event rows.
- Five-minute windows are aligned to the clock (for example 10:00–10:05).
- Analytics count distinct customers within each window. A customer's churn
  status is treated as churned if any event for that customer in the window
  has `ChurnStatus = 1`.
- `ChurnRate` is stored as a percentage from 0 to 100.
- Analytics are recalculated from `CustomerEvents` after each non-empty
  micro-batch, which correctly incorporates late-arriving events. This is
  intentionally simple for a course/demo workload; for large production
  volumes, recalculate only affected windows or use a staging/aggregation
  design.

## Troubleshooting

- Kafka connection error: confirm the broker is running and
  `KAFKA_BOOTSTRAP_SERVERS` is correct.
- No events: confirm the NiFi flow publishes to `customer_processed`.
  `startingOffsets=latest` reads new messages arriving after Spark starts.
- SQL login error: verify `SQL_SERVER`, authentication mode, TCP/IP, port,
  and ODBC Driver 18 installation.
- Table/column error: compare the database schema with the project SQL script.
