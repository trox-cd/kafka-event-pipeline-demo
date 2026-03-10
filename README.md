# Kafka Sales Pipeline

A fully containerized, event-driven data pipeline that ingests automotive vehicle sales events through a REST API, streams them through Apache Kafka, and persists records to PostgreSQL.

---

## Architecture

```
┌─────────────┐     POST /sales     ┌─────────────────┐
│   Client    │ ──────────────────► │   FastAPI (API) │
└─────────────┘                     └────────┬────────┘
                                             │ Kafka Producer
                                             ▼
                                    ┌─────────────────┐
                                    │  Kafka Broker   │
                                    │ (vehicle_sales) │
                                    └────────┬────────┘
                                             │ Kafka Consumer
                                             ▼
                                    ┌─────────────────┐
                                    │ Python Consumer │
                                    └────────┬────────┘
                                             │ INSERT
                                             ▼
                                    ┌─────────────────┐
                                    │   PostgreSQL    │
                                    │ (vehicle_sales) │
                                    └─────────────────┘
```

### Services

| Service    | Image / Build         | Port  | Role                                      |
|------------|-----------------------|-------|-------------------------------------------|
| zookeeper  | cp-zookeeper:7.5.0    | —     | Kafka coordination                        |
| kafka      | cp-kafka:7.5.0        | 9092  | Event streaming broker                    |
| postgres   | postgres:15           | 5432  | Persistent sales storage                  |
| api        | ./api (Python/FastAPI)| 8000  | HTTP ingestion endpoint + Kafka producer + stats API + dashboard |
| consumer   | ./consumer (Python)   | —     | Kafka consumer + DB writer                |

---

## How the Pipeline Works

1. A client sends a `POST /sales` request to the API with a sales event payload.
2. The API validates the payload using Pydantic and publishes a JSON message to the `vehicle_sales` Kafka topic.
3. The Kafka consumer receives the message from the topic.
4. The consumer validates the message fields and executes an idempotent `INSERT ... ON CONFLICT DO NOTHING` into PostgreSQL.
5. The sale record is now queryable in the `vehicle_sales` table.

---

## Project Structure

```
kafka-sales-pipeline/
├── api/
│   ├── app.py            # FastAPI application + Kafka producer
│   ├── Dockerfile
│   └── requirements.txt
│
├── consumer/
│   ├── consumer.py       # Kafka consumer + PostgreSQL writer
│   ├── Dockerfile
│   └── requirements.txt
│
├── db/
│   └── schema.sql        # PostgreSQL table definition
│
├── docker/
│   └── docker-compose.yml
│
├── scripts/
│   ├── create_topic.sh        # Manually create Kafka topic
│   ├── send_test_event.sh     # Send a single sample sale event
│   └── bulk_send_sales.py     # Send N randomly generated sales events
│
├── requirements.txt      # Combined deps for local development
└── README.md
```

---

## Running the Project

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/) installed
- Ports `8000`, `9092`, and `5432` available on your machine

### Start all services

```bash
cd docker
docker compose up --build
```

Wait for the services to become healthy. You will see log output from all five containers. The API and consumer will retry their Kafka/database connections until the broker is ready.

### Verify the API is running

```bash
curl http://localhost:8000/health
# {"status": "ok"}
```

---

## Sending a Sales Event

### Using curl

```bash
curl -X POST http://localhost:8000/sales \
  -H "Content-Type: application/json" \
  -d '{
    "sale_id": "a1b2c3d4-0000-0000-0000-000000000001",
    "dealership_id": 101,
    "vin": "1HGCM82633A123456",
    "sale_price": 28995.00,
    "sale_timestamp": "2026-03-09T14:00:00Z"
  }'
```

Expected response:

```json
{
  "status": "accepted",
  "sale_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "topic": "vehicle_sales"
}
```

### Using the helper script

```bash
chmod +x scripts/send_test_event.sh
./scripts/send_test_event.sh
```

### Sending bulk random events

```bash
# Send 10 events (default)
python scripts/bulk_send_sales.py

# Send 100 events with no delay
python scripts/bulk_send_sales.py --count 100 --delay 0

# Custom API URL
python scripts/bulk_send_sales.py --count 50 --url http://localhost:8000/sales
```

---

## Live Dashboard

Once the stack is running, open **http://localhost:8000/dashboard** in your browser.

The dashboard polls the API every 5 seconds and displays:

- Total revenue, total sales, and active dealership count
- A live bar chart of revenue per dealership
- A ranked breakdown table with revenue, sale count, average price, and last sale time

The underlying data endpoint is also available directly:

```bash
curl http://localhost:8000/stats/sales-by-dealer
```

---

## Confirming the Record in PostgreSQL

Connect to the running PostgreSQL container:

```bash
docker exec -it postgres psql -U sales_user -d salesdb
```

Query the table:

```sql
SELECT sale_id, dealership_id, vin, sale_price, sale_timestamp, created_at
FROM vehicle_sales
ORDER BY created_at DESC
LIMIT 10;
```

---

## Observability / Logs

All services log to stdout. View them with:

```bash
# All services
docker compose -f docker/docker-compose.yml logs -f

# API only
docker compose -f docker/docker-compose.yml logs -f api

# Consumer only
docker compose -f docker/docker-compose.yml logs -f consumer
```

### What to expect in consumer logs

```
Received message: topic=vehicle_sales partition=0 offset=0 sale_id=a1b2c3d4-...
Inserted sale into DB: sale_id=a1b2c3d4-... vin=1HGCM82633A123456 dealership_id=101 price=28995.00
```

---

## Database Schema

```sql
CREATE TABLE vehicle_sales (
    sale_id         VARCHAR(64)     PRIMARY KEY,
    dealership_id   INTEGER         NOT NULL,
    vin             CHAR(17)        NOT NULL,
    sale_price      NUMERIC(12, 2)  NOT NULL CHECK (sale_price > 0),
    sale_timestamp  TIMESTAMPTZ     NOT NULL,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);
```

---

## Resetting the Environment

```bash
# Stop and remove containers, networks, and volumes
cd docker
docker compose down -v
```

---

## Data Engineering Concepts Demonstrated

| Concept                    | Implementation                                   |
|----------------------------|--------------------------------------------------|
| Event-driven architecture  | API publishes to Kafka; consumer reacts to events |
| Kafka producer             | `kafka-python` KafkaProducer with `acks=all`     |
| Kafka consumer             | Consumer group with `earliest` offset reset      |
| Streaming ingestion        | Continuous message polling loop                  |
| Idempotent DB writes       | `INSERT ... ON CONFLICT (sale_id) DO NOTHING`    |
| Containerised infrastructure | Docker Compose with healthchecks and dependencies |
| Observability              | Structured logging across all services            |
| Fault tolerance            | Startup retries for Kafka and PostgreSQL          |
