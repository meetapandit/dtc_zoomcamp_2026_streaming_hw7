# DTC Zoomcamp 2026 - Streaming Homework 7

## Answers

1. Redpanda version
    - v25.3.9

2. Sending data to Redpanda
    - 544.48 sec

3. How many trips have trip_distance > 5?
    - 8506

4. Which PULocationID had the most trips in a single 5-minute window?
    - 74

5. How many trips were in the longest session?
    - 31

6. Which hour had the highest total tip amount?
    - 2025-10-16 18:00:00

---

## Setup & Running Instructions

### Prerequisites
- Docker and Docker Compose

### Start services

```bash
docker compose up -d
```

This starts:
- **Redpanda** (Kafka-compatible broker) on port 19092
- **Redpanda Console** on port 8080
- **Flink JobManager** on port 8081
- **Flink TaskManager**
- **PostgreSQL** on port 5432

### Produce data to Redpanda

```bash
docker compose exec jobmanager python /opt/src/producers/producer.py
```

### Question 1 — Redpanda version

```bash
docker exec -it <redpanda_container> rpk version
```

### Question 2 — Time to send data

Observed from producer output logs.

### Question 3 — Trips with trip_distance > 5

Run the consumer that filters and counts:

```bash
docker compose exec jobmanager python /opt/src/consumers/consumer.py
```

Query PostgreSQL:

```sql
SELECT COUNT(*) FROM processed_events WHERE trip_distance > 5;
```

### Question 4 — PULocationID with most trips in a 5-minute tumbling window

Submit the aggregation Flink job:

```bash
docker compose exec jobmanager flink run \
    --python /opt/src/job/aggregation_job.py
```

Query PostgreSQL:

```sql
SELECT PULocationID, num_trips
FROM processed_events_aggregated
ORDER BY num_trips DESC
LIMIT 1;
```

### Question 5 — Trips in the longest session window

Submit the session window Flink job:

```bash
docker compose exec jobmanager flink run \
    --python /opt/src/job/session_window_agg_job.py
```

Query PostgreSQL:

```sql
SELECT PULocationID, num_trips, window_start, window_end
FROM session_events_aggregated
ORDER BY num_trips DESC
LIMIT 1;
```

### Question 6 — Hour with highest total tip amount

Submit the hourly tip aggregation Flink job:

```bash
docker compose exec jobmanager flink run \
    --python /opt/src/job/agg_tipamount_job.py
```

Query PostgreSQL:

```sql
SELECT window_start, total_tip
FROM tip_amount_events_aggregated
ORDER BY total_tip DESC
LIMIT 1;
```

### Stop services

```bash
docker compose down
```
