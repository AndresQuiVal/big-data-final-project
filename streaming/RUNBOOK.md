# Final Project Part II — Streaming runbook

Food delivery pipeline: **producer.py (kafka-python) → Kafka topic `food-delivery-events` → Spark Structured Streaming (`consumer_spark.py`) → PostgreSQL**.

```
producer.py ──JSON, key=order_id──▶ Kafka (3 partitions) ──▶ Spark Structured Streaming ──foreachBatch / JDBC + upsert──▶ PostgreSQL
 (spark-notebook container)         kafka:9093                 4 streaming queries                                      postgres-delivery:5432
```

| File | Purpose |
|---|---|
| `producer.py` | Simulates the platform and publishes order events to Kafka |
| `consumer_spark.py` | Structured Streaming pipeline (4 queries) |
| `postgres_sink.py` | JDBC staging write + `INSERT … ON CONFLICT … DO UPDATE` merge |
| `spark_utils.py` | `SparkUtils` class from Lab 04 (session builder + schema helper) |
| `data/restaurants.csv` | Restaurant catalog shared by producer and consumer |
| `sql/schema.sql` | Tables, primary keys and constraints (runs on the first start of the container) |
| `sql/validation.sql` | Read-back queries (GROUP BY) used as evidence |
| `docker-compose.yml` | PostgreSQL 17 + Adminer on the `spark-cluster_default` network |
| `.env.example` | Template for the credentials (`.env` is ignored by git) |

The pipeline runs on the course infrastructure ([iteso-big-data/big_data_iteso](https://github.com/iteso-big-data/big_data_iteso):
`infra/spark-cluster` and `infra/kafka`). The `spark-notebook` container mounts the course repo's `spark/src`
at `/opt/spark/work-dir/src`, so this folder lives at `spark/src/streaming-project-andres`.

## 1. Start the infrastructure (once per session)

```bash
# from the root of the course repository
cd infra/spark-cluster && docker compose up -d && cd ../..   # spark-notebook + network
cd infra/kafka         && docker compose up -d && cd ../..   # zookeeper + kafka

cd spark/src/streaming-project-andres
cp .env.example .env        # then edit POSTGRES_PASSWORD
docker compose up -d        # postgres-delivery + adminer-delivery
```

Check that the schema exists:
```bash
docker exec -it postgres-delivery psql -U delivery_app -d food_delivery -c '\dt'
```

Install the Python dependencies in the Spark container (once per container):
```bash
docker exec -it spark-cluster-spark-notebook-1 pip install -r /opt/spark/work-dir/src/streaming-project-andres/requirements.txt
```

## 2. Run the pipeline (three terminals)

**Terminal 1 — consumer** (start it first: it reads from the latest offset)
```bash
docker exec -it spark-cluster-spark-notebook-1 bash
cd /opt/spark/work-dir/src/streaming-project-andres
python3 consumer_spark.py --fresh       # --fresh: delete checkpoints and empty the fact tables
```
Wait for `Started queries: orders, zone_metrics_1m, restaurant_metrics_5m, deliveries`.

**Terminal 2 — producer**
```bash
docker exec -it spark-cluster-spark-notebook-1 bash
cd /opt/spark/work-dir/src/streaming-project-andres
python3 producer.py --broker kafka:9093            # Ctrl+C to stop
# options: --orders-per-sec 2  --max-events 1000  --late-prob 0.03  --dup-prob 0.02  --seed 42
```
From Windows instead: `pip install -r requirements.txt` and `python producer.py --broker localhost:9092`.

**Terminal 3 — database in real time**
```bash
docker exec -it postgres-delivery psql -U delivery_app -d food_delivery
```
```sql
SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY 2 DESC \watch 5
```
Adminer UI: http://localhost:8080 → System *PostgreSQL*, Server `postgres-delivery`, user/password/database from `.env`.
Spark UI (Structured Streaming tab): http://localhost:4040.

Run all validation queries:
```bash
docker exec -i postgres-delivery psql -U delivery_app -d food_delivery < sql/validation.sql
```

## 3. Demo agenda (~20 min, no live coding)

1. **Architecture** (2 min): the diagram above; containers running (`docker ps`).
2. **Producer** (4 min): start it, explain one message (key, JSON fields), the partition/offset printed per message, the `<- LATE` and `<- DUPLICATE` lines.
3. **Consumer** (6 min): start it, show the per-batch lines `[query] batch N: X rows upserted`, the Spark UI Structured Streaming tab (input rate, batch duration, state rows), and explain each query: stateless orders upsert, tumbling window + watermark + dedup, sliding window + stream-static join, stream-stream join.
4. **Database** (6 min): `\watch` on orders by status changing live; `sql/validation.sql` (sales per zone, delivery time per zone, sales per cuisine, batch_log); Adminer view of `zone_metrics_1m`.
5. **Fault tolerance** (2 min, optional): stop the consumer with Ctrl+C, keep the producer running, restart **without** `--fresh` — it resumes from the checkpoint and the upserts keep the tables consistent.

## 4. Screenshots for the document

1. Producer terminal sending messages (partition/offset, a LATE and a DUPLICATE line).
2. Consumer terminal with the batch lines.
3. Spark UI → Structured Streaming → one query's statistics.
4. `psql` output of `sql/validation.sql` (at least the GROUP BY queries).
5. Adminer showing `orders` or `zone_metrics_1m` rows.
6. `\d orders` (schema with primary key and constraints).

## 5. Stop / reset

```bash
# Ctrl+C in the producer and consumer terminals
cd spark/src/streaming-project-andres && docker compose down        # keep the data
docker compose down -v                                              # also delete the database volume
cd ../../../infra/kafka && docker compose down
```
To delete the Kafka topic: `docker exec -it kafka-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9093 --delete --topic food-delivery-events`.
