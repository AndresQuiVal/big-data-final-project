"""
Food Delivery Streaming Consumer (PySpark Structured Streaming)
===============================================================
Big Data Engineering | ITESO - Final Project Part II

Reads the order events published by producer.py from Kafka and keeps these PostgreSQL
tables up to date (schema in sql/schema.sql):

  restaurants            catalog, loaded once at start-up            (batch JDBC upsert)
  orders                 latest state of every order                 (stateless + idempotent upsert)
  zone_metrics_1m        1-minute tumbling windows per zone          (watermark + dedup + window)
  restaurant_metrics_5m  5-minute windows sliding every minute,
                         enriched with the restaurant catalog        (stream-static join + window)
  deliveries             delivery time of every delivered order      (stream-stream join)

Each query writes with foreachBatch: the micro-batch goes to a staging table through the
Spark JDBC data source and is merged with INSERT ... ON CONFLICT ... DO UPDATE, so a batch
replayed after a failure leaves the tables in the same state.

Usage (inside the spark-notebook container):
  cd /opt/spark/work-dir/src/streaming-project-andres
  python3 consumer_spark.py --fresh

PostgreSQL credentials are read from the environment or from the .env file next to this script.
"""
import argparse
import os
import shutil
import time
from pathlib import Path

import findspark
findspark.init()    # adds $SPARK_HOME/python to sys.path before importing pyspark

import pyspark.sql.functions as F

from postgres_sink import PostgresSink, load_env_file
from spark_utils import SparkUtils

PROJECT_DIR = Path(__file__).resolve().parent
RESTAURANTS_CSV = PROJECT_DIR / "data" / "restaurants.csv"

SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3",
    "org.postgresql:postgresql:42.7.13",
])

EVENT_COLUMNS = [
    ("event_id", "string"),
    ("event_type", "string"),
    ("event_time", "timestamp"),
    ("order_id", "string"),
    ("customer_id", "string"),
    ("restaurant_id", "string"),
    ("courier_id", "string"),
    ("zone", "string"),
    ("items", "array_string"),
    ("items_count", "int"),
    ("order_total", "double"),
    ("delivery_fee", "double"),
    ("tip", "double"),
    ("payment_method", "string"),
    ("distance_km", "double"),
    ("dropoff_lat", "double"),
    ("dropoff_lon", "double"),
    ("cancel_reason", "string"),
]

RESTAURANT_COLUMNS = [
    ("restaurant_id", "string"),
    ("restaurant_name", "string"),
    ("cuisine", "string"),
    ("zone", "string"),
    ("lat", "double"),
    ("lon", "double"),
    ("avg_prep_min", "int"),
]

EVENT_TYPES = ["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_PICKED_UP", "ORDER_DELIVERED", "ORDER_CANCELLED"]

FACT_TABLES = ["orders", "zone_metrics_1m", "restaurant_metrics_5m", "deliveries", "batch_log"]

# How the orders upsert combines a new micro-batch with the row already stored (t):
# timestamps keep their first value, and the status only moves forward in event time,
# so late or duplicated events cannot overwrite newer information.
ORDER_MERGE = {
    "courier_id": "COALESCE(EXCLUDED.courier_id, t.courier_id)",
    "status": "CASE WHEN EXCLUDED.last_event_time >= t.last_event_time THEN EXCLUDED.status ELSE t.status END",
    "placed_at": "COALESCE(t.placed_at, EXCLUDED.placed_at)",
    "accepted_at": "COALESCE(t.accepted_at, EXCLUDED.accepted_at)",
    "picked_up_at": "COALESCE(t.picked_up_at, EXCLUDED.picked_up_at)",
    "delivered_at": "COALESCE(t.delivered_at, EXCLUDED.delivered_at)",
    "cancelled_at": "COALESCE(t.cancelled_at, EXCLUDED.cancelled_at)",
    "cancel_reason": "COALESCE(t.cancel_reason, EXCLUDED.cancel_reason)",
    "last_event_time": "GREATEST(t.last_event_time, EXCLUDED.last_event_time)",
}



def is_event(event_type):
    return F.col("event_type") == event_type


# ─────────────────────────────────────────────
# Source
# ─────────────────────────────────────────────
def read_kafka(spark, args):
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets)
            .option("failOnDataLoss", "false")
            .load())


def parse_events(kafka_df, restaurant_ids):
    """Kafka records -> typed events. Drops malformed records and unknown restaurants."""
    schema = SparkUtils.generate_schema(EVENT_COLUMNS)
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), schema).alias("event"))
            .select("event.*")
            .filter(F.col("event_id").isNotNull()
                    & F.col("order_id").isNotNull()
                    & F.col("event_time").isNotNull()
                    & F.col("event_type").isin(EVENT_TYPES)
                    & (F.col("order_total") >= 0)
                    & (F.col("distance_km") > 0))
            .withColumn("status", F.regexp_replace("event_type", "^ORDER_", ""))
            # stream-static left semi join: keep only restaurants that exist in the catalog
            .join(F.broadcast(restaurant_ids), "restaurant_id", "left_semi"))


# ─────────────────────────────────────────────
# Transformations
# ─────────────────────────────────────────────
def latest_order_state(batch_df):
    """Collapse the events of one micro-batch into one row per order (input of the orders upsert)."""
    def first_time(event_type):
        return F.min(F.when(is_event(event_type), F.col("event_time")))

    return (batch_df
            .groupBy("order_id")
            .agg(F.first("customer_id", ignorenulls=True).alias("customer_id"),
                 F.first("restaurant_id", ignorenulls=True).alias("restaurant_id"),
                 F.max("courier_id").alias("courier_id"),
                 F.first("zone", ignorenulls=True).alias("zone"),
                 F.max_by("status", "event_time").alias("status"),
                 F.first("items_count", ignorenulls=True).alias("items_count"),
                 F.first("order_total", ignorenulls=True).alias("order_total"),
                 F.first("delivery_fee", ignorenulls=True).alias("delivery_fee"),
                 F.max("tip").alias("tip"),
                 F.first("payment_method", ignorenulls=True).alias("payment_method"),
                 F.first("distance_km", ignorenulls=True).alias("distance_km"),
                 first_time("ORDER_PLACED").alias("placed_at"),
                 first_time("ORDER_ACCEPTED").alias("accepted_at"),
                 first_time("ORDER_PICKED_UP").alias("picked_up_at"),
                 first_time("ORDER_DELIVERED").alias("delivered_at"),
                 first_time("ORDER_CANCELLED").alias("cancelled_at"),
                 F.max("cancel_reason").alias("cancel_reason"),
                 F.max("event_time").alias("last_event_time")))


def zone_metrics(events):
    """Orders, sales and cancellations per zone in 1-minute tumbling windows."""
    is_placed, is_delivered, is_cancelled = (is_event(t) for t in ("ORDER_PLACED", "ORDER_DELIVERED", "ORDER_CANCELLED"))
    return (events
            .groupBy(F.window("event_time", "1 minute"), "zone")
            .agg(F.count(F.when(is_placed, True)).alias("orders_placed"),
                 F.count(F.when(is_delivered, True)).alias("orders_delivered"),
                 F.count(F.when(is_cancelled, True)).alias("orders_cancelled"),
                 F.coalesce(F.round(F.sum(F.when(is_placed, F.col("order_total"))), 2), F.lit(0.0)).alias("gross_sales"),
                 F.round(F.avg(F.when(is_placed, F.col("order_total"))), 2).alias("avg_ticket"),
                 F.coalesce(F.round(F.sum(F.when(is_delivered, F.col("tip"))), 2), F.lit(0.0)).alias("tips"),
                 F.round(F.avg(F.when(is_placed, F.col("distance_km"))), 2).alias("avg_distance_km"),
                 F.count("*").alias("events"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "zone", "orders_placed", "orders_delivered", "orders_cancelled",
                    "gross_sales", "avg_ticket", "tips", "avg_distance_km", "events"))


def restaurant_metrics(events, restaurants):
    """Sales per restaurant in 5-minute windows sliding every minute, enriched with the catalog."""
    is_placed, is_cancelled = is_event("ORDER_PLACED"), is_event("ORDER_CANCELLED")
    catalog = F.broadcast(restaurants.select("restaurant_id", "restaurant_name", "cuisine"))
    return (events
            .join(catalog, "restaurant_id")    # stream-static join
            .groupBy(F.window("event_time", "5 minutes", "1 minute"), "restaurant_id", "restaurant_name", "cuisine")
            .agg(F.count(F.when(is_placed, True)).alias("orders_placed"),
                 F.count(F.when(is_cancelled, True)).alias("orders_cancelled"),
                 F.coalesce(F.round(F.sum(F.when(is_placed, F.col("order_total"))), 2), F.lit(0.0)).alias("gross_sales"),
                 F.round(F.avg(F.when(is_placed, F.col("order_total"))), 2).alias("avg_ticket"),
                 F.round(F.avg(F.when(is_placed, F.col("items_count"))), 2).alias("avg_items"),
                 F.approx_count_distinct(F.when(is_placed, F.col("customer_id"))).alias("unique_customers"),
                 F.count("*").alias("events"))
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "restaurant_id", "restaurant_name", "cuisine", "orders_placed", "orders_cancelled",
                    "gross_sales", "avg_ticket", "avg_items", "unique_customers", "events"))


def deliveries(events):
    """Stream-stream join of ORDER_PLACED with ORDER_DELIVERED -> delivery time per order.

    The time-range condition plus the watermark on both sides let Spark drop the join
    state of orders that can no longer be matched.
    """
    placed = (events.filter(is_event("ORDER_PLACED"))
              .select("order_id", "restaurant_id", "zone", "distance_km", "order_total",
                      F.col("event_time").alias("placed_at")))
    delivered = (events.filter(is_event("ORDER_DELIVERED"))
                 .select(F.col("order_id").alias("delivered_order_id"), "courier_id", "tip",
                         F.col("event_time").alias("delivered_at")))
    return (placed
            .join(delivered, F.expr("""
                delivered_order_id = order_id AND
                delivered_at BETWEEN placed_at AND placed_at + INTERVAL 10 MINUTES"""))
            .select("order_id", "restaurant_id", "courier_id", "zone", "placed_at", "delivered_at",
                    F.round((F.unix_millis("delivered_at") - F.unix_millis("placed_at")) / 1000, 1)
                     .alias("delivery_seconds"),
                    "distance_km", "order_total", "tip"))


# ─────────────────────────────────────────────
# Sink
# ─────────────────────────────────────────────
def batch_writer(sink, query_name, table, keys, prepare=None, overrides=None):
    """foreachBatch function that upserts every micro-batch into `table`."""
    def write_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            if batch_df.isEmpty():
                return
            out = prepare(batch_df) if prepare else batch_df
            rows = sink.upsert(out, table, keys, overrides, query_name=query_name, batch_id=batch_id)
            print(f"[{query_name:<21}] batch {batch_id:>4}: {rows:>4} rows upserted into {table}")
        finally:
            batch_df.unpersist()
    return write_batch


def start_query(df, query_name, output_mode, writer, args):
    return (df.writeStream
            .queryName(query_name)
            .outputMode(output_mode)
            .foreachBatch(writer)
            .option("checkpointLocation", f"{args.checkpoint_dir}/{query_name}")
            .trigger(processingTime=args.trigger)
            .start())


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Food delivery streaming consumer: Kafka -> Spark -> PostgreSQL")
    parser.add_argument("--broker", default="kafka:9093", help="Kafka bootstrap server (default: kafka:9093).")
    parser.add_argument("--topic", default="food-delivery-events", help="Kafka topic (default: food-delivery-events).")
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                        help="Where to start when there is no checkpoint (default: latest).")
    parser.add_argument("--max-offsets", type=int, default=5000, help="maxOffsetsPerTrigger (default: 5000).")
    parser.add_argument("--trigger", default="10 seconds", help="Micro-batch interval (default: '10 seconds').")
    parser.add_argument("--watermark", default="2 minutes",
                        help="Allowed lateness of the event time (default: '2 minutes').")
    parser.add_argument("--checkpoint-dir", default="/opt/spark/work-dir/checkpoints/food_delivery",
                        help="Checkpoint root, one folder per query.")
    parser.add_argument("--fresh", action="store_true",
                        help="Delete the checkpoints and empty the fact tables before starting.")
    return parser


def main():
    args = build_parser().parse_args()
    load_env_file(PROJECT_DIR / ".env")
    sink = PostgresSink.from_env()

    # No [Stage ...] progress bars: they would mix with the per-batch lines in the console
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--conf spark.ui.showConsoleProgress=false pyspark-shell")
    su = SparkUtils("food-delivery-streaming", master_url="local[*]", spark_packages=SPARK_PACKAGES)
    spark = su.spark
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    if args.fresh:
        shutil.rmtree(args.checkpoint_dir, ignore_errors=True)
        sink.execute(f"TRUNCATE {', '.join(FACT_TABLES)}")
        print(f"Fresh start: checkpoints deleted and {', '.join(FACT_TABLES)} emptied")

    # Static catalog: dimension table in PostgreSQL + side of the stream-static joins
    restaurants = (spark.read
                   .option("header", True)
                   .schema(SparkUtils.generate_schema(RESTAURANT_COLUMNS))
                   .csv(str(RESTAURANTS_CSV))
                   .cache())
    rows = sink.upsert(restaurants, "restaurants", ["restaurant_id"])
    print(f"Restaurant catalog: {rows} rows upserted into restaurants")

    events = parse_events(read_kafka(spark, args), restaurants.select("restaurant_id"))

    # Stateful queries: event-time watermark + de-duplication of producer retries
    windowed = (events
                .withWatermark("event_time", args.watermark)
                .dropDuplicatesWithinWatermark(["event_id"]))

    queries = [
        # Stateless: every event (late or duplicated too) updates the order; the upsert is idempotent
        start_query(events, "orders", "append",
                    batch_writer(sink, "orders", "orders", ["order_id"],
                                 prepare=latest_order_state, overrides=ORDER_MERGE), args),
        start_query(zone_metrics(windowed), "zone_metrics_1m", "update",
                    batch_writer(sink, "zone_metrics_1m", "zone_metrics_1m", ["window_start", "zone"]), args),
        start_query(restaurant_metrics(windowed, restaurants), "restaurant_metrics_5m", "update",
                    batch_writer(sink, "restaurant_metrics_5m", "restaurant_metrics_5m",
                                 ["window_start", "restaurant_id"]), args),
        start_query(deliveries(windowed), "deliveries", "append",
                    batch_writer(sink, "deliveries", "deliveries", ["order_id"]), args),
    ]

    print(f"Reading '{args.topic}' from {args.broker} | trigger {args.trigger} | watermark {args.watermark}")
    print(f"PostgreSQL: {sink.jdbc_url} (user {sink.user})")
    print(f"Started queries: {', '.join(q.name for q in queries)}  (Ctrl+C to stop, Spark UI on :4040)")

    # Poll instead of blocking in awaitAnyTermination(): Ctrl+C then lands in Python and
    # not in the middle of a Py4J call, so the queries can still be stopped cleanly.
    interrupted = False
    try:
        while all(query.isActive for query in queries):
            time.sleep(1)
    except KeyboardInterrupt:
        interrupted = True
        print("\nStopping queries...")
    for query in queries:
        if query.isActive:
            query.stop()
        elif not interrupted and query.exception() is not None:
            print(f"Query '{query.name}' failed: {query.exception()}")
    spark.stop()
    print("Consumer stopped. Run again without --fresh to resume from the checkpoints.")


if __name__ == "__main__":
    main()
