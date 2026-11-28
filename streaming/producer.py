"""
Food Delivery Event Producer
============================
Big Data Engineering | ITESO - Final Project Part II

Simulates a food-delivery platform in the Guadalajara metro area and publishes every
change in the life cycle of an order as a JSON message to a Kafka topic:

    ORDER_PLACED -> ORDER_ACCEPTED -> ORDER_PICKED_UP -> ORDER_DELIVERED
         |                |
         +----------------+--> ORDER_CANCELLED  (rejected by the restaurant or
                                                 cancelled by the customer)

Message key   : order_id (UTF-8), so all the events of an order go to the same
                partition and keep their order.
Message value : one flat JSON object per event (UTF-8). Every event carries the full
                order snapshot (customer, restaurant, items, amounts, drop-off).

The simulation clock runs --speedup times faster than real time (default 60: one real
second is one simulated minute), so an order takes ~20-60 s instead of 20-60 min.
A small share of the events is sent late (--late-prob) or twice (--dup-prob), as
happens with courier apps that lose signal or with producers that retry; the
consumer handles them with watermarks, de-duplication and idempotent upserts.

Usage:
  # inside the spark-notebook container
  python3 producer.py --broker kafka:9093
  # from the host
  python producer.py --broker localhost:9092 --orders-per-sec 2 --max-events 500

Dependencies:
  pip install "kafka-python>=3.0"
"""

import argparse
import csv
import heapq
import itertools
import json
import math
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from kafka.serializer import DefaultSerializer, Serializer

# ─────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────
RESTAURANTS_CSV = Path(__file__).resolve().parent / "data" / "restaurants.csv"

# Delivery zones: (latitude, longitude, share of the customers living there)
ZONES = {
    "Providencia":    (20.6930, -103.3830, 0.18),
    "Zapopan Centro": (20.7210, -103.3910, 0.15),
    "Andares":        (20.7100, -103.4120, 0.12),
    "Chapalita":      (20.6680, -103.3990, 0.12),
    "Americana":      (20.6720, -103.3700, 0.12),
    "Santa Tere":     (20.6840, -103.3680, 0.11),
    "Centro":         (20.6767, -103.3475, 0.10),
    "Tlaquepaque":    (20.6400, -103.3120, 0.10),
}

# Dishes per cuisine: (name, price in MXN)
MENU = {
    "Mexicana":     [("Tacos al pastor (orden)", 85), ("Gringa", 65), ("Quesadilla de chicharrón", 55),
                     ("Pozole rojo", 120), ("Agua de horchata", 35)],
    "Tapatía":      [("Torta ahogada", 80), ("Tacos dorados (orden)", 70), ("Jericalla", 35), ("Tejuino", 40)],
    "Japonesa":     [("Rollo California", 145), ("Ramen tonkotsu", 185), ("Gyozas", 95), ("Edamame", 70),
                     ("Té verde", 45)],
    "Italiana":     [("Pizza pepperoni", 199), ("Pizza margarita", 179), ("Lasaña", 165), ("Alitas BBQ", 139),
                     ("Refresco", 35)],
    "Hamburguesas": [("Hamburguesa clásica", 149), ("Hamburguesa doble", 189), ("Papas gajo", 65),
                     ("Malteada", 79)],
    "Saludable":    [("Bowl de pollo", 159), ("Ensalada César", 135), ("Wrap de pavo", 119),
                     ("Smoothie verde", 75)],
    "Mariscos":     [("Aguachile", 195), ("Ceviche de pescado", 165), ("Tostada de atún", 95),
                     ("Cóctel de camarón", 175)],
    "Cafetería":    [("Chilaquiles", 125), ("Latte", 62), ("Concha", 28), ("Sándwich de pavo", 98)],
    "Birria":       [("Birria de res", 145), ("Tacos de birria (orden)", 110), ("Consomé", 45),
                     ("Quesabirria", 60)],
}

PAYMENT_METHODS = ["CARD", "WALLET", "CASH"]
PAYMENT_WEIGHTS = [0.60, 0.25, 0.15]

N_CUSTOMERS = 600
N_COURIERS = 45
REJECT_PROB = 0.03            # the restaurant rejects the order
CUSTOMER_CANCEL_PROB = 0.04   # the customer cancels before the pick-up

# Fields of the order snapshot that travel in every event
ORDER_FIELDS = [
    "order_id", "customer_id", "restaurant_id", "courier_id", "zone", "items", "items_count",
    "order_total", "delivery_fee", "tip", "payment_method", "distance_km", "dropoff_lat", "dropoff_lon",
]


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────
def load_restaurants(path):
    """Read the restaurant catalog shared with the consumer."""
    with open(path, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        row["lat"], row["lon"] = float(row["lat"]), float(row["lon"])
        row["avg_prep_min"] = int(row["avg_prep_min"])
    return rows


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance between two coordinates, in km."""
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


def utc_now_iso():
    """Current UTC time as ISO-8601 with milliseconds, e.g. 2026-11-27T18:42:10.123Z."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# ─────────────────────────────────────────────
# Simulator
# ─────────────────────────────────────────────
class DeliverySimulator:
    """Keeps the open orders and decides when each one moves to its next state."""

    def __init__(self, restaurants, speedup, rng):
        self.restaurants = restaurants
        self.speedup = speedup
        self.rng = rng

        zone_names = list(ZONES)
        zone_shares = [ZONES[z][2] for z in zone_names]
        self.customers = [
            (f"CUS-{i:04d}", rng.choices(zone_names, weights=zone_shares)[0]) for i in range(1, N_CUSTOMERS + 1)
        ]
        self.couriers = [f"COU-{i:03d}" for i in range(1, N_COURIERS + 1)]
        self.free_couriers = list(self.couriers)

        # Customers mostly order from nearby restaurants: weight = 1 / (1 + km)^2
        self.restaurant_weights = {
            zone: [1 / (1 + haversine_km(lat, lon, r["lat"], r["lon"])) ** 2 for r in restaurants]
            for zone, (lat, lon, _) in ZONES.items()
        }

        self.orders = {}       # order_id -> order snapshot
        self.agenda = []       # heap of (due_ts, seq, order_id, next_step)
        self.seq = itertools.count()

    def _real_seconds(self, sim_minutes):
        return sim_minutes * 60 / self.speedup

    def _schedule(self, now, sim_minutes, order_id, step):
        heapq.heappush(self.agenda, (now + self._real_seconds(sim_minutes), next(self.seq), order_id, step))

    def _event(self, order, event_type, cancel_reason=None):
        event = {"event_id": str(uuid.uuid4()), "event_type": event_type, "event_time": utc_now_iso()}
        event.update({field: order[field] for field in ORDER_FIELDS})
        event["cancel_reason"] = cancel_reason
        return event

    def _release_courier(self, order):
        courier = order["courier_id"]
        if courier and courier not in self.free_couriers:
            self.free_couriers.append(courier)

    def new_order(self, now):
        """Create an order and return its ORDER_PLACED event."""
        rng = self.rng
        customer_id, zone = rng.choice(self.customers)
        zone_lat, zone_lon, _ = ZONES[zone]
        dropoff_lat = round(zone_lat + rng.uniform(-0.008, 0.008), 5)
        dropoff_lon = round(zone_lon + rng.uniform(-0.008, 0.008), 5)
        restaurant = rng.choices(self.restaurants, weights=self.restaurant_weights[zone])[0]

        items, total, count = [], 0, 0
        for name, price in rng.sample(MENU[restaurant["cuisine"]], k=rng.randint(1, 3)):
            qty = rng.choices([1, 2, 3], weights=[0.70, 0.22, 0.08])[0]
            items.append(f"{qty}x {name}")
            total += qty * price
            count += qty

        # Road distance ~ 1.3 x straight-line distance
        distance = max(0.5, round(haversine_km(restaurant["lat"], restaurant["lon"], dropoff_lat, dropoff_lon) * 1.3, 2))
        tip = 0.0 if rng.random() < 0.4 else round(total * rng.choice([0.10, 0.12, 0.15]), 2)

        order = {
            "order_id": f"ORD-{uuid.uuid4().hex[:10].upper()}",
            "customer_id": customer_id,
            "restaurant_id": restaurant["restaurant_id"],
            "courier_id": None,
            "zone": zone,
            "items": items,
            "items_count": count,
            "order_total": float(total),
            "delivery_fee": round(min(25 + 6 * distance, 89), 2),
            "tip": tip,
            "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0],
            "distance_km": distance,
            "dropoff_lat": dropoff_lat,
            "dropoff_lon": dropoff_lon,
            "prep_min": restaurant["avg_prep_min"],   # internal, not sent
        }
        self.orders[order["order_id"]] = order
        self._schedule(now, rng.uniform(1, 4), order["order_id"], "ACCEPT")
        return self._event(order, "ORDER_PLACED")

    def due_events(self, now):
        """Advance every order whose next step is due and return the resulting events."""
        events = []
        while self.agenda and self.agenda[0][0] <= now:
            _, _, order_id, step = heapq.heappop(self.agenda)
            events.append(self._advance(now, self.orders[order_id], step))
        return events

    def _advance(self, now, order, step):
        rng = self.rng
        order_id = order["order_id"]

        if step == "ACCEPT":
            if rng.random() < REJECT_PROB:
                del self.orders[order_id]
                return self._event(order, "ORDER_CANCELLED", "RESTAURANT_REJECTED")
            # A free courier if there is one, otherwise a busy one stacks the order
            if self.free_couriers:
                courier = self.free_couriers.pop(rng.randrange(len(self.free_couriers)))
            else:
                courier = rng.choice(self.couriers)
            order["courier_id"] = courier
            prep = order["prep_min"] * rng.uniform(0.7, 1.4)
            if rng.random() < CUSTOMER_CANCEL_PROB:
                self._schedule(now, prep * rng.uniform(0.2, 0.9), order_id, "CANCEL")
            else:
                self._schedule(now, prep, order_id, "PICKUP")
            return self._event(order, "ORDER_ACCEPTED")

        if step == "PICKUP":
            travel = 2 + order["distance_km"] * rng.uniform(2.5, 4.0)
            self._schedule(now, travel, order_id, "DELIVER")
            return self._event(order, "ORDER_PICKED_UP")

        # DELIVER or CANCEL close the order
        del self.orders[order_id]
        self._release_courier(order)
        if step == "DELIVER":
            return self._event(order, "ORDER_DELIVERED")
        return self._event(order, "ORDER_CANCELLED", "CUSTOMER_CANCELLED")


# ─────────────────────────────────────────────
# Kafka
# ─────────────────────────────────────────────
class EventSerializer(Serializer):
    """Event dict -> UTF-8 JSON bytes (accented characters are kept, not escaped)."""

    def serialize(self, topic, headers, data):
        return json.dumps(data, ensure_ascii=False).encode("utf-8")


def ensure_topic(broker, topic, partitions):
    """Create the topic if it does not exist yet."""
    admin = KafkaAdminClient(bootstrap_servers=broker, client_id="food-delivery-admin")
    try:
        if topic in admin.list_topics():
            print(f"Topic '{topic}' already exists")
            return
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        print(f"Topic '{topic}' created with {partitions} partitions")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic}' already exists")
    finally:
        admin.close()


def log_sent(event, tag, metadata):
    print(f"[p{metadata.partition} off {metadata.offset:>6}] {event['event_time'][11:19]} "
          f"{event['event_type']:<16} {event['order_id']}  {event['restaurant_id']}  "
          f"{event['zone']:<14} ${event['order_total']:>7.2f}{tag}")


def log_error(event, exc):
    print(f"ERROR sending {event['event_type']} {event['order_id']}: {exc}")


def run_producer(args):
    rng = random.Random(args.seed)
    sim = DeliverySimulator(load_restaurants(RESTAURANTS_CSV), args.speedup, rng)

    ensure_topic(args.broker, args.topic, args.partitions)
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        client_id="food-delivery-producer",
        key_serializer=DefaultSerializer(),      # order_id -> UTF-8 bytes
        value_serializer=EventSerializer(),
        acks="all",          # wait for the broker to persist the record
        retries=5,
        linger_ms=20,        # small batches without adding visible latency
        compression_type="gzip",
    )

    print(f"Connected to broker : {args.broker}")
    print(f"Topic               : {args.topic} (key = order_id, value = JSON)")
    print(f"Order rate          : {args.orders_per_sec} orders/s (~{args.orders_per_sec * 4:.1f} events/s)")
    print(f"Simulation speed-up : x{args.speedup:g}")
    print(f"Late / duplicates   : {args.late_prob:.0%} / {args.dup_prob:.0%}")
    print(f"Max events          : {'unlimited' if args.max_events == 0 else args.max_events}")
    print("-" * 90)

    stats = Counter()
    held = []                  # late events: heap of (release_ts, seq, event)
    seq = itertools.count()

    def send(event, tag=""):
        future = producer.send(args.topic, key=event["order_id"], value=event)
        future.add_callback(log_sent, event, tag)
        future.add_errback(log_error, event)
        stats["sent"] += 1
        stats[event["event_type"]] += 1

    def publish(event):
        if rng.random() < args.late_prob:
            delay = rng.uniform(20, 150)
            heapq.heappush(held, (time.time() + delay, next(seq), event))
            stats["late"] += 1
            print(f"{'':>19} hold {event['event_type']} {event['order_id']} for {delay:.0f}s (late event)")
            return
        send(event)
        if rng.random() < args.dup_prob:
            send(event, "  <- DUPLICATE")
            stats["duplicates"] += 1

    next_arrival = time.time()
    try:
        while args.max_events == 0 or stats["sent"] < args.max_events:
            now = time.time()
            # Poisson arrivals of new orders
            while next_arrival <= now:
                publish(sim.new_order(now))
                next_arrival += rng.expovariate(args.orders_per_sec)
            for event in sim.due_events(now):
                publish(event)
            while held and held[0][0] <= now:
                send(heapq.heappop(held)[2], "  <- LATE")
            time.sleep(0.05)

    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        while held:
            send(heapq.heappop(held)[2], "  <- LATE")
        producer.flush()
        producer.close()
        print("-" * 90)
        print(f"Done. Messages sent: {stats['sent']} (late: {stats['late']}, duplicates: {stats['duplicates']})")
        for event_type in ["ORDER_PLACED", "ORDER_ACCEPTED", "ORDER_PICKED_UP", "ORDER_DELIVERED", "ORDER_CANCELLED"]:
            print(f"  {event_type:<16} {stats[event_type]}")


# ─────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Simulate a food-delivery platform and publish its order events to Kafka."
    )
    parser.add_argument("--broker", default="localhost:9092",
                        help="Kafka bootstrap server (default: localhost:9092; kafka:9093 inside Docker).")
    parser.add_argument("--topic", default="food-delivery-events",
                        help="Kafka topic (default: food-delivery-events).")
    parser.add_argument("--partitions", type=int, default=3,
                        help="Partitions used when the topic is created (default: 3).")
    parser.add_argument("--orders-per-sec", type=float, default=1.0,
                        help="Average number of new orders per real second (default: 1.0).")
    parser.add_argument("--speedup", type=float, default=60,
                        help="Simulated minutes per real minute (default: 60, i.e. 1 s = 1 simulated min).")
    parser.add_argument("--late-prob", type=float, default=0.03,
                        help="Probability of delaying an event 20-150 s (default: 0.03).")
    parser.add_argument("--dup-prob", type=float, default=0.02,
                        help="Probability of sending an event twice (default: 0.02).")
    parser.add_argument("--max-events", type=int, default=0,
                        help="Stop after this many messages. 0 means run until Ctrl+C (default: 0).")
    parser.add_argument("--seed", type=int, default=None,
                        help="Random seed for a reproducible run.")
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    run_producer(args)


if __name__ == "__main__":
    main()
