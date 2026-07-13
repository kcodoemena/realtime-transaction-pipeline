#!/usr/bin/env python3
"""
Synthetic transaction producer for the Real-Time Transaction Pipeline.

Generates realistic financial transaction events and publishes them to a
Kafka-compatible topic (Redpanda). Injects labelled fraud patterns for
downstream evaluation: velocity spikes, geographic impossibility, and
amount anomalies.

Usage:
    python generate_transactions.py --rate 10 --broker localhost:9092
"""

import argparse
import json
import logging
import math
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Producer, KafkaError
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

fake = Faker()

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SCHEMA_VERSION = "1.0"
EVENT_TYPE = "transaction"
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")

CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD"]
CARD_TYPES = ["visa", "mastercard", "amex", "discover"]
MERCHANT_CATEGORIES = [
    "grocery",
    "restaurant",
    "gas_station",
    "online_retail",
    "electronics",
    "travel",
    "entertainment",
    "healthcare",
    "clothing",
    "utilities",
]

# Representative merchant names per category
MERCHANTS: dict[str, list[str]] = {
    "grocery": ["FreshMart", "GreenGrocer", "DailyBasket", "OrganicHarvest"],
    "restaurant": ["BistroBlue", "SushiZen", "PastaPlace", "BurgerBarn"],
    "gas_station": ["QuickFuel", "PetroPump", "GreenEnergy", "FuelStop"],
    "online_retail": ["ShopNow", "ClickBuy", "MegaMart", "FastShip"],
    "electronics": ["TechHub", "GadgetWorld", "CircuitCity", "ByteShop"],
    "travel": ["SkyWings", "OceanCruise", "RoadTrip", "StayInn"],
    "entertainment": ["CineMax", "GameZone", "LiveStage", "StreamBox"],
    "healthcare": ["MediCare", "PharmPlus", "WellClinic", "HealthFirst"],
    "clothing": ["StyleHub", "ThreadBare", "FashionForward", "WearHouse"],
    "utilities": ["PowerGrid", "WaterWorks", "NetConnect", "HeatWave"],
}

# Major cities with coordinates for realistic locations
LOCATIONS: list[dict[str, Any]] = [
    {"city": "New York", "lat": 40.7128, "lng": -74.0060, "country": "US"},
    {"city": "London", "lat": 51.5074, "lng": -0.1278, "country": "GB"},
    {"city": "Tokyo", "lat": 35.6762, "lng": 139.6503, "country": "JP"},
    {"city": "Sydney", "lat": -33.8688, "lng": 151.2093, "country": "AU"},
    {"city": "Toronto", "lat": 43.6532, "lng": -79.3832, "country": "CA"},
    {"city": "Berlin", "lat": 52.5200, "lng": 13.4050, "country": "DE"},
    {"city": "Singapore", "lat": 1.3521, "lng": 103.8198, "country": "SG"},
    {"city": "Dubai", "lat": 25.2048, "lng": 55.2708, "country": "AE"},
    {"city": "Sao Paulo", "lat": -23.5505, "lng": -46.6333, "country": "BR"},
    {"city": "Mumbai", "lat": 19.0760, "lng": 72.8777, "country": "IN"},
    {"city": "Lagos", "lat": 6.5244, "lng": 3.3792, "country": "NG"},
    {"city": "Paris", "lat": 48.8566, "lng": 2.3522, "country": "FR"},
]

# ---------------------------------------------------------------------------
# Account pool: each account has a "home" location and spending profile
# ---------------------------------------------------------------------------

NUM_ACCOUNTS = 200


def _build_account_pool() -> list[dict[str, Any]]:
    """Create a pool of synthetic accounts with consistent profiles."""
    accounts = []
    for i in range(NUM_ACCOUNTS):
        home = random.choice(LOCATIONS)
        avg_amount = random.uniform(15.0, 250.0)
        accounts.append(
            {
                "account_id": f"ACCT-{i:05d}",
                "home_location": home,
                "avg_amount": avg_amount,
                "std_amount": avg_amount * random.uniform(0.2, 0.5),
                "preferred_currency": random.choice(CURRENCIES),
                "preferred_card": random.choice(CARD_TYPES),
            }
        )
    return accounts


ACCOUNT_POOL = _build_account_pool()

# Track recent transactions per account for fraud pattern injection
_account_history: dict[str, list[dict[str, Any]]] = {}

# ---------------------------------------------------------------------------
# Event generation
# ---------------------------------------------------------------------------


def _haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two points in kilometres."""
    R = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    )
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _jitter_location(loc: dict[str, Any]) -> dict[str, Any]:
    """Add small random noise to a location."""
    return {
        "lat": round(loc["lat"] + random.gauss(0, 0.05), 6),
        "lng": round(loc["lng"] + random.gauss(0, 0.05), 6),
        "country": loc["country"],
    }


def generate_normal_transaction(account: dict[str, Any]) -> dict[str, Any]:
    """Generate a normal (non-fraudulent) transaction for an account."""
    category = random.choice(MERCHANT_CATEGORIES)
    merchant = random.choice(MERCHANTS[category])
    amount = max(0.50, random.gauss(account["avg_amount"], account["std_amount"]))

    location = _jitter_location(account["home_location"])

    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": account["account_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "amount": round(amount, 2),
        "currency": account["preferred_currency"],
        "merchant_category": category,
        "merchant_name": merchant,
        "location": location,
        "card_type": account["preferred_card"],
        "is_online": random.random() < 0.3,
        "fraud_label": False,
        "fraud_type": None,
    }


def generate_velocity_spike(account: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Generate a burst of transactions for one account in rapid succession.
    Typically 5-10 transactions within seconds -- a classic stolen-card pattern.
    """
    burst_size = random.randint(5, 10)
    events = []
    category = random.choice(MERCHANT_CATEGORIES)
    for _ in range(burst_size):
        merchant = random.choice(MERCHANTS[category])
        amount = max(0.50, random.gauss(account["avg_amount"], account["std_amount"]))
        location = _jitter_location(account["home_location"])
        events.append(
            {
                "transaction_id": str(uuid.uuid4()),
                "account_id": account["account_id"],
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "amount": round(amount, 2),
                "currency": account["preferred_currency"],
                "merchant_category": category,
                "merchant_name": merchant,
                "location": location,
                "card_type": account["preferred_card"],
                "is_online": random.random() < 0.3,
                "fraud_label": True,
                "fraud_type": "velocity_spike",
            }
        )
    return events


def generate_geo_impossible(account: dict[str, Any]) -> dict[str, Any]:
    """
    Generate a transaction at a location impossibly far from the account's
    recent or home location, simulating a cloned card used abroad.
    """
    # Pick a location far from home
    home = account["home_location"]
    far_locations = [
        loc
        for loc in LOCATIONS
        if _haversine_km(home["lat"], home["lng"], loc["lat"], loc["lng"]) > 5000
    ]
    if not far_locations:
        far_locations = [loc for loc in LOCATIONS if loc["country"] != home["country"]]
    far = random.choice(far_locations) if far_locations else random.choice(LOCATIONS)

    category = random.choice(MERCHANT_CATEGORIES)
    merchant = random.choice(MERCHANTS[category])
    amount = max(0.50, random.gauss(account["avg_amount"], account["std_amount"]))

    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": account["account_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "amount": round(amount, 2),
        "currency": account["preferred_currency"],
        "merchant_category": category,
        "merchant_name": merchant,
        "location": _jitter_location(far),
        "card_type": account["preferred_card"],
        "is_online": False,
        "fraud_label": True,
        "fraud_type": "geo_impossible",
    }


def generate_amount_anomaly(account: dict[str, Any]) -> dict[str, Any]:
    """
    Generate a transaction with an unusually large amount, far outside the
    account's normal spending profile.
    """
    # 5x-20x normal average
    multiplier = random.uniform(5.0, 20.0)
    amount = round(account["avg_amount"] * multiplier, 2)

    category = random.choice(["electronics", "travel", "online_retail"])
    merchant = random.choice(MERCHANTS[category])
    location = _jitter_location(account["home_location"])

    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": account["account_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "amount": amount,
        "currency": account["preferred_currency"],
        "merchant_category": category,
        "merchant_name": merchant,
        "location": location,
        "card_type": account["preferred_card"],
        "is_online": random.random() < 0.5,
        "fraud_label": True,
        "fraud_type": "amount_anomaly",
    }


def _wrap_envelope(payload: dict[str, Any]) -> dict[str, Any]:
    """Wrap a transaction payload in a versioned event envelope."""
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": EVENT_TYPE,
        "event_time": payload["timestamp"],
        "payload": payload,
    }


# ---------------------------------------------------------------------------
# Kafka producer
# ---------------------------------------------------------------------------


def _delivery_callback(err: KafkaError | None, msg: Any) -> None:
    """Called once per message to indicate delivery result."""
    if err is not None:
        logger.error("Message delivery failed: %s", err)
    else:
        logger.debug(
            "Delivered to %s [%d] @ offset %d",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


def create_producer(broker: str) -> Producer:
    """Create and return a confluent-kafka Producer."""
    config = {
        "bootstrap.servers": broker,
        "client.id": "txn-producer",
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 200,
        "linger.ms": 5,
        "batch.num.messages": 100,
        "compression.type": "snappy",
    }
    return Producer(config)


def publish_event(
    producer: Producer, topic: str, event: dict[str, Any]
) -> None:
    """Serialize and publish a single event, keyed by account_id."""
    envelope = _wrap_envelope(event)
    key = event["account_id"]
    value = json.dumps(envelope, default=str)

    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=value.encode("utf-8"),
        callback=_delivery_callback,
    )
    producer.poll(0)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

_shutdown = False


def _signal_handler(signum: int, frame: Any) -> None:
    global _shutdown
    logger.info("Shutdown signal received, finishing current batch...")
    _shutdown = True


def run(broker: str, rate: int, fraud_ratio: float) -> None:
    """
    Main producer loop.

    Args:
        broker: Kafka/Redpanda bootstrap server address.
        rate: Target events per second.
        fraud_ratio: Fraction of events that should be fraudulent (0.0 - 1.0).
    """
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    producer = create_producer(broker)
    interval = 1.0 / rate if rate > 0 else 1.0

    logger.info(
        "Starting producer: broker=%s, topic=%s, rate=%d evt/s, fraud_ratio=%.2f",
        broker,
        TOPIC,
        rate,
        fraud_ratio,
    )

    total_sent = 0
    total_fraud = 0

    while not _shutdown:
        batch_start = time.monotonic()

        account = random.choice(ACCOUNT_POOL)

        # Decide whether this event batch is fraudulent
        if random.random() < fraud_ratio:
            fraud_type = random.choices(
                ["velocity_spike", "geo_impossible", "amount_anomaly"],
                weights=[0.3, 0.35, 0.35],
                k=1,
            )[0]

            if fraud_type == "velocity_spike":
                events = generate_velocity_spike(account)
            elif fraud_type == "geo_impossible":
                events = [generate_geo_impossible(account)]
            else:
                events = [generate_amount_anomaly(account)]

            for event in events:
                publish_event(producer, TOPIC, event)
                total_fraud += 1
                total_sent += 1
        else:
            event = generate_normal_transaction(account)
            publish_event(producer, TOPIC, event)
            total_sent += 1

        # Log progress periodically
        if total_sent % (rate * 10) == 0 and total_sent > 0:
            logger.info(
                "Progress: %d events sent (%d fraud, %.1f%%)",
                total_sent,
                total_fraud,
                (total_fraud / total_sent * 100) if total_sent else 0,
            )

        # Throttle to target rate
        elapsed = time.monotonic() - batch_start
        sleep_time = interval - elapsed
        if sleep_time > 0:
            time.sleep(sleep_time)

    # Flush remaining messages
    remaining = producer.flush(timeout=10)
    if remaining > 0:
        logger.warning("%d messages were not delivered", remaining)

    logger.info(
        "Producer stopped. Total sent: %d (%d fraud, %.1f%%)",
        total_sent,
        total_fraud,
        (total_fraud / total_sent * 100) if total_sent else 0,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Synthetic transaction producer for Redpanda/Kafka"
    )
    parser.add_argument(
        "--broker",
        default=os.getenv("REDPANDA_BROKER", "localhost:19092"),
        help="Kafka/Redpanda bootstrap server (default: localhost:19092)",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=int(os.getenv("PRODUCER_RATE", "10")),
        help="Target events per second (default: 10)",
    )
    parser.add_argument(
        "--fraud-ratio",
        type=float,
        default=float(os.getenv("PRODUCER_FRAUD_RATIO", "0.05")),
        help="Fraction of events that are fraudulent (default: 0.05)",
    )
    parser.add_argument(
        "--topic",
        default=None,
        help="Override the Kafka topic name",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.topic:
        TOPIC = args.topic
    run(broker=args.broker, rate=args.rate, fraud_ratio=args.fraud_ratio)
