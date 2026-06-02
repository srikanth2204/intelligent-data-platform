#!/usr/bin/env python3
"""
High-throughput, resilient Kafka Producer simulating financial transaction events.
Implements asynchronous delivery callbacks, rate limiting, and graceful termination.
"""

import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Generator

from confluent_kafka import KafkaError, Producer

# Configure structured logging style
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "logger": "%(name)s", "message": %(message)s}',
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("kafka_producer")


class GracefulShutdown:
    """Handles SIGINT and SIGTERM signals for clean resource release."""
    def __init__(self) -> None:
        self.kill_now = False
        signal.signal(signal.SIGINT, self.exit_gracefully)
        signal.signal(signal.SIGTERM, self.exit_gracefully)

    def exit_gracefully(self, signum: int, frame: Any) -> None:
        logger.info(json.dumps(f"Received shutdown signal {signum}. Initiating shutdown sequence..."))
        self.kill_now = True


def delivery_report(err: Any, msg: Any) -> None:
    """Callback triggered on message delivery success or failure."""
    if err is not None:
        logger.error(json.dumps({
            "event": "message_delivery_failure",
            "error": str(err),
            "topic": msg.topic() if msg else None,
            "partition": msg.partition() if msg else None
        }))
    else:
        # Avoid logging every single success at high throughput; log sample or debug
        pass


def generate_transaction() -> Dict[str, Any]:
    """Generates synthetic, highly realistic transaction records."""
    tx_id = str(uuid.uuid4())
    user_id = f"usr_{random.randint(10000, 99999)}"
    
    # 98% Normal transactions, 2% anomalies
    is_anomaly = random.random() < 0.02
    
    if is_anomaly:
        # High value anomaly, anomalous location, or odd hour
        amount = round(random.uniform(5000.0, 25000.0), 2)
        merchant_category = random.choice(["wire_transfer", "luxury_goods", "precious_metals"])
        location = random.choice(["KY", "CH", "LU"])  # Known tax havens/offshore
        card_present = False
    else:
        amount = round(random.uniform(1.5, 800.0), 2)
        merchant_category = random.choice(["retail", "food_beverage", "entertainment", "travel", "utilities"])
        location = random.choice(["US", "CA", "GB", "DE", "FR", "JP"])
        card_present = random.random() > 0.3

    return {
        "transaction_id": tx_id,
        "user_id": user_id,
        "amount": amount,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": location,
        "device_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"dev-{user_id}")),
        "merchant_category": merchant_category,
        "card_present": card_present,
        "is_anomaly_ground_truth": is_anomaly
    }


def produce_stream(
    broker: str,
    topic: str,
    rate_limit: int = 100
) -> None:
    """
    Connects to Kafka and continuously produces transaction events.

    Args:
        broker: Kafka bootstrap server address.
        topic: Destination Kafka topic name.
        rate_limit: Approximate messages per second.
    """
    conf = {
        'bootstrap.servers': broker,
        'client.id': 'transaction-producer-v1',
        # Producer tuning for production resilience and high-throughput
        'acks': 'all',
        'retries': 5,
        'retry.backoff.ms': 100,
        'linger.ms': 20,
        'compression.type': 'gzip',
        'batch.size': 65536,  # 64 KB
        'queue.buffering.max.messages': 100000,
        'max.in.flight.requests.per.connection': 5
    }

    logger.info(json.dumps({
        "event": "producer_initializing",
        "bootstrap_servers": broker,
        "target_topic": topic,
        "rate_limit_eps": rate_limit
    }))

    try:
        producer = Producer(conf)
    except Exception as e:
        logger.critical(json.dumps({
            "event": "producer_initialization_failed",
            "error": str(e)
        }))
        sys.exit(1)

    shutdown = GracefulShutdown()
    msg_count = 0
    start_time = time.time()

    while not shutdown.kill_now:
        try:
            tx = generate_transaction()
            payload = json.dumps(tx)
            
            # Use transaction_id as partition key to preserve ordering per transaction
            producer.produce(
                topic=topic,
                key=tx["transaction_id"],
                value=payload.encode('utf-8'),
                callback=delivery_report
            )
            msg_count += 1
            
            # Poll client to trigger delivery callbacks
            producer.poll(0)
            
            # Basic rate limit sleep pacing
            sleep_time = 1.0 / rate_limit
            time.sleep(sleep_time)

            if msg_count % 1000 == 0:
                elapsed = time.time() - start_time
                logger.info(json.dumps({
                    "event": "production_metrics",
                    "total_produced": msg_count,
                    "avg_throughput_eps": round(msg_count / elapsed, 2)
                }))

        except BufferError:
            logger.warn(json.dumps({
                "event": "local_queue_full",
                "message": "Local queue full, backing off production rates"
            }))
            producer.poll(1.0)
        except Exception as e:
            logger.error(json.dumps({
                "event": "production_error",
                "error": str(e)
            }))

    # Flush producer before exiting to ensure outstanding messages are delivered
    logger.info(json.dumps({"event": "flushing_producer", "pending_messages": len(producer)}))
    producer.flush(timeout=10.0)
    logger.info(json.dumps({"event": "producer_shutdown_complete"}))


if __name__ == "__main__":
    KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fintech.transactions.raw")
    THROUGHPUT = int(os.getenv("PRODUCER_RATE_LIMIT", "50"))

    produce_stream(KAFKA_BROKER, KAFKA_TOPIC, THROUGHPUT)
