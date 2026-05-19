"""Producer: publishes to all four RabbitMQ patterns on a loop.

Patterns demonstrated:
  1. fanout exchange  -> broadcasts to every bound queue
  2. direct exchange  -> routed by exact routing-key match
  3. topic exchange   -> routed by wildcard routing-key match
  4. work queue       -> default exchange, round-robin to competing workers
"""
import os
import time
import json
import random

import pika
from pika.exceptions import AMQPConnectionError


RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")


def connect():
    """Retry until RabbitMQ is reachable."""
    while True:
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
            )
        except AMQPConnectionError:
            print("[producer] waiting for rabbitmq...")
            time.sleep(2)


def main():
    connection = connect()
    channel = connection.channel()

    # 1. Fanout exchange -- every bound queue gets a copy.
    channel.exchange_declare(exchange="demo.fanout", exchange_type="fanout")

    # 2. Direct exchange -- routed by exact routing key.
    channel.exchange_declare(exchange="demo.direct", exchange_type="direct")

    # 3. Topic exchange -- routed by wildcard pattern.
    channel.exchange_declare(exchange="demo.topic", exchange_type="topic")

    # 4. Work queue -- a single durable queue with competing consumers.
    channel.queue_declare(queue="demo.work", durable=True)

    severities = ["info", "warning", "error"]
    services = ["auth", "billing", "api"]

    print(f"[producer] connected to {RABBITMQ_HOST}, publishing...")

    counter = 0
    while True:
        counter += 1
        severity = random.choice(severities)
        service = random.choice(services)
        payload = json.dumps(
            {"n": counter, "service": service, "severity": severity, "ts": time.time()}
        )

        # 1. Broadcast announcement -- every fanout consumer sees this.
        channel.basic_publish(
            exchange="demo.fanout",
            routing_key="",
            body=f"announcement #{counter}".encode(),
        )

        # 2. Direct -- routing key IS the severity; consumer subscribes to specific keys.
        channel.basic_publish(
            exchange="demo.direct",
            routing_key=severity,
            body=f"[{severity}] event #{counter} from {service}".encode(),
        )

        # 3. Topic -- routing key is "<service>.<severity>"; consumer uses wildcards.
        channel.basic_publish(
            exchange="demo.topic",
            routing_key=f"{service}.{severity}",
            body=payload.encode(),
        )

        # 4. Work queue -- one task; whichever worker is free picks it up.
        channel.basic_publish(
            exchange="",  # default exchange routes by queue name
            routing_key="demo.work",
            body=f"job #{counter} (service={service})".encode(),
            properties=pika.BasicProperties(delivery_mode=2),  # persistent
        )

        print(
            f"[producer] #{counter} fanout=announcement "
            f"direct={severity} topic={service}.{severity} work=job"
        )
        time.sleep(1)


if __name__ == "__main__":
    main()
