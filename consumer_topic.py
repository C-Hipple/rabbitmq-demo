"""Topic-exchange consumer.

Binds with wildcard patterns:
  '*.error'    -> any service, severity == error  (e.g. auth.error, billing.error)
  'billing.#'  -> any message about the billing service, any severity
"""
import os
import time

import pika
from pika.exceptions import AMQPConnectionError

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
TAG = "[topic]"
PATTERNS = ["*.error", "billing.#"]


def connect():
    while True:
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
            )
        except AMQPConnectionError:
            print(f"{TAG} waiting for rabbitmq...")
            time.sleep(2)


def main():
    connection = connect()
    channel = connection.channel()

    channel.exchange_declare(exchange="demo.topic", exchange_type="topic")
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue

    for pattern in PATTERNS:
        channel.queue_bind(
            exchange="demo.topic", queue=queue_name, routing_key=pattern
        )

    print(f"{TAG} subscribed to patterns: {PATTERNS}")

    def on_message(ch, method, properties, body):
        print(f"{TAG} key={method.routing_key} body={body.decode()}")

    channel.basic_consume(
        queue=queue_name, on_message_callback=on_message, auto_ack=True
    )
    channel.start_consuming()


if __name__ == "__main__":
    main()
