"""Work-queue consumer.

Multiple replicas of this script share ONE durable queue. RabbitMQ delivers
each message to exactly one of them (round-robin by default, balanced by
prefetch=1 + manual ack so a slow worker doesn't get piled up).
"""
import os
import socket
import time

import pika
from pika.exceptions import AMQPConnectionError

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
# Hostname differs between docker-compose replicas, so it doubles as a worker id.
WORKER_ID = socket.gethostname()
TAG = f"[worker {WORKER_ID}]"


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

    channel.queue_declare(queue="demo.work", durable=True)

    # Fair dispatch: don't hand out a new task until the current one is acked.
    channel.basic_qos(prefetch_count=1)

    print(f"{TAG} waiting for work...")

    def on_message(ch, method, properties, body):
        msg = body.decode()
        # Simulate variable work so the round-robin behavior is visible.
        work_time = 0.5 + (len(msg) % 5) * 0.2
        print(f"{TAG} got: {msg} (working {work_time:.1f}s)")
        time.sleep(work_time)
        print(f"{TAG} done: {msg}")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue="demo.work", on_message_callback=on_message)
    channel.start_consuming()


if __name__ == "__main__":
    main()
