"""Fanout consumer.

Binds an exclusive, auto-named queue to the fanout exchange. Every fanout
consumer started this way gets its OWN copy of every message -- classic
broadcast / pub-sub fan-out.
"""
import os
import time

import pika
from pika.exceptions import AMQPConnectionError

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
TAG = "[fanout]"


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

    channel.exchange_declare(exchange="demo.fanout", exchange_type="fanout")

    # exclusive=True + empty name -> server-generated, deleted when we disconnect.
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue

    channel.queue_bind(exchange="demo.fanout", queue=queue_name)

    print(f"{TAG} bound queue '{queue_name}' to demo.fanout; waiting for broadcasts")

    def on_message(ch, method, properties, body):
        print(f"{TAG} received: {body.decode()}")

    channel.basic_consume(
        queue=queue_name, on_message_callback=on_message, auto_ack=True
    )
    channel.start_consuming()


if __name__ == "__main__":
    main()
