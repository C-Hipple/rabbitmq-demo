"""Direct-exchange consumer.

Binds to the direct exchange with specific routing keys ('warning' and
'error'). Messages published with routing key 'info' will be ignored -- direct
exchanges route on exact routing-key match.
"""
import os
import time

import pika
from pika.exceptions import AMQPConnectionError

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
TAG = "[direct]"
SEVERITIES = ["warning", "error"]  # we only care about these two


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

    channel.exchange_declare(exchange="demo.direct", exchange_type="direct")
    result = channel.queue_declare(queue="", exclusive=True)
    queue_name = result.method.queue

    for severity in SEVERITIES:
        channel.queue_bind(
            exchange="demo.direct", queue=queue_name, routing_key=severity
        )

    print(f"{TAG} subscribed to severities: {SEVERITIES}")

    def on_message(ch, method, properties, body):
        print(f"{TAG} key={method.routing_key} body={body.decode()}")

    channel.basic_consume(
        queue=queue_name, on_message_callback=on_message, auto_ack=True
    )
    channel.start_consuming()


if __name__ == "__main__":
    main()
