# RabbitMQ fan-out demo

A docker-compose stack that boots RabbitMQ and demonstrates the four common
message-distribution patterns side-by-side. One producer publishes to all four
targets continuously, four consumers each read in a different pattern, and a
small web UI lets you publish messages by hand.

## Prerequisites

You need **Docker Desktop** (or Docker Engine + the Compose plugin) installed.
Nothing else — Python, pika, and Flask all run inside the containers.

Verify:

```bash
docker --version
docker compose version
```

The stack uses these host ports, so make sure they're free:

| Port | What |
| --- | --- |
| `5673` | AMQP (remapped from the container's 5672 to avoid colliding with another local broker) |
| `15673` | RabbitMQ management UI |
| `8080` | The Flask manual-publisher UI |

If any of those are taken, edit the `ports:` entries in
[`docker-compose.yml`](./docker-compose.yml).

## Running

From this folder:

```bash
docker compose up --build
```

First boot takes 30–60 seconds while images build and RabbitMQ passes its
healthcheck. Once it's ready, you'll see (interleaved):

- `demo-producer` printing one line per second describing each message it sent
- each consumer printing what it received
- two `consumer-worker` replicas splitting the work-queue jobs between them

Press `Ctrl-C` to stop, then clean up with:

```bash
docker compose down
```

### Running detached

To run in the background:

```bash
docker compose up --build -d
docker compose logs -f                  # tail everything
docker compose logs -f consumer-topic   # tail one service
docker compose down                     # stop and remove
```

## What to look at

Once it's up, you have three things to play with:

**1. The terminal log stream** — watch the producer publish and the consumers
react in real time.

**2. The manual publisher UI:** [http://localhost:8080](http://localhost:8080)

Pick a target (fanout, direct, topic, or work queue), choose routing-key
options from the dropdowns (or type a custom one for topic), enter a message
body, and hit **Publish**. Only consumers whose bindings match the routing
key will print the message — that's the whole point of the demo.

Below the form, a **Current bindings** panel shows live which queues are
bound to which exchanges with which routing keys, pulled from the RabbitMQ
management HTTP API.

**3. The RabbitMQ management UI:**
[http://localhost:15673](http://localhost:15673) — login `guest` / `guest`.

Useful tabs:
- **Queues and Streams** — message rates, depth, consumers, and per-queue bindings
- **Exchanges** — click into `demo.topic` etc. to see bindings from that exchange
- **Connections / Channels** — see the producer, web, and four consumers each holding a connection

## What's in each file

| File | Role |
| --- | --- |
| `docker-compose.yml` | RabbitMQ + producer + 4 consumer services + web UI |
| `Dockerfile` | Shared Python 3.12 image for the producer, consumers, and web service |
| `requirements.txt` | `pika` (AMQP client) and `flask` (web UI) |
| `producer.py` | Publishes once per second to all four destinations |
| `consumer_fanout.py` | Pattern 1 – fanout exchange (broadcast) |
| `consumer_direct.py` | Pattern 2 – direct exchange (exact routing-key match) |
| `consumer_topic.py` | Pattern 3 – topic exchange (wildcard routing-key match) |
| `consumer_worker.py` | Pattern 4 – work queue (competing consumers, runs as 2 replicas) |
| `web.py` | Flask UI at http://localhost:8080 for manual publishing + bindings panel |

## The four patterns

### 1. Fanout exchange — broadcast

The producer publishes to `demo.fanout` with no routing key. The consumer
declares its own exclusive queue and binds it to the exchange, so every fanout
consumer ends up with its own copy of every message. Useful for notifications,
cache invalidation, websocket pushes — anywhere "everyone needs to know."

### 2. Direct exchange — exact routing-key match

The producer publishes each message to `demo.direct` with a routing key of
`info`, `warning`, or `error` (chosen at random). The direct consumer only
binds the keys `warning` and `error`, so `info` messages never reach it.
Selective subscriptions when the categories are simple.

### 3. Topic exchange — wildcard routing-key match

The producer publishes to `demo.topic` with keys shaped as
`<service>.<severity>` (e.g. `billing.error`, `auth.info`). The topic consumer
binds two wildcard patterns:

- `*.error` — any service, but only error severity
- `billing.#` — anything about the billing service, any severity

A single message can match both patterns; the consumer still only gets it
once because both bindings point at the same queue.

### 4. Work queue — competing consumers (round-robin)

The producer pushes jobs onto a single durable queue called `demo.work`. The
`consumer-worker` service runs as **two replicas**, both reading from the same
queue. RabbitMQ hands each job to exactly one worker. With `prefetch_count=1`
and manual acks, a slow worker doesn't get over-fed — the standard
load-balancing pattern for background jobs.

## Useful commands

```bash
# Tail just one service
docker compose logs -f consumer-topic

# Restart a single service after editing its source
docker compose up -d --build consumer-direct

# Open a shell inside the RabbitMQ container
docker compose exec rabbitmq bash

# List queues / bindings via rabbitmqctl
docker compose exec rabbitmq rabbitmqctl list_queues
docker compose exec rabbitmq rabbitmqctl list_bindings

# Add more workers to see round-robin scale out
# (edit deploy.replicas in docker-compose.yml, then:)
docker compose up -d --scale consumer-worker=4
```

## Troubleshooting

**"port is already allocated"** — something else on your machine is bound to
`5673`, `15673`, or `8080`. Edit the `ports:` line for that service in
`docker-compose.yml` and re-run `docker compose up --build`.

**Consumers print "waiting for rabbitmq..." forever** — RabbitMQ failed to
start. Check with `docker compose logs rabbitmq`. A previous broken run can
leave stale state; `docker compose down -v` removes the volume and starts
fresh.

**The bindings panel in the web UI says "could not reach management API"** —
the RabbitMQ management plugin needs the `rabbitmq:3.13-management` image
(already the default in `docker-compose.yml`). If you changed the image to
plain `rabbitmq:3.13`, switch it back.

**Code changes aren't taking effect** — Compose caches the built image.
Rebuild with `docker compose up --build` (or `--build <service>` for one).
