"""Flask web UI for hand-publishing messages to the demo.

Visit http://localhost:8080 once the stack is up. Pick a target
(fanout / direct / topic / work-queue), a routing key, and a body, then submit.
The form is dynamic -- different routing-key options show up depending on the
target you pick.
"""
import base64
import json
import os
import time
import urllib.error
import urllib.request
from collections import defaultdict

import pika
from pika.exceptions import AMQPConnectionError
from flask import Flask, render_template_string, request, redirect, url_for, flash

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
RABBITMQ_MGMT_PORT = int(os.environ.get("RABBITMQ_MGMT_PORT", "15672"))
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "guest")

app = Flask(__name__)
app.secret_key = "demo-not-a-secret"

SEVERITIES = ["info", "warning", "error"]
SERVICES = ["auth", "billing", "api"]


def get_channel():
    """Open a fresh channel per request. Retries briefly while RMQ comes up."""
    last_err = None
    for _ in range(15):
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
            )
            return conn
        except AMQPConnectionError as e:
            last_err = e
            time.sleep(1)
    raise RuntimeError(f"could not connect to rabbitmq: {last_err}")


def ensure_topology(channel):
    """Idempotent declares so the form works even if the producer hasn't run."""
    channel.exchange_declare(exchange="demo.fanout", exchange_type="fanout")
    channel.exchange_declare(exchange="demo.direct", exchange_type="direct")
    channel.exchange_declare(exchange="demo.topic", exchange_type="topic")
    channel.queue_declare(queue="demo.work", durable=True)


def fetch_bindings():
    """Pull the live binding list from the RabbitMQ management HTTP API.

    Returns a list of dicts shaped like:
      {"exchange": "demo.topic", "exchange_type": "topic",
       "queue": "amq.gen-...", "routing_key": "*.error"}
    grouped by exchange, with default-exchange bindings included so the
    work queue is visible too.
    """
    url = f"http://{RABBITMQ_HOST}:{RABBITMQ_MGMT_PORT}/api/bindings"
    auth = base64.b64encode(
        f"{RABBITMQ_USER}:{RABBITMQ_PASS}".encode()
    ).decode()
    req = urllib.request.Request(url, headers={"Authorization": f"Basic {auth}"})

    try:
        with urllib.request.urlopen(req, timeout=2) as resp:
            raw = json.loads(resp.read().decode())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
        return None, f"could not reach management API: {e}"

    # Also pull exchange types so we can label each binding's exchange kind.
    ex_url = f"http://{RABBITMQ_HOST}:{RABBITMQ_MGMT_PORT}/api/exchanges"
    ex_req = urllib.request.Request(ex_url, headers={"Authorization": f"Basic {auth}"})
    ex_types = {}
    try:
        with urllib.request.urlopen(ex_req, timeout=2) as resp:
            for ex in json.loads(resp.read().decode()):
                ex_types[ex["name"]] = ex["type"]
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        pass

    grouped = defaultdict(list)
    for b in raw:
        if b.get("destination_type") != "queue":
            continue
        source = b.get("source") or "(default)"
        # Skip the implicit queue<->default-exchange binding for queues we
        # don't care about, but keep it for demo.work so the work queue is
        # visible in the UI.
        if source == "(default)" and b.get("destination") != "demo.work":
            continue
        grouped[source].append(
            {
                "queue": b.get("destination", ""),
                "routing_key": b.get("routing_key", ""),
                "exchange_type": ex_types.get(b.get("source", ""), "direct"),
            }
        )

    # Stable order: our named exchanges first, then anything else.
    preferred = ["demo.fanout", "demo.direct", "demo.topic", "(default)"]
    ordered = []
    for name in preferred:
        if name in grouped:
            ordered.append((name, grouped[name]))
    for name, items in grouped.items():
        if name not in preferred:
            ordered.append((name, items))

    return ordered, None


PAGE = """
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>RabbitMQ demo publisher</title>
<style>
  :root { color-scheme: light dark; }
  body { font-family: system-ui, sans-serif; max-width: 640px; margin: 2rem auto;
         padding: 0 1rem; line-height: 1.4; }
  h1 { margin-bottom: 0.25rem; }
  .sub { color: #888; margin-top: 0; }
  fieldset { border: 1px solid #ccc; border-radius: 6px; padding: 1rem 1.25rem;
             margin-bottom: 1rem; }
  label { display: block; margin: 0.6rem 0 0.2rem; font-weight: 600; }
  select, input[type=text], textarea {
    width: 100%; padding: 0.5rem; border-radius: 4px; border: 1px solid #aaa;
    font: inherit; box-sizing: border-box;
  }
  textarea { min-height: 80px; resize: vertical; }
  button { background: #ff6600; color: white; border: none; padding: 0.7rem 1.4rem;
           border-radius: 4px; font-weight: 600; cursor: pointer; font-size: 1rem; }
  button:hover { background: #e65c00; }
  .flash { background: #e6ffed; border: 1px solid #6ee49a; padding: 0.7rem 1rem;
           border-radius: 4px; margin-bottom: 1rem; }
  .flash.err { background: #ffecec; border-color: #e46e6e; }
  .hint { color: #888; font-size: 0.85rem; margin-top: 0.25rem; }
  .row { display: flex; gap: 0.75rem; }
  .row > div { flex: 1; }
  code { background: #f0f0f0; padding: 0 0.25rem; border-radius: 3px; }
  .bindings { font-size: 0.9rem; }
  .bindings table { width: 100%; border-collapse: collapse; margin-top: 0.4rem; }
  .bindings th, .bindings td {
    text-align: left; padding: 0.3rem 0.5rem;
    border-bottom: 1px solid #ddd;
  }
  .bindings th { color: #666; font-weight: 600; }
  .ex-header { margin: 0.8rem 0 0.2rem; font-weight: 600; }
  .ex-type {
    display: inline-block; background: #ff6600; color: white;
    font-size: 0.7rem; padding: 0.05rem 0.4rem; border-radius: 3px;
    margin-left: 0.4rem; vertical-align: middle; text-transform: uppercase;
  }
  .ex-type.fanout  { background: #2c7a47; }
  .ex-type.direct  { background: #1e6fb8; }
  .ex-type.topic   { background: #8050b8; }
  .ex-type.default { background: #888; }
  .key-empty { color: #999; font-style: italic; }
  .refresh-link {
    float: right; font-size: 0.85rem; color: #1e6fb8;
    text-decoration: none;
  }
  .refresh-link:hover { text-decoration: underline; }
  @media (prefers-color-scheme: dark) {
    .flash { background: #133a1f; border-color: #2c7a47; }
    .flash.err { background: #3a1313; border-color: #aa3a3a; }
    code { background: #2a2a2a; }
    .bindings th, .bindings td { border-bottom-color: #444; }
    .bindings th { color: #aaa; }
  }
</style>
</head>
<body>
  <h1>RabbitMQ demo publisher</h1>
  <p class="sub">Manually send a message to any of the four demo targets.</p>

  {% with messages = get_flashed_messages(with_categories=true) %}
    {% for category, msg in messages %}
      <div class="flash {{ 'err' if category == 'error' else '' }}">{{ msg }}</div>
    {% endfor %}
  {% endwith %}

  <form method="post" action="{{ url_for('publish') }}">
    <fieldset>
      <label for="target">Target</label>
      <select name="target" id="target" onchange="updateFields()">
        <option value="fanout">Fanout exchange (broadcast to all fanout consumers)</option>
        <option value="direct">Direct exchange (exact routing-key match)</option>
        <option value="topic">Topic exchange (wildcard routing-key match)</option>
        <option value="work">Work queue (round-robin to workers)</option>
      </select>
    </fieldset>

    <fieldset id="key-fields">
      <div id="direct-fields" style="display:none">
        <label for="severity">Severity (routing key)</label>
        <select name="severity" id="severity">
          {% for s in severities %}<option value="{{s}}">{{s}}</option>{% endfor %}
        </select>
        <p class="hint">The direct consumer only listens for
          <code>warning</code> and <code>error</code>; <code>info</code> is dropped.</p>
      </div>

      <div id="topic-fields" style="display:none">
        <div class="row">
          <div>
            <label for="service">Service</label>
            <select name="service" id="service">
              {% for s in services %}<option value="{{s}}">{{s}}</option>{% endfor %}
            </select>
          </div>
          <div>
            <label for="topic-severity">Severity</label>
            <select name="topic_severity" id="topic-severity">
              {% for s in severities %}<option value="{{s}}">{{s}}</option>{% endfor %}
            </select>
          </div>
        </div>
        <label for="custom-key">Or custom routing key (overrides dropdowns)</label>
        <input type="text" name="custom_key" id="custom-key"
               placeholder="e.g. billing.error or analytics.warning">
        <p class="hint">Topic consumer binds <code>*.error</code> and
          <code>billing.#</code>. Try <code>auth.info</code> to see something get dropped.</p>
      </div>

      <div id="fanout-fields">
        <p class="hint">Fanout ignores the routing key &mdash; every bound queue gets the message.</p>
      </div>

      <div id="work-fields" style="display:none">
        <p class="hint">Goes straight onto the durable <code>demo.work</code> queue;
          one of the two workers will pick it up.</p>
      </div>
    </fieldset>

    <fieldset>
      <label for="body">Message body</label>
      <textarea name="body" id="body" placeholder="hello from the web form">manual message</textarea>
    </fieldset>

    <button type="submit">Publish</button>
  </form>

  <fieldset class="bindings">
    <a class="refresh-link" href="{{ url_for('index') }}">refresh</a>
    <h2 style="margin-top:0; font-size:1.1rem;">Current bindings</h2>
    {% if bindings_error %}
      <p class="hint">Couldn't load bindings: {{ bindings_error }}</p>
    {% elif not bindings %}
      <p class="hint">No bindings yet &mdash; start a consumer and refresh.</p>
    {% else %}
      {% for exchange, items in bindings %}
        <div class="ex-header">
          {{ exchange }}
          <span class="ex-type {{ items[0].exchange_type if exchange != '(default)' else 'default' }}">
            {{ items[0].exchange_type if exchange != '(default)' else 'default' }}
          </span>
        </div>
        <table>
          <thead>
            <tr><th>Queue</th><th>Routing key</th></tr>
          </thead>
          <tbody>
            {% for b in items %}
              <tr>
                <td><code>{{ b.queue }}</code></td>
                <td>
                  {% if b.routing_key %}
                    <code>{{ b.routing_key }}</code>
                  {% else %}
                    <span class="key-empty">(none &mdash; fanout)</span>
                  {% endif %}
                </td>
              </tr>
            {% endfor %}
          </tbody>
        </table>
      {% endfor %}
    {% endif %}
  </fieldset>

<script>
  function updateFields() {
    const target = document.getElementById('target').value;
    for (const id of ['fanout-fields', 'direct-fields', 'topic-fields', 'work-fields']) {
      document.getElementById(id).style.display = 'none';
    }
    document.getElementById(target + '-fields').style.display = '';
  }
  updateFields();
</script>
</body>
</html>
"""


@app.route("/")
def index():
    bindings, bindings_error = fetch_bindings()
    return render_template_string(
        PAGE,
        severities=SEVERITIES,
        services=SERVICES,
        bindings=bindings,
        bindings_error=bindings_error,
    )


@app.route("/publish", methods=["POST"])
def publish():
    target = request.form.get("target", "fanout")
    body = request.form.get("body", "").strip() or "manual message"

    try:
        conn = get_channel()
        channel = conn.channel()
        ensure_topology(channel)

        if target == "fanout":
            channel.basic_publish(
                exchange="demo.fanout", routing_key="", body=body.encode()
            )
            flash(f"Published to demo.fanout: {body!r}", "ok")

        elif target == "direct":
            severity = request.form.get("severity", "info")
            channel.basic_publish(
                exchange="demo.direct",
                routing_key=severity,
                body=body.encode(),
            )
            flash(
                f"Published to demo.direct with routing key '{severity}': {body!r}",
                "ok",
            )

        elif target == "topic":
            custom = request.form.get("custom_key", "").strip()
            if custom:
                routing_key = custom
            else:
                service = request.form.get("service", "auth")
                sev = request.form.get("topic_severity", "info")
                routing_key = f"{service}.{sev}"
            channel.basic_publish(
                exchange="demo.topic",
                routing_key=routing_key,
                body=body.encode(),
            )
            flash(
                f"Published to demo.topic with routing key '{routing_key}': {body!r}",
                "ok",
            )

        elif target == "work":
            channel.basic_publish(
                exchange="",
                routing_key="demo.work",
                body=body.encode(),
                properties=pika.BasicProperties(delivery_mode=2),
            )
            flash(f"Enqueued on demo.work: {body!r}", "ok")

        else:
            flash(f"Unknown target: {target}", "error")

        conn.close()
    except Exception as e:  # noqa: BLE001
        flash(f"Publish failed: {e}", "error")

    return redirect(url_for("index"))


if __name__ == "__main__":
    # 0.0.0.0 so it's reachable from outside the container.
    app.run(host="0.0.0.0", port=8080, debug=False)
