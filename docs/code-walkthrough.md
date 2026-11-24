# iot-device-platform: code walkthrough

How to explain this project in an interview. Read it next to the code and the docs in this folder
([protocols](protocols.md), [scaling](scaling.md), [decisions](decisions.md)).

## 1. The 30-second version

> "It's an IoT device-management and telemetry platform you can run on a laptop, modelled on what I deployed for
> telecom operators. Simulated NB-IoT/LTE-M fleets speak LwM2M over CoAP/UDP to Eclipse Leshan and MQTT 5 to
> Mosquitto. Ingestion goes through Kafka into PostgreSQL with at-least-once delivery and idempotent writes, and a
> northbound API lets enterprise apps query devices and send commands, including to offline devices. Load test:
> 2,000 MQTT + 50 LwM2M devices, 350 msg/s ingested across 2 replicas, writer lag under 80 messages. It also
> includes a reconnect-storm experiment comparing backoff with and without jitter."

## 2. File map

| File | What it does |
|---|---|
| `services/simulator/sim/*.py` | LwM2M 1.1 client (register, update, Read/Write/Execute/Observe, SenML/TLV) and MQTT 5 devices (persistent session, last will, QoS 1, commands); backoff with full jitter |
| `services/ingest/ingest.py` | MQTT shared subscription → Kafka, keyed by device id, pipelined acks |
| `services/lwm2m-bridge/bridge.py` | Leshan SSE events → Kafka; auto-observe on every registration |
| `services/writer/writer.py` | Kafka → PostgreSQL in batches; commit offsets after the DB transaction; idempotent upserts; lag metric |
| `services/api/api.py` | Registry, telemetry, stats, commands routed per protocol |
| `infra/` | Mosquitto (ACLs), Postgres schema, Prometheus alerts, generated Grafana dashboard |
| `k8s/` | Kustomize: Leshan behind a UDP NLB with source-IP stickiness, broker behind a TCP NLB, HPA for ingest |
| `scripts/` | load test, reconnect storm, ACL test, command scenarios |

## 3. One reading traced end to end (MQTT device)

1. Device publishes QoS 1 to `devices/<id>/telemetry`. The broker ACL only allows its own `<id>`.
2. **ingest** (one of N replicas via `$share/ingest/...`) → `route()` takes the id from the **topic** (never
   the payload) → `producer.send(topic, record, key=device_id)` (same key → same partition → ordered per device).
   Acks are awaited in batches (500 messages or 250 ms).
3. **writer** → `getmany` a batch → one DB transaction: telemetry `INSERT ... ON CONFLICT DO NOTHING`, device
   `last_seen = GREATEST(...)` → **then** `consumer.commit()`.
4. **api** `GET /devices/<id>/telemetry` reads it back.

LwM2M path: device registers with Leshan → bridge gets `REGISTRATION` on the SSE stream → reads `/3/0` (firmware,
model) and **Observes** temperature, battery and signal → `NOTIFICATION` events become telemetry records.

## 4. Deep dives (pick one)

### a) Delivery guarantees

- Devices → broker: QoS 1 (at least once). Broker → ingest: shared subscription with a persistent session.
- ingest → Kafka: `acks=all`, idempotent producer. **Known gap, stated in the code:** the MQTT library acks on
  receipt, so a crash between receive and produce can lose a message; production would ack after Kafka confirms.
- Kafka → Postgres: **commit offsets only after the transaction** → a crash replays the batch → primary keys and
  upserts (`ON CONFLICT`, `GREATEST`, "first ack wins") make replays harmless. That's *effectively once* in the DB.

### b) Commands to offline devices

- MQTT: publish QoS 1 to the device's command topic; the device has a **persistent session**, so the broker holds it
  and delivers on reconnect. Offline queueing without building a queue. Proven in scenario 3.
- LwM2M: Execute/Write through Leshan's REST API; Leshan's queue mode holds requests for sleeping (PSM) devices.

### c) Reconnect storms and jitter

After a broker outage every device retries at 1, 2, 4 s...: synchronized waves that can knock the broker over
again. **Full jitter** = random delay in [0, exponential cap]. Measured with 500 devices: waves (seconds with ≥25%
of the fleet retrying) went 9 → 3 and attempts −13%; recovery was 2 s slower: the trade-off. Real fleets add a
wider first window and broker connection-rate limits.

### d) Performance bug the load test found

`ingest` awaited each Kafka send in turn → ~50 msg/s per replica (one 20 ms linger per message) → broker queue
overflow. Fixed by pipelining sends and awaiting acks in batches → 175 msg/s per replica. Also found: the 1,024
open-file limit capping connections at ~1,015, and Prometheus scraping a random replica through one Service name.

## 5. Questions you'll likely get (with short answers)

| Question | Answer |
|---|---|
| Why Kafka in the middle? | Decouples bursty device traffic from the database, buffers during DB slowness (lag is the metric), allows replay and more consumers (analytics, alerting) later. |
| Why UDP NLB with source-IP stickiness for LwM2M? | CoAP is UDP; a device's registration lives on one Leshan node, so its packets must keep reaching that node (or Leshan needs a shared registration store). |
| How do you scale to 1M devices? | docs/scaling.md: broker clustering (EMQX/HiveMQ), more partitions + ingest replicas, Leshan with a Redis registration store, TimescaleDB/partitioned telemetry, batching. |
| Why device id from the topic? | It's authenticated by the broker ACL; a payload field could be spoofed by another device. |
| What does the writer do on a poison message? | Today it would fail the batch repeatedly; next step is a dead-letter topic. Worth saying as a known gap. |

## 6. Practise before the interview

1. `docker compose up -d --build` (WSL), `curl localhost:8096/stats`, open Grafana and Leshan.
2. `bash scripts/demo-commands.sh` and follow scenario 3 (offline queueing) in the commands table.
3. Kill the writer for a minute (`docker compose stop writer`), watch lag grow in Grafana, start it again: no data loss.
4. **Small change to make yourself:** add a dead-letter topic for records the writer can't parse, or a
   `/devices/{id}/commands/{cmd}` endpoint that shows delivery + ack state for one command.
