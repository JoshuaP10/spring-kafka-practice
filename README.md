# spring-kafka-listener

A production-grade **Spring Boot 4 + Apache Kafka** service in **Java 25**, built
to showcase current best practices you can take back to your team. It models the
kind of pipeline you work with: **item-store add/delete events** keyed by
`(itemId, storeNbr)` with an `A-*` / `V-*` validity type.

It includes a Kafka **consumer** and **producer**, a small **REST API** to
publish events, **payload validation**, robust **retry + dead-letter-topic (DLT)**
error handling, and an **embedded-Kafka integration test** — no Docker required
to run the tests.

## Tech stack (latest as of 2026)

| Component | Version | Notes |
|---|---|---|
| Java | **25** (LTS) | newest long-term-support release |
| Spring Boot | **4.0.6** | latest stable (April 2026), built on Spring Framework 7 |
| Spring for Apache Kafka | managed by Boot 4 | `@KafkaListener`, `KafkaTemplate`, DLT recoverer |
| Build | Maven | `spring-boot-starter-parent` |

**Virtual threads are on** (`spring.threads.virtual.enabled=true`) — with Java 25
+ Boot 4 this maps web requests and listener work onto virtual threads with a
single switch.

## What you'll learn (concept → where it lives)

- **Typed JSON (de)serialization** with safe error handling — `application.yml`
  (`ErrorHandlingDeserializer` wrapping `JacksonJsonDeserializer`)
- **Retry + dead-letter topic** — `config/KafkaErrorHandlingConfig.java`
  (`DefaultErrorHandler` + `DeadLetterPublishingRecoverer`); a bad message is
  retried 3×, then published to `item-store-events.DLT`
- **Permanent vs transient failures** — validation/bad-JSON skip retries and go
  straight to the DLT; only transient errors are retried
- **Bean Validation on Kafka payloads** — `config/KafkaValidationConfig.java`
  + `@Valid` in `listener/ItemStoreEventListener.java`
- **Type-safe config binding** — `config/AppTopicProperties.java`
  (`@ConfigurationProperties` record)
- **Idiomatic producer** keyed for per-key ordering — `producer/ItemStoreEventProducer.java`
- **Embedded-Kafka testing** (KRaft, in-JVM) — `src/test/.../ItemStoreEventFlowTest.java`
- **Records, enums, virtual threads, ProblemDetail** responses — modern Java/Spring throughout

## Prerequisites

- **JDK 25** (`java -version` should show 25). Boot 4 supports Java 17–26.
- **Maven** (or use the `./mvnw` wrapper if you add one)
- Kafka is **only** needed to run the app for real; the tests use an embedded
  broker and need nothing extra.

## Run the tests (no Kafka needed)

```bash
mvn test
```

The test spins up an in-JVM Kafka broker and verifies:
1. a valid event is consumed and processed, and
2. an invalid event (`validityType = "X-9"`) is routed to the `.DLT` topic.

## Run the app against a local Kafka

Start a broker (any Kafka works). Quick one-liner with Docker:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

Then:

```bash
mvn spring-boot:run
```

Publish an event:

```bash
curl -i -X POST http://localhost:8080/api/events \
  -H 'Content-Type: application/json' \
  -d '{"itemId":1001,"storeNbr":42,"validityType":"V-REPLEN","eventType":"ADD"}'
```

Watch the consumer log it, then check processing stats:

```bash
curl http://localhost:8080/api/events/stats
# {"processed":1,"deletes":0}
```

Send an invalid one and watch validation reject it at the REST layer (HTTP 400):

```bash
curl -i -X POST http://localhost:8080/api/events \
  -H 'Content-Type: application/json' \
  -d '{"itemId":1001,"storeNbr":42,"validityType":"BOGUS","eventType":"ADD"}'
```

Health/metrics are exposed via Actuator at `http://localhost:8080/actuator`.

## Observability (tracing + metrics dashboard)

End-to-end **distributed tracing** and a **Grafana dashboard** are wired in.

- **Tracing:** with `spring.kafka.template.observation-enabled` and
  `spring.kafka.listener.observation-enabled`, a single trace flows
  **REST → producer → topic → consumer** (trace context rides in Kafka headers).
  Spans are exported via **OTLP** (`spring-boot-starter-opentelemetry`) to
  **Tempo**.
- **Metrics:** exposed at `/actuator/prometheus`, scraped by **Prometheus**, and
  visualized in a 20-panel **Grafana** dashboard.
- **Exemplars:** latency histograms carry the current trace id, so a spike on the
  HTTP-latency or processing-latency panel is a **clickable dot that jumps to the
  exact trace in Tempo** (Prometheus runs with `--enable-feature=exemplar-storage`
  and the Grafana Prometheus datasource links `trace_id` → Tempo).

### Dashboard panels

Infra: producer send rate, consumer throughput, producer latency, consumer lag
(records **and** estimated seconds-behind), HTTP rate/p99 by status, JVM heap,
CPU, GC pause, live threads.

Domain (custom metrics): **ADD vs DELETE rate**, **A-\* vs V-\* mix**, **events
per upstream**, **top stores by DELETE rate** (your mass-delete board),
**validity-flip rate by store** (flip-storm signal), **dead-letter rate**,
**DLT-by-reason** breakdown, and **processing-latency p95** (with exemplars).

### Custom metrics

| Metric | Type | Tags |
|---|---|---|
| `itemstore_events_total` | counter | `event_type`, `validity_class`, `store`, `source` |
| `itemstore_validity_flips_total` | counter | `store` |
| `itemstore_dlt_total` | counter | `reason` (deserialization / validation / business / other) |
| `itemstore_processing_latency_seconds` | timer (histogram) | — |

> **Cardinality note:** `store` is tagged because it's bounded; `itemId` is
> deliberately **not** tagged (unbounded → metric-series explosion). Apply the
> same rule if you adapt this to production.

### Start the stack

```bash
docker compose up -d        # Kafka, Kafka UI, Tempo, Prometheus, Grafana
mvn spring-boot:run         # run the app on the host
```

Generate some traffic (a few valid events and an invalid one for the DLT):

```bash
curl -s -XPOST localhost:8080/api/events -H 'Content-Type: application/json' \
  -d '{"itemId":1001,"storeNbr":42,"validityType":"V-REPLEN","eventType":"ADD"}'
curl -s -XPOST localhost:8080/api/events -H 'Content-Type: application/json' \
  -d '{"itemId":2002,"storeNbr":7,"validityType":"A-RETURN","eventType":"DELETE"}'
```

(To exercise the DLT counter you need a *consumer-side* failure; publish a record
whose validity is bad directly to the topic, e.g. via Kafka UI, since the REST
layer rejects invalid input before it's published.)

### Where to look

| UI | URL | What |
|---|---|---|
| Grafana | http://localhost:3000 | "Item-Store Kafka" dashboard (throughput, lag, DLT) |
| Tempo (via Grafana Explore) | http://localhost:3000 | search traces; one trace spans REST→producer→consumer |
| Prometheus | http://localhost:9090 | raw metrics / query |
| Kafka UI | http://localhost:8081 | browse topics, messages, the `.DLT` |

Grafana uses anonymous admin login (no password) and auto-loads the datasources
and dashboard from `observability/`.

### Notes

- Prometheus scrapes the app at `host.docker.internal:8080` (works on Docker
  Desktop for macOS/Windows). On Linux, use your host IP or run the app inside
  the compose network.
- Kafka client metric names appear in Prometheus with underscores, e.g.
  `kafka_consumer_fetch_manager_records_lag`, `kafka_producer_record_send_total`.

## KEDA autoscaling demo (Kubernetes)

Scale consumer pods automatically based on **Kafka consumer lag**: a burst of
load builds lag, [KEDA](https://keda.sh) adds replicas (up to the 12-partition
cap), and when the backlog drains it scales back to 1. Runs on Colima's
Kubernetes against your host Kafka.

Full step-by-step in **[k8s/README.md](k8s/README.md)**. The moving parts:
`Dockerfile`, `k8s/app-deployment.yaml`, `k8s/keda-scaledobject.yaml` (the lag
trigger), and `k8s/load-job.yaml` (the burst generator). The consumer's
`APP_PROCESSING_DELAY_MS` is the lever that makes lag build on demand.

## Project structure

```
pom.xml
src/main/java/com/example/itemstore/
  ItemStoreApplication.java
  model/        ItemStoreEvent (record), EventType
  config/       AppTopicProperties, KafkaTopicConfig,
                KafkaErrorHandlingConfig (retry + DLT), KafkaValidationConfig
  listener/     ItemStoreEventListener (@KafkaListener + @Valid)
  service/      EventProcessor (business logic + counters)
  producer/     ItemStoreEventProducer (KafkaTemplate)
  web/          EventController (REST), GlobalExceptionHandler
src/main/resources/application.yml
src/test/java/com/example/itemstore/ItemStoreEventFlowTest.java
```

## How this maps to your team's pipeline

The `ItemStoreEvent` mirrors your add/delete events; the DLT pattern is exactly
how you'd quarantine a bad batch's events instead of letting them poison
downstream consumers; and the non-retryable-vs-retryable split is the seed of the
"circuit breaker" idea — reject events that can never be valid, retry the ones
that might recover.

## Spring Boot 4 migration gotchas (learned the hard way)

- **Use `spring-boot-starter-kafka`, not plain `spring-kafka`.** Boot 4
  modularized its auto-configuration; depending only on `org.springframework.kafka:spring-kafka`
  compiles fine but activates **no** auto-config, so `ProducerFactory`,
  `KafkaTemplate`, and listener containers never get created. The starter
  (`org.springframework.boot:spring-boot-starter-kafka`) pulls in the
  `spring-boot-kafka` auto-config module.
- **Match `<java.version>` to an installed JDK.** A JDK can't compile to a
  `release` newer than itself (e.g. JDK 24 cannot target `release 25`). Set the
  property to your JDK, and point your IDE's Project SDK at the same version.
- **Jackson 3, not Jackson 2.** Spring Boot 4 / Spring Framework 7 ship
  **Jackson 3** (`tools.jackson`) and no longer put Jackson 2 (`com.fasterxml`)
  on the classpath. spring-kafka 4's old `JsonSerializer`/`JsonDeserializer` are
  Jackson-2 based and deprecated; using them throws
  `NoClassDefFoundError: com/fasterxml/jackson/databind/JavaType` at listener
  startup. Use the Jackson-3 replacements **`JacksonJsonSerializer`** /
  **`JacksonJsonDeserializer`** (same `spring.json.*` config keys).

## Note on this build

The code targets Spring Boot 4.0.6 / Java 25 and is written to current Spring
Kafka APIs, but it was **not compiled in the authoring environment** (no Maven/
network there). Your first `mvn test` will resolve dependencies and do the real
compile. If anything needs a tweak for your exact patch versions, it'll surface
there.

## Extending it

- Add **Testcontainers** for a real-broker integration test alongside the embedded one.
- Add **observability**: Micrometer + OpenTelemetry tracing across producer → topic → consumer.
- Add a **batch listener** (`@KafkaListener(batch = "true")`) to process records in chunks.
- Add **idempotency**: dedupe by `(key, offset)` or an event id before processing.
