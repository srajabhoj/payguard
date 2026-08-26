# PayGuard — Real-Time Transaction Monitoring & Fraud Alerting

A hands-on Kafka + Spring Boot project modeled on a BFSI (banking/payments) domain:
simulated card/UPI transactions flow through Kafka, get evaluated for fraud in real time
(Kafka Streams), trigger alerts, and get persisted to a ledger — with observability,
resilience, and scalability built in as explicit phases rather than afterthoughts.

## Tech baseline
- Java 25 (Temurin LTS), Maven 3.9.11 — pinned via `.tool-versions`
- Spring Boot 3.3+, Spring Kafka, Spring Kafka Streams
- Kafka (KRaft mode, no Zookeeper) via Docker Compose
- Postgres for ledger/alerts persistence
- Prometheus + Grafana for monitoring (Phase 6)
- Schema Registry + Avro (Phase 7)

## Domain model
- **Transaction**: id, accountId, amount, currency, merchantId, mcc, channel (POS/ATM/UPI/ONLINE), timestampGeo (lat/lon), timestamp
- **Account**: id, customerId, balance, homeLocation
- **Alert**: id, transactionId, ruleId, severity, reason, timestamp

## Modules (multi-module Maven)
- `payguard-common` — shared DTOs/event classes
- `payguard-transaction-producer` — REST API simulating incoming transactions, publishes to `transactions` topic
- `payguard-fraud-detector` — Kafka Streams app, evaluates rules, emits to `alerts` topic
- `payguard-alert-service` — consumes `alerts`, persists to Postgres, exposes SSE stream for live alerts
- `payguard-ledger-service` — consumes `transactions`, writes ledger entries to Postgres (outbox pattern, Phase 5)
- `payguard-load-generator` — standalone producer for throughput/scale testing (Phase 3)
- `infra/` — docker-compose.yml (Kafka, Postgres, Prometheus, Grafana), Grafana dashboard JSON

---

## Phase 0 — Scaffold (next step)
Multi-module Maven skeleton, docker-compose for Kafka (KRaft) + Postgres, empty Spring Boot apps that start and connect.

- **You code:** nothing yet — review structure once scaffolded, confirm it all boots (`docker compose up`, each module starts).
- **I scaffold:** POM structure, docker-compose.yml, application.yml skeletons, module boilerplate.

## Phase 1 — Core produce/consume
`transaction-producer` publishes JSON transactions (keyed by `accountId`) to `transactions` topic. A bare-bones consumer in `alert-service` logs them.

- **You code:** the `@KafkaListener` consumer method, producer config (acks, key/value serializers), the REST endpoint that accepts a transaction and sends it — this is where the core producer/consumer API sinks in.
- **I scaffold:** DTO classes, docker-compose topic creation script, Postman/curl examples.
- **Concepts learned:** topics, partitions, keys & ordering guarantees, serializers, `@KafkaListener` vs `KafkaTemplate`.

## Phase 2 — Consumer groups & rebalancing
Run 3 instances of `alert-service` in the same consumer group; observe partition assignment and rebalancing when you kill/restart an instance.

- **You code:** consumer group config, running multiple instances (different ports), observing logs during rebalance; write down what you observe.
- **I scaffold:** a script to spin up N instances via docker-compose `--scale`.
- **Concepts learned:** consumer groups, partition assignment strategies, rebalance triggers.

## Phase 3 — Scalability & load testing (explicit phase)
Increase `transactions` topic partitions, run `load-generator` at increasing throughput (e.g. 100 → 5,000 msgs/sec), scale `fraud-detector` and `alert-service` instances horizontally, and watch consumer lag under load.

- **You code:** the load-generator's throughput ramp logic, partition count decisions (and why), scaling consumers up/down and observing lag recovery.
- **I scaffold:** basic load-generator skeleton, a lag-monitoring script (`kafka-consumer-groups.sh` wrapper) if you don't want to write it by hand.
- **Concepts learned:** partition count vs. max parallelism, consumer lag, horizontal scaling limits, backpressure.

## Phase 4 — Kafka Streams fraud rules
`fraud-detector` rewritten with Kafka Streams: tumbling/sliding window aggregations for velocity rules (e.g. >5 txns/min/account), plus stateless rules (amount threshold, new-merchant-large-amount).

- **You code:** the Streams topology itself (this is the core learning payload of the whole project) — `KStream`/`KTable`, windowed aggregation, joins if you add account enrichment.
- **I scaffold:** test harness (`TopologyTestDriver`) setup boilerplate so you can focus on topology logic, not JUnit ceremony.
- **Concepts learned:** stream processing, state stores, windowing, exactly-once semantics in Streams.

## Phase 5 — Reliability: DLQ, retries, transactional outbox
Malformed/failing messages go to a dead-letter topic with retry backoff. `ledger-service` writes to Postgres + Kafka atomically via the outbox pattern (no dual-write inconsistency).

- **You code:** the outbox table + relay logic, DLQ error handler wiring, retry topic config.
- **I scaffold:** Postgres schema/migration files (Flyway), boilerplate outbox poller if you want to skip writing that from scratch.
- **Concepts learned:** at-least-once vs exactly-once tradeoffs, dual-write problem, DLQ patterns, Kafka transactions API.

## Phase 6 — Observability
Micrometer + Prometheus metrics for both app-level (alerts/sec, fraud rule hit rate) and Kafka-level (consumer lag, throughput, rebalance count) metrics. Grafana dashboard.

- **You code:** custom Micrometer metrics/counters in fraud-detector and alert-service.
- **I scaffold:** Prometheus/Grafana docker-compose wiring, starter dashboard JSON (you'll extend it).
- **Concepts learned:** JMX exporter, Micrometer registry, what "good" Kafka monitoring looks like.

## Phase 7 — Schema evolution
Swap JSON for Avro + Confluent Schema Registry; evolve the Transaction schema (add a field) without breaking consumers.

- **You code:** the Avro schema file, the backward-compatible evolution itself, testing old-consumer/new-producer compatibility.
- **I scaffold:** Maven Avro codegen plugin config, Schema Registry docker-compose service.
- **Concepts learned:** schema compatibility modes, why schema registries exist.

## Phase 8 — Multi-broker cluster & chaos
Move docker-compose from 1 broker to a 3-broker KRaft cluster, set replication factor 3 / min.insync.replicas 2, kill a broker mid-load-test and observe leader election + no data loss.

- **You code:** the replication/ISR config decisions, running the chaos test and documenting what happened to in-flight consumers/producers.
- **I scaffold:** the 3-broker docker-compose topology (networking/ports boilerplate).
- **Concepts learned:** replication, leader election, durability guarantees, real scalability/HA tradeoffs.

## Phase 9 — Ship
README, architecture diagram, CI (GitHub Actions running `mvn verify` + docker-compose smoke test), first push to your `srajabhoj` GitHub account.

- **You code:** nothing new conceptually — this is packaging/documentation.
- **I scaffold:** README structure, GitHub Actions workflow, `.gitignore`.

---

## Working agreement
- We go phase by phase — I won't scaffold ahead of the phase we're on.
- Within each phase, "You code" items are yours to write by hand (that's where the learning is); ping me for review/debugging, not for me to write it for you.
- "I scaffold" items are boilerplate/infra I'll generate so you're not stuck on plumbing instead of Kafka concepts.
- Every phase should end in a runnable state (`docker compose up` + relevant module(s) started) before moving to the next.
- **Handholding on "You code" items:** we don't just hand you a checklist and disappear. For each "You code" item, when we reach it: I explain the concept first, we break it into small sub-steps, you write each sub-step, I review/give feedback before moving to the next. No example/reference code is written upfront for these — it's introduced step-by-step, in-phase, right when you need it, not batched at the start.
