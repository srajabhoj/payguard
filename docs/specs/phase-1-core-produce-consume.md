# Phase 1 spec — Core produce/consume

Status: **signed off — 2026-10-05**

## Goal & scope

`transaction-producer` exposes a REST endpoint that accepts a transaction and
publishes it to the `transactions` topic, keyed by `accountId`.
`alert-service` runs a bare `@KafkaListener` on the same topic that logs each
message it receives. This proves the core produce/consume wiring — topics,
keys, serializers, listener/group config — before Phase 2 introduces multiple
consumer instances and rebalancing.

Already scaffolded (repo state as of this spec):
- `Transaction` record + `Channel` enum + `GeoPoint` record in `payguard-common`
  (`src/main/java/com/payguard/common/transaction/`).
- `transactions` topic created via the `kafka-init` one-shot service in
  `infra/docker-compose.yml` — 3 partitions, replication factor 1.
- Bruno collection + curl examples in `docs/requests/`.
- `spring-kafka` + `spring-kafka-test` already on the classpath for both
  `payguard-transaction-producer` and `payguard-alert-service` (poms already
  declare them).

## Non-goals

- **Request payload validation** (`jakarta.validation`, `@Valid`, 400 on bad
  input). Deferred — this phase assumes well-formed requests (via the Bruno/
  curl examples). Add validation only if it becomes a genuine blocker to
  testing; don't build it just because it's easy to bolt on.
- **Consumer group scaling / rebalancing** — Phase 2.
- **Persisting alerts to Postgres** — `alert-service`'s JPA/datasource config
  already exists for later phases but is unused here; this phase's listener
  only logs.
- **DLQ, retries, consumer idempotency/dedupe** — Phase 5.
- **Schema Registry / Avro** — Phase 7.
- **Gateway / circuit breaker in front of the producer** — Phase 9; the REST
  endpoint is called directly.
- **Automated cross-module end-to-end test** (real HTTP call into producer →
  real alert-service process observing the log) — the two are separate Spring
  Boot apps with no shared test harness yet (that's Phase 10+ territory, once
  everything is containerized together). End-to-end for this phase is a
  **manual** check via Bruno/curl + reading `alert-service`'s console output,
  captured in the acceptance criteria below, not an automated test.

## Functional spec

**Topic:** `transactions` (already created, 3 partitions, RF 1).

**REST endpoint** — `payguard-transaction-producer`, port 8081:
- `POST /transactions`, request body: JSON shape of `Transaction`, with `id`
  and `timestamp` optional.
  - If `id` is omitted/null, the controller generates one (`UUID.randomUUID()`).
  - If `timestamp` is omitted/null, the controller sets it to `Instant.now()`.
  - All other fields (`accountId`, `amount`, `currency`, `merchantId`, `mcc`,
    `channel`, `geo`) are required as sent — no defaulting.
- On success: publish to Kafka, then respond `202 Accepted` with the
  resolved `Transaction` (including the generated `id`/`timestamp`) as the
  body — the caller needs to see the generated `id` to look it up later.
- Kafka key: `accountId` (`String`) — guarantees all transactions for one
  account land on the same partition, preserving per-account ordering.
- Kafka value: the `Transaction`, serialized as JSON.

**Producer config** (`payguard-transaction-producer/src/main/resources/application.yml`,
under `spring.kafka.producer`):
- `key-serializer`: `org.apache.kafka.common.serialization.StringSerializer`
- `value-serializer`: `org.springframework.kafka.support.serializer.JsonSerializer`
- `acks`: `all` — strongest durability acknowledgment a producer can request;
  matters more once replication is real (Phase 8) but the setting belongs
  here per the plan's resilience section.
- `properties.enable.idempotence`: `true` — pairs with `acks=all` to avoid
  duplicate writes on producer-side retries (PLAN.md resilience section).
- `properties.spring.json.add.type.headers`: `false` — don't leak the
  producer's Java class name into message headers; the consumer will pin its
  own target type explicitly (see below), which is the more portable
  approach across services/languages.

**Consumer config** (`payguard-alert-service/src/main/resources/application.yml`,
under `spring.kafka.consumer`):
- `group-id`: `alert-service`
- `auto-offset-reset`: `earliest` — so a listener started after the producer
  has already sent messages still picks them up during manual testing.
- `key-deserializer`: `org.apache.kafka.common.serialization.StringDeserializer`
- `value-deserializer`: `org.springframework.kafka.support.serializer.JsonDeserializer`
- `properties.spring.json.trusted.packages`: `com.payguard.common.transaction`
- `properties.spring.json.value.default.type`: `com.payguard.common.transaction.Transaction`
  (required because the producer isn't sending type headers)

**Listener** — a `@Component` with a method annotated
`@KafkaListener(topics = "transactions", groupId = "alert-service")` taking a
`Transaction` parameter, logging it at `INFO` (transaction id + accountId +
amount is enough — no need to log the whole geo/mcc payload).

## Test spec

**Test harness decision:** use `@EmbeddedKafka` (from `spring-kafka-test`,
already a test dependency in both modules) rather than Testcontainers. It's
in-process, doesn't need Docker during `mvn test`, and is enough to prove
produce/consume wiring. Testcontainers becomes worth it once we need
real-broker behavior (multi-broker replication, Phase 8) — not yet.

No new test-harness scaffolding is needed for this phase beyond what's
already in the poms — "I scaffold" has nothing to add here.

### Unit tests — `payguard-common`

| Scenario | Input | Expected |
|---|---|---|
| Record construction & equality | Two `Transaction` instances built with identical field values | `.equals()` true, same `.hashCode()` |
| `Channel` enum values | — | Exactly `POS, ATM, UPI, ONLINE`, no extras |

(Minimal on purpose — there's no logic in these DTOs yet beyond record
semantics. JSON round-tripping is covered by the producer/alert-service
integration tests below, where a real Jackson `ObjectMapper` is on the
classpath via Spring Boot's web/JSON autoconfiguration.)

### Unit tests — `payguard-transaction-producer` (`@WebMvcTest` + mocked `KafkaTemplate`)

| Scenario | Setup | Expected |
|---|---|---|
| Valid request, id+timestamp provided | POST full body | `KafkaTemplate.send("transactions", accountId, transaction)` called once with exactly the request's fields; `202` returned |
| Valid request, id+timestamp omitted | POST body without `id`/`timestamp` | Response body has non-null `id` (valid UUID) and non-null `timestamp`; the same values are what got sent to Kafka (capture the argument, don't just check "not null" independently in each place) |
| Kafka send fails | Mocked `KafkaTemplate.send(...)` returns a failed future / throws | Endpoint returns `5xx`, not a hang or a silently-swallowed `202` — this is the fail-fast behavior PLAN.md's resilience section calls for |

### Integration tests — `payguard-transaction-producer` (`@SpringBootTest` + `@EmbeddedKafka`)

| Scenario | Setup | Expected |
|---|---|---|
| End-to-end publish | POST via `TestRestTemplate`/`MockMvc` against the full app context with an embedded broker | A test consumer subscribed to `transactions` receives a record with key = `accountId` and value deserializing back to an equivalent `Transaction` |
| Same-account ordering | POST two transactions with the same `accountId`, different everything else | Both records report the same `partition()` in their `RecordMetadata` (from `send().get()` or from the test consumer) |

### Integration tests — `payguard-alert-service` (`@SpringBootTest` + `@EmbeddedKafka`)

| Scenario | Setup | Expected |
|---|---|---|
| Listener logs a consumed transaction | Publish a `Transaction` directly to `transactions` via a test `KafkaTemplate` against the embedded broker | A Logback `ListAppender` attached to the listener's logger captures a log event containing the transaction's id within a short `awaitility`/`Thread.sleep`-free polling window (don't sleep-and-hope; poll with a timeout) |

Use a `ListAppender` rather than restructuring the listener to delegate to a
mockable collaborator — the whole point of this listener is that it "just
logs," per PLAN.md; adding an abstraction purely to make it testable
elsewhere would be over-engineering for what this phase needs.

**Ownership:** every test case above is a "you code" item — writing the
tests is part of the learning, same as the production code they exercise.

## Acceptance criteria

- [ ] `mvn -pl payguard-common,payguard-transaction-producer,payguard-alert-service -am verify` passes.
- [ ] `docker compose -f infra/docker-compose.yml up -d` running; `transactions` topic exists with 3 partitions (already verified).
- [ ] Manual: a Bruno/curl request from `docs/requests/` returns `202` with a populated `id`; the message is visible in Kafka UI (`localhost:8090`) on the `transactions` topic.
- [ ] Manual: `alert-service`'s console output shows the consumed transaction (id + accountId + amount) after the same request.
- [ ] Two requests with the same `accountId` are confirmed to land on the same partition (via the integration test above, or a spot-check in Kafka UI).
