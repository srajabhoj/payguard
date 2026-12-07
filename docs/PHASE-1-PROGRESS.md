# Phase 1 progress — Core produce/consume

Spec: `docs/specs/phase-1-core-produce-consume.md` (signed off 2026-10-05). Read that for full scope/non-goals before resuming.

## Done
- [x] `TransactionController` (`payguard-transaction-producer/src/main/java/com/payguard/producer/controller/TransactionController.java`) — id/timestamp defaulting, keyed Kafka send, `202` response, try/catch around `kafkaTemplate.send(...).get()` returning `500` on failure.
- [x] Producer `application.yml` Kafka config (acks=all, idempotence, no type headers).
- [x] `payguard-common` Lombok `@Builder` wired correctly — had to add explicit `annotationProcessorPaths` to `payguard-common/pom.xml`'s compiler plugin (IntelliJ was faking `.builder()` in the editor without it actually compiling via Maven — if `cannot find symbol: method builder()` ever reappears, check that config didn't get reverted, and run `mvn clean` before assuming it's a new bug).
- [x] **`TransactionControllerTest` fully done** — all 3 spec test cases passing:
  - `fullBody_sendsUnchangedAndReturns`
  - `idAndTimestampOmitted_controllerGeneratesThem` (uses a shared `getBaseTransactionBuilder()` helper, reused by `@BeforeEach` and this test, so each gets its own fresh builder instance)
  - `kafkaSendFails_returnsServerError`
  - Verified: `mvn -pl payguard-transaction-producer -am clean test -Dtest=TransactionControllerTest -Dsurefire.failIfNoSpecifiedTests=false` → `Tests run: 3, Failures: 0, Errors: 0`
- [x] **Task 4 — unit tests in `payguard-common`** — `TransactionTest` (equals/hashCode via two builder instances with identical field values) and `ChannelTest` (`Channel.values()` is exactly `POS, ATM, UPI, ONLINE`). Added `spring-boot-starter-test` (test scope) to `payguard-common/pom.xml` — it had zero test deps before. Verified: `mvn -pl payguard-common -am clean test` → `Tests run: 2, Failures: 0, Errors: 0`. (Assistant wrote these per explicit user override of the "you code" agreement for this item only — see spec's ownership note; the override doesn't carry forward to later items.)
- [x] **Producer `@EmbeddedKafka` integration test #1 — `endToEndPublish_consumerReceivesKeyAndValue`** (`payguard-transaction-producer/src/test/java/com/payguard/producer/TransactionIntegrationTest.java`), asserting key = `accountId` and value equality via a real test consumer (`KafkaTestUtils.getSingleRecord`). Verified: `mvn -pl payguard-transaction-producer -am clean test -Dtest=TransactionIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false` → `Tests run: 1, Failures: 0, Errors: 0`.
  - Extracted a shared `TransactionTestFixtures.baseTransactionBuilder()` (`payguard-transaction-producer/src/test/java/com/payguard/producer/TransactionTestFixtures.java`) so `TransactionControllerTest` and `TransactionIntegrationTest` don't depend on each other's private helpers.
  - **Real bug found and fixed via this test**, not hypothetical: producer `application.yml`'s `value-serializer` was `org.springframework.kafka.support.serializer.JsonSerializer` (Jackson 2-based). This project has no `jackson-datatype-jsr310` on the classpath (standardized on Jackson 3 everywhere else), so serializing `Transaction.timestamp()` (an `Instant`) threw on every real send — `TransactionController`'s `catch (Exception e)` swallows it silently and returns `500` with no logging, which is why this stayed invisible until an integration test actually exercised the real `KafkaTemplate` (the `@WebMvcTest` controller test always mocks it). **Fixed** by switching to `JacksonJsonSerializer` (Jackson 3-based, matching `JacksonJsonDeserializer` already needed on the consumer side). `TransactionController`'s silent swallow-and-500 is still worth a follow-up log line at some point — flagged, not fixed, since it's outside this test's scope.
  - Several Spring Boot 4.1.1 / Spring Kafka 4.1.1 API moves surfaced while wiring this test (worth knowing before the alert-service test hits the same ones): `TestRestTemplate` moved to `org.springframework.boot.resttestclient.TestRestTemplate` and now needs `@AutoConfigureTestRestTemplate` explicitly (no longer automatic from `webEnvironment=RANDOM_PORT`) plus a new `spring-boot-restclient` test dependency; `KafkaAutoConfiguration` itself moved out of `spring-boot-autoconfigure` into a separate `spring-boot-kafka` artifact that had to be added as a **compile**-scope dependency (was missing entirely — the real app would not have booted a working `KafkaTemplate` without it, independent of this test); `JsonSerializer`/`JsonDeserializer` are deprecated in favor of `JacksonJsonSerializer`/`JacksonJsonDeserializer`; `@EmbeddedKafka` exposes `spring.embedded.kafka.brokers` as a resolvable property automatically, so `@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")` is simpler and more reliable than wiring `@DynamicPropertySource` by hand.
  - IDE-only false positives seen along the way (safe to ignore, confirmed via `mvn test` each time): "Could not autowire KafkaTemplate<String,Transaction>" and "Could not autowire EmbeddedKafkaBroker" — both beans are registered by Spring's `TestContext`/autoconfiguration machinery rather than `@Configuration`/component scanning, which IntelliJ's static Spring inspector can't see.

## Next up (start here in a fresh session)
**Producer `@EmbeddedKafka` integration test #2 — `sameAccountId_landsOnSamePartition`** in `TransactionIntegrationTest.java`: POST two transactions with the same `accountId`, different everything else; pull both records from the test consumer; assert same `partition()`. See spec's "Integration tests — payguard-transaction-producer" table (second row).

## Not started (spec order, after the above)
- [ ] `payguard-alert-service`: no `spring.kafka.consumer` config yet, no `@KafkaListener` component at all.
- [ ] `payguard-alert-service` integration test (`ListAppender` + `@EmbeddedKafka`, poll without sleep-and-hope).
- [ ] Manual acceptance checks (Bruno/curl → `202` → visible in Kafka UI; alert-service console shows consumption; same-account partition spot-check).

## Test commands
- Single test class: `mvn -pl payguard-transaction-producer -am clean test -Dtest=TransactionControllerTest -Dsurefire.failIfNoSpecifiedTests=false` (the flag is needed because `payguard-common` had no tests at one point; now that it has `TransactionTest`/`ChannelTest` too, `-Dtest` scopes to just the named class)
- Whole module: `mvn -pl payguard-transaction-producer -am clean test`
- Whole repo: `mvn clean install` from root

## Working agreement reminder
Tests and "you code" items are the user's to write by hand (see spec + PLAN.md working agreement) — assistant gives outlines/explanations and reviews, not full implementations, unless explicitly asked to switch modes for a specific item.
