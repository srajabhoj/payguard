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

## Next up (start here in a fresh session)
**Producer `@EmbeddedKafka` integration tests** — end-to-end publish (key/value roundtrip), same-accountId → same partition. See spec's "Integration tests — payguard-transaction-producer" table.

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
