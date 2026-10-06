# AGENTS.md

Quick-start orientation for an agent working in this repo. For anything architectural or process-related beyond what's here, see `docs/PLAN.md` — don't duplicate it, read it.

## Project

PayGuard — a hands-on Kafka + Spring Boot learning project modeled on a BFSI domain: simulated transactions flow through Kafka, get evaluated for fraud in real time, trigger alerts, and get persisted to a ledger. Built phase-by-phase (see `docs/PLAN.md`); currently on **Phase 1**.

**Stack**: Java 25 (Temurin), Maven 3.9.11 (pinned via `.tool-versions`, managed with `asdf`), Spring Boot 4.1.1, Spring Kafka. Kafka (KRaft, single broker) + Postgres via Docker Compose.

## Repo map

```
payguard-common/                 shared DTOs/event classes
payguard-transaction-producer/   REST API -> publishes to `transactions` topic (port 8081) [has real code + tests]
payguard-fraud-detector/         Kafka Streams fraud rules -> `alerts` topic (port 8082) [empty scaffold, Phase 4]
payguard-alert-service/          consumes `alerts`, persists + SSE stream (port 8083) [empty scaffold]
payguard-ledger-service/         consumes `transactions`, writes ledger (port 8084) [empty scaffold, Phase 5]
payguard-load-generator/         throughput/scale test tool [empty scaffold, Phase 3]
infra/docker-compose.yml         Kafka (KRaft), Kafka UI, Postgres
docs/PLAN.md                     full phased plan, architecture diagrams, working agreement
docs/specs/                      per-phase functional + test specs (written before scaffolding each phase)
docs/requests/                   Bruno HTTP collection + curl examples for manual testing
.claude/skills/phase-spec/       skill that drives the spec -> sign-off -> scaffold -> code workflow
```

Modules other than `payguard-common` and `payguard-transaction-producer` are still empty Spring Boot skeletons — don't assume functionality in them beyond what Phase 1 covers.

## Build & run

```
mvn clean install                                   # build all modules
mvn -pl payguard-transaction-producer test           # test a single module
docker compose -f infra/docker-compose.yml up -d     # Kafka (localhost:19092), Kafka UI (:8090), Postgres (localhost:15432)
```

Manual API testing: see `docs/requests/curl-examples.md` or the Bruno collection in `docs/requests/`.

## Testing

JUnit + Spring Boot Test. The `phase-spec` skill mandates a test spec (unit + integration cases) be written and signed off before each phase is scaffolded — see `docs/specs/`.

## Working agreement / guardrails

Full detail in `docs/PLAN.md` ("Working agreement" section) — summary: this is spec-driven and phase-by-phase. Don't scaffold or write code for a phase we haven't reached. Within the current phase, "You code" items are the user's to write by hand; "I scaffold" items (boilerplate/infra) are the agent's. Confirm the phase spec is signed off before scaffolding.

## Git

No enforced commit convention yet; confirm before pushing or force-pushing.
